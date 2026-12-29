package main

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"time"

	"github.com/dazkool223/limit"
)

const (
	quota        = 10_000 // units per minute, on one key
	chunk        = 25     // units per streamed chunk
	unitsPerSec  = 50     // streaming speed of one call
	runLength    = 30 * time.Minute
	runsPerCell  = 10
	chunkEvery   = time.Second * chunk / unitsPerSec
	perCallShare = quota / 5 * 2 // the cap that every mode puts on one call
)

// request is one call that a client wants to make.
type request struct {
	at     time.Duration
	units  int64   // true length of the answer
	server float64 // in [0,1): which server receives it
	crash  int64   // units after which its worker dies, or 0
}

// scenario is a kind of traffic.
type scenario struct {
	name, about string
	typical     int64 // average units per call
	traffic     func(r *rand.Rand) []request
}

// answer draws an answer length: usually near median, sometimes much longer.
func answer(r *rand.Rand, median float64) int64 {
	return int64(min(max(median*math.Exp(0.7*r.NormFloat64()), 50), perCallShare))
}

// arrivals are calls at random times, perMinute on average.
func arrivals(r *rand.Rand, perMinute, median, crashRate float64) []request {
	var out []request
	for at := 0.0; ; {
		at += r.ExpFloat64() / perMinute * 60
		if at >= runLength.Seconds() {
			return out
		}
		q := request{at: time.Duration(at*1e6) * time.Microsecond, units: answer(r, median), server: r.Float64()}
		if r.Float64() < crashRate {
			q.crash = 1 + r.Int63n(q.units)
		}
		out = append(out, q)
	}
}

// bursts are n calls at once, repeated every interval.
func bursts(r *rand.Rand, n int, every time.Duration, low, high int64) []request {
	var out []request
	for at := time.Second; at < runLength; at += every {
		for i := 0; i < n; i++ {
			out = append(out, request{at: at, units: low + r.Int63n(high-low+1), server: r.Float64()})
		}
	}
	return out
}

var scenarios = []scenario{
	{"steady", "5 calls a minute, about 1,000 units each: half the limit", 1000,
		func(r *rand.Rand) []request { return arrivals(r, 5, 800, 0) }},
	{"short bursts", "10 calls at once every 2 minutes, 100-300 units each: a fifth of the limit", 200,
		func(r *rand.Rand) []request { return bursts(r, 10, 2*time.Minute, 100, 300) }},
	{"long answers", "4 calls at once every 2 minutes, 3,000-3,900 units each: more than the limit at once", 3450,
		func(r *rand.Rand) []request { return bursts(r, 4, 2*time.Minute, 3000, 3900) }},
	{"long burst", "8 calls at once every 4 minutes, 3,000-3,900 units each: nearly 3 times the limit at once", 3450,
		func(r *rand.Rand) []request { return bursts(r, 8, 4*time.Minute, 3000, 3900) }},
	{"overload", "20 calls a minute, about 1,000 units each: twice the limit", 1000,
		func(r *rand.Rand) []request { return arrivals(r, 20, 800, 0) }},
	{"crashes", "steady, but 30% of workers die midway and never report back", 1000,
		func(r *rand.Rand) []request { return arrivals(r, 5, 800, 0.3) }},
}

// session is an admitted call, under any strategy.
type session interface {
	Use(n int64) error
	Close() error
}

type server interface {
	start(ctx context.Context) (session, error)
}

// modeServer is a server using one of the limiter's modes.
type modeServer struct{ apps *limit.Apps }

func newModeServer(mode string, typical int64, store limit.Store, now func() time.Time) (server, error) {
	cfg := fmt.Sprintf("apps: {app: {limit: %d/min, mode: %s, typical: %d}}", quota, mode, typical)
	apps, err := limit.ParseApps([]byte(cfg), store, limit.WithClock(now))
	return modeServer{apps}, err
}

func (s modeServer) start(ctx context.Context) (session, error) {
	return s.apps.Start(ctx, "app", "key")
}

// afterServer counts usage only once a call has ended, as many gateways do. It
// is the baseline: the simplest limiter that handles unknown costs.
type afterServer struct{ l *limit.Limiter }

func newAfterServer(store limit.Store) (server, error) {
	l, err := limit.New(limit.Config{
		Store:    store,
		Policy:   func(string) (limit.Limit, bool) { return limit.Limit{Max: quota, Per: time.Minute}, true },
		LeaseTTL: 5 * time.Minute,
	})
	return afterServer{l}, err
}

func (s afterServer) start(ctx context.Context) (session, error) {
	lease, err := s.l.Reserve(ctx, 1, "key")
	return &afterSession{lease: lease}, err
}

type afterSession struct {
	lease *limit.Lease
	used  int64
}

func (s *afterSession) Use(n int64) error { s.used += n; return nil }
func (s *afterSession) Close() error      { return s.lease.Settle(s.used) }

// result counts what happened, summed over runs.
type result struct {
	Offered, Finished, Rejected, Cut, Crashed int
	FalseRejects                              int   // would have fitted, had every cost been known
	Useful, Wasted                            int64 // units in finished calls, and in cut off ones
	PeakLevel                                 int64 // highest true usage, drained at the limit's rate
	WorstMinute                               int64 // most units produced in any 60 seconds
}

func (a *result) add(b result) {
	a.Offered += b.Offered
	a.Finished += b.Finished
	a.Rejected += b.Rejected
	a.Cut += b.Cut
	a.Crashed += b.Crashed
	a.FalseRejects += b.FalseRejects
	a.Useful += b.Useful
	a.Wasted += b.Wasted
	a.PeakLevel = max(a.PeakLevel, b.PeakLevel)
	a.WorstMinute = max(a.WorstMinute, b.WorstMinute)
}

// clock is the simulation's virtual time.
type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

type running struct {
	request
	session session
	done    int64
}

type event struct {
	at   time.Time
	seq  int
	call *running
}

type events []event

func (e events) Len() int { return len(e) }
func (e events) Less(i, j int) bool {
	if e[i].at.Equal(e[j].at) {
		return e[i].seq < e[j].seq
	}
	return e[i].at.Before(e[j].at)
}
func (e events) Swap(i, j int) { e[i], e[j] = e[j], e[i] }
func (e *events) Push(x any)   { *e = append(*e, x.(event)) }
func (e *events) Pop() any {
	old := *e
	x := old[len(old)-1]
	*e = old[:len(old)-1]
	return x
}

// meter measures what was really produced, across all servers. It knows
// nothing about the limiter under test.
type meter struct {
	level  float64
	last   time.Time
	recent []event60
	sum    int64
}

type event60 struct {
	at time.Time
	n  int64
}

func (m *meter) advance(now time.Time) {
	m.level = max(0, m.level-now.Sub(m.last).Seconds()*quota/60)
	m.last = now
	for len(m.recent) > 0 && now.Sub(m.recent[0].at) >= time.Minute {
		m.sum -= m.recent[0].n
		m.recent = m.recent[1:]
	}
}

func (m *meter) produce(now time.Time, n int64) {
	m.advance(now)
	m.level += float64(n)
	m.sum += n
	m.recent = append(m.recent, event60{now, n})
}

// simulate plays one run of traffic against the servers in virtual time.
func simulate(traffic []request, servers []server, c *clock) (result, error) {
	var res result
	ctx := context.Background()
	begin := c.t
	truth := meter{last: begin}
	var queue events
	seq := 0
	push := func(at time.Time, call *running) {
		heap.Push(&queue, event{at, seq, call})
		seq++
	}
	for _, q := range traffic {
		push(begin.Add(q.at), &running{request: q})
	}
	var owed int64 // units that running calls have yet to produce

	for len(queue) > 0 {
		e := heap.Pop(&queue).(event)
		c.t = e.at
		call := e.call

		if call.session == nil {
			res.Offered++
			s, err := servers[int(call.server*float64(len(servers)))].start(ctx)
			if errors.Is(err, limit.ErrDenied) {
				res.Rejected++
				truth.advance(c.t)
				if truth.level+float64(owed+call.units) <= quota {
					res.FalseRejects++
				}
				continue
			} else if err != nil {
				return res, err
			}
			call.session = s
			owed += call.units
			push(c.t.Add(chunkEvery), call)
			continue
		}

		n := min(chunk, call.units-call.done)
		call.done += n
		owed -= n
		truth.produce(c.t, n)
		res.PeakLevel = max(res.PeakLevel, int64(math.Ceil(truth.level)))
		res.WorstMinute = max(res.WorstMinute, truth.sum)

		if call.crash > 0 && call.done >= call.crash {
			res.Crashed++
			owed -= call.units - call.done
			continue // nobody settles
		}
		err := call.session.Use(n)
		switch {
		case errors.Is(err, limit.ErrCutOff) && call.done < call.units:
			res.Cut++
			res.Wasted += call.done
			owed -= call.units - call.done
		case err != nil && !errors.Is(err, limit.ErrCutOff):
			return res, err
		case call.done == call.units:
			res.Finished++
			res.Useful += call.done
		default:
			push(c.t.Add(chunkEvery), call)
			continue
		}
		if err := call.session.Close(); err != nil {
			return res, err
		}
	}
	return res, nil
}
