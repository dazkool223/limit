package limit

import (
	"container/heap"
	"context"
	"fmt"
	"strconv"
	"sync"
	"time"
)

// DefaultRetention is how long Memory remembers finished leases when
// MemoryConfig.Retention is zero.
const DefaultRetention = 10 * time.Minute

const minBucketSweep = 1024

// MemoryConfig configures a Memory store. The zero value is usable.
type MemoryConfig struct {
	// Now is the clock. It defaults to time.Now.
	Now func() time.Time

	// Retention is how long a finished or expired lease is remembered, so that
	// repeated and late Settle calls are handled correctly. A Settle after that
	// returns ErrUnknownLease and charges nothing.
	Retention time.Duration
}

// Memory is a Store for a single process. It is safe for concurrent use.
//
// One mutex guards all state, so an operation over several keys is atomic and
// cannot deadlock. There are no background goroutines: expired leases are
// cleaned up by the next call.
type Memory struct {
	now       func() time.Time
	retention time.Duration

	mu        sync.Mutex
	buckets   map[string]*bucket
	leases    map[string]*lease
	schedule  leaseHeap
	nextID    uint64
	nextSweep int // bucket count that triggers the next sweep of idle buckets
}

var _ Store = (*Memory)(nil)

// NewMemory returns an empty in-memory store.
func NewMemory(cfg MemoryConfig) *Memory {
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.Retention <= 0 {
		cfg.Retention = DefaultRetention
	}
	return &Memory{
		now:       cfg.Now,
		retention: cfg.Retention,
		buckets:   make(map[string]*bucket),
		leases:    make(map[string]*lease),
		nextSweep: minBucketSweep,
	}
}

type leaseState int

const (
	leaseOpen leaseState = iota
	leaseExpired
	leaseSettled
	leaseCancelled
)

type lease struct {
	id     string
	claims []Claim
	amount int64
	ttl    time.Duration
	state  leaseState
	actual int64 // valid once settled

	// due is when an open lease expires, or when any other lease is forgotten.
	due   time.Time
	index int // position in the heap
}

// Reserve implements Store.
func (m *Memory) Reserve(ctx context.Context, req ReserveRequest) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if err := req.Validate(); err != nil {
		return "", err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.collect(now)

	for _, c := range req.Claims {
		m.bucket(c, now).setLimit(c.Limit)
	}
	// Check every key before holding on any of them.
	if denied := m.check(req.Claims, req.Amount, now, false); denied != nil {
		return "", denied
	}

	for _, c := range req.Claims {
		m.buckets[c.Key].held += req.Amount
	}
	m.nextID++
	l := &lease{
		id:     strconv.FormatUint(m.nextID, 10),
		claims: append([]Claim(nil), req.Claims...),
		amount: req.Amount,
		ttl:    req.TTL,
		due:    now.Add(req.TTL),
	}
	m.leases[l.id] = l
	heap.Push(&m.schedule, l)
	return l.id, nil
}

// Extend implements Store.
func (m *Memory) Extend(ctx context.Context, leaseID string, total int64, force bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if total <= 0 {
		return fmt.Errorf("limit: total must be positive, got %d", total)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.collect(now)

	l, ok := m.leases[leaseID]
	if !ok {
		return ErrUnknownLease
	}
	switch l.state {
	case leaseExpired:
		return ErrLeaseExpired
	case leaseSettled, leaseCancelled:
		return ErrLeaseClosed
	}

	if extra := total - l.amount; extra > 0 {
		for _, c := range l.claims {
			if most := m.bucket(c, now).ceiling(force); total > most {
				return fmt.Errorf("%w: key %q allows %d, requested a total of %d", ErrTooLarge, c.Key, most, total)
			}
		}
		if denied := m.check(l.claims, extra, now, force); denied != nil {
			return denied
		}
		for _, c := range l.claims {
			m.buckets[c.Key].held += extra
		}
		l.amount = total
	}
	l.due = now.Add(l.ttl)
	heap.Fix(&m.schedule, l.index)
	return nil
}

// Settle implements Store.
func (m *Memory) Settle(_ context.Context, leaseID string, actual int64) error {
	if actual < 0 {
		return fmt.Errorf("limit: actual cost must not be negative, got %d", actual)
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.collect(now)

	l, ok := m.leases[leaseID]
	if !ok {
		return ErrUnknownLease
	}
	switch l.state {
	case leaseSettled:
		if l.actual == actual {
			return nil
		}
		return ErrLeaseClosed
	case leaseCancelled:
		return ErrLeaseClosed
	}
	for _, c := range l.claims {
		b := m.bucket(c, now) // before releasing, so a key in use keeps its limit
		if l.state == leaseOpen {
			b.held -= l.amount
		}
		b.used = addSaturating(b.used, actual)
	}
	l.actual = actual
	m.finish(l, leaseSettled, now)
	return nil
}

// Cancel implements Store.
func (m *Memory) Cancel(_ context.Context, leaseID string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.collect(now)

	l, ok := m.leases[leaseID]
	if !ok {
		return ErrUnknownLease
	}
	switch l.state {
	case leaseOpen:
		m.release(l)
		m.finish(l, leaseCancelled, now)
	case leaseExpired:
		m.finish(l, leaseCancelled, now)
	}
	return nil
}

// Usage reports a key's settled usage that has not drained yet, and the amount
// held by running leases.
func (m *Memory) Usage(key string) (used, held int64) {
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	m.collect(now)
	b, ok := m.buckets[key]
	if !ok {
		return 0, 0
	}
	b.advance(now)
	return b.used, b.held
}

// bucket returns the claim's bucket drained up to now, creating it if needed.
func (m *Memory) bucket(c Claim, now time.Time) *bucket {
	b, ok := m.buckets[c.Key]
	if !ok {
		b = &bucket{limit: c.Limit, last: now}
		m.buckets[c.Key] = b
	}
	b.advance(now)
	if b.used == 0 && b.held == 0 {
		b.setLimit(c.Limit) // an idle bucket is the same as a new one
	}
	return b
}

// check returns nil if amount more units fit on every claim, or else the denial
// expected to last longest. amount must be at most each key's ceiling.
func (m *Memory) check(claims []Claim, amount int64, now time.Time, overdraft bool) *DeniedError {
	var denied *DeniedError
	for _, c := range claims {
		b := m.bucket(c, now)
		if amount <= b.available(b.ceiling(overdraft)) {
			continue
		}
		if d := b.deny(c.Key, amount, b.ceiling(overdraft)); denied == nil || d.longerThan(denied) {
			denied = d
		}
	}
	return denied
}

// release gives back an open lease's hold. Its buckets exist, because a bucket
// with a hold is never swept.
func (m *Memory) release(l *lease) {
	for _, c := range l.claims {
		m.buckets[c.Key].held -= l.amount
	}
}

// finish records a lease's outcome and schedules it to be forgotten.
func (m *Memory) finish(l *lease, state leaseState, at time.Time) {
	l.state = state
	l.due = at.Add(m.retention)
	heap.Fix(&m.schedule, l.index)
}

// collect expires overdue leases, forgets old ones and drops idle buckets.
func (m *Memory) collect(now time.Time) {
	for len(m.schedule) > 0 && !now.Before(m.schedule[0].due) {
		l := m.schedule[0]
		if l.state == leaseOpen {
			m.release(l)
			m.finish(l, leaseExpired, l.due)
			continue
		}
		heap.Pop(&m.schedule)
		delete(m.leases, l.id)
	}

	// Sweeping only when the count has doubled keeps the cost per call constant
	// on average.
	if len(m.buckets) < m.nextSweep {
		return
	}
	for key, b := range m.buckets {
		b.advance(now)
		if b.used == 0 && b.held == 0 {
			delete(m.buckets, key)
		}
	}
	m.nextSweep = max(minBucketSweep, 2*len(m.buckets))
}

// leaseHeap orders leases by due time.
type leaseHeap []*lease

func (h leaseHeap) Len() int           { return len(h) }
func (h leaseHeap) Less(i, j int) bool { return h[i].due.Before(h[j].due) }
func (h leaseHeap) Swap(i, j int) {
	h[i], h[j] = h[j], h[i]
	h[i].index, h[j].index = i, j
}

func (h *leaseHeap) Push(x any) {
	l := x.(*lease)
	l.index = len(*h)
	*h = append(*h, l)
}

func (h *leaseHeap) Pop() any {
	old := *h
	l := old[len(old)-1]
	old[len(old)-1] = nil
	*h = old[:len(old)-1]
	return l
}
