package limit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/rand"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

type fakeClock struct{ t time.Time }

func (c *fakeClock) now() time.Time          { return c.t }
func (c *fakeClock) advance(d time.Duration) { c.t = c.t.Add(d) }

const (
	testTTL       = 30 * time.Second
	testRetention = 5 * time.Minute
)

var ctx = context.Background()

// setup uses 10,000 per minute for users, with 1,000 of overdraft, and 15,000 per
// minute for orgs.
func setup(t *testing.T) (*Limiter, *Memory, *fakeClock) {
	t.Helper()
	clock := &fakeClock{t: time.Unix(1_700_000_000, 0)}
	store := NewMemory(MemoryConfig{Now: clock.now, Retention: testRetention})
	l, err := New(Config{
		Store: store,
		Policy: ByPrefix(map[string]Limit{
			"user": {Max: 10_000, Per: time.Minute, Overdraft: 1000},
			"org":  {Max: 15_000, Per: time.Minute},
		}),
		LeaseTTL: testTTL,
	})
	if err != nil {
		t.Fatal(err)
	}
	return l, store, clock
}

func reserve(t *testing.T, l *Limiter, n int64, keys ...string) *Lease {
	t.Helper()
	lease, err := l.Reserve(ctx, n, keys...)
	if err != nil {
		t.Fatalf("Reserve(%d, %v): %v", n, keys, err)
	}
	return lease
}

func denied(t *testing.T, l *Limiter, n int64, keys ...string) *DeniedError {
	t.Helper()
	_, err := l.Reserve(ctx, n, keys...)
	var d *DeniedError
	if !errors.As(err, &d) || !errors.Is(err, ErrDenied) {
		t.Fatalf("Reserve(%d, %v) = %v, want a DeniedError", n, keys, err)
	}
	return d
}

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantUsage(t *testing.T, m *Memory, key string, used, held int64) {
	t.Helper()
	if u, h := m.Usage(key); u != used || h != held {
		t.Fatalf("%s: used=%d held=%d, want used=%d held=%d", key, u, h, used, held)
	}
}

func TestReserveThenSettleReturnsUnusedQuota(t *testing.T) {
	l, m, _ := setup(t)
	a := reserve(t, l, 4000, "user:1")
	reserve(t, l, 4000, "user:1")
	denied(t, l, 4000, "user:1")

	noErr(t, a.Settle(500))
	wantUsage(t, m, "user:1", 500, 4000)
	reserve(t, l, 4000, "user:1")
	wantUsage(t, m, "user:1", 500, 8000)
}

func TestUsedDrainsButHeldDoesNot(t *testing.T) {
	l, m, clock := setup(t)
	noErr(t, reserve(t, l, 6000, "user:1").Settle(6000))
	reserve(t, l, 4000, "user:1")
	clock.advance(15 * time.Second)
	wantUsage(t, m, "user:1", 3500, 4000)
}

func TestCrashedWorkerReleasesHoldAtTTL(t *testing.T) {
	l, m, clock := setup(t)
	reserve(t, l, 10_000, "user:1", "org:a") // never settled
	clock.advance(testTTL - 1)
	denied(t, l, 1, "user:1")
	clock.advance(1)
	wantUsage(t, m, "user:1", 0, 0)
	wantUsage(t, m, "org:a", 0, 0)
	reserve(t, l, 10_000, "user:1")
}

func TestLateSettleIsStillCharged(t *testing.T) {
	l, m, clock := setup(t)
	slow := reserve(t, l, 8000, "user:1")
	clock.advance(testTTL)
	reserve(t, l, 8000, "user:1") // takes the quota the slow worker lost

	noErr(t, slow.Settle(8000))
	wantUsage(t, m, "user:1", 8000, 8000)
	denied(t, l, 1, "user:1")
}

func TestSettleAfterRetentionIsUnknown(t *testing.T) {
	l, m, clock := setup(t)
	a := reserve(t, l, 100, "user:1")
	clock.advance(testTTL + testRetention)
	if err := a.Settle(100); !errors.Is(err, ErrUnknownLease) {
		t.Fatalf("got %v, want ErrUnknownLease", err)
	}
	wantUsage(t, m, "user:1", 0, 0)
}

func TestOverrunBecomesDebt(t *testing.T) {
	l, m, clock := setup(t)
	noErr(t, reserve(t, l, 1000, "user:1").Settle(20_000))
	wantUsage(t, m, "user:1", 20_000, 0)

	d := denied(t, l, 1000, "user:1")
	if want := 66 * time.Second; !d.RetryKnown || d.RetryAfter != want { // 11,000 must drain
		t.Fatalf("RetryAfter = %v (known %v), want %v", d.RetryAfter, d.RetryKnown, want)
	}
	clock.advance(d.RetryAfter - 1)
	denied(t, l, 1000, "user:1")
	clock.advance(1)
	reserve(t, l, 1000, "user:1")
}

func TestClosingTwice(t *testing.T) {
	l, m, _ := setup(t)

	a := reserve(t, l, 4000, "user:1")
	noErr(t, a.Settle(500))
	noErr(t, a.Settle(500))
	noErr(t, a.Cancel())
	if err := a.Settle(600); !errors.Is(err, ErrLeaseClosed) {
		t.Fatalf("settle at another cost: got %v, want ErrLeaseClosed", err)
	}
	wantUsage(t, m, "user:1", 500, 0)

	b := reserve(t, l, 4000, "user:1")
	noErr(t, b.Cancel())
	noErr(t, b.Cancel())
	if err := b.Settle(100); !errors.Is(err, ErrLeaseClosed) {
		t.Fatalf("settle after cancel: got %v, want ErrLeaseClosed", err)
	}
	wantUsage(t, m, "user:1", 500, 0)
}

func TestSeveralKeysAreAllOrNothing(t *testing.T) {
	l, m, _ := setup(t)
	reserve(t, l, 9000, "user:1")
	if d := denied(t, l, 2000, "org:a", "user:1"); d.Key != "user:1" {
		t.Fatalf("denied by %q, want user:1", d.Key)
	}
	wantUsage(t, m, "org:a", 0, 0)
	wantUsage(t, m, "user:1", 0, 9000)

	noErr(t, reserve(t, l, 2000, "org:a", "user:2").Settle(700))
	wantUsage(t, m, "org:a", 700, 0)
	wantUsage(t, m, "user:2", 700, 0)
}

func TestDenialReportsLongestWait(t *testing.T) {
	l, _, _ := setup(t)
	noErr(t, reserve(t, l, 10_000, "user:1").Settle(10_000))
	noErr(t, reserve(t, l, 15_000, "org:a").Settle(15_000))
	// 3,000 takes 18s to drain from the user and 12s from the org.
	d := denied(t, l, 3000, "org:a", "user:1")
	if d.Key != "user:1" || d.RetryAfter != 18*time.Second {
		t.Fatalf("got %v", d)
	}

	// A wait on running leases has no known end, so it wins.
	reserve(t, l, 10_000, "user:2")
	d = denied(t, l, 3000, "user:1", "user:2")
	if d.Key != "user:2" || d.RetryKnown {
		t.Fatalf("got %v", d)
	}
}

func TestInvalidRequests(t *testing.T) {
	l, m, _ := setup(t)
	if _, err := l.Reserve(ctx, 10_001, "user:1"); !errors.Is(err, ErrTooLarge) || errors.Is(err, ErrDenied) {
		t.Errorf("oversized: got %v, want ErrTooLarge", err)
	}
	for name, call := range map[string]func() error{
		"zero":     func() error { _, err := l.Reserve(ctx, 0, "user:1"); return err },
		"negative": func() error { _, err := l.Reserve(ctx, -1, "user:1"); return err },
		"overdraft": func() error {
			_, err := m.Reserve(ctx, ReserveRequest{Claims: []Claim{{Key: "k", Limit: Limit{Max: 1, Per: 1, Overdraft: -1}}}, Amount: 1, TTL: 1})
			return err
		},
		"no keys":   func() error { _, err := l.Reserve(ctx, 1); return err },
		"duplicate": func() error { _, err := l.Reserve(ctx, 1, "user:1", "user:1"); return err },
		"no policy": func() error { _, err := l.Reserve(ctx, 1, "usr:1"); return err },
		"cancelled": func() error {
			c, cancel := context.WithCancel(ctx)
			cancel()
			_, err := l.Reserve(c, 1, "user:1")
			return err
		},
	} {
		if call() == nil {
			t.Errorf("%s: want an error", name)
		}
	}
	wantUsage(t, m, "user:1", 0, 0)

	a := reserve(t, l, 100, "user:1")
	if a.Settle(-1) == nil {
		t.Error("negative settle: want an error")
	}
	wantUsage(t, m, "user:1", 0, 100)
}

func TestDrainIsExactHoweverOftenItIsRead(t *testing.T) {
	l := Limit{Max: 7, Per: time.Second}
	start := time.Unix(0, 0)
	often := bucket{limit: l, used: 1000, last: start}
	once := often
	end := start
	for i := 0; i < 100_000; i++ {
		end = end.Add(333_333 * time.Nanosecond)
		often.advance(end)
	}
	once.advance(end)
	if often != once {
		t.Fatalf("often=%+v once=%+v", often, once)
	}
	if once.used != 1000-233 { // 33.3333s * 7/s = 233.3
		t.Fatalf("used = %d", once.used)
	}
}

func TestChangingALimitKeepsPartialDrain(t *testing.T) {
	b := bucket{limit: Limit{Max: 1, Per: 10 * time.Second}, used: 5}
	b.last = time.Unix(0, 0)
	b.advance(b.last.Add(5 * time.Second)) // half a unit
	b.setLimit(Limit{Max: 1, Per: 2 * time.Second})
	b.advance(b.last.Add(time.Second)) // the other half
	if b.used != 4 {
		t.Fatalf("used = %d, want 4", b.used)
	}
}

func TestExtremeValuesDoNotOverflow(t *testing.T) {
	clock := &fakeClock{t: time.Unix(0, 0)}
	m := NewMemory(MemoryConfig{Now: clock.now})
	req := ReserveRequest{
		Claims: []Claim{{Key: "k", Limit: Limit{Max: math.MaxInt64, Per: 1}}},
		Amount: math.MaxInt64, TTL: time.Hour,
	}
	id, err := m.Reserve(ctx, req)
	noErr(t, err)
	noErr(t, m.Settle(ctx, id, math.MaxInt64))
	noErr(t, func() error { clock.advance(math.MaxInt64); return nil }())
	wantUsage(t, m, "k", 0, 0)

	// Two maximal charges on a slow limit saturate instead of wrapping.
	req = ReserveRequest{Claims: []Claim{{Key: "s", Limit: Limit{Max: 1, Per: math.MaxInt64}}}, Amount: 1, TTL: time.Hour}
	id, err = m.Reserve(ctx, req)
	noErr(t, err)
	noErr(t, m.Settle(ctx, id, math.MaxInt64))
	_, err = m.Reserve(ctx, req)
	var d *DeniedError
	if !errors.As(err, &d) || d.Used != math.MaxInt64 || d.RetryAfter != math.MaxInt64 {
		t.Fatalf("got %v", err)
	}
}

func TestStateIsReclaimed(t *testing.T) {
	l, m, clock := setup(t)
	for i := 0; i < 5000; i++ {
		noErr(t, reserve(t, l, 10, fmt.Sprintf("user:%d", i)).Settle(10))
		clock.advance(time.Second)
	}
	if len(m.buckets) > minBucketSweep {
		t.Errorf("%d buckets kept", len(m.buckets))
	}
	if limit := int(testRetention/time.Second) + 1; len(m.leases) > limit || len(m.schedule) != len(m.leases) {
		t.Errorf("%d leases, %d scheduled, want at most %d", len(m.leases), len(m.schedule), limit)
	}
}

func TestConcurrentReservesNeverOverAdmit(t *testing.T) {
	l, m, _ := setup(t) // the clock never moves, so nothing drains
	var admitted atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 100; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			keys := []string{"org:a", "user:1"}
			if i%2 == 0 { // opposite orders would deadlock with per-key locks
				keys[0], keys[1] = keys[1], keys[0]
			}
			lease, err := l.Reserve(ctx, 300, keys...)
			if err != nil {
				return
			}
			admitted.Add(1)
			if err := lease.Settle(300); err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if n := admitted.Load(); n != 33 { // 10,000 / 300
		t.Errorf("admitted %d, want 33", n)
	}
	wantUsage(t, m, "user:1", 9900, 0)
	wantUsage(t, m, "org:a", 9900, 0)
}

// TestRandomOperationsKeepInvariants checks the guarantee: while leases settle
// on time and within their estimates, used+held never exceeds the limit.
func TestRandomOperationsKeepInvariants(t *testing.T) {
	type open struct {
		lease *Lease
		est   int64
		keys  []string
		due   time.Time
	}
	for seed := int64(0); seed < 50; seed++ {
		r := rand.New(rand.NewSource(seed))
		l, m, clock := setup(t)
		var running []open
		for step := 0; step < 2000; step++ {
			switch r.Intn(5) {
			case 0, 1:
				keys := []string{"org:a", fmt.Sprintf("user:%d", r.Intn(3))}
				est := 1 + r.Int63n(5000)
				if lease, err := l.Reserve(ctx, est, keys...); err == nil {
					running = append(running, open{lease, est, keys, clock.t.Add(testTTL)})
				} else if !errors.Is(err, ErrDenied) {
					t.Fatal(err)
				}
			case 2:
				if len(running) > 0 {
					i := r.Intn(len(running))
					o := running[i]
					running = append(running[:i], running[i+1:]...)
					if r.Intn(5) == 0 {
						noErr(t, o.lease.Cancel())
					} else {
						noErr(t, o.lease.Settle(r.Int63n(o.est+1)))
					}
				}
			case 4:
				if len(running) > 0 {
					o := &running[r.Intn(len(running))]
					n := 1 + r.Int63n(3000)
					if err := o.lease.Extend(n); err == nil {
						o.est += n
						o.due = clock.t.Add(testTTL)
					} else if !errors.Is(err, ErrDenied) && !errors.Is(err, ErrTooLarge) {
						t.Fatal(err)
					}
				}
			case 3:
				clock.advance(time.Duration(r.Int63n(int64(5 * time.Second))))
				kept := running[:0]
				for _, o := range running { // the rest crashed
					if clock.t.Before(o.due) {
						kept = append(kept, o)
					}
				}
				running = kept
			}

			held := map[string]int64{}
			for _, o := range running {
				for _, k := range o.keys {
					held[k] += o.est
				}
			}
			for key, limit := range map[string]int64{"org:a": 15_000, "user:0": 10_000, "user:1": 10_000, "user:2": 10_000} {
				u, h := m.Usage(key)
				if u < 0 || h != held[key] || u+h > limit {
					t.Fatalf("seed %d step %d %s: used=%d held=%d, want held=%d and a total of at most %d",
						seed, step, key, u, h, held[key], limit)
				}
			}
		}
	}
}
