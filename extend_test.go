package limit

import (
	"errors"
	"math"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestSmallReservationLeavesRoomForOthers(t *testing.T) {
	l, m, _ := setup(t)
	a := reserve(t, l, 1000, "user:1")
	b := reserve(t, l, 5000, "user:1")
	noErr(t, a.Extend(4000))
	if a.Reserved() != 5000 {
		t.Fatalf("Reserved = %d, want 5000", a.Reserved())
	}

	// The key is full, so A cannot grow until B hands something back.
	var d *DeniedError
	if err := a.Extend(1000); !errors.As(err, &d) || d.RetryKnown {
		t.Fatalf("got %v, want a denial with unknown retry", err)
	}
	if a.Reserved() != 5000 {
		t.Fatalf("a denied Extend changed Reserved to %d", a.Reserved())
	}
	wantUsage(t, m, "user:1", 0, 10_000)

	noErr(t, b.Settle(500))
	noErr(t, a.Extend(1000))
	noErr(t, a.Settle(6000))
	wantUsage(t, m, "user:1", 6500, 0)
}

func TestExtendIsAllOrNothing(t *testing.T) {
	l, m, _ := setup(t)
	a := reserve(t, l, 1000, "org:a", "user:1")
	reserve(t, l, 8000, "user:1")
	if err := a.Extend(2000); !errors.Is(err, ErrDenied) {
		t.Fatalf("got %v, want ErrDenied", err)
	}
	wantUsage(t, m, "org:a", 0, 1000)
	wantUsage(t, m, "user:1", 0, 9000)
}

func TestForceExtendBlocksNewWork(t *testing.T) {
	l, m, clock := setup(t)
	a := reserve(t, l, 5000, "user:1")
	b := reserve(t, l, 5000, "user:1")
	noErr(t, a.ForceExtend(1000))
	wantUsage(t, m, "user:1", 0, 11_000)

	// The overdraft is shared by the whole key and now used up.
	if err := b.ForceExtend(1); !errors.Is(err, ErrDenied) {
		t.Fatalf("got %v, want ErrDenied", err)
	}
	wantUsage(t, m, "user:1", 0, 11_000)

	noErr(t, b.Settle(5000))
	noErr(t, a.Settle(6000))
	wantUsage(t, m, "user:1", 11_000, 0)
	if d := denied(t, l, 1, "user:1"); d.RetryAfter != 6006*time.Millisecond { // 1,001 must drain
		t.Fatalf("RetryAfter = %v", d.RetryAfter)
	}
	clock.advance(6006 * time.Millisecond)
	reserve(t, l, 1, "user:1")
}

func TestExtendRestartsTTL(t *testing.T) {
	l, m, clock := setup(t)
	a := reserve(t, l, 1000, "user:1")
	clock.advance(testTTL - 1)
	noErr(t, a.Extend(1000))
	clock.advance(testTTL - 1)
	wantUsage(t, m, "user:1", 0, 2000)
	clock.advance(1)
	wantUsage(t, m, "user:1", 0, 0)
}

func TestDeniedExtendDoesNotRestartTTL(t *testing.T) {
	l, m, clock := setup(t)
	a := reserve(t, l, 10_000, "org:a", "user:1")
	clock.advance(testTTL - 1)
	if err := a.Extend(1); !errors.Is(err, ErrTooLarge) {
		t.Fatalf("got %v, want ErrTooLarge", err)
	}
	clock.advance(1)
	wantUsage(t, m, "user:1", 0, 0)
}

func TestExtendAfterTheLeaseEnded(t *testing.T) {
	l, m, clock := setup(t)
	settled := reserve(t, l, 100, "user:1")
	noErr(t, settled.Settle(100))
	cancelled := reserve(t, l, 100, "user:1")
	noErr(t, cancelled.Cancel())
	for _, a := range []*Lease{settled, cancelled} {
		for _, extend := range []func(int64) error{a.Extend, a.ForceExtend} {
			if err := extend(1); !errors.Is(err, ErrLeaseClosed) {
				t.Errorf("got %v, want ErrLeaseClosed", err)
			}
		}
	}

	expired := reserve(t, l, 100, "user:2")
	clock.advance(testTTL)
	if err := expired.ForceExtend(1); !errors.Is(err, ErrLeaseExpired) {
		t.Errorf("got %v, want ErrLeaseExpired", err)
	}
	noErr(t, expired.Settle(150))
	wantUsage(t, m, "user:2", 150, 0)

	clock.advance(testRetention)
	if err := expired.Extend(1); !errors.Is(err, ErrUnknownLease) {
		t.Errorf("got %v, want ErrUnknownLease", err)
	}
}

func TestRepeatedStoreExtendIsSafe(t *testing.T) {
	l, m, _ := setup(t)
	a := reserve(t, l, 1000, "user:1")
	noErr(t, m.Extend(ctx, a.ID(), ExtendRequest{Total: 3000}))
	noErr(t, m.Extend(ctx, a.ID(), ExtendRequest{Total: 3000}))
	noErr(t, m.Extend(ctx, a.ID(), ExtendRequest{Total: 2000})) // a delayed earlier call
	wantUsage(t, m, "user:1", 0, 3000)
}

func TestInvalidExtend(t *testing.T) {
	l, m, _ := setup(t)
	a := reserve(t, l, 1000, "user:1")
	reserve(t, l, 1000, "user:1")
	for _, n := range []int64{0, -1, math.MaxInt64, math.MaxInt64 - 1000} {
		if a.ForceExtend(n) == nil {
			t.Errorf("ForceExtend(%d): want an error", n)
		}
	}
	wantUsage(t, m, "user:1", 0, 2000)
}

func TestConcurrentExtendsNeverOverAdmit(t *testing.T) {
	l, m, _ := setup(t)
	leases := []*Lease{reserve(t, l, 100, "org:a", "user:1"), reserve(t, l, 100, "user:1", "org:a")}
	var ok atomic.Int64
	var wg sync.WaitGroup
	for i := 0; i < 200; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if leases[i%2].Extend(100) == nil {
				ok.Add(1)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 98 { // 10,000 less the first 200
		t.Errorf("%d extensions admitted, want 98", ok.Load())
	}
	if sum := leases[0].Reserved() + leases[1].Reserved(); sum != 10_000 {
		t.Errorf("leases hold %d, want 10,000", sum)
	}
	wantUsage(t, m, "user:1", 0, 10_000)
}

func TestRecordedUsageDrainsWhileWorkRuns(t *testing.T) {
	l, m, clock := setup(t)
	a := reserve(t, l, 8000, "org:a", "user:1")
	noErr(t, a.Record(3000))
	wantUsage(t, m, "user:1", 3000, 5000)
	noErr(t, a.Record(3000)) // repeated
	noErr(t, a.Record(1000)) // delayed
	wantUsage(t, m, "user:1", 3000, 5000)

	clock.advance(12 * time.Second) // drains 2,000
	wantUsage(t, m, "user:1", 1000, 5000)
	noErr(t, a.Settle(4000)) // 1,000 more than was recorded
	wantUsage(t, m, "user:1", 2000, 0)
	wantUsage(t, m, "org:a", 1000, 0) // drains 3,000 in that time
}

func TestSettleBelowRecordedUsageGivesBack(t *testing.T) {
	l, m, clock := setup(t)
	a := reserve(t, l, 5000, "user:1")
	noErr(t, a.Record(4000))
	noErr(t, a.Settle(2500))
	wantUsage(t, m, "user:1", 2500, 0)

	b := reserve(t, l, 5000, "user:2")
	noErr(t, b.Record(4000))
	clock.advance(18 * time.Second) // 1,000 left
	noErr(t, b.Settle(0))
	wantUsage(t, m, "user:2", 0, 0)
}

func TestRecordedUsageSurvivesCancelAndCrash(t *testing.T) {
	l, m, clock := setup(t)
	a := reserve(t, l, 5000, "org:a", "user:1")
	noErr(t, a.Record(2000))
	noErr(t, a.Cancel())
	wantUsage(t, m, "user:1", 2000, 0)

	b := reserve(t, l, 8000, "user:2")
	noErr(t, b.Record(7000))
	clock.advance(testTTL) // crashed; 5,000 has drained
	wantUsage(t, m, "user:2", 2000, 0)
	noErr(t, b.Settle(7500)) // it was only slow
	wantUsage(t, m, "user:2", 2500, 0)
}

func TestDeniedExtendStillRecordsUsage(t *testing.T) {
	l, m, _ := setup(t)
	a := reserve(t, l, 1000, "user:1")
	reserve(t, l, 9000, "user:1")
	if err := m.Extend(ctx, a.ID(), ExtendRequest{Total: 1500, Used: 1100}); !errors.Is(err, ErrDenied) {
		t.Fatalf("got %v, want ErrDenied", err)
	}
	wantUsage(t, m, "user:1", 1100, 9000)
	noErr(t, a.Settle(1100))
	wantUsage(t, m, "user:1", 1100, 9000)
}

// A lease that has used all it reserved holds nothing, so its key can go idle
// and be dropped while the lease is still open.
func TestFullyUsedLeaseOnAnIdleKey(t *testing.T) {
	l, m, clock := setup(t)
	for _, end := range []func(*Lease) error{
		func(a *Lease) error { return a.Settle(100) },
		func(a *Lease) error { return a.Cancel() },
		func(a *Lease) error { return a.Extend(50) },
		func(a *Lease) error { clock.advance(testTTL); return nil },
	} {
		a := reserve(t, l, 100, "user:1")
		noErr(t, a.Record(100))
		clock.advance(time.Second)
		m.mu.Lock()
		m.nextSweep = 0
		m.collect(clock.t)
		swept := len(m.buckets) == 0
		m.mu.Unlock()
		if !swept {
			t.Fatal("the idle bucket was kept")
		}
		noErr(t, end(a))
		m.Usage("user:1")
		noErr(t, a.Cancel())
	}
	wantUsage(t, m, "user:1", 0, 0)
}
