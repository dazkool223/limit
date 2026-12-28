package limiter

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"
)

// fakeBatch hands out tokens the way Redis does and records what it was asked.
type fakeBatch struct {
	mu     sync.Mutex
	tokens int
	retry  time.Duration
	source Source
	down   map[string]bool // keys whose calls fail
	asked  []int
	block  chan struct{} // when set, the first call waits here
}

func (f *fakeBatch) Allow(ctx context.Context, key string) (Decision, error) {
	return f.AllowBatch(ctx, key, 1)
}

func (f *fakeBatch) AllowBatch(_ context.Context, key string, n int) (Decision, error) {
	f.mu.Lock()
	first := len(f.asked) == 0
	f.asked = append(f.asked, n)
	f.mu.Unlock()
	if first && f.block != nil {
		<-f.block
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	if f.down[key] {
		return Decision{}, errors.New("connection refused")
	}
	source := f.source
	if source == "" {
		source = SourceRedis
	}
	if f.tokens < 1 {
		return Decision{RetryAfter: f.retry, Source: source}, nil
	}
	got := min(n, f.tokens)
	f.tokens -= got
	return Decision{Allowed: true, Remaining: f.tokens, Extra: got - 1, Source: source}, nil
}

func (f *fakeBatch) calls() []int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return append([]int(nil), f.asked...)
}

func allowed(t *testing.T, l Limiter, key string) bool {
	t.Helper()
	d, err := l.Allow(context.Background(), key)
	if err != nil {
		t.Fatal(err)
	}
	return d.Allowed
}

func TestRedisBatchTakesUpToN(t *testing.T) {
	l, key := NewRedis(testRedis(t), Config{Rate: 0.001, Burst: 10}), uniqueKey(t)
	for _, want := range []Decision{
		{Allowed: true, Extra: 7, Remaining: 2, Source: SourceRedis},
		{Allowed: true, Extra: 1, Remaining: 0, Source: SourceRedis}, // only 2 were left
	} {
		if d, err := l.AllowBatch(context.Background(), key, 8); err != nil || d != want {
			t.Fatalf("got %+v, %v; want %+v", d, err, want)
		}
	}
	if d, _ := l.AllowBatch(context.Background(), key, 8); d.Allowed || d.Extra != 0 {
		t.Fatalf("empty bucket gave %+v", d)
	}
}

func TestLeaseSavesCalls(t *testing.T) {
	f := &fakeBatch{tokens: 100}
	l := NewLeased(f, Config{Rate: 100, Burst: 50}, 3, 8)
	for range 16 {
		if !allowed(t, l, "k") {
			t.Fatal("denied")
		}
	}
	if got := f.calls(); len(got) != 2 {
		t.Fatalf("16 requests made %d calls, want 2", len(got))
	}
}

// Instances may strand tokens for a moment, but none may be invented or lost.
func TestLeasedInstancesShareExactlyOneBucket(t *testing.T) {
	key := uniqueKey(t)
	var instances []Limiter
	for range 3 {
		instances = append(instances, NewLeased(NewRedis(testRedis(t), frozen), frozen, 3, 8))
	}
	total := hammer(t, key, 1000, instances...)
	if total > 50 {
		t.Fatalf("allowed %d, more than the bucket held", total)
	}
	for _, l := range instances {
		for allowed(t, l, key) {
			total++
		}
	}
	if total != 50 {
		t.Fatalf("allowed %d in total, want exactly 50", total)
	}
	calls := 0
	for _, l := range instances {
		if len(l.(*Leased).leases) == 1 {
			calls++
		}
	}
	if calls != 3 {
		t.Fatalf("%d of 3 instances track the key", calls)
	}
}

func TestDenialIsRememberedUntilRetryAfter(t *testing.T) {
	now := time.Unix(1000, 0)
	f := &fakeBatch{retry: 10 * time.Millisecond}
	l := NewLeased(f, Config{Rate: 100, Burst: 50}, 3, 8)
	l.now = func() time.Time { return now }

	allowed(t, l, "k")
	now = now.Add(4 * time.Millisecond)
	d, _ := l.Allow(context.Background(), "k")
	if d.Allowed || d.RetryAfter != 6*time.Millisecond {
		t.Fatalf("got %+v, want denied with 6ms to go", d)
	}
	if n := len(f.calls()); n != 1 {
		t.Fatalf("made %d calls, want 1", n)
	}
	f.tokens = 1
	now = now.Add(6 * time.Millisecond)
	if !allowed(t, l, "k") {
		t.Fatal("still denied after RetryAfter")
	}
}

// Requests that arrive while a lease is being fetched must neither wait for it
// nor take a batch each.
func TestConcurrentMissesTakeOneTokenAndDoNotWait(t *testing.T) {
	f := &fakeBatch{tokens: 100, block: make(chan struct{})}
	l := NewLeased(f, Config{Rate: 100, Burst: 50}, 3, 8)
	done := make(chan struct{})
	go func() { defer close(done); l.Allow(context.Background(), "k") }()
	for len(f.calls()) == 0 {
		time.Sleep(time.Millisecond)
	}
	second := make(chan struct{})
	go func() { defer close(second); l.Allow(context.Background(), "k") }()
	select {
	case <-second:
	case <-time.After(2 * time.Second):
		t.Error("the second request waited for the first")
	}
	close(f.block)
	<-done
	if got := f.calls(); len(got) != 2 || got[0] != 8 || got[1] != 1 {
		t.Fatalf("asked for %v, want [8 1]", got)
	}
}

func TestFallbackDecisionsAreNotLeased(t *testing.T) {
	f := &fakeBatch{tokens: 100, source: SourceLocal}
	l := NewLeased(f, Config{Rate: 100, Burst: 50}, 3, 8)
	for range 3 {
		allowed(t, l, "k")
	}
	if n := len(f.calls()); n != 3 {
		t.Fatalf("made %d calls, want 3", n)
	}
}

// Leases being spent for one client must not look like Redis answering, or the
// breaker would never see enough failures in a row to open.
func TestLeasesDoNotHideAnOutage(t *testing.T) {
	f := &fakeBatch{tokens: 100, down: map[string]bool{"b": true}}
	r := NewResilient(f, Config{Rate: 0.003, Burst: 30}, ResilientOptions{
		Mode: FailLocal, Instances: 3, Timeout: time.Second, Threshold: 3,
		Cooldown: time.Minute, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	l := NewLeased(r, Config{Rate: 0.003, Burst: 60}, 3, 8)
	for range 6 {
		allowed(t, l, "a")
		allowed(t, l, "b")
	}
	if n := len(f.calls()); n != 4 { // one lease for a, three failures for b
		t.Fatalf("made %d calls, want 4", n)
	}
}

// The breaker's probe runs in the background and its answer is thrown away, so
// a batch taken by it would be lost.
func TestProbeTakesOneToken(t *testing.T) {
	f := &fakeBatch{tokens: 100, down: map[string]bool{"k": true}}
	r := NewResilient(f, Config{Rate: 100, Burst: 50}, ResilientOptions{
		Mode: FailLocal, Instances: 3, Timeout: time.Second, Threshold: 1,
		Cooldown: time.Millisecond, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
	r.AllowBatch(context.Background(), "k", 8) // opens the breaker
	time.Sleep(5 * time.Millisecond)
	r.AllowBatch(context.Background(), "k", 8) // starts the probe
	for deadline := time.Now().Add(2 * time.Second); len(f.calls()) < 2 && time.Now().Before(deadline); {
		time.Sleep(time.Millisecond)
	}
	if got := f.calls(); len(got) != 2 || got[0] != 8 || got[1] != 1 {
		t.Fatalf("asked for %v, want [8 1]", got)
	}
}

func TestIdleLeasesAreDropped(t *testing.T) {
	now := time.Unix(1000, 0)
	f := &fakeBatch{tokens: 100}
	l := NewLeased(f, Config{Rate: 100, Burst: 50}, 3, 8)
	l.now = func() time.Time { return now }
	allowed(t, l, "a")
	now = now.Add(l.ttl + sweepEvery)
	allowed(t, l, "b")
	if _, ok := l.leases["a"]; ok || len(l.leases) != 1 {
		t.Fatalf("have %d leases, want only b", len(l.leases))
	}
}

func TestLeaseSizeLeavesHalfTheBurst(t *testing.T) {
	c := Config{Rate: 100, Burst: 50}
	for _, tc := range []struct{ want, instances, size int }{
		{4, 3, 4}, {20, 3, 8}, {20, 100, 1}, {1, 3, 1},
	} {
		if got := c.LeaseSize(tc.want, tc.instances); got != tc.size {
			t.Errorf("LeaseSize(%d, %d) = %d, want %d", tc.want, tc.instances, got, tc.size)
		}
	}
}
