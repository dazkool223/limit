package limiter

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
)

// testRedis needs a real Redis, because the Lua script's atomicity is the thing
// under test and a fake would only prove the fake is atomic.
func testRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		t.Skip("REDIS_ADDR not set; run `make test`")
	}
	c := NewClient(addr, 2*time.Second)
	t.Cleanup(func() { c.Close() })
	if err := c.Ping(context.Background()).Err(); err != nil {
		t.Fatalf("redis at %s: %v", addr, err)
	}
	return c
}

func uniqueKey(t *testing.T) string {
	return fmt.Sprintf("%s-%d", t.Name(), time.Now().UnixNano())
}

// hammer sends n concurrent requests spread over several limiters, the way a
// load balancer spreads them over instances, and counts the allowed ones.
func hammer(t *testing.T, key string, n int, limiters ...Limiter) int {
	t.Helper()
	var allowed atomic.Int64
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := range n {
		l := limiters[i%len(limiters)]
		wg.Go(func() {
			<-start
			d, err := l.Allow(context.Background(), key)
			if err != nil {
				t.Error(err)
			}
			if d.Allowed {
				allowed.Add(1)
			}
		})
	}
	close(start)
	wg.Wait()
	return int(allowed.Load())
}

// A refill this slow adds nothing during a test, so counts are exact.
var frozen = Config{Rate: 0.001, Burst: 50}

func TestRedisExactUnderConcurrencyAcrossInstances(t *testing.T) {
	var instances []Limiter
	for range 3 {
		instances = append(instances, NewRedis(testRedis(t), frozen))
	}
	if got := hammer(t, uniqueKey(t), 1000, instances...); got != 50 {
		t.Fatalf("allowed %d of 1000, want exactly 50", got)
	}
}

func TestRedisRefillsAndExpires(t *testing.T) {
	c := testRedis(t)
	ctx, key := context.Background(), uniqueKey(t)
	l := NewRedis(c, Config{Rate: 20, Burst: 1})

	if d, _ := l.Allow(ctx, key); !d.Allowed {
		t.Fatal("first request denied")
	}
	d, err := l.Allow(ctx, key)
	if err != nil || d.Allowed {
		t.Fatalf("second request: %+v, %v; want denied", d, err)
	}
	if d.RetryAfter <= 0 || d.RetryAfter > 50*time.Millisecond {
		t.Fatalf("RetryAfter = %v, want within (0, 50ms]", d.RetryAfter)
	}
	time.Sleep(d.RetryAfter)
	if d, _ := l.Allow(ctx, key); !d.Allowed {
		t.Fatal("denied after waiting RetryAfter")
	}
	if ttl := c.PTTL(ctx, "rl:"+key).Val(); ttl <= 0 || ttl > 2*time.Second {
		t.Fatalf("ttl = %v, want the refill time plus a second", ttl)
	}
}

func TestRedisSurvivesScriptFlush(t *testing.T) {
	c := testRedis(t)
	ctx, key := context.Background(), uniqueKey(t)
	l := NewRedis(c, frozen)
	for range 2 {
		if _, err := l.Allow(ctx, key); err != nil {
			t.Fatal(err)
		}
		if err := c.ScriptFlush(ctx).Err(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestLocalExactUnderConcurrency(t *testing.T) {
	if got := hammer(t, "k", 1000, NewLocal(frozen)); got != 50 {
		t.Fatalf("allowed %d of 1000, want exactly 50", got)
	}
}

func TestLocalRefillAndSweep(t *testing.T) {
	now := time.Unix(1000, 0)
	l := NewLocal(Config{Rate: 10, Burst: 2})
	l.now = func() time.Time { return now }
	allow := func(key string) bool { d, _ := l.Allow(context.Background(), key); return d.Allowed }

	if !allow("a") || !allow("a") || allow("a") {
		t.Fatal("want a burst of exactly 2")
	}
	now = now.Add(100 * time.Millisecond)
	if !allow("a") || allow("a") {
		t.Fatal("want exactly 1 token after 100ms")
	}
	now = now.Add(sweepEvery)
	allow("b")
	if _, ok := l.buckets["a"]; ok {
		t.Fatal("full bucket was not swept")
	}
}

func TestShare(t *testing.T) {
	if got := (Config{Rate: 90, Burst: 30}).Share(3); got != (Config{Rate: 30, Burst: 10}) {
		t.Fatalf("got %+v", got)
	}
	if got := (Config{Rate: 90, Burst: 1}).Share(3); got.Burst != 1 {
		t.Fatalf("burst %v would refuse everything", got.Burst)
	}
}

func TestBreaker(t *testing.T) {
	now := time.Unix(1000, 0)
	b := &breaker{threshold: 2, cooldown: time.Second, now: func() time.Time { return now }}
	fail := errors.New("down")

	b.report(false, fail)
	b.report(false, nil) // a success resets the streak
	b.report(false, fail)
	if _, ok := b.acquire(); !ok {
		t.Fatal("opened before two consecutive failures")
	}
	if !b.report(false, fail) {
		t.Fatal("did not open at the threshold")
	}
	if _, ok := b.acquire(); ok {
		t.Fatal("allowed a call during cooldown")
	}

	now = now.Add(time.Second)
	probe, ok := b.acquire()
	if !probe || !ok {
		t.Fatal("no probe after cooldown")
	}
	if _, ok := b.acquire(); ok {
		t.Fatal("second caller got through while probing")
	}
	b.report(false, nil) // a straggler from before the outage
	if _, ok := b.acquire(); ok {
		t.Fatal("straggler closed the breaker")
	}
	b.report(true, fail)
	if _, ok := b.acquire(); ok {
		t.Fatal("failed probe did not restart the cooldown")
	}

	now = now.Add(time.Second)
	probe, _ = b.acquire()
	b.report(probe, nil)
	if probe, ok := b.acquire(); probe || !ok {
		t.Fatal("successful probe did not close the breaker")
	}
}

// fakeShared stands in for Redis when only its failures matter.
type fakeShared struct {
	hang  bool
	down  atomic.Bool
	calls atomic.Int64
}

func (f *fakeShared) Allow(ctx context.Context, _ string) (Decision, error) {
	f.calls.Add(1)
	if f.hang {
		<-ctx.Done()
		return Decision{}, ctx.Err()
	}
	if f.down.Load() {
		return Decision{}, errors.New("connection refused")
	}
	return Decision{Allowed: true, Source: SourceRedis}, ctx.Err()
}

func (f *fakeShared) AllowBatch(ctx context.Context, key string, _ int) (Decision, error) {
	return f.Allow(ctx, key)
}

func resilient(shared BatchLimiter, mode FailureMode) *Resilient {
	return NewResilient(shared, Config{Rate: 0.003, Burst: 30}, ResilientOptions{
		Mode: mode, Instances: 3, Timeout: 20 * time.Millisecond,
		Threshold: 3, Cooldown: time.Minute, Logger: slog.New(slog.NewTextHandler(io.Discard, nil)),
	})
}

func TestFailureModes(t *testing.T) {
	for _, tc := range []struct {
		mode   FailureMode
		want   int
		source Source
	}{
		{FailLocal, 10, SourceLocal}, // a third of the burst of 30
		{FailOpen, 100, SourceOpen},
		{FailClosed, 0, SourceClosed},
	} {
		t.Run(string(tc.mode), func(t *testing.T) {
			f := &fakeShared{}
			f.down.Store(true)
			r := resilient(f, tc.mode)
			if got := hammer(t, "k", 100, r); got != tc.want {
				t.Errorf("allowed %d of 100, want %d", got, tc.want)
			}
			if d, _ := r.Allow(context.Background(), "k"); d.Source != tc.source {
				t.Errorf("source = %s, want %s", d.Source, tc.source)
			}
		})
	}
}

func TestHungRedisStopsCostingTime(t *testing.T) {
	f := &fakeShared{hang: true}
	r := resilient(f, FailLocal)
	start := time.Now()
	for range 100 {
		r.Allow(context.Background(), "k")
	}
	// Three timeouts open the breaker. The other 97 calls must not wait.
	if took := time.Since(start); took > time.Second {
		t.Errorf("100 calls took %v", took)
	}
	if n := f.calls.Load(); n != 3 {
		t.Errorf("redis was called %d times, want 3", n)
	}
}

func TestClientHangupIsNotARedisFailure(t *testing.T) {
	r := resilient(&fakeShared{}, FailLocal)
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	for range 10 {
		if d, _ := r.Allow(ctx, "k"); d.Source != SourceRedis {
			t.Fatalf("source = %s; a cancelled request opened the breaker", d.Source)
		}
	}
}

func TestProbeDoesNotDelayRequestsAndRecovers(t *testing.T) {
	f := &fakeShared{}
	f.down.Store(true)
	r := resilient(f, FailLocal)
	r.breaker.cooldown = 10 * time.Millisecond
	hammer(t, "k", 10, r) // opens the breaker

	f.down.Store(false)
	time.Sleep(15 * time.Millisecond)
	if d, _ := r.Allow(context.Background(), "k"); d.Source != SourceLocal {
		t.Fatalf("source = %s; the request waited for the probe", d.Source)
	}
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if d, _ := r.Allow(context.Background(), "k"); d.Source == SourceRedis {
			return
		}
		time.Sleep(time.Millisecond)
	}
	t.Fatal("never went back to redis")
}
