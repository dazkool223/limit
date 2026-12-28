package limiter

import (
	"context"
	"math"
	"sync"
	"time"
)

const sweepEvery = 10 * time.Second

type bucket struct {
	tokens float64
	last   time.Time
}

// Local keeps buckets in process memory. It is the fallback while Redis is
// unreachable, and each instance runs one with its share of the global limit.
type Local struct {
	cfg Config
	now func() time.Time

	mu        sync.Mutex // guards everything below
	buckets   map[string]bucket
	nextSweep time.Time
}

func NewLocal(cfg Config) *Local {
	return &Local{cfg: cfg, now: time.Now, buckets: make(map[string]bucket)}
}

// Share splits a global limit evenly across instances. Burst never drops below
// one, because a bucket that cannot hold a whole token would refuse everything.
func (c Config) Share(instances int) Config {
	n := float64(max(1, instances))
	return Config{Rate: c.Rate / n, Burst: math.Max(1, c.Burst/n)}
}

func (l *Local) Allow(_ context.Context, key string) (Decision, error) {
	// The mutex does for goroutines what the Lua script does for processes: it
	// makes read, decide and write one step.
	l.mu.Lock()
	defer l.mu.Unlock()

	now := l.now()
	l.sweep(now)

	b, ok := l.buckets[key]
	if !ok {
		b = bucket{tokens: l.cfg.Burst, last: now}
	}
	tokens := l.cfg.refill(b.tokens, now.Sub(b.last))
	if tokens < 1 {
		return Decision{RetryAfter: l.cfg.retryAfter(tokens), Source: SourceLocal}, nil
	}
	l.buckets[key] = bucket{tokens: tokens - 1, last: now}
	return Decision{Allowed: true, Remaining: int(tokens - 1), Source: SourceLocal}, nil
}

// sweep drops full buckets so the map does not grow forever. A full bucket and
// a missing one behave the same, so this never changes a decision.
func (l *Local) sweep(now time.Time) {
	if now.Before(l.nextSweep) {
		return
	}
	l.nextSweep = now.Add(sweepEvery)
	for k, b := range l.buckets {
		if l.cfg.refill(b.tokens, now.Sub(b.last)) >= l.cfg.Burst {
			delete(l.buckets, k)
		}
	}
}
