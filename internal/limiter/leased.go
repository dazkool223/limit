package limiter

import (
	"context"
	"sync"
	"time"
)

// minLeaseTTL is how long an idle lease is kept at least.
const minLeaseTTL = 10 * time.Second

// BatchLimiter can take several tokens in one call. It grants between one and n
// of them, or refuses. Decision.Extra counts the ones after the first.
type BatchLimiter interface {
	Limiter
	AllowBatch(ctx context.Context, key string, n int) (Decision, error)
}

// Leased takes tokens from the shared bucket a few at a time and spends them
// from memory, so most requests skip the round trip to Redis.
//
// Tokens leave the shared bucket before they are spent, so instances can never
// overspend it together. What changes is timing: tokens an instance holds can be
// spent later, on top of a bucket that has refilled since. Over any window that
// is at most one lease per instance more than the bucket alone would allow.
//
// It wraps Resilient, not the other way around. Otherwise a request served from
// memory would tell the circuit breaker that Redis is fine.
type Leased struct {
	next BatchLimiter
	size int           // tokens per call to next
	ttl  time.Duration // idle leases are dropped after this
	now  func() time.Time

	mu        sync.Mutex // guards everything below, never held during a call
	leases    map[string]*lease
	nextSweep time.Time
}

type lease struct {
	tokens      int       // taken from the shared bucket, not yet spent
	remaining   int       // what the shared bucket held after the last call
	deniedUntil time.Time // the shared bucket has no token before this
	fetching    bool      // someone is already asking for a batch
	expires     time.Time
}

// LeaseSize caps a wanted lease so that all instances together hold at most
// half the burst. Larger leases would leave too little for the others.
func (c Config) LeaseSize(want, instances int) int {
	return max(1, min(want, int(c.Burst)/(2*max(1, instances))))
}

func NewLeased(next BatchLimiter, cfg Config, instances, size int) *Leased {
	size = cfg.LeaseSize(size, instances)
	// Dropping a lease wastes its tokens. Waiting at least as long as the bucket
	// takes to refill them keeps the waste below the refill rate.
	refill := time.Duration(float64(instances*size) / cfg.Rate * float64(time.Second))
	return &Leased{
		next: next, size: size, ttl: max(minLeaseTTL, refill), now: time.Now,
		leases: make(map[string]*lease),
	}
}

func (l *Leased) Allow(ctx context.Context, key string) (Decision, error) {
	d, e, n := l.fromMemory(key)
	if n == 0 {
		return d, nil
	}
	d, err := l.next.AllowBatch(ctx, key, n)

	l.mu.Lock()
	defer l.mu.Unlock()
	if n > 1 {
		e.fetching = false
	}
	// Fallback decisions say nothing about the shared bucket.
	if err != nil || d.Source != SourceRedis {
		return d, err
	}
	if !d.Allowed {
		e.deniedUntil = l.now().Add(d.RetryAfter)
		return d, nil
	}
	e.tokens += d.Extra
	e.remaining = d.Remaining
	d.Remaining, d.Extra = e.remaining+e.tokens, 0
	return d, nil
}

// fromMemory decides without a call when it can. Otherwise n is the number of
// tokens to ask for: a full lease, or one if a lease is already on its way.
func (l *Leased) fromMemory(key string) (d Decision, e *lease, n int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.now()
	l.sweep(now)

	e, ok := l.leases[key]
	if !ok {
		e = &lease{}
		l.leases[key] = e
	}
	e.expires = now.Add(l.ttl)
	switch {
	case e.tokens > 0:
		e.tokens--
		return Decision{Allowed: true, Remaining: e.remaining + e.tokens, Source: SourceRedis}, e, 0
	case now.Before(e.deniedUntil):
		// Tokens only appear with time, so asking earlier cannot help.
		return Decision{RetryAfter: e.deniedUntil.Sub(now), Source: SourceRedis}, e, 0
	case e.fetching || l.size == 1:
		return Decision{}, e, 1
	}
	e.fetching = true
	return Decision{}, e, l.size
}

// sweep forgets idle keys so the map does not grow forever.
func (l *Leased) sweep(now time.Time) {
	if now.Before(l.nextSweep) {
		return
	}
	l.nextSweep = now.Add(sweepEvery)
	for k, e := range l.leases {
		if !e.fetching && now.After(e.expires) {
			delete(l.leases, k)
		}
	}
}
