// Package limiter implements a token bucket whose state is shared between
// processes through Redis, plus the pieces needed to survive losing Redis.
package limiter

import (
	"context"
	"math"
	"time"
)

// Config describes one bucket: it holds at most Burst tokens and gains Rate
// tokens per second. A request costs one token.
type Config struct {
	Rate  float64
	Burst float64
}

// Source says which component made a decision.
type Source string

const (
	SourceRedis  Source = "redis"  // the shared bucket
	SourceLocal  Source = "local"  // this process's share of the limit
	SourceOpen   Source = "open"   // Redis down, everything allowed
	SourceClosed Source = "closed" // Redis down, everything refused
)

// Decision is the answer for one request.
type Decision struct {
	Allowed    bool
	Remaining  int           // whole tokens left
	Extra      int           // tokens taken on top of this one, for the caller to spend
	RetryAfter time.Duration // zero when allowed
	Source     Source
}

// Limiter decides whether a request for key may proceed now.
type Limiter interface {
	Allow(ctx context.Context, key string) (Decision, error)
}

// refill returns the tokens present after elapsed time, capped at Burst.
func (c Config) refill(tokens float64, elapsed time.Duration) float64 {
	if elapsed < 0 {
		elapsed = 0
	}
	return math.Min(c.Burst, tokens+elapsed.Seconds()*c.Rate)
}

// retryAfter is the wait until a bucket holding tokens (<1) reaches one.
func (c Config) retryAfter(tokens float64) time.Duration {
	return time.Duration(math.Ceil((1 - tokens) / c.Rate * float64(time.Second)))
}
