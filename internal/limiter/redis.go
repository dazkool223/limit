package limiter

import (
	"context"
	_ "embed"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
)

//go:embed token_bucket.lua
var tokenBucketSource string

// Run sends EVALSHA and falls back to EVAL on NOSCRIPT. That matters after a
// Redis restart, which empties the script cache.
var tokenBucket = redis.NewScript(tokenBucketSource)

// Redis is the shared limiter. Every instance pointing at the same Redis draws
// from the same buckets.
type Redis struct {
	client redis.Scripter
	cfg    Config
}

func NewRedis(client redis.Scripter, cfg Config) *Redis {
	return &Redis{client: client, cfg: cfg}
}

func (r *Redis) Allow(ctx context.Context, key string) (Decision, error) {
	res, err := tokenBucket.Run(ctx, r.client, []string{"rl:" + key}, r.cfg.Rate, r.cfg.Burst).Int64Slice()
	if err != nil {
		return Decision{}, fmt.Errorf("token bucket script: %w", err)
	}
	if len(res) != 3 {
		return Decision{}, fmt.Errorf("token bucket script: want 3 values, got %d", len(res))
	}
	return Decision{
		Allowed:    res[0] == 1,
		Remaining:  int(res[1]),
		RetryAfter: time.Duration(res[2]) * time.Microsecond,
		Source:     SourceRedis,
	}, nil
}

// NewClient returns a Redis client tuned for a rate limiter, where a late
// answer is worth less than no answer.
func NewClient(addr string, timeout time.Duration) *redis.Client {
	return redis.NewClient(&redis.Options{
		Addr: addr,
		// A timed-out script may still have run. Retrying it could charge the
		// client twice, so fail once and let the fallback decide.
		MaxRetries:            -1,
		DialTimeout:           timeout,
		ReadTimeout:           timeout,
		WriteTimeout:          timeout,
		PoolTimeout:           timeout,
		ContextTimeoutEnabled: true,
	})
}
