package limiter

import (
	"context"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"
)

// Naive is deliberately broken. It does the same arithmetic as the Lua script
// but in Go, with a network round trip between the read and the write. Two
// requests that read before either writes both spend the same token.
//
// It exists so the load test can show the race. Do not use it.
type Naive struct {
	client *redis.Client
	cfg    Config
}

func NewNaive(client *redis.Client, cfg Config) *Naive {
	return &Naive{client: client, cfg: cfg}
}

func (n *Naive) Allow(ctx context.Context, key string) (Decision, error) {
	key = "naive:" + key

	// 1. Read.
	pipe := n.client.Pipeline()
	nowCmd := pipe.Time(ctx)
	stateCmd := pipe.HMGet(ctx, key, "tokens", "ts")
	if _, err := pipe.Exec(ctx); err != nil {
		return Decision{}, err
	}
	now := nowCmd.Val()
	tokens, last := n.cfg.Burst, now
	if s, ok := stateCmd.Val()[0].(string); ok {
		tokens, _ = strconv.ParseFloat(s, 64)
	}
	if s, ok := stateCmd.Val()[1].(string); ok {
		us, _ := strconv.ParseInt(s, 10, 64)
		last = time.UnixMicro(us)
	}

	// 2. Decide. Other requests are reading the same value right now.
	tokens = n.cfg.refill(tokens, now.Sub(last))
	if tokens < 1 {
		return Decision{RetryAfter: n.cfg.retryAfter(tokens), Source: SourceRedis}, nil
	}
	tokens--

	// 3. Write, erasing whatever anyone else wrote since step 1.
	pipe = n.client.Pipeline()
	pipe.HSet(ctx, key, "tokens", tokens, "ts", now.UnixMicro())
	pipe.Expire(ctx, key, time.Minute)
	if _, err := pipe.Exec(ctx); err != nil {
		return Decision{}, err
	}
	return Decision{Allowed: true, Remaining: int(tokens), Source: SourceRedis}, nil
}
