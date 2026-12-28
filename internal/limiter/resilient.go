package limiter

import (
	"context"
	"fmt"
	"log/slog"
	"time"
)

// FailureMode is the policy for requests that Redis cannot decide.
type FailureMode string

const (
	// FailLocal enforces this instance's share of the limit from memory.
	FailLocal FailureMode = "local"
	// FailOpen lets everything through. Pick it when the limit is a courtesy.
	FailOpen FailureMode = "open"
	// FailClosed refuses everything. Pick it when the limit guards money or
	// something that must not be overrun.
	FailClosed FailureMode = "closed"
)

func ParseFailureMode(s string) (FailureMode, error) {
	switch m := FailureMode(s); m {
	case FailLocal, FailOpen, FailClosed:
		return m, nil
	}
	return "", fmt.Errorf("failure mode %q: want local, open or closed", s)
}

// Resilient asks the shared limiter first and applies a FailureMode when it
// cannot answer. It never returns an error.
type Resilient struct {
	shared  BatchLimiter
	local   *Local
	mode    FailureMode
	timeout time.Duration
	breaker *breaker
	log     *slog.Logger
}

type ResilientOptions struct {
	Mode      FailureMode
	Instances int           // how many app instances split the limit in FailLocal
	Timeout   time.Duration // budget for one Redis call
	Threshold int           // consecutive failures that open the breaker
	Cooldown  time.Duration // wait between probes while Redis is down
	Logger    *slog.Logger
}

func NewResilient(shared BatchLimiter, cfg Config, o ResilientOptions) *Resilient {
	return &Resilient{
		shared:  shared,
		local:   NewLocal(cfg.Share(o.Instances)),
		mode:    o.Mode,
		timeout: o.Timeout,
		breaker: &breaker{threshold: o.Threshold, cooldown: o.Cooldown, now: time.Now},
		log:     o.Logger,
	}
}

func (r *Resilient) Allow(ctx context.Context, key string) (Decision, error) {
	return r.AllowBatch(ctx, key, 1)
}

// AllowBatch asks the shared limiter for up to n tokens. A fallback decision
// always covers one.
func (r *Resilient) AllowBatch(ctx context.Context, key string, n int) (Decision, error) {
	probe, ok := r.breaker.acquire()
	switch {
	case probe:
		// Test the water in the background. If this request waited for the
		// answer, a few users per second would pay the full timeout for as long
		// as the outage lasts. Nobody sees the answer, so take a single token.
		go r.askShared(ctx, key, 1, probe)
	case ok:
		if d, err := r.askShared(ctx, key, n, probe); err == nil {
			return d, nil
		}
	}

	switch r.mode {
	case FailOpen:
		return Decision{Allowed: true, Source: SourceOpen}, nil
	case FailClosed:
		return Decision{RetryAfter: r.breaker.cooldown, Source: SourceClosed}, nil
	default:
		return r.local.Allow(ctx, key)
	}
}

// askShared calls the shared limiter and tells the breaker how it went.
//
// It detaches from the request's cancellation. Otherwise clients hanging up
// would look like Redis failures and could open the breaker. The timeout still
// bounds the call.
func (r *Resilient) askShared(ctx context.Context, key string, n int, probe bool) (Decision, error) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), r.timeout)
	defer cancel()
	d, err := r.shared.AllowBatch(ctx, key, n)
	if r.breaker.report(probe, err) {
		if err != nil {
			r.log.Warn("redis unavailable, using fallback", "mode", r.mode, "err", err)
		} else {
			r.log.Info("redis is back, using the shared limit")
		}
	}
	return d, err
}
