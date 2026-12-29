// Package limit is a rate limiter for work whose cost is only known once it
// has finished. Callers reserve an upper estimate before starting, then settle
// at the actual cost, which returns whatever was not used.
package limit

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
)

// DefaultLeaseTTL is how long a reservation is held when Config.LeaseTTL is zero.
const DefaultLeaseTTL = time.Minute

// Limit allows Max units, replenished continuously over Per.
//
// An idle key can spend Max at once, so any interval of length T can see up to
// Max + Max*T/Per units of settled usage.
type Limit struct {
	Max int64
	Per time.Duration
}

// Policy returns the limit for a key, or false if the key has none configured.
type Policy func(key string) (Limit, bool)

// ByPrefix looks limits up by the part of the key before the first colon, so
// "user:42" uses the limit stored under "user".
func ByPrefix(limits map[string]Limit) Policy {
	return func(key string) (Limit, bool) {
		prefix, _, _ := strings.Cut(key, ":")
		l, ok := limits[prefix]
		return l, ok
	}
}

// Config configures a Limiter. Store and Policy are required.
type Config struct {
	Store  Store
	Policy Policy

	// LeaseTTL is how long a reservation may stay unsettled before its hold is
	// released. Set it above the longest time the work can take.
	LeaseTTL time.Duration
}

// Limiter admits work against one or more limits. It is safe for concurrent use.
type Limiter struct {
	store  Store
	policy Policy
	ttl    time.Duration
}

// New returns a Limiter for cfg.
func New(cfg Config) (*Limiter, error) {
	if cfg.Store == nil {
		return nil, errors.New("limit: Config.Store is required")
	}
	if cfg.Policy == nil {
		return nil, errors.New("limit: Config.Policy is required")
	}
	if cfg.LeaseTTL < 0 {
		return nil, errors.New("limit: Config.LeaseTTL must not be negative")
	}
	if cfg.LeaseTTL == 0 {
		cfg.LeaseTTL = DefaultLeaseTTL
	}
	return &Limiter{store: cfg.Store, policy: cfg.Policy, ttl: cfg.LeaseTTL}, nil
}

// Reserve holds estimate units on every key, or on none of them. If a limit
// has no room the error is a *DeniedError. A key without a configured limit is
// an error, so a typo cannot silently disable limiting.
func (l *Limiter) Reserve(ctx context.Context, estimate int64, keys ...string) (*Lease, error) {
	claims := make([]Claim, len(keys))
	for i, key := range keys {
		lim, ok := l.policy(key)
		if !ok {
			return nil, fmt.Errorf("limit: no limit configured for key %q", key)
		}
		claims[i] = Claim{Key: key, Limit: lim}
	}
	id, err := l.store.Reserve(ctx, ReserveRequest{Claims: claims, Amount: estimate, TTL: l.ttl})
	if err != nil {
		return nil, err
	}
	// The hold must be released even if the caller's request was cancelled.
	return &Lease{store: l.store, ctx: context.WithoutCancel(ctx), id: id}, nil
}

// Lease is a reservation that has been admitted. End it with Settle or Cancel.
type Lease struct {
	store Store
	ctx   context.Context
	id    string
}

// ID identifies the lease within its store.
func (l *Lease) ID() string { return l.id }

// Settle replaces the hold with the actual cost. See Store.Settle.
func (l *Lease) Settle(actual int64) error { return l.store.Settle(l.ctx, l.id, actual) }

// Cancel releases the hold without charging. It does nothing after Settle, so
// it is safe to defer. See Store.Cancel.
func (l *Lease) Cancel() error { return l.store.Cancel(l.ctx, l.id) }
