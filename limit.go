// Package limit is a rate limiter for work whose cost is only known once it
// has finished. Callers reserve an upper estimate before starting, then settle
// at the actual cost, which returns whatever was not used.
package limit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"strings"
	"sync"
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

	// Overdraft is how far past Max running work may go with ForceExtend. New
	// reservations can never use it. Unlimited removes the cap.
	Overdraft int64
}

// Unlimited is an Overdraft with no cap.
const Unlimited int64 = math.MaxInt64

// ceiling is the most that running work can take a key to.
func (l Limit) ceiling() int64 { return addSaturating(l.Max, l.Overdraft) }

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
	// released. Extending a lease restarts it. Set it above the longest time the
	// work can go without extending or settling.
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
	return &Lease{store: l.store, ctx: context.WithoutCancel(ctx), id: id, reserved: estimate}, nil
}

// Lease is a reservation that has been admitted. End it with Settle or Cancel.
// It is safe for concurrent use.
type Lease struct {
	store Store
	ctx   context.Context
	id    string

	mu       sync.Mutex // serializes extensions
	reserved int64
}

// ID identifies the lease within its store.
func (l *Lease) ID() string { return l.id }

// Reserved is what the lease has reserved in all: the estimate plus any
// extensions, including units already used.
func (l *Lease) Reserved() int64 {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.reserved
}

// Extend adds n units to the hold on every key, or on none, and restarts the
// lease's TTL. Call it before the work goes past what is reserved.
//
// If there is no room the error is a *DeniedError and the lease is unchanged.
// The caller can then stop the work and settle, or call ForceExtend to finish it.
func (l *Lease) Extend(n int64) error { return l.extend(n, 0, false) }

// ForceExtend is Extend with access to each key's Overdraft. Going past Max
// blocks new work on the key until enough usage has drained. It is denied once
// the overdraft is used up too.
func (l *Lease) ForceExtend(n int64) error { return l.extend(n, 0, true) }

func (l *Lease) extend(n, used int64, force bool) error {
	if n <= 0 {
		return fmt.Errorf("limit: extension must be positive, got %d", n)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	if n > math.MaxInt64-l.reserved {
		return errors.New("limit: extension overflows the reservation")
	}
	total := l.reserved + n
	if err := l.store.Extend(l.ctx, l.id, ExtendRequest{Total: total, Used: used, Force: force}); err != nil {
		return err
	}
	l.reserved = total
	return nil
}

// Record reports how many units the work has used so far, in total, and restarts
// the lease's TTL. Recorded units start to drain at once instead of when the
// lease ends, so long work should call it every few seconds. They stay charged
// if the lease is cancelled or expires.
func (l *Lease) Record(used int64) error {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.store.Extend(l.ctx, l.id, ExtendRequest{Total: l.reserved, Used: used})
}

// Settle replaces the hold with the actual cost. See Store.Settle.
func (l *Lease) Settle(actual int64) error { return l.store.Settle(l.ctx, l.id, actual) }

// Cancel releases the hold without charging more than was recorded. It does nothing after Settle, so
// it is safe to defer. See Store.Cancel.
func (l *Lease) Cancel() error { return l.store.Cancel(l.ctx, l.id) }
