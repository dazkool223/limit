package limit

import (
	"context"
	"errors"
	"fmt"
	"math"
	"time"
)

var (
	// ErrDenied matches every *DeniedError under errors.Is.
	ErrDenied = errors.New("limit: denied")

	// ErrTooLarge means the amount exceeds a limit's Max, so retrying cannot help.
	ErrTooLarge = errors.New("limit: amount exceeds the limit's maximum")

	// ErrLeaseClosed means the lease was already cancelled, or was already
	// settled at a different cost.
	ErrLeaseClosed = errors.New("limit: lease already closed")

	// ErrLeaseExpired means the lease can no longer be extended because its hold
	// was already released. It can still be settled.
	ErrLeaseExpired = errors.New("limit: lease expired")

	// ErrUnknownLease means the store never issued the lease or has forgotten it.
	ErrUnknownLease = errors.New("limit: unknown lease")
)

// Store holds limiter state. Each method must be atomic as a whole: two
// concurrent Reserve calls must never both be admitted into the same room.
type Store interface {
	// Reserve holds req.Amount on every claim or on none, and returns a lease ID.
	Reserve(ctx context.Context, req ReserveRequest) (string, error)

	// Extend raises the lease's hold to total on every key or on none, and
	// restarts its TTL. A total at or below the current hold only restarts the
	// TTL, so repeating a call is safe. If force is set, the hold may also use
	// each limit's Overdraft. A failed Extend changes nothing.
	Extend(ctx context.Context, leaseID string, total int64, force bool) error

	// Settle releases the lease's hold and charges actual to each of its keys.
	//
	// An actual above the reserved amount is charged in full, which can put a
	// key into debt. A lease that has expired is still charged, because the work
	// happened. Repeating a Settle with the same cost does nothing and succeeds.
	Settle(ctx context.Context, leaseID string, actual int64) error

	// Cancel releases the lease's hold without charging. It does nothing if the
	// lease was already settled or cancelled.
	Cancel(ctx context.Context, leaseID string) error
}

// Claim is one key and the limit that applies to it.
type Claim struct {
	Key   string
	Limit Limit
}

// ReserveRequest asks for Amount units on every claim.
type ReserveRequest struct {
	Claims []Claim
	Amount int64
	TTL    time.Duration
}

// Validate reports whether the request is well formed and could ever fit. Stores
// call it before touching any state.
func (r ReserveRequest) Validate() error {
	if len(r.Claims) == 0 {
		return errors.New("limit: at least one key is required")
	}
	if r.Amount <= 0 {
		return fmt.Errorf("limit: amount must be positive, got %d", r.Amount)
	}
	if r.TTL <= 0 {
		return fmt.Errorf("limit: lease TTL must be positive, got %v", r.TTL)
	}
	seen := make(map[string]struct{}, len(r.Claims))
	for _, c := range r.Claims {
		if c.Limit.Max <= 0 || c.Limit.Per <= 0 {
			return fmt.Errorf("limit: key %q needs a positive Max and Per", c.Key)
		}
		if c.Limit.Overdraft < 0 {
			return fmt.Errorf("limit: key %q has a negative Overdraft", c.Key)
		}
		if _, dup := seen[c.Key]; dup {
			return fmt.Errorf("limit: key %q given twice", c.Key)
		}
		seen[c.Key] = struct{}{}
	}
	for _, c := range r.Claims {
		if r.Amount > c.Limit.Max {
			return fmt.Errorf("%w: key %q allows %d, requested %d", ErrTooLarge, c.Key, c.Limit.Max, r.Amount)
		}
	}
	return nil
}

// DeniedError explains why a reservation did not fit. If several limits were
// short, it describes the one expected to take longest to clear.
type DeniedError struct {
	Key       string
	Limit     Limit
	Used      int64 // settled usage that has not drained yet; above Limit.Max when in debt
	Held      int64 // reserved by leases still running
	Requested int64

	// RetryAfter is when this amount will fit, assuming nothing else is admitted
	// and running leases stay within their estimates. It is only meaningful if
	// RetryKnown is true.
	RetryAfter time.Duration

	// RetryKnown is false when the request cannot fit until running leases end,
	// which the limiter cannot predict.
	RetryKnown bool
}

func (e *DeniedError) Error() string {
	retry := "retry once running leases end"
	if e.RetryKnown {
		retry = fmt.Sprintf("retry after %v", e.RetryAfter)
	}
	return fmt.Sprintf("limit: denied by %q: requested %d, limit %d per %v, used %d, held %d; %s",
		e.Key, e.Requested, e.Limit.Max, e.Limit.Per, e.Used, e.Held, retry)
}

// Is reports a match for ErrDenied.
func (e *DeniedError) Is(target error) bool { return target == ErrDenied }

// longerThan orders denials by how long they are expected to block.
func (e *DeniedError) longerThan(o *DeniedError) bool {
	if e.RetryKnown != o.RetryKnown {
		return !e.RetryKnown
	}
	return e.RetryAfter > o.RetryAfter
}

func addSaturating(a, b int64) int64 {
	if a > math.MaxInt64-b {
		return math.MaxInt64
	}
	return a + b
}
