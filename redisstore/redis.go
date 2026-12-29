// Package redisstore is a limit.Store backed by Redis, for sharing limits
// between servers. It makes the same decisions as limit.Memory.
package redisstore

import (
	"context"
	"crypto/rand"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/redis/go-redis/v9"

	"github.com/dazkool223/limit"
)

// DefaultPrefix starts every Redis key. The braces keep all keys in one slot,
// which Redis Cluster needs for operations over several keys.
const DefaultPrefix = "{limit}:"

// maxUnits is the largest whole number that Redis scripts handle exactly.
const maxUnits = 1 << 53

//go:embed script.lua
var source string

var script = redis.NewScript(source)

// Config configures a Store. The zero value is usable.
type Config struct {
	// Prefix starts every Redis key. It defaults to DefaultPrefix. Servers that
	// share limits must use the same prefix.
	Prefix string

	// Retention is how long a finished or expired lease is remembered. It
	// defaults to limit.DefaultRetention. See limit.MemoryConfig.
	Retention time.Duration

	// Now replaces the Redis server's clock, for tests and simulations. Leave it
	// nil otherwise, so that all servers share one clock.
	Now func() time.Time
}

// Store keeps limiter state in Redis. It is safe for concurrent use.
//
// If Redis cannot be reached, methods return its error, so work is refused
// unless the caller decides otherwise.
type Store struct {
	client redis.UniversalClient
	cfg    Config
}

var _ limit.Store = (*Store)(nil)

// New returns a Store that uses client. The caller still owns client.
func New(client redis.UniversalClient, cfg Config) *Store {
	if cfg.Prefix == "" {
		cfg.Prefix = DefaultPrefix
	}
	if cfg.Retention <= 0 {
		cfg.Retention = limit.DefaultRetention
	}
	return &Store{client: client, cfg: cfg}
}

// Reserve implements limit.Store.
func (s *Store) Reserve(ctx context.Context, req limit.ReserveRequest) (string, error) {
	if err := req.Validate(); err != nil {
		return "", err
	}
	// The ID is chosen here so that a retry after a lost reply is recognised.
	var raw [16]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("limit: %w", err)
	}
	id := hex.EncodeToString(raw[:])

	args := []any{id, req.Amount, micros(req.TTL)}
	for _, c := range req.Claims {
		over := c.Limit.Overdraft
		if over == limit.Unlimited {
			over = -1
		}
		if c.Limit.Max > maxUnits || over > maxUnits {
			return "", fmt.Errorf("limit: key %q has a limit above %d, the most Redis can count exactly", c.Key, int64(maxUnits))
		}
		args = append(args, c.Key, c.Limit.Max, int64(c.Limit.Per), over)
	}
	if _, err := s.run(ctx, "reserve", args...); err != nil {
		return "", err
	}
	return id, nil
}

// Extend implements limit.Store.
func (s *Store) Extend(ctx context.Context, leaseID string, req limit.ExtendRequest) error {
	if err := req.Validate(); err != nil {
		return err
	}
	if req.Total > maxUnits {
		return fmt.Errorf("limit: cannot reserve %d units: the most Redis can count exactly is %d", req.Total, int64(maxUnits))
	}
	_, err := s.run(ctx, "extend", leaseID, req.Total, min(req.Used, maxUnits), req.Force)
	return err
}

// Settle implements limit.Store. Costs above 2^53 are charged as 2^53.
func (s *Store) Settle(ctx context.Context, leaseID string, actual int64) error {
	if actual < 0 {
		return fmt.Errorf("limit: actual cost must not be negative, got %d", actual)
	}
	_, err := s.run(ctx, "settle", leaseID, min(actual, maxUnits))
	return err
}

// Cancel implements limit.Store.
func (s *Store) Cancel(ctx context.Context, leaseID string) error {
	_, err := s.run(ctx, "cancel", leaseID)
	return err
}

// Usage reports a key's settled usage that has not drained yet, and the amount
// held by running leases.
func (s *Store) Usage(ctx context.Context, key string) (used, held int64, err error) {
	reply, err := s.run(ctx, "usage", key)
	if err != nil {
		return 0, 0, err
	}
	n, err := ints(reply[1:])
	if err != nil || len(n) != 2 {
		return 0, 0, fmt.Errorf("limit: unexpected reply from Redis: %q", reply)
	}
	return n[0], n[1], nil
}

// run executes one operation and turns its reply into an error.
func (s *Store) run(ctx context.Context, op string, args ...any) ([]string, error) {
	now := ""
	if s.cfg.Now != nil {
		now = strconv.FormatInt(s.cfg.Now().UnixMicro(), 10)
	}
	argv := append([]any{op, s.cfg.Prefix, now, micros(s.cfg.Retention)}, args...)
	// The one declared key routes the script to the right cluster node.
	reply, err := script.Run(ctx, s.client, []string{s.cfg.Prefix}, argv...).StringSlice()
	if err != nil {
		return nil, fmt.Errorf("limit: redis: %w", err)
	}
	if len(reply) == 0 {
		return nil, errors.New("limit: empty reply from Redis")
	}
	switch reply[0] {
	case "ok":
		return reply, nil
	case "unknown":
		return nil, limit.ErrUnknownLease
	case "expired":
		return nil, limit.ErrLeaseExpired
	case "closed":
		return nil, limit.ErrLeaseClosed
	case "toolarge":
		if len(reply) == 4 {
			return nil, fmt.Errorf("%w: key %q allows %s, requested to hold %s", limit.ErrTooLarge, reply[1], reply[2], reply[3])
		}
	case "denied":
		if len(reply) != 10 {
			break
		}
		n, err := ints(reply[2:])
		if err != nil {
			break
		}
		if n[2] < 0 {
			n[2] = limit.Unlimited
		}
		return nil, &limit.DeniedError{
			Key:        reply[1],
			Limit:      limit.Limit{Max: n[0], Per: time.Duration(n[1]), Overdraft: n[2]},
			Used:       n[3],
			Held:       n[4],
			Requested:  n[7],
			RetryKnown: n[5] == 1,
			RetryAfter: fromMicros(n[6]),
		}
	}
	return nil, fmt.Errorf("limit: unexpected reply from Redis: %q", reply)
}

// micros rounds up, so that a short TTL never becomes zero.
func micros(d time.Duration) int64 {
	n := d.Microseconds()
	if d%time.Microsecond > 0 {
		n++
	}
	return n
}

func fromMicros(n int64) time.Duration {
	const most = int64(1<<63-1) / int64(time.Microsecond)
	return time.Duration(min(n, most)) * time.Microsecond
}

func ints(s []string) ([]int64, error) {
	out := make([]int64, len(s))
	for i, v := range s {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil {
			return nil, err
		}
		out[i] = n
	}
	return out, nil
}
