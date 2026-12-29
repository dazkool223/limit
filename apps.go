package limit

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"go.yaml.in/yaml/v3"
)

// Mode decides what gives way when a key runs short of quota.
type Mode string

const (
	// Strict holds the most a call may use from the start. Calls are rejected
	// more often, but never run out of quota midway.
	Strict Mode = "strict"

	// Balanced holds a little and extends as the call goes. When there is no
	// room left it uses a small overdraft, then cuts the call off.
	Balanced Mode = "balanced"

	// Finish is Balanced without a cap on the overdraft, so running calls finish
	// and the key goes into debt.
	Finish Mode = "finish"
)

// ErrCutOff means a running call must stop. The wrapped error says why.
var ErrCutOff = errors.New("limit: call cut off")

const (
	// callTTL is how long a call's hold lasts after it was last renewed.
	callTTL = 2 * time.Minute

	// renewEvery is the least time between renewals, so that a stream of small
	// Use calls does not turn into a stream of store calls.
	renewEvery = 10 * time.Second
)

// Apps limits calls from several apps, each with its own limit and mode. It is
// safe for concurrent use.
type Apps struct {
	limiter *Limiter
	apps    map[string]app
	now     func() time.Time
}

// Option changes how Apps behaves.
type Option func(*Apps)

// WithClock replaces time.Now, for tests and simulations.
func WithClock(now func() time.Time) Option {
	return func(a *Apps) { a.now = now }
}

type app struct {
	limit   Limit
	initial int64 // held when a call starts
	step    int64 // least added when a call outgrows its hold
	perCall int64 // most one call may use
}

// newApp derives every setting from the limit and mode. The proportions are
// starting points, not measured optima.
func newApp(l Limit, mode Mode) (app, error) {
	a := app{
		limit:   l,
		initial: max(1, l.Max/10),
		step:    max(1, l.Max/20),
		perCall: max(1, l.Max/5*2),
	}
	switch mode {
	case Strict:
		a.initial = a.perCall
	case Balanced, "":
		a.limit.Overdraft = l.Max / 10
	case Finish:
		a.limit.Overdraft = Unlimited
	default:
		return app{}, fmt.Errorf("unknown mode %q: want strict, balanced or finish", mode)
	}
	return a, nil
}

// LoadApps reads a YAML config file. See ParseApps.
func LoadApps(path string, store Store, opts ...Option) (*Apps, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("limit: %w", err)
	}
	return ParseApps(data, store, opts...)
}

// ParseApps reads a YAML config. Each app has a limit, written as an amount per
// sec, min, hour or day, and optionally a mode, which defaults to balanced:
//
//	apps:
//	  chatbot:
//	    limit: 10000/min
//	  invoices:
//	    limit: 30000/min
//	    mode: strict
func ParseApps(data []byte, store Store, opts ...Option) (*Apps, error) {
	var cfg struct {
		Apps map[string]struct {
			Limit string
			Mode  Mode
		}
	}
	dec := yaml.NewDecoder(bytes.NewReader(data))
	dec.KnownFields(true) // so that a typo is an error, not a default
	if err := dec.Decode(&cfg); err != nil {
		return nil, fmt.Errorf("limit: reading config: %w", err)
	}
	if len(cfg.Apps) == 0 {
		return nil, errors.New("limit: config has no apps")
	}

	apps := make(map[string]app, len(cfg.Apps))
	for name, c := range cfg.Apps {
		if name == "" || strings.Contains(name, "/") {
			return nil, fmt.Errorf("limit: app name %q must not be empty or contain a slash", name)
		}
		l, err := parseLimit(c.Limit)
		if err != nil {
			return nil, fmt.Errorf("limit: app %q: %w", name, err)
		}
		if apps[name], err = newApp(l, c.Mode); err != nil {
			return nil, fmt.Errorf("limit: app %q: %w", name, err)
		}
	}

	limiter, err := New(Config{
		Store: store,
		Policy: func(key string) (Limit, bool) {
			name, _, _ := strings.Cut(key, "/")
			a, ok := apps[name]
			return a.limit, ok
		},
		LeaseTTL: callTTL,
	})
	if err != nil {
		return nil, err
	}
	a := &Apps{limiter: limiter, apps: apps, now: time.Now}
	for _, opt := range opts {
		opt(a)
	}
	return a, nil
}

func parseLimit(s string) (Limit, error) {
	units := map[string]time.Duration{
		"sec": time.Second, "min": time.Minute, "hour": time.Hour, "day": 24 * time.Hour,
	}
	amount, unit, _ := strings.Cut(s, "/")
	n, err := strconv.ParseInt(strings.TrimSpace(amount), 10, 64)
	per, ok := units[strings.TrimSpace(unit)]
	if err != nil || n <= 0 || !ok {
		return Limit{}, fmt.Errorf("invalid limit %q: want an amount per sec, min, hour or day, such as 10000/min", s)
	}
	return Limit{Max: n, Per: per}, nil
}

// Start admits a call from an app, or returns a *DeniedError. Calls with the
// same app and key share one limit. What a key stands for is up to the caller;
// use "" to share the limit across the whole app.
func (a *Apps) Start(ctx context.Context, appName, key string) (*Call, error) {
	cfg, ok := a.apps[appName]
	if !ok {
		return nil, fmt.Errorf("limit: unknown app %q", appName)
	}
	renewed := a.now()
	lease, err := a.limiter.Reserve(ctx, cfg.initial, appName+"/"+key)
	if err != nil {
		return nil, err
	}
	return &Call{app: cfg, lease: lease, now: a.now, renewed: renewed}, nil
}

// Call is one admitted call. End it with Close or Settle. It is safe for
// concurrent use.
type Call struct {
	app   app
	lease *Lease
	now   func() time.Time

	mu      sync.Mutex
	used    int64
	renewed time.Time // when the lease's TTL last restarted
	cut     error     // set once the call has been cut off
	closed  bool
}

// Use records n more units, extending the call's hold when needed. An error
// matching ErrCutOff means the call must stop. The n units are counted even
// then, so a call can overrun its hold by at most one Use.
func (c *Call) Use(n int64) error {
	if n < 0 {
		return fmt.Errorf("limit: usage must not be negative, got %d", n)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return ErrLeaseClosed
	}
	c.used = addSaturating(c.used, n)
	if c.cut != nil {
		return c.cut
	}
	if c.used > c.app.perCall {
		c.cut = fmt.Errorf("%w: used %d, the most one call may use is %d", ErrCutOff, c.used, c.app.perCall)
		return c.cut
	}

	var err error
	now := c.now()
	if held := c.lease.Reserved(); c.used > held {
		err = c.lease.ForceExtend(min(max(c.app.step, c.used-held), c.app.perCall-held))
	} else if now.Sub(c.renewed) >= renewEvery {
		err = c.lease.Renew() // shows that the call is still running
	} else {
		return nil
	}
	if err == nil {
		c.renewed = now
	}
	if errors.Is(err, ErrDenied) || errors.Is(err, ErrLeaseExpired) || errors.Is(err, ErrUnknownLease) {
		c.cut = fmt.Errorf("%w: %w", ErrCutOff, err)
		return c.cut
	}
	return err
}

// Settle ends the call and charges actual instead of the recorded usage. Use it
// when Use was given estimates and the real cost is now known.
func (c *Call) Settle(actual int64) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if err := c.lease.Settle(actual); err != nil {
		return err
	}
	c.closed = true
	return nil
}

// Close ends the call and charges the usage recorded by Use. It does nothing if
// the call has already ended, so it is safe to defer.
func (c *Call) Close() error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.closed {
		return nil
	}
	if err := c.lease.Settle(c.used); err != nil {
		return err
	}
	c.closed = true
	return nil
}
