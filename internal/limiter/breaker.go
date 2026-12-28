package limiter

import (
	"sync"
	"time"
)

type breakerState int

const (
	stateClosed   breakerState = iota // calls go through
	stateOpen                         // calls are skipped
	stateHalfOpen                     // one probe is in flight
)

// breaker stops callers from waiting on a Redis that is not answering. Without
// it, every request during an outage would pay the full Redis timeout.
type breaker struct {
	threshold int           // consecutive failures that open it
	cooldown  time.Duration // how long to skip calls before probing
	now       func() time.Time

	mu       sync.Mutex
	state    breakerState
	failures int
	openedAt time.Time
}

// acquire reports whether the caller may try Redis. When it returns ok, the
// caller must pass probe back to report.
func (b *breaker) acquire() (probe, ok bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	switch b.state {
	case stateClosed:
		return false, true
	case stateOpen:
		if b.now().Sub(b.openedAt) < b.cooldown {
			return false, false
		}
		// Exactly one caller gets here per cooldown. The rest see half-open.
		b.state = stateHalfOpen
		return true, true
	default:
		return false, false
	}
}

// report records the outcome and says whether the breaker opened or closed.
func (b *breaker) report(probe bool, err error) (changed bool) {
	b.mu.Lock()
	defer b.mu.Unlock()

	if probe {
		if err != nil {
			b.state, b.openedAt = stateOpen, b.now()
			return false // still down, not news
		}
		b.state, b.failures = stateClosed, 0
		return true
	}
	// A slow call that started before the breaker opened. Only the probe may
	// decide what happens next.
	if b.state != stateClosed {
		return false
	}
	if err == nil {
		b.failures = 0
		return false
	}
	b.failures++
	if b.failures < b.threshold {
		return false
	}
	b.state, b.openedAt = stateOpen, b.now()
	return true
}
