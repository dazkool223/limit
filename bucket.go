package limit

import (
	"math"
	"math/bits"
	"time"
)

// bucket is the state of one key. used drains at Max per Per; held does not
// drain, because the work behind it has not finished.
//
// Arithmetic is integral so that results are exact and do not depend on how
// often the bucket is touched.
type bucket struct {
	limit Limit
	used  int64
	held  int64
	last  time.Time
	carry uint64 // undrained fraction of a unit, in 1/Per; always below Per
}

// advance drains used up to now. A clock that moves backwards drains nothing.
func (b *bucket) advance(now time.Time) {
	elapsed := now.Sub(b.last)
	if elapsed <= 0 {
		return
	}
	b.last = now

	per := uint64(b.limit.Per)
	hi, lo := bits.Mul64(uint64(elapsed), uint64(b.limit.Max))
	lo, c := bits.Add64(lo, b.carry, 0)
	hi += c
	if hi < per { // otherwise the quotient overflows, which is more than used
		units, rem := bits.Div64(hi, lo, per)
		if units < uint64(b.used) {
			b.used -= int64(units)
			b.carry = rem
			return
		}
	}
	b.used, b.carry = 0, 0
}

// setLimit applies a changed limit from now on. Call it after advance.
func (b *bucket) setLimit(l Limit) {
	if b.limit != l {
		b.limit, b.carry = l, 0
	}
}

func (b *bucket) available() int64 {
	if b.used >= b.limit.Max {
		return 0
	}
	return max(0, b.limit.Max-b.used-b.held)
}

// deny describes why amount does not fit. amount must be at most limit.Max.
func (b *bucket) deny(key string, amount int64) *DeniedError {
	e := &DeniedError{Key: key, Limit: b.limit, Used: b.used, Held: b.held, Requested: amount}

	// Draining can bring used down to zero but cannot touch held.
	room := b.limit.Max - amount - b.held
	if room < 0 {
		return e
	}
	e.RetryKnown = true
	e.RetryAfter = b.drainTime(b.used - room)
	return e
}

// drainTime is how long until units have drained, rounded up.
func (b *bucket) drainTime(units int64) time.Duration {
	hi, lo := bits.Mul64(uint64(units), uint64(b.limit.Per))
	lo, borrow := bits.Sub64(lo, b.carry, 0)
	hi -= borrow
	rate := uint64(b.limit.Max)
	if hi >= rate {
		return math.MaxInt64
	}
	d, rem := bits.Div64(hi, lo, rate)
	if rem > 0 {
		d++
	}
	if d > math.MaxInt64 {
		return math.MaxInt64
	}
	return time.Duration(d)
}
