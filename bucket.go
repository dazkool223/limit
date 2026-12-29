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

// charge adds n used units. n is negative when a call turns out to have used
// less than it reported, which gives back at most what has not drained.
func (b *bucket) charge(n int64) {
	if n >= 0 {
		b.used = addSaturating(b.used, n)
		return
	}
	b.used += n
	if b.used <= 0 {
		b.used, b.carry = 0, 0
	}
}

// setLimit applies a changed limit from now on. Call it after advance.
func (b *bucket) setLimit(l Limit) {
	if b.limit.Per != l.Per {
		// carry counts in 1/Per, so convert it. It is below the old Per, which
		// keeps the result below the new one.
		hi, lo := bits.Mul64(b.carry, uint64(l.Per))
		b.carry, _ = bits.Div64(hi, lo, uint64(b.limit.Per))
	}
	b.limit = l
}

// ceiling is the total that used and held may reach.
func (b *bucket) ceiling(overdraft bool) int64 {
	if overdraft {
		return b.limit.ceiling()
	}
	return b.limit.Max
}

// available is the room left below ceiling.
func (b *bucket) available(ceiling int64) int64 {
	if b.used >= ceiling {
		return 0
	}
	return max(0, ceiling-b.used-b.held)
}

// deny describes why amount does not fit below ceiling.
func (b *bucket) deny(key string, amount, ceiling int64) *DeniedError {
	e := &DeniedError{Key: key, Limit: b.limit, Used: b.used, Held: b.held, Requested: amount}

	// Draining can bring used down to zero but cannot touch held.
	room := ceiling - amount - b.held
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
