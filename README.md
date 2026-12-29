# limit

A Go rate limiter for work whose cost is only known once it has finished, such
as LLM calls, exports and long jobs.

Reserve an upper estimate before starting, then settle at the actual cost. The
difference goes back to the caller's quota.

```go
limiter, err := limit.New(limit.Config{
	Store: limit.NewMemory(limit.MemoryConfig{}),
	Policy: limit.ByPrefix(map[string]limit.Limit{
		"org":  {Max: 100_000, Per: time.Minute},
		"user": {Max: 10_000, Per: time.Minute},
	}),
	LeaseTTL: 2 * time.Minute, // longer than the work can go without extending
})

lease, err := limiter.Reserve(ctx, 4000, "org:acme", "user:42")
if err != nil {
	return err // *limit.DeniedError says which limit, and when to retry
}
defer lease.Cancel() // does nothing once settled

resp, err := callLLM(ctx, prompt)
if err != nil {
	return err
}
return lease.Settle(resp.TokensUsed)
```

### Streaming

A large estimate blocks other work until it is settled, even if little of it is
used. If you can count usage as you go, reserve a little and extend:

```go
lease, err := limiter.Reserve(ctx, 1000, "user:42")
if err != nil {
	return err
}
defer lease.Cancel()

var used int64
for chunk := range stream {
	used += chunk.Tokens
	if used+200 > lease.Reserved() { // extend before running out
		if err := lease.Extend(1000); errors.Is(err, limit.ErrDenied) {
			break // or lease.ForceExtend(1000) to finish and go into debt
		} else if err != nil {
			return err
		}
	}
	send(chunk)
}
return lease.Settle(used)
```

`Extend` keeps the limit but can cut work off midway. `ForceExtend` lets the
work finish but can exceed the limit.

## Behaviour

| Case | What happens |
|---|---|
| Several keys | All are reserved, or none |
| Worker crashes | The hold is released after `LeaseTTL`, counted from the last extension |
| Extend with no room | Denied; the lease keeps what it had |
| ForceExtend with no room | Held anyway; new work is blocked until usage drains |
| Extend after the lease expired | `ErrLeaseExpired`; it can still be settled |
| Settle after the lease expired | Charged in full, because the work happened |
| Cost above the estimate | Charged in full; the key goes into debt and must drain first |
| Settle repeated with the same cost | Does nothing and succeeds |
| Settle repeated with another cost, or after Cancel | `ErrLeaseClosed` |

## Guarantee

If every lease settles within what it reserved, settles before it expires, and
never uses `ForceExtend`, a key's used plus held units never exceed `Max`.

Used units drain continuously at `Max` per `Per`. As with any token bucket, an
idle key can spend `Max` at once, so an interval of length `T` can see up to
`Max + Max*T/Per` units settled.

## Status

The in-memory store works within a single process. Planned next: a simulator,
then a Redis store for sharing limits between servers.
