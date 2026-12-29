# limit, the Go library

A Go rate limiter for LLM calls and other work whose cost is only known once it
has finished.

[DESIGN.md](DESIGN.md) explains how it works and why.

## Configure

Each app needs a limit. The mode is optional.

```yaml
apps:
  chatbot:
    limit: 10000/min
  invoices:
    limit: 30000/min
    mode: strict
```

Limits are per `sec`, `min`, `hour` or `day`.

If an app's calls are unusually long or short, add the units a typical call uses.
Without it, too many long calls can start at once and then be cut off together:

```yaml
  reports:
    limit: 10000/min
    typical: 3500
```

| Mode | When a call starts | When quota runs out midway |
|---|---|---|
| `strict` | Holds the most a call may use, so more calls are rejected | Cannot happen |
| `balanced` (default) | Holds a little, extends as it goes | Uses a small overdraft, then cuts the call off |
| `finish` | Holds a little, extends as it goes | Keeps going; the key goes into debt |

![What each mode does with eight long answers at once. Strict rejects most, balanced cuts most off unless it knows the typical size, and finish goes over the limit.](docs/modes.svg)

Everything else is a share of the limit:

| Setting | Share |
|---|---|
| Most one call may use, in every mode | 40% |
| Held at the start (`balanced`, `finish`) | 10%, or half of `typical` if given |
| Added when a call outgrows its hold | 5% |
| Overdraft (`balanced`) | 10% |

## Use

```go
apps, err := limit.LoadApps("limits.yaml", limit.NewMemory(limit.MemoryConfig{}))

call, err := apps.Start(ctx, "chatbot", key)
if err != nil {
	return err // *limit.DeniedError says when to retry
}
defer call.Close() // charges what was used

for chunk := range stream {
	if err := call.Use(chunk.Tokens); err != nil {
		return err // limit.ErrCutOff: stop the work
	}
}
```

Calls with the same app and key share one limit. What the key stands for is up
to you. If `Use` was given estimates, end with `call.Settle(actual)`.

## Lower-level API

`Limiter` gives direct control, including reservations across several keys at
once: `Reserve`, then `Extend` or `ForceExtend`, then `Settle` or `Cancel`.

| Case | What happens |
|---|---|
| Several keys | All are reserved, or none |
| `Record(used)` while running | Those units are charged and start to drain; the rest stays held |
| Worker crashes | The hold is released after the lease's TTL, which `Extend` and `Record` restart. Recorded units stay charged |
| `Extend` with no room | Denied; the lease keeps what it had |
| `ForceExtend` with no room | Uses the limit's `Overdraft`, then is denied |
| Settle after the lease expired | Charged in full, because the work happened |
| Cost above what was reserved | Charged in full; the key goes into debt and must drain first |
| Settle repeated with the same cost | Does nothing and succeeds |

## Guarantee

A key's used plus held units never exceed `Max + Overdraft`, provided every lease
settles within what it reserved and before it expires. A call can break the first
condition by at most one `Use`, because its last chunk is counted after it is
produced.

Used units drain continuously at `Max` per `Per`. As with any token bucket, an
idle key can spend `Max` at once, so usage in one period can be higher than `Max`.

## Stores

`limit.NewMemory` works within one process. To share limits between servers,
swap in Redis and change nothing else:

```go
client := redis.NewClient(&redis.Options{Addr: "localhost:6379"})
apps, err := limit.LoadApps("limits.yaml", redisstore.New(client, redisstore.Config{}))
```

Both make the same decisions. If Redis cannot be reached, calls return its error,
which is not a `DeniedError`, so you can choose whether to let work through. Any
other backend can be added by implementing `limit.Store`.

## Simulator

```sh
go run ./cmd/limitsim                          # in memory
go run ./cmd/limitsim -redis localhost:6379    # and with Redis
```

It plays the same traffic against every mode and store. See
[RESULTS.md](RESULTS.md).

## Test

```sh
go test ./...
LIMIT_REDIS_ADDR=localhost:6379 go test ./...  # includes the Redis tests
```
