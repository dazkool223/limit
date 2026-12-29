# limit

Rate limiting for two hard cases, in Go and Redis.

**[LLM calls](LIBRARY.md): you don't know the cost until the call ends.** Reserve a little, extend as the answer streams, and settle at the real cost. This is a Go library.

**[Many servers](SERVICE.md): they must share one limit, even when Redis dies.** Three instances, one limit, and no errors during an outage. This is a service you can run and break.

![A terminal running ./demo.sh. Three instances together allow 100 requests per second while Redis is killed and restarted.](docs/demo.gif)

- **The limit survives an outage.** In the recording, Redis is down for 14 seconds. The three instances allowed 4,174 requests, the limit permitted 4,250, and no request got an error.
- **The obvious approach leaks.** At 64 concurrent requests, reading the count and then writing it back let through 9.25 times the limit. One atomic Lua script stayed at 0.99.
- **Long answers don't have to be cut off.** In a simulated burst of eight long answers, telling the library how big a typical call is took cut-off answers from 62% to none. It turns some calls away at the start instead.

## Limit LLM calls

```yaml
apps:
  chatbot:
    limit: 10000/min
    typical: 3500 # optional: units a usual call needs
```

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

A limiter that must answer before it knows the cost will sometimes be wrong. You choose which mistake it makes:

![With eight long answers at once, strict finishes 25% and rejects 75%. Balanced finishes 38% and cuts off 62%. Balanced with a typical size finishes 62% and rejects 38%. Finish completes all of them but goes over the limit, peaking at 164%.](docs/modes.svg)

Swap the in-memory store for Redis to share limits between servers. [LIBRARY.md](LIBRARY.md) has the full guide, [DESIGN.md](DESIGN.md) the reasoning, including what didn't work, and [RESULTS.md](RESULTS.md) every simulated number.

## Share a limit between servers

You need Docker with Compose.

```sh
docker compose up -d --build --wait     # 3 Go apps, nginx, Redis
docker compose run --rm loadtest        # 10 seconds of traffic, ends in PASS or FAIL
./demo.sh                               # the recording: kills Redis during the test
```

[SERVICE.md](SERVICE.md) explains the Lua script, the circuit breaker, what happens during an outage, what it all costs, and the known limits.

## Test

`make test` runs all the tests with Go's race detector against a real Redis. It needs Docker.
