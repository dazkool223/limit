# limit

This repo holds two rate limiters. The one below is a service that limits requests. The other is a [Go library](LIBRARY.md) for LLM calls and other work whose cost is only known afterwards.

A rate limiter in Go, Redis and Lua. Three app instances share one limit, and the limit still holds when Redis dies.

![A terminal running ./demo.sh. Three instances together allow 100 requests per second while Redis is killed and restarted.](docs/demo.gif)

The recording is `./demo.sh`, unedited. A client sends about 600 requests per second against a limit of 100. Redis is killed at 13 seconds and restarted 14 seconds later. In 40 seconds the three instances allowed 4,174 requests, the limit permitted 4,250, and no request got an error.

## Run it

You need Docker with Compose. Nothing else.

```sh
docker compose up -d --build --wait     # 3 Go apps, nginx, Redis
docker compose run --rm loadtest        # 10 seconds of traffic, ends in PASS or FAIL
./demo.sh                               # the recording: kills Redis during the test
./demo.sh pause                         # freezes Redis instead, so connections hang
docker compose down
```

If port 8080 is taken, put `PORT=9000` in front of the `up` command. To see a single answer:

```sh
curl -i -H 'X-API-Key: me' localhost:8080/limited
```

`X-Instance` says which app replied. `X-RateLimit-Source` says who decided, `redis` or the fallback.

```mermaid
flowchart LR
    client --> nginx
    nginx --> app1 & app2 & app3
    app1 & app2 & app3 -- Lua script --> Redis[(Redis)]
```

## How it works

Each client has a token bucket. It holds 50 tokens and gains 100 per second. A request takes one token, and an empty bucket means a `429` with `Retry-After`.

### Atomicity

The obvious version reads the token count from Redis, subtracts one in Go, and writes it back. Two requests can read the same count before either writes, and then both spend the same token. [`naive.go`](internal/limiter/naive.go) does exactly this, and the app serves it at `/naive` so you can watch it fail:

![At 64 concurrent requests the naive version allows 9.25 times the limit. The Lua script stays at 0.99 times.](docs/race.svg)

A mutex in Go would fix one instance and do nothing about the other two. The fix is to move the read, the arithmetic and the write into [one Lua script](internal/limiter/token_bucket.lua). Redis finishes a script before it runs any other command, so nobody can get in between.

Some details in that script:

- It uses the Redis clock. App servers disagree about the time, and one fast clock would create tokens for everybody.
- A refused request writes nothing, so a client hammering a full limit costs Redis only reads.
- The key expires once its bucket would be full again, because a full bucket and a missing key mean the same thing.

The Go client never retries the script. A call that timed out may still have run, and a retry would charge for it twice.

### When Redis goes down

![Requests allowed per second stay at 100 while Redis is down, with a short burst at each switchover. p99 latency spikes once, to 53 ms, when Redis dies.](docs/outage.svg)

Three things happen in [`resilient.go`](internal/limiter/resilient.go):

1. Each Redis call gets 50 ms. That is the spike in the lower graph.
2. After 5 failures in a row a [circuit breaker](internal/limiter/breaker.go) opens and requests stop asking Redis. Every 500 ms one background call checks whether it is back.
3. Until then, `FAILURE_MODE` decides:

| `FAILURE_MODE` | During an outage | Use it when |
|---|---|---|
| `local` (default) | Each instance enforces a third of the limit from memory | You want the limit to roughly hold |
| `open` | Everything is allowed | The limit is a courtesy and uptime matters more |
| `closed` | Everything gets a `503` | Letting too much through costs real money |

Try one with `FAILURE_MODE=closed docker compose up -d --wait`, then `docker compose kill redis`.

`/healthz` ignores Redis on purpose. If it checked, one Redis outage would pull all three healthy apps out of rotation.

## What it costs

![Median latency goes up by 0.14 to 0.20 ms with the limiter on. p99 goes up by 0.21 to 0.42 ms.](docs/latency.svg)

The limiter is one extra round trip to Redis, about 0.2 ms at the median. I measured this with the client, nginx, apps and Redis all on one 4-core Linux VM. Between real machines the network would dominate, so read the graph as the limiter's own overhead and not as a production number.

The load generator starts each request on schedule even if earlier ones are still waiting, and times it from the scheduled start. A stalled server shows up in the numbers instead of slowing the test down.

`make race latency demo graphs` measures everything again and redraws the graphs from [`docs/data`](docs/data).

### Leasing

By default every request asks Redis. With `LEASE_TOKENS=8`, each instance takes up to 8 tokens per call and spends them from memory. It also remembers a refusal until the next token is due.

```sh
LEASE_TOKENS=8 docker compose up -d --build --wait
```

Tokens leave the shared bucket before they are spent, so the instances still cannot overspend it together. The costs are in the timing:

- An instance can hold tokens while the bucket refills, so a short window can allow one extra lease per instance.
- One instance can refuse a client while another still holds tokens for it.

A lease is capped so that all instances together hold at most half the burst. With the default settings the cap is 8.

Calls to Redis over the same kind of traffic, with leasing off and with a lease of 8:

| Traffic | Off | Lease of 8 | Fewer calls |
|---|---|---|---|
| Many clients, each at half its limit | 14,154 | 1,854 | 87% |
| One client sending 3,000 requests per second | 44,722 | 7,181 | 84% |
| One client sending 600 requests per second | 8,916 | 5,637 | 37% |

The limiter's added median latency fell from about 0.20 ms to 0.07 ms. Differences that small vary between runs, so the calls saved are the firmer result. The limit held in every run, including with Redis killed and with Redis frozen for 14 seconds.

These are single runs with everything on one 16-core machine, so do not compare the latency with the graph above.

## Known limits

- **Each outage lets through extra bursts.** The local buckets start full, and a restarted Redis has forgotten everything, which also means full buckets. That is up to two bursts per outage, plus a short overlap while instances switch back one by one. The load test allows for this when you pass `-outages 1`.
- **The local fallback assumes even traffic.** It divides by `INSTANCES`, which is a fixed setting. If one app dies during a Redis outage, clients get less than their limit. With sticky sessions they would get about a third of it.
- **There is one Redis.** Replication would shorten outages, but a failover can lose the latest writes, so it would still hand out some extra tokens.
- **The client chooses its own key.** `X-API-Key` is not checked, so anyone can invent one and get a new bucket. A real service would use the authenticated account.

## Tests

`make test` runs the unit tests with Go's race detector against a real Redis. A fake Redis would only prove that the fake is atomic. The main one fires 1,000 concurrent requests through three separate clients at a bucket of 50 and requires exactly 50 to pass.

`./demo.sh` and `./demo.sh pause` run the full stack with Redis killed and with Redis frozen, and fail if the limit leaks.
