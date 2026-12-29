# Design

You only know what an LLM call costs after it has run. This limiter has to decide
whether to let it start anyway. The notes below cover how it decides, the two
problems the simulator found in the first design, and an idea that testing ruled
out.

All figures come from the simulator, with a limit of 10,000 units a minute on one
key. The traffic is synthetic. Use the numbers to compare designs, not to predict
what your own app will see.

## The problem

Suppose two calls arrive together. A might use 6,000 units and B might use 5,000.
If the limiter rejects B and A turns out to use 500, B was rejected for nothing.
If it admits B and A uses all 6,000, the limit breaks.

A limiter that must answer immediately can't avoid both mistakes. It can only
choose which one to risk, and different apps want different answers. A chat app
would rather cut off the odd reply than turn users away. A job that produces JSON
has no use for half an answer.

## Reserve, then settle

Each call reserves units before it starts and settles at its real cost when it
ends, much like a hotel holding an amount on your card. A key has two counters:

- `used` is what calls have consumed. It drains at the limit's rate.
- `held` is what running calls have reserved but not consumed. It doesn't drain.

A new call gets in if `used + held + reservation` fits under the limit. A call
that outgrows its reservation can extend it.

The mode decides how much to reserve and what to do when there is no room to
extend:

| Mode | Reserves at the start | When there is no room to extend |
|---|---|---|
| `strict` | The most a call may use | Never needs to extend |
| `balanced` | A little | Uses a small overdraft, then stops the call |
| `finish` | A little | Goes over the limit and lets the call finish |

New calls can't touch the overdraft. It exists so that running calls can finish.

### Cases that needed a rule

- **A worker dies.** Its reservation expires. What it had already reported stays
  charged.
- **A slow worker settles after its reservation expired.** The limiter still
  charges it, because the work happened. The key may go over its limit.
- **A settle is sent twice.** The second one does nothing. A second settle with a
  different cost is an error.
- **A call counts against several keys.** It reserves on all of them or none.

## Two stores that must agree

The in-memory store keeps its state behind one mutex. The Redis store does each
operation in one Lua script, using the Redis server's clock so that servers with
different clocks still agree.

One test sends the same 36,000 random operations to both stores and compares every
result. On its first run all 12 seeds failed, for three reasons. All of them
involved a key whose limit had changed, and the in-memory store's own tests had
missed them. Two were bugs in the in-memory store, which was supposed to be the
reference. The third was a case with no rule: which limit applies to a key that
has gone idle. Both stores now use the limit of whichever call touches it next.

Redis matters as soon as there is a second server. With three servers and
separate in-memory stores, `balanced` used up to 355% of the limit in one minute
of overload. With Redis, three servers gave the same results as one. A start and a
close together take about 0.25 ms against a local Redis, and 0.001 ms in memory.

## Problem 1: long calls blocked quota they had already used

At first, a call's whole reservation counted until the call ended. A call that ran
for 70 seconds still held units it had consumed a minute earlier, although those
units should have drained by then.

The simulator showed the cost. With four long answers at once, `balanced` cut off
half of them while real usage peaked at 18% of the limit.

Calls now report their usage every 5 seconds and each time they extend. Reported
units move from `held` to `used` and start to drain.

| `balanced` | Before | After |
|---|---|---|
| 4 long answers at once, finished | 50% | 100% |
| Overload, rejected though they would have fitted | 39% | 16% |

`strict` barely changed, going from 25% to 28% finished under overload. It
reserves 40% of the limit for each call, so only two can start together however
fast units drain.

## Problem 2: too many long calls started together

With eight long answers at once, `balanced` still cut off 62% of them, and 47% of
all units went into answers that nobody received in full. Each call started with a
small reservation, so all eight got in, and then they ran out together.

### What didn't work

The first idea was to stop admitting new calls early and keep part of the limit
for calls already running. A sweep of thresholds showed this trade:

| Finished | No change | 30% kept free | 50% kept free |
|---|---|---|---|
| 8 long answers at once | 38% | 39% | 62% |
| 10 short answers at once | 100% | 70% | 50% |

It took 50% to fix the long calls, and that rejected half of a short burst that
had worked before. A threshold on the key can't tell a 200-unit call from a
3,500-unit one.

### What worked

The starting reservation was the real fault. It was 10% of the limit for every
app, whatever size its calls were. An app can now state its `typical` call size,
and each call starts by reserving half of that.

| 8 long answers at once | Without `typical` | With `typical` |
|---|---|---|
| Finished | 38% | 62% |
| Cut off | 62% | 0% |
| Units wasted | 47% | 0% |

The short burst still finishes 100%. The setting has a price under overload, where
2% of calls are cut off and useful output falls by about 3%.

Learning the size from past calls would save a config value. A prototype finished
only 44% of the long burst, because a call that is cut off never shows how long it
would have been, so the average comes out low.

The sweep and the learning prototype were throwaway code and are not in this
repository. [RESULTS.md](RESULTS.md) has the figures for the design as it stands.

## Limits of this design

- **A busy minute can go past 100%.** An idle key can spend its whole limit at
  once and then more as it refills. `balanced` reached 189% in the worst minute
  under overload. A strict cap on every 60 seconds would need a sliding window.
- **`strict` turns away a lot of work.** It finished 20% of a short burst that used
  a fifth of the limit. Use it only where a cut off answer is worthless.
- **`finish` breaks the limit under pressure.** It peaked at 164% with eight long
  answers.
- **One call can use at most 40% of the limit**, in every mode.
- **The caller counts the units.** The limiter doesn't parse LLM responses. A call
  can overrun by one chunk, because that chunk is counted after it was produced.
- **All Redis keys share one cluster slot by default**, so adding cluster nodes
  won't add throughput. That is what makes operations on several keys atomic.
