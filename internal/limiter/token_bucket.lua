-- Token bucket. A call takes one token, or a batch of up to ARGV[3].
--
-- KEYS[1]  bucket key
-- ARGV[1]  refill rate, tokens per second
-- ARGV[2]  burst, the bucket's capacity
-- ARGV[3]  most tokens to take, at least 1
-- returns  {tokens taken, whole tokens remaining, microseconds until a token}
--
-- Redis runs a script to completion before it touches any other command. The
-- read, the arithmetic and the write below are therefore one indivisible step,
-- no matter how many app instances call it at once.

local rate  = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local want  = tonumber(ARGV[3])

-- Use Redis's clock, not the caller's. App servers disagree about the time, and
-- a fast clock would mint tokens for everyone.
local t   = redis.call('TIME')
local now = tonumber(t[1]) * 1000000 + tonumber(t[2])

local state  = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1]) or burst   -- no key means a full bucket
local ts     = tonumber(state[2]) or now

-- The wall clock can step backwards. Never let that remove tokens.
local elapsed = math.max(0, now - ts)
tokens = math.min(burst, tokens + elapsed * rate / 1000000)

if tokens < 1 then
  -- Denied. Nothing to save: the stored tokens and ts still describe the bucket,
  -- so a client hammering a full limit costs reads, not writes.
  return {0, 0, math.ceil((1 - tokens) * 1000000 / rate)}
end

local take = math.min(want, math.floor(tokens))
tokens = tokens - take
redis.call('HSET', KEYS[1], 'tokens', tokens, 'ts', now)
-- Once the bucket has refilled, the key says the same thing as no key at all.
-- Expire it then, so idle clients cost no memory.
redis.call('PEXPIRE', KEYS[1], math.ceil((burst - tokens) / rate * 1000) + 1000)

-- Lua numbers become integers on the way out, so floor explicitly.
return {take, math.floor(tokens), 0}
