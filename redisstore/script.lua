-- One script handles every operation, so each runs atomically.
--
-- ARGV: operation, key prefix, clock in microseconds ("" for the server's own),
-- retention in microseconds, then the operation's arguments.
--
-- Per limited key there is a hash (used, held, last, the limit, and one "l:<id>"
-- field per running lease) and a sorted set of running leases by expiry. Per
-- lease there is a hash with its state. Expired leases are dropped from a key
-- the next time that key is touched.

local op, prefix, retention = ARGV[1], ARGV[2], tonumber(ARGV[4])

local now, grace
if ARGV[3] == '' then
  local t = redis.call('TIME')
  now, grace = t[1] * 1000000 + t[2], 1000
else
  now, grace = tonumber(ARGV[3]), 3600000 -- Redis expiry uses real time
end

-- used is a float. EPS hides rounding error, so that a value a hair above a
-- whole unit is not counted as the next one.
local EPS = 1e-6

local function num(x) return string.format('%.17g', x) end
local function int(x) return string.format('%.0f', x) end

local function expire(key, ms)
  redis.call('PEXPIRE', key, int(math.min(math.ceil(ms), 1e12)))
end

local function set_limit(b, c)
  b.max, b.per, b.over = tonumber(c.max), tonumber(c.per) / 1000, tonumber(c.over)
end

local function drop(b, id)
  local amount = redis.call('HGET', b.key, 'l:' .. id)
  if amount then
    b.held = b.held - tonumber(amount)
    redis.call('HDEL', b.key, 'l:' .. id)
    redis.call('ZREM', b.due, id)
  end
end

local function hold(b, id, amount, due)
  b.held = b.held + amount - tonumber(redis.call('HGET', b.key, 'l:' .. id) or 0)
  redis.call('HSET', b.key, 'l:' .. id, int(amount))
  redis.call('ZADD', b.due, num(due), id)
end

-- load reads a key's state, drained and with expired leases dropped. Every load
-- must be followed by a save.
local function load(c)
  local b = { name = c.key, key = prefix .. 'k:' .. c.key, due = prefix .. 'd:' .. c.key }
  local h = redis.call('HMGET', b.key, 'used', 'held', 'last', 'max', 'per', 'over')
  if not h[1] then
    b.used, b.held, b.last = 0, 0, now
    set_limit(b, c)
    return b
  end
  b.used, b.held, b.last = tonumber(h[1]), tonumber(h[2]), tonumber(h[3])
  set_limit(b, { max = h[4], per = h[5], over = h[6] })
  if now > b.last then
    b.used = math.max(0, b.used - (now - b.last) * b.max / b.per)
    b.last = now
  end
  for _, id in ipairs(redis.call('ZRANGEBYSCORE', b.due, '-inf', num(now))) do
    drop(b, id)
  end
  if b.used < EPS then b.used = 0 end
  if b.used == 0 and b.held == 0 then set_limit(b, c) end -- the same as a new key
  return b
end

local function save(b)
  if b.used == 0 and b.held == 0 then
    redis.call('DEL', b.key, b.due)
    return
  end
  redis.call('HSET', b.key, 'used', num(b.used), 'held', int(b.held), 'last', num(b.last),
    'max', int(b.max), 'per', num(b.per * 1000), 'over', int(b.over))
  local last = redis.call('ZRANGE', b.due, -1, -1, 'WITHSCORES')[2]
  local ms = math.max(b.used * b.per / b.max, (tonumber(last) or now) - now) / 1000 + grace
  expire(b.key, ms)
  expire(b.due, ms)
end

local function used_units(b) return math.max(0, math.ceil(b.used - EPS)) end

local function ceiling(b, force)
  if not force then return b.max end
  if b.over < 0 then return math.huge end
  return b.max + b.over
end

-- check returns nil if amount fits on every key, or else the denial expected to
-- last longest.
local function check(buckets, amount, force)
  local worst
  for _, b in ipairs(buckets) do
    local used, top = used_units(b), ceiling(b, force)
    if used >= top or amount > top - used - b.held then
      local d = { b = b, used = used, wait = math.huge }
      local room = top - amount - b.held
      if room >= 0 then
        d.wait = math.max(0, math.ceil((b.used - room) * b.per / b.max - EPS))
      end
      if not worst or d.wait > worst.wait then worst = d end
    end
  end
  if not worst then return nil end
  local b, known = worst.b, worst.wait < math.huge
  return { 'denied', b.name, int(b.max), int(b.per * 1000), int(b.over), int(worst.used), int(b.held),
    known and '1' or '0', known and int(math.min(worst.wait, 9e15)) or '0', int(amount) }
end

local function lease_key(id) return prefix .. 'l:' .. id end

local function read_lease(id)
  local flat = redis.call('HGETALL', lease_key(id))
  if #flat == 0 then return nil end
  local l = {}
  for i = 1, #flat, 2 do l[flat[i]] = flat[i + 1] end
  if now >= tonumber(l.forget) then return nil end
  l.claims = {}
  for i = 1, tonumber(l.n) do
    l.claims[i] = { key = l['key' .. i], max = l['max' .. i], per = l['per' .. i], over = l['over' .. i] }
  end
  l.expired = l.state == 'open' and now >= tonumber(l.due)
  return l
end

local function write_lease(id, forget, ...)
  redis.call('HSET', lease_key(id), 'forget', num(forget), ...)
  expire(lease_key(id), (forget - now) / 1000 + grace)
end

local function load_all(claims)
  local buckets = {}
  for i, c in ipairs(claims) do buckets[i] = load(c) end
  return buckets
end

local function save_all(buckets)
  for _, b in ipairs(buckets) do save(b) end
end

if op == 'reserve' then
  local id, amount, ttl = ARGV[5], tonumber(ARGV[6]), tonumber(ARGV[7])
  if read_lease(id) then return { 'ok' } end -- a retry of a call that worked
  local claims, fields = {}, {}
  for i = 8, #ARGV, 4 do
    local c = { key = ARGV[i], max = ARGV[i + 1], per = ARGV[i + 2], over = ARGV[i + 3] }
    claims[#claims + 1] = c
    for name, value in pairs(c) do
      fields[#fields + 1] = name .. #claims
      fields[#fields + 1] = value
    end
  end
  local buckets = load_all(claims)
  for i, b in ipairs(buckets) do set_limit(b, claims[i]) end
  local denied = check(buckets, amount, false)
  if not denied then
    for _, b in ipairs(buckets) do hold(b, id, amount, now + ttl) end
    redis.call('HSET', lease_key(id), 'n', #claims, unpack(fields))
    write_lease(id, now + ttl + retention, 'state', 'open', 'amount', int(amount), 'used', '0', 'ttl', num(ttl), 'due', num(now + ttl))
  end
  save_all(buckets)
  return denied or { 'ok' }
end

if op == 'usage' then
  local b = { key = ARGV[5], max = 1, per = 1000, over = 0 }
  b = load(b)
  save(b)
  return { 'ok', int(used_units(b)), int(b.held) }
end

local id = ARGV[5]
local l = read_lease(id)
if not l then return { 'unknown' } end

if op == 'extend' then
  if l.expired then return { 'expired' } end
  if l.state ~= 'open' then return { 'closed' } end
  local amount, charged, force = tonumber(l.amount), tonumber(l.used), ARGV[8] == '1'
  local total, used = math.max(amount, tonumber(ARGV[6])), math.max(charged, tonumber(ARGV[7]))
  local buckets, refused = load_all(l.claims), nil
  if total > amount then
    for _, b in ipairs(buckets) do
      if total - used > ceiling(b, force) then
        refused = { 'toolarge', b.name, int(ceiling(b, force)), int(total - used) }
        break
      end
    end
    refused = refused or check(buckets, total - amount, force)
  end
  -- Usage is recorded even if the extension is refused.
  local due, forget = tonumber(l.due), tonumber(l.forget)
  if refused then
    total = amount
  else
    due = now + tonumber(l.ttl)
    forget = due + retention
  end
  for _, b in ipairs(buckets) do
    hold(b, id, math.max(0, total - used), due)
    b.used = b.used + used - charged
  end
  write_lease(id, forget, 'amount', int(total), 'used', int(used), 'due', num(due))
  save_all(buckets)
  return refused or { 'ok' }
end

if op == 'settle' then
  local actual = ARGV[6]
  if l.state == 'settled' and l.actual == actual then return { 'ok' } end
  if l.state ~= 'open' then return { 'closed' } end
  local buckets = load_all(l.claims)
  for _, b in ipairs(buckets) do
    drop(b, id)
    b.used = math.max(0, b.used + tonumber(actual) - tonumber(l.used))
  end
  save_all(buckets)
  write_lease(id, now + retention, 'state', 'settled', 'actual', actual)
  return { 'ok' }
end

if op == 'cancel' then
  if l.state ~= 'open' then return { 'ok' } end
  local buckets = load_all(l.claims)
  for _, b in ipairs(buckets) do drop(b, id) end
  save_all(buckets)
  write_lease(id, now + retention, 'state', 'cancelled')
  return { 'ok' }
end

return redis.error_reply('unknown operation')
