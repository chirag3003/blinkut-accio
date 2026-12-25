-- One join or retry of the waiting room of a store and product (Flow 07 §7.5).
-- KEYS: queue (user by arrival), expiry (user by inactivity deadline),
--       sequence (last arrival), capacity (token bucket)
-- ARGV: user, admissions per interval, interval, inactivity limit, idle TTL (ms)
-- Returns 0 if admitted, otherwise the one-based position.

local queue, expiry, sequence, capacity = unpack(KEYS)
local user = ARGV[1]
local admissions, interval = tonumber(ARGV[2]), tonumber(ARGV[3])
local inactivity, idle = tonumber(ARGV[4]), tonumber(ARGV[5])

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local abandoned = redis.call('ZRANGEBYSCORE', expiry, '-inf', now, 'LIMIT', 0, 100)
if #abandoned > 0 then
    redis.call('ZREM', queue, unpack(abandoned))
    redis.call('ZREM', expiry, unpack(abandoned))
end

-- The batch above may not have reached the caller's own expired place.
local deadline = redis.call('ZSCORE', expiry, user)
if not deadline or tonumber(deadline) <= now then
    redis.call('ZADD', queue, redis.call('INCR', sequence), user)
end
redis.call('ZADD', expiry, now + inactivity, user)

local bucket = redis.call('HMGET', capacity, 'tokens', 'at')
local tokens = admissions
if bucket[1] and bucket[2] then
    local elapsed = math.max(0, now - tonumber(bucket[2]))
    tokens = math.min(admissions, tonumber(bucket[1]) + elapsed * admissions / interval)
end

-- Capacity goes to the oldest places, whether or not they have asked again.
local position = redis.call('ZRANK', queue, user) + 1
if position <= tokens then
    redis.call('ZREM', queue, user)
    redis.call('ZREM', expiry, user)
    redis.call('HSET', capacity, 'tokens', tokens - 1, 'at', now)
    redis.call('PEXPIRE', capacity, interval) -- Full again by then.
    position = 0
end

for _, key in ipairs({queue, expiry, sequence}) do
    redis.call('PEXPIRE', key, idle)
end
return position
