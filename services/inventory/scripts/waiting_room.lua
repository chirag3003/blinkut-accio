-- One join or retry of the waiting room of a store and product (Flow 07 §7.5).
-- KEYS: queue (user by arrival), expiry (user by inactivity deadline),
--       sequence (last arrival), capacity (token bucket),
--       joined (user -> arrival time in ms),
--       rooms (set of active room expiry keys)
-- ARGV: user, admissions per interval, interval, inactivity limit, idle TTL (ms)
-- Returns {position, joined_new, expired_count, wait_ms}:
--   position: 0 if admitted, otherwise the one-based position.
--   joined_new: 1 if this call created a new queued place, 0 otherwise.
--   expired_count: expired places removed in this call.
--   wait_ms: wait time in ms when admitted from the queue, -1 otherwise.

local queue, expiry, sequence, capacity, joined, rooms = unpack(KEYS)
local user = ARGV[1]
local admissions, interval = tonumber(ARGV[2]), tonumber(ARGV[3])
local inactivity, idle = tonumber(ARGV[4]), tonumber(ARGV[5])

local time = redis.call('TIME')
local now = tonumber(time[1]) * 1000 + math.floor(tonumber(time[2]) / 1000)

local abandoned = redis.call('ZRANGEBYSCORE', expiry, '-inf', now, 'LIMIT', 0, 100)
local expired_count = #abandoned
if expired_count > 0 then
    redis.call('ZREM', queue, unpack(abandoned))
    redis.call('ZREM', expiry, unpack(abandoned))
    redis.call('HDEL', joined, unpack(abandoned))
end

-- The batch above may not have reached the caller's own expired place.
local deadline = redis.call('ZSCORE', expiry, user)
local was_in_queue = false
if not deadline or tonumber(deadline) <= now then
    if deadline then
        expired_count = expired_count + 1
    end
    redis.call('ZADD', queue, redis.call('INCR', sequence), user)
else
    was_in_queue = true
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
local joined_new = 0
local wait_ms = -1
if position <= tokens then
    redis.call('ZREM', queue, user)
    redis.call('ZREM', expiry, user)
    if was_in_queue then
        local arrived = redis.call('HGET', joined, user)
        redis.call('HDEL', joined, user)
        if arrived then
            wait_ms = math.max(0, now - tonumber(arrived))
        else
            wait_ms = 0
        end
    else
        redis.call('HDEL', joined, user)
    end
    redis.call('HSET', capacity, 'tokens', tokens - 1, 'at', now)
    redis.call('PEXPIRE', capacity, interval) -- Full again by then.
    position = 0
    if redis.call('ZCARD', queue) == 0 then
        redis.call('SREM', rooms, expiry)
    end
else
    redis.call('SADD', rooms, expiry)
    if not was_in_queue then
        redis.call('HSET', joined, user, now)
        joined_new = 1
    end
end

for _, key in ipairs({queue, expiry, sequence, joined}) do
    redis.call('PEXPIRE', key, idle)
end
return {position, joined_new, expired_count, wait_ms}
