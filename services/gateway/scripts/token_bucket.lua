-- Atomic token bucket refill and consumption using Redis TIME.
-- KEYS[1]: bucket key
-- ARGV[1]: refill rate (tokens per second, positive number)
-- ARGV[2]: burst capacity (maximum tokens, positive integer)
-- Returns: { allowed (0|1), remaining (int), reset_at_unix_sec (int), retry_after_ms (int) }

local rate = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])

local t = redis.call('TIME')
local now_sec = tonumber(t[1])
local now_usec = tonumber(t[2])
local now_us = now_sec * 1000000 + now_usec

local state = redis.call('HMGET', KEYS[1], 'tokens', 'ts')
local tokens = tonumber(state[1])
local last_us = tonumber(state[2])

if tokens == nil or last_us == nil then
    tokens = burst
else
    local elapsed_s = (now_us - last_us) / 1000000
    if elapsed_s > 0 then
        tokens = math.min(burst, tokens + elapsed_s * rate)
    end
end

local allowed = 0
local retry_after_ms = 0
if tokens >= 1 then
    allowed = 1
    tokens = tokens - 1
else
    retry_after_ms = math.ceil(((1 - tokens) / rate) * 1000)
    if retry_after_ms < 1 then
        retry_after_ms = 1
    end
end

local full_refill_s = (burst - tokens) / rate
local reset_at = math.ceil(now_sec + (now_usec / 1000000) + full_refill_s)
if allowed == 0 then
    local min_reset = now_sec + math.ceil(retry_after_ms / 1000)
    if reset_at < min_reset then
        reset_at = min_reset
    end
end

-- Expire idle state only after the bucket could have completely refilled.
local ttl_ms = math.ceil((burst / rate) * 1000)
if ttl_ms < 1 then
    ttl_ms = 1
end

redis.call('HSET', KEYS[1], 'tokens', tostring(tokens), 'ts', tostring(now_us))
redis.call('PEXPIRE', KEYS[1], ttl_ms)

return { allowed, math.floor(tokens), reset_at, retry_after_ms }
