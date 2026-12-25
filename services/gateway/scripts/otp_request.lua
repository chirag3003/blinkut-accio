-- Check OTP request limits, then replace the phone's active challenge.
-- KEYS: 1 IP counter, 2 phone counter, 3 resend cooldown, 4 active challenge, 5 new challenge
-- ARGV: 1 IP limit, 2 phone limit, 3 window ms, 4 cooldown ms, 5 OTP TTL ms,
--       6 challenge ID, 7 normalized phone, 8 phone digest, 9 OTP digest
-- Returns {outcome, ip count, ip reset ms, phone count, phone reset ms, retry ms}.
-- Refused requests are not counted.
local window = tonumber(ARGV[3])

local function state(key)
  local count = tonumber(redis.call('GET', key) or '0')
  local ttl = redis.call('PTTL', key)
  if ttl < 0 then ttl = window end
  return count, ttl
end

local ipCount, ipReset = state(KEYS[1])
local phoneCount, phoneReset = state(KEYS[2])
if ipCount >= tonumber(ARGV[1]) then
  return {'ip', ipCount, ipReset, phoneCount, phoneReset, ipReset}
end
if phoneCount >= tonumber(ARGV[2]) then
  return {'phone', ipCount, ipReset, phoneCount, phoneReset, phoneReset}
end
local cooldown = redis.call('PTTL', KEYS[3])
if cooldown > 0 then
  return {'cooldown', ipCount, ipReset, phoneCount, phoneReset, cooldown}
end

local function hit(key)
  local count = redis.call('INCR', key)
  if count == 1 then redis.call('PEXPIRE', key, window) end
  return count, redis.call('PTTL', key)
end

ipCount, ipReset = hit(KEYS[1])
phoneCount, phoneReset = hit(KEYS[2])
redis.call('HSET', KEYS[5], 'phone', ARGV[7], 'phone_digest', ARGV[8], 'otp_digest', ARGV[9], 'failures', 0)
redis.call('PEXPIRE', KEYS[5], ARGV[5])
redis.call('SET', KEYS[4], ARGV[6], 'PX', ARGV[5])
redis.call('SET', KEYS[3], '1', 'PX', ARGV[4])
return {'ok', ipCount, ipReset, phoneCount, phoneReset, 0}
