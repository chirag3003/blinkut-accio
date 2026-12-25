-- Verify and consume an OTP challenge. Failures never extend the TTL.
-- KEYS: 1 challenge, 2 phone's active challenge, 3 phone's resend cooldown
-- ARGV: 1 challenge ID, 2 submitted OTP digest, 3 max failures, 4 phone digest
-- Returns {'ok', phone}, {'invalid'} or {'exhausted', retry ms}.
local fields = redis.call('HMGET', KEYS[1], 'phone', 'phone_digest', 'otp_digest')
if not fields[1] or fields[2] ~= ARGV[4] then
  return {'invalid'}
end
if redis.call('GET', KEYS[2]) ~= ARGV[1] then
  -- Superseded by a resend.
  redis.call('DEL', KEYS[1])
  return {'invalid'}
end
if fields[3] == ARGV[2] then
  redis.call('DEL', KEYS[1], KEYS[2])
  return {'ok', fields[1]}
end
local failures = redis.call('HINCRBY', KEYS[1], 'failures', 1)
if failures >= tonumber(ARGV[3]) then
  redis.call('DEL', KEYS[1], KEYS[2])
  return {'exhausted', redis.call('PTTL', KEYS[3])}
end
return {'invalid'}
