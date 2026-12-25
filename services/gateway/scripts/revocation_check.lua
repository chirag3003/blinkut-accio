-- KEYS[1] = auth:revoked:complete
-- KEYS[2] = auth:revoked:{sid}
-- Returns: 1 = revoked, 0 = active, -1 = completeness marker missing (untrusted)
if redis.call('EXISTS', KEYS[2]) == 1 then
    return 1
end
if redis.call('EXISTS', KEYS[1]) == 0 then
    return -1
end
return 0
