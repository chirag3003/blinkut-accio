-- KEYS[1] = auth:revoked:complete
-- KEYS[2] = auth:revoked:{sid}
-- Returns: 1 = revoked, 0 = active, -1 = revocations incomplete (untrusted)
-- The marker counts only in the Redis process it was written to. A restart from
-- an older snapshot or a failover may have lost entries but kept the marker.
if redis.call('EXISTS', KEYS[2]) == 1 then
    return 1
end
if redis.call('GET', KEYS[1]) ~= redis.call('INFO', 'server'):match('run_id:(%w+)') then
    return -1
end
return 0
