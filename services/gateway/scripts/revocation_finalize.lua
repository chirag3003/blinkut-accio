-- KEYS[1] = auth:revoked:rebuilding:{token}
-- KEYS[2] = auth:revoked:complete
-- Atomically mark revocation state complete only if our rebuild token survived.
if redis.call('DEL', KEYS[1]) == 1 then
    redis.call('SET', KEYS[2], '1')
    return 1
end
return 0
