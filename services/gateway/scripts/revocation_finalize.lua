-- KEYS[1] = auth:revoked:rebuilding:{token}
-- KEYS[2] = auth:revoked:complete
-- Atomically mark revocations complete, only in the process the rebuild began in.
local run_id = redis.call('INFO', 'server'):match('run_id:(%w+)')
local began_in = redis.call('GET', KEYS[1])
redis.call('DEL', KEYS[1])
if began_in ~= run_id then
    return 0
end
redis.call('SET', KEYS[2], run_id)
return 1
