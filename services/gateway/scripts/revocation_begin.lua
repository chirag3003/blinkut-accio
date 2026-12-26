-- KEYS[1] = auth:revoked:rebuilding:{token}
-- ARGV[1] = lifetime in milliseconds
-- Remember the Redis process that a rebuild writes to.
redis.call('SET', KEYS[1], redis.call('INFO', 'server'):match('run_id:(%w+)'), 'PX', ARGV[1])
return 1
