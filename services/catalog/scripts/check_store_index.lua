local geo, metadata = KEYS[1], KEYS[2]
if redis.call("TYPE", geo).ok == "zset" and redis.call("TYPE", metadata).ok == "hash"
    and redis.call("ZCARD", geo) == redis.call("HLEN", metadata)
    and redis.call("ZSCORE", geo, "") and redis.call("HGET", metadata, "") == ARGV[1] then
    return 1
end
return 0
