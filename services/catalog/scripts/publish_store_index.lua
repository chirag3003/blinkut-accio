local lease, geo, metadata, live_geo, live_metadata = unpack(KEYS)
if redis.call("GET", lease) ~= ARGV[1] then return 0 end
local count = tonumber(ARGV[2])
if redis.call("TYPE", geo).ok ~= "zset" or redis.call("TYPE", metadata).ok ~= "hash"
    or redis.call("ZCARD", geo) ~= count or redis.call("HLEN", metadata) ~= count then
    return 0
end
for _, id in ipairs(redis.call("ZRANGE", geo, 0, -1)) do
    if redis.call("HEXISTS", metadata, id) == 0 then return 0 end
end

redis.call("RENAME", geo, live_geo)
redis.call("RENAME", metadata, live_metadata)
redis.call("PERSIST", live_geo)
redis.call("PERSIST", live_metadata)
redis.call("DEL", lease)
return 1
