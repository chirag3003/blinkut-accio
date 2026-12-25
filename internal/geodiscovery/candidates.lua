-- Read both keys in one script so a publication cannot interleave with HMGET.
local geo, metadata = KEYS[1], KEYS[2]
if redis.call("TYPE", geo).ok ~= "zset" or redis.call("TYPE", metadata).ok ~= "hash"
    or redis.call("ZCARD", geo) ~= redis.call("HLEN", metadata)
    or (redis.call("ZSCORE", geo, "") == false) ~= (redis.call("HEXISTS", metadata, "") == 0) then
    return false
end

local matches = redis.call("GEOSEARCH", geo, "FROMLONLAT", ARGV[1], ARGV[2],
    "BYRADIUS", ARGV[3], "m", "ASC", "WITHCOORD")
local ids, coordinates = {}, {}
for _, match in ipairs(matches) do
    if match[1] ~= "" then -- Reserved by Catalog so an empty snapshot also has both keys.
        ids[#ids + 1] = match[1]
        coordinates[#coordinates + 1] = match[2]
    end
end
if #ids == 0 then return {} end

local values = redis.call("HMGET", metadata, unpack(ids))
local result = {}
for i, value in ipairs(values) do
    if value == false then return false end
    result[i] = {ids[i], coordinates[i][1], coordinates[i][2], value}
end
return result
