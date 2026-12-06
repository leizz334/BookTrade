local ledger, stream = KEYS[1], KEYS[2]
local generation, id, fingerprint, group, message = unpack(ARGV)
if redis.call('TYPE', ledger).ok ~= 'hash' or redis.call('TYPE', stream).ok ~= 'stream' or
   redis.call('HGET', ledger, 'generation') ~= generation then return 'UNAVAILABLE' end
local key = 'r:' .. id
local raw = redis.call('HGET', ledger, key)
if not raw then return 'UNAVAILABLE' end
local request = cjson.decode(raw)
if request.hash ~= fingerprint then return 'CONFLICT' end
local previous = request.status
if previous == 'PREPARING' or previous == 'QUEUED' then
    request.status = 'PROCESSING'
    redis.call('HSET', ledger, key, cjson.encode(request))
elseif previous ~= 'PROCESSING' and previous ~= 'SUCCEEDED' and previous ~= 'FAILED' then
    return 'CONFLICT'
end
redis.call('XACK', stream, group, message)
return 'OK'
