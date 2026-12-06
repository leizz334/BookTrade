local ledger = KEYS[1]
local generation, id, status = unpack(ARGV)
if redis.call('TYPE', ledger).ok ~= 'hash' or redis.call('HGET', ledger, 'generation') ~= generation then
    return 'SKIP'
end
local key = 'r:' .. id
local raw = redis.call('HGET', ledger, key)
if not raw then return 'SKIP' end
local request = cjson.decode(raw)
if request.status == 'SUCCEEDED' or request.status == 'FAILED' then
    return 'OK'
end
request.status = status
redis.call('HSET', ledger, key, cjson.encode(request))
return 'OK'
