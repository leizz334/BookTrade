local ledger, stream = KEYS[1], KEYS[2]
local generation, id, fingerprint, status, group, message = unpack(ARGV)
if redis.call('TYPE', ledger).ok ~= 'hash' or redis.call('TYPE', stream).ok ~= 'stream' or
   redis.call('HGET', ledger, 'generation') ~= generation then return 'UNAVAILABLE' end
local key = 'r:' .. id
local raw = redis.call('HGET', ledger, key)
if not raw then return 'UNAVAILABLE' end
local request = cjson.decode(raw)
if request.hash ~= fingerprint then return 'CONFLICT' end
if request.status ~= status then
    local previous = request.status
    if previous ~= 'PREPARING' and previous ~= 'QUEUED' and previous ~= 'PROCESSING' then return 'CONFLICT' end
    request.status = status
    local encoded = cjson.encode(request)
    local buyer_key = 'b:' .. request.buyer
    -- Refund Redis stock + buyer slot ONLY when rejected BEFORE PG reservation (PREPARING / QUEUED).
    if status == 'FAILED' and (previous == 'PREPARING' or previous == 'QUEUED') and
       redis.call('HGET', ledger, 'mode') == 'open' and redis.call('HGET', ledger, buyer_key) == id then
        local stock = tonumber(redis.call('HGET', ledger, 'stock'))
        local quota = tonumber(redis.call('HGET', ledger, 'quota'))
        if not stock or not quota or stock < 0 or stock >= quota then return 'UNAVAILABLE' end
        redis.call('HSET', ledger, key, encoded, buyer_key, '', 'stock', stock + 1)
    else
        redis.call('HSET', ledger, key, encoded)
    end
end
redis.call('XACK', stream, group, message)
return 'OK'
