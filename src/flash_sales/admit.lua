local ledger, stream = KEYS[1], KEYS[2]
local generation, id, buyer, fingerprint, now, raw, group = unpack(ARGV)
if redis.call('TYPE', ledger).ok ~= 'hash' or redis.call('TYPE', stream).ok ~= 'stream' then
    return 'UNAVAILABLE'
end
local record_key, buyer_key = 'r:' .. id, 'b:' .. buyer
local metadata = redis.call('HMGET', ledger, 'generation', 'stock', 'starts', 'ends', 'seller', 'mode', 'quota')
local stock, starts, ends = tonumber(metadata[2]), tonumber(metadata[3]), tonumber(metadata[4])
local quota = tonumber(metadata[7])
if metadata[1] ~= generation or not stock or not quota or stock < 0 or stock > quota or stock % 1 ~= 0 or
   not starts or not ends or
   not metadata[5] or not tonumber(now) or not string.match(fingerprint, '^[0-9a-f]+$') or
   #id ~= 36 or #buyer ~= 36 or #fingerprint ~= 64 then return 'UNAVAILABLE' end
local previous = redis.call('HGET', ledger, record_key)
if previous then
    local prior = cjson.decode(previous)
    if prior.buyer ~= buyer or prior.hash ~= fingerprint then return 'CONFLICT' end
    if prior.status ~= 'PROCESSING' then return prior.status end
    return 'PROCESSING'
end
if metadata[6] ~= 'open' or tonumber(now) < starts or tonumber(now) >= ends then return 'NOT_OPEN' end
if buyer == metadata[5] then return 'SELF' end
local existing_buyer = redis.call('HGET', ledger, buyer_key)
if existing_buyer and existing_buyer ~= '' then return 'LIMIT' end
if stock == 0 then return 'SOLD_OUT' end
local pending = redis.pcall('XPENDING', stream, group)
if pending.err then return 'UNAVAILABLE' end
local request = cjson.decode(raw)
if request.id ~= id or request.buyer ~= buyer or tostring(request.generation) ~= generation or
   request.hash ~= fingerprint or request.status ~= 'PROCESSING' then return 'UNAVAILABLE' end
-- Lua does not roll back writes on errors. Keep all pre-debit markers in one HSET.
redis.call('HSET', ledger, 'stock', stock - 1, record_key, raw, buyer_key, id)
local message = redis.pcall('XADD', stream, '*', 'purchase', raw)
if type(message) == 'table' and message.err then return 'PROCESSING' end
request.status = 'QUEUED'
request.message_id = message
redis.call('HSET', ledger, record_key, cjson.encode(request))
return 'QUEUED'
