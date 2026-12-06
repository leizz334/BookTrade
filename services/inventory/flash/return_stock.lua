local ledger = KEYS[1]
local generation, order_id, quantity = unpack(ARGV)
if redis.call('TYPE', ledger).ok ~= 'hash' or redis.call('HGET', ledger, 'generation') ~= generation then
    return 'UNAVAILABLE'
end
local mode = redis.call('HGET', ledger, 'mode')
if mode == 'fenced' then return 'OK' end
if mode ~= 'open' then return 'UNAVAILABLE' end
local marker = 'c:' .. order_id
local stock = tonumber(redis.call('HGET', ledger, 'stock'))
if not stock or stock < 0 then return 'UNAVAILABLE' end
if redis.call('HEXISTS', ledger, marker) == 0 then
    local quota = tonumber(redis.call('HGET', ledger, 'quota'))
    if not quota or stock + tonumber(quantity) > quota then return 'UNAVAILABLE' end
    redis.call('HSET', ledger, marker, '1', 'stock', stock + tonumber(quantity))
end
return 'OK'
