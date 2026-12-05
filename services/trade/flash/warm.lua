local ledger, stream = KEYS[1], KEYS[2]
local generation, stock, starts, ends, seller, group, quota = unpack(ARGV)
local ledger_type, stream_type = redis.call('TYPE', ledger).ok, redis.call('TYPE', stream).ok
if (ledger_type ~= 'none' and ledger_type ~= 'hash') or
   (stream_type ~= 'none' and stream_type ~= 'stream') then return 'UNAVAILABLE' end
if ledger_type ~= 'none' then
    local values = redis.call('HMGET', ledger, 'generation', 'stock', 'starts', 'ends', 'seller', 'mode', 'quota')
    if values[1] ~= generation or values[3] ~= starts or values[4] ~= ends or
       values[5] ~= seller or values[6] ~= 'open' or values[7] ~= quota or stream_type ~= 'stream' then return 'UNAVAILABLE' end
    -- Only the caller's unexposed generation may be retried, and only before any work exists.
    if redis.call('HLEN', ledger) ~= 7 or redis.call('XLEN', stream) ~= 0 then return 'UNAVAILABLE' end
    redis.call('HSET', ledger, 'stock', stock)
    return 'OK'
end
local created = redis.pcall('XGROUP', 'CREATE', stream, group, '0', 'MKSTREAM')
if created.err and not string.find(created.err, 'BUSYGROUP', 1, true) then return 'UNAVAILABLE' end
if redis.call('XLEN', stream) ~= 0 then return 'UNAVAILABLE' end
redis.call('HSET', ledger, 'generation', generation, 'stock', stock, 'starts', starts, 'ends', ends,
           'seller', seller, 'mode', 'open', 'quota', quota)
return 'OK'
