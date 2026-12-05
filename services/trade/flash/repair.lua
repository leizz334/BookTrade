local ledger, stream = KEYS[1], KEYS[2]
local generation, key = unpack(ARGV)
if redis.call('TYPE', ledger).ok ~= 'hash' or redis.call('TYPE', stream).ok ~= 'stream' or
   redis.call('HGET', ledger, 'generation') ~= generation or redis.call('HGET', ledger, 'mode') ~= 'open' then return 0 end
local raw = redis.call('HGET', ledger, key)
if not raw then return 0 end
local request = cjson.decode(raw)
if request.status ~= 'PROCESSING' then return 0 end
-- No new stock change; a prior XADD whose reply was lost may produce a duplicate.
local message = redis.call('XADD', stream, '*', 'purchase', raw)
request.status = 'QUEUED'
request.message_id = message
redis.call('HSET', ledger, key, cjson.encode(request))
return 1
