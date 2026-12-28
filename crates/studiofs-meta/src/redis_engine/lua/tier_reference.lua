-- Match the first-open-interval PostgreSQL restriction. IDs remain byte strings.
local meta, uploads, counts, cuts, open, history, gc, edges, trash = unpack(KEYS)
local uuid, head, ino, oid = unpack(ARGV)
if redis.call('HGET',meta,'uuid') ~= uuid or redis.call('HGET',meta,'version') ~= head
   or redis.call('HGET',meta,'checkpoint_publication_state') ~= 'published'
   or redis.call('HGET',counts,oid) ~= '1'
   or redis.call('HGET',edges,ino .. ':' .. oid) ~= '1'
   or redis.call('HEXISTS',history,oid) == 1 or redis.call('HLEN',trash) ~= 0
   or redis.call('ZSCORE',gc,oid) then return 0 end
local start = redis.call('HGET',open,oid)
if not start or not string.match(start,'^%d+$') or tonumber(start)>tonumber(head)
   or tonumber(head)>9007199254740991
   or #redis.call('ZRANGEBYSCORE',cuts,start,'+inf','LIMIT',0,1)>0 then return 0 end
if redis.call('HSTRLEN',uploads,oid)>16384 then return 0 end
local raw=redis.call('HGET',uploads,oid)
if raw then
  local doc=cjson.decode(raw)
  if doc.state~='published' or (doc.reconcile_owner or '')~='' then return 0 end
end
return 1
