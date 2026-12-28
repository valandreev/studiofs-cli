-- Cursor is a string. Never round an ID or a scan cursor through a Lua number.
local meta, _, counts, _, open, history, _, edges, trash = unpack(KEYS)
if redis.call('HGET',meta,'uuid') ~= ARGV[1] or redis.call('HGET',meta,'version') ~= ARGV[2]
   or redis.call('HGET',meta,'checkpoint_publication_state') ~= 'published'
   or redis.call('HLEN',trash) ~= 0
   or redis.call('HLEN',counts)~=redis.call('HLEN',open) then return {} end
local phase=ARGV[3]
if phase=='3' then
  return {'0',tostring(redis.call('HLEN',open)),tostring(redis.call('HLEN',history))}
end
local key=({['0']=edges,['1']=open,['2']=history})[phase]
local page=redis.call('HSCAN',key,ARGV[4],'MATCH',phase=='0' and '[0-9]*:*' or '*','COUNT',32)
-- Compact hashes can legitimately return more than COUNT.
if #page[2]>1024 then return {} end
local result={page[1],tostring(redis.call('HLEN',open)),tostring(redis.call('HLEN',history))}
for i=1,#page[2],2 do
  local field=page[2][i]
  if phase=='0' then
    if page[2][i+1]~='1' or not string.match(field,'^%d+:%d+$') then return {} end
    table.insert(result,field)
  elseif phase=='1' then
    local count=redis.call('HGET',counts,field)
    if not count or not string.match(count,'^[1-9]%d*$') then return {} end
    table.insert(result,(count=='1' and '-1:' or '-3:')..field)
  else
    table.insert(result,'-2:'..field)
  end
end
return result
