-- Private EVAL only. KEYS = ordinary meta, protocol, sessions, extension string.
-- ARGV = operation, UUID, [expected H, old bytes, new bytes, publication fence].
-- The caller validates the shared binary frames. Compare the entire validated
-- input, including revision and checkpoint, before replacing it in one SET.
local corrupt, denied, conflict = {1,0,false}, {2,0,false}, {3,0,false}
local limit = 9007199254740992
local function uint(s)
  if type(s) ~= 'string' or #s > 16 or not s:match('^%d+$') then return nil end
  local n = tonumber(s)
  if n < limit and string.format('%.0f',n) == s then return n end
end
local function revision(s)
  if #s <= 20 or #s > 83886080 or s:sub(1,4) ~= 'BYV1' then return nil end
  local digits = s:sub(5,20)
  if not digits:match('^%d+$') then return nil end
  local n = tonumber(digits)
  if n < limit then return n end
end
if #KEYS ~= 4 or #ARGV < 2 then return corrupt end
local meta, proto, sessions, key = KEYS[1], KEYS[2], KEYS[3], KEYS[4]
if redis.call('TYPE',meta).ok ~= 'hash' then return corrupt end
local m = redis.call('HMGET',meta,'uuid','state','version','metadata_format_version',
                     'write_requirement','publication_epoch')
if m[1] ~= ARGV[2] or m[2] ~= 'active' then return denied end
local head = uint(m[3])
if not head then return corrupt end
local kind = redis.call('TYPE',key).ok
if kind ~= 'none' and (kind ~= 'string' or redis.call('PTTL',key) ~= -1
   or redis.call('STRLEN',key) > 83886080) then return corrupt end
local old = redis.call('GET',key)
if old and not revision(old) then return corrupt end
local op = ARGV[1]
if op == 'read' and #ARGV == 2 then return {0,head,old} end
if #ARGV < 5 or not revision(ARGV[5]) then return corrupt end
if ARGV[3] ~= m[3] or (old or '') ~= ARGV[4] then return conflict end
if op == 'restore' then
  if #ARGV ~= 5 or old then return conflict end
elseif op == 'checkpoint' then
  if #ARGV ~= 5 or not old or revision(old) ~= revision(ARGV[5]) then return conflict end
elseif op == 'apply' then
  if #ARGV ~= 11 or not old or revision(old)+1 ~= revision(ARGV[5]) then return conflict end
  local req, caller, epoch, token = uint(m[5]), uint(ARGV[7]), uint(m[6]), uint(ARGV[11])
  if m[4] ~= '7' or ARGV[6] ~= m[4] or not req or not caller or req > caller
     or not epoch or m[6] ~= ARGV[8] or not token or token == 0
     or #ARGV[9] ~= 36 or #ARGV[10] == 0 then return denied end
  local protocol = redis.call('TYPE',proto).ok
  if protocol ~= 'none' and protocol ~= 'hash' then return corrupt end
  local mirror = redis.call('HGET',proto,'policy_epoch')
  if (not mirror and epoch ~= 0) or (mirror and mirror ~= m[6]) then return denied end
  local t = redis.call('TYPE',sessions).ok
  if t == 'none' then return denied end
  if t ~= 'hash' then return corrupt end
  local doc = redis.call('HGET',sessions,ARGV[9])
  if not doc then return denied end
  local ok, s = pcall(cjson.decode,doc)
  if not ok or type(s) ~= 'table' then return corrupt end
  local now = redis.call('TIME')
  local expires = s.lease_expires_at_ms
  if s.active ~= true or s.owner ~= ARGV[10] or s.policy_epoch ~= epoch
     or s.fencing_token ~= token or type(expires) ~= 'number'
     or expires >= limit or expires % 1 ~= 0
     or expires <= now[1]*1000 + math.floor(now[2]/1000) then return denied end
else return corrupt end
redis.call('SET',key,ARGV[5])
return {0,head,false}
