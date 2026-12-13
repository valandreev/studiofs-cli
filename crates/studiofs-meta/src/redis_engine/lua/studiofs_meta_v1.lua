#!lua name=studiofs_meta_v1

-- studiofs_meta_v1: atomic shared-metadata functions for the SFS Redis backend.
-- Protocol: docs/architecture/redis-metadata-keyspace-protocol.md (sections 3-4).
--
-- Lua 5.1 only (Redis 7+ Functions). Versions, counters and timestamps stay
-- below 2^53. 64-bit object ids and inode numbers are opaque decimal strings
-- and are never converted to Lua numbers.
--
-- Two-phase rule. Every function first reads and validates (Phase 1), staging
-- every write into in-memory overlays. Any refusal is returned as
-- {"err", CODE, ...} or an idempotent {"dup", ...} with zero writes. Phase 2
-- only flushes staged values and has no error path. Scripts never PUBLISH: the
-- client publishes change hints only after WAITAOF confirms durability.
--
-- Reply conventions: {"ok", ...} success, {"dup", ...} duplicate, and
-- {"err", CODE, fields...} refusal. A checkpoint age of -1 means unknown: the
-- chk:index key is outside the publication KEYS budget.
--
-- Auxiliary fields written into the trash:auth hash (never a receipt id):
--   m:<receipt_id>  "<state>:<revision>:<inode>:<base_hash>"  (base_hash is
--                   computed by the Rust builder; Lua cannot run SHA-256).
--   i:<inode>       "<receipt_id>" for the retained payload inode.
-- Readers that list trash:auth must skip fields starting with "m:" or "i:".
-- The snap:iref index field "i:<ino>" holds the comma-separated object list.

local COUNTER_LIMIT = 9007199254740992
local FORMAT_VERSION = 7
local MAX_CLIENT_ID_BYTES = 128
local MAX_EVENTS = 4096
local MAX_EVENT_PAYLOAD_BYTES = 4194304
local MAX_WIRE_BYTES = 8388608
local MAX_NAMESPACE = 16777215
local MAX_OBJECT_COUNTER = 549755813887
local MAX_ACKED_THROUGH = 549755813888
local MAX_PRUNE_BATCHES = 64
local MAX_ACCESS_LEVEL = 255
local MAX_EVENT_TYPE = 65535
local TWO_32 = 4294967296
local FRAMING_BYTES = 69
local EMPTY_ACK = '0:0:0:0'
local RETRY_MESSAGE = 'remote deletion retry required'
local J = {}
J.JANITOR_RETRY_MESSAGE = 'cli janitor remote deletion retry required'
local TRASH_STATES = { retained = true, restored = true, purge_user = true, purge_expired = true }

-- ---------------------------------------------------------------------------
-- Errors, numbers and argument cursor
-- ---------------------------------------------------------------------------

local function throw(...)
  error({ 'err', ... }, 0)
end

local function bad(detail)
  throw('INVALID_ARGUMENT', detail)
end

local function refusal(err)
  if type(err) == 'table' and err[1] == 'err' then
    return err
  end
  error(err, 0)
end

local function num(n)
  return string.format('%.0f', n)
end

local function digits(n)
  return #num(n)
end

-- Canonical decimal in [0, 2^53), or nil.
local function uint(s)
  if type(s) ~= 'string' or #s == 0 or #s > 16 or not string.match(s, '^%d+$') then
    return nil
  end
  local n = tonumber(s)
  if n >= COUNTER_LIMIT then
    return nil
  end
  return n
end

local function need_uint(s, what)
  local n = uint(s)
  if n == nil then
    bad(what)
  end
  return n
end

-- Canonical 64-bit decimal id, kept as a string.
local function decimal_id(s)
  if type(s) ~= 'string' or #s == 0 or #s > 20 or not string.match(s, '^%d+$') then
    return nil
  end
  if #s > 1 and string.sub(s, 1, 1) == '0' then
    return nil
  end
  return s
end

local function need_id(s, what)
  if decimal_id(s) == nil then
    bad(what)
  end
  return s
end

local function need_keys(keys, count)
  if #keys ~= count then
    bad('wrong KEYS count')
  end
end

local function cursor(args)
  return { args = args, pos = 0 }
end

local function take(c)
  c.pos = c.pos + 1
  local value = c.args[c.pos]
  if value == nil then
    bad('truncated arguments')
  end
  return value
end

local function finish(c)
  if c.pos ~= #c.args then
    bad('trailing arguments')
  end
end

local function now_ms()
  local t = redis.call('TIME')
  return tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
end

local function expect_type(name, key, want)
  local got = redis.call('TYPE', key)['ok']
  if got ~= 'none' and got ~= want then
    throw('WRONGTYPE', name, want, got)
  end
end

local function decode_doc(raw)
  if raw == nil or raw == false then
    return nil
  end
  local ok, doc = pcall(cjson.decode, raw)
  if ok and type(doc) == 'table' then
    return doc
  end
  return nil
end

-- Parses "a:b:c" with exactly n canonical unsigned fields.
local function parse_fields(raw, n, what)
  local out = {}
  for part in string.gmatch(raw .. ':', '([^:]*):') do
    local v = uint(part)
    if v == nil then
      bad('malformed ' .. what)
    end
    out[#out + 1] = v
  end
  if #out ~= n then
    bad('malformed ' .. what)
  end
  return out
end

local function valid_batch_range(first, last, count)
  return first >= 1 and last >= first and count >= 1 and (last - first + 1) == count
end

-- Parses client:ack "<seq>:<first>:<last>:<count>" or "<seq>:<first>:<last>:<count>:<fp16>".
local function parse_client_ack(raw)
  local parts = {}
  for part in string.gmatch(raw .. ':', '([^:]*):') do
    parts[#parts + 1] = part
  end
  if #parts ~= 4 and #parts ~= 5 then
    bad('malformed client ack')
  end
  local nums = {}
  for i = 1, 4 do
    local v = uint(parts[i])
    if v == nil then
      bad('malformed client ack')
    end
    nums[i] = v
  end
  local fp = nil
  if #parts == 5 then
    if #parts[5] ~= 16 or not string.match(parts[5], '^[0-9a-f]+$') then
      bad('malformed client ack fingerprint')
    end
    fp = parts[5]
  end
  if nums[1] == 0 then
    if nums[2] ~= 0 or nums[3] ~= 0 or nums[4] ~= 0 or fp ~= nil then
      bad('malformed client ack')
    end
  elseif not valid_batch_range(nums[2], nums[3], nums[4]) then
    bad('malformed client ack')
  end
  return nums, fp
end

-- Exact decimal encoding of `ns * 2^39 + counter` in Lua 5.1 (IEEE-754 double)
-- without precision loss across the full 64-bit u64 range.
-- Base 10^6 keeps every intermediate product <= 2.74e13, well below 2^53 (9.007e15).
local function format_object_id(ns, counter)
  local c_hi = math.floor(counter / 1000000)
  local c_lo = counter - c_hi * 1000000
  local lo = ns * 813888 + c_lo
  local carry = math.floor(lo / 1000000)
  lo = lo - carry * 1000000
  local hi = ns * 549755 + c_hi + carry
  if hi == 0 then
    return string.format('%.0f', lo)
  end
  return string.format('%.0f%06.0f', hi, lo)
end

-- Reads an unsigned counter from a hash key; absent defaults to 0, malformed fails closed.
local function read_counter(key, field)
  local raw = redis.call('HGET', key, field)
  if raw == false or raw == nil then
    return 0
  end
  local n = uint(raw)
  if n == nil then
    bad('malformed counter ' .. field)
  end
  return n
end

-- ---------------------------------------------------------------------------
-- Staged hash views: reads are cached, writes are staged until flushed
-- ---------------------------------------------------------------------------

local function view(key)
  return { key = key, cache = {}, dirty = {} }
end

local function vget(v, field)
  local cached = v.cache[field]
  if cached == nil then
    cached = redis.call('HGET', v.key, field) or false
    v.cache[field] = cached
  end
  return cached or nil
end

local function vset(v, field, value)
  v.cache[field] = value or false
  v.dirty[field] = true
end

local function vflush(v)
  for field in pairs(v.dirty) do
    local value = v.cache[field]
    if value then
      redis.call('HSET', v.key, field, value)
    else
      redis.call('HDEL', v.key, field)
    end
  end
end

-- ---------------------------------------------------------------------------
-- Volume, session and publication fences (SFS-1014 checks 1-5)
-- ---------------------------------------------------------------------------

local function meta_view(key)
  expect_type('meta', key, 'hash')
  if redis.call('EXISTS', key) == 0 then
    throw('VOLUME_NOT_FOUND')
  end
  local mv = view(key)
  local state = vget(mv, 'state')
  if state ~= 'active' then
    throw('VOLUME_NOT_ACTIVE', state or '')
  end
  return mv
end

local function meta_count(mv, field, required)
  local n = uint(vget(mv, field))
  if n == nil then
    if required then
      bad('corrupt meta ' .. field)
    end
    return 0
  end
  return n
end

local function session_json(owner, build, caps, epoch, token, heartbeat, lease, active)
  return '{"owner":' .. cjson.encode(owner)
    .. ',"build":' .. cjson.encode(build)
    .. ',"capabilities":' .. caps
    .. ',"policy_epoch":' .. num(epoch)
    .. ',"fencing_token":' .. num(token)
    .. ',"heartbeat_at_ms":' .. num(heartbeat)
    .. ',"lease_expires_at_ms":' .. num(lease)
    .. ',"active":' .. (active and 'true' or 'false') .. '}'
end

local function session_check(sess_key, sid, owner, epoch, token, now)
  expect_type('sess:data', sess_key, 'hash')
  local s = decode_doc(redis.call('HGET', sess_key, sid) or nil)
  if s == nil or s.active ~= true or s.owner ~= owner
      or tonumber(s.policy_epoch) ~= epoch or tonumber(s.fencing_token) ~= token
      or (tonumber(s.lease_expires_at_ms) or 0) <= now then
    throw('SESSION_FENCE_LOST')
  end
end

local function take_fence(c)
  local f = {}
  f.format = need_uint(take(c), 'expected_format_version')
  f.write_req = need_uint(take(c), 'caller_write_requirement')
  f.epoch = need_uint(take(c), 'caller_policy_epoch')
  f.session_id = take(c)
  f.owner = take(c)
  f.token = need_uint(take(c), 'caller_fencing_token')
  if f.session_id == '' then
    bad('caller_session_id')
  end
  return f
end

local function publication_fence(mv, sess_key, f, now)
  local found_format = meta_count(mv, 'metadata_format_version', true)
  if found_format ~= f.format or found_format ~= FORMAT_VERSION then
    throw('FORMAT_MISMATCH', f.format, found_format)
  end
  local write_req = meta_count(mv, 'write_requirement', true)
  if write_req > f.write_req then
    throw('WRITE_REQUIREMENT_NEWER', write_req, f.write_req)
  end
  local epoch = meta_count(mv, 'publication_epoch', true)
  if epoch ~= f.epoch then
    throw('POLICY_EPOCH_STALE', f.epoch, epoch)
  end
  session_check(sess_key, f.session_id, f.owner, f.epoch, f.token, now)
end

-- ---------------------------------------------------------------------------
-- Event stream sizing (mirrors studiofs-meta redis_engine/wire_bytes.rs)
-- ---------------------------------------------------------------------------

local function bulk_len(n)
  return n + digits(n) + 5
end

local function entry_wire(bv, seq, bid, et, ep_len, cid_len, cts)
  local bv_len = digits(bv)
  return FRAMING_BYTES
    + bulk_len(bv_len + 1 + digits(seq))
    + bulk_len(bv_len)
    + bulk_len(#bid)
    + bulk_len(digits(et))
    + bulk_len(ep_len)
    + bulk_len(cid_len)
    + bulk_len(digits(cts))
    + bulk_len(digits(ep_len))
end

local function stream_top_check(events_key, base, floor)
  expect_type('events', events_key, 'stream')
  local top = redis.call('XREVRANGE', events_key, '+', '-', 'COUNT', 1)
  local top_ver = 0
  if #top > 0 then
    top_ver = tonumber(string.match(top[1][1], '^(%d+)%-') or '0')
  end
  local consistent
  if base > floor then
    consistent = (#top > 0 and top_ver == base)
  elseif base == floor then
    consistent = (top_ver <= base)
  else
    consistent = false
  end
  if not consistent then
    throw('STREAM_TOP_MISMATCH', base, top_ver)
  end
end

local function pack_u64(v)
  local lo = v % TWO_32
  local hi = math.floor(v / TWO_32)
  return string.char(
    lo % 256, math.floor(lo / 256) % 256, math.floor(lo / 65536) % 256, math.floor(lo / 16777216) % 256,
    hi % 256, math.floor(hi / 256) % 256, math.floor(hi / 65536) % 256, math.floor(hi / 16777216) % 256)
end

-- ---------------------------------------------------------------------------
-- Argument parsers for publish batches
-- ---------------------------------------------------------------------------

local function parse_trash(c)
  local kind = take(c)
  local receipt = take(c)
  local ino = take(c)
  local state = take(c)
  local expiry = take(c)
  local rev = take(c)
  local base = take(c)
  local record = take(c)
  if kind == 'reject_xattr_removal' or kind == 'check_inode_removal' then
    if receipt ~= '' or state ~= '' or expiry ~= '' or rev ~= '' or base ~= '' or record ~= '' then
      bad('unused trash fields')
    end
    return { kind = kind, ino = need_id(ino, 'trash inode') }
  end
  if kind ~= 'upsert' then
    bad('trash op kind')
  end
  need_id(ino, 'trash inode')
  need_id(receipt, 'trash receipt')
  if receipt == '0' or receipt == '1' or ino == '0' then
    bad('trash id range')
  end
  if not TRASH_STATES[state] then
    bad('trash state')
  end
  local expected_rev = '1'
  if state == 'retained' then
    expected_rev = '0'
  end
  if rev ~= expected_rev then
    bad('trash revision')
  end
  local expiry_rev = nil
  if state == 'purge_expired' then
    expiry_rev = need_uint(expiry, 'expiry revision')
  elseif expiry ~= '' then
    bad('unexpected expiry revision')
  end
  if #base ~= 16 or not string.match(base, '^%x+$') then
    bad('base hash')
  end
  if record == '' then
    bad('retained record')
  end
  return {
    kind = kind, receipt = receipt, ino = ino, state = state,
    expiry = expiry_rev, rev = expected_rev, base = base, record = record,
  }
end

local function parse_acl(c)
  local kind = take(c)
  local field = take(c)
  local access = take(c)
  if field == '' then
    bad('acl field')
  end
  if kind == 'set' then
    local level = need_uint(access, 'acl access level')
    if level > MAX_ACCESS_LEVEL then
      bad('acl access level')
    end
    return { kind = kind, field = field, access = num(level) }
  end
  if kind ~= 'del' or access ~= '' then
    bad('acl op')
  end
  return { kind = kind, field = field }
end

local function parse_inode(c)
  local ino = need_id(take(c), 'inode id')
  local count = need_uint(take(c), 'object count')
  local objects = {}
  for i = 1, count do
    local oid = need_id(take(c), 'object id')
    local ns = need_uint(take(c), 'payload namespace')
    local counter = need_uint(take(c), 'payload counter')
    if ns < 1 or ns > MAX_NAMESPACE or counter > MAX_OBJECT_COUNTER then
      bad('payload namespace or counter range')
    end
    if format_object_id(ns, counter) ~= oid then
      bad('object id disagrees with payload namespace and counter')
    end
    objects[i] = { oid = oid, ns = num(ns), counter = counter }
  end
  return { ino = ino, objects = objects }
end

-- ---------------------------------------------------------------------------
-- Reachability and payload fence (staged in the publish overlays)
-- ---------------------------------------------------------------------------

local function upload_doc(V, oid)
  local raw = vget(V.gcu, oid)
  if raw == nil then
    return nil
  end
  local doc = decode_doc(raw)
  if doc == nil then
    throw('REACHABILITY_INVARIANT', 'malformed gc upload record')
  end
  return doc
end

local function check_payload_fence(V, o)
  local doc = upload_doc(V, o.oid)
  if doc ~= nil then
    if doc.state == 'delete_pending' or doc.state == 'deleted'
        or (doc.state == 'retry_wait' and
            (doc.last_error == RETRY_MESSAGE or doc.last_error == J.JANITOR_RETRY_MESSAGE)) then
      throw('PAYLOAD_PUBLICATION_FENCED', o.oid)
    end
    return
  end
  -- Untracked object below the pruned watermark, with no live reachability: fenced.
  local wm_raw = vget(V.wm, o.ns)
  if wm_raw ~= nil then
    local watermark = uint(wm_raw)
    if watermark == nil then
      bad('malformed watermark')
    end
    if o.counter < watermark and vget(V.refcnt, o.oid) == nil
        and vget(V.open, o.oid) == nil and vget(V.hist, o.oid) == nil then
      throw('PAYLOAD_PUBLICATION_FENCED', o.oid)
    end
  end
end

local function decref(ctx, oid, bv)
  local V = ctx.V
  local count = uint(vget(V.refcnt, oid)) or 0
  if count < 1 then
    throw('REACHABILITY_INVARIANT', 'refcount underflow')
  end
  if count > 1 then
    vset(V.refcnt, oid, num(count - 1))
    return
  end
  local start = uint(vget(V.open, oid))
  if start == nil then
    throw('REACHABILITY_INVARIANT', 'missing open interval')
  end
  vset(V.hist, oid, (vget(V.hist, oid) or '') .. pack_u64(start) .. pack_u64(bv))
  vset(V.open, oid, nil)
  vset(V.refcnt, oid, nil)
  local doc = upload_doc(V, oid)
  if doc ~= nil and doc.state == 'published' then
    table.insert(ctx.zops, { 'ZADD', ctx.K.gc_cand, num(ctx.now), oid })
  end
end

local function incref(ctx, oid, bv)
  local V = ctx.V
  local count = uint(vget(V.refcnt, oid)) or 0
  if count > 0 then
    vset(V.refcnt, oid, num(count + 1))
    return
  end
  if vget(V.open, oid) ~= nil then
    throw('REACHABILITY_INVARIANT', 'open interval already exists')
  end
  vset(V.open, oid, num(bv))
  vset(V.refcnt, oid, '1')
  table.insert(ctx.zops, { 'ZREM', ctx.K.gc_cand, oid })
  local doc = upload_doc(V, oid)
  if doc ~= nil and doc.state ~= 'published' then
    doc.state = 'published'
    vset(V.gcu, oid, cjson.encode(doc))
  end
end

local function apply_inode(ctx, op, bv)
  local V = ctx.V
  local ino = op.ino
  local prev = {}
  local prev_set = {}
  local prev_raw = vget(V.iref, 'i:' .. ino)
  if prev_raw then
    for oid in string.gmatch(prev_raw, '[^,]+') do
      prev[#prev + 1] = oid
      prev_set[oid] = true
    end
  end
  local new_set = {}
  local new_ids = {}
  for _, o in ipairs(op.objects) do
    if new_set[o.oid] then
      bad('duplicate object in inode replacement')
    end
    new_set[o.oid] = true
    new_ids[#new_ids + 1] = o.oid
    check_payload_fence(V, o)
  end
  for _, oid in ipairs(prev) do
    if not new_set[oid] then
      vset(V.iref, ino .. ':' .. oid, nil)
      decref(ctx, oid, bv)
    end
  end
  for _, o in ipairs(op.objects) do
    if not prev_set[o.oid] then
      vset(V.iref, ino .. ':' .. o.oid, '1')
      incref(ctx, o.oid, bv)
    end
  end
  if #new_ids > 0 then
    vset(V.iref, 'i:' .. ino, table.concat(new_ids, ','))
  else
    vset(V.iref, 'i:' .. ino, nil)
  end
end

local function apply_trash(ctx, t)
  local tv = ctx.V.trash
  if t.kind == 'reject_xattr_removal' then
    throw('RETAINED_RECEIPT_REMOVAL', t.ino)
  end
  if t.kind == 'check_inode_removal' then
    -- Mirrors PG reject_receipt_removal: protect published receipt inodes only,
    -- not trashed payload inodes purged in unsplit child-purge groups.
    if vget(tv, t.ino) then
      throw('RETAINED_RECEIPT_REMOVAL', t.ino)
    end
    return
  end
  local meta_field = 'm:' .. t.receipt
  local new_meta = t.state .. ':' .. t.rev .. ':' .. t.ino .. ':' .. t.base
  local current = vget(tv, t.receipt)
  if current == nil then
    if t.state ~= 'retained' or t.rev ~= '0' then
      throw('RETAINED_NO_SHARED_ADMISSION', t.receipt)
    end
    vset(tv, t.receipt, t.record)
    vset(tv, meta_field, new_meta)
    return
  end
  if current == t.record then
    return
  end
  local cs, cr, ci, cb = string.match(vget(tv, meta_field) or '', '^([%w_]+):(%d+):(%d+):(%x+)$')
  if cs ~= 'retained' or cr ~= '0' or ci ~= t.ino or cb ~= t.base
      or t.rev ~= '1' or t.state == 'retained' then
    throw('RETAINED_CONFLICTING_TRANSITION', t.ino)
  end
  if t.state == 'purge_expired' then
    local settings_rev = uint(vget(ctx.V.settings, 'revision'))
    if settings_rev == nil then
      bad('settings revision missing')
    end
    if settings_rev ~= t.expiry then
      throw('RETAINED_STALE_EXPIRY', t.receipt, t.expiry, settings_rev)
    end
  end
  vset(tv, t.receipt, t.record)
  vset(tv, meta_field, new_meta)
end

local function apply_acl(ctx, a)
  if a.kind == 'set' then
    vset(ctx.V.acl, a.field, a.access .. ':' .. num(ctx.now))
  else
    vset(ctx.V.acl, a.field, nil)
  end
end

-- ---------------------------------------------------------------------------
-- Settings event staging (shared by CAS and S3 settings updates)
-- ---------------------------------------------------------------------------

local function settings_plan(K, mv, sv, client_id, cts, et, ep)
  if #client_id == 0 then
    bad('client_id')
  end
  if #client_id > MAX_CLIENT_ID_BYTES then
    throw('EVENT_TOO_LARGE', #client_id, MAX_CLIENT_ID_BYTES)
  end
  if et > MAX_EVENT_TYPE or #ep > MAX_EVENT_PAYLOAD_BYTES then
    bad('settings event size')
  end
  local revision = uint(vget(sv, 'revision'))
  if revision == nil then
    bad('settings revision missing')
  end
  local base = meta_count(mv, 'version', true)
  local floor = meta_count(mv, 'event_log_prune_floor', false)
  stream_top_check(K.events, base, floor)
  local bv = base + 1
  if bv >= COUNTER_LIMIT or revision + 1 >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'version')
  end
  local total_before = meta_count(mv, 'total_event_payload_bytes', false)
  if total_before + #ep >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'total_event_payload_bytes')
  end
  local next_rev = revision + 1
  local bid = 'settings:' .. num(next_rev)
  local wire = entry_wire(bv, 1, bid, et, #ep, #client_id, cts)
  local page_wire = wire + 1 + digits(1) + 2
  if page_wire > MAX_WIRE_BYTES then
    throw('EVENT_TOO_LARGE', page_wire, MAX_WIRE_BYTES)
  end
  return {
    bv = bv, next_rev = next_rev, bid = bid, et = et, ep = ep, cid = client_id,
    cts = cts, wire = wire, total = total_before + #ep,
  }
end

local function settings_commit(K, plan, next_payload, now)
  redis.call('XADD', K.events, num(plan.bv) .. '-1',
    'bv', num(plan.bv), 'bid', plan.bid, 'et', num(plan.et), 'ep', plan.ep,
    'cid', plan.cid, 'cts', num(plan.cts), 'len', num(#plan.ep))
  redis.call('HSET', K.events_idx, num(plan.bv), '1:' .. num(plan.wire))
  redis.call('HSET', K.settings, 'revision', num(plan.next_rev))
  redis.call('HSET', K.settings, 'payload', next_payload)
  redis.call('HSET', K.settings, 'updated_at_ms', num(now))
  redis.call('HSET', K.meta, 'version', num(plan.bv))
  redis.call('HSET', K.meta, 'total_event_payload_bytes', num(plan.total))
  -- Notify slot kept for reply-decoder stability (always 0): the client
  -- publishes the hint only after WAITAOF confirms the write is durable.
  return 0
end

-- ---------------------------------------------------------------------------
-- Guard wrapper: validate returns (reply, commit); refusals become replies
-- ---------------------------------------------------------------------------

local function guarded(validate)
  return function(keys, args)
    local ok, reply, commit = pcall(validate, keys, args)
    if not ok then
      return refusal(reply)
    end
    if commit == nil then
      return reply
    end
    return commit()
  end
end

-- ---------------------------------------------------------------------------
-- sfs_publish_event_batch (19 KEYS)
-- ---------------------------------------------------------------------------

local function dup_reply(first, last, count, mv, slot_acked)
  return {
    'dup', first, last, count,
    meta_count(mv, 'version', true),
    meta_count(mv, 'checkpoint_version', false),
    meta_count(mv, 'total_event_payload_bytes', false),
    meta_count(mv, 'checkpoint_total_event_bytes', false),
    -1,
    slot_acked and 1 or 0,
  }
end

local function publish_validate(keys, args)
  need_keys(keys, 19)
  local K = {
    meta = keys[1], proto = keys[2], sess = keys[3], ack = keys[4], receipts = keys[5],
    receipts_ver = keys[6], settings = keys[7], trash = keys[8], acl = keys[9],
    events = keys[10], events_idx = keys[11], iref = keys[12], refcnt = keys[13],
    open = keys[14], hist = keys[15], reach_batches = keys[16], gcu = keys[17],
    gc_cand = keys[18], wm = keys[19],
  }

  -- Pure parse of the whole request before any read.
  local c = cursor(args)
  local f = take_fence(c)
  local slot = need_uint(take(c), 'caller_client_slot')
  local seq = need_uint(take(c), 'caller_slot_seq')
  local req_fp = take(c)
  if #req_fp ~= 16 or not string.match(req_fp, '^[0-9a-f]+$') then
    bad('request_fingerprint')
  end
  local client_id = take(c)
  if #client_id == 0 then
    bad('client_id')
  end
  if #client_id > MAX_CLIENT_ID_BYTES then
    throw('EVENT_TOO_LARGE', #client_id, MAX_CLIENT_ID_BYTES)
  end
  local cts = need_uint(take(c), 'client_timestamp_ms')
  local digest = take(c)
  if digest ~= '' and #digest ~= 32 then
    bad('retained_publication_digest length')
  end
  local wm_ns_raw = take(c)
  local wm_acked_raw = take(c)
  local batch_count = need_uint(take(c), 'batch_count')
  if batch_count < 1 then
    bad('batch_count')
  end
  local batches = {}
  local total_events = 0
  local total_ep = 0
  for b = 1, batch_count do
    local bat = { events = {}, trash = {}, acl = {}, inodes = {} }
    local event_count = need_uint(take(c), 'event_count')
    if event_count < 1 then
      bad('event_count')
    end
    for e = 1, event_count do
      local et = need_uint(take(c), 'event_type')
      if et > MAX_EVENT_TYPE then
        bad('event_type')
      end
      local ep = take(c)
      bat.events[e] = { et = et, ep = ep }
      total_events = total_events + 1
      total_ep = total_ep + #ep
    end
    local trash_count = need_uint(take(c), 'trash_op_count')
    for t = 1, trash_count do
      bat.trash[t] = parse_trash(c)
    end
    local acl_count = need_uint(take(c), 'acl_op_count')
    for a = 1, acl_count do
      bat.acl[a] = parse_acl(c)
    end
    local inode_count = need_uint(take(c), 'inode_replace_count')
    for i = 1, inode_count do
      bat.inodes[i] = parse_inode(c)
    end
    batches[b] = bat
  end
  finish(c)

  local wm = nil
  if wm_ns_raw ~= '' or wm_acked_raw ~= '' then
    local ns = uint(wm_ns_raw)
    local acked = uint(wm_acked_raw)
    if ns == nil or acked == nil or ns < 1 or ns > MAX_NAMESPACE or acked > MAX_ACKED_THROUGH then
      bad('payload watermark')
    end
    wm = { ns = num(ns), acked = acked }
  end

  -- Phase 1: reads and fences (no writes).
  local now = now_ms()
  local mv = meta_view(K.meta)
  expect_type('proto', K.proto, 'hash')
  expect_type('client:ack', K.ack, 'hash')
  expect_type('receipts', K.receipts, 'hash')
  expect_type('receipts:ver', K.receipts_ver, 'zset')
  expect_type('settings', K.settings, 'hash')
  expect_type('trash:auth', K.trash, 'hash')
  expect_type('acl', K.acl, 'hash')
  expect_type('events:idx', K.events_idx, 'hash')
  expect_type('snap:iref', K.iref, 'hash')
  expect_type('snap:refcnt', K.refcnt, 'hash')
  expect_type('snap:reach:open', K.open, 'hash')
  expect_type('snap:reach:hist', K.hist, 'hash')
  expect_type('snap:reach:batches', K.reach_batches, 'zset')
  expect_type('gc:uploads', K.gcu, 'hash')
  expect_type('gc:cand', K.gc_cand, 'zset')
  expect_type('watermarks', K.wm, 'hash')
  publication_fence(mv, K.sess, f, now)

  local V = {
    meta = mv, ack = view(K.ack), receipts = view(K.receipts), trash = view(K.trash),
    acl = view(K.acl), iref = view(K.iref), refcnt = view(K.refcnt), open = view(K.open),
    hist = view(K.hist), gcu = view(K.gcu), wm = view(K.wm), settings = view(K.settings),
  }

  local slot_field = num(slot)
  local ack_raw = vget(V.ack, slot_field)
  if ack_raw == nil then
    throw('SLOT_RETIRED', slot_field)
  end
  local prev, prev_fp = parse_client_ack(ack_raw)
  if seq == prev[1] then
    if prev_fp ~= req_fp then
      throw('CAS_CONFLICT', 'client_ack', prev[1] + 1, seq)
    end
    return dup_reply(prev[2], prev[3], prev[4], mv, true), nil
  end
  if seq ~= prev[1] + 1 then
    throw('CAS_CONFLICT', 'client_ack', prev[1] + 1, seq)
  end
  if digest ~= '' then
    local receipt_raw = vget(V.receipts, digest)
    if receipt_raw ~= nil then
      local r = parse_fields(receipt_raw, 3, 'receipt')
      if not valid_batch_range(r[1], r[2], r[3]) then
        bad('malformed receipt')
      end
      return dup_reply(r[1], r[2], r[3], mv, false), nil
    end
  end

  if total_events > MAX_EVENTS then
    throw('EVENT_TOO_LARGE', total_events, MAX_EVENTS)
  end
  if total_ep > MAX_EVENT_PAYLOAD_BYTES then
    throw('EVENT_TOO_LARGE', total_ep, MAX_EVENT_PAYLOAD_BYTES)
  end

  local base = meta_count(mv, 'version', true)
  local floor = meta_count(mv, 'event_log_prune_floor', false)
  stream_top_check(K.events, base, floor)
  if base + batch_count >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'version')
  end
  local total_before = meta_count(mv, 'total_event_payload_bytes', false)
  if total_before + total_ep >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'total_event_payload_bytes')
  end
  local chk_ver = meta_count(mv, 'checkpoint_version', false)
  local chk_total = meta_count(mv, 'checkpoint_total_event_bytes', false)
  local bid = slot_field .. ':' .. num(seq)
  local cts_s = num(cts)
  local cid_len = #client_id
  local wire_total = 0
  local binfo = {}
  local events = {}
  for b = 1, batch_count do
    local bv = base + b
    local bat = batches[b]
    local bw = 0
    for e, ev in ipairs(bat.events) do
      bw = bw + entry_wire(bv, e, bid, ev.et, #ev.ep, cid_len, cts)
      events[#events + 1] = {
        id = num(bv) .. '-' .. num(e), bv = num(bv), bid = bid, et = num(ev.et),
        ep = ev.ep, cid = client_id, cts = cts_s, len = num(#ev.ep),
      }
    end
    binfo[b] = { bv = bv, count = #bat.events, wire = bw }
    wire_total = wire_total + bw
  end
  local total_wire = wire_total + 1 + digits(total_events) + 2
  if total_wire > MAX_WIRE_BYTES then
    throw('EVENT_TOO_LARGE', total_wire, MAX_WIRE_BYTES)
  end

  -- Phase 1 overlays: per-batch trash, ACL and reachability, in batch order.
  local zops = {}
  local ctx = { V = V, K = K, zops = zops, now = now }
  for b = 1, batch_count do
    local bv = binfo[b].bv
    if redis.call('ZSCORE', K.reach_batches, num(bv)) then
      throw('REACHABILITY_INVARIANT', 'batch already recorded')
    end
    local bat = batches[b]
    for _, t in ipairs(bat.trash) do
      apply_trash(ctx, t)
    end
    for _, a in ipairs(bat.acl) do
      apply_acl(ctx, a)
    end
    for _, op in ipairs(bat.inodes) do
      apply_inode(ctx, op, bv)
    end
    zops[#zops + 1] = { 'ZADD', K.reach_batches, 'NX', num(bv), num(bv) }
  end

  local last = base + batch_count
  local meta_total = total_before + total_ep
  if wm ~= nil then
    local wm_raw = vget(V.wm, wm.ns)
    local wm_old = 0
    if wm_raw ~= nil then
      wm_old = uint(wm_raw)
      if wm_old == nil then
        bad('malformed watermark')
      end
    end
    if wm.acked > wm_old then
      vset(V.wm, wm.ns, num(wm.acked))
    end
  end
  if digest ~= '' then
    vset(V.receipts, digest, num(base + 1) .. ':' .. num(last) .. ':' .. num(batch_count))
    table.insert(zops, { 'ZADD', K.receipts_ver, num(last), digest })
  end
  vset(V.ack, slot_field, num(seq) .. ':' .. num(base + 1) .. ':' .. num(last) .. ':' .. num(batch_count) .. ':' .. req_fp)
  vset(V.meta, 'version', num(last))
  vset(V.meta, 'total_event_payload_bytes', num(meta_total))

  local commit = function()
    for _, ev in ipairs(events) do
      redis.call('XADD', K.events, ev.id, 'bv', ev.bv, 'bid', ev.bid, 'et', ev.et,
        'ep', ev.ep, 'cid', ev.cid, 'cts', ev.cts, 'len', ev.len)
    end
    for _, bi in ipairs(binfo) do
      redis.call('HSET', K.events_idx, num(bi.bv), num(bi.count) .. ':' .. num(bi.wire))
    end
    vflush(V.ack)
    vflush(V.receipts)
    vflush(V.meta)
    vflush(V.trash)
    vflush(V.acl)
    vflush(V.iref)
    vflush(V.refcnt)
    vflush(V.open)
    vflush(V.hist)
    vflush(V.gcu)
    vflush(V.wm)
    for _, z in ipairs(zops) do
      redis.call(unpack(z))
    end
    return {
      -- Notify slot is always 0: the client publishes the hint after WAITAOF.
      'ok', base + 1, last, batch_count, last, chk_ver, meta_total, chk_total, -1,
      0, total_wire,
    }
  end
  return nil, commit
end

-- ---------------------------------------------------------------------------
-- sfs_validate_publication_session (3 KEYS, read-only)
-- ---------------------------------------------------------------------------

local function validate_session_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local f = take_fence(c)
  finish(c)
  local now = now_ms()
  local mv = meta_view(keys[1])
  expect_type('proto', keys[2], 'hash')
  publication_fence(mv, keys[3], f, now)
  return { 'ok' }, nil
end

-- ---------------------------------------------------------------------------
-- sfs_touch_aof_barrier (2 KEYS)
-- ---------------------------------------------------------------------------

local function touch_barrier_validate(keys, args)
  need_keys(keys, 2)
  finish(cursor(args))
  meta_view(keys[1])
  expect_type('meta:aof_barrier', keys[2], 'string')
  return nil, function()
    redis.call('SET', keys[2], '1')
    return { 'ok' }
  end
end

-- ---------------------------------------------------------------------------
-- Session lifecycle (3 or 4 KEYS)
-- ---------------------------------------------------------------------------

local function register_session_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local sid = take(c)
  local owner = take(c)
  local build = take(c)
  local caps = take(c)
  local ttl = need_uint(take(c), 'ttl_ms')
  local expected_epoch = need_uint(take(c), 'expected_policy_epoch')
  finish(c)
  if sid == '' or ttl < 1 then
    bad('session arguments')
  end
  if decode_doc(caps) == nil then
    bad('capabilities json')
  end
  local mv = meta_view(keys[1])
  expect_type('sess:data', keys[2], 'hash')
  expect_type('sess:exp', keys[3], 'zset')
  local epoch = meta_count(mv, 'publication_epoch', true)
  if epoch ~= expected_epoch then
    throw('POLICY_EPOCH_STALE', expected_epoch, epoch)
  end
  if redis.call('HEXISTS', keys[2], sid) == 1 then
    bad('session already registered')
  end
  local now = now_ms()
  if now + ttl >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'lease_expires_at_ms')
  end
  local lease = now + ttl
  local json = session_json(owner, build, caps, epoch, 1, now, lease, true)
  return nil, function()
    redis.call('HSET', keys[2], sid, json)
    redis.call('ZADD', keys[3], num(lease), sid)
    return { 'ok', 1, epoch, now, lease }
  end
end

-- Extracts the stored owner/build/capabilities/epoch of a session record.
local function stored_session(raw, s)
  local build = ''
  if type(s.build) == 'string' then
    build = s.build
  end
  local caps = string.match(raw, '"capabilities":(%b{})')
    or string.match(raw, '"capabilities":(%b[])')
    or '[]'
  return build, caps, tonumber(s.policy_epoch) or 0
end

local function renew_session_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local sid = take(c)
  local owner = take(c)
  local token = need_uint(take(c), 'caller_fencing_token')
  local ttl = need_uint(take(c), 'ttl_ms')
  local live = take(c)
  local expected_epoch = need_uint(take(c), 'expected_policy_epoch')
  finish(c)
  if sid == '' or ttl < 1 or (live ~= '1' and live ~= '0') then
    bad('renew arguments')
  end
  local mv = meta_view(keys[1])
  local epoch = meta_count(mv, 'publication_epoch', true)
  if epoch ~= expected_epoch then
    throw('POLICY_EPOCH_STALE', expected_epoch, epoch)
  end
  expect_type('sess:data', keys[2], 'hash')
  expect_type('sess:exp', keys[3], 'zset')
  expect_type('client:ack', keys[4], 'hash')
  local raw = redis.call('HGET', keys[2], sid) or nil
  local s = decode_doc(raw)
  if s == nil or s.active ~= true or s.owner ~= owner then
    throw('SESSION_FENCE_LOST')
  end
  local stored_token = tonumber(s.fencing_token)
  if stored_token == nil then
    bad('corrupt session fencing token')
  end
  local build, caps, old_epoch = stored_session(raw, s)
  -- Port renewals (live = 0) advance the stored epoch monotonically to the
  -- server epoch, like PostgreSQL `GREATEST(policy_epoch, $5)`. Publication
  -- refreshes (live = 1) keep the exact SFS-1014 epoch match.
  if old_epoch > expected_epoch or (live == '1' and old_epoch ~= expected_epoch) then
    throw('POLICY_EPOCH_STALE', expected_epoch, old_epoch)
  end
  local now = now_ms()
  local expired = (tonumber(s.lease_expires_at_ms) or 0) <= now
  -- The caller's fencing token must match in both modes: a stale holder never
  -- renews, even when the stored lease is still live.
  if stored_token ~= token then
    throw('SESSION_FENCE_LOST')
  end
  local new_token = stored_token
  if live == '1' then
    if expired then
      throw('SESSION_FENCE_LOST')
    end
  elseif expired then
    -- Reacquire after expiry: a fresh fencing generation (SharedSessionPort::renew_session).
    new_token = stored_token + 1
  end
  if new_token >= COUNTER_LIMIT or now + ttl >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'fencing_token')
  end
  local lease = now + ttl
  local json = session_json(owner, build, caps, epoch, new_token, now, lease, true)
  return nil, function()
    redis.call('HSET', keys[2], sid, json)
    redis.call('ZADD', keys[3], num(lease), sid)
    return { 'ok', new_token, epoch, now, lease }
  end
end

local function close_session_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local sid = take(c)
  local owner = take(c)
  finish(c)
  if sid == '' then
    bad('session id')
  end
  meta_view(keys[1])
  expect_type('sess:data', keys[2], 'hash')
  expect_type('sess:exp', keys[3], 'zset')
  local raw = redis.call('HGET', keys[2], sid) or nil
  local s = decode_doc(raw)
  if s == nil or s.owner ~= owner then
    throw('SESSION_FENCE_LOST')
  end
  local token = tonumber(s.fencing_token)
  if token == nil then
    bad('corrupt session fencing token')
  end
  local now = now_ms()
  local build, caps, epoch = stored_session(raw, s)
  if s.active ~= true then
    return { 'ok', token, epoch, now, tonumber(s.lease_expires_at_ms) or now }, nil
  end
  if token + 1 >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'fencing_token')
  end
  local json = session_json(owner, build, caps, epoch, token + 1, now, now, false)
  return nil, function()
    redis.call('HSET', keys[2], sid, json)
    redis.call('ZADD', keys[3], num(now), sid)
    return { 'ok', token + 1, epoch, now, now }
  end
end

-- ---------------------------------------------------------------------------
-- sfs_release_client_ack (4 KEYS)
-- ---------------------------------------------------------------------------

local function release_ack_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local f = take_fence(c)
  local slot = need_uint(take(c), 'client_slot')
  local final_seq = need_uint(take(c), 'final_slot_seq')
  finish(c)
  local now = now_ms()
  local mv = meta_view(keys[1])
  expect_type('proto', keys[2], 'hash')
  expect_type('client:ack', keys[4], 'hash')
  publication_fence(mv, keys[3], f, now)
  local slot_field = num(slot)
  local raw = redis.call('HGET', keys[4], slot_field) or nil
  if raw == nil then
    throw('SLOT_RETIRED', slot_field)
  end
  local ack = parse_client_ack(raw)
  if ack[1] ~= final_seq then
    throw('CAS_CONFLICT', 'client_ack', final_seq, ack[1])
  end
  return nil, function()
    redis.call('HDEL', keys[4], slot_field)
    return { 'ok' }
  end
end

-- ---------------------------------------------------------------------------
-- sfs_reserve_counter (3 KEYS)
-- ---------------------------------------------------------------------------

local function reserve_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local kind = take(c)
  finish(c)
  meta_view(keys[1])
  expect_type('counters', keys[2], 'hash')
  expect_type('client:ack', keys[3], 'hash')
  if kind == 'client_slot' then
    local next_slot = read_counter(keys[2], 'next_client_slot') + 1
    if next_slot >= COUNTER_LIMIT then
      throw('COUNTER_OVERFLOW', 'next_client_slot')
    end
    local slot_field = num(next_slot)
    if redis.call('HEXISTS', keys[3], slot_field) == 1 then
      bad('client slot already exists')
    end
    return nil, function()
      redis.call('HSET', keys[2], 'next_client_slot', slot_field)
      redis.call('HSET', keys[3], slot_field, EMPTY_ACK)
      return { 'ok', next_slot }
    end
  end
  if kind ~= 'allocator_namespaces' then
    bad('reserve kind')
  end
  local cur = read_counter(keys[2], 'next_allocator_namespace')
  local second = cur + 2
  if second > MAX_NAMESPACE then
    throw('COUNTER_OVERFLOW', 'next_allocator_namespace')
  end
  return nil, function()
    redis.call('HSET', keys[2], 'next_allocator_namespace', num(second))
    return { 'ok', cur + 1, second }
  end
end

-- ---------------------------------------------------------------------------
-- sfs_advance_watermark (2 KEYS)
-- ---------------------------------------------------------------------------

local function advance_watermark_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local ns = need_uint(take(c), 'namespace')
  local acked = need_uint(take(c), 'acked_through')
  finish(c)
  if ns < 1 or ns > MAX_NAMESPACE or acked > MAX_ACKED_THROUGH then
    bad('watermark range')
  end
  meta_view(keys[1])
  expect_type('watermarks', keys[2], 'hash')
  local field = num(ns)
  local old = read_counter(keys[2], field)
  return nil, function()
    if acked > old then
      redis.call('HSET', keys[2], field, num(acked))
    end
    return { 'ok', math.max(old, acked) }
  end
end

-- ---------------------------------------------------------------------------
-- sfs_cas_volume_settings (6 KEYS)
-- ---------------------------------------------------------------------------

local function cas_settings_validate(keys, args)
  need_keys(keys, 6)
  local c = cursor(args)
  local f = take_fence(c)
  local expected = need_uint(take(c), 'expected_revision')
  local client_id = take(c)
  local cts = need_uint(take(c), 'client_timestamp_ms')
  local et = need_uint(take(c), 'event_type')
  local ep = take(c)
  local next_payload = take(c)
  finish(c)
  if next_payload == '' then
    bad('next_payload')
  end
  local K = {
    meta = keys[1], proto = keys[2], sess = keys[3], settings = keys[4],
    events = keys[5], events_idx = keys[6],
  }
  local now = now_ms()
  local mv = meta_view(K.meta)
  expect_type('proto', K.proto, 'hash')
  expect_type('settings', K.settings, 'hash')
  expect_type('events:idx', K.events_idx, 'hash')
  publication_fence(mv, K.sess, f, now)
  local sv = view(K.settings)
  local current = uint(vget(sv, 'revision'))
  if current == nil then
    bad('settings revision missing')
  end
  if current ~= expected then
    return { 'err', 'SETTINGS_REVISION_CONFLICT', num(current), vget(sv, 'payload') or '' }, nil
  end
  local plan = settings_plan(K, mv, sv, client_id, cts, et, ep)
  return nil, function()
    return { 'ok', plan.bv, settings_commit(K, plan, next_payload, now) }
  end
end

-- ---------------------------------------------------------------------------
-- sfs_update_s3_settings (7 KEYS, always 16 ARGV)
-- ---------------------------------------------------------------------------

local function update_s3_validate(keys, args)
  need_keys(keys, 7)
  local c = cursor(args)
  local f = take_fence(c)
  local expected_uuid = take(c)
  local expected_info = take(c)
  local next_info = take(c)
  local has_update = take(c)
  local expected_rev_raw = take(c)
  local next_payload = take(c)
  local client_id = take(c)
  local cts_raw = take(c)
  local et_raw = take(c)
  local ep = take(c)
  finish(c)
  if decode_doc(next_info) == nil then
    bad('format_info json')
  end
  if has_update ~= '1' and has_update ~= '0' then
    bad('has_settings_update')
  end
  local K = {
    meta = keys[1], proto = keys[2], sess = keys[3], format_info = keys[4],
    settings = keys[5], events = keys[6], events_idx = keys[7],
  }
  local now = now_ms()
  local mv = meta_view(K.meta)
  expect_type('proto', K.proto, 'hash')
  expect_type('format_info', K.format_info, 'string')
  expect_type('settings', K.settings, 'hash')
  expect_type('events:idx', K.events_idx, 'hash')
  publication_fence(mv, K.sess, f, now)
  local uuid = vget(mv, 'uuid') or ''
  if uuid ~= expected_uuid then
    throw('VOLUME_UUID_MISMATCH', expected_uuid, uuid)
  end
  local current_info = redis.call('GET', K.format_info)
  if current_info == false then
    throw('FORMAT_INFO_NOT_FOUND')
  end
  if current_info ~= expected_info then
    throw('FORMAT_INFO_CONFLICT')
  end
  if has_update == '0' then
    return nil, function()
      redis.call('SET', K.format_info, next_info)
      return { 'ok', 0, 0, 0 }
    end
  end
  if #next_payload == 0 then
    bad('settings payload empty')
  end
  local expected_rev = need_uint(expected_rev_raw, 'expected_settings_revision')
  local sv = view(K.settings)
  local cur_rev = uint(vget(sv, 'revision'))
  if cur_rev == nil then
    bad('settings revision missing')
  end
  if cur_rev ~= expected_rev then
    throw('SETTINGS_REVISION_CONFLICT', cur_rev, vget(sv, 'payload') or '')
  end
  local cts = need_uint(cts_raw, 'client_timestamp_ms')
  local et = need_uint(et_raw, 'event_type')
  local plan = settings_plan(K, mv, sv, client_id, cts, et, ep)
  return nil, function()
    redis.call('SET', K.format_info, next_info)
    local notify = settings_commit(K, plan, next_payload, now)
    return { 'ok', plan.bv, plan.next_rev, notify }
  end
end

-- ---------------------------------------------------------------------------
-- sfs_prune_event_log (7 KEYS)
-- ---------------------------------------------------------------------------

local function min_score(key)
  local r = redis.call('ZRANGE', key, 0, 0, 'WITHSCORES')
  if #r == 0 then
    return nil
  end
  return tonumber(r[2])
end

-- Parses `<count> <cap>...` maintain capabilities from the cursor into a set.
local function take_caps(c)
  local cap_count = need_uint(take(c), 'maintain_capability_count')
  local caller_caps = {}
  for _ = 1, cap_count do
    local cap = take(c)
    if cap == '' then
      bad('empty maintain capability')
    end
    caller_caps[cap] = true
  end
  return caller_caps
end

-- SFS-1016 maintenance fence, shared by event-log prune and object deletion
-- claims. `expected_epoch` nil skips the epoch compare (deletion claims read the
-- epoch inside their own script); the capability check always applies.
-- Returns the locked publication epoch.
local function maintenance_fence(mv, proto_key, expected_epoch, caller_caps)
  local found_epoch = meta_count(mv, 'publication_epoch', true)
  if expected_epoch ~= nil and found_epoch ~= expected_epoch then
    throw('MAINTENANCE_FENCED', 'policy_epoch_stale', expected_epoch, found_epoch)
  end
  local req_raw = redis.call('HGET', proto_key, 'requirements_json')
  if req_raw == false or req_raw == nil then
    if redis.call('EXISTS', proto_key) == 1 or found_epoch > 0 then
      bad('proto requirements_json missing')
    end
  else
    local req_doc = decode_doc(req_raw)
    if req_doc == nil or type(req_doc.maintain) ~= 'table' then
      bad('corrupt proto requirements_json')
    end
    for _, cap in ipairs(req_doc.maintain) do
      if type(cap) ~= 'string' or cap == '' then
        bad('corrupt proto maintain capability')
      end
      if not caller_caps[cap] then
        throw('MAINTENANCE_FENCED', 'maintenance_capability_missing', cap)
      end
    end
  end
  return found_epoch
end

-- Safe pruning ceiling: the published baseline checkpoint version bounded by
-- retained Snapshot v2 sources and cuts. An unpublished baseline contributes 0.
local function prune_safe_ceiling(mv, src_key, cut_key)
  local safe = 0
  if vget(mv, 'checkpoint_publication_state') == 'published' then
    safe = meta_count(mv, 'checkpoint_version', false)
  end
  local src_min = min_score(src_key)
  if src_min ~= nil and src_min < safe then
    safe = src_min
  end
  local cut_min = min_score(cut_key)
  if cut_min ~= nil and cut_min < safe then
    safe = cut_min
  end
  return safe
end

local function prune_validate(keys, args)
  need_keys(keys, 7)
  local c = cursor(args)
  local epoch = need_uint(take(c), 'maintenance_epoch')
  local max_batches = need_uint(take(c), 'max_batches')
  local caller_caps = take_caps(c)
  finish(c)
  if max_batches < 1 then
    bad('max_batches')
  end
  local mv = meta_view(keys[1])
  expect_type('proto', keys[2], 'hash')
  expect_type('events', keys[3], 'stream')
  expect_type('events:idx', keys[4], 'hash')
  expect_type('snap:src_floor', keys[5], 'zset')
  expect_type('snap:cuts', keys[6], 'zset')
  expect_type('snap:reach:batches', keys[7], 'zset')
  maintenance_fence(mv, keys[2], epoch, caller_caps)
  local floor = meta_count(mv, 'event_log_prune_floor', false)
  local rows = meta_count(mv, 'event_log_pruned_rows', false)
  local safe = prune_safe_ceiling(mv, keys[5], keys[6])
  if safe <= floor then
    return { 'ok', 0, floor, safe, rows, 0 }, nil
  end
  local step = math.min(max_batches, MAX_PRUNE_BATCHES)
  local new_floor = math.min(safe, floor + step)
  local members = redis.call('ZRANGEBYSCORE', keys[7], '-inf', num(new_floor),
    'LIMIT', 0, MAX_PRUNE_BATCHES)
  return nil, function()
    local pruned = redis.call('XTRIM', keys[3], 'MINID', num(new_floor + 1) .. '-0')
    for v = floor + 1, new_floor do
      redis.call('HDEL', keys[4], num(v))
    end
    for _, m in ipairs(members) do
      redis.call('ZREM', keys[7], m)
    end
    redis.call('HSET', keys[1], 'event_log_prune_floor', num(new_floor))
    redis.call('HSET', keys[1], 'event_log_pruned_rows', num(rows + pruned))
    return { 'ok', pruned, new_floor, safe, rows + pruned, 1 }
  end
end

-- ---------------------------------------------------------------------------
-- Global volume identity reservation & rollback (4 {global} KEYS:
-- vol:names, vol:uuids, vols, vol:init_owner). The reserving attempt's
-- init token is recorded in vol:init_owner; release requires it, so a delayed
-- or repeated release can never remove a newer attempt's reservation.
-- ---------------------------------------------------------------------------

local function reserve_volume_identity_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local vol_id = need_uint(take(c), 'volume_id')
  local name = take(c)
  local uuid = take(c)
  local owner = take(c)
  finish(c)
  if vol_id < 1 or name == '' or uuid == '' or owner == '' then
    bad('volume identity arguments')
  end
  expect_type('vol:names', keys[1], 'hash')
  expect_type('vol:uuids', keys[2], 'hash')
  expect_type('vols', keys[3], 'set')
  expect_type('vol:init_owner', keys[4], 'hash')
  local id_str = num(vol_id)
  if redis.call('SISMEMBER', keys[3], id_str) == 1 then
    throw('VOLUME_ALREADY_EXISTS', 'id')
  end
  if redis.call('HEXISTS', keys[1], name) == 1 then
    throw('VOLUME_ALREADY_EXISTS', 'name')
  end
  if redis.call('HEXISTS', keys[2], uuid) == 1 then
    throw('VOLUME_ALREADY_EXISTS', 'uuid')
  end
  return nil, function()
    redis.call('HSET', keys[1], name, id_str)
    redis.call('HSET', keys[2], uuid, id_str)
    redis.call('SADD', keys[3], id_str)
    -- The UUID and server time let a later init reclaim a reservation whose
    -- attempt stopped before staging; see `sfs_begin_destroy` reclaim mode.
    redis.call('HSET', keys[4], id_str, owner, 'uuid:' .. id_str, uuid,
      'at:' .. id_str, num(now_ms()))
    return { 'ok' }
  end
end

local function release_volume_identity_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local vol_id = need_uint(take(c), 'volume_id')
  local name = take(c)
  local uuid = take(c)
  local owner = take(c)
  finish(c)
  if vol_id < 1 or name == '' or uuid == '' or owner == '' then
    bad('volume identity arguments')
  end
  expect_type('vol:names', keys[1], 'hash')
  expect_type('vol:uuids', keys[2], 'hash')
  expect_type('vols', keys[3], 'set')
  expect_type('vol:init_owner', keys[4], 'hash')
  local id_str = num(vol_id)
  -- The owner and the full identity must match, so a release never leaves
  -- name/UUID mappings behind or removes another attempt's reservation.
  if redis.call('HGET', keys[4], id_str) ~= owner
      or redis.call('HGET', keys[1], name) ~= id_str
      or redis.call('HGET', keys[2], uuid) ~= id_str then
    throw('VOLUME_INIT_ABORTED')
  end
  return nil, function()
    redis.call('HDEL', keys[1], name)
    redis.call('HDEL', keys[2], uuid)
    redis.call('SREM', keys[3], id_str)
    redis.call('HDEL', keys[4], id_str, 'uuid:' .. id_str, 'at:' .. id_str)
    return { 'ok' }
  end
end

-- ---------------------------------------------------------------------------
-- Destroy fence (protocol 2.3 step 1; 4 {v:<id>} KEYS: meta, sess:exp,
-- settings, format_info)
--
-- Verifies the (volume_id, name, uuid) identity and that no client session
-- lease is live, then sets `meta.state = "destroying"` and records the fencing
-- mode as `meta.destroying_by`. Every mutating function requires
-- `state == "active"`, so nothing recreates volume keys afterwards.
--
-- Mode `destroy` (`studiofs destroy`, SFS-1169) carries the exact stored
-- `format_info` the operator confirmed. A changed `format_info` refuses, so the
-- payload is deleted under the binding shown. On a fenced volume it replies
-- `ok` (adopting a reclaim fence as a full destroy), so a retry resumes.
--
-- Mode `reclaim` fences only an init that stopped before its head-0 checkpoint:
-- head still 0, checkpoint not published, and the stage
-- (`settings.updated_at_ms`, server time, unchanged until the first settings
-- event moves the head) at least `min_age_ms` old. A volume a full destroy
-- fenced (`destroying_by` other than `reclaim`) and a seeded volume reply
-- `seeded` with zero writes, so a reclaim never adopts a full destroy's fence.
-- ---------------------------------------------------------------------------

local function begin_destroy_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local vol_id = need_uint(take(c), 'volume_id')
  local name = take(c)
  local uuid = take(c)
  local mode = take(c)
  local min_age_ms = need_uint(take(c), 'min_age_ms')
  local expected_info = take(c)
  finish(c)
  local destroy = mode == 'destroy'
  if vol_id < 1 or name == '' or uuid == '' or (not destroy and mode ~= 'reclaim')
      or (expected_info ~= '') ~= destroy then
    bad('begin destroy arguments')
  end
  expect_type('meta', keys[1], 'hash')
  expect_type('sess:exp', keys[2], 'zset')
  expect_type('settings', keys[3], 'hash')
  expect_type('format_info', keys[4], 'string')
  if redis.call('EXISTS', keys[1]) == 0 then
    throw('VOLUME_NOT_FOUND')
  end
  local mv = view(keys[1])
  if vget(mv, 'volume_id') ~= num(vol_id) or vget(mv, 'name') ~= name
      or vget(mv, 'uuid') ~= uuid then
    throw('VOLUME_ALREADY_EXISTS', 'meta')
  end
  local state = vget(mv, 'state')
  if state ~= 'active' and state ~= 'destroying' then
    throw('VOLUME_NOT_ACTIVE', state or '')
  end
  local by = vget(mv, 'destroying_by')
  local now = now_ms()
  if destroy then
    if redis.call('GET', keys[4]) ~= expected_info then
      throw('STORAGE_BINDING_CHANGED')
    end
    if state == 'destroying' then
      if by == 'destroy' then
        return { 'ok' }, nil
      end
      return nil, function()
        redis.call('HSET', keys[1], 'destroying_by', 'destroy')
        return { 'ok' }
      end
    end
  else
    -- An unpublished checkpoint means no client ever discovered the volume; an
    -- interrupted `studiofs load` leaves its restored head above 0.
    if (state == 'destroying' and by ~= 'reclaim')
        or vget(mv, 'checkpoint_publication_state') == 'published' then
      return { 'seeded' }, nil
    end
    local staged_at = uint(redis.call('HGET', keys[3], 'updated_at_ms') or nil)
    if staged_at == nil or now - staged_at < min_age_ms then
      throw('VOLUME_INIT_RECENT')
    end
    if state == 'destroying' then
      return { 'ok' }, nil
    end
  end
  local live = redis.call('ZCOUNT', keys[2], '(' .. num(now), '+inf')
  if live > 0 then
    throw('VOLUME_SESSIONS_LIVE', live)
  end
  return nil, function()
    redis.call('HSET', keys[1], 'state', 'destroying', 'destroying_by', mode)
    return { 'ok' }
  end
end

-- ---------------------------------------------------------------------------
-- Fenced 2-phase volume initialization (3 {v:<id>} KEYS: meta, format_info, settings)
--
-- Staging writes `format_info` and `settings` with a unique `init_token`.
-- Activation (`sfs_activate_volume`, 4 KEYS incl. `crypto:keys`) requires
-- `settings.init_token == init_token` and `meta` absent, then atomically clears
-- `init_token`, stores the active key record (refusing a different existing one),
-- and writes `meta=active`.
-- Abort (`sfs_abort_volume_init`) atomically either observes `meta=active`
-- (returning `{"active"}` with 0 writes) or removes the staging of its token
-- (destroying `init_token` so any delayed in-flight `sfs_activate_volume`
-- carrying that token is permanently rejected by the server with 0 writes).
-- Abort also leaves `settings.fenced:<init_token>`, even on an empty slot, so a
-- delayed `sfs_stage_volume_init` of that token is refused as well: a stalled
-- init can never stage under an identity that was released. Volume IDs are
-- never reused, so the fence field is never in the way of another attempt.
-- ---------------------------------------------------------------------------

local function stage_volume_init_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local init_token = take(c)
  local format_json = take(c)
  local settings_rev = need_uint(take(c), 'settings_revision')
  local settings_json = take(c)
  finish(c)
  if init_token == '' or decode_doc(format_json) == nil or settings_json == '' then
    bad('stage volume init arguments')
  end
  expect_type('meta', keys[1], 'hash')
  expect_type('format_info', keys[2], 'string')
  expect_type('settings', keys[3], 'hash')
  if redis.call('EXISTS', keys[1]) == 1 then
    throw('VOLUME_ALREADY_EXISTS', 'meta')
  end
  if redis.call('HEXISTS', keys[3], 'fenced:' .. init_token) == 1 then
    throw('VOLUME_INIT_ABORTED')
  end
  -- `settings` may hold only abort fences of earlier tokens; `payload` marks staging.
  if redis.call('EXISTS', keys[2]) == 1 or redis.call('HEXISTS', keys[3], 'payload') == 1 then
    throw('VOLUME_ALREADY_EXISTS', 'staging')
  end
  local now = now_ms()
  return nil, function()
    redis.call('SET', keys[2], format_json)
    redis.call(
      'HSET', keys[3],
      'revision', num(settings_rev),
      'payload', settings_json,
      'updated_at_ms', num(now),
      'init_token', init_token
    )
    return { 'ok', now }
  end
end

local function activate_volume_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local init_token = take(c)
  local vol_id = need_uint(take(c), 'volume_id')
  local name = take(c)
  local uuid = take(c)
  local format_version = need_uint(take(c), 'metadata_format_version')
  local write_req = need_uint(take(c), 'write_requirement')
  local created_at_ms = need_uint(take(c), 'created_at_ms')
  local encryption_enabled = need_uint(take(c), 'encryption_enabled')
  local encryption_format = need_uint(take(c), 'encryption_format_version')
  local active_key_id = need_uint(take(c), 'active_crypto_key_id')
  local crypto_json = take(c)
  finish(c)
  if init_token == '' or vol_id < 1 or name == '' or uuid == '' then
    bad('activate volume arguments')
  end
  if encryption_enabled > 1 or decode_doc(crypto_json) == nil then
    bad('activate crypto arguments')
  end
  expect_type('meta', keys[1], 'hash')
  expect_type('format_info', keys[2], 'string')
  expect_type('settings', keys[3], 'hash')
  expect_type('crypto:keys', keys[4], 'hash')
  if redis.call('EXISTS', keys[1]) == 1 then
    throw('VOLUME_ALREADY_EXISTS', 'meta')
  end
  if redis.call('EXISTS', keys[2]) == 0 then
    throw('VOLUME_INIT_ABORTED')
  end
  local staged_token = redis.call('HGET', keys[3], 'init_token')
  if staged_token ~= init_token then
    throw('VOLUME_INIT_ABORTED')
  end
  -- Key material is written once: an identical record is a no-op, a different one refuses.
  local key_field = num(active_key_id)
  local existing_key = redis.call('HGET', keys[4], key_field)
  if existing_key ~= false and existing_key ~= crypto_json then
    throw('VOLUME_CRYPTO_KEY_CONFLICT', key_field)
  end
  local id_str = num(vol_id)
  return nil, function()
    redis.call('HDEL', keys[3], 'init_token')
    if existing_key == false then
      redis.call('HSET', keys[4], key_field, crypto_json)
    end
    redis.call(
      'HSET', keys[1],
      'volume_id', id_str,
      'name', name,
      'uuid', uuid,
      'state', 'active',
      'metadata_format_version', num(format_version),
      'write_requirement', num(write_req),
      'publication_epoch', '0',
      'version', '0',
      'checkpoint_version', '0',
      'checkpoint_generation', '0',
      'checkpoint_publication_state', 'pending',
      'checkpoint_sha256', '',
      'checkpoint_total_event_bytes', '0',
      'event_log_prune_floor', '0',
      'event_log_pruned_rows', '0',
      'total_event_payload_bytes', '0',
      'created_at_ms', num(created_at_ms),
      'encryption_enabled', num(encryption_enabled),
      'encryption_format_version', num(encryption_format),
      'active_crypto_key_id', key_field
    )
    return { 'ok' }
  end
end

local function abort_volume_init_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local init_token = take(c)
  local vol_id = need_uint(take(c), 'volume_id')
  local name = take(c)
  local uuid = take(c)
  finish(c)
  if init_token == '' or vol_id < 1 or name == '' or uuid == '' then
    bad('abort volume init arguments')
  end
  expect_type('meta', keys[1], 'hash')
  expect_type('format_info', keys[2], 'string')
  expect_type('settings', keys[3], 'hash')
  if redis.call('EXISTS', keys[1]) == 1 then
    local mv = view(keys[1])
    if vget(mv, 'state') == 'active'
        and vget(mv, 'volume_id') == num(vol_id)
        and vget(mv, 'name') == name
        and vget(mv, 'uuid') == uuid then
      return { 'active' }, nil
    end
    throw('VOLUME_ALREADY_EXISTS', 'meta')
  end
  local fence = 'fenced:' .. init_token
  local staged_token = redis.call('HGET', keys[3], 'init_token')
  if staged_token == false and redis.call('EXISTS', keys[2]) == 0 then
    -- Nothing staged: fence the token so its delayed stage cannot land later.
    return nil, function()
      redis.call('HSET', keys[3], fence, '1')
      return { 'aborted' }
    end
  end
  if staged_token ~= init_token then
    throw('VOLUME_INIT_ABORTED')
  end
  -- Abort only the staging of this identity.
  local staged = decode_doc(redis.call('GET', keys[2]))
  if staged == nil or staged.name ~= name or staged.uuid ~= uuid then
    throw('VOLUME_ALREADY_EXISTS', 'staging')
  end
  return nil, function()
    redis.call('DEL', keys[2])
    redis.call('HDEL', keys[3], 'revision', 'payload', 'updated_at_ms', 'init_token')
    redis.call('HSET', keys[3], fence, '1')
    return { 'aborted' }
  end
end

-- ---------------------------------------------------------------------------
-- Atomic `{global}` layout registry commit (2 KEYS: layout, layout:lock)
--
-- Verifies lock ownership AND re-validates that no existing component in
-- `layout` is newer, unknown, or malformed before writing all component records
-- stamped with server `TIME` and releasing `layout:lock`.
-- ---------------------------------------------------------------------------

local function commit_layout_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local lock_token = take(c)
  local count = need_uint(take(c), 'layout component count')
  if lock_token == '' or count < 1 then
    bad('commit layout arguments')
  end
  local entries = {}
  local expected_versions = {}
  for i = 1, count do
    local name = take(c)
    local ver = need_uint(take(c), 'layout component version')
    local checksum = take(c)
    if name == '' or ver < 1 or #checksum ~= 16 or not string.match(checksum, '^[0-9a-f]+$') then
      bad('layout component entry')
    end
    entries[i] = { name = name, ver = ver, checksum = checksum }
    expected_versions[name] = ver
  end
  finish(c)
  expect_type('layout', keys[1], 'hash')
  expect_type('layout:lock', keys[2], 'string')
  if redis.call('GET', keys[2]) ~= lock_token then
    throw('LAYOUT_LOCK_LOST')
  end
  local existing = redis.call('HGETALL', keys[1])
  for i = 1, #existing, 2 do
    local name = existing[i]
    local raw = existing[i + 1]
    local known = expected_versions[name]
    if known == nil then
      throw('LAYOUT_COMPONENT_UNKNOWN', name)
    end
    local ver_s, hex_s, ts_s = string.match(raw, '^(%d+):([0-9a-f]+):(%d+)$')
    local found = uint(ver_s)
    if found == nil or #hex_s ~= 16 or uint(ts_s) == nil then
      throw('LAYOUT_COMPONENT_MALFORMED', name)
    end
    if found > known then
      throw('LAYOUT_COMPONENT_NEWER', name, found, known)
    end
  end
  local now = now_ms()
  local now_s = num(now)
  return nil, function()
    for _, e in ipairs(entries) do
      redis.call('HSET', keys[1], e.name, num(e.ver) .. ':' .. e.checksum .. ':' .. now_s)
    end
    redis.call('DEL', keys[2])
    return { 'ok' }
  end
end

-- ---------------------------------------------------------------------------
-- Chunked serving checkpoints (SFS-1044)
--
-- chk:lease    HASH owner, fencing_token, expires_at_ms (single-flight publisher)
-- chk:index    HASH "<format>:<schema>" -> manifest JSON of the published generation
-- chk:active   HASH "<gen>" -> "<format>:<schema>" for generations referenced by chk:index
-- chk:staging  HASH "<gen>" -> staging JSON of an in-flight upload
-- chk:parts    HASH "<gen>" -> number of distinct chunks uploaded for a staging generation
-- chk:readers  ZSET "<gen>:<reader>" scored by the reader pin expiry (server TIME)
-- chk:reap     HASH "<gen>" -> "<chunks>:<next_idx>" retired or orphaned generations
-- chk:blob:<gen>:<idx>  STRING immutable chunk of at most 1 MiB
--
-- A generation becomes visible only through the atomic chk:index switch in
-- sfs_commit_checkpoint, so a crash during upload never exposes partial bytes.
-- JSON document numbers are stored as decimal strings (cjson keeps 14 digits).
-- ---------------------------------------------------------------------------

local CHECKPOINT_CHUNK_BYTES = 1048576
local MAX_CHECKPOINT_CHUNKS = 65536
local MAX_REAP_CHUNKS = 64
local MAX_EXCLUDED_CHECKPOINTS = 8
-- Bounds every chk:index scan (index_refs, selection) to O(16) manifests.
local MAX_CHECKPOINT_ENCODINGS = 16
local MAX_FORMAT_ID = 32767
local BASELINE_ENCODING = '4:1'

local function key_base(key, suffix)
  if string.sub(key, -#suffix) ~= suffix then
    bad('unexpected key name ' .. suffix)
  end
  return string.sub(key, 1, #key - #suffix)
end

local function blob_key_name(base, gen, idx)
  return base .. 'chk:blob:' .. num(gen) .. ':' .. num(idx)
end

local function doc_uint(doc, field)
  local n = uint(doc[field])
  if n == nil then
    bad('corrupt checkpoint document ' .. field)
  end
  return n
end

local function checkpoint_lease_check(lease_key, owner, token, now)
  expect_type('chk:lease', lease_key, 'hash')
  local held_owner = redis.call('HGET', lease_key, 'owner')
  local held_token = uint(redis.call('HGET', lease_key, 'fencing_token') or nil)
  local expiry = uint(redis.call('HGET', lease_key, 'expires_at_ms') or nil)
  if held_owner ~= owner or held_token ~= token or expiry == nil or expiry <= now then
    throw('CHECKPOINT_LEASE_LOST')
  end
end

local function manifest(index_key, enc)
  local raw = redis.call('HGET', index_key, enc)
  if raw == false or raw == nil then
    return nil
  end
  local doc = decode_doc(raw)
  if doc == nil then
    bad('corrupt checkpoint manifest ' .. enc)
  end
  return doc
end

-- Generations referenced by any chk:index manifest, as a set of decimal strings.
local function index_refs(index_key)
  local refs = {}
  local entries = redis.call('HGETALL', index_key)
  for i = 1, #entries, 2 do
    local doc = decode_doc(entries[i + 1])
    if doc == nil or uint(doc.gen) == nil then
      bad('corrupt checkpoint manifest ' .. entries[i])
    end
    refs[doc.gen] = true
  end
  return refs
end

-- chk:active value "<format>:<schema>:<chunks>"; returns the chunk count.
-- A two-field "<format>:<schema>" marker (written by pre-release builds of
-- this library) carries no count, so reclamation conservatively covers the
-- maximum: unlinking absent chunk keys is harmless, leaking present ones is not.
local function active_chunks(raw)
  if type(raw) ~= 'string' then
    bad('corrupt chk:active entry')
  end
  local _, _, chunks = string.match(raw, '^(%d+):(%d+):(%d+)$')
  if chunks ~= nil then
    local n = uint(chunks)
    if n == nil then
      bad('corrupt chk:active entry')
    end
    return n
  end
  if string.match(raw, '^%d+:%d+$') then
    return MAX_CHECKPOINT_CHUNKS
  end
  bad('corrupt chk:active entry')
end

local function staging_doc(staging_key, gen)
  local doc = decode_doc(redis.call('HGET', staging_key, num(gen)) or nil)
  if doc == nil then
    throw('CHECKPOINT_STAGING_LOST', gen)
  end
  return doc
end

-- sfs_claim_checkpoint_lease (2 KEYS: meta, chk:lease)
local function claim_checkpoint_lease_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local owner = take(c)
  local ttl = need_uint(take(c), 'ttl_ms')
  finish(c)
  if owner == '' or ttl < 1 then
    bad('checkpoint lease arguments')
  end
  meta_view(keys[1])
  expect_type('chk:lease', keys[2], 'hash')
  local now = now_ms()
  local held_owner = redis.call('HGET', keys[2], 'owner')
  local held_token = uint(redis.call('HGET', keys[2], 'fencing_token') or nil)
  local expiry = uint(redis.call('HGET', keys[2], 'expires_at_ms') or nil) or 0
  local live = expiry > now
  if held_owner and held_owner ~= owner and live then
    return { 'busy' }, nil
  end
  local token = 1
  if held_token ~= nil then
    if held_owner == owner and live then
      token = held_token
    else
      token = held_token + 1
    end
  end
  local expires = now + ttl
  return nil, function()
    redis.call('HSET', keys[2], 'owner', owner, 'fencing_token', num(token),
      'expires_at_ms', num(expires))
    return { 'ok', token, expires }
  end
end

-- sfs_release_checkpoint_lease (1 KEY: chk:lease)
local function release_checkpoint_lease_validate(keys, args)
  need_keys(keys, 1)
  local c = cursor(args)
  local owner = take(c)
  local token = need_uint(take(c), 'fencing_token')
  finish(c)
  expect_type('chk:lease', keys[1], 'hash')
  local held_owner = redis.call('HGET', keys[1], 'owner')
  local held_token = uint(redis.call('HGET', keys[1], 'fencing_token') or nil)
  if held_owner ~= owner or held_token ~= token then
    return { 'ok', 0 }, nil
  end
  local now = now_ms()
  return nil, function()
    redis.call('HSET', keys[1], 'expires_at_ms', num(now))
    return { 'ok', 1 }
  end
end

-- sfs_begin_checkpoint (8 KEYS: meta, sess:data, chk:lease, chk:index,
-- chk:staging, chk:parts, chk:reap, chk:active)
local function begin_checkpoint_validate(keys, args)
  need_keys(keys, 8)
  local c = cursor(args)
  local f = take_fence(c)
  local owner = take(c)
  local token = need_uint(take(c), 'checkpoint_fencing_token')
  local format = need_uint(take(c), 'checkpoint_format')
  local schema = need_uint(take(c), 'checkpoint_schema')
  local version = need_uint(take(c), 'checkpoint_version')
  local total_bytes = need_uint(take(c), 'checkpoint_total_event_bytes')
  local byte_len = need_uint(take(c), 'checkpoint_byte_len')
  local chunks = need_uint(take(c), 'checkpoint_chunks')
  local sha = take(c)
  finish(c)
  if format > MAX_FORMAT_ID or schema > MAX_FORMAT_ID then
    bad('checkpoint encoding')
  end
  if byte_len < 1 or chunks < 1 or chunks > MAX_CHECKPOINT_CHUNKS
      or chunks ~= math.ceil(byte_len / CHECKPOINT_CHUNK_BYTES) then
    bad('checkpoint chunk layout')
  end
  if #sha ~= 64 or not string.match(sha, '^[0-9a-f]+$') then
    bad('checkpoint sha256')
  end
  local now = now_ms()
  local mv = meta_view(keys[1])
  publication_fence(mv, keys[2], f, now)
  checkpoint_lease_check(keys[3], owner, token, now)
  expect_type('chk:index', keys[4], 'hash')
  expect_type('chk:staging', keys[5], 'hash')
  expect_type('chk:parts', keys[6], 'hash')
  expect_type('chk:reap', keys[7], 'hash')
  expect_type('chk:active', keys[8], 'hash')
  local head = meta_count(mv, 'version', true)
  if version > head then
    throw('CHECKPOINT_AHEAD_OF_HEAD', version, head)
  end
  local meta_total = meta_count(mv, 'total_event_payload_bytes', false)
  if total_bytes > meta_total then
    throw('CHECKPOINT_TOTAL_AHEAD', total_bytes, meta_total)
  end
  local enc = num(format) .. ':' .. num(schema)
  local current = manifest(keys[4], enc)
  if current ~= nil and doc_uint(current, 'version') >= version then
    throw('CHECKPOINT_SUPERSEDED', doc_uint(current, 'version'), version)
  end
  -- Refuse a new encoding over the cap before any chunk is uploaded; commit
  -- re-checks it in case another encoding was published meanwhile.
  if current == nil and redis.call('HLEN', keys[4]) >= MAX_CHECKPOINT_ENCODINGS then
    throw('CHECKPOINT_ENCODING_LIMIT', MAX_CHECKPOINT_ENCODINGS)
  end
  -- An absent sequence starts at zero; a present but malformed one is corrupt.
  local seq_raw = vget(mv, 'checkpoint_gen_seq')
  local seq = 0
  if seq_raw ~= nil and seq_raw ~= false then
    seq = need_uint(seq_raw, 'corrupt meta checkpoint_gen_seq')
  end
  local gen = seq + 1
  if gen >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'checkpoint_gen_seq')
  end
  -- Never reuse a generation that is published, staged, or queued for reaping.
  if redis.call('HEXISTS', keys[8], num(gen)) == 1
      or redis.call('HEXISTS', keys[5], num(gen)) == 1
      or redis.call('HEXISTS', keys[7], num(gen)) == 1 then
    bad('checkpoint generation reuse')
  end
  -- Only the single lease holder stages, so any earlier staging entry is an
  -- orphan of a crashed or abandoned upload. Self-heal before staging:
  --  * a staged generation already referenced by chk:index is a commit whose
  --    cleanup did not finish: keep it, only clear its staging records;
  --  * any other staged generation is retired for bounded reaping;
  --  * a chk:active generation no longer referenced by chk:index (a superseded
  --    generation whose retirement did not finish) is retired as well.
  local refs = index_refs(keys[4])
  local finish_cleanup = {}
  local orphans = {}
  local retiring = {}
  local staged = redis.call('HGETALL', keys[5])
  for i = 1, #staged, 2 do
    if refs[staged[i]] then
      finish_cleanup[#finish_cleanup + 1] = staged[i]
    else
      local doc = decode_doc(staged[i + 1])
      local orphan_chunks = MAX_CHECKPOINT_CHUNKS
      if doc ~= nil and uint(doc.chunks) ~= nil then
        orphan_chunks = uint(doc.chunks)
      end
      orphans[#orphans + 1] = { staged[i], orphan_chunks }
      retiring[staged[i]] = true
    end
  end
  -- chk:parts fields without a staging entry (a cleanup stopped between its
  -- two deletions) are always safe to clear.
  local stray_parts = {}
  local parts = redis.call('HGETALL', keys[6])
  for i = 1, #parts, 2 do
    if redis.call('HEXISTS', keys[5], parts[i]) == 0 then
      stray_parts[#stray_parts + 1] = parts[i]
    end
  end
  local active = redis.call('HGETALL', keys[8])
  for i = 1, #active, 2 do
    if not refs[active[i]] and not retiring[active[i]] then
      orphans[#orphans + 1] = { active[i], active_chunks(active[i + 1]) }
      retiring[active[i]] = true
    end
  end
  local doc = cjson.encode({
    owner = owner, token = num(token), format = num(format), schema = num(schema),
    version = num(version), total_event_bytes = num(total_bytes), len = num(byte_len),
    chunks = num(chunks), sha256 = sha, started_at_ms = num(now),
  })
  return nil, function()
    for _, g in ipairs(stray_parts) do
      redis.call('HDEL', keys[6], g)
    end
    -- Parts before staging everywhere: staging absence implies parts absence.
    for _, g in ipairs(finish_cleanup) do
      redis.call('HDEL', keys[6], g)
      redis.call('HDEL', keys[5], g)
    end
    for _, o in ipairs(orphans) do
      -- Queue before unprotecting: a stop between the two leaves the
      -- generation both queued and active, which reaping refuses but the next
      -- begin retires again; never in neither, where its chunks would leak.
      redis.call('HSET', keys[7], o[1], num(o[2]) .. ':0')
      redis.call('HDEL', keys[8], o[1])
      redis.call('HDEL', keys[6], o[1])
      redis.call('HDEL', keys[5], o[1])
    end
    redis.call('HSET', keys[1], 'checkpoint_gen_seq', num(gen))
    redis.call('HSET', keys[5], num(gen), doc)
    redis.call('HSET', keys[6], num(gen), '0')
    return { 'ok', gen, #orphans }
  end
end

-- sfs_put_checkpoint_chunk (4 KEYS: chk:lease, chk:staging, chk:parts,
-- chk:blob:<gen>:<idx>)
local function put_checkpoint_chunk_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local owner = take(c)
  local token = need_uint(take(c), 'checkpoint_fencing_token')
  local gen = need_uint(take(c), 'checkpoint_generation')
  local idx = need_uint(take(c), 'chunk_index')
  local bytes = take(c)
  finish(c)
  local now = now_ms()
  checkpoint_lease_check(keys[1], owner, token, now)
  expect_type('chk:staging', keys[2], 'hash')
  expect_type('chk:parts', keys[3], 'hash')
  expect_type('chk:blob', keys[4], 'string')
  local doc = staging_doc(keys[2], gen)
  if doc.owner ~= owner or doc_uint(doc, 'token') ~= token then
    throw('CHECKPOINT_LEASE_LOST')
  end
  local chunks = doc_uint(doc, 'chunks')
  local byte_len = doc_uint(doc, 'len')
  if idx >= chunks then
    bad('chunk_index')
  end
  if keys[4] ~= blob_key_name(key_base(keys[2], 'chk:staging'), gen, idx) then
    bad('chunk key')
  end
  local want = CHECKPOINT_CHUNK_BYTES
  if idx == chunks - 1 then
    want = byte_len - (chunks - 1) * CHECKPOINT_CHUNK_BYTES
  end
  if #bytes ~= want then
    bad('chunk length')
  end
  local received = uint(redis.call('HGET', keys[3], num(gen)) or nil) or 0
  local existing = redis.call('GET', keys[4])
  if existing ~= false and existing ~= nil then
    -- Chunks are immutable: an identical retry is a no-op, different bytes are refused.
    if existing ~= bytes then
      throw('CHECKPOINT_CHUNK_CONFLICT', gen, idx)
    end
    return { 'ok', received }, nil
  end
  return nil, function()
    redis.call('SET', keys[4], bytes)
    received = received + 1
    redis.call('HSET', keys[3], num(gen), num(received))
    return { 'ok', received }
  end
end

-- sfs_commit_checkpoint (9 KEYS: meta, sess:data, chk:lease, chk:index,
-- chk:active, chk:staging, chk:parts, chk:reap, format_info)
local function commit_checkpoint_validate(keys, args)
  need_keys(keys, 9)
  local c = cursor(args)
  local f = take_fence(c)
  local owner = take(c)
  local token = need_uint(take(c), 'checkpoint_fencing_token')
  local gen = need_uint(take(c), 'checkpoint_generation')
  finish(c)
  local now = now_ms()
  local mv = meta_view(keys[1])
  publication_fence(mv, keys[2], f, now)
  checkpoint_lease_check(keys[3], owner, token, now)
  expect_type('chk:index', keys[4], 'hash')
  expect_type('chk:active', keys[5], 'hash')
  expect_type('chk:staging', keys[6], 'hash')
  expect_type('chk:parts', keys[7], 'hash')
  expect_type('chk:reap', keys[8], 'hash')
  expect_type('format_info', keys[9], 'string')
  local doc = staging_doc(keys[6], gen)
  if doc.owner ~= owner or doc_uint(doc, 'token') ~= token then
    throw('CHECKPOINT_LEASE_LOST')
  end
  local chunks = doc_uint(doc, 'chunks')
  local received = uint(redis.call('HGET', keys[7], num(gen)) or nil) or 0
  if received ~= chunks then
    throw('CHECKPOINT_INCOMPLETE', received, chunks)
  end
  local version = doc_uint(doc, 'version')
  local head = meta_count(mv, 'version', true)
  if version > head then
    throw('CHECKPOINT_AHEAD_OF_HEAD', version, head)
  end
  local enc = doc.format .. ':' .. doc.schema
  local current = manifest(keys[4], enc)
  if current == nil and redis.call('HLEN', keys[4]) >= MAX_CHECKPOINT_ENCODINGS then
    throw('CHECKPOINT_ENCODING_LIMIT', MAX_CHECKPOINT_ENCODINGS)
  end
  local publication = 1
  local retired = nil
  if current ~= nil then
    if doc_uint(current, 'version') >= version then
      throw('CHECKPOINT_SUPERSEDED', doc_uint(current, 'version'), version)
    end
    publication = doc_uint(current, 'publication_generation') + 1
    retired = { doc_uint(current, 'gen'), doc_uint(current, 'chunks') }
    if retired[1] == gen then
      bad('checkpoint generation already published')
    end
  end
  local total_bytes = doc_uint(doc, 'total_event_bytes')
  local meta_total = meta_count(mv, 'total_event_payload_bytes', false)
  if total_bytes > meta_total then
    throw('CHECKPOINT_TOTAL_AHEAD', total_bytes, meta_total)
  end
  local entry = cjson.encode({
    gen = num(gen), format = doc.format, schema = doc.schema, version = num(version),
    chunks = num(chunks), len = doc.len, sha256 = doc.sha256,
    total_event_bytes = num(total_bytes), published_at_ms = num(now),
    publication_generation = num(publication),
  })
  local format_present = redis.call('EXISTS', keys[9])
  -- Write order keeps every prefix safe if the script stops early:
  --  1. chk:active protects the new generation from reaping;
  --  2. chk:index makes it visible;
  --  3. meta moves the baseline prune anchor only after it is visible;
  --  4. the superseded generation is queued in chk:reap, then removed from
  --     chk:active, so it is never in neither and its chunks cannot leak;
  --  5. chk:parts, then chk:staging are cleared last, so staging absence
  --     (checked by sfs_checkpoint_commit_status) proves every earlier write.
  -- sfs_begin_checkpoint repairs any prefix left by an interrupted commit.
  return nil, function()
    redis.call('HSET', keys[5], num(gen), enc .. ':' .. num(chunks))
    redis.call('HSET', keys[4], enc, entry)
    if enc == BASELINE_ENCODING then
      redis.call(
        'HSET', keys[1],
        'checkpoint_version', num(version),
        'checkpoint_generation', num(publication),
        'checkpoint_publication_state', 'published',
        'checkpoint_sha256', doc.sha256,
        'checkpoint_total_event_bytes', num(total_bytes),
        'checkpoint_published_at_ms', num(now)
      )
    end
    if retired ~= nil then
      -- Queue for reaping first, then drop the protection (see begin).
      redis.call('HSET', keys[8], num(retired[1]), num(retired[2]) .. ':0')
      redis.call('HDEL', keys[5], num(retired[1]))
    end
    -- Parts before staging: staging absence then proves the whole commit.
    redis.call('HDEL', keys[7], num(gen))
    redis.call('HDEL', keys[6], num(gen))
    return { 'ok', version, publication, head, meta_total, total_bytes, format_present, gen }
  end
end

-- sfs_checkpoint_commit_status (6 KEYS: meta, chk:index, chk:active,
-- chk:staging, chk:parts, format_info), read-only.
--
-- Atomically classifies a commit of <gen> for <format>:<schema>:
--   {"committed", version, publication_generation, head, meta_total,
--    total_event_bytes, format_present} only when every write of the commit
--    is present; {"absent"} when chk:index does not reference <gen>;
--   {"partial"} when the switch started but did not finish.
local function checkpoint_commit_status_validate(keys, args)
  need_keys(keys, 6)
  local c = cursor(args)
  local format = need_uint(take(c), 'checkpoint_format')
  local schema = need_uint(take(c), 'checkpoint_schema')
  local gen = need_uint(take(c), 'checkpoint_generation')
  finish(c)
  local mv = meta_view(keys[1])
  expect_type('chk:index', keys[2], 'hash')
  expect_type('chk:active', keys[3], 'hash')
  expect_type('chk:staging', keys[4], 'hash')
  expect_type('chk:parts', keys[5], 'hash')
  expect_type('format_info', keys[6], 'string')
  local enc = num(format) .. ':' .. num(schema)
  local current = manifest(keys[2], enc)
  if current == nil or doc_uint(current, 'gen') ~= gen then
    return { 'absent' }, nil
  end
  local version = doc_uint(current, 'version')
  local complete = redis.call('HEXISTS', keys[3], num(gen)) == 1
    and redis.call('HEXISTS', keys[4], num(gen)) == 0
    and redis.call('HEXISTS', keys[5], num(gen)) == 0
  if complete and enc == BASELINE_ENCODING then
    complete = vget(mv, 'checkpoint_publication_state') == 'published'
      and uint(vget(mv, 'checkpoint_version')) == version
      and vget(mv, 'checkpoint_sha256') == current.sha256
  end
  if not complete then
    return { 'partial' }, nil
  end
  return {
    'committed', version, doc_uint(current, 'publication_generation'),
    meta_count(mv, 'version', true), meta_count(mv, 'total_event_payload_bytes', false),
    doc_uint(current, 'total_event_bytes'), redis.call('EXISTS', keys[6]),
  }, nil
end

-- sfs_pin_checkpoint (4 KEYS: meta, chk:index, chk:readers, format_info)
--
-- Selects the newest compatible alternate encoding within [prune floor, head]
-- that is not older than the published baseline (newer encoding wins a tie),
-- falling back to the published baseline, and pins the chosen generation.
local function pin_checkpoint_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local reader = take(c)
  local ttl = need_uint(take(c), 'ttl_ms')
  local min_f = need_uint(take(c), 'min_format')
  local max_f = need_uint(take(c), 'max_format')
  local min_s = need_uint(take(c), 'min_schema')
  local max_s = need_uint(take(c), 'max_schema')
  local excluded_count = need_uint(take(c), 'excluded_count')
  if excluded_count > MAX_EXCLUDED_CHECKPOINTS then
    bad('excluded_count')
  end
  local excluded = {}
  for _ = 1, excluded_count do
    local ef = need_uint(take(c), 'excluded_format')
    local es = need_uint(take(c), 'excluded_schema')
    local ev = need_uint(take(c), 'excluded_version')
    excluded[num(ef) .. ':' .. num(es) .. ':' .. num(ev)] = true
  end
  finish(c)
  if reader == '' or string.find(reader, ':', 1, true) or ttl < 1 then
    bad('checkpoint reader arguments')
  end
  local mv = meta_view(keys[1])
  expect_type('chk:index', keys[2], 'hash')
  expect_type('chk:readers', keys[3], 'zset')
  expect_type('format_info', keys[4], 'string')
  local head = meta_count(mv, 'version', true)
  local floor = meta_count(mv, 'event_log_prune_floor', false)
  local baseline = manifest(keys[2], BASELINE_ENCODING)
  local baseline_version = -1
  if baseline ~= nil then
    baseline_version = doc_uint(baseline, 'version')
  end
  local best = nil
  local best_key = nil
  local entries = redis.call('HGETALL', keys[2])
  for i = 1, #entries, 2 do
    if entries[i] ~= BASELINE_ENCODING then
      local doc = decode_doc(entries[i + 1])
      if doc == nil then
        bad('corrupt checkpoint manifest ' .. entries[i])
      end
      local cf = doc_uint(doc, 'format')
      local cs = doc_uint(doc, 'schema')
      local cv = doc_uint(doc, 'version')
      if cf >= min_f and cf <= max_f and cs >= min_s and cs <= max_s
          and cv >= floor and cv <= head and cv >= baseline_version
          and not excluded[num(cf) .. ':' .. num(cs) .. ':' .. num(cv)] then
        local rank = { cv, cf, cs }
        if best_key == nil or rank[1] > best_key[1]
            or (rank[1] == best_key[1] and (rank[2] > best_key[2]
              or (rank[2] == best_key[2] and rank[3] > best_key[3]))) then
          best = doc
          best_key = rank
        end
      end
    end
  end
  local alternate = best ~= nil
  if best == nil then
    best = baseline
  end
  if best == nil or doc_uint(best, 'version') < floor then
    throw('NEED_COMPATIBLE_CHECKPOINT', floor)
  end
  local format_info = redis.call('GET', keys[4])
  if format_info == false or format_info == nil then
    throw('FORMAT_INFO_NOT_FOUND')
  end
  -- Validate and assemble the whole reply before the first write, so a
  -- malformed descriptor never leaves an unreleasable reader pin.
  local gen = doc_uint(best, 'gen')
  local ef, es = -1, -1
  if alternate then
    ef = doc_uint(best, 'format')
    es = doc_uint(best, 'schema')
  end
  local sha = best.sha256
  if type(sha) ~= 'string' or #sha ~= 64 or not string.match(sha, '^[0-9a-f]+$') then
    bad('corrupt checkpoint manifest sha256')
  end
  local uuid = vget(mv, 'uuid')
  if type(uuid) ~= 'string' or uuid == '' then
    bad('corrupt meta uuid')
  end
  local reply = {
    'ok', ef, es, gen, doc_uint(best, 'version'), doc_uint(best, 'chunks'),
    doc_uint(best, 'len'), sha, doc_uint(best, 'publication_generation'),
    head, floor, uuid, meta_count(mv, 'volume_id', true),
    meta_count(mv, 'metadata_format_version', true), format_info,
  }
  local now = now_ms()
  local member = num(gen) .. ':' .. reader
  return nil, function()
    redis.call('ZREMRANGEBYSCORE', keys[3], '-inf', num(now))
    redis.call('ZADD', keys[3], num(now + ttl), member)
    return reply
  end
end

-- sfs_unpin_checkpoint (1 KEY: chk:readers)
local function unpin_checkpoint_validate(keys, args)
  need_keys(keys, 1)
  local c = cursor(args)
  local gen = need_uint(take(c), 'checkpoint_generation')
  local reader = take(c)
  finish(c)
  expect_type('chk:readers', keys[1], 'zset')
  return nil, function()
    return { 'ok', redis.call('ZREM', keys[1], num(gen) .. ':' .. reader) }
  end
end

-- sfs_reap_checkpoint (4 + n KEYS: chk:active, chk:reap, chk:readers,
-- chk:index, chk:blob:<gen>:<start> .. chk:blob:<gen>:<start+n-1>, 1 <= n <= 64)
local function reap_checkpoint_validate(keys, args)
  local count = #keys - 4
  if count < 1 or count > MAX_REAP_CHUNKS then
    bad('wrong KEYS count')
  end
  local c = cursor(args)
  local gen = need_uint(take(c), 'checkpoint_generation')
  local start = need_uint(take(c), 'chunk_start')
  finish(c)
  expect_type('chk:active', keys[1], 'hash')
  expect_type('chk:reap', keys[2], 'hash')
  expect_type('chk:readers', keys[3], 'zset')
  expect_type('chk:index', keys[4], 'hash')
  local raw = redis.call('HGET', keys[2], num(gen))
  if raw == false or raw == nil then
    return { 'gone' }, nil
  end
  local parsed = parse_fields(raw, 2, 'chk:reap entry')
  local chunks, next_idx = parsed[1], parsed[2]
  -- Never reclaim a generation that chk:index or chk:active still references,
  -- whatever the queue says (for example after an interrupted commit).
  if redis.call('HEXISTS', keys[1], num(gen)) == 1 or index_refs(keys[4])[num(gen)] then
    return { 'referenced' }, nil
  end
  local now = now_ms()
  local prefix = num(gen) .. ':'
  local live = redis.call('ZRANGEBYSCORE', keys[3], '(' .. num(now), '+inf')
  for _, m in ipairs(live) do
    if string.sub(m, 1, #prefix) == prefix then
      return { 'pinned' }, nil
    end
  end
  if start ~= next_idx or start + count > chunks then
    bad('chunk_start')
  end
  local base = key_base(keys[2], 'chk:reap')
  for i = 1, count do
    if keys[4 + i] ~= blob_key_name(base, gen, start + i - 1) then
      bad('chunk key')
    end
  end
  return nil, function()
    for i = 1, count do
      redis.call('UNLINK', keys[4 + i])
    end
    local remaining = chunks - start - count
    if remaining == 0 then
      redis.call('HDEL', keys[2], num(gen))
    else
      redis.call('HSET', keys[2], num(gen), num(chunks) .. ':' .. num(start + count))
    end
    return { 'ok', remaining }
  end
end

-- ===== SFS-1045 WU2: fenced single-flight leases =====
-- Generic single-flight lease with a monotonic fencing token. The record is one
-- HASH with fields owner, fencing_token and expires_at_ms (decimal strings). No
-- key EXPIRE is used: a released or expired record stays as a tombstone that
-- keeps its token, so the next grant always advances past it.
--
-- Every expiry decision uses server TIME (now_ms), never a client clock. TTLs
-- are capped at 24 h. Policy mirrors shared_metadata::coordination::leases:
--   absent record     -> grant token 1
--   expired record    -> grant token + 1 (busy when the token is at the maximum)
--   same live owner   -> extend the expiry, keep the token
--   other live owner  -> busy
--   renew / release   -> only while live with a matching (owner, token)
--   release           -> tombstone (expires_at_ms = now), token kept
--
-- Reuse contract (SFS-1047): snapshot creation, snapshot cleanup, the policy
-- evaluator, and per-object deletion claims reuse these helpers with their own
-- record key. They must not copy the policy. Each family's writers also maintain
-- its maintenance index (see the WU4 section) in the same script as the record.

local FENCED_LEASE_MAX_TTL_MS = 86400000
-- Largest token the record can hold; decimal values stay below 2^53.
local FENCED_LEASE_MAX_TOKEN = COUNTER_LIMIT - 1
local FENCED_LEASE_MAX_OWNER_BYTES = 128

local function fenced_lease_check_owner(owner)
  if owner == '' or #owner > FENCED_LEASE_MAX_OWNER_BYTES then
    bad('lease owner')
  end
end

local function fenced_lease_check_ttl(ttl)
  if ttl < 1 or ttl > FENCED_LEASE_MAX_TTL_MS then
    bad('lease ttl_ms')
  end
end

-- Reads the record at key: nil when absent, else {owner, token, expires}.
-- A present but malformed record refuses. The token is never reset from it.
local function fenced_lease_read(key)
  expect_type('fenced lease', key, 'hash')
  if redis.call('EXISTS', key) == 0 then
    return nil
  end
  local owner = redis.call('HGET', key, 'owner')
  local token_raw = redis.call('HGET', key, 'fencing_token')
  local expires_raw = redis.call('HGET', key, 'expires_at_ms')
  if owner == false and token_raw == false and expires_raw == false then
    -- A hash without any lease field (the policy record) holds no lease.
    return nil
  end
  local token = uint(token_raw or nil)
  local expires = uint(expires_raw or nil)
  if type(owner) ~= 'string' or owner == '' or #owner > FENCED_LEASE_MAX_OWNER_BYTES
      or token == nil or token < 1 or expires == nil then
    throw('FENCED_LEASE_CORRUPT')
  end
  return { owner = owner, token = token, expires = expires }
end

local function fenced_lease_is_live(lease, now)
  return lease ~= nil and lease.expires > now
end

-- True only while the lease is live and matches (owner, token).
local function fenced_lease_is_held(lease, owner, token, now)
  return fenced_lease_is_live(lease, now) and lease.owner == owner and lease.token == token
end

-- Phase 1 for renew and other operations that need the holder: refuses unless
-- (owner, token) holds a live lease. Returns the stored record otherwise.
local function fenced_lease_require_live(key, owner, token, now)
  local lease = fenced_lease_read(key)
  if not fenced_lease_is_held(lease, owner, token, now) then
    throw('FENCED_LEASE_NOT_HELD')
  end
  return lease
end

-- Pure grant policy over an already-read record (nil when absent). Hash-backed
-- records and per-object JSON leases (SFS-1047 WU3) share it.
-- Returns token and expires_at_ms, or nil when busy.
local function fenced_lease_grant(lease, owner, ttl, now)
  local token
  if lease == nil then
    token = 1
  elseif lease.expires <= now then
    if lease.token >= FENCED_LEASE_MAX_TOKEN then
      -- An exhausted token space must never reissue the retired token.
      return nil
    end
    token = lease.token + 1
  elseif lease.owner == owner then
    token = lease.token
  else
    return nil
  end
  return token, now + ttl
end

-- Phase 1 for acquire. Returns token and expires_at_ms, or nil when busy.
local function fenced_lease_acquire_validate(key, owner, ttl, now)
  return fenced_lease_grant(fenced_lease_read(key), owner, ttl, now)
end

-- Phase 2 for acquire and renew: the only record writes.
local function fenced_lease_write(key, owner, token, expires)
  redis.call('HSET', key, 'owner', owner, 'fencing_token', num(token),
    'expires_at_ms', num(expires))
end

-- Phase 1 for release: true when the live lease matches (owner, token).
local function fenced_lease_release_validate(key, owner, token, now)
  return fenced_lease_is_held(fenced_lease_read(key), owner, token, now)
end

-- Phase 2 for release: keeps owner and token, expires the lease now.
local function fenced_lease_release_apply(key, now)
  redis.call('HSET', key, 'expires_at_ms', num(now))
end

-- sfs_janitor_lock_acquire (2 KEYS: meta, gc:lock; ARGV: owner, ttl_ms)
local function janitor_lock_acquire_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local owner = take(c)
  local ttl = need_uint(take(c), 'ttl_ms')
  finish(c)
  fenced_lease_check_owner(owner)
  fenced_lease_check_ttl(ttl)
  meta_view(keys[1])
  local now = now_ms()
  local token, expires = fenced_lease_acquire_validate(keys[2], owner, ttl, now)
  if token == nil then
    return { 'busy' }, nil
  end
  return nil, function()
    fenced_lease_write(keys[2], owner, token, expires)
    return { 'ok', num(token), num(expires) }
  end
end

-- sfs_janitor_lock_renew (2 KEYS: meta, gc:lock; ARGV: owner, fencing_token, ttl_ms)
-- Refuses FENCED_LEASE_NOT_HELD unless (owner, token) is live.
local function janitor_lock_renew_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local owner = take(c)
  local token = need_uint(take(c), 'fencing_token')
  local ttl = need_uint(take(c), 'ttl_ms')
  finish(c)
  fenced_lease_check_owner(owner)
  fenced_lease_check_ttl(ttl)
  meta_view(keys[1])
  local now = now_ms()
  fenced_lease_require_live(keys[2], owner, token, now)
  local expires = now + ttl
  return nil, function()
    redis.call('HSET', keys[2], 'expires_at_ms', num(expires))
    return { 'ok', num(token), num(expires) }
  end
end

-- sfs_janitor_lock_release (2 KEYS: meta, gc:lock; ARGV: owner, fencing_token)
-- Returns {'ok', 1} when released, {'ok', 0} when (owner, token) was not live.
local function janitor_lock_release_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local owner = take(c)
  local token = need_uint(take(c), 'fencing_token')
  finish(c)
  fenced_lease_check_owner(owner)
  meta_view(keys[1])
  local now = now_ms()
  if not fenced_lease_release_validate(keys[2], owner, token, now) then
    return { 'ok', 0 }, nil
  end
  return nil, function()
    fenced_lease_release_apply(keys[2], now)
    return { 'ok', 1 }
  end
end

-- sfs_janitor_lock_validate (read-only; 2 KEYS; ARGV: owner, fencing_token)
-- Returns {'ok', 1} while (owner, token) is live, else {'ok', 0}.
local function janitor_lock_validate_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local owner = take(c)
  local token = need_uint(take(c), 'fencing_token')
  finish(c)
  meta_view(keys[1])
  local now = now_ms()
  local held = fenced_lease_is_held(fenced_lease_read(keys[2]), owner, token, now)
  return { 'ok', held and 1 or 0 }, nil
end

-- sfs_janitor_lock_read (read-only; 2 KEYS; no ARGV)
-- Reconciles an unknown acquire, renew, or release outcome. Returns
-- {'none', now} when no record exists, else {'ok', owner, token, expires, now}.
-- Liveness is judged by the server clock returned in the same script.
local function janitor_lock_read_validate(keys, args)
  need_keys(keys, 2)
  finish(cursor(args))
  meta_view(keys[1])
  local now = now_ms()
  local lease = fenced_lease_read(keys[2])
  if lease == nil then
    return { 'none', num(now) }, nil
  end
  return { 'ok', lease.owner, num(lease.token), num(lease.expires), num(now) }, nil
end

-- ===== SFS-1045 WU4: maintenance-activity probe =====
-- Mirrors pg_engine/volume_protocol.rs apply_locked_volume_protocol_update.
-- maintenance_activity returns nil or the first active reason:
--   janitor_lease            gc:lock is live (fenced_lease_is_live)
--   snapshot_cleanup_lease   any member of snap:cleanup:lease_exp has score > now
--   object_deletion_lease    any member of gc:uploads:lease_exp has score > now
-- Each index probe is one ZRANGEBYSCORE (now, +inf LIMIT 0 1): O(log N), never a
-- scan of snap:cleanup or gc:uploads.
--
-- Index contract for SFS-1047 writers (documented in the protocol doc §3.2 G/H):
-- every write that sets or clears a snapshot cleanup lease, or a reconcile lease
-- on a delete_pending object, MUST update snap:cleanup:lease_exp (score
-- lease_expires_at_ms, member snapshot id) or gc:uploads:lease_exp (score
-- reconcile lease_expires_at_ms, member object id, only for delete_pending objects
-- with a reconcile owner) in the same script as the record. A released lease
-- is removed from its index in that script too.
--
-- sfs_execute_feature_cutover calls maintenance_activity inside its own script
-- whenever the maintain requirements change (and for Activate and Contract),
-- and refuses with MAINTENANCE_IN_PROGRESS when it returns a reason.
local function maintenance_index_live(index_key, now)
  expect_type('maintenance index', index_key, 'zset')
  local members = redis.call('ZRANGEBYSCORE', index_key, '(' .. num(now), '+inf', 'LIMIT', 0, 1)
  return members[1] ~= nil
end

local function maintenance_activity(gc_lock_key, cleanup_exp_key, uploads_exp_key, now)
  if fenced_lease_is_live(fenced_lease_read(gc_lock_key), now) then
    return 'janitor_lease'
  end
  if maintenance_index_live(cleanup_exp_key, now) then
    return 'snapshot_cleanup_lease'
  end
  if maintenance_index_live(uploads_exp_key, now) then
    return 'object_deletion_lease'
  end
  return nil
end

-- sfs_maintenance_activity (read-only; 4 KEYS: meta, gc:lock,
-- snap:cleanup:lease_exp, gc:uploads:lease_exp; no ARGV)
-- Returns {'idle'} or {'active', reason}.
local function maintenance_activity_validate(keys, args)
  need_keys(keys, 4)
  finish(cursor(args))
  meta_view(keys[1])
  local reason = maintenance_activity(keys[2], keys[3], keys[4], now_ms())
  if reason == nil then
    return { 'idle' }, nil
  end
  return { 'active', reason }, nil
end

-- ===== SFS-1170: feature cutover =====
-- sfs_execute_feature_cutover (9 KEYS: meta, proto, proto:hist, sess:data,
-- sess:exp, gc:lock, snap:cleanup:lease_exp, gc:uploads:lease_exp, snap:jobs:q).
-- ARGV: volume_uuid, expected_policy_epoch, expected_head_version, expected_checkpoint_version,
-- check_maintenance (0|1), check_snapshot_jobs (0|1), write_requirement,
-- requirements_json, actor_id, session_count, then (session_id,
-- fencing_token) per stored session, closed and expired ones included.
-- A volume whose meta.uuid is not volume_uuid refuses with VOLUME_UUID_MISMATCH
-- (a stale binding must never change another volume's policy).
-- Rust evaluates readiness on a read of this state; the script commits only
-- while that read still holds: same epoch, head and checkpoint, and exactly the
-- observed sessions with their fencing tokens. Any drift refuses with
-- CUTOVER_STATE_CHANGED, so a retry re-evaluates readiness. Publication checks
-- meta.publication_epoch, so a writer admitted under the old epoch cannot
-- publish once this commits. Returns {'ok', new_epoch}.
local CUTOVER_SESSION_LIMIT = 256
local FEATURE_STATES = { available = true, compatible = true, required = true, retired = true }

-- A u16 in serde_json integer syntax: digits only, no leading zero, no float.
local function u16_text(text)
  return (text == '0' or string.sub(text, 1, 1) ~= '0') and tonumber(text) <= 65535
end

-- A decoded JSON array of strings (BTreeSet<String>).
local function string_set(t)
  if type(t) ~= 'table' then
    return false
  end
  local n = 0
  for k, v in pairs(t) do
    if type(k) ~= 'number' or type(v) ~= 'string' then
      return false
    end
    n = n + 1
  end
  for i = 1, n do
    if t[i] == nil then
      return false
    end
  end
  return true
end

-- cjson.decode loses the container kind of an empty [] or {} and whether a
-- number was an integer, so the raw text must have the exact compact shape
-- serde_json emits for ProtocolRequirements (field order, [] sets, {} map,
-- integer checkpoint). Container boundaries respect string literals; each
-- segment's content is then checked decoded. Any
-- other spelling is refused: the script never commits a policy that
-- VolumeProtocol::decode rejects.
-- Index of the bracket closing the JSON array or object opening at i, or nil.
-- Brackets inside string literals (escapes included) do not count, so a
-- feature name such as "a}[" cannot shift the boundary.
local function json_container_end(s, i)
  local first = string.sub(s, i, i)
  if first ~= '[' and first ~= '{' then
    return nil
  end
  local depth = 0
  local in_string = false
  local n = #s
  while i <= n do
    local ch = string.sub(s, i, i)
    if in_string then
      if ch == '\\' then
        i = i + 1
      elseif ch == '"' then
        in_string = false
      end
    elseif ch == '"' then
      in_string = true
    elseif ch == '[' or ch == '{' then
      depth = depth + 1
    elseif ch == ']' or ch == '}' then
      depth = depth - 1
      if depth == 0 then
        return i
      end
    end
    i = i + 1
  end
  return nil
end

-- Consumes `lead` then a container opening with `open` at pos; returns the
-- container text and the position after it, or nil.
local function take_container(raw, pos, lead, open)
  if string.sub(raw, pos, pos + #lead - 1) ~= lead then
    return nil
  end
  pos = pos + #lead
  if string.sub(raw, pos, pos) ~= open then
    return nil
  end
  local last = json_container_end(raw, pos)
  if last == nil then
    return nil
  end
  return string.sub(raw, pos, last), last + 1
end

local function valid_requirements(raw)
  local pos = 1
  for _, lead in ipairs({ '{"read":', ',"write":', ',"maintain":' }) do
    local set
    set, pos = take_container(raw, pos, lead, '[')
    if set == nil or not string_set(decode_doc(set)) then
      return false
    end
  end
  local _, chk_last, format, schema = string.find(raw,
    '^,"checkpoint":{"format":(%d+),"schema":(%d+)}', pos)
  if chk_last == nil or not u16_text(format) or not u16_text(schema) then
    return false
  end
  local features, after = take_container(raw, chk_last + 1, ',"features":', '{')
  if features == nil or after ~= #raw or string.sub(raw, after, after) ~= '}' then
    return false
  end
  local map = decode_doc(features)
  if map == nil then
    return false
  end
  for name, state in pairs(map) do
    if type(name) ~= 'string' or FEATURE_STATES[state] == nil then
      return false
    end
  end
  return true
end

local function execute_feature_cutover_validate(keys, args)
  need_keys(keys, 9)
  local c = cursor(args)
  local volume_uuid = take(c)
  local expected_epoch = need_uint(take(c), 'expected_policy_epoch')
  local expected_head = need_uint(take(c), 'expected_head_version')
  local expected_chk = need_uint(take(c), 'expected_checkpoint_version')
  local check_maint = take(c)
  local check_jobs = take(c)
  local write_req = need_uint(take(c), 'write_requirement')
  local requirements = take(c)
  local actor = take(c)
  local session_count = need_uint(take(c), 'session_count')
  if session_count > CUTOVER_SESSION_LIMIT then
    bad('session_count')
  end
  local observed = {}
  for _ = 1, session_count do
    local sid = take(c)
    if observed[sid] ~= nil then
      bad('duplicate session id')
    end
    observed[sid] = need_uint(take(c), 'session_fencing_token')
  end
  finish(c)
  if (check_maint ~= '0' and check_maint ~= '1') or (check_jobs ~= '0' and check_jobs ~= '1') then
    bad('cutover flags')
  end
  if not valid_requirements(requirements) or actor == '' or volume_uuid == ''
      or write_req < 1 or write_req > 32767 then
    bad('cutover policy')
  end
  local mv = meta_view(keys[1])
  if vget(mv, 'uuid') ~= volume_uuid then
    throw('VOLUME_UUID_MISMATCH')
  end
  expect_type('proto', keys[2], 'hash')
  expect_type('proto:hist', keys[3], 'hash')
  expect_type('sess:data', keys[4], 'hash')
  expect_type('sess:exp', keys[5], 'zset')
  expect_type('snap:jobs:q', keys[9], 'zset')
  local epoch = meta_count(mv, 'publication_epoch', true)
  if epoch ~= expected_epoch then
    throw('CUTOVER_EPOCH_CONFLICT', expected_epoch, epoch)
  end
  local proto_epoch = redis.call('HGET', keys[2], 'policy_epoch')
  if (proto_epoch == false and epoch > 0) or (proto_epoch ~= false and uint(proto_epoch) ~= epoch) then
    bad('proto policy_epoch does not mirror meta')
  end
  if meta_count(mv, 'version', true) ~= expected_head then
    throw('CUTOVER_STATE_CHANGED', 'head')
  end
  if meta_count(mv, 'checkpoint_version', true) ~= expected_chk then
    throw('CUTOVER_STATE_CHANGED', 'checkpoint')
  end
  -- Readiness judged every session, closed and expired ones included, so the
  -- stored set must be exactly the observed one: same count, every observed
  -- id present with its fencing token (close and takeover bump the token).
  if redis.call('HLEN', keys[4]) ~= session_count then
    throw('CUTOVER_STATE_CHANGED', 'sessions')
  end
  for sid, token in pairs(observed) do
    local s = decode_doc(redis.call('HGET', keys[4], sid) or nil)
    if s == nil or tonumber(s.fencing_token) ~= token then
      throw('CUTOVER_STATE_CHANGED', 'sessions')
    end
  end
  local now = now_ms()
  if check_maint == '1' then
    local reason = maintenance_activity(keys[6], keys[7], keys[8], now)
    if reason ~= nil then
      throw('MAINTENANCE_IN_PROGRESS', reason)
    end
  end
  if check_jobs == '1' and redis.call('ZCARD', keys[9]) > 0 then
    throw('MAINTENANCE_IN_PROGRESS', 'snapshot_creation_job')
  end
  local new_epoch = epoch + 1
  if new_epoch >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', 'policy_epoch')
  end
  local hist = '{"write_requirement":' .. num(write_req)
    .. ',"requirements":' .. requirements
    .. ',"changed_by":' .. cjson.encode(actor)
    .. ',"changed_at_ms":' .. num(now) .. '}'
  return nil, function()
    redis.call(
      'HSET', keys[2],
      'policy_epoch', num(new_epoch),
      'write_requirement', num(write_req),
      'requirements_json', requirements,
      'updated_by', actor,
      'updated_at_ms', num(now)
    )
    redis.call('HSET', keys[3], num(new_epoch), hist)
    redis.call('HSET', keys[1], 'publication_epoch', num(new_epoch), 'write_requirement', num(write_req))
    return { 'ok', num(new_epoch) }
  end
end

-- ===== SFS-1045 WU1: file-lock leases =====
--
-- Record `locks[<ino>]` (decimal-string numbers, `shared_owners` always an array):
--   {"kind","exclusive_owner","shared_owners","generation","expires_at_ms"}
-- A released last holder keeps a tombstone (no owners, expires_at_ms = release
-- time) so its generation survives. `locks:floor` holds the largest generation
-- of any pruned record in the volume. Acquire on a missing or pruned row starts
-- at max(row generation, floor) + 1, so generations never repeat after expiry,
-- takeover, release, or pruning. Every expiry decision uses server TIME.
-- Replies: {"ok", "<tag>", "<json or empty>"}. Read returns {"ok", now, json}.

local LOCK_TTL_MAX = 86400000
local LOCK_PRUNE_BATCH = 128

local function need_owner(s)
  if type(s) ~= 'string' or #s == 0 or #s > MAX_CLIENT_ID_BYTES then
    bad('file lock owner')
  end
  return s
end

local function need_kind(s)
  if s == 'shared' or s == 'exclusive' then
    return s
  end
  bad('file lock kind')
end

local function need_lock_ttl(s)
  local n = need_uint(s, 'file lock ttl_ms')
  if n < 1 or n > LOCK_TTL_MAX then
    bad('file lock ttl_ms')
  end
  return n
end

local function list_has(list, value)
  for _, item in ipairs(list) do
    if item == value then
      return true
    end
  end
  return false
end

-- Decodes one stored record; nil when the field is absent. Holder fields are
-- validated against `kind` and never normalized: a malformed live record must
-- fail closed instead of reading as free and being overwritten by a grant.
-- With `now`, a live record without holders is also refused (a release always
-- leaves an expired tombstone, so only corruption produces one). Prune passes
-- no `now` and only drops expired rows.
local function lock_read(key, ino, now)
  local raw = redis.call('HGET', key, ino)
  if raw == false then
    return nil
  end
  local doc = decode_doc(raw)
  if doc == nil then
    bad('corrupt file lock record')
  end
  if doc.kind ~= 'shared' and doc.kind ~= 'exclusive' then
    bad('corrupt file lock kind')
  end
  local excl = doc.exclusive_owner
  if excl == nil or excl == cjson.null then
    excl = nil
  elseif type(excl) ~= 'string' or #excl == 0 then
    bad('corrupt file lock exclusive owner')
  end
  if type(doc.shared_owners) ~= 'table' then
    bad('corrupt file lock owners')
  end
  local shared = {}
  for _, owner in ipairs(doc.shared_owners) do
    if type(owner) ~= 'string' or #owner == 0 then
      bad('corrupt file lock owners')
    end
    shared[#shared + 1] = owner
  end
  table.sort(shared)
  for i = 2, #shared do
    -- Writers keep holders unique (the Rust model is a set); a duplicate would
    -- make a sole holder look like several and block its exclusive upgrade.
    if shared[i] == shared[i - 1] then
      bad('corrupt file lock: duplicate shared owner')
    end
  end
  if doc.kind == 'exclusive' and #shared > 0 then
    bad('corrupt file lock: exclusive record lists shared owners')
  end
  if doc.kind == 'shared' and excl ~= nil then
    bad('corrupt file lock: shared record names an exclusive owner')
  end
  local gen = uint(doc.generation)
  local expires = uint(doc.expires_at_ms)
  if gen == nil or expires == nil then
    bad('corrupt file lock record')
  end
  if now ~= nil and expires > now and excl == nil and #shared == 0 then
    bad('corrupt file lock: live record without holders')
  end
  return { kind = doc.kind, excl = excl, shared = shared, gen = gen, expires = expires }
end

local function lock_encode(rec)
  local owners = {}
  for i, owner in ipairs(rec.shared) do
    owners[i] = cjson.encode(owner)
  end
  return '{"kind":"' .. rec.kind .. '","exclusive_owner":'
    .. (rec.excl and cjson.encode(rec.excl) or 'null')
    .. ',"shared_owners":[' .. table.concat(owners, ',') .. ']'
    .. ',"generation":"' .. num(rec.gen) .. '","expires_at_ms":"' .. num(rec.expires) .. '"}'
end

local function lock_copy(rec)
  local shared = {}
  for i, owner in ipairs(rec.shared) do
    shared[i] = owner
  end
  return { kind = rec.kind, excl = rec.excl, shared = shared, gen = rec.gen, expires = rec.expires }
end

local function lock_live(rec, now)
  return rec ~= nil and rec.expires > now
end

local function lock_holds(rec, owner)
  return rec.excl == owner or list_has(rec.shared, owner)
end

-- Mirrors is_file_lock_owner_fenced for a live row.
local function lock_fenced(rec, owner, expected)
  if expected == 0 then
    return true
  end
  if rec.kind == 'exclusive' then
    return rec.excl ~= owner or rec.gen < expected
  end
  return not list_has(rec.shared, owner) or rec.gen < expected
end

local function lock_floor(key)
  local raw = redis.call('GET', key)
  if raw == false then
    return 0
  end
  local n = uint(raw)
  if n == nil then
    bad('corrupt file lock floor')
  end
  return n
end

local function next_lock_gen(base, ino)
  if base + 1 >= COUNTER_LIMIT then
    throw('COUNTER_OVERFLOW', ino)
  end
  return base + 1
end

local function lock_store(lock_key, exp_key, ino, rec)
  redis.call('HSET', lock_key, ino, lock_encode(rec))
  redis.call('ZADD', exp_key, num(rec.expires), ino)
end

-- sfs_read_file_lock (2 KEYS: meta, locks; ARGS: ino)
local function read_file_lock_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local ino = need_id(take(c), 'ino')
  finish(c)
  meta_view(keys[1])
  expect_type('locks', keys[2], 'hash')
  local now = now_ms()
  local rec = lock_read(keys[2], ino, now)
  if not lock_live(rec, now) then
    rec = nil
  end
  return { 'ok', num(now), rec and lock_encode(rec) or '' }, nil
end

-- sfs_acquire_file_lock (4 KEYS: meta, locks, locks:exp, locks:floor; ARGS: ino, owner, kind, ttl_ms)
local function acquire_file_lock_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local ino = need_id(take(c), 'ino')
  local owner = need_owner(take(c))
  local kind = need_kind(take(c))
  local ttl = need_lock_ttl(take(c))
  finish(c)
  meta_view(keys[1])
  expect_type('locks', keys[2], 'hash')
  expect_type('locks:exp', keys[3], 'zset')
  expect_type('locks:floor', keys[4], 'string')
  local now = now_ms()
  local row = lock_read(keys[2], ino, now)
  local expires = now + ttl

  if lock_live(row, now) then
    if kind == 'shared' then
      if row.excl ~= nil and row.excl ~= owner then
        return { 'ok', 'blocked', lock_encode(row) }, nil
      end
      local next = lock_copy(row)
      next.kind = 'shared'
      next.excl = nil
      if not list_has(next.shared, owner) then
        next.shared[#next.shared + 1] = owner
        table.sort(next.shared)
      end
      next.gen = next_lock_gen(row.gen, ino)
      next.expires = expires
      return nil, function()
        lock_store(keys[2], keys[3], ino, next)
        return { 'ok', 'acquired', lock_encode(next) }
      end
    end
    local shared_conflict = not (#row.shared == 0
      or (#row.shared == 1 and row.shared[1] == owner))
    if (row.excl == nil or row.excl == owner) and not shared_conflict then
      local next = { kind = 'exclusive', excl = owner, shared = {},
        gen = next_lock_gen(row.gen, ino), expires = expires }
      return nil, function()
        lock_store(keys[2], keys[3], ino, next)
        return { 'ok', 'acquired', lock_encode(next) }
      end
    end
    return { 'ok', 'blocked', lock_encode(row) }, nil
  end

  -- Missing or expired row: advance from the stored generation or the floor.
  local base = lock_floor(keys[4])
  if row ~= nil and row.gen > base then
    base = row.gen
  end
  local next = { kind = kind, excl = nil, shared = {}, gen = next_lock_gen(base, ino),
    expires = expires }
  if kind == 'exclusive' then
    next.excl = owner
  else
    next.shared = { owner }
  end
  return nil, function()
    lock_store(keys[2], keys[3], ino, next)
    return { 'ok', 'acquired', lock_encode(next) }
  end
end

-- sfs_renew_file_lock (3 KEYS: meta, locks, locks:exp; ARGS: ino, owner, expected_generation, ttl_ms)
local function renew_file_lock_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local ino = need_id(take(c), 'ino')
  local owner = need_owner(take(c))
  local expected = need_uint(take(c), 'expected_generation')
  local ttl = need_lock_ttl(take(c))
  finish(c)
  meta_view(keys[1])
  expect_type('locks', keys[2], 'hash')
  expect_type('locks:exp', keys[3], 'zset')
  local now = now_ms()
  local row = lock_read(keys[2], ino, now)
  if not lock_live(row, now) then
    return { 'ok', 'lost', '' }, nil
  end
  if lock_fenced(row, owner, expected) then
    return { 'ok', 'lost', lock_encode(row) }, nil
  end
  local next = lock_copy(row)
  next.gen = next_lock_gen(row.gen, ino)
  next.expires = now + ttl
  return nil, function()
    lock_store(keys[2], keys[3], ino, next)
    return { 'ok', 'renewed', lock_encode(next) }
  end
end

-- sfs_release_file_lock (3 KEYS: meta, locks, locks:exp; ARGS: ino, owner)
local function release_file_lock_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local ino = need_id(take(c), 'ino')
  local owner = need_owner(take(c))
  finish(c)
  meta_view(keys[1])
  expect_type('locks', keys[2], 'hash')
  expect_type('locks:exp', keys[3], 'zset')
  local now = now_ms()
  local row = lock_read(keys[2], ino, now)
  if not lock_live(row, now) then
    return { 'ok', 'not_held', '' }, nil
  end
  if not lock_holds(row, owner) then
    return { 'ok', 'not_held', lock_encode(row) }, nil
  end
  local remaining = {}
  if row.excl ~= owner then
    for _, other in ipairs(row.shared) do
      if other ~= owner then
        remaining[#remaining + 1] = other
      end
    end
  end
  local next
  if #remaining == 0 then
    -- Tombstone: expired now, generation advanced, so the next holder cannot reuse it.
    next = { kind = row.kind, excl = nil, shared = {}, gen = next_lock_gen(row.gen, ino),
      expires = now }
    return nil, function()
      lock_store(keys[2], keys[3], ino, next)
      return { 'ok', 'released', '' }
    end
  end
  next = lock_copy(row)
  next.shared = remaining
  next.gen = next_lock_gen(row.gen, ino)
  return nil, function()
    lock_store(keys[2], keys[3], ino, next)
    return { 'ok', 'released', lock_encode(next) }
  end
end

-- sfs_prune_expired_locks (4 KEYS: meta, locks, locks:exp, locks:floor; no ARGS)
-- Deletes at most LOCK_PRUNE_BATCH expired records and raises the floor to their
-- largest generation. Index entries whose record is missing are dropped. The
-- floor is written before the first HDEL: Redis does not roll back a script
-- that stops part-way, and an overstated floor is safe while a deleted record
-- whose generation the floor does not yet cover would let acquire reuse it.
local function prune_expired_locks_validate(keys, args)
  need_keys(keys, 4)
  finish(cursor(args))
  meta_view(keys[1])
  expect_type('locks', keys[2], 'hash')
  expect_type('locks:exp', keys[3], 'zset')
  expect_type('locks:floor', keys[4], 'string')
  local now = now_ms()
  local floor = lock_floor(keys[4])
  local new_floor = floor
  local members = redis.call('ZRANGEBYSCORE', keys[3], '-inf', num(now), 'LIMIT', 0,
    LOCK_PRUNE_BATCH)
  local drop, index_only, reindex = {}, {}, {}
  for _, ino in ipairs(members) do
    need_id(ino, 'file lock index member')
    local row = lock_read(keys[2], ino)
    if row == nil then
      index_only[#index_only + 1] = ino
    elseif lock_live(row, now) then
      reindex[#reindex + 1] = { ino = ino, expires = row.expires }
    else
      if row.gen > new_floor then
        new_floor = row.gen
      end
      drop[#drop + 1] = ino
    end
  end
  return nil, function()
    if new_floor > floor then
      redis.call('SET', keys[4], num(new_floor))
    end
    for _, ino in ipairs(drop) do
      redis.call('HDEL', keys[2], ino)
      redis.call('ZREM', keys[3], ino)
    end
    for _, ino in ipairs(index_only) do
      redis.call('ZREM', keys[3], ino)
    end
    for _, entry in ipairs(reindex) do
      redis.call('ZADD', keys[3], num(entry.expires), entry.ino)
    end
    return { 'ok', #drop }
  end
end

-- ===== SFS-1047 WU3: upload ledger and object deletion claims =====
-- gc:uploads        HASH  <oid> -> upload record JSON (see upload_doc_get)
-- gc:frags          HASH  <oid>:<idx> -> {"key","len","sha","confirmed"}
-- gc:uploads:open   ZSET  member = 20-digit zero-padded <oid>, score 0. Lexicographic
--                   order is numeric order, so ZRANGEBYLEX pages objects without a
--                   scan. Holds uploading/retry_wait objects; members that left those
--                   states are removed lazily by the reconcile claim.
-- gc:reconcile_cur  HASH  "reconcile" -> {"after": "<padded oid>"}
-- gc:uploads:lease_exp ZSET  delete_pending objects holding a live deletion lease.
--
-- Upload record numeric fields are decimal strings (cjson would round large
-- numbers): fragments, pending, reconcile_fence, lease_expires_at_ms,
-- next_retry_at_ms, updated_at_ms. An absent numeric field reads as 0, so the
-- records written before this section (`{"state","updated_at_ms"}`) stay valid.
-- Per-object leases use the generic fenced-lease policy (fenced_lease_grant)
-- over reconcile_owner / reconcile_fence / lease_expires_at_ms. A released lease
-- keeps its token, so the next grant advances past it.
--
-- Terminal states: delete_pending and deleted never return to uploading,
-- uploaded or published. A publication of a delete_pending or deleted object is
-- refused by PAYLOAD_PUBLICATION_FENCED (check_payload_fence above).

local UPLOAD_STATES = {
  uploading = true, uploaded = true, published = true,
  retry_wait = true, delete_pending = true, deleted = true,
}
local UPLOAD_OPEN_WIDTH = 20
local MAX_UPLOAD_OBJECTS = 256
local MAX_UPLOAD_FRAGMENTS = 4096
local MAX_RECONCILE_OBJECTS = 64
local MAX_RECONCILE_FRAGMENTS = 256
local RECONCILE_RETRY_MESSAGE = 'remote proof retry required'

local function upload_pad(oid)
  return string.rep('0', UPLOAD_OPEN_WIDTH - #oid) .. oid
end

local function upload_unpad(member)
  if #member ~= UPLOAD_OPEN_WIDTH or not string.match(member, '^%d+$') then
    throw('REACHABILITY_INVARIANT', 'malformed upload index member')
  end
  local oid = (string.gsub(member, '^0+', ''))
  if oid == '' then
    throw('REACHABILITY_INVARIANT', 'malformed upload index member')
  end
  return oid
end

local function need_sha256(s)
  if #s ~= 64 or not string.match(s, '^[0-9a-f]+$') then
    bad('fragment sha256')
  end
  return s
end

-- Numeric upload-record field: decimal string or integer; absent reads as 0.
local function upload_num(doc, field)
  local v = doc[field]
  if v == nil then
    return 0
  end
  local n = nil
  if type(v) == 'number' then
    if v >= 0 and v < COUNTER_LIMIT and v == math.floor(v) then
      n = v
    end
  else
    n = uint(v)
  end
  if n == nil then
    throw('REACHABILITY_INVARIANT', 'malformed gc upload field ' .. field)
  end
  return n
end

-- Staged view over one gc:uploads and one gc:frags key. Reads are cached and
-- only dirty entries are written, in Phase 2.
local function upload_stage(gcu_key, frags_key)
  return {
    gcu = gcu_key, frags = frags_key,
    docs = {}, doc_dirty = {}, frag = {}, frag_dirty = {},
  }
end

local function upload_doc_get(S, oid)
  local cached = S.docs[oid]
  if cached ~= nil then
    return cached or nil
  end
  local raw = redis.call('HGET', S.gcu, oid)
  local doc = nil
  if raw ~= false then
    doc = decode_doc(raw)
    if doc == nil or not UPLOAD_STATES[doc.state] then
      throw('REACHABILITY_INVARIANT', 'malformed gc upload record')
    end
  end
  S.docs[oid] = doc or false
  return doc
end

local function upload_doc_put(S, oid, doc)
  S.docs[oid] = doc
  S.doc_dirty[oid] = true
end

local function frag_key(oid, idx)
  return oid .. ':' .. num(idx)
end

local function frag_get(S, oid, idx)
  local key = frag_key(oid, idx)
  local cached = S.frag[key]
  if cached ~= nil then
    return cached or nil
  end
  local raw = redis.call('HGET', S.frags, key)
  local f = nil
  if raw ~= false then
    f = decode_doc(raw)
    if f == nil or type(f.key) ~= 'string' or uint(f.len) == nil
        or type(f.sha) ~= 'string' or type(f.confirmed) ~= 'boolean' then
      throw('REACHABILITY_INVARIANT', 'malformed gc fragment record')
    end
  end
  S.frag[key] = f or false
  return f
end

local function frag_put(S, oid, idx, f)
  local key = frag_key(oid, idx)
  S.frag[key] = f
  S.frag_dirty[key] = true
end

local function upload_flush(S)
  for oid in pairs(S.doc_dirty) do
    redis.call('HSET', S.gcu, oid, cjson.encode(S.docs[oid]))
  end
  for key in pairs(S.frag_dirty) do
    redis.call('HSET', S.frags, key, cjson.encode(S.frag[key]))
  end
end

-- The per-object lease as the generic fenced-lease record; nil before the first grant.
local function upload_lease(doc)
  local token = upload_num(doc, 'reconcile_fence')
  if token == 0 then
    return nil
  end
  local owner = doc.reconcile_owner or ''
  if type(owner) ~= 'string' then
    throw('REACHABILITY_INVARIANT', 'malformed gc upload lease owner')
  end
  return { owner = owner, token = token, expires = upload_num(doc, 'lease_expires_at_ms') }
end

local function upload_lease_set(doc, owner, token, expires)
  doc.reconcile_owner = owner
  doc.reconcile_fence = num(token)
  doc.lease_expires_at_ms = num(expires)
end

-- Releases the lease as a tombstone (expires = now), keeping the token.
local function upload_lease_release(doc, now)
  doc.reconcile_owner = ''
  doc.lease_expires_at_ms = num(now)
end

local function unpack_u64(s)
  local b1, b2, b3, b4, b5, b6, b7, b8 = string.byte(s, 1, 8)
  local lo = b1 + b2 * 256 + b3 * 65536 + b4 * 16777216
  local hi = b5 + b6 * 256 + b7 * 65536 + b8 * 16777216
  return hi * TWO_32 + lo
end

-- sfs_frag_upload_begin (5 KEYS: meta, gc:uploads, gc:frags, gc:uploads:open,
-- watermarks). ARGS: object_count, then per object: oid, ns, counter,
-- fragment_count, then per fragment: idx, len, sha256_hex, object_key.
-- Registers new uploads as uploading and their fragment proofs. Re-begin of an
-- identical fragment is a no-op, and so is an exact replay of every fragment of
-- an uploaded or published object (crash replay, SFS-1050). A new upload below
-- its namespace watermark, or any object in delete_pending/deleted, is refused
-- as a fenced payload object.
local function frag_upload_begin_validate(keys, args)
  need_keys(keys, 5)
  local K = { meta = keys[1], gcu = keys[2], frags = keys[3], open = keys[4], wm = keys[5] }
  local c = cursor(args)
  local object_count = need_uint(take(c), 'object_count')
  if object_count < 1 or object_count > MAX_UPLOAD_OBJECTS then
    bad('object_count')
  end
  local objects = {}
  local total = 0
  local seen = {}
  for o = 1, object_count do
    local oid = need_id(take(c), 'upload object id')
    if seen[oid] then
      bad('duplicate upload object')
    end
    seen[oid] = true
    local ns = need_uint(take(c), 'payload namespace')
    local counter = need_uint(take(c), 'payload counter')
    if ns < 1 or ns > MAX_NAMESPACE or counter > MAX_OBJECT_COUNTER then
      bad('payload namespace or counter range')
    end
    if format_object_id(ns, counter) ~= oid then
      bad('object id disagrees with payload namespace and counter')
    end
    local frag_count = need_uint(take(c), 'fragment count')
    if frag_count < 1 then
      bad('fragment count')
    end
    total = total + frag_count
    if total > MAX_UPLOAD_FRAGMENTS then
      bad('fragment count')
    end
    local frags = {}
    local idx_seen = {}
    for f = 1, frag_count do
      local idx = need_uint(take(c), 'fragment index')
      -- Distinct indices below frag_count are exactly the range 0..frag_count-1.
      if idx >= frag_count then
        bad('fragment index out of range')
      end
      if idx_seen[idx] then
        bad('duplicate fragment index')
      end
      idx_seen[idx] = true
      local len = need_uint(take(c), 'fragment length')
      local sha = need_sha256(take(c))
      local key = take(c)
      if key == '' then
        bad('fragment object key')
      end
      frags[f] = { idx = idx, len = num(len), sha = sha, key = key }
    end
    objects[o] = { oid = oid, ns = ns, counter = counter, frags = frags }
  end
  finish(c)

  meta_view(K.meta)
  expect_type('gc:uploads', K.gcu, 'hash')
  expect_type('gc:frags', K.frags, 'hash')
  expect_type('gc:uploads:open', K.open, 'zset')
  expect_type('watermarks', K.wm, 'hash')

  local S = upload_stage(K.gcu, K.frags)
  local opened = {}
  local new_frags = 0
  for _, o in ipairs(objects) do
    local doc = upload_doc_get(S, o.oid)
    local replay = doc ~= nil and (doc.state == 'uploaded' or doc.state == 'published')
    local wm_raw = redis.call('HGET', K.wm, num(o.ns))
    if wm_raw ~= false and not replay then
      local watermark = uint(wm_raw)
      if watermark == nil then
        bad('malformed watermark')
      end
      if o.counter < watermark then
        throw('PAYLOAD_PUBLICATION_FENCED', o.oid)
      end
    end
    if doc == nil then
      doc = { state = 'uploading', fragments = '0', pending = '0',
        reconcile_owner = '', lease_expires_at_ms = '0', reconcile_fence = '0',
        next_retry_at_ms = '0', last_error = '' }
      opened[#opened + 1] = o.oid
    elseif doc.state == 'delete_pending' or doc.state == 'deleted' then
      throw('PAYLOAD_PUBLICATION_FENCED', o.oid)
    elseif replay then
      -- A client killed after its PUT was confirmed replays the dirty payload
      -- and begins the same fragments again (SFS-1050). An exact replay of
      -- every recorded fragment writes nothing, so it can neither reopen the
      -- object nor bypass the watermark; any new or different fragment still
      -- conflicts.
      if #o.frags ~= upload_num(doc, 'fragments') then
        throw('UPLOAD_STATE_CONFLICT', o.oid, doc.state)
      end
      for _, f in ipairs(o.frags) do
        local existing = frag_get(S, o.oid, f.idx)
        if existing == nil then
          throw('UPLOAD_STATE_CONFLICT', o.oid, doc.state)
        end
        if existing.key ~= f.key or existing.len ~= f.len or existing.sha ~= f.sha then
          throw('FRAGMENT_PROOF_MISMATCH', o.oid, num(f.idx))
        end
      end
    elseif doc.state ~= 'uploading' and doc.state ~= 'retry_wait' then
      throw('UPLOAD_STATE_CONFLICT', o.oid, doc.state)
    end
    for _, f in ipairs(replay and {} or o.frags) do
      local existing = frag_get(S, o.oid, f.idx)
      if existing ~= nil then
        if existing.key ~= f.key or existing.len ~= f.len or existing.sha ~= f.sha then
          throw('FRAGMENT_PROOF_MISMATCH', o.oid, num(f.idx))
        end
      else
        frag_put(S, o.oid, f.idx, { key = f.key, len = f.len, sha = f.sha, confirmed = false })
        doc.fragments = num(upload_num(doc, 'fragments') + 1)
        doc.pending = num(upload_num(doc, 'pending') + 1)
        new_frags = new_frags + 1
      end
    end
    if not replay then
      upload_doc_put(S, o.oid, doc)
    end
  end

  return nil, function()
    for _, oid in ipairs(opened) do
      redis.call('ZADD', K.open, '0', upload_pad(oid))
    end
    upload_flush(S)
    return { 'ok', num(new_frags) }
  end
end

-- sfs_frag_upload_confirm (4 KEYS: meta, gc:uploads, gc:frags, gc:uploads:open).
-- ARGS: fragment_count, then per fragment: oid, idx, len, sha256_hex.
-- Confirms fragment proofs. An uploading object whose last pending fragment is
-- confirmed becomes uploaded and leaves the reconcile index. Already confirmed
-- fragments are no-ops.
local function frag_upload_confirm_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local count = need_uint(take(c), 'fragment_count')
  if count < 1 or count > MAX_UPLOAD_FRAGMENTS then
    bad('fragment_count')
  end
  local entries = {}
  for i = 1, count do
    entries[i] = {
      oid = need_id(take(c), 'upload object id'),
      idx = need_uint(take(c), 'fragment index'),
      len = num(need_uint(take(c), 'fragment length')),
      sha = need_sha256(take(c)),
    }
  end
  finish(c)

  meta_view(keys[1])
  expect_type('gc:uploads', keys[2], 'hash')
  expect_type('gc:frags', keys[3], 'hash')
  expect_type('gc:uploads:open', keys[4], 'zset')

  local S = upload_stage(keys[2], keys[3])
  local confirmed = 0
  local touched = {}
  local touched_seen = {}
  for _, e in ipairs(entries) do
    local f = frag_get(S, e.oid, e.idx)
    if f == nil then
      throw('FRAGMENT_PROOF_MISSING', e.oid, num(e.idx))
    end
    if f.len ~= e.len or f.sha ~= e.sha then
      throw('FRAGMENT_PROOF_MISMATCH', e.oid, num(e.idx))
    end
    if not f.confirmed then
      local doc = upload_doc_get(S, e.oid)
      if doc == nil then
        throw('REACHABILITY_INVARIANT', 'fragment without upload record')
      end
      local pending = upload_num(doc, 'pending')
      if pending < 1 then
        throw('REACHABILITY_INVARIANT', 'pending fragment count underflow')
      end
      doc.pending = num(pending - 1)
      upload_doc_put(S, e.oid, doc)
      f.confirmed = true
      frag_put(S, e.oid, e.idx, f)
      confirmed = confirmed + 1
      if not touched_seen[e.oid] then
        touched_seen[e.oid] = true
        touched[#touched + 1] = e.oid
      end
    end
  end

  local closed = {}
  for _, oid in ipairs(touched) do
    local doc = upload_doc_get(S, oid)
    if doc.state == 'uploading' and upload_num(doc, 'pending') == 0 then
      doc.state = 'uploaded'
      upload_doc_put(S, oid, doc)
      closed[#closed + 1] = oid
    end
  end

  return nil, function()
    for _, oid in ipairs(closed) do
      redis.call('ZREM', keys[4], upload_pad(oid))
    end
    upload_flush(S)
    return { 'ok', num(confirmed) }
  end
end

-- sfs_frag_reconcile_claim (5 KEYS: meta, gc:uploads, gc:frags, gc:uploads:open,
-- gc:reconcile_cur). ARGS: owner, ttl_ms, max_fragments.
-- Pages uploading or retry_wait objects after the stored cursor, skipping those
-- not yet due or leased, and grants each claimed object a reconcile lease with
-- a new fence. Every fragment of a claimed object is returned, so the object
-- finishes as one unit. The first object is always taken even when it alone
-- exceeds max_fragments, which keeps the cursor moving.
-- Reply: {"ok", count, then per fragment: oid, idx, key, len, sha256_hex, fence}.
local function frag_reconcile_claim_validate(keys, args)
  need_keys(keys, 5)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local ttl = need_uint(take(c), 'lease ttl_ms')
  fenced_lease_check_ttl(ttl)
  local max_frags = need_uint(take(c), 'max_fragments')
  finish(c)
  if max_frags < 1 or max_frags > MAX_RECONCILE_FRAGMENTS then
    bad('max_fragments')
  end

  meta_view(keys[1])
  expect_type('gc:uploads', keys[2], 'hash')
  expect_type('gc:frags', keys[3], 'hash')
  expect_type('gc:uploads:open', keys[4], 'zset')
  expect_type('gc:reconcile_cur', keys[5], 'hash')

  local now = now_ms()
  local after = nil
  local cur_raw = redis.call('HGET', keys[5], 'reconcile')
  if cur_raw ~= false then
    local cur = decode_doc(cur_raw)
    if cur == nil or type(cur.after) ~= 'string' or #cur.after ~= UPLOAD_OPEN_WIDTH then
      throw('REACHABILITY_INVARIANT', 'malformed reconcile cursor')
    end
    after = cur.after
  end
  local members = redis.call('ZRANGEBYLEX', keys[4],
    after and ('(' .. after) or '-', '+', 'LIMIT', 0, MAX_RECONCILE_OBJECTS)

  local S = upload_stage(keys[2], keys[3])
  local stale = {}
  local claims = {}
  local claimed_objects = 0
  local last_done = nil
  local truncated = false
  for _, m in ipairs(members) do
    local oid = upload_unpad(m)
    local doc = upload_doc_get(S, oid)
    if doc == nil or (doc.state ~= 'uploading' and doc.state ~= 'retry_wait') then
      stale[#stale + 1] = m
    elseif upload_num(doc, 'next_retry_at_ms') > now then
      -- Not due yet.
    elseif fenced_lease_is_live(upload_lease(doc), now) then
      -- Another worker holds this object.
    else
      local frag_count = upload_num(doc, 'fragments')
      if claimed_objects > 0 and #claims + frag_count > max_frags then
        truncated = true
        break
      end
      local token, expires = fenced_lease_grant(upload_lease(doc), owner, ttl, now)
      if token ~= nil then
        upload_lease_set(doc, owner, token, expires)
        upload_doc_put(S, oid, doc)
        for i = 0, frag_count - 1 do
          local f = frag_get(S, oid, i)
          if f == nil then
            throw('REACHABILITY_INVARIANT', 'upload object without fragment record')
          end
          claims[#claims + 1] = { oid, num(i), f.key, f.len, f.sha, num(token) }
        end
        claimed_objects = claimed_objects + 1
      end
    end
    last_done = m
  end

  local next_after = nil
  if truncated or #members == MAX_RECONCILE_OBJECTS then
    next_after = last_done
  end

  return nil, function()
    for _, m in ipairs(stale) do
      redis.call('ZREM', keys[4], m)
    end
    upload_flush(S)
    if next_after ~= nil then
      redis.call('HSET', keys[5], 'reconcile', cjson.encode({ after = next_after }))
    else
      redis.call('HDEL', keys[5], 'reconcile')
    end
    local reply = { 'ok', num(#claims) }
    for _, cl in ipairs(claims) do
      for _, v in ipairs(cl) do
        reply[#reply + 1] = v
      end
    end
    return reply
  end
end

-- sfs_frag_reconcile_finish (5 KEYS: meta, gc:uploads, gc:frags, gc:uploads:open,
-- gc:cand). ARGS: owner, fence, oid, idx, len, sha256_hex, object_key, outcome
-- ('confirmed' | 'retry'), retry_ms.
-- A stale (owner, fence) or a record that left uploading/retry_wait is a no-op
-- reply {"ok", 0} with zero writes, as the PostgreSQL ledger ignores it. A
-- fragment whose proof does not match the ledger is refused. The lease is kept
-- until the last pending fragment is confirmed, so the claim's remaining
-- fragments can still finish under the same fence.
local function frag_reconcile_finish_validate(keys, args)
  need_keys(keys, 5)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local fence = need_uint(take(c), 'reconcile fence')
  local oid = need_id(take(c), 'upload object id')
  local idx = need_uint(take(c), 'fragment index')
  local len = num(need_uint(take(c), 'fragment length'))
  local sha = need_sha256(take(c))
  local key = take(c)
  if key == '' then
    bad('fragment object key')
  end
  local outcome = take(c)
  local retry_ms = need_uint(take(c), 'retry_ms')
  finish(c)
  if outcome ~= 'confirmed' and outcome ~= 'retry' then
    bad('reconcile outcome')
  end
  if retry_ms < 1 or retry_ms > FENCED_LEASE_MAX_TTL_MS then
    bad('retry_ms')
  end

  meta_view(keys[1])
  expect_type('gc:uploads', keys[2], 'hash')
  expect_type('gc:frags', keys[3], 'hash')
  expect_type('gc:uploads:open', keys[4], 'zset')
  expect_type('gc:cand', keys[5], 'zset')

  local now = now_ms()
  local S = upload_stage(keys[2], keys[3])
  local doc = upload_doc_get(S, oid)
  if doc == nil or doc.reconcile_owner ~= owner or upload_num(doc, 'reconcile_fence') ~= fence
      or (doc.state ~= 'uploading' and doc.state ~= 'retry_wait') then
    return { 'ok', '0' }, nil
  end
  local f = frag_get(S, oid, idx)
  if f == nil or f.key ~= key or f.len ~= len or f.sha ~= sha then
    throw('FRAGMENT_PROOF_MISMATCH', oid, num(idx))
  end

  local leave_index = false
  local enqueue = false
  if outcome == 'confirmed' then
    if not f.confirmed then
      local pending = upload_num(doc, 'pending')
      if pending < 1 then
        throw('REACHABILITY_INVARIANT', 'pending fragment count underflow')
      end
      doc.pending = num(pending - 1)
      f.confirmed = true
      frag_put(S, oid, idx, f)
    end
    if upload_num(doc, 'pending') == 0 then
      if doc.state == 'uploading' then
        doc.state = 'uploaded'
      else
        -- Proof complete for a retry_wait upload: the bytes exist and nothing
        -- will publish them, so they become a GC candidate.
        doc.state = 'delete_pending'
        enqueue = true
      end
      leave_index = true
      upload_lease_release(doc, now)
      doc.next_retry_at_ms = '0'
      doc.last_error = ''
    end
  else
    doc.next_retry_at_ms = num(now + retry_ms)
    doc.last_error = RECONCILE_RETRY_MESSAGE
    upload_lease_release(doc, now)
  end
  upload_doc_put(S, oid, doc)

  return nil, function()
    if leave_index then
      redis.call('ZREM', keys[4], upload_pad(oid))
    end
    if enqueue then
      redis.call('ZADD', keys[5], num(now), oid)
    end
    upload_flush(S)
    return { 'ok', '1' }
  end
end

-- Snapshot pin test shared by the WU3 and WU4 deletion paths. A cut version c
-- pins the closed interval [start, end) and the open interval [start, inf), so
-- one ZRANGEBYSCORE per interval is enough. Called only after unpack_u64.
function J.snapshot_pinned(open_key, hist_key, cuts_key, oid)
  local open_raw = redis.call('HGET', open_key, oid)
  if open_raw ~= false then
    local start = uint(open_raw)
    if start == nil then
      throw('REACHABILITY_INVARIANT', 'malformed open reachability interval')
    end
    if #redis.call('ZRANGEBYSCORE', cuts_key, num(start), '+inf', 'LIMIT', 0, 1) > 0 then
      return true
    end
  end
  local hist = redis.call('HGET', hist_key, oid)
  if hist ~= false then
    if #hist % 16 ~= 0 then
      throw('REACHABILITY_INVARIANT', 'malformed reachability history')
    end
    for i = 1, #hist, 16 do
      local start = unpack_u64(string.sub(hist, i, i + 7))
      local stop = unpack_u64(string.sub(hist, i + 8, i + 15))
      if #redis.call('ZRANGEBYSCORE', cuts_key, num(start), '(' .. num(stop), 'LIMIT', 0, 1) > 0 then
        return true
      end
    end
  end
  return false
end

-- True when oid has no current reference (snap:refcnt) and no snapshot pin.
function J.object_unpinned(refcnt_key, open_key, hist_key, cuts_key, oid)
  if redis.call('HEXISTS', refcnt_key, oid) == 1 then
    return false
  end
  return not J.snapshot_pinned(open_key, hist_key, cuts_key, oid)
end

-- sfs_claim_uploaded_object_deletion (10 KEYS: meta, proto, gc:uploads,
-- gc:uploads:lease_exp, snap:cuts, snap:refcnt, snap:reach:open, snap:reach:hist,
-- gc:cand, gc:lock). ARGS: janitor_owner, janitor_token, owner, ttl_ms, oid,
-- maintain_capability_count, capabilities...
-- Replies {"claimed", fence} or {"protected"}. Protected refusals write nothing.
-- An object is claimable only when it is untracked, published, or delete_pending
-- with no live lease. It must have no current reference (snap:refcnt) and no
-- snapshot pin (object_unpinned). The SFS-1016 capability fence applies first,
-- then the caller must hold the live janitor lease (FENCED_LEASE_NOT_HELD).
-- A claim enqueues the object in gc:cand (WU4 backfill semantics) if absent.
local function claim_upload_deletion_validate(keys, args)
  need_keys(keys, 10)
  local c = cursor(args)
  local jowner = take(c)
  fenced_lease_check_owner(jowner)
  local jtoken = need_uint(take(c), 'janitor fencing_token')
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local ttl = need_uint(take(c), 'lease ttl_ms')
  fenced_lease_check_ttl(ttl)
  local oid = need_id(take(c), 'upload object id')
  local caps = take_caps(c)
  finish(c)

  local mv = meta_view(keys[1])
  expect_type('proto', keys[2], 'hash')
  expect_type('gc:uploads', keys[3], 'hash')
  expect_type('gc:uploads:lease_exp', keys[4], 'zset')
  expect_type('snap:cuts', keys[5], 'zset')
  expect_type('snap:refcnt', keys[6], 'hash')
  expect_type('snap:reach:open', keys[7], 'hash')
  expect_type('snap:reach:hist', keys[8], 'hash')
  expect_type('gc:cand', keys[9], 'zset')
  expect_type('gc:lock', keys[10], 'hash')
  maintenance_fence(mv, keys[2], nil, caps)
  local now = now_ms()
  fenced_lease_require_live(keys[10], jowner, jtoken, now)

  local S = upload_stage(keys[3], nil)
  local doc = upload_doc_get(S, oid)
  if doc ~= nil and doc.state ~= 'published' and doc.state ~= 'delete_pending' then
    return { 'protected' }, nil
  end
  local lease = nil
  if doc ~= nil then
    lease = upload_lease(doc)
  end
  if fenced_lease_is_live(lease, now) then
    return { 'protected' }, nil
  end
  if not J.object_unpinned(keys[6], keys[7], keys[8], keys[5], oid) then
    return { 'protected' }, nil
  end

  local token, expires = fenced_lease_grant(lease, owner, ttl, now)
  if token == nil then
    return { 'protected' }, nil
  end
  if doc == nil then
    doc = { state = 'delete_pending', fragments = '0', pending = '0',
      reconcile_owner = '', lease_expires_at_ms = '0', reconcile_fence = '0',
      next_retry_at_ms = '0', last_error = '' }
  end
  doc.state = 'delete_pending'
  doc.last_error = ''
  upload_lease_set(doc, owner, token, expires)
  upload_doc_put(S, oid, doc)

  return nil, function()
    upload_flush(S)
    redis.call('ZADD', keys[4], num(expires), oid)
    redis.call('ZADD', keys[9], 'NX', num(now), oid)
    return { 'claimed', num(token) }
  end
end

-- sfs_finish_uploaded_object_deletion (3 KEYS: meta, gc:uploads, gc:uploads:lease_exp).
-- ARGS: owner, fence, oid, outcome ('deleted' | 'retry').
-- Deleted settles the object as the terminal `deleted`; retry keeps it
-- delete_pending and claimable again. Either way the lease is released and its
-- index member removed. A stale (owner, fence) is a zero-write {"ok", 0}.
local function finish_upload_deletion_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local fence = need_uint(take(c), 'deletion fence')
  local oid = need_id(take(c), 'upload object id')
  local outcome = take(c)
  finish(c)
  if outcome ~= 'deleted' and outcome ~= 'retry' then
    bad('deletion outcome')
  end

  meta_view(keys[1])
  expect_type('gc:uploads', keys[2], 'hash')
  expect_type('gc:uploads:lease_exp', keys[3], 'zset')

  local now = now_ms()
  local S = upload_stage(keys[2], nil)
  local doc = upload_doc_get(S, oid)
  if doc == nil or doc.state ~= 'delete_pending' or doc.reconcile_owner ~= owner
      or upload_num(doc, 'reconcile_fence') ~= fence then
    return { 'ok', '0' }, nil
  end
  if outcome == 'deleted' then
    doc.state = 'deleted'
    doc.last_error = ''
  else
    doc.last_error = RETRY_MESSAGE
  end
  upload_lease_release(doc, now)
  upload_doc_put(S, oid, doc)

  return nil, function()
    redis.call('ZREM', keys[3], oid)
    upload_flush(S)
    return { 'ok', '1' }
  end
end

-- ===== SFS-1047 WU4: Janitor backend (candidates, claims, settlement, sweeps) =====
-- gc:cand      ZSET  member <oid>, score eligible_at_ms (server clock). A member is an
--              unacknowledged candidate. Settling a confirmed deletion removes it; a
--              deferral moves the score to now + JANITOR_DEFER_MS.
-- gc:fences    ZSET  member <oid>, score deleted_at_ms. Finished deletion fences.
-- gc:sweep     HASH  "objects" -> JSON sweep checkpoint (schema_version 1).
-- Janitor writers (claim, retire, prune, sweep save) require a live
-- (janitor owner, token) on gc:lock, checked in Phase 1 with server TIME, and
-- the SFS-1016 maintenance fence. Settlement needs only the per-object fence.
-- Every write is validated first; a refusal writes nothing.

J.JANITOR_DEFER_MS = 60000
J.MAX_JANITOR_OBJECTS = 1000
J.MAX_FENCE_PRUNE = 1024
J.MAX_SWEEP_JSON = 16384
J.PAYLOAD_DIVISOR = 549755813888
J.SETTLE_KINDS = { deleted = true, retry = true, released = true, deferred = true }

-- Splits a canonical decimal object id into (namespace, counter) with exact long
-- division by 2^39. Each step stays below 10 * 2^39, far under 2^53.
function J.split_object_id(oid)
  local rem = 0
  local digits = {}
  for i = 1, #oid do
    local cur = rem * 10 + tonumber(string.sub(oid, i, i))
    local q = math.floor(cur / J.PAYLOAD_DIVISOR)
    rem = cur - q * J.PAYLOAD_DIVISOR
    digits[#digits + 1] = num(q)
  end
  return tonumber(table.concat(digits)) or 0, rem
end

function J.fresh_upload_doc()
  return { state = 'uploading', fragments = '0', pending = '0',
    reconcile_owner = '', lease_expires_at_ms = '0', reconcile_fence = '0',
    next_retry_at_ms = '0', last_error = '' }
end

-- sfs_janitor_protection (read-only; 7 KEYS: meta, gc:uploads, snap:refcnt,
-- snap:cuts, snap:reach:open, snap:reach:hist, gc:cand). ARGS: count, oid...
-- Reply {'ok', n, then per object: oid, flags, score_ms or ''}. Flags: 'r' current
-- reference, 'a' upload still in flight or reconcile lease live, 'p' snapshot pin.
function J.janitor_protection_validate(keys, args)
  need_keys(keys, 7)
  local c = cursor(args)
  local count = need_uint(take(c), 'object_count')
  if count > J.MAX_JANITOR_OBJECTS then
    bad('object_count')
  end
  local oids = {}
  for i = 1, count do
    oids[i] = need_id(take(c), 'object id')
  end
  finish(c)
  meta_view(keys[1])
  expect_type('gc:uploads', keys[2], 'hash')
  expect_type('snap:refcnt', keys[3], 'hash')
  expect_type('snap:cuts', keys[4], 'zset')
  expect_type('snap:reach:open', keys[5], 'hash')
  expect_type('snap:reach:hist', keys[6], 'hash')
  expect_type('gc:cand', keys[7], 'zset')
  local now = now_ms()
  local reply = { 'ok', num(count) }
  for _, oid in ipairs(oids) do
    local flags = ''
    local raw = redis.call('HGET', keys[2], oid)
    if raw ~= false then
      local doc = decode_doc(raw)
      if doc == nil or not UPLOAD_STATES[doc.state] then
        throw('REACHABILITY_INVARIANT', 'malformed gc upload record')
      end
      if doc.state == 'uploading' or doc.state == 'uploaded' or doc.state == 'retry_wait'
          or fenced_lease_is_live(upload_lease(doc), now) then
        flags = flags .. 'a'
      end
    end
    if redis.call('HEXISTS', keys[3], oid) == 1 then
      flags = flags .. 'r'
    end
    if J.snapshot_pinned(keys[5], keys[6], keys[4], oid) then
      flags = flags .. 'p'
    end
    local score = redis.call('ZSCORE', keys[7], oid)
    reply[#reply + 1] = oid
    reply[#reply + 1] = flags
    reply[#reply + 1] = score or ''
  end
  return reply, nil
end

-- sfs_gc_candidate_page (read-only; 2 KEYS: meta, gc:cand). ARGS: has_after (0|1),
-- after_score_ms, after_oid, limit, max_score_ms. Returns up to `limit` candidates
-- in (score, member) order, strictly after the cursor and with score <=
-- max_score_ms. The cursor is the (score, member) pair, so it does not need the
-- cursor member to still exist (the Janitor claims a page before reading the next).
-- Members tied at one score are ordered by bytes; a binary search over that tie
-- range finds the first member after the cursor in O(log^2 N) single-member reads,
-- and the page itself reads at most `limit` members.
function J.gc_candidate_page_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local has_after = need_uint(take(c), 'has_after')
  local after_score = need_uint(take(c), 'after_score_ms')
  local after_oid = take(c)
  local limit = need_uint(take(c), 'limit')
  local max_score = need_uint(take(c), 'max_score_ms')
  finish(c)
  if has_after > 1 or limit < 1 or limit > J.MAX_JANITOR_OBJECTS then
    bad('candidate page')
  end
  if has_after == 1 then
    need_id(after_oid, 'candidate cursor object')
  end
  meta_view(keys[1])
  expect_type('gc:cand', keys[2], 'zset')
  local start = 0
  if has_after == 1 then
    local score = num(after_score)
    local lo = tonumber(redis.call('ZCOUNT', keys[2], '-inf', '(' .. score))
    local hi = tonumber(redis.call('ZCOUNT', keys[2], '-inf', score))
    while lo < hi do
      local mid = math.floor((lo + hi) / 2)
      if redis.call('ZRANGE', keys[2], mid, mid)[1] > after_oid then
        hi = mid
      else
        lo = mid + 1
      end
    end
    start = lo
  end
  local rows = redis.call('ZRANGE', keys[2], start, start + limit - 1, 'WITHSCORES')
  local reply = { 'ok', '0' }
  local n = 0
  for i = 1, #rows, 2 do
    local member, score = rows[i], tonumber(rows[i + 1])
    local after = has_after == 0 or score > after_score
      or (score == after_score and member > after_oid)
    if after and score <= max_score and n < limit then
      reply[#reply + 1] = member
      reply[#reply + 1] = num(score)
      n = n + 1
    end
  end
  reply[2] = num(n)
  return reply, nil
end

-- sfs_claim_object_deletions (10 KEYS: meta, proto, gc:lock, gc:uploads,
-- gc:uploads:lease_exp, gc:cand, snap:refcnt, snap:cuts, snap:reach:open,
-- snap:reach:hist). ARGS: janitor_owner, janitor_token, deletion_owner, ttl_ms,
-- object_count, oid..., maintain_capability_count, capabilities...
-- An object is claimed only when untracked, published, deleted, or delete_pending
-- with no live lease, no current reference, and no snapshot pin. A claim moves it
-- to delete_pending under a fresh fence, indexes the lease, and enqueues the
-- candidate. Protected objects are skipped with zero writes. Reply: {'ok', n,
-- then per claim: oid, fence}.
function J.claim_objects_validate(keys, args)
  need_keys(keys, 10)
  local c = cursor(args)
  local jowner = take(c)
  fenced_lease_check_owner(jowner)
  local jtoken = need_uint(take(c), 'janitor fencing_token')
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local ttl = need_uint(take(c), 'lease ttl_ms')
  fenced_lease_check_ttl(ttl)
  local count = need_uint(take(c), 'object_count')
  if count < 1 or count > J.MAX_JANITOR_OBJECTS then
    bad('object_count')
  end
  local oids = {}
  local seen = {}
  for i = 1, count do
    local oid = need_id(take(c), 'object id')
    if seen[oid] then
      bad('duplicate object')
    end
    seen[oid] = true
    oids[i] = oid
  end
  local caps = take_caps(c)
  finish(c)

  local mv = meta_view(keys[1])
  expect_type('proto', keys[2], 'hash')
  expect_type('gc:lock', keys[3], 'hash')
  expect_type('gc:uploads', keys[4], 'hash')
  expect_type('gc:uploads:lease_exp', keys[5], 'zset')
  expect_type('gc:cand', keys[6], 'zset')
  expect_type('snap:refcnt', keys[7], 'hash')
  expect_type('snap:cuts', keys[8], 'zset')
  expect_type('snap:reach:open', keys[9], 'hash')
  expect_type('snap:reach:hist', keys[10], 'hash')
  maintenance_fence(mv, keys[2], nil, caps)
  local now = now_ms()
  fenced_lease_require_live(keys[3], jowner, jtoken, now)

  local S = upload_stage(keys[4], nil)
  local granted = {}
  for _, oid in ipairs(oids) do
    local doc = upload_doc_get(S, oid)
    local claimable = doc == nil or doc.state == 'published'
      or doc.state == 'delete_pending' or doc.state == 'deleted'
    local lease = nil
    if claimable and doc ~= nil then
      lease = upload_lease(doc)
      claimable = not fenced_lease_is_live(lease, now)
    end
    if claimable then
      claimable = J.object_unpinned(keys[7], keys[9], keys[10], keys[8], oid)
    end
    local token, expires = nil, nil
    if claimable then
      token, expires = fenced_lease_grant(lease, owner, ttl, now)
    end
    if token ~= nil then
      doc = doc or J.fresh_upload_doc()
      doc.state = 'delete_pending'
      doc.last_error = ''
      upload_lease_set(doc, owner, token, expires)
      upload_doc_put(S, oid, doc)
      granted[#granted + 1] = { oid, token, expires }
    end
  end

  return nil, function()
    upload_flush(S)
    local reply = { 'ok', num(#granted) }
    for _, g in ipairs(granted) do
      redis.call('ZADD', keys[5], num(g[3]), g[1])
      redis.call('ZADD', keys[6], 'NX', num(now), g[1])
      reply[#reply + 1] = g[1]
      reply[#reply + 1] = num(g[2])
    end
    return reply
  end
end

-- sfs_settle_object_deletions (5 KEYS: meta, gc:uploads, gc:uploads:lease_exp,
-- gc:cand, gc:fences). ARGS: owner, settlement_count, then per settlement:
-- kind, oid, fence. Kinds: deleted (confirmed: terminal, fenced, acknowledged),
-- retry (not confirmed: lease released, candidate deferred), released (lease
-- returned, candidate kept), deferred (queue-only: candidate deferred, fence
-- ignored). A (owner, fence) that is no longer current writes nothing and is not
-- reported. Reply: {'ok', n, then the settled oids}.
function J.settle_objects_validate(keys, args)
  need_keys(keys, 5)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local count = need_uint(take(c), 'settlement_count')
  if count < 1 or count > J.MAX_JANITOR_OBJECTS then
    bad('settlement_count')
  end
  local items = {}
  for i = 1, count do
    local kind = take(c)
    if not J.SETTLE_KINDS[kind] then
      bad('settlement kind')
    end
    items[i] = { kind = kind, oid = need_id(take(c), 'settlement object id'),
      fence = need_uint(take(c), 'settlement fence') }
  end
  finish(c)

  meta_view(keys[1])
  expect_type('gc:uploads', keys[2], 'hash')
  expect_type('gc:uploads:lease_exp', keys[3], 'zset')
  expect_type('gc:cand', keys[4], 'zset')
  expect_type('gc:fences', keys[5], 'zset')
  local now = now_ms()
  local S = upload_stage(keys[2], nil)
  local actions = {}
  for _, it in ipairs(items) do
    if it.kind == 'deferred' then
      actions[#actions + 1] = { 'defer', it.oid }
    else
      local doc = upload_doc_get(S, it.oid)
      if doc ~= nil and doc.state == 'delete_pending' and doc.reconcile_owner == owner
          and upload_num(doc, 'reconcile_fence') == it.fence then
        if it.kind == 'deleted' then
          doc.state = 'deleted'
          doc.last_error = ''
          actions[#actions + 1] = { 'deleted', it.oid }
        else
          doc.last_error = J.JANITOR_RETRY_MESSAGE
          actions[#actions + 1] = { it.kind == 'retry' and 'retry' or 'released', it.oid }
        end
        upload_lease_release(doc, now)
        upload_doc_put(S, it.oid, doc)
      end
    end
  end

  return nil, function()
    upload_flush(S)
    local settled = {}
    for _, a in ipairs(actions) do
      local kind, oid = a[1], a[2]
      if kind == 'defer' then
        redis.call('ZADD', keys[4], 'XX', num(now + J.JANITOR_DEFER_MS), oid)
      else
        redis.call('ZREM', keys[3], oid)
        if kind == 'deleted' then
          redis.call('ZREM', keys[4], oid)
          redis.call('ZADD', keys[5], num(now), oid)
        elseif kind == 'retry' then
          redis.call('ZADD', keys[4], 'XX', num(now + J.JANITOR_DEFER_MS), oid)
        end
        settled[#settled + 1] = oid
      end
    end
    local reply = { 'ok', num(#settled) }
    for _, oid in ipairs(settled) do
      reply[#reply + 1] = oid
    end
    return reply
  end
end

-- sfs_prune_deletion_fences (8 KEYS: meta, proto, gc:lock, gc:uploads, gc:frags,
-- gc:fences, watermarks, snap:reach:hist). ARGS: janitor_owner, janitor_token,
-- maintain caps... The closed reachability history of each pruned object is
-- dropped with its record: a deleted object is no longer pinnable, and a leftover
-- interval would exempt it from the row-less watermark fence in publication.
-- Inspects the oldest MAX_FENCE_PRUNE fences and removes each fence whose object is
-- below its namespace watermark (permanently fenced by the watermark) and whose
-- record is terminal with no lease or retry error, together with that record and
-- its fragment proofs. Reply: {'ok', pruned, inspected}.
-- ponytail: only the oldest window is inspected per call; an unprunable head entry
-- is revisited each call and can hold back older fences until its watermark moves.
-- Upgrade to a cursor if fence backlogs grow.
function J.prune_fences_validate(keys, args)
  need_keys(keys, 8)
  local c = cursor(args)
  local jowner = take(c)
  fenced_lease_check_owner(jowner)
  local jtoken = need_uint(take(c), 'janitor fencing_token')
  local caps = take_caps(c)
  finish(c)

  local mv = meta_view(keys[1])
  expect_type('proto', keys[2], 'hash')
  expect_type('gc:lock', keys[3], 'hash')
  expect_type('gc:uploads', keys[4], 'hash')
  expect_type('gc:frags', keys[5], 'hash')
  expect_type('gc:fences', keys[6], 'zset')
  expect_type('watermarks', keys[7], 'hash')
  expect_type('snap:reach:hist', keys[8], 'hash')
  maintenance_fence(mv, keys[2], nil, caps)
  local now = now_ms()
  fenced_lease_require_live(keys[3], jowner, jtoken, now)

  local members = redis.call('ZRANGE', keys[6], 0, J.MAX_FENCE_PRUNE - 1)
  local doomed = {}
  for _, oid in ipairs(members) do
    local ns, counter = J.split_object_id(oid)
    local wm_raw = redis.call('HGET', keys[7], num(ns))
    if wm_raw ~= false then
      local watermark = uint(wm_raw)
      if watermark == nil then
        bad('malformed watermark')
      end
      if counter < watermark then
        local raw = redis.call('HGET', keys[4], oid)
        local doc = nil
        if raw ~= false then
          doc = decode_doc(raw)
          if doc == nil then
            throw('REACHABILITY_INVARIANT', 'malformed gc upload record')
          end
        end
        if doc == nil or ((doc.state == 'deleted' or doc.state == 'delete_pending')
            and (doc.reconcile_owner or '') == '' and (doc.last_error or '') == '') then
          doomed[#doomed + 1] = { oid = oid, frags = doc and upload_num(doc, 'fragments') or 0 }
        end
      end
    end
  end

  return nil, function()
    for _, d in ipairs(doomed) do
      redis.call('ZREM', keys[6], d.oid)
      redis.call('HDEL', keys[4], d.oid)
      redis.call('HDEL', keys[8], d.oid)
      for idx = 0, d.frags - 1 do
        redis.call('HDEL', keys[5], d.oid .. ':' .. num(idx))
      end
    end
    return { 'ok', num(#doomed), num(#members) }
  end
end

-- sfs_retire_abandoned_uploads (10 KEYS: meta, proto, gc:lock, gc:uploads,
-- gc:uploads:open, gc:cand, snap:refcnt, snap:cuts, snap:reach:open,
-- snap:reach:hist). ARGS: janitor_owner, janitor_token, dry_run (0|1),
-- maintain caps..., object_count, then per object: oid, deleted_at_secs.
-- An uploaded or uploading object with no live lease, no reference and no pin
-- becomes delete_pending and enqueues at min(now, deleted_at). dry_run only counts
-- and skips the maintenance fence, as the PostgreSQL dry run does. Reply {'ok', n}.
function J.retire_abandoned_validate(keys, args)
  need_keys(keys, 10)
  local c = cursor(args)
  local jowner = take(c)
  fenced_lease_check_owner(jowner)
  local jtoken = need_uint(take(c), 'janitor fencing_token')
  local dry = need_uint(take(c), 'dry_run')
  if dry > 1 then
    bad('dry_run')
  end
  local caps = take_caps(c)
  local count = need_uint(take(c), 'object_count')
  if count > J.MAX_JANITOR_OBJECTS then
    bad('object_count')
  end
  local items = {}
  for i = 1, count do
    items[i] = { oid = need_id(take(c), 'upload object id'),
      deleted_at = need_uint(take(c), 'deleted_at_secs') }
  end
  finish(c)

  local mv = meta_view(keys[1])
  expect_type('proto', keys[2], 'hash')
  expect_type('gc:lock', keys[3], 'hash')
  expect_type('gc:uploads', keys[4], 'hash')
  expect_type('gc:uploads:open', keys[5], 'zset')
  expect_type('gc:cand', keys[6], 'zset')
  expect_type('snap:refcnt', keys[7], 'hash')
  expect_type('snap:cuts', keys[8], 'zset')
  expect_type('snap:reach:open', keys[9], 'hash')
  expect_type('snap:reach:hist', keys[10], 'hash')
  if dry == 0 then
    maintenance_fence(mv, keys[2], nil, caps)
  end
  local now = now_ms()
  fenced_lease_require_live(keys[3], jowner, jtoken, now)

  local S = upload_stage(keys[4], nil)
  local retired = {}
  for _, it in ipairs(items) do
    local doc = upload_doc_get(S, it.oid)
    if doc ~= nil and (doc.state == 'uploaded' or doc.state == 'uploading')
        and not fenced_lease_is_live(upload_lease(doc), now)
        and J.object_unpinned(keys[7], keys[9], keys[10], keys[8], it.oid) then
      local was_open = doc.state == 'uploading'
      doc.state = 'delete_pending'
      doc.last_error = ''
      doc.next_retry_at_ms = '0'
      upload_lease_release(doc, now)
      upload_doc_put(S, it.oid, doc)
      retired[#retired + 1] = { it.oid, math.min(now, it.deleted_at * 1000), was_open }
    end
  end
  if dry == 1 then
    return { 'ok', num(#retired) }, nil
  end

  return nil, function()
    upload_flush(S)
    for _, r in ipairs(retired) do
      if r[3] then
        redis.call('ZREM', keys[5], upload_pad(r[1]))
      end
      redis.call('ZADD', keys[6], 'NX', num(r[2]), r[1])
    end
    return { 'ok', num(#retired) }
  end
end

-- sfs_save_sweep_checkpoint (4 KEYS: meta, proto, gc:lock, gc:sweep). ARGS:
-- janitor_owner, janitor_token, maintain caps..., checkpoint JSON. The JSON must
-- decode to an object with schema_version 1; the caller validates its positions.
function J.save_sweep_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local jowner = take(c)
  fenced_lease_check_owner(jowner)
  local jtoken = need_uint(take(c), 'janitor fencing_token')
  local caps = take_caps(c)
  local json = take(c)
  finish(c)
  if #json == 0 or #json > J.MAX_SWEEP_JSON then
    bad('sweep checkpoint size')
  end
  local doc = decode_doc(json)
  if doc == nil or doc.schema_version ~= 1 then
    bad('sweep checkpoint schema')
  end

  local mv = meta_view(keys[1])
  expect_type('proto', keys[2], 'hash')
  expect_type('gc:lock', keys[3], 'hash')
  expect_type('gc:sweep', keys[4], 'hash')
  maintenance_fence(mv, keys[2], nil, caps)
  fenced_lease_require_live(keys[3], jowner, jtoken, now_ms())

  return nil, function()
    redis.call('HSET', keys[4], 'objects', json)
    return { 'ok', '1' }
  end
end

-- ---------------------------------------------------------------------------
-- Registration
-- ---------------------------------------------------------------------------

redis.register_function{
  function_name = 'sfs_publish_event_batch',
  callback = guarded(publish_validate),
}
redis.register_function{
  function_name = 'sfs_validate_publication_session',
  callback = guarded(validate_session_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_touch_aof_barrier',
  callback = guarded(touch_barrier_validate),
}
redis.register_function{
  function_name = 'sfs_register_session',
  callback = guarded(register_session_validate),
}
redis.register_function{
  function_name = 'sfs_renew_session',
  callback = guarded(renew_session_validate),
}
redis.register_function{
  function_name = 'sfs_close_session',
  callback = guarded(close_session_validate),
}
redis.register_function{
  function_name = 'sfs_release_client_ack',
  callback = guarded(release_ack_validate),
}
redis.register_function{
  function_name = 'sfs_reserve_counter',
  callback = guarded(reserve_validate),
}
redis.register_function{
  function_name = 'sfs_advance_watermark',
  callback = guarded(advance_watermark_validate),
}
redis.register_function{
  function_name = 'sfs_cas_volume_settings',
  callback = guarded(cas_settings_validate),
}
redis.register_function{
  function_name = 'sfs_update_s3_settings',
  callback = guarded(update_s3_validate),
}
redis.register_function{
  function_name = 'sfs_prune_event_log',
  callback = guarded(prune_validate),
}
redis.register_function{
  function_name = 'sfs_reserve_volume_identity',
  callback = guarded(reserve_volume_identity_validate),
}
redis.register_function{
  function_name = 'sfs_release_volume_identity',
  callback = guarded(release_volume_identity_validate),
}
redis.register_function{
  function_name = 'sfs_stage_volume_init',
  callback = guarded(stage_volume_init_validate),
}
redis.register_function{
  function_name = 'sfs_activate_volume',
  callback = guarded(activate_volume_validate),
}
redis.register_function{
  function_name = 'sfs_abort_volume_init',
  callback = guarded(abort_volume_init_validate),
}
redis.register_function{
  function_name = 'sfs_begin_destroy',
  callback = guarded(begin_destroy_validate),
}
redis.register_function{
  function_name = 'sfs_commit_layout',
  callback = guarded(commit_layout_validate),
}
redis.register_function{
  function_name = 'sfs_claim_checkpoint_lease',
  callback = guarded(claim_checkpoint_lease_validate),
}
redis.register_function{
  function_name = 'sfs_release_checkpoint_lease',
  callback = guarded(release_checkpoint_lease_validate),
}
redis.register_function{
  function_name = 'sfs_begin_checkpoint',
  callback = guarded(begin_checkpoint_validate),
}
redis.register_function{
  function_name = 'sfs_put_checkpoint_chunk',
  callback = guarded(put_checkpoint_chunk_validate),
}
redis.register_function{
  function_name = 'sfs_commit_checkpoint',
  callback = guarded(commit_checkpoint_validate),
}
redis.register_function{
  function_name = 'sfs_pin_checkpoint',
  callback = guarded(pin_checkpoint_validate),
}
redis.register_function{
  function_name = 'sfs_unpin_checkpoint',
  callback = guarded(unpin_checkpoint_validate),
}
redis.register_function{
  function_name = 'sfs_reap_checkpoint',
  callback = guarded(reap_checkpoint_validate),
}
redis.register_function{
  function_name = 'sfs_checkpoint_commit_status',
  callback = guarded(checkpoint_commit_status_validate),
  flags = { 'no-writes' },
}

redis.register_function{
  function_name = 'sfs_read_file_lock',
  callback = guarded(read_file_lock_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_acquire_file_lock',
  callback = guarded(acquire_file_lock_validate),
}
redis.register_function{
  function_name = 'sfs_renew_file_lock',
  callback = guarded(renew_file_lock_validate),
}
redis.register_function{
  function_name = 'sfs_release_file_lock',
  callback = guarded(release_file_lock_validate),
}
redis.register_function{
  function_name = 'sfs_prune_expired_locks',
  callback = guarded(prune_expired_locks_validate),
}
redis.register_function{
  function_name = 'sfs_janitor_lock_acquire',
  callback = guarded(janitor_lock_acquire_validate),
}
redis.register_function{
  function_name = 'sfs_janitor_lock_renew',
  callback = guarded(janitor_lock_renew_validate),
}
redis.register_function{
  function_name = 'sfs_janitor_lock_release',
  callback = guarded(janitor_lock_release_validate),
}
redis.register_function{
  function_name = 'sfs_janitor_lock_validate',
  callback = guarded(janitor_lock_validate_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_janitor_lock_read',
  callback = guarded(janitor_lock_read_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_maintenance_activity',
  callback = guarded(maintenance_activity_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_execute_feature_cutover',
  callback = guarded(execute_feature_cutover_validate),
}

-- ===== SFS-1045 WU3: session port =====
-- Read-only listing and bounded pruning for SharedSessionPort. Every expiry
-- decision uses server TIME (now_ms). The listing returns raw session records
-- plus the server clock, so the Rust side never compares against a local clock.
-- Pruning touches only meta, sess:data and sess:exp: client:ack is never a key
-- of this function, so slot acknowledgements survive session retention.

local MAX_LISTED_SESSIONS = 256
local MAX_PRUNE_SESSIONS = 128

local function list_sessions_validate(keys, args)
  need_keys(keys, 2)
  finish(cursor(args))
  meta_view(keys[1])
  expect_type('sess:data', keys[2], 'hash')
  local now = now_ms()
  local count = redis.call('HLEN', keys[2])
  if count > MAX_LISTED_SESSIONS then
    throw('SESSION_LIMIT', num(count), num(MAX_LISTED_SESSIONS))
  end
  local fields = redis.call('HGETALL', keys[2])
  local reply = { 'ok', num(now), num(count) }
  for i = 1, #fields, 2 do
    reply[#reply + 1] = fields[i]
    reply[#reply + 1] = fields[i + 1]
  end
  return reply, nil
end

local function prune_sessions_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local retention = need_uint(take(c), 'retention_ms')
  local max_sessions = need_uint(take(c), 'max_sessions')
  finish(c)
  if max_sessions < 1 or max_sessions > MAX_PRUNE_SESSIONS then
    bad('max_sessions')
  end
  meta_view(keys[1])
  expect_type('sess:data', keys[2], 'hash')
  expect_type('sess:exp', keys[3], 'zset')
  local now = now_ms()
  local cutoff = now - retention
  local doomed = {}
  local orphans = {}
  if cutoff > 0 then
    -- Score is lease_expires_at_ms. Eligible means expired strictly before
    -- now - retention, whether closed (inactive) or lapsed (still flagged).
    local r = redis.call('ZRANGEBYSCORE', keys[3], '-inf', '(' .. num(cutoff),
      'WITHSCORES', 'LIMIT', 0, max_sessions)
    for i = 1, #r, 2 do
      local sid = r[i]
      local score = tonumber(r[i + 1])
      local raw = redis.call('HGET', keys[2], sid)
      if raw == false then
        orphans[#orphans + 1] = sid
      else
        local s = decode_doc(raw)
        if s == nil or tonumber(s.lease_expires_at_ms) ~= score then
          bad('session index mismatch')
        end
        doomed[#doomed + 1] = sid
      end
    end
  end
  return nil, function()
    for _, sid in ipairs(orphans) do
      redis.call('ZREM', keys[3], sid)
    end
    for _, sid in ipairs(doomed) do
      redis.call('HDEL', keys[2], sid)
      redis.call('ZREM', keys[3], sid)
    end
    return { 'ok', #doomed }
  end
end

redis.register_function{
  function_name = 'sfs_list_sessions',
  callback = guarded(list_sessions_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_prune_expired_sessions',
  callback = guarded(prune_sessions_validate),
}

-- ===== SFS-1047 WU2: retained trash authority seed and pruners =====
-- Seed (load): writes the authority records of a loaded volume into trash:auth.
-- A record already present must be identical (idempotent rerun); any other
-- existing record refuses the whole call with zero writes.
-- Receipt and trash-orphan pruners are deferred (not implemented): PostgreSQL never
-- deletes trash_entry_authority or publication receipts, so no Redis pruner is added.

local MAX_SEED_TRASH_RECORDS = 4096

local function seed_trash_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local count = need_uint(take(c), 'trash_record_count')
  if count > MAX_SEED_TRASH_RECORDS then
    bad('trash_record_count')
  end
  local ops = {}
  for i = 1, count do
    local t = parse_trash(c)
    if t.kind ~= 'upsert' then
      bad('seed trash kind')
    end
    ops[i] = t
  end
  finish(c)
  meta_view(keys[1])
  expect_type('trash:auth', keys[2], 'hash')
  local tv = view(keys[2])
  local written = 0
  for _, t in ipairs(ops) do
    local meta_value = t.state .. ':' .. t.rev .. ':' .. t.ino .. ':' .. t.base
    local current = vget(tv, t.receipt)
    if current == nil then
      vset(tv, t.receipt, t.record)
      vset(tv, 'm:' .. t.receipt, meta_value)
      written = written + 1
    elseif current ~= t.record or vget(tv, 'm:' .. t.receipt) ~= meta_value then
      throw('RETAINED_CONFLICTING_TRANSITION', t.ino)
    end
  end
  return nil, function()
    vflush(tv)
    return { 'ok', written }
  end
end

redis.register_function{
  function_name = 'sfs_seed_trash_authority',
  callback = guarded(seed_trash_validate),
}

-- ===== SFS-1165: cross-backend load (`studiofs load`) =====
-- A load allocates a new volume, initializes it, then installs the dumped
-- policy, allocator counters, head and event tail with these two functions,
-- seeds trash authority, and publishes the checkpoint last. Both refuse unless
-- the checkpoint is still `pending`: such a volume was never discoverable, so
-- no client can depend on it, and the reclaim fence removes an interrupted load.

-- sfs_restore_volume_begin (6 KEYS: meta, proto, proto:hist, counters, events,
-- sess:data). ARGS: uuid, checkpoint_version, policy_epoch, write_requirement,
-- requirements_json, actor, last_client_slot, last_allocator_namespace.
-- Requires a fresh volume (head 0, no policy, no events, no session). Writes the
-- dumped policy at its own epoch, raises both allocator counters (which store
-- the last issued value) to at least the dumped last issued values, and moves
-- head, checkpoint version and prune floor to
-- checkpoint_version, so the tail continues densely from there.
-- Registered inline: the main chunk is at Lua 5.1's 200-local limit.
redis.register_function{
  function_name = 'sfs_restore_volume_begin',
  callback = guarded(function(keys, args)
    need_keys(keys, 6)
    local c = cursor(args)
    local uuid = take(c)
    local base = need_uint(take(c), 'checkpoint_version')
    local epoch = need_uint(take(c), 'policy_epoch')
    local write_req = need_uint(take(c), 'write_requirement')
    local requirements = take(c)
    local actor = take(c)
    local last_slot = need_uint(take(c), 'last_client_slot')
    local last_ns = need_uint(take(c), 'last_allocator_namespace')
    finish(c)
    if uuid == '' or actor == '' or epoch < 1 or write_req < 1 or write_req > 32767
        or last_ns > MAX_NAMESPACE or not valid_requirements(requirements) then
      bad('restore arguments')
    end
    local mv = meta_view(keys[1])
    if vget(mv, 'uuid') ~= uuid then
      throw('VOLUME_UUID_MISMATCH')
    end
    if vget(mv, 'checkpoint_publication_state') ~= 'pending' then
      throw('RESTORE_TARGET_PUBLISHED')
    end
    expect_type('proto', keys[2], 'hash')
    expect_type('proto:hist', keys[3], 'hash')
    expect_type('counters', keys[4], 'hash')
    expect_type('events', keys[5], 'stream')
    expect_type('sess:data', keys[6], 'hash')
    if meta_count(mv, 'version', true) ~= 0 or meta_count(mv, 'event_log_prune_floor', false) ~= 0
        or redis.call('EXISTS', keys[2]) == 1 or redis.call('EXISTS', keys[5]) == 1
        or redis.call('HLEN', keys[6]) > 0 then
      throw('RESTORE_TARGET_NOT_EMPTY')
    end
    local slot = math.max(read_counter(keys[4], 'next_client_slot'), last_slot)
    local ns = math.max(read_counter(keys[4], 'next_allocator_namespace'), last_ns)
    local now = now_ms()
    local hist = '{"write_requirement":' .. num(write_req)
      .. ',"requirements":' .. requirements
      .. ',"changed_by":' .. cjson.encode(actor)
      .. ',"changed_at_ms":' .. num(now) .. '}'
    return nil, function()
      redis.call(
        'HSET', keys[2],
        'policy_epoch', num(epoch),
        'write_requirement', num(write_req),
        'requirements_json', requirements,
        'updated_by', actor,
        'updated_at_ms', num(now)
      )
      redis.call('HSET', keys[3], num(epoch), hist)
      redis.call('HSET', keys[4], 'next_client_slot', num(slot), 'next_allocator_namespace', num(ns))
      redis.call(
        'HSET', keys[1],
        'publication_epoch', num(epoch),
        'write_requirement', num(write_req),
        'version', num(base),
        'checkpoint_version', num(base),
        'event_log_prune_floor', num(base)
      )
      return { 'ok' }
    end
  end),
}

-- sfs_restore_event_page (3 KEYS: meta, events, events:idx). ARGS: uuid,
-- expected_head, event_count, then per event: bv, et, ep, cid, cts. Appends
-- whole batches that continue densely from expected_head (a compare-and-set on
-- the head, so a concurrent or repeated page refuses), under the same per-call
-- event, payload and replay wire-size caps as publication.
redis.register_function{
  function_name = 'sfs_restore_event_page',
  callback = guarded(function(keys, args)
    need_keys(keys, 3)
    local c = cursor(args)
    local uuid = take(c)
    local expected = need_uint(take(c), 'expected_head')
    local count = need_uint(take(c), 'event_count')
    if count < 1 or count > MAX_EVENTS then
      bad('event_count')
    end
    local events = {}
    local total_ep = 0
    for i = 1, count do
      local bv = need_uint(take(c), 'batch_version')
      local et = need_uint(take(c), 'event_type')
      local ep = take(c)
      local cid = take(c)
      local cts = need_uint(take(c), 'client_timestamp')
      if et > MAX_EVENT_TYPE then
        bad('event_type')
      end
      if #cid > MAX_CLIENT_ID_BYTES then
        throw('EVENT_TOO_LARGE', #cid, MAX_CLIENT_ID_BYTES)
      end
      local prev = (i == 1) and expected or events[i - 1].bv
      if bv ~= prev + 1 and not (i > 1 and bv == prev) then
        bad('restored batches are not dense')
      end
      total_ep = total_ep + #ep
      events[i] = { bv = bv, et = et, ep = ep, cid = cid, cts = cts }
    end
    finish(c)
    if total_ep > MAX_EVENT_PAYLOAD_BYTES then
      throw('EVENT_TOO_LARGE', total_ep, MAX_EVENT_PAYLOAD_BYTES)
    end
    local mv = meta_view(keys[1])
    if vget(mv, 'uuid') ~= uuid then
      throw('VOLUME_UUID_MISMATCH')
    end
    if vget(mv, 'checkpoint_publication_state') ~= 'pending' then
      throw('RESTORE_TARGET_PUBLISHED')
    end
    expect_type('events:idx', keys[3], 'hash')
    local head = meta_count(mv, 'version', true)
    if head ~= expected then
      throw('CAS_CONFLICT', 'restore_head', expected, head)
    end
    stream_top_check(keys[2], head, meta_count(mv, 'event_log_prune_floor', false))
    local last = events[count].bv
    local total = meta_count(mv, 'total_event_payload_bytes', false) + total_ep
    if last >= COUNTER_LIMIT or total >= COUNTER_LIMIT then
      throw('COUNTER_OVERFLOW', 'version')
    end
    local batches = {}
    local wire_total = 0
    local seq = 0
    for _, ev in ipairs(events) do
      local b = batches[#batches]
      if b == nil or b.bv ~= ev.bv then
        b = { bv = ev.bv, count = 0, wire = 0 }
        batches[#batches + 1] = b
        seq = 0
      end
      seq = seq + 1
      ev.id = num(ev.bv) .. '-' .. num(seq)
      ev.bid = 'restore:' .. num(ev.bv)
      local w = entry_wire(ev.bv, seq, ev.bid, ev.et, #ev.ep, #ev.cid, ev.cts)
      b.count = b.count + 1
      b.wire = b.wire + w
      wire_total = wire_total + w
    end
    local total_wire = wire_total + 1 + digits(count) + 2
    if total_wire > MAX_WIRE_BYTES then
      throw('EVENT_TOO_LARGE', total_wire, MAX_WIRE_BYTES)
    end
    return nil, function()
      for _, ev in ipairs(events) do
        redis.call('XADD', keys[2], ev.id, 'bv', num(ev.bv), 'bid', ev.bid, 'et', num(ev.et),
          'ep', ev.ep, 'cid', ev.cid, 'cts', num(ev.cts), 'len', num(#ev.ep))
      end
      for _, b in ipairs(batches) do
        redis.call('HSET', keys[3], num(b.bv), num(b.count) .. ':' .. num(b.wire))
      end
      redis.call('HSET', keys[1], 'version', num(last), 'total_event_payload_bytes', num(total))
      return { 'ok', last }
    end
  end),
}

-- sfs_restore_reachability (4 KEYS: meta, snap:iref, snap:refcnt,
-- snap:reach:open). ARGS: uuid, inode_count, then per inode: ino, n, oid x n.
-- Seeds the current references of the restored head, which publication would
-- have built had the volume grown from head 0: without them the Janitor would
-- see live migrated objects as untracked and unreferenced. Runs after the tail
-- (refcounts accumulate across pages, and an inode's list may span pages) and
-- opens each object's reachability interval at the restored head. At most
-- MAX_EVENTS objects per call; an object repeated for one inode is refused.
redis.register_function{
  function_name = 'sfs_restore_reachability',
  callback = guarded(function(keys, args)
    need_keys(keys, 4)
    local c = cursor(args)
    local uuid = take(c)
    local inode_count = need_uint(take(c), 'inode_count')
    local refs = {}
    local total = 0
    for i = 1, inode_count do
      local ino = need_id(take(c), 'inode id')
      local n = need_uint(take(c), 'object count')
      if n < 1 then
        bad('object count')
      end
      local oids = {}
      for j = 1, n do
        oids[j] = need_id(take(c), 'object id')
      end
      total = total + n
      refs[i] = { ino = ino, oids = oids }
    end
    finish(c)
    if uuid == '' or inode_count < 1 or total > MAX_EVENTS then
      bad('restore reachability arguments')
    end
    local mv = meta_view(keys[1])
    if vget(mv, 'uuid') ~= uuid then
      throw('VOLUME_UUID_MISMATCH')
    end
    if vget(mv, 'checkpoint_publication_state') ~= 'pending' then
      throw('RESTORE_TARGET_PUBLISHED')
    end
    expect_type('snap:iref', keys[2], 'hash')
    expect_type('snap:refcnt', keys[3], 'hash')
    expect_type('snap:reach:open', keys[4], 'hash')
    local head = num(meta_count(mv, 'version', true))
    local seen = {}
    -- Final refcounts, validated here: Redis keeps the writes a failing
    -- HINCRBY would leave behind, so the commit only sets checked values.
    local counts = {}
    for _, r in ipairs(refs) do
      for _, oid in ipairs(r.oids) do
        local field = r.ino .. ':' .. oid
        if seen[field] or redis.call('HEXISTS', keys[2], field) == 1 then
          throw('RESTORE_TARGET_NOT_EMPTY')
        end
        seen[field] = true
        if counts[oid] == nil then
          local stored = redis.call('HGET', keys[3], oid)
          counts[oid] = 0
          if stored then
            counts[oid] = uint(stored)
            if counts[oid] == nil then
              throw('REACHABILITY_INVARIANT', 'refcount is malformed')
            end
          end
        end
        counts[oid] = counts[oid] + 1
        if counts[oid] >= COUNTER_LIMIT then
          throw('REACHABILITY_INVARIANT', 'refcount overflow')
        end
      end
    end
    return nil, function()
      for _, r in ipairs(refs) do
        local list = redis.call('HGET', keys[2], 'i:' .. r.ino)
        local joined = table.concat(r.oids, ',')
        if list then
          joined = list .. ',' .. joined
        end
        redis.call('HSET', keys[2], 'i:' .. r.ino, joined)
        for _, oid in ipairs(r.oids) do
          redis.call('HSET', keys[2], r.ino .. ':' .. oid, '1')
          redis.call('HSET', keys[3], oid, num(counts[oid]))
          redis.call('HSETNX', keys[4], oid, head)
        end
      end
      return { 'ok', total }
    end
  end),
}


-- SFS-1047 WU3 upload ledger and deletion claims.
redis.register_function{
  function_name = 'sfs_frag_upload_begin',
  callback = guarded(frag_upload_begin_validate),
}
redis.register_function{
  function_name = 'sfs_frag_upload_confirm',
  callback = guarded(frag_upload_confirm_validate),
}
redis.register_function{
  function_name = 'sfs_frag_reconcile_claim',
  callback = guarded(frag_reconcile_claim_validate),
}
redis.register_function{
  function_name = 'sfs_frag_reconcile_finish',
  callback = guarded(frag_reconcile_finish_validate),
}
redis.register_function{
  function_name = 'sfs_claim_uploaded_object_deletion',
  callback = guarded(claim_upload_deletion_validate),
}
redis.register_function{
  function_name = 'sfs_finish_uploaded_object_deletion',
  callback = guarded(finish_upload_deletion_validate),
}

-- SFS-1047 WU4 Janitor backend.
redis.register_function{
  function_name = 'sfs_janitor_protection',
  callback = guarded(J.janitor_protection_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_gc_candidate_page',
  callback = guarded(J.gc_candidate_page_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_claim_object_deletions',
  callback = guarded(J.claim_objects_validate),
}
redis.register_function{
  function_name = 'sfs_settle_object_deletions',
  callback = guarded(J.settle_objects_validate),
}
redis.register_function{
  function_name = 'sfs_prune_deletion_fences',
  callback = guarded(J.prune_fences_validate),
}
redis.register_function{
  function_name = 'sfs_retire_abandoned_uploads',
  callback = guarded(J.retire_abandoned_validate),
}
redis.register_function{
  function_name = 'sfs_save_sweep_checkpoint',
  callback = guarded(J.save_sweep_validate),
}

-- ===== SFS-1047 WU5: snapshot catalog and creation jobs =====
-- Everything below lives inside one installer function so the main chunk stays
-- under Lua 5.1's 200-local limit.
--
-- Records (JSON documents keep numbers as decimal strings; cjson holds only 14
-- significant digits):
--   snap:cat      HASH <id> -> {origin, cut, captured_ms, lifecycle, retention_secs?,
--                 ready_ms?, expires_ms?, failure_code?, failure_msg?}
--   snap:jobs     HASH <id> -> {state, owner, token, expires_ms, retry_count,
--                 next_retry_ms?, failure_code?, failure_msg?}. The fenced lease is
--                 (owner, token, expires_ms) and uses fenced_lease_grant/is_held.
--   snap:jobs:q   ZSET <id>, score = the instant the job becomes claimable: 0 when
--                 queued, next_retry_ms for retry_wait, lease expiry for running.
--                 Terminal jobs leave the queue, so claims never scan them.
--   snap:src      HASH <id> -> {gen, chk_version, chunks, byte_len, sha256, enc, cut}
--                 for the immutable baseline generation the cut was taken from.
--   snap:art      HASH <id> -> published artifact descriptor JSON.
--   snap:art:att  HASH <id> -> in-flight attempt record, cleared on publish.
--   snap:proofs:<id>  HASH "<object_id>:<offset>" -> {len, sha256}.
-- Source pin: capture adds "<gen>:snap:<id>" to chk:readers with score +inf. Reap
-- refuses a generation while any of its reader members scores above now, so the
-- pin keeps the baseline bytes until snapshot cleanup (SFS-1047 WU6) removes it.
local function sfs_snap_install()
local SNAP_MAX_PROOFS = 256
local SNAP_MAX_PAGE = 256
local SNAP_CLAIM_SCAN = 64
local SNAP_MAX_RETRY_COUNT = 4294967295

local function snap_id(s, what)
  if type(s) ~= 'string' or #s == 0 or #s > 200 or not string.match(s, '^[%w_%.%-]+$') then
    bad(what)
  end
  return s
end

local function snap_get(key, id, what)
  expect_type(what, key, 'hash')
  local raw = redis.call('HGET', key, id)
  if raw == false or raw == nil then
    return nil
  end
  local doc = decode_doc(raw)
  if doc == nil then
    throw('SNAPSHOT_CORRUPT', what)
  end
  return doc
end

local function snap_put(key, id, doc)
  redis.call('HSET', key, id, cjson.encode(doc))
end

local function snap_queue_set(q_key, id, score)
  redis.call('ZADD', q_key, num(score), id)
end

local function snap_queue_drop(q_key, id)
  redis.call('ZREM', q_key, id)
end

-- The fenced lease stored in a job document, or nil when it was never leased.
local function snap_job_lease(job)
  local token = need_uint(job.token, 'snapshot job token')
  if token == 0 then
    return nil
  end
  return { owner = job.owner, token = token, expires = need_uint(job.expires_ms, 'snapshot job expiry') }
end

local function snap_job_claimable(job, now)
  if job.state ~= 'queued' and job.state ~= 'retry_wait' and job.state ~= 'running' then
    return false
  end
  if job.state == 'retry_wait' and need_uint(job.next_retry_ms, 'snapshot retry time') > now then
    return false
  end
  return true
end

-- Grants the job lease with the shared policy and refuses while a live lease exists.
local function snap_job_try_grant(job, owner, ttl, now)
  local lease = snap_job_lease(job)
  if lease ~= nil and lease.expires > now then
    return nil
  end
  if not snap_job_claimable(job, now) then
    return nil
  end
  return fenced_lease_grant(lease, owner, ttl, now)
end

-- Phase-1 check that (owner, token) holds the live job lease.
local function snap_job_require_held(job, owner, token, now)
  if not fenced_lease_is_held(snap_job_lease(job), owner, token, now) then
    throw('SNAP_NOT_HELD')
  end
end

local function snap_job_load(key, id)
  local job = snap_get(key, id, 'snap:jobs')
  if job == nil then
    throw('SNAPSHOT_NOT_FOUND')
  end
  return job
end

local function snap_cat_load(key, id)
  local cat = snap_get(key, id, 'snap:cat')
  if cat == nil then
    throw('SNAPSHOT_NOT_FOUND')
  end
  return cat
end

-- Capture plan shared by sfs_snap_capture_cut and sfs_snap_policy_evaluate. K holds
-- chk_index, chk_readers, cat, cuts, src, src_floor, jobs, jobs_q. Returns
-- (reply, commit): reply {'dup', cat} for an identical retry (commit is nil), else
-- commit writes the rows and returns {'ok', captured_ms, cut, checkpoint_version}.
-- due_ms and policy_gen are set only for automatic policy slots; publication advances
-- the policy's latest completed slot from them while that generation is current
-- (SFS-1047 WU6).
local function snap_capture_plan(mv, K, id, origin, retention, due_ms, policy_gen)
  expect_type('chk:index', K.chk_index, 'hash')
  expect_type('chk:readers', K.chk_readers, 'zset')
  expect_type('snap:cat', K.cat, 'hash')
  expect_type('snap:cuts', K.cuts, 'zset')
  expect_type('snap:src', K.src, 'hash')
  expect_type('snap:src_floor', K.src_floor, 'zset')
  expect_type('snap:jobs', K.jobs, 'hash')
  expect_type('snap:jobs:q', K.jobs_q, 'zset')
  local cut = meta_count(mv, 'version', true)
  local existing = snap_get(K.cat, id, 'snap:cat')
  if existing ~= nil then
    if existing.origin == origin and need_uint(existing.cut, 'snapshot cut') == cut
        and (existing.retention_secs or '0') == num(retention) then
      return { 'dup', cjson.encode(existing) }, nil
    end
    throw('SNAPSHOT_ID_TAKEN')
  end
  if vget(mv, 'checkpoint_publication_state') ~= 'published' then
    throw('SNAPSHOT_NO_CHECKPOINT')
  end
  local base = manifest(K.chk_index, BASELINE_ENCODING)
  if base == nil then
    throw('SNAPSHOT_NO_CHECKPOINT')
  end
  local chk_version = doc_uint(base, 'version')
  if chk_version > cut or chk_version ~= meta_count(mv, 'checkpoint_version', true) then
    throw('SNAPSHOT_NO_CHECKPOINT')
  end
  local gen = doc_uint(base, 'gen')
  if type(base.sha256) ~= 'string' or not string.match(base.sha256, '^%x+$') then
    throw('SNAPSHOT_CORRUPT', 'checkpoint digest')
  end
  local captured = now_ms()
  local cat = { origin = origin, cut = num(cut), captured_ms = num(captured), lifecycle = 'creating' }
  if retention > 0 then
    cat.retention_secs = num(retention)
  end
  if due_ms ~= nil then
    cat.due_ms = num(due_ms)
    cat.policy_generation = num(policy_gen)
  end
  local src = {
    gen = num(gen), chk_version = num(chk_version), chunks = num(doc_uint(base, 'chunks')),
    byte_len = num(doc_uint(base, 'len')), sha256 = base.sha256, enc = BASELINE_ENCODING,
    cut = num(cut),
  }
  local job = { state = 'queued', owner = '', token = '0', expires_ms = '0', retry_count = '0' }
  return nil, function()
    snap_put(K.cat, id, cat)
    redis.call('ZADD', K.cuts, num(cut), id)
    snap_put(K.src, id, src)
    redis.call('ZADD', K.src_floor, num(chk_version), id)
    snap_put(K.jobs, id, job)
    snap_queue_set(K.jobs_q, id, 0)
    redis.call('ZADD', K.chk_readers, '+inf', num(gen) .. ':snap:' .. id)
    return { 'ok', num(captured), num(cut), num(chk_version) }
  end
end

-- sfs_snap_capture_cut (9 KEYS: meta, chk:index, chk:readers, snap:cat, snap:cuts,
-- snap:src, snap:src_floor, snap:jobs, snap:jobs:q; ARGV: snapshot_id, origin,
-- retention_secs (0 = none)). Replies {'ok', captured_ms, cut, checkpoint_version},
-- {'dup', cat} for an identical retry, or refuses SNAPSHOT_ID_TAKEN.
local function snap_capture_validate(keys, args)
  need_keys(keys, 9)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local origin = take(c)
  if origin ~= 'manual' and origin ~= 'automatic' then
    bad('snapshot origin')
  end
  local retention = need_uint(take(c), 'retention_secs')
  finish(c)
  local mv = meta_view(keys[1])
  return snap_capture_plan(mv, {
    chk_index = keys[2], chk_readers = keys[3], cat = keys[4], cuts = keys[5],
    src = keys[6], src_floor = keys[7], jobs = keys[8], jobs_q = keys[9],
  }, id, origin, retention, nil, nil)
end

-- sfs_snap_job_claim (4 KEYS: meta, snap:cat, snap:jobs, snap:jobs:q; ARGV:
-- snapshot_id or '' for the next claimable job, owner, ttl_ms). Replies
-- {'ok', id, token, expires}, {'none'} (nothing claimable), or {'follow'} (the
-- requested job is live, terminal, or no longer creating).
local function snap_claim_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local want = take(c)
  local owner = take(c)
  local ttl = need_uint(take(c), 'ttl_ms')
  finish(c)
  fenced_lease_check_owner(owner)
  fenced_lease_check_ttl(ttl)
  meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:jobs', keys[3], 'hash')
  expect_type('snap:jobs:q', keys[4], 'zset')
  local now = now_ms()
  local candidates = {}
  if want ~= '' then
    snap_id(want, 'snapshot id')
    candidates[1] = want
  else
    candidates = redis.call('ZRANGEBYSCORE', keys[4], '-inf', num(now), 'LIMIT', 0, SNAP_CLAIM_SCAN)
  end
  for _, id in ipairs(candidates) do
    local cat = snap_cat_load(keys[2], id)
    local job = snap_job_load(keys[3], id)
    if cat.lifecycle == 'creating' then
      local token, expires = snap_job_try_grant(job, owner, ttl, now)
      if token ~= nil then
        return nil, function()
          job.state = 'running'
          job.owner = owner
          job.token = num(token)
          job.expires_ms = num(expires)
          job.next_retry_ms = nil
          snap_put(keys[3], id, job)
          snap_queue_set(keys[4], id, expires)
          return { 'ok', id, num(token), num(expires) }
        end
      end
    end
  end
  if want ~= '' then
    return { 'follow' }, nil
  end
  return { 'none' }, nil
end

-- sfs_snap_job_renew (3 KEYS: meta, snap:jobs, snap:jobs:q; ARGV: snapshot_id,
-- owner, token, ttl_ms). Extends only a live, matching, running lease.
local function snap_renew_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  local token = need_uint(take(c), 'fencing token')
  local ttl = need_uint(take(c), 'ttl_ms')
  finish(c)
  fenced_lease_check_owner(owner)
  fenced_lease_check_ttl(ttl)
  meta_view(keys[1])
  expect_type('snap:jobs', keys[2], 'hash')
  expect_type('snap:jobs:q', keys[3], 'zset')
  local now = now_ms()
  local job = snap_job_load(keys[2], id)
  snap_job_require_held(job, owner, token, now)
  if job.state ~= 'running' then
    throw('SNAP_NOT_HELD')
  end
  local expires = now + ttl
  return nil, function()
    job.expires_ms = num(expires)
    snap_put(keys[2], id, job)
    snap_queue_set(keys[3], id, expires)
    return { 'ok', num(expires) }
  end
end

-- sfs_snap_job_release (3 KEYS; ARGV: snapshot_id, owner, token). The job stays
-- running but becomes claimable at once, since its queue score drops to now.
local function snap_release_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  local token = need_uint(take(c), 'fencing token')
  finish(c)
  meta_view(keys[1])
  expect_type('snap:jobs', keys[2], 'hash')
  expect_type('snap:jobs:q', keys[3], 'zset')
  local now = now_ms()
  local job = snap_job_load(keys[2], id)
  snap_job_require_held(job, owner, token, now)
  return nil, function()
    job.expires_ms = num(now)
    snap_put(keys[2], id, job)
    snap_queue_set(keys[3], id, now)
    return { 'ok' }
  end
end

-- sfs_snap_job_retry_wait (3 KEYS; ARGV: snapshot_id, owner, token, retry_count,
-- next_retry_ms, failure_code, failure_msg). Releases the lease and sets the deadline.
local function snap_retry_validate(keys, args)
  need_keys(keys, 3)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  local token = need_uint(take(c), 'fencing token')
  local retries = need_uint(take(c), 'retry_count')
  local next_retry = need_uint(take(c), 'next_retry_ms')
  local code = take(c)
  local msg = take(c)
  finish(c)
  if retries > SNAP_MAX_RETRY_COUNT or code == '' then
    bad('retry arguments')
  end
  meta_view(keys[1])
  expect_type('snap:jobs', keys[2], 'hash')
  expect_type('snap:jobs:q', keys[3], 'zset')
  local now = now_ms()
  local job = snap_job_load(keys[2], id)
  snap_job_require_held(job, owner, token, now)
  return nil, function()
    job.state = 'retry_wait'
    job.retry_count = num(retries)
    job.next_retry_ms = num(next_retry)
    job.expires_ms = num(now)
    job.failure_code = code
    job.failure_msg = msg
    snap_put(keys[2], id, job)
    snap_queue_set(keys[3], id, next_retry)
    return { 'ok' }
  end
end

-- sfs_snap_job_fail (4 KEYS: meta, snap:cat, snap:jobs, snap:jobs:q; ARGV:
-- snapshot_id, owner, token, failure_code, failure_msg). Terminal: the catalog
-- entry becomes failed and the job leaves the queue.
local function snap_fail_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  local token = need_uint(take(c), 'fencing token')
  local code = take(c)
  local msg = take(c)
  finish(c)
  if code == '' then
    bad('failure code')
  end
  meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:jobs', keys[3], 'hash')
  expect_type('snap:jobs:q', keys[4], 'zset')
  local now = now_ms()
  local job = snap_job_load(keys[3], id)
  snap_job_require_held(job, owner, token, now)
  local cat = snap_cat_load(keys[2], id)
  if cat.lifecycle ~= 'creating' then
    throw('SNAPSHOT_STATE', cat.lifecycle)
  end
  return nil, function()
    job.state = 'failed'
    job.expires_ms = num(now)
    job.next_retry_ms = nil
    job.failure_code = code
    job.failure_msg = msg
    snap_put(keys[3], id, job)
    cat.lifecycle = 'failed'
    cat.failure_code = code
    cat.failure_msg = msg
    snap_put(keys[2], id, cat)
    snap_queue_drop(keys[4], id)
    return { 'ok' }
  end
end

-- sfs_snap_job_publish_ready (8 KEYS: meta, snap:cat, snap:jobs, snap:jobs:q,
-- snap:art, snap:art:att, snap:policy, snap:cleanup:q; ARGV: snapshot_id, owner,
-- token, artifact_json). Under the held lease it stores the artifact descriptor,
-- clears the attempt record, marks the catalog entry ready, completes the job,
-- queues retention expiry for cleanup, and advances the automatic policy's latest
-- completed slot (SFS-1047 WU6). Proofs were written earlier by sfs_put_snapshot_proofs.
local function snap_publish_validate(keys, args)
  need_keys(keys, 8)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  local token = need_uint(take(c), 'fencing token')
  local artifact_raw = take(c)
  finish(c)
  local art = decode_doc(artifact_raw)
  if art == nil or type(art.object_key) ~= 'string' or art.object_key == ''
      or string.find(art.object_key, '..', 1, true) or type(art.cut) ~= 'string' then
    bad('artifact descriptor')
  end
  meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:jobs', keys[3], 'hash')
  expect_type('snap:jobs:q', keys[4], 'zset')
  expect_type('snap:art', keys[5], 'hash')
  expect_type('snap:art:att', keys[6], 'hash')
  expect_type('snap:policy', keys[7], 'hash')
  expect_type('snap:cleanup:q', keys[8], 'zset')
  local now = now_ms()
  local job = snap_job_load(keys[3], id)
  snap_job_require_held(job, owner, token, now)
  if job.state ~= 'running' then
    throw('SNAP_NOT_HELD')
  end
  local cat = snap_cat_load(keys[2], id)
  if cat.lifecycle ~= 'creating' or art.cut ~= cat.cut then
    throw('SNAPSHOT_STATE', cat.lifecycle)
  end
  -- Only the slot's own generation, while still enabled, may move the marker: a
  -- snapshot scheduled before a policy change must not mark the new policy.
  local advance_due = nil
  if cat.due_ms ~= nil and redis.call('HGET', keys[7], 'enabled') == '1'
      and uint(redis.call('HGET', keys[7], 'generation') or nil)
        == need_uint(cat.policy_generation, 'policy generation') then
    advance_due = need_uint(cat.due_ms, 'policy slot due')
  end
  return nil, function()
    redis.call('HSET', keys[5], id, artifact_raw)
    redis.call('HDEL', keys[6], id)
    cat.lifecycle = 'ready'
    cat.ready_ms = num(now)
    if cat.retention_secs ~= nil then
      cat.expires_ms = num(now + need_uint(cat.retention_secs, 'snapshot retention') * 1000)
      redis.call('ZADD', keys[8], cat.expires_ms, id)
    end
    snap_put(keys[2], id, cat)
    job.state = 'completed'
    job.expires_ms = num(now)
    job.next_retry_ms = nil
    snap_put(keys[3], id, job)
    snap_queue_drop(keys[4], id)
    if advance_due ~= nil then
      local latest = uint(redis.call('HGET', keys[7], 'latest_completed_ms') or nil)
      if latest == nil or advance_due > latest then
        redis.call('HSET', keys[7], 'latest_completed_ms', num(advance_due))
      end
    end
    return { 'ok' }
  end
end

-- sfs_put_snapshot_proofs (4 KEYS: meta, snap:cat, snap:jobs, snap:proofs:<id>;
-- ARGV: snapshot_id, owner, token, count, then count x (object_id, offset,
-- length, sha256_hex)). Writes only under the held creation lease.
local function snap_proofs_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  local token = need_uint(take(c), 'fencing token')
  local count = need_uint(take(c), 'proof count')
  if count > SNAP_MAX_PROOFS then
    bad('proof count')
  end
  local rows = {}
  for i = 1, count do
    local object_id = need_id(take(c), 'proof object id')
    local offset = need_uint(take(c), 'proof offset')
    local length = need_uint(take(c), 'proof length')
    local sha = take(c)
    if length == 0 or #sha ~= 64 or not string.match(sha, '^%x+$') then
      bad('proof digest')
    end
    rows[i] = { field = object_id .. ':' .. num(offset), doc = cjson.encode({ len = num(length), sha256 = sha }) }
  end
  finish(c)
  if keys[4] ~= key_base(keys[2], 'snap:cat') .. 'snap:proofs:' .. id then
    bad('proof key name')
  end
  meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:jobs', keys[3], 'hash')
  expect_type('snap:proofs', keys[4], 'hash')
  local now = now_ms()
  local job = snap_job_load(keys[3], id)
  snap_job_require_held(job, owner, token, now)
  snap_cat_load(keys[2], id)
  return nil, function()
    for _, row in ipairs(rows) do
      redis.call('HSET', keys[4], row.field, row.doc)
    end
    return { 'ok', num(count) }
  end
end

-- Enters deleting from creating, ready, or failed. Mutates cat and job in memory;
-- the caller writes them. The job fence is bumped so a stale creator is refused.
local function snap_mark_deleting(cat, job, now)
  local old_token = need_uint(job.token, 'snapshot job token')
  if old_token + 1 > FENCED_LEASE_MAX_TOKEN then
    throw('SNAP_TOKEN_EXHAUSTED')
  end
  cat.lifecycle = 'deleting'
  job.state = 'failed'
  job.failure_code = 'snapshot_deleted'
  job.failure_msg = 'snapshot deletion requested'
  job.next_retry_ms = nil
  job.token = num(old_token + 1)
  local lease = snap_job_lease(job)
  if lease == nil or lease.expires <= now then
    job.owner = ''
    job.expires_ms = num(now)
  end
end

-- sfs_snap_delete (6 KEYS: meta, snap:cat, snap:jobs, snap:jobs:q, snap:cleanup:q,
-- proto; ARGV: snapshot_id, maintain_caps_count, caps...). The SFS-1016 maintenance
-- fence runs first, as in PostgreSQL request_snapshot_delete_in_transaction; like the
-- cleanup claim it reads the epoch in-script. Enters deleting and cancels creation
-- under a fencing bump, then queues the snapshot for cleanup at the server request
-- instant. The cut and source rows stay until sfs_snap_cleanup_finalize removes them.
local function snap_delete_validate(keys, args)
  need_keys(keys, 6)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local caps = take_caps(c)
  finish(c)
  local mv = meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:jobs', keys[3], 'hash')
  expect_type('snap:jobs:q', keys[4], 'zset')
  expect_type('snap:cleanup:q', keys[5], 'zset')
  expect_type('maintenance proto', keys[6], 'hash')
  maintenance_fence(mv, keys[6], nil, caps)
  local cat = snap_cat_load(keys[2], id)
  if cat.lifecycle == 'deleting' or cat.lifecycle == 'deleted' then
    return { 'ok' }, nil
  end
  if cat.lifecycle ~= 'creating' and cat.lifecycle ~= 'ready' and cat.lifecycle ~= 'failed' then
    throw('SNAPSHOT_STATE', cat.lifecycle)
  end
  local now = now_ms()
  local job = snap_job_load(keys[3], id)
  snap_mark_deleting(cat, job, now)
  return nil, function()
    snap_put(keys[2], id, cat)
    snap_put(keys[3], id, job)
    snap_queue_drop(keys[4], id)
    redis.call('ZADD', keys[5], num(now), id)
    return { 'ok' }
  end
end

-- sfs_snap_catalog_read (read-only; 4 KEYS: meta, snap:cat, snap:jobs, snap:art;
-- ARGV: snapshot_id). One consistent projection; replies {'ok', cat, job, art}
-- with '' for an absent job or artifact.
local function snap_read_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  finish(c)
  meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:jobs', keys[3], 'hash')
  expect_type('snap:art', keys[4], 'hash')
  local cat_raw = redis.call('HGET', keys[2], id)
  if cat_raw == false then
    throw('SNAPSHOT_NOT_FOUND')
  end
  return { 'ok', cat_raw, redis.call('HGET', keys[3], id) or '', redis.call('HGET', keys[4], id) or '' }, nil
end

-- sfs_snap_catalog_page (read-only; 4 KEYS as above; ARGV: cursor, count <= 256).
-- Bounded HSCAN over snap:cat. Replies {'ok', next_cursor, then four items per
-- snapshot: id, cat, job, art}.
local function snap_page_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local cur = take(c)
  local count = need_uint(take(c), 'page count')
  finish(c)
  if not string.match(cur, '^%d+$') or count < 1 or count > SNAP_MAX_PAGE then
    bad('catalog page')
  end
  meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:jobs', keys[3], 'hash')
  expect_type('snap:art', keys[4], 'hash')
  local scan = redis.call('HSCAN', keys[2], cur, 'COUNT', count)
  local reply = { 'ok', scan[1] }
  local fields = scan[2]
  for i = 1, #fields, 2 do
    local id = fields[i]
    reply[#reply + 1] = id
    reply[#reply + 1] = fields[i + 1]
    reply[#reply + 1] = redis.call('HGET', keys[3], id) or ''
    reply[#reply + 1] = redis.call('HGET', keys[4], id) or ''
  end
  return reply, nil
end

redis.register_function{
  function_name = 'sfs_snap_capture_cut',
  callback = guarded(snap_capture_validate),
}
redis.register_function{
  function_name = 'sfs_snap_job_claim',
  callback = guarded(snap_claim_validate),
}
redis.register_function{
  function_name = 'sfs_snap_job_renew',
  callback = guarded(snap_renew_validate),
}
redis.register_function{
  function_name = 'sfs_snap_job_release',
  callback = guarded(snap_release_validate),
}
redis.register_function{
  function_name = 'sfs_snap_job_retry_wait',
  callback = guarded(snap_retry_validate),
}
redis.register_function{
  function_name = 'sfs_snap_job_fail',
  callback = guarded(snap_fail_validate),
}
redis.register_function{
  function_name = 'sfs_snap_job_publish_ready',
  callback = guarded(snap_publish_validate),
}
redis.register_function{
  function_name = 'sfs_put_snapshot_proofs',
  callback = guarded(snap_proofs_validate),
}
redis.register_function{
  function_name = 'sfs_snap_delete',
  callback = guarded(snap_delete_validate),
}
redis.register_function{
  function_name = 'sfs_snap_catalog_read',
  callback = guarded(snap_read_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_snap_catalog_page',
  callback = guarded(snap_page_validate),
  flags = { 'no-writes' },
}

-- ===== SFS-1047 WU6: snapshot cleanup, mount leases, and policies =====
-- Installed inside sfs_snap_install, so the locals stay under the 200-local limit.
--
--   snap:cleanup       one volume-wide fenced lease (owner, fencing_token,
--                      expires_at_ms) plus snapshot_id (the claimed snapshot) and
--                      epoch (the SFS-1016 publication epoch observed at claim).
--   snap:cleanup:q     ZSET snapshot id -> the instant it becomes claimable: the
--                      delete request time, or the retention expiry of a Ready row.
--   snap:cleanup:lease_exp  ZSET; the member is the claimed snapshot id while the
--                      cleanup lease is live. Claim, renew, release and finalize
--                      maintain it in the same script (protocol section 4.7.5).
--   snap:mounts        HASH "<lease_id>" -> mount JSON {snapshot_id, owner,
--                      cache_uuid, cache_sha256, token, expires_ms}, plus "seq", the
--                      last lease_id issued. A mount's fencing token is its lease_id.
--   snap:mounts:exp    ZSET member "<lease_id>", score expires_ms (server TIME).
--   snap:policy        HASH: generation, daily_at, timezone, retention_secs, enabled,
--                      latest_completed_ms, and the evaluator lease fields.
--   snap:policy:slots  HASH "<generation>:<local_date>:<daily_at>" -> slot JSON.
--
-- Slot decisions come from the shared Rust policy module. This script only checks
-- the generation and the evaluator lease, then writes each slot once (idempotent).

local SNAP_MAX_LIVE_MOUNTS = 256
local SNAP_MOUNT_PRUNE = 64
local SNAP_CLEANUP_SCAN = 64
-- Candidates examined per claim across pages (bounded; skipped ones are rescored).
local SNAP_CLEANUP_MAX_SCAN = 256
-- Minimum delay before a skipped (mounted or creating) candidate is retried.
local SNAP_CLEANUP_RETRY_MS = 1000

local function snap_mount_load(key, mid)
  local raw = redis.call('HGET', key, mid)
  if raw == false then
    return nil
  end
  local doc = decode_doc(raw)
  if doc == nil then
    throw('SNAPSHOT_CORRUPT', 'snap:mounts')
  end
  return doc
end

-- Live mount ids, bounded. Fails closed past the bound rather than scanning.
local function snap_mount_live_ids(exp_key, now)
  local ids = redis.call('ZRANGEBYSCORE', exp_key, '(' .. num(now), '+inf', 'LIMIT', 0, SNAP_MAX_LIVE_MOUNTS + 1)
  if #ids > SNAP_MAX_LIVE_MOUNTS then
    throw('SNAP_MOUNT_LIMIT')
  end
  return ids
end

-- Latest expiry (ms) of a live mount lease that names snapshot id, or nil when none
-- does. A live index member without its record is corruption and refuses.
local function snap_mount_until(mounts_key, exp_key, id, now)
  local latest = nil
  for _, mid in ipairs(snap_mount_live_ids(exp_key, now)) do
    local rec = snap_mount_load(mounts_key, mid)
    if rec == nil then
      throw('SNAP_MOUNT_CORRUPT')
    end
    if rec.snapshot_id == id then
      local expires = need_uint(rec.expires_ms, 'mount expiry')
      if latest == nil or expires > latest then
        latest = expires
      end
    end
  end
  return latest
end

-- A creation lease is live while the job's fenced lease has not expired.
local function snap_creation_live(job, now)
  local lease = snap_job_lease(job)
  return lease ~= nil and lease.expires > now
end

-- The cleanup lease must be live, held by (owner, token), and name snapshot id.
local function snap_cleanup_require(key, id, owner, token, now)
  fenced_lease_require_live(key, owner, token, now)
  if redis.call('HGET', key, 'snapshot_id') ~= id then
    throw('FENCED_LEASE_NOT_HELD')
  end
end

-- The publication epoch recorded at claim. A later change refuses renew and finalize.
local function snap_cleanup_epoch(key)
  local stored = uint(redis.call('HGET', key, 'epoch') or nil)
  if stored == nil then
    throw('FENCED_LEASE_CORRUPT')
  end
  return stored
end

-- sfs_snap_cleanup_claim (10 KEYS: meta, proto, snap:cleanup, snap:cleanup:q,
-- snap:cleanup:lease_exp, snap:cat, snap:jobs, snap:jobs:q, snap:mounts,
-- snap:mounts:exp; ARGV: owner, ttl_ms, maintain_caps_count, caps...).
-- Replies {'ok', snapshot_id, token, expires_ms, epoch} or {'none'}. Expired Ready
-- rows enter deleting in the same script. A candidate with a live mount or a live
-- creation lease is skipped, not dropped: its queue score moves to the blocker's
-- expiry (at least 1 s ahead), so the scan of later claims reaches other candidates.
local function snap_cleanup_claim_validate(keys, args)
  need_keys(keys, 10)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local ttl = need_uint(take(c), 'ttl_ms')
  fenced_lease_check_ttl(ttl)
  local caps = take_caps(c)
  finish(c)
  local mv = meta_view(keys[1])
  expect_type('maintenance proto', keys[2], 'hash')
  expect_type('snap:cleanup', keys[3], 'hash')
  expect_type('snap:cleanup:q', keys[4], 'zset')
  expect_type('snap:cleanup:lease_exp', keys[5], 'zset')
  expect_type('snap:cat', keys[6], 'hash')
  expect_type('snap:jobs', keys[7], 'hash')
  expect_type('snap:jobs:q', keys[8], 'zset')
  expect_type('snap:mounts', keys[9], 'hash')
  expect_type('snap:mounts:exp', keys[10], 'zset')
  local now = now_ms()
  local epoch = maintenance_fence(mv, keys[2], nil, caps)
  local lease = fenced_lease_read(keys[3])
  if fenced_lease_is_live(lease, now) then
    return { 'none' }, nil
  end
  local token, expires = fenced_lease_grant(lease, owner, ttl, now)
  if token == nil then
    return { 'none' }, nil
  end
  local converts = {}
  local drops = {}
  local reschedule = {}
  local grant = nil
  -- Pages by offset: nothing is written until the apply phase, so skipped members keep
  -- their positions and the next page continues after them.
  local offset = 0
  while grant == nil and offset < SNAP_CLEANUP_MAX_SCAN do
    local page = redis.call('ZRANGEBYSCORE', keys[4], '-inf', num(now), 'LIMIT', offset, SNAP_CLEANUP_SCAN)
    if #page == 0 then
      break
    end
    offset = offset + #page
    for _, id in ipairs(page) do
      local cat = snap_cat_load(keys[6], id)
      local job = snap_job_load(keys[7], id)
      local expired = cat.lifecycle == 'ready' and cat.expires_ms ~= nil
          and need_uint(cat.expires_ms, 'snapshot expiry') <= now
      if cat.lifecycle ~= 'deleting' and not expired then
        drops[#drops + 1] = id
      else
        if expired then
          snap_mark_deleting(cat, job, now)
          converts[#converts + 1] = { id = id, cat = cat, job = job }
        end
        local mount_until = snap_mount_until(keys[9], keys[10], id, now)
        local lease = snap_job_lease(job)
        local creation_until = nil
        if lease ~= nil and lease.expires > now then
          creation_until = lease.expires
        end
        if mount_until == nil and creation_until == nil then
          grant = id
          break
        end
        -- Blocked: move it past now (at least SNAP_CLEANUP_RETRY_MS, or to the blocker's
        -- expiry) so the head of the queue does not stall later claims. Apply phase only.
        local at = math.max(now + SNAP_CLEANUP_RETRY_MS, mount_until or 0, creation_until or 0)
        reschedule[#reschedule + 1] = { id = id, at = at }
      end
    end
  end
  return nil, function()
    for _, cv in ipairs(converts) do
      snap_put(keys[6], cv.id, cv.cat)
      snap_put(keys[7], cv.id, cv.job)
      snap_queue_drop(keys[8], cv.id)
    end
    for _, id in ipairs(drops) do
      redis.call('ZREM', keys[4], id)
    end
    for _, r in ipairs(reschedule) do
      redis.call('ZADD', keys[4], num(r.at), r.id)
    end
    if grant == nil then
      return { 'none' }
    end
    local prev = redis.call('HGET', keys[3], 'snapshot_id')
    if prev ~= false then
      redis.call('ZREM', keys[5], prev)
    end
    fenced_lease_write(keys[3], owner, token, expires)
    redis.call('HSET', keys[3], 'snapshot_id', grant, 'epoch', num(epoch))
    redis.call('ZADD', keys[5], num(expires), grant)
    return { 'ok', grant, num(token), num(expires), num(epoch) }
  end
end

-- sfs_snap_cleanup_renew (4 KEYS: meta, proto, snap:cleanup, snap:cleanup:lease_exp;
-- ARGV: snapshot_id, owner, token, ttl_ms, maintain_caps_count, caps...).
local function snap_cleanup_renew_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local token = need_uint(take(c), 'fencing token')
  local ttl = need_uint(take(c), 'ttl_ms')
  fenced_lease_check_ttl(ttl)
  local caps = take_caps(c)
  finish(c)
  local mv = meta_view(keys[1])
  expect_type('maintenance proto', keys[2], 'hash')
  expect_type('snap:cleanup', keys[3], 'hash')
  expect_type('snap:cleanup:lease_exp', keys[4], 'zset')
  local now = now_ms()
  snap_cleanup_require(keys[3], id, owner, token, now)
  maintenance_fence(mv, keys[2], snap_cleanup_epoch(keys[3]), caps)
  local expires = now + ttl
  return nil, function()
    fenced_lease_write(keys[3], owner, token, expires)
    redis.call('ZADD', keys[4], num(expires), id)
    return { 'ok', num(expires) }
  end
end

-- sfs_snap_cleanup_release (2 KEYS: snap:cleanup, snap:cleanup:lease_exp; ARGV:
-- snapshot_id, owner, token). The queue entry stays, so cleanup can be retried.
local function snap_cleanup_release_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local token = need_uint(take(c), 'fencing token')
  finish(c)
  expect_type('snap:cleanup', keys[1], 'hash')
  expect_type('snap:cleanup:lease_exp', keys[2], 'zset')
  local now = now_ms()
  snap_cleanup_require(keys[1], id, owner, token, now)
  return nil, function()
    fenced_lease_release_apply(keys[1], now)
    redis.call('ZREM', keys[2], id)
    return { 'ok' }
  end
end

-- sfs_snap_cleanup_finalize (16 KEYS: meta, proto, snap:cleanup, snap:cleanup:q,
-- snap:cleanup:lease_exp, snap:cat, snap:jobs, snap:mounts, snap:mounts:exp,
-- snap:cuts, snap:src, snap:src_floor, snap:art, snap:art:att, chk:readers,
-- snap:proofs:<id>; ARGV: snapshot_id, owner, token, maintain_caps_count, caps...).
-- Moves deleting -> deleted only while no live mount or creation lease exists. It
-- removes the cut, the retention floor, the source pin, source, artifact, attempt and
-- proof rows, and the queue entry, and releases the cleanup lease. A refusal writes
-- nothing, so a cut stays in snap:cuts until this step.
local function snap_cleanup_finalize_validate(keys, args)
  need_keys(keys, 16)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local token = need_uint(take(c), 'fencing token')
  local caps = take_caps(c)
  finish(c)
  local mv = meta_view(keys[1])
  expect_type('maintenance proto', keys[2], 'hash')
  expect_type('snap:cleanup', keys[3], 'hash')
  expect_type('snap:cleanup:q', keys[4], 'zset')
  expect_type('snap:cleanup:lease_exp', keys[5], 'zset')
  expect_type('snap:cat', keys[6], 'hash')
  expect_type('snap:jobs', keys[7], 'hash')
  expect_type('snap:mounts', keys[8], 'hash')
  expect_type('snap:mounts:exp', keys[9], 'zset')
  expect_type('snap:cuts', keys[10], 'zset')
  expect_type('snap:src', keys[11], 'hash')
  expect_type('snap:src_floor', keys[12], 'zset')
  expect_type('snap:art', keys[13], 'hash')
  expect_type('snap:art:att', keys[14], 'hash')
  expect_type('chk:readers', keys[15], 'zset')
  -- The proof key is UNLINKed below, so it must be this snapshot's own proof hash.
  if keys[16] ~= key_base(keys[6], 'snap:cat') .. 'snap:proofs:' .. id then
    bad('proof key name')
  end
  local now = now_ms()
  snap_cleanup_require(keys[3], id, owner, token, now)
  maintenance_fence(mv, keys[2], snap_cleanup_epoch(keys[3]), caps)
  local cat = snap_cat_load(keys[6], id)
  if cat.lifecycle == 'deleted' then
    return { 'ok' }, function()
      fenced_lease_release_apply(keys[3], now)
      redis.call('ZREM', keys[5], id)
      return { 'ok' }
    end
  end
  if cat.lifecycle ~= 'deleting' then
    throw('SNAPSHOT_STATE', cat.lifecycle)
  end
  if snap_mount_until(keys[8], keys[9], id, now) ~= nil then
    throw('SNAP_MOUNTED')
  end
  local job = snap_job_load(keys[7], id)
  if snap_creation_live(job, now) then
    throw('SNAP_CREATING')
  end
  local src = snap_get(keys[11], id, 'snap:src')
  return { 'ok' }, function()
    cat.lifecycle = 'deleted'
    snap_put(keys[6], id, cat)
    redis.call('ZREM', keys[10], id)
    redis.call('ZREM', keys[12], id)
    if src ~= nil then
      redis.call('ZREM', keys[15], num(need_uint(src.gen, 'source generation')) .. ':snap:' .. id)
      redis.call('HDEL', keys[11], id)
    end
    redis.call('HDEL', keys[13], id)
    redis.call('HDEL', keys[14], id)
    redis.call('UNLINK', keys[16])
    redis.call('ZREM', keys[4], id)
    redis.call('ZREM', keys[5], id)
    fenced_lease_release_apply(keys[3], now)
    return { 'ok' }
  end
end

-- sfs_snap_mount_acquire (4 KEYS: meta, snap:cat, snap:mounts, snap:mounts:exp;
-- ARGV: snapshot_id, owner, cache_uuid, cache_sha256_hex, ttl_ms). Admits only a Ready,
-- unexpired snapshot. The mount's lease_id is its fencing token. Expired mounts are
-- pruned in a bounded batch.
local function snap_mount_acquire_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local uuid = take(c)
  if #uuid == 0 or #uuid > 200 then
    bad('cache volume uuid')
  end
  local sha = take(c)
  if #sha ~= 64 or not string.match(sha, '^%x+$') then
    bad('cache sha256')
  end
  local ttl = need_uint(take(c), 'ttl_ms')
  fenced_lease_check_ttl(ttl)
  finish(c)
  meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:mounts', keys[3], 'hash')
  expect_type('snap:mounts:exp', keys[4], 'zset')
  local now = now_ms()
  local cat = snap_cat_load(keys[2], id)
  if cat.lifecycle ~= 'ready' or (cat.expires_ms ~= nil and need_uint(cat.expires_ms, 'snapshot expiry') <= now) then
    throw('SNAP_NOT_READY')
  end
  if redis.call('ZCOUNT', keys[4], '(' .. num(now), '+inf') >= SNAP_MAX_LIVE_MOUNTS then
    throw('SNAP_MOUNT_LIMIT')
  end
  local seq_raw = redis.call('HGET', keys[3], 'seq')
  local seq = 0
  if seq_raw ~= false then
    seq = need_uint(seq_raw, 'mount sequence')
  end
  if seq + 1 > FENCED_LEASE_MAX_TOKEN then
    throw('SNAP_TOKEN_EXHAUSTED')
  end
  local lease_id = seq + 1
  local expires = now + ttl
  local expired = redis.call('ZRANGEBYSCORE', keys[4], '-inf', num(now), 'LIMIT', 0, SNAP_MOUNT_PRUNE)
  local rec = {
    snapshot_id = id, owner = owner, cache_uuid = uuid, cache_sha256 = sha,
    token = num(lease_id), expires_ms = num(expires),
  }
  return nil, function()
    for _, mid in ipairs(expired) do
      redis.call('HDEL', keys[3], mid)
      redis.call('ZREM', keys[4], mid)
    end
    redis.call('HSET', keys[3], 'seq', num(lease_id), num(lease_id), cjson.encode(rec))
    redis.call('ZADD', keys[4], num(expires), num(lease_id))
    return { 'ok', num(lease_id), num(now), num(expires) }
  end
end

-- The mount record must match the complete identity and its token, and be live
-- unless the caller is releasing (renew passes need_live = true).
local function snap_mount_held(mounts_key, mid, owner, uuid, sha, token, now, need_live)
  local rec = snap_mount_load(mounts_key, mid)
  if rec == nil or rec.owner ~= owner or rec.cache_uuid ~= uuid
      or rec.cache_sha256 ~= sha or uint(rec.token) ~= token then
    throw('SNAP_NOT_HELD')
  end
  if need_live and need_uint(rec.expires_ms, 'mount expiry') <= now then
    throw('SNAP_NOT_HELD')
  end
  return rec
end

-- sfs_snap_mount_renew (5 KEYS: meta, snap:cat, snap:mounts, snap:mounts:exp,
-- snap:cleanup; ARGV: lease_id, owner, cache_uuid, cache_sha256_hex, token, ttl_ms).
-- Refuses once cleanup has claimed the snapshot.
local function snap_mount_renew_validate(keys, args)
  need_keys(keys, 5)
  local c = cursor(args)
  local mid = take(c)
  need_uint(mid, 'lease id')
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local uuid = take(c)
  local sha = take(c)
  local token = need_uint(take(c), 'fencing token')
  local ttl = need_uint(take(c), 'ttl_ms')
  fenced_lease_check_ttl(ttl)
  finish(c)
  meta_view(keys[1])
  expect_type('snap:cat', keys[2], 'hash')
  expect_type('snap:mounts', keys[3], 'hash')
  expect_type('snap:mounts:exp', keys[4], 'zset')
  expect_type('snap:cleanup', keys[5], 'hash')
  local now = now_ms()
  local rec = snap_mount_held(keys[3], mid, owner, uuid, sha, token, now, true)
  local cat = snap_cat_load(keys[2], rec.snapshot_id)
  if cat.lifecycle ~= 'ready' and cat.lifecycle ~= 'deleting' then
    throw('SNAP_NOT_HELD')
  end
  local cleanup = fenced_lease_read(keys[5])
  if fenced_lease_is_live(cleanup, now) and redis.call('HGET', keys[5], 'snapshot_id') == rec.snapshot_id then
    throw('SNAP_NOT_HELD')
  end
  local expires = now + ttl
  rec.expires_ms = num(expires)
  return nil, function()
    redis.call('HSET', keys[3], mid, cjson.encode(rec))
    redis.call('ZADD', keys[4], num(expires), mid)
    return { 'ok', num(now), num(expires) }
  end
end

-- sfs_snap_mount_release (4 KEYS: snap:mounts, snap:mounts:exp, snap:cleanup:q,
-- snap:cat; ARGV: lease_id, owner, cache_uuid, cache_sha256_hex, token). Releasing an
-- expired lease is allowed; a released or pruned one is not held. A release of a
-- deleting snapshot's last-blocking mount makes it claimable now: a skipped cleanup
-- candidate was rescored past now by the claim, so this moves it back. A ready
-- snapshot's retention score is left alone (it is not a deleting candidate).
local function snap_mount_release_validate(keys, args)
  need_keys(keys, 4)
  local c = cursor(args)
  local mid = take(c)
  need_uint(mid, 'lease id')
  local owner = take(c)
  local uuid = take(c)
  local sha = take(c)
  local token = need_uint(take(c), 'fencing token')
  finish(c)
  expect_type('snap:mounts', keys[1], 'hash')
  expect_type('snap:mounts:exp', keys[2], 'zset')
  expect_type('snap:cleanup:q', keys[3], 'zset')
  expect_type('snap:cat', keys[4], 'hash')
  local now = now_ms()
  local rec = snap_mount_held(keys[1], mid, owner, uuid, sha, token, now, false)
  local cat = snap_cat_load(keys[4], rec.snapshot_id)
  return nil, function()
    redis.call('HDEL', keys[1], mid)
    redis.call('ZREM', keys[2], mid)
    if cat.lifecycle == 'deleting' then
      redis.call('ZADD', keys[3], 'XX', num(now), rec.snapshot_id)
    end
    return { 'ok' }
  end
end

-- sfs_snap_mount_active (read-only in effect; 2 KEYS: snap:mounts, snap:mounts:exp;
-- ARGV: snapshot_id, cache_uuid, cache_sha256_hex). Replies {'ok', '1' | '0'}.
local function snap_mount_active_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local id = snap_id(take(c), 'snapshot id')
  local uuid = take(c)
  local sha = take(c)
  finish(c)
  expect_type('snap:mounts', keys[1], 'hash')
  expect_type('snap:mounts:exp', keys[2], 'zset')
  local now = now_ms()
  for _, mid in ipairs(snap_mount_live_ids(keys[2], now)) do
    local rec = snap_mount_load(keys[1], mid)
    if rec == nil then
      throw('SNAP_MOUNT_CORRUPT')
    end
    if rec.snapshot_id == id and rec.cache_uuid == uuid and rec.cache_sha256 == sha then
      return { 'ok', '1' }, nil
    end
  end
  return { 'ok', '0' }, nil
end

-- sfs_snap_policy_set (2 KEYS: meta, snap:policy; ARGV: expected_generation or '',
-- daily_at 'HH:MM:SS', timezone, retention_secs). A generation CAS: when expected is
-- given it must equal the stored generation. Clears the completed-slot marker.
local function snap_policy_set_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local expected_raw = take(c)
  local daily = take(c)
  local tz = take(c)
  local retention = need_uint(take(c), 'retention_secs')
  finish(c)
  meta_view(keys[1])
  expect_type('snap:policy', keys[2], 'hash')
  if not string.match(daily, '^%d%d:%d%d:%d%d$') or #tz == 0 or #tz > 64 or retention < 1 then
    bad('policy')
  end
  local current = uint(redis.call('HGET', keys[2], 'generation') or nil)
  local expected = nil
  if expected_raw ~= '' then
    expected = need_uint(expected_raw, 'expected generation')
  end
  if expected ~= nil and current ~= expected then
    throw('SNAP_POLICY_STALE')
  end
  local gen = (current or 0) + 1
  if gen >= COUNTER_LIMIT then
    bad('policy generation')
  end
  return nil, function()
    redis.call('HSET', keys[2], 'generation', num(gen), 'daily_at', daily, 'timezone', tz,
      'retention_secs', num(retention), 'enabled', '1')
    redis.call('HDEL', keys[2], 'latest_completed_ms')
    return { 'ok', num(gen) }
  end
end

-- sfs_snap_policy_load (read-only; 2 KEYS: meta, snap:policy). Replies {'ok', enabled,
-- generation, daily_at, timezone, retention_secs, latest_completed_ms}, '' when absent.
local function snap_policy_load_validate(keys, args)
  need_keys(keys, 2)
  finish(cursor(args))
  meta_view(keys[1])
  expect_type('snap:policy', keys[2], 'hash')
  local function get(field)
    return redis.call('HGET', keys[2], field) or ''
  end
  return { 'ok', get('enabled'), get('generation'), get('daily_at'), get('timezone'),
    get('retention_secs'), get('latest_completed_ms') }, nil
end

-- sfs_snap_policy_cancel (2 KEYS; ARGV: expected_generation). Disables the active policy
-- only while its generation still matches.
local function snap_policy_cancel_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local expected = need_uint(take(c), 'expected generation')
  finish(c)
  meta_view(keys[1])
  expect_type('snap:policy', keys[2], 'hash')
  local current = uint(redis.call('HGET', keys[2], 'generation') or nil)
  if current ~= expected or redis.call('HGET', keys[2], 'enabled') ~= '1' then
    throw('SNAP_POLICY_STALE')
  end
  return nil, function()
    redis.call('HSET', keys[2], 'enabled', '0')
    return { 'ok' }
  end
end

-- sfs_snap_policy_claim / renew / release (2 KEYS: meta, snap:policy). The evaluator
-- lease is the shared fenced lease over the policy hash (SFS-1045 WU2 helpers).
local function snap_policy_claim_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local ttl = need_uint(take(c), 'ttl_ms')
  fenced_lease_check_ttl(ttl)
  finish(c)
  meta_view(keys[1])
  expect_type('snap:policy', keys[2], 'hash')
  local now = now_ms()
  local token, expires = fenced_lease_acquire_validate(keys[2], owner, ttl, now)
  if token == nil then
    throw('SNAP_LEASE_BUSY')
  end
  return nil, function()
    fenced_lease_write(keys[2], owner, token, expires)
    return { 'ok', num(token), num(expires) }
  end
end

local function snap_policy_renew_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local token = need_uint(take(c), 'fencing token')
  local ttl = need_uint(take(c), 'ttl_ms')
  fenced_lease_check_ttl(ttl)
  finish(c)
  meta_view(keys[1])
  expect_type('snap:policy', keys[2], 'hash')
  local now = now_ms()
  fenced_lease_require_live(keys[2], owner, token, now)
  local expires = now + ttl
  return nil, function()
    fenced_lease_write(keys[2], owner, token, expires)
    return { 'ok', num(expires) }
  end
end

local function snap_policy_release_validate(keys, args)
  need_keys(keys, 2)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local token = need_uint(take(c), 'fencing token')
  finish(c)
  meta_view(keys[1])
  expect_type('snap:policy', keys[2], 'hash')
  local now = now_ms()
  if not fenced_lease_release_validate(keys[2], owner, token, now) then
    throw('FENCED_LEASE_NOT_HELD')
  end
  return nil, function()
    fenced_lease_release_apply(keys[2], now)
    return { 'ok' }
  end
end

-- sfs_snap_policy_evaluate (11 KEYS: meta, chk:index, chk:readers, snap:cat, snap:cuts,
-- snap:src, snap:src_floor, snap:jobs, snap:jobs:q, snap:policy, snap:policy:slots;
-- ARGV: owner, token, generation, slot_field, kind ('due' | 'skipped'), due_ms or '',
-- candidate_snapshot_id or '', retention_secs). Requires the evaluator lease and the
-- expected generation. A slot already present is followed without writes. A new due
-- slot captures the cut and records the slot in the same script. Replies {'created', id},
-- {'followed', id}, {'skipped'}, or {'none'} (a skipped slot that already exists).
local function snap_policy_evaluate_validate(keys, args)
  need_keys(keys, 11)
  local c = cursor(args)
  local owner = take(c)
  fenced_lease_check_owner(owner)
  local token = need_uint(take(c), 'fencing token')
  local gen = need_uint(take(c), 'policy generation')
  local slot = take(c)
  local kind = take(c)
  local due_raw = take(c)
  local cand = take(c)
  local retention = need_uint(take(c), 'retention_secs')
  finish(c)
  if kind ~= 'due' and kind ~= 'skipped' then
    bad('slot kind')
  end
  if #slot > 96 or string.sub(slot, 1, #num(gen) + 1) ~= num(gen) .. ':' then
    bad('slot key')
  end
  local mv = meta_view(keys[1])
  expect_type('chk:index', keys[2], 'hash')
  expect_type('snap:policy', keys[10], 'hash')
  expect_type('snap:policy:slots', keys[11], 'hash')
  local now = now_ms()
  fenced_lease_require_live(keys[10], owner, token, now)
  if redis.call('HGET', keys[10], 'enabled') ~= '1' then
    throw('SNAP_POLICY_NONE')
  end
  if uint(redis.call('HGET', keys[10], 'generation') or nil) ~= gen then
    throw('SNAP_POLICY_STALE')
  end
  local existing = redis.call('HGET', keys[11], slot)
  if existing ~= false then
    local doc = decode_doc(existing)
    if doc == nil or type(doc.kind) ~= 'string' then
      throw('SNAPSHOT_CORRUPT', 'policy slot')
    end
    if doc.kind == 'skipped' then
      return { 'none' }, nil
    end
    if type(doc.snapshot_id) ~= 'string' then
      throw('SNAPSHOT_CORRUPT', 'policy slot')
    end
    return { 'followed', doc.snapshot_id }, nil
  end
  if kind == 'skipped' then
    return { 'skipped' }, function()
      redis.call('HSET', keys[11], slot, cjson.encode({ kind = 'skipped' }))
      return { 'skipped' }
    end
  end
  local due = need_uint(due_raw, 'due_ms')
  snap_id(cand, 'candidate snapshot id')
  local _, commit = snap_capture_plan(mv, {
    chk_index = keys[2], chk_readers = keys[3], cat = keys[4], cuts = keys[5],
    src = keys[6], src_floor = keys[7], jobs = keys[8], jobs_q = keys[9],
  }, cand, 'automatic', retention, due, gen)
  return nil, function()
    -- A duplicate capture (commit is nil) only links the slot to the existing snapshot.
    if commit ~= nil then
      commit()
    end
    redis.call('HSET', keys[11], slot, cjson.encode({ kind = 'due', due_ms = num(due), snapshot_id = cand }))
    return { 'created', cand }
  end
end

redis.register_function{
  function_name = 'sfs_snap_cleanup_claim',
  callback = guarded(snap_cleanup_claim_validate),
}
redis.register_function{
  function_name = 'sfs_snap_cleanup_renew',
  callback = guarded(snap_cleanup_renew_validate),
}
redis.register_function{
  function_name = 'sfs_snap_cleanup_release',
  callback = guarded(snap_cleanup_release_validate),
}
redis.register_function{
  function_name = 'sfs_snap_cleanup_finalize',
  callback = guarded(snap_cleanup_finalize_validate),
}
redis.register_function{
  function_name = 'sfs_snap_mount_acquire',
  callback = guarded(snap_mount_acquire_validate),
}
redis.register_function{
  function_name = 'sfs_snap_mount_renew',
  callback = guarded(snap_mount_renew_validate),
}
redis.register_function{
  function_name = 'sfs_snap_mount_release',
  callback = guarded(snap_mount_release_validate),
}
redis.register_function{
  function_name = 'sfs_snap_mount_active',
  callback = guarded(snap_mount_active_validate),
}
redis.register_function{
  function_name = 'sfs_snap_policy_set',
  callback = guarded(snap_policy_set_validate),
}
redis.register_function{
  function_name = 'sfs_snap_policy_load',
  callback = guarded(snap_policy_load_validate),
  flags = { 'no-writes' },
}
redis.register_function{
  function_name = 'sfs_snap_policy_cancel',
  callback = guarded(snap_policy_cancel_validate),
}
redis.register_function{
  function_name = 'sfs_snap_policy_claim',
  callback = guarded(snap_policy_claim_validate),
}
redis.register_function{
  function_name = 'sfs_snap_policy_renew',
  callback = guarded(snap_policy_renew_validate),
}
redis.register_function{
  function_name = 'sfs_snap_policy_release',
  callback = guarded(snap_policy_release_validate),
}
redis.register_function{
  function_name = 'sfs_snap_policy_evaluate',
  callback = guarded(snap_policy_evaluate_validate),
}

end

sfs_snap_install()
