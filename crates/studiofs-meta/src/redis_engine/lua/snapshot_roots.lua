-- Only the EVAL copy of the frozen capture plan sees this writer. Both
-- documents are encoded by the same v1 writer as ordinary captures.
local pin
local put_v1 = snap_put
local function snap_put(key, id, doc)
  if pin and key == KEYS[4] then
    doc.root_volume, doc.root_revision, doc.root_proof = pin.uuid, pin.revision, pin.proof
  elseif pin and key == KEYS[6] then
    doc.root_manifest = pin.manifest
  end
  put_v1(key, id, doc)
end

local function capture_with_roots(keys, args, validate, argc)
  local state = table.remove(keys)
  if state ~= key_base(keys[1], 'meta') .. 'byos:v1' then bad('snapshot state key') end
  local ordinary = {}
  for i = 1, argc do ordinary[i] = args[i] end
  local reply, commit = validate(keys, ordinary)
  -- An existing id or policy slot never rebinds to the live stream.
  if not commit then return reply, nil end
  local uuid = redis.call('HGET', keys[1], 'uuid')
  local result = read_stream({keys[1], false, false, state}, {'read', uuid})
  if result[1] ~= 0 then throw('SNAPSHOT_CORRUPT', 'root state') end
  local head, raw = num(result[2]), result[3]
  if not raw and #args == argc then return reply, commit end
  local baseline = redis.call('HGET', keys[2], BASELINE_ENCODING)
  if #args == argc then
    return {'roots', uuid, head, raw, baseline}, nil
  end
  -- Compare the complete image, including checkpoint and tail, before
  -- committing any index, reader pin, policy slot, catalog or job change.
  if #args ~= argc + 7 or uuid ~= args[argc+1] or head ~= args[argc+2]
      or raw ~= args[argc+3] or baseline ~= args[argc+4] then
    throw('SNAPSHOT_CORRUPT', 'stale root capture')
  end
  pin = {uuid=uuid, revision=args[argc+5], proof=args[argc+6], manifest=args[argc+7]}
  if need_uint(pin.revision, 'revision') ~= tonumber(raw:sub(5,20))
      or #pin.proof ~= 64 or not pin.proof:match('^%x+$')
      or #pin.manifest == 0 or #pin.manifest > 5592408 then
    bad('snapshot roots')
  end
  return reply, commit
end
