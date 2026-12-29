-- Run the same validate/commit pairs as v1 without changing the installed
-- library checksum. The policy hash is shared with older writers, which
-- advance generation but do not know about activation_generation.
local function confirmed_set(keys, args)
  local override = table.remove(args)
  local cutoff = override == '' and now_ms() or need_uint(override, 'activation_ms')
  local _, commit = snap_policy_set_validate(keys, args)
  return nil, function()
    local reply = commit()
    redis.call('HSET', keys[2], 'activation_generation', reply[2], 'activation_ms', num(cutoff))
    return reply
  end
end

local function confirmed_evaluate(keys, args)
  local key = keys[10]
  local cutoff = uint(redis.call('HGET', key, 'activation_ms'))
  if not cutoff or redis.call('HGET', key, 'activation_generation') ~= args[3] then
    throw('SNAP_POLICY_STALE')
  end
  if args[5] == 'due' then
    local due = need_uint(args[6], 'due_ms')
    local latest = redis.call('HGET', key, 'latest_completed_ms')
    if due <= cutoff or (latest and due <= need_uint(latest, 'latest_completed_ms')) then
      throw('SNAP_POLICY_STALE')
    end
  end
  return snap_policy_evaluate_validate(keys, args)
end

if #KEYS == 10 or #KEYS == 12 then
  return guarded(function(keys, args)
    if #keys == 10 then return capture_with_roots(keys, args, snap_capture_validate, 3) end
    return capture_with_roots(keys, args, confirmed_evaluate, 8)
  end)(KEYS, ARGV)
end
if #KEYS == 2 then
  return guarded(confirmed_set)(KEYS, ARGV)
end
return guarded(confirmed_evaluate)(KEYS, ARGV)
