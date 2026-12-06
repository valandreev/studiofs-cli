"""SFS-1040 atomicity probes: transactions, Lua semantics, fenced publication, script limits.

Requirements R1.1-R1.8 from the feasibility brief. Each server gets its own
containers (durable profile). Unsupported commands are recorded as
UNSUPPORTED with the server's error text; other server errors are FAIL.

Server dialects (see servers.ServerSpec capability flags):
- no Redis Streams (Garnet, EloqKV): the publication event log is a ZSET;
- no Lua TIME (EloqKV): scripts read the client wall clock from ARGV instead;
- ACL/channel probes need a server with ACLs; EloqKV native BEGIN/COMMIT probes
  run only where ``supports_acid_tx`` is set.
"""

from __future__ import annotations

import re
import secrets
import select
import threading
import time
import traceback
from typing import Any, Callable

from harness import wait_until  # noqa: F401  (kept for the documented harness API)
from resp import Conn, ConnectionClosed, RespError
from servers import ServerSpec

# Validate-all-then-write publication script. ARGV layout:
#   1 prefix, 2 expected format_version, 3 client write capability, 4 expected
#   publication_epoch, 5 session id, 6 fencing token, 7 receipt id,
#   8 object count N, N referenced objects, M event count, M binary payloads.
PUBLISH_LUA = r"""
local p = ARGV[1]
local fmt = ARGV[2]
local caps = tonumber(ARGV[3])
local epoch = ARGV[4]
local session = ARGV[5]
local token = ARGV[6]
local receipt = ARGV[7]
local nobj = tonumber(ARGV[8])
local idx = 9
local objs = {}
for i = 1, nobj do objs[i] = ARGV[idx]; idx = idx + 1 end
local nev = tonumber(ARGV[idx]); idx = idx + 1
local evs = {}
for i = 1, nev do evs[i] = ARGV[idx]; idx = idx + 1 end

if redis.call('GET', p .. 'format_version') ~= fmt then
  return redis.error_reply('FENCED format_version')
end
local wr = tonumber(redis.call('GET', p .. 'write_requirement') or '0')
if wr > caps then
  return redis.error_reply('FENCED write_requirement')
end
if redis.call('GET', p .. 'publication_epoch') ~= epoch then
  return redis.error_reply('FENCED publication_epoch')
end
local sk = p .. 'session:' .. session
if redis.call('HGET', sk, 'fencing_token') ~= token then
  return redis.error_reply('FENCED fencing_token')
end
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local lease = tonumber(redis.call('HGET', sk, 'lease_expiry_ms') or '0')
if not (lease > now_ms) then
  return redis.error_reply('FENCED lease_expired')
end
local rk = p .. 'receipts'
local stored = redis.call('HGET', rk, receipt)
if stored then
  return {'duplicate', tonumber(stored)}
end
for i = 1, nobj do
  if redis.call('SISMEMBER', p .. 'delete_pending', objs[i]) == 1 then
    return redis.error_reply('FENCED delete_pending')
  end
end
local version = redis.call('INCR', p .. 'head')
for i = 1, nev do
  redis.call('XADD', p .. 'events', version .. '-' .. i, 'p', evs[i])
end
redis.call('HSET', rk, receipt, version)
for i = 1, nobj do
  redis.call('SADD', p .. 'reachable', objs[i])
end
local wm = tonumber(redis.call('GET', p .. 'watermark') or '0')
if version > wm then wm = version end
redis.call('SET', p .. 'watermark', wm)
return {'ok', version}
"""

# KEYS[1] is a start marker written before the spin, so a probe can prove the
# script began before it judges a PING (see r17e). The write makes the script
# unkillable by SCRIPT KILL on Redis/Valkey; it still runs to its 8 s end.
BUSY_LUA = r"""
redis.call('SET', KEYS[1], 'started')
local dur = tonumber(ARGV[1])
local t0 = redis.call('TIME')
local start = tonumber(t0[1]) * 1000 + math.floor(tonumber(t0[2]) / 1000)
local n = 0
while true do
  local t = redis.call('TIME')
  local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
  if now - start >= dur then break end
  n = n + 1
end
return n
"""

# No-TIME dialect of BUSY_LUA: ARGV[1] is a pure-Lua iteration count (see _spin_units).
BUSY_SPIN_LUA = r"""
redis.call('SET', KEYS[1], 'started')
local n = 0
for i = 1, tonumber(ARGV[1]) do n = n + 1 end
return n
"""

# Full StudioFS publication (R1.5e). All keys of one volume are declared in KEYS
# with the hash tag {<volume-id>}. Validate everything first, write last.
#   KEYS: 1 format_version, 2 write_requirement, 3 publication_epoch,
#         4 session hash, 5 receipts hash, 6 delete_pending set, 7 head,
#         8 events stream, 9 reachable set, 10 watermark,
#         11 trash_authority hash, 12 trash_receipts hash, 13 acl hash,
#         14 volume_settings hash
#   ARGV: 1 fmt, 2 caps, 3 epoch, 4 token, 5 receipt, 6 new_watermark,
#         7 trash_entry ('' = none), 8 trash_expected_rev, 9 trash_new_rev,
#         10 trash_receipt, 11 expected_settings_expiry_revision, 12 spin
#         (ms with Lua TIME, iterations without it), 13 notify_channel,
#         14 n_obj, objs..., n_acl, (op, key, value)..., n_ev, events...
_FULL_PUBLISH_BODY = r"""
local fmt = ARGV[1]
local caps = tonumber(ARGV[2])
local epoch = ARGV[3]
local token = ARGV[4]
local receipt = ARGV[5]
local new_wm = tonumber(ARGV[6])
local tid = ARGV[7]
local texp = ARGV[8]
local tnew = ARGV[9]
local trid = ARGV[10]
local sexp = ARGV[11]
local spin = tonumber(ARGV[12])
local chan = ARGV[13]
local idx = 14
local nobj = tonumber(ARGV[idx]); idx = idx + 1
local objs = {}
for i = 1, nobj do objs[i] = ARGV[idx]; idx = idx + 1 end
local nacl = tonumber(ARGV[idx]); idx = idx + 1
local aop, akey, aval = {}, {}, {}
for i = 1, nacl do
  aop[i] = ARGV[idx]; akey[i] = ARGV[idx + 1]; aval[i] = ARGV[idx + 2]
  idx = idx + 3
end
local nev = tonumber(ARGV[idx]); idx = idx + 1
local evs = {}
for i = 1, nev do evs[i] = ARGV[idx]; idx = idx + 1 end

if redis.call('GET', KEYS[1]) ~= fmt then return redis.error_reply('FENCED format_version') end
local wr = tonumber(redis.call('GET', KEYS[2]) or '0')
if wr > caps then return redis.error_reply('FENCED write_requirement') end
if redis.call('GET', KEYS[3]) ~= epoch then return redis.error_reply('FENCED publication_epoch') end
if redis.call('HGET', KEYS[4], 'fencing_token') ~= token then return redis.error_reply('FENCED fencing_token') end
local t = redis.call('TIME')
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local lease = tonumber(redis.call('HGET', KEYS[4], 'lease_expiry_ms') or '0')
if not (lease > now_ms) then return redis.error_reply('FENCED lease_expired') end
local stored = redis.call('HGET', KEYS[5], receipt)
if stored then return {'duplicate', tonumber(stored)} end
for i = 1, nobj do
  if redis.call('SISMEMBER', KEYS[6], objs[i]) == 1 then return redis.error_reply('FENCED delete_pending') end
end
if (redis.call('HGET', KEYS[14], 'expiry_revision') or '0') ~= sexp then
  return redis.error_reply('FENCED settings-expiry-revision')
end
for i = 1, nacl do
  if aop[i] ~= 'set' and aop[i] ~= 'del' then return redis.error_reply('FENCED acl-op') end
end
if tid ~= '' then
  if (redis.call('HGET', KEYS[11], tid) or '0') ~= texp then return redis.error_reply('FENCED trash-cas') end
  if redis.call('HEXISTS', KEYS[12], trid) == 1 then return redis.error_reply('FENCED trash-receipt') end
end

local version = redis.call('INCR', KEYS[7])
for i = 1, nev do redis.call('XADD', KEYS[8], version .. '-' .. i, 'p', evs[i]) end
if spin > 0 then
  local t0 = redis.call('TIME')
  local start = tonumber(t0[1]) * 1000 + math.floor(tonumber(t0[2]) / 1000)
  while true do
    local t1 = redis.call('TIME')
    local now = tonumber(t1[1]) * 1000 + math.floor(tonumber(t1[2]) / 1000)
    if now - start >= spin then break end
  end
end
redis.call('HSET', KEYS[5], receipt, version)
for i = 1, nobj do redis.call('SADD', KEYS[9], objs[i]) end
local wm = tonumber(redis.call('GET', KEYS[10]) or '0')
if new_wm > wm then wm = new_wm end
redis.call('SET', KEYS[10], wm)
if tid ~= '' then
  redis.call('HSET', KEYS[11], tid, tnew)
  redis.call('HSET', KEYS[12], trid, version)
end
for i = 1, nacl do
  if aop[i] == 'set' then
    redis.call('HSET', KEYS[13], akey[i], aval[i])
  else
    redis.call('HDEL', KEYS[13], akey[i])
  end
end
"""

# Tail of FULL_PUBLISH_LUA: the notification is made after all writes, so it is
# non-critical. A PUBLISH error (for example NOPERM from channel ACLs) must not
# abort the script: the writes are already committed and the caller needs the
# version. The reply is {'ok', version, 'notified'} or
# {'ok', version, 'notify-failed:<error>'}.
_NOTIFY_SAFE_TAIL = r"""
local pr = redis.pcall('PUBLISH', chan, version)
if type(pr) == 'table' and pr.err then
  return {'ok', version, 'notify-failed:' .. pr.err}
end
return {'ok', version, 'notified'}
"""

# Hazard variant (old behavior): a PUBLISH error raises after the writes, so the
# client gets an error for a batch that is already written and not rolled back.
_NOTIFY_HAZARD_TAIL = r"""
redis.call('PUBLISH', chan, version)
return {'ok', version}
"""

# Step 1 of the review check: FULL_PUBLISH_LUA temporarily keeps the hazard tail.
FULL_PUBLISH_LUA = _FULL_PUBLISH_BODY + _NOTIFY_SAFE_TAIL
HAZARD_PUBLISH_LUA = _FULL_PUBLISH_BODY + _NOTIFY_HAZARD_TAIL

# Dialect rewrites for servers without Lua TIME (EloqKV 1.3.8) or without Redis
# Streams (Garnet 2.2.14, EloqKV). Each rewrite is asserted, so a script edit
# cannot silently leave a TIME or XADD call behind.
_LUA_NOW_TIME = "local t = redis.call('TIME')\nlocal now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)"
_LUA_NOW_ARGV = "local now_ms = tonumber(ARGV[idx])"  # client clock, appended after the events
_LUA_SPIN_TIME = (
    "if spin > 0 then\n"
    "  local t0 = redis.call('TIME')\n"
    "  local start = tonumber(t0[1]) * 1000 + math.floor(tonumber(t0[2]) / 1000)\n"
    "  while true do\n"
    "    local t1 = redis.call('TIME')\n"
    "    local now = tonumber(t1[1]) * 1000 + math.floor(tonumber(t1[2]) / 1000)\n"
    "    if now - start >= spin then break end\n"
    "  end\n"
    "end"
)
_LUA_SPIN_ITERS = (
    "if spin > 0 then\n"
    "  redis.pcall('PUBLISH', chan .. ':spin', 'started')\n"
    "  local x = 0\n"
    "  for i = 1, spin do x = x + 1 end\n"
    "end"
)
_XADD_CALL = re.compile(r"redis\.call\('XADD', ([^,]+), version \.\. '-' \.\. i, 'p', evs\[i\]\)")

# Each ZSET event member is "%012d-%04d:" (version, index) followed by the payload.
_ZSET_MEMBER_HEAD = 18
_CALIBRATE_ITERS = 2_000_000
CRASH_SPIN_MS = 12_000


def _script(base: str, spec: ServerSpec) -> str:
    """The script text one server accepts: unchanged where it has TIME and Streams."""
    if spec.supports_lua_time and spec.supports_streams:
        return base
    text = base
    if not spec.supports_lua_time:
        text = text.replace(_LUA_NOW_TIME, _LUA_NOW_ARGV).replace(_LUA_SPIN_TIME, _LUA_SPIN_ITERS)
        assert "TIME" not in text, "Lua TIME call left in a no-TIME script"
    if not spec.supports_streams:
        text, _ = _XADD_CALL.subn(
            lambda m: f"redis.call('ZADD', {m.group(1)}, version, string.format('%012d-%04d:', version, i) .. evs[i])",
            text,
        )
        assert "XADD" not in text, "XADD call left in a no-Streams script"
    return text


def _wall_ms() -> int:
    return int(time.time() * 1000)


def _dialect_note(spec: ServerSpec) -> str:
    notes = []
    if not spec.supports_streams:
        notes.append("ZSET event log; streams unsupported")
    if not spec.supports_lua_time:
        notes.append("Lua TIME unsupported: now_ms from client clock in ARGV")
    return f" ({'; '.join(notes)})" if notes else ""


def _spin_units(srv, ms: int) -> int:
    """Spin argument for ``ms``: wall milliseconds where Lua TIME works, else a pure-Lua iteration count calibrated on this server."""
    if srv.spec.supports_lua_time:
        return ms
    with srv.conn(60) as c:
        t0 = time.monotonic()
        c.call("EVAL", "local x = 0 for i = 1, tonumber(ARGV[1]) do x = x + 1 end return x", "0",
               str(_CALIBRATE_ITERS))
        elapsed_ms = max((time.monotonic() - t0) * 1000, 1.0)
    return max(1, round(ms * _CALIBRATE_ITERS / elapsed_ms))


def _zset_pairs(members: list[bytes]) -> list[tuple[bytes, bytes]]:
    return [(b"%d-%d" % (int(m[:12]), int(m[13:17])), m[_ZSET_MEMBER_HEAD:]) for m in members]


def _read_events(c, key: str, spec: ServerSpec) -> list[tuple[bytes, bytes]]:
    """Event log as (id, payload) pairs, from the stream or the ZSET fallback."""
    if spec.supports_streams:
        return [(e[0], e[1][1]) for e in c.call("XRANGE", key, "-", "+")]
    return _zset_pairs(c.call("ZRANGE", key, 0, -1))


def _event_count(c, key: str, spec: ServerSpec) -> Any:
    return c.call("XLEN" if spec.supports_streams else "ZCARD", key)


def _pairs_from_snapshot(entry: tuple[str, Any] | None) -> list[tuple[bytes, bytes]]:
    if not entry:
        return []
    kind, val = entry
    if kind == "stream":
        return [(e[0], e[1][1]) for e in val]
    if kind == "zset":
        return _zset_pairs(val[::2])  # ZRANGE WITHSCORES: member, score, ...
    return []


def show(value: Any) -> str:
    if isinstance(value, RespError):
        return f"error({value.message})"
    if isinstance(value, bytes):
        text = repr(value[:80]) + (f"...(len={len(value)})" if len(value) > 80 else "")
        return text
    if isinstance(value, list):
        items = [show(v) for v in value[:12]]
        more = f", ...(n={len(value)})" if len(value) > 12 else ""
        return "[" + ", ".join(items) + more + "]"
    return repr(value)


def _hex() -> str:
    return secrets.token_hex(4)


def _unsupported(message: str) -> bool:
    low = message.lower()
    return "unknown command" in low or "unknown subcommand" in low or "not supported" in low or "unsupported" in low


def _guard(ctx, req: str, srv, fn: Callable[[], None]) -> None:
    try:
        fn()
    except RespError as exc:
        status = "UNSUPPORTED" if _unsupported(exc.message) else "FAIL"
        ctx.record(req, srv, status, f"command error: {exc.message}")
    except (ConnectionClosed, TimeoutError, OSError) as exc:
        ctx.record(req, srv, "FAIL", f"connection or timeout: {exc!r}")
    except Exception as exc:  # harness bug, keep other records
        ctx.record(req, srv, "ERROR", f"probe bug: {exc!r}", trace=traceback.format_exc())


def _conn_probe(ctx, label: str, srv, fn: Callable[..., None], timeout: float = 60) -> None:
    def inner() -> None:
        with srv.conn(timeout) as c:
            fn(ctx, srv, c)

    _guard(ctx, label, srv, inner)


def _server_now_ms(c) -> int:
    try:
        secs, usecs = c.call("TIME")
    except RespError as exc:  # Lavik has no TIME command; scripts then use the client clock
        if _unsupported(exc.message):
            return _wall_ms()
        raise
    return int(secs) * 1000 + int(usecs) // 1000


# ---------------------------------------------------------------- R1.1 - R1.4

def r11(ctx, srv) -> None:
    p = f"r11:{_hex()}:"
    with srv.conn(30) as c:
        replies = c.pipeline([
            ("MULTI",),
            ("SET", p + "a", "1"),
            ("LPUSH", p + "a", "x"),
            ("SET", p + "b", "2"),
            ("EXEC",),
        ])
        a = c.call("GET", p + "a")
        b = c.call("GET", p + "b")
    exec_reply = replies[-1]
    applied = a == b"1" and b == b"2"
    ctx.record(
        "R1.1", srv, "INFO",
        f"EXEC with runtime WRONGTYPE: GET a={show(a)}, GET b={show(b)}; "
        f"SET a/SET b applied despite error={applied} (no rollback)",
        exec_reply=show(exec_reply), exec_raw=repr(exec_reply), get_a=show(a), get_b=show(b),
    )


def r12(ctx, srv) -> None:
    p = f"r12:{_hex()}:"
    with srv.conn(30) as c:
        multi = c.call_raw("MULTI")
        q1 = c.call_raw("SET", p + "a", "1")
        q2 = c.call_raw("SET", p + "onlyonearg")
        ex = c.call_raw("EXEC")
        a = c.call("GET", p + "a")
    ctx.record(
        "R1.2", srv, "INFO",
        f"queue-time arity error on SET; EXEC -> {show(ex)}; GET a={show(a)}; "
        f"nothing applied={a is None}",
        multi=show(multi), queued_a=show(q1), queue_error=show(q2), exec_reply=show(ex), get_a=show(a),
    )


def r13(ctx, srv) -> None:
    p = f"r13:{_hex()}:"
    k = p + "k"
    with srv.conn(30) as a, srv.conn(30) as b:
        watch = a.call_raw("WATCH", k)
        if isinstance(watch, RespError):
            ctx.record("R1.3", srv, "UNSUPPORTED" if _unsupported(watch.message) else "FAIL",
                       f"WATCH reply: {show(watch)}")
            return
        b.call("SET", k, "init")
        read_a = a.call("GET", k)
        b.call("SET", k, "from-b")
        a.call("MULTI")
        queued = a.call_raw("SET", k, "from-a")
        ex = a.call_raw("EXEC")
        final = b.call("GET", k)
    aborted = ex is None
    ok = aborted and final == b"from-b"
    ctx.record(
        "R1.3", srv, "PASS" if ok else "FAIL",
        f"WATCH conflict: EXEC -> {show(ex)}; final value={show(final)}; A's write absent={final == b'from-b'}",
        watch_reply=show(watch), read_a=show(read_a), queued=show(queued), exec_reply=show(ex),
        final=show(final),
    )


def r14(ctx, srv) -> None:
    p = f"r14:{_hex()}:"
    x, wt, y = p + "x", p + "wt", p + "y"
    with srv.conn(30) as c:
        c.call("SET", wt, "string")
        err_raise = c.call_raw(
            "EVAL",
            "redis.call('SET', KEYS[1], '1'); redis.call('LPUSH', KEYS[2], 'v'); "
            "redis.call('SET', KEYS[3], '2'); return 'done'",
            "3", x, wt, y,
        )
        x1, y1 = c.call("GET", x), c.call("GET", y)
        x_key = p + "x2"
        err_return = c.call_raw(
            "EVAL",
            "redis.call('SET', KEYS[1], '1'); return redis.error_reply('fenced')",
            "1", x_key,
        )
        x2 = c.call("GET", x_key)
    ctx.record(
        "R1.4", srv, "LIMIT",
        f"Lua runtime error after SET: reply={show(err_raise)}, x persisted={x1 == b'1'}, "
        f"y persisted={y1 is not None}; error_reply after SET: reply={show(err_return)}, "
        f"x persisted={x2 == b'1'} (no rollback; scripts must validate before writing)",
        raise_reply=show(err_raise), x_after_raise=show(x1), y_after_raise=show(y1),
        error_reply_reply=show(err_return), x_after_error_reply=show(x2),
    )


# ---------------------------------------------------------------- R1.5

def _r15_setup(c, p: str, *, lease_ms: int = 3_600_000, token: str = "tok-1", session: str = "s1",
               epoch: str = "7", fmt: str = "3", wr: str = "2") -> None:
    now = _server_now_ms(c)
    c.call("SET", p + "format_version", fmt)
    c.call("SET", p + "write_requirement", wr)
    c.call("SET", p + "publication_epoch", epoch)
    c.call("SET", p + "head", "0")
    c.call("HSET", p + "session:" + session, "fencing_token", token, "lease_expiry_ms", str(now + lease_ms))


def _publish(c, p: str, receipt: str, *, spec: ServerSpec, objects=(), events=(), fmt: str = "3", caps: int = 3,
             epoch: str = "7", session: str = "s1", token: str = "tok-1") -> Any:
    args: list[Any] = [
        "EVAL", _script(PUBLISH_LUA, spec), "0", p, fmt, str(caps), epoch, session, token, receipt,
        str(len(objects)), *objects, str(len(events)), *events,
    ]
    if not spec.supports_lua_time:
        args.append(str(_wall_ms()))
    return c.call_raw(*args)


def _snapshot(c, prefix: str) -> dict[bytes, tuple[str, Any]]:
    assert not any(ch in prefix for ch in "*?[]\\"), "prefix must be glob-safe"
    keys: set[bytes] = set()
    cursor: Any = "0"
    while True:
        cursor, batch = c.call("SCAN", cursor, "MATCH", prefix + "*", "COUNT", "1000")
        keys.update(batch)
        if cursor in (b"0", "0"):
            break
    out: dict[bytes, tuple[str, Any]] = {}
    for k in sorted(keys):
        kind = c.call("TYPE", k)
        if kind == "string":
            val: Any = c.call("GET", k)
        elif kind == "hash":
            flat = c.call("HGETALL", k)
            val = sorted(zip(flat[::2], flat[1::2]))
        elif kind == "set":
            val = sorted(c.call("SMEMBERS", k))
        elif kind == "stream":
            val = c.call("XRANGE", k, "-", "+")
        elif kind == "zset":
            val = c.call("ZRANGE", k, 0, -1, "WITHSCORES")
        elif kind == "list":
            val = c.call("LRANGE", k, 0, -1)
        else:
            val = f"<unhandled type {kind}>"
        out[k] = (kind, val)
    return out


def r15a(ctx, srv, c) -> None:
    spec = srv.spec
    p = f"r15a:{_hex()}:"
    _r15_setup(c, p)
    res = _publish(c, p, "rcpt-1", spec=spec, objects=["obj-1", "obj-2"], events=[b"ev-1", b"ev-2"])
    head = c.call("GET", p + "head")
    entries = _read_events(c, p + "events", spec)
    receipt = c.call("HGET", p + "receipts", "rcpt-1")
    reach = [c.call("SISMEMBER", p + "reachable", o) for o in ("obj-1", "obj-2")]
    wm = c.call("GET", p + "watermark")
    checks = {
        "reply ok,1": res == [b"ok", 1],
        "head=1": head == b"1",
        "event ids 1-1,1-2": [i for i, _ in entries] == [b"1-1", b"1-2"],
        "event payloads": [v for _, v in entries] == [b"ev-1", b"ev-2"],
        "receipt->1": receipt == b"1",
        "reachable": reach == [1, 1],
        "watermark=1": wm == b"1",
    }
    ok = all(checks.values())
    ctx.record(
        "R1.5a", srv, "PASS" if ok else "FAIL",
        f"success publication reply={show(res)}; checks={checks}{_dialect_note(spec)}",
        reply=show(res), entries=show(entries), checks=checks,
    )


def r15a_time(ctx, srv) -> None:
    """Records how the server answers bare TIME and Lua TIME (the no-TIME dialect replaces it)."""
    with srv.conn(30) as c:
        bare = c.call_raw("TIME")
        reply = c.call_raw("EVAL", "return redis.call('TIME')", "0")
    bare_obs = f"bare TIME -> {show(bare)}"
    if isinstance(reply, RespError):
        obs = f"Lua redis.call('TIME') failed: {reply.message}; scripts use the client clock from ARGV"
    else:
        obs = f"Lua redis.call('TIME') returned {show(reply)}"
    ctx.record("R1.5a-time", srv, "INFO", f"{bare_obs}; {obs}", reply=show(reply), bare_reply=show(bare))


def r15b(ctx, srv, c) -> None:
    spec = srv.spec
    cases: list[tuple[str, dict[str, Any], dict[str, Any]]] = [
        ("bad format_version", {}, {"fmt": "2"}),
        ("write requirement > client caps", {"wr": "4"}, {}),
        ("bad publication_epoch", {}, {"epoch": "6"}),
        ("wrong fencing token", {}, {"token": "tok-wrong"}),
        ("expired lease", {"lease_ms": -1000}, {}),
        ("referenced object pending delete", {"pending": "obj-pending"}, {"objects": ["obj-pending"]}),
    ]
    results = []
    all_ok = True
    for label, setup_kw, pub_kw in cases:
        p = f"r15b:{_hex()}:"
        pending = setup_kw.pop("pending", None)
        _r15_setup(c, p, **setup_kw)
        if pending:
            c.call("SADD", p + "delete_pending", pending)
        before = _snapshot(c, p)
        res = _publish(c, p, "rcpt-fence", spec=spec, events=[b"should-not-write"], **{
            k: v for k, v in pub_kw.items() if k != "objects"}, objects=pub_kw.get("objects", []))
        after = _snapshot(c, p)
        refused = isinstance(res, RespError) and "FENCED" in res.message
        unchanged = before == after
        all_ok = all_ok and refused and unchanged
        results.append({"case": label, "reply": show(res), "refused": refused,
                        "zero_writes": unchanged, "keys_before": len(before)})
    ctx.record(
        "R1.5b", srv, "PASS" if all_ok else "FAIL",
        "; ".join(f"{r['case']}: refused={r['refused']} zero_writes={r['zero_writes']} ({r['reply']})"
                  for r in results) + _dialect_note(spec),
        cases=results,
    )


def r15c(ctx, srv, c) -> None:
    spec = srv.spec
    p = f"r15c:{_hex()}:"
    _r15_setup(c, p)
    first = _publish(c, p, "rcpt-dup", spec=spec, objects=["o1"], events=[b"first"])
    before = _snapshot(c, p)
    second = _publish(c, p, "rcpt-dup", spec=spec, objects=["o2"], events=[b"second"])
    after = _snapshot(c, p)
    ok = first == [b"ok", 1] and second == [b"duplicate", 1] and before == after
    ctx.record(
        "R1.5c", srv, "PASS" if ok else "FAIL",
        f"first={show(first)}; duplicate receipt={show(second)}; zero new writes={before == after}"
        f"{_dialect_note(spec)}",
        first=show(first), second=show(second), zero_writes=before == after,
    )


def r15d(ctx, srv, c) -> None:
    spec = srv.spec
    p = f"r15d:{_hex()}:"
    _r15_setup(c, p)
    all_bytes = bytes(range(256))
    payloads = [bytes([b]) for b in range(256)] + [all_bytes, all_bytes[::-1], b"\x00" * 16]
    res = _publish(c, p, "rcpt-bin", spec=spec, objects=["obin"], events=payloads)
    entries = _read_events(c, p + "events", spec)
    ids_ok = [i for i, _ in entries] == [f"1-{i}".encode() for i in range(1, len(payloads) + 1)]
    values = [v for _, v in entries]
    mismatches = [i for i, (got, want) in enumerate(zip(values, payloads)) if got != want]
    ok = res == [b"ok", 1] and len(entries) == len(payloads) and ids_ok and not mismatches
    ctx.record(
        "R1.5d", srv, "PASS" if ok else "FAIL",
        f"{len(payloads)} binary events (all 0x00..0xff single bytes, full 256-byte sequences, "
        f"zero-padded); round-trip exact={not mismatches and len(entries) == len(payloads)}; "
        f"ids 1-1..1-{len(payloads)}={ids_ok}; mismatches={mismatches[:5]}{_dialect_note(spec)}",
        reply=show(res), count=len(entries), mismatch_indices=mismatches[:20],
    )


# ---------------------------------------------------------------- R1.6

def r16(ctx, srv) -> None:
    spec = srv.spec
    p = f"r16:{_hex()}:"
    with srv.conn(60) as setup:
        _r15_setup(setup, p)
    per_thread = 300
    replies: dict[int, list[Any]] = {}
    errors: list[str] = []

    def worker(tid: int) -> None:
        try:
            with srv.conn(120) as c:
                out = []
                for i in range(per_thread):
                    out.append(_publish(
                        c, p, f"t{tid}-{i}", spec=spec, objects=[f"o{tid}-{i}"],
                        events=[f"e{tid}-{i}-a".encode(), f"e{tid}-{i}-b".encode()],
                    ))
                replies[tid] = out
        except BaseException as exc:  # reported as FAIL below
            errors.append(f"thread {tid}: {exc!r}")

    threads = [threading.Thread(target=worker, args=(t,)) for t in (0, 1)]
    t0 = time.monotonic()
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=500)
    elapsed = round(time.monotonic() - t0, 2)
    if any(t.is_alive() for t in threads):
        ctx.record("R1.6", srv, "FAIL", "worker thread did not finish within 500s", errors=errors)
        return

    with srv.conn(60) as c:
        head = c.call("GET", p + "head")
        xlen = _event_count(c, p + "events", spec)
        entries = _read_events(c, p + "events", spec)
        receipts = c.call("HLEN", p + "receipts")
        reach = c.call("SCARD", p + "reachable")
    flat = [r for lst in replies.values() for r in lst]
    not_ok = [show(r) for r in flat if not (isinstance(r, list) and r[0] == b"ok")]
    versions = sorted(r[1] for r in flat if isinstance(r, list) and r[0] == b"ok")
    ids = [i for i, _ in entries]
    id_versions = sorted({int(i.split(b"-")[0]) for i in ids})
    checks = {
        "no worker exceptions": not errors,
        "all publications ok": not not_ok and len(flat) == 2 * per_thread,
        "head==600": head == b"600",
        "versions dense 1..600": versions == list(range(1, 2 * per_thread + 1)),
        "event count==1200": xlen == 4 * per_thread,
        "event ids unique": len(set(ids)) == len(ids),
        "event versions 1..600": id_versions == list(range(1, 2 * per_thread + 1)),
        "receipts==600": receipts == 2 * per_thread,
        "reachable==600": reach == 2 * per_thread,
    }
    ok = all(checks.values())
    err_kinds: dict[str, int] = {}
    for r in flat:
        if not (isinstance(r, list) and r[0] == b"ok"):
            msg = r.message if isinstance(r, RespError) else repr(r)
            err_kinds[msg[:200]] = err_kinds.get(msg[:200], 0) + 1
    ctx.record(
        "R1.6", srv, "PASS" if ok else "FAIL",
        f"2 threads x {per_thread} publications in {elapsed}s; ok replies={len(flat) - len(not_ok)}/{len(flat)}; "
        f"head={show(head)}; receipts={receipts}; event count={xlen}; worker exceptions={len(errors)}; "
        f"non-ok replies={sum(err_kinds.values())}; checks={checks}{_dialect_note(spec)}",
        elapsed_s=elapsed, errors=errors, error_kinds=err_kinds, non_ok_replies_first5=not_ok[:5],
        checks=checks, xlen=xlen, receipts=receipts, reachable=reach, head=show(head),
    )


# ---------------------------------------------------------------- R1.7

def r17a(ctx, srv) -> None:
    p = f"r17a:{_hex()}:"
    keys = [f"{p}{i}" for i in range(2000)]
    with srv.conn(120) as c:
        t0 = time.monotonic()
        res = c.call_raw("EVAL", "for i=1,#KEYS do redis.call('SET', KEYS[i], ARGV[1]) end return #KEYS",
                         str(len(keys)), *keys, "v")
        dt = round(time.monotonic() - t0, 3)
        last = c.call("GET", keys[-1])
    ok = res == 2000 and last == b"v"
    ctx.record("R1.7a", srv, "PASS" if ok else "FAIL",
               f"EVAL over 2000 declared KEYS: reply={show(res)} in {dt}s; last key={show(last)}",
               reply=show(res), seconds=dt)


def r17b(ctx, srv) -> None:
    p = f"r17b:{_hex()}:"
    parts = []
    with srv.conn(180) as c:
        limit = c.call_raw("CONFIG", "GET", "proto-max-bulk-len")
        for size in (8 << 20, 64 << 20):
            payload = b"\x00\xff" * (size // 2)
            key = f"{p}{size}"
            t0 = time.monotonic()
            res = c.call_raw("EVAL", "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('STRLEN', KEYS[1])",
                             "1", key, payload)
            dt = round(time.monotonic() - t0, 3)
            c.call_raw("DEL", key)
            parts.append({"size_mib": size >> 20, "reply": show(res), "seconds": dt, "match": res == size})
    ok = all(x["match"] for x in parts)
    ctx.record(
        "R1.7b", srv, "PASS" if ok else "FAIL",
        "; ".join(f"{x['size_mib']} MiB ARGV -> SET+STRLEN reply={x['reply']} in {x['seconds']}s" for x in parts)
        + f"; proto-max-bulk-len={show(limit)}",
        cases=parts, proto_max_bulk_len=show(limit),
    )


def r17cd(ctx, srv) -> None:
    p = f"r17c:{_hex()}:"
    with srv.conn(30) as c:
        load = c.call_raw("SCRIPT", "LOAD", "return 'loaded-ok'")
        pre = c.call_raw("EVALSHA", load, "0") if isinstance(load, str | bytes) else load
        fload = c.call_raw("FUNCTION", "LOAD",
                           "#!lua name=sfslib\nredis.register_function('sfs_fn', function(keys, args) return 'fn-ok' end)")
        fpre = c.call_raw("FCALL", "sfs_fn", "0") if not isinstance(fload, RespError) else fload
    srv.kill9()
    srv.restart()
    with srv.conn(30) as c:
        post_sha = c.call_raw("EVALSHA", load, "0") if isinstance(load, str | bytes) else load
        post_fn = c.call_raw("FCALL", "sfs_fn", "0") if not isinstance(fload, RespError) else fload
        fn_list = c.call_raw("FUNCTION", "LIST") if not isinstance(fload, RespError) else fload

    if isinstance(load, RespError):
        ctx.record("R1.7c", srv, "UNSUPPORTED" if _unsupported(load.message) else "FAIL",
                   f"SCRIPT LOAD: {show(load)}")
    else:
        if isinstance(post_sha, RespError) and post_sha.message.startswith("NOSCRIPT"):
            status, obs = "INFO", f"after kill9+restart EVALSHA -> {show(post_sha)} (script cache not durable)"
        elif post_sha == b"loaded-ok":
            status, obs = "INFO", "after kill9+restart EVALSHA still returns loaded-ok (script cache survived)"
        else:
            status, obs = "INFO", f"after kill9+restart EVALSHA -> {show(post_sha)}"
        ctx.record("R1.7c", srv, status,
                   f"pre-kill EVALSHA={show(pre)}; {obs}",
                   pre_kill=show(pre), post_restart=show(post_sha))

    if isinstance(fload, RespError):
        ctx.record("R1.7d", srv, "UNSUPPORTED" if _unsupported(fload.message) else "FAIL",
                   f"FUNCTION LOAD: {show(fload)}")
    else:
        survived = post_fn == b"fn-ok"
        ctx.record(
            "R1.7d", srv, "PASS" if survived else "FAIL",
            f"FUNCTION LOAD ok; pre-kill FCALL={show(fpre)}; after kill9+restart FCALL={show(post_fn)}; "
            f"FUNCTION LIST={show(fn_list)}",
            load_reply=show(fload), pre_kill=show(fpre), post_restart=show(post_fn), list=show(fn_list),
        )


def _reply_readable(conn) -> bool:
    """True once the EVAL reply has arrived (the script has finished)."""
    return bool(select.select([conn.sock], [], [], 0)[0])


def _await_eval_started(srv, marker: str) -> str:
    """Bounded wait until the EVAL is provably running: its start marker is readable or a BUSY reply came back.

    Each probe uses a fresh connection so a timed-out request is never read later.
    """
    def poll() -> str | None:
        try:
            with srv.conn(timeout=0.5) as probe:
                r = probe.call_raw("GET", marker)
        except TimeoutError:
            return None
        if isinstance(r, RespError):
            return "BUSY" if "BUSY" in r.message else None
        return "marker" if r == b"started" else None

    return wait_until(poll, 30, "EVAL start marker or BUSY")


def r17e(ctx, srv) -> None:
    script = BUSY_LUA if srv.spec.supports_lua_time else BUSY_SPIN_LUA
    spin = _spin_units(srv, 8000)
    attempts: list[dict[str, Any]] = []
    outcome = None
    for attempt in range(3):
        a = srv.conn(timeout=120)
        b = srv.conn(timeout=60)
        entry: dict[str, Any] = {"attempt": attempt}
        try:
            marker = f"r17e:{_hex()}:started"
            a.send("EVAL", script, "1", marker, str(spin))
            try:
                evidence: str | None = _await_eval_started(srv, marker)
            except TimeoutError as exc:
                evidence = None
                entry["start_evidence_error"] = str(exc)[:200]
            entry["start_evidence"] = evidence
            # Judge PING only if the script started, and it is still unfinished, before PING is sent.
            if evidence is not None and not _reply_readable(a):
                t0 = time.monotonic()
                pong = b.call_raw("PING")
                entry["ping_reply"] = show(pong)
                entry["ping_latency_s"] = round(time.monotonic() - t0, 3)
                # Readable now means the EVAL finished during the PING round trip.
                finished = _reply_readable(a)
                entry["eval_finished_before_ping_returned_check"] = finished
                if isinstance(pong, RespError) and "BUSY" in pong.message:
                    outcome = "BUSY"
                elif finished and entry["ping_latency_s"] >= 1.0:
                    outcome = "BLOCKED"
                elif not finished:
                    outcome = "CONCURRENT"
                else:
                    outcome = None  # fast PING after the script finished: inconclusive, retry
                if outcome in ("BUSY", "CONCURRENT"):
                    entry["kill_reply"] = show(_script_kill(srv))
            else:
                outcome = None  # script not proven running: retry
            entry["eval_reply"] = show(a.read_reply())
        finally:
            a.close()
            b.close()
        attempts.append(entry)
        if outcome:
            break

    if outcome == "BUSY":
        status, obs = "INFO", (
            f"second client PING during the 8s EVAL (writes a start marker first) got {attempts[-1]['ping_reply']} after "
            f"{attempts[-1]['ping_latency_s']}s; SCRIPT KILL -> {attempts[-1].get('kill_reply')}; "
            f"EVAL -> {attempts[-1]['eval_reply']}"
        )
    elif outcome == "BLOCKED":
        status, obs = "INFO", (
            f"second client PING was held until EVAL finished ({attempts[-1]['ping_latency_s']}s), no BUSY reply"
        )
    elif outcome == "CONCURRENT":
        status, obs = "INFO", (
            f"second client PING answered {attempts[-1]['ping_reply']} after {attempts[-1]['ping_latency_s']}s "
            f"while EVAL was still running (no BUSY); SCRIPT KILL -> {attempts[-1].get('kill_reply')}; "
            f"EVAL -> {attempts[-1].get('eval_reply')}"
        )
    else:
        status, obs = "LIMIT", (
            "inconclusive: no attempt proved the EVAL was running before PING was judged "
            "(start marker/BUSY not observed, or the script finished around PING) in 3 attempts"
        )
    ctx.record("R1.7e", srv, status, obs + _dialect_note(srv.spec), attempts=attempts, outcome=outcome,
               spin_units=spin)


def _script_kill(srv) -> Any:
    with srv.conn(10) as k:
        return k.call_raw("SCRIPT", "KILL")


# ---------------------------------------------------------------- R1.5e

def _pfx(vol: str) -> str:
    return f"{{{vol}}}:"


def _full_keys(p: str) -> list[str]:
    return [
        p + "format_version", p + "write_requirement", p + "publication_epoch", p + "session:s1",
        p + "receipts", p + "delete_pending", p + "head", p + "events", p + "reachable",
        p + "watermark", p + "trash_authority", p + "trash_receipts", p + "acl", p + "volume_settings",
    ]


def _full_setup(c, p: str, *, lease_ms: int = 3_600_000, wr: str = "2", settings_rev: str = "0",
                watermark: str | None = None) -> None:
    now = _server_now_ms(c)
    c.call("SET", p + "format_version", "3")
    c.call("SET", p + "write_requirement", wr)
    c.call("SET", p + "publication_epoch", "7")
    c.call("SET", p + "head", "0")
    c.call("HSET", p + "session:s1", "fencing_token", "tok-1", "lease_expiry_ms", str(now + lease_ms))
    c.call("HSET", p + "volume_settings", "expiry_revision", settings_rev)
    if watermark is not None:
        c.call("SET", p + "watermark", watermark)


def _full_args(p: str, receipt: str, *, spec: ServerSpec, fmt: str = "3", caps: int = 3, epoch: str = "7",
               token: str = "tok-1", new_wm: int = 0, trash: tuple[str, str, str, str] | None = None,
               settings_rev: str = "0", spin: int = 0, channel: str | None = None,
               objs: Any = (), acl: Any = (), events: Any = (),
               script: str = FULL_PUBLISH_LUA) -> list[Any]:
    tid, texp, tnew, trid = trash if trash else ("", "", "", "")
    argv: list[Any] = [
        fmt, str(caps), epoch, token, receipt, str(new_wm), tid, texp, tnew, trid,
        settings_rev, str(spin), channel or p + "notify", str(len(objs)), *objs, str(len(acl)),
    ]
    for op, key, value in acl:
        argv += [op, key, value]
    argv += [str(len(events)), *events]
    if not spec.supports_lua_time:
        argv.append(str(_wall_ms()))
    return ["EVAL", _script(script, spec), "14", *_full_keys(p), *argv]


def _full_publish(c, p: str, receipt: str, *, spec: ServerSpec, **kw: Any) -> Any:
    return c.call_raw(*_full_args(p, receipt, spec=spec, **kw))


def _is_ok(reply: Any) -> bool:
    return isinstance(reply, list) and reply[0] == b"ok"


def _brief(value: Any) -> str:
    return repr(value)[:300]


def _diff_state(before: dict, after: dict) -> dict[str, Any]:
    out: dict[str, Any] = {}
    for k in sorted(set(before) | set(after)):
        b, a = before.get(k), after.get(k)
        if b != a:
            out[k.decode(errors="replace")] = {"before": _brief(b), "after": _brief(a)}
    return out


def r15e_success(ctx, srv, c) -> None:
    spec = srv.spec
    p = _pfx(f"r15e-s-{_hex()}")
    chan = p + "notify"
    _full_setup(c, p, watermark="3")
    c.call("HSET", p + "acl", "rule-old", "old-value")
    events = [b"\x00\xffev-1", b"ev-2", bytes(range(256))]
    sub = srv.conn(timeout=10)
    try:
        confirm = sub.call("SUBSCRIBE", chan)
        res = _full_publish(
            c, p, "rcpt-s", spec=spec, new_wm=2, trash=("te-1", "0", "1", "trr-1"),
            objs=["obj-1", "obj-2"],
            acl=[("set", "rule-a", "va"), ("set", "rule-b", "vb"), ("del", "rule-old", "")],
            events=events, channel=chan,
        )
        notify_failed = (
            isinstance(res, list) and len(res) >= 3 and isinstance(res[2], bytes)
            and res[2].startswith(b"notify-failed:")
        )
        notice = None if notify_failed else sub.read_reply()
    finally:
        sub.close()
    entries = _read_events(c, p + "events", spec)
    flat_acl = c.call("HGETALL", p + "acl")
    checks = {
        "subscribed before publish": confirm[0] == b"subscribe",
        "reply ok,1,notified": res == [b"ok", 1, b"notified"],
        "head=1": c.call("GET", p + "head") == b"1",
        "event ids 1-1..1-3": [i for i, _ in entries] == [b"1-1", b"1-2", b"1-3"],
        "event payloads exact": [v for _, v in entries] == events,
        "receipt->1": c.call("HGET", p + "receipts", "rcpt-s") == b"1",
        "reachable obj-1,obj-2": [c.call("SISMEMBER", p + "reachable", o) for o in ("obj-1", "obj-2")] == [1, 1],
        "watermark=max(3,2)=3": c.call("GET", p + "watermark") == b"3",
        "trash_authority te-1=1": c.call("HGET", p + "trash_authority", "te-1") == b"1",
        "trash_receipts trr-1=1": c.call("HGET", p + "trash_receipts", "trr-1") == b"1",
        "acl set rules present": sorted(zip(flat_acl[::2], flat_acl[1::2])) == [(b"rule-a", b"va"), (b"rule-b", b"vb")],
        "acl rule-old deleted": c.call("HGET", p + "acl", "rule-old") is None,
        "notify payload == version": notice == [b"message", chan.encode(), b"1"],
    }
    ok = all(checks.values())
    ctx.record(
        "R1.5e-success", srv, "PASS" if ok else "FAIL",
        f"full publication (2 objects, trash CAS 0->1, 2 ACL sets + 1 ACL del, 3 binary events, "
        f"subscriber listening) reply={show(res)}; notice={show(notice)}; checks={checks}{_dialect_note(spec)}",
        checks=checks, reply=show(res), entries=show(entries), notice=show(notice), acl=show(flat_acl),
    )


def r15e_fences(ctx, srv, c) -> None:
    spec = srv.spec
    cases: list[tuple[str, dict[str, Any], dict[str, Any], str]] = [
        ("bad format_version", {}, {"fmt": "2"}, "format_version"),
        ("write requirement > client caps", {"wr": "2"}, {"caps": 1}, "write_requirement"),
        ("bad publication_epoch", {}, {"epoch": "6"}, "publication_epoch"),
        ("wrong fencing token", {}, {"token": "tok-wrong"}, "fencing_token"),
        ("expired lease", {"lease_ms": -1000}, {}, "lease_expired"),
        ("pending-delete object", {"pending": "obj-pending"}, {"objs": ["obj-pending"]}, "delete_pending"),
        ("settings expiry revision mismatch (stored 5, expected 4)", {"settings_rev": "5"},
         {"settings_rev": "4"}, "settings-expiry-revision"),
        ("trash CAS mismatch (stored 5, expected 4)", {"trash_stored": "5"},
         {"trash": ("te-1", "4", "5", "trr-cas")}, "trash-cas"),
        ("trash receipt already consumed", {"trash_receipt_used": "trr-used"},
         {"trash": ("te-2", "0", "1", "trr-used")}, "trash-receipt"),
    ]
    results: list[dict[str, Any]] = []
    for label, setup_kw, pub_kw, reason in cases:
        p = _pfx(f"r15e-f-{_hex()}")
        setup_kw = dict(setup_kw)
        pending = setup_kw.pop("pending", None)
        trash_stored = setup_kw.pop("trash_stored", None)
        trash_used = setup_kw.pop("trash_receipt_used", None)
        _full_setup(c, p, **setup_kw)
        if pending:
            c.call("SADD", p + "delete_pending", pending)
        if trash_stored:
            c.call("HSET", p + "trash_authority", "te-1", trash_stored)
        if trash_used:
            c.call("HSET", p + "trash_receipts", trash_used, "1")
        before = _snapshot(c, p)
        res = _full_publish(c, p, "rcpt-fence", spec=spec, events=[b"should-not-write"], **pub_kw)
        after = _snapshot(c, p)
        refused = isinstance(res, RespError) and "FENCED" in res.message and reason in res.message
        results.append({"case": label, "reply": show(res), "passed": refused,
                        "zero_writes": before == after})
    p = _pfx(f"r15e-f-dup-{_hex()}")
    _full_setup(c, p)
    first = _full_publish(c, p, "rcpt-dup", spec=spec, objs=["o1"], events=[b"first"])
    first_version_ok = _is_ok(first) and first[1] == 1
    before = _snapshot(c, p)
    second = _full_publish(c, p, "rcpt-dup", spec=spec, objs=["o2"], events=[b"second"])
    after = _snapshot(c, p)
    results.append({"case": "duplicate publication receipt", "reply": show(second),
                    "passed": first_version_ok and second == [b"duplicate", 1],
                    "zero_writes": before == after})
    ok = all(r["passed"] and r["zero_writes"] for r in results)
    ctx.record(
        "R1.5e-fences", srv, "PASS" if ok else "FAIL",
        "; ".join(f"{r['case']}: passed={r['passed']} zero_writes={r['zero_writes']} ({r['reply']})"
                  for r in results) + _dialect_note(spec),
        cases=results,
    )


def r15e_concurrency(ctx, srv, c) -> None:
    spec = srv.spec
    threads_n, per_thread = 4, 200
    n = threads_n * per_thread
    p = _pfx(f"r15e-c-{_hex()}")
    _full_setup(c, p)
    replies: dict[int, list[Any]] = {}
    errors: list[str] = []

    def worker(tid: int) -> None:
        try:
            with srv.conn(timeout=120) as w:
                out = []
                for i in range(per_thread):
                    out.append(_full_publish(
                        w, p, f"c{tid}-{i}", spec=spec, objs=[f"o{tid}-{i}"],
                        trash=(f"te{tid}-{i}", "0", "1", f"trr{tid}-{i}"),
                        acl=[("set", f"rule{tid}-{i}", f"v{tid}-{i}")],
                        events=[f"e{tid}-{i}-{j}".encode() for j in range(3)],
                    ))
                replies[tid] = out
        except BaseException as exc:  # reported in checks
            errors.append(f"thread {tid}: {exc!r}")

    workers = [threading.Thread(target=worker, args=(t,)) for t in range(threads_n)]
    t0 = time.monotonic()
    for t in workers:
        t.start()
    for t in workers:
        t.join(timeout=500)
    elapsed = round(time.monotonic() - t0, 2)
    if any(t.is_alive() for t in workers):
        ctx.record("R1.5e-concurrency", srv, "FAIL", "worker thread did not finish within 500s", errors=errors)
        return
    flat = [r for lst in replies.values() for r in lst]
    oks = [r for r in flat if _is_ok(r)]
    entries = _read_events(c, p + "events", spec)
    ids = [i for i, _ in entries]
    checks = {
        "no worker errors": not errors,
        f"all {n} publications ok": len(flat) == n and len(oks) == n,
        f"head=={n}": c.call("GET", p + "head") == str(n).encode(),
        f"versions dense 1..{n}": sorted(r[1] for r in oks) == list(range(1, n + 1)),
        f"event count=={3 * n} (3 events each)": _event_count(c, p + "events", spec) == 3 * n,
        "event ids unique": len(set(ids)) == len(ids),
        f"receipts=={n}": c.call("HLEN", p + "receipts") == n,
        f"reachable=={n}": c.call("SCARD", p + "reachable") == n,
        f"trash_authority=={n}": c.call("HLEN", p + "trash_authority") == n,
        f"trash_receipts=={n}": c.call("HLEN", p + "trash_receipts") == n,
        f"acl rules=={n}": c.call("HLEN", p + "acl") == n,
    }

    # Contention: two threads race the same trash entry, same expected revision per round.
    rounds = 50
    q = _pfx(f"r15e-k-{_hex()}")
    _full_setup(c, q)
    barrier = threading.Barrier(2, timeout=60)
    race: dict[int, list[Any]] = {0: [], 1: []}
    race_errors: list[str] = []

    def racer(tid: int) -> None:
        try:
            with srv.conn(timeout=120) as w:
                for r in range(rounds):
                    barrier.wait()
                    race[tid].append(_full_publish(
                        w, q, f"cr{tid}-{r}", spec=spec,
                        trash=("contend", str(r), str(r + 1), f"ctr{tid}-{r}")))
        except BaseException as exc:
            race_errors.append(f"racer {tid}: {exc!r}")
            barrier.abort()

    racers = [threading.Thread(target=racer, args=(t,)) for t in (0, 1)]
    for t in racers:
        t.start()
    for t in racers:
        t.join(timeout=500)
    if any(t.is_alive() for t in racers):
        ctx.record("R1.5e-concurrency", srv, "FAIL", "contention racer did not finish within 500s",
                   errors=errors, race_errors=race_errors)
        return
    winners = [sum(_is_ok(race[t][r]) for t in (0, 1)) for r in range(rounds)] if all(
        len(race[t]) == rounds for t in (0, 1)) else []
    losers = [x for r in range(rounds) for x in (race[0][r], race[1][r]) if not _is_ok(x)] if winners else []
    checks.update({
        "contention: no racer errors": not race_errors,
        f"contention: {rounds} rounds per thread": bool(winners),
        "contention: exactly one winner per round": bool(winners) and all(w == 1 for w in winners),
        "contention: every loser FENCED trash-cas": len(losers) == rounds and all(
            isinstance(x, RespError) and "FENCED trash-cas" in x.message for x in losers),
        f"contention: final revision=={rounds}": c.call("HGET", q + "trash_authority", "contend") == str(rounds).encode(),
        f"contention: trash_receipts=={rounds}": c.call("HLEN", q + "trash_receipts") == rounds,
    })
    ok = all(checks.values())
    err_kinds: dict[str, int] = {}
    for x in flat:
        if not _is_ok(x):
            msg = x.message if isinstance(x, RespError) else repr(x)
            err_kinds[msg[:200]] = err_kinds.get(msg[:200], 0) + 1
    ctx.record(
        "R1.5e-concurrency", srv, "PASS" if ok else "FAIL",
        f"{threads_n} threads x {per_thread} full publications in {elapsed}s; ok={len(oks)}/{len(flat)}; "
        f"errors={errors}; contention {rounds} rounds x 2 threads, losers={len(losers)}; "
        f"checks={checks}{_dialect_note(spec)}",
        elapsed_s=elapsed, errors=errors, error_kinds=err_kinds, checks=checks,
        contention_losers=len(losers), race_errors=race_errors,
    )


def _observe_inflight(srv, p: str, inflight_conn=None) -> str:
    blocked_timeouts = 0

    def poll() -> str | None:
        nonlocal blocked_timeouts
        try:
            with srv.conn(timeout=0.5) as probe:
                head = probe.call_raw("GET", p + "head")
        except TimeoutError:
            still_unread = inflight_conn is None or not bool(select.select([inflight_conn.sock], [], [], 0)[0])
            if still_unread:
                blocked_timeouts += 1
                if blocked_timeouts >= 2:
                    # On 2PL servers (e.g. Garnet --lua-transaction-mode), GET on a locked key
                    # blocks while PING stays responsive. On Redis/Valkey PING also blocks until BUSY.
                    try:
                        with srv.conn(timeout=0.5) as ping_conn:
                            if ping_conn.call("PING") == "PONG":
                                return "blocked on locked head key (PING responsive)"
                    except (TimeoutError, ConnectionClosed, OSError, RespError):
                        pass
            return None
        if isinstance(head, RespError):
            return f"BUSY reply ({head.message[:80]})" if "BUSY" in head.message else None
        if head == b"1":
            return "dirty read head=1 (uncommitted write visible)"
        return None

    return wait_until(poll, 30, f"{srv.name} EVAL in flight")


CRASH_EVENTS = (b"ev-1", b"ev-2", b"ev-3")
CRASH_WATERMARK = 5  # no watermark exists before the call, so a complete publication leaves exactly 5


def _crash_complete(after: dict, p: str) -> bool:
    """True when every side effect of the crashed publication is present (not partial)."""
    def val(suffix: str) -> Any:
        entry = after.get((p + suffix).encode())
        return entry[1] if entry else None

    receipts = dict(val("receipts") or [])
    trash_auth = dict(val("trash_authority") or [])
    trash_rcpt = dict(val("trash_receipts") or [])
    acl = dict(val("acl") or [])
    reachable = val("reachable") or []
    events = _pairs_from_snapshot(after.get((p + "events").encode()))
    expected_events = [(b"1-%d" % i, payload) for i, payload in enumerate(CRASH_EVENTS, start=1)]
    return (
        val("head") == b"1"
        and events == expected_events
        and val("watermark") == str(CRASH_WATERMARK).encode()
        and receipts.get(b"rcpt-crash") == b"1"
        and b"obj-1" in reachable and b"obj-2" in reachable
        and trash_auth.get(b"te-1") == b"1"
        and trash_rcpt.get(b"trr-1") == b"1"
        and acl.get(b"rule-a") == b"va"
        and b"rule-old" not in acl
    )


def r15e_crash(ctx, srv) -> None:
    spec = srv.spec
    spin = _spin_units(srv, CRASH_SPIN_MS)
    trials: list[dict[str, Any]] = []
    for t in range(2):
        p = _pfx(f"r15e-x{t}-{_hex()}")
        with srv.conn(timeout=60) as setup:
            _full_setup(setup, p)
            setup.call("HSET", p + "acl", "rule-old", "old-value")
            before = _snapshot(setup, p)
        args = _full_args(
            p, "rcpt-crash", spec=spec, spin=spin, objs=["obj-1", "obj-2"],
            trash=("te-1", "0", "1", "trr-1"),
            acl=[("set", "rule-a", "va"), ("del", "rule-old", "")],
            events=list(CRASH_EVENTS), new_wm=CRASH_WATERMARK,
        )
        beacon = None
        if not spec.supports_lua_time and spec.family != "lavik":
            beacon = srv.conn(timeout=30)
            beacon.call("SUBSCRIBE", p + "notify:spin")
        inflight_conn = srv.conn(timeout=120)
        inflight_conn.send(*args)
        try:
            if beacon is not None:
                msg = beacon.read_reply()
                if not (isinstance(msg, list) and len(msg) >= 3 and msg[2] == b"started"):
                    raise TimeoutError(f"unexpected spin beacon reply: {msg!r}")
                # Script has provably executed INCR head + event writes and entered spin;
                # inspect head from a fresh connection to record isolation behavior before killing.
                try:
                    with srv.conn(timeout=0.5) as probe:
                        seen_head = probe.call_raw("GET", p + "head")
                    if seen_head == b"1":
                        observation = "spin beacon received; dirty read head=1 (uncommitted write visible)"
                    else:
                        observation = f"spin beacon received; concurrent GET head={show(seen_head)} (no dirty read)"
                except TimeoutError:
                    observation = "spin beacon received; concurrent GET head blocked"
                in_flight = True
            else:
                observation = _observe_inflight(srv, p, inflight_conn)
                in_flight = True
        except TimeoutError as exc:
            observation = f"not observed within 30s ({exc})"[:200]
            in_flight = False
        finally:
            if beacon is not None:
                beacon.close()
        inflight_conn.settimeout(0.01)
        try:
            early = inflight_conn.read_reply()
            reply_readable, reply_text = True, show(early)
        except TimeoutError:
            reply_readable, reply_text = False, None
        srv.kill9()
        inflight_conn.close()
        srv.restart()
        with srv.conn(timeout=30) as c2:
            after = _snapshot(c2, p)
        confirmed = in_flight and not reply_readable
        complete = _crash_complete(after, p)
        trials.append({
            "trial": t + 1, "in_flight_observed": in_flight, "observation": observation,
            "reply_readable_before_kill": reply_readable, "reply_text": reply_text,
            "confirmed_in_flight": confirmed, "state_complete": complete,
            "diff": _diff_state(before, after),
        })

    # FAIL only for a confirmed in-flight kill that left partial state. A trial that
    # was not confirmed (observer timeout, or reply readable) cannot prove anything;
    # a diff equal to the complete publication is not partial.
    partial = [tr for tr in trials if tr["confirmed_in_flight"] and tr["diff"] and not tr["state_complete"]]
    all_confirmed = all(tr["confirmed_in_flight"] for tr in trials)
    status = "FAIL" if partial else ("PASS" if all_confirmed else "LIMIT")
    parts = []
    for tr in trials:
        if not tr["diff"]:
            state = "no state change after restart"
        elif tr["state_complete"]:
            state = "complete publication state after restart (not partial)"
        elif tr["confirmed_in_flight"]:
            state = "PARTIAL state after restart, changed keys: " + ", ".join(tr["diff"])
        else:
            state = "state changed but kill not confirmed in flight (inconclusive)"
        parts.append(f"trial {tr['trial']}: in-flight={tr['observation']} (confirmed={tr['confirmed_in_flight']}); "
                     f"EVAL reply readable before kill={tr['reply_readable_before_kill']}; {state}")
    ctx.record("R1.5e-crash", srv, status, "; ".join(parts) + _dialect_note(spec), trials=trials,
               spin_units=spin)


# ---------------------------------------------------------------- R1.5e-notify-acl

NOTIFY_USER = "pub"
# Probe-local password of a throwaway ACL user created inside the test container.
NOTIFY_PASSWORD = "pub-test-only"


def _notify_args(p: str, receipt: str, chan: str, objs: list[str], events: list[bytes]) -> dict[str, Any]:
    return dict(
        objs=objs, events=events, channel=chan,
        trash=("te-1", "0", "1", "trr-" + receipt),
        acl=[("set", "rule-a", "va")],
    )


def r15e_notify_acl(ctx, srv) -> None:
    spec = srv.spec
    chan = _pfx(f"r15e-n-{_hex()}") + "notify"
    with srv.conn(60) as admin:
        try:
            admin.call("ACL", "SETUSER", NOTIFY_USER, "on", ">" + NOTIFY_PASSWORD, "resetchannels", "~*", "+@all", "-@dangerous")
        except RespError as exc:
            # Garnet rejects resetchannels; a new ACL user starts without channel permissions there.
            try:
                admin.call("ACL", "SETUSER", NOTIFY_USER, "on", ">" + NOTIFY_PASSWORD, "~*", "+@all", "-@dangerous")
            except RespError as exc2:
                ctx.record("R1.5e-notify-acl", srv, "LIMIT",
                           f"ACL SETUSER rejected: {exc.message}; retry without resetchannels: {exc2.message}"
                           f"{_dialect_note(spec)}")
                return
        pc = Conn("127.0.0.1", srv.host_port, timeout=60, username=NOTIFY_USER, password=NOTIFY_PASSWORD)
        try:
            whoami = pc.call("ACL", "WHOAMI")
            plain = pc.call_raw("PUBLISH", chan, "1")
            plain_text = show(plain)

            # (a) hazard: old script, PUBLISH raises after the writes.
            hp = _pfx(f"r15e-nh-{_hex()}")
            _full_setup(admin, hp)
            hb = _snapshot(admin, hp)
            hres = _full_publish(pc, hp, "rcpt-h", spec=spec, script=HAZARD_PUBLISH_LUA,
                                 **_notify_args(hp, "rcpt-h", chan, ["o-h"], [b"ev-h"]))
            ha = _snapshot(admin, hp)
            hdiff = _diff_state(hb, ha)
            persisted = admin.call("GET", hp + "head") == b"1" and admin.call(
                "HGET", hp + "receipts", "rcpt-h") == b"1"
            if isinstance(hres, RespError) and persisted:
                hazard_obs = (f"HAZARD reproduced: hazard script replied error({hres.message}) after writes; "
                              f"head/events/receipts/reachable persisted (no rollback)")
            elif isinstance(hres, RespError):
                hazard_obs = f"hazard script errored ({hres.message}) before any write persisted"
            else:
                hazard_obs = (f"hazard did not reproduce: PUBLISH inside the script was not denied "
                              f"(reply {show(hres)})")
            ctx.record(
                "R1.5e-notify-acl-hazard", srv, "INFO",
                f"plain PUBLISH as {whoami!r} -> {plain_text}; {hazard_obs}{_dialect_note(spec)}",
                plain_publish=plain_text, hazard_reply=show(hres), state_diff=hdiff,
            )

            # (b) fixed script: the version must be returned and state complete.
            fp = _pfx(f"r15e-nf-{_hex()}")
            _full_setup(admin, fp)
            fres = _full_publish(pc, fp, "rcpt-f", spec=spec,
                                 **_notify_args(fp, "rcpt-f", chan, ["o-f"], [b"ev-f1", b"ev-f2", b"ev-f3"]))
            after_first = _snapshot(admin, fp)
            dres = _full_publish(pc, fp, "rcpt-f", spec=spec,
                                 **_notify_args(fp, "rcpt-f", chan, ["o-retry"], [b"retry"]))
            after_dup = _snapshot(admin, fp)
            version_ok = _is_ok(fres) and fres[1] == 1
            notify_failed = version_ok and len(fres) == 3 and isinstance(fres[2], bytes) \
                and fres[2].startswith(b"notify-failed:")
            state = {
                "head=1": admin.call("GET", fp + "head") == b"1",
                "events exact (ids 1-1..1-3, payloads ev-f1..ev-f3)": _read_events(admin, fp + "events", spec) == [
                    (b"1-%d" % i, b"ev-f%d" % i) for i in (1, 2, 3)],
                "receipt->1": admin.call("HGET", fp + "receipts", "rcpt-f") == b"1",
                "reachable o-f": admin.call("SISMEMBER", fp + "reachable", "o-f") == 1,
                "trash_authority te-1=1": admin.call("HGET", fp + "trash_authority", "te-1") == b"1",
                "trash_receipts trr-rcpt-f=1": admin.call("HGET", fp + "trash_receipts", "trr-rcpt-f") == b"1",
                "acl rule-a=va": admin.call("HGET", fp + "acl", "rule-a") == b"va",
            }
            dup_ok = dres == [b"duplicate", 1]
            dup_zero_writes = after_first == after_dup
            complete = all(state.values())
            fixed_obs = (f"ACL user reply={show(fres)}; state complete={complete}; "
                         f"duplicate retry={show(dres)} zero_writes={dup_zero_writes}")
            if not (version_ok and complete and dup_ok and dup_zero_writes):
                status = "FAIL"
            elif notify_failed:
                status = "PASS"
            else:
                status = "LIMIT"
                fixed_obs += "; notify did not fail inside the script, so the denial path was not exercised"
            ctx.record(
                "R1.5e-notify-acl", srv, status, fixed_obs + _dialect_note(spec),
                fixed_reply=show(fres), duplicate_reply=show(dres), state=state,
                hazard_persisted=persisted,
            )
        finally:
            pc.close()


def _run_notify(ctx, spec: ServerSpec) -> None:
    if not spec.supports_acl:
        ctx.record("R1.5e-notify-acl", spec, "INFO",
                   "not applicable: server does not support Redis ACL channel permissions")
        return
    with ctx.server(spec, extra_args=spec.acl_extra_args) as srv:
        _guard(ctx, "R1.5e-notify-acl", srv, lambda: r15e_notify_acl(ctx, srv))


# ---------------------------------------------------------------- R1.8 bare MSET

MSET_KEYS = 64
MSET_ROUNDS = 500
MSET_READ_LUA = "local out = {} for i = 1, #KEYS do out[i] = redis.call('GET', KEYS[i]) end return out"


def r18_mset(ctx, srv, *, transactional: bool) -> None:
    """Torn-read probe: a writer flips 64 keys between all-A and all-B; a reader samples them in one EVAL."""
    name = "R1.8-mset-control" if transactional else "R1.8-mset"
    p = f"r18:{_hex()}:"
    keys = [f"{p}mset:{i}" for i in range(MSET_KEYS)]

    def pairs(value: str) -> list[str]:
        return [x for k in keys for x in (k, value)]

    with srv.conn(60) as setup:
        setup.call("MSET", *pairs("A"))
    writer_errors: list[str] = []

    def write_loop() -> None:
        try:
            with srv.conn(120) as w:
                for i in range(MSET_ROUNDS):
                    args = ["MSET", *pairs("B" if i % 2 == 0 else "A")]
                    if transactional:
                        replies = w.pipeline([("MULTI",), tuple(args), ("EXEC",)])
                        if not isinstance(replies[-1], list):
                            writer_errors.append(f"EXEC at round {i}: {show(replies[-1])}")
                            return
                    else:
                        w.call(*args)
        except BaseException as exc:
            writer_errors.append(repr(exc))

    samples = torn = 0
    example: list[bytes] = []
    deadline = time.monotonic() + 300
    with srv.conn(60) as reader:
        writer = threading.Thread(target=write_loop, daemon=True)
        writer.start()
        try:
            while writer.is_alive() and time.monotonic() < deadline:
                values = reader.call("EVAL", MSET_READ_LUA, str(MSET_KEYS), *keys)
                samples += 1
                seen = sorted(set(values))
                if len(seen) > 1:
                    torn += 1
                    example = example or seen
        finally:
            writer.join(timeout=300)

    if writer_errors:
        status = "FAIL"
    elif samples == 0:
        status = "LIMIT"
    elif transactional:
        status = "PASS" if torn == 0 else "FAIL"
    else:
        status = "INFO"
    if transactional:
        verdict = ("MULTI/MSET/EXEC control: no torn reads" if torn == 0
                   else f"MULTI/MSET/EXEC control shows {torn} torn reads (control broken)")
    elif torn:
        verdict = f"bare MSET is NOT atomic: {torn}/{samples} single-EVAL reads saw a mix of A and B"
    else:
        verdict = f"bare MSET: 0/{samples} torn reads in this run (not proof of atomicity)"
    ctx.record(
        name, srv, status,
        f"{MSET_KEYS} keys x {MSET_ROUNDS} toggles, {'MULTI/MSET/EXEC writer' if transactional else 'bare MSET writer'}; "
        f"{verdict}; writer errors={writer_errors[:3]}{_dialect_note(srv.spec)}",
        samples=samples, torn=torn, example_mixed_values=show(example), writer_errors=writer_errors,
    )


# ---------------------------------------------------------------- EloqKV native BEGIN/COMMIT/ROLLBACK

ACID_KEYS = 5000


def _acid_refused(ctx, rid: str, srv, reply: Any) -> bool:
    """Records and returns True when native BEGIN is refused on this server."""
    if not isinstance(reply, RespError):
        return False
    ctx.record(rid, srv, "UNSUPPORTED" if _unsupported(reply.message) else "FAIL", f"BEGIN: {show(reply)}")
    return True


def r11_acid(ctx, srv) -> None:
    p = f"r11a:{_hex()}:"
    with srv.conn(30) as c:
        begin = c.call_raw("BEGIN")
        if _acid_refused(ctx, "R1.1-acid", srv, begin):
            return
        writes = [c.call_raw("SET", p + "a", "1"), c.call_raw("LPUSH", p + "a", "x"),
                  c.call_raw("SET", p + "b", "2")]
        commit = c.call_raw("COMMIT")
        a, b = c.call_raw("GET", p + "a"), c.call_raw("GET", p + "b")
    applied_a, applied_b = a == b"1", b == b"2"
    if applied_a and applied_b:
        status, verdict = "INFO", "both SETs committed although LPUSH hit WRONGTYPE (no rollback of the failed command)"
    elif not applied_a and not applied_b:
        status, verdict = "PASS", "nothing persisted: the transaction rolled back all writes"
    else:
        status, verdict = "FAIL", "partial: only one of the two SETs persisted (atomicity broken)"
    ctx.record(
        "R1.1-acid", srv, status,
        f"BEGIN -> SET a=1, LPUSH a x, SET b=2 -> COMMIT: begin={show(begin)}; writes={show(writes)}; "
        f"commit={show(commit)}; GET a={show(a)}; GET b={show(b)}; {verdict}",
        begin=show(begin), writes=show(writes), commit=show(commit), get_a=show(a), get_b=show(b),
    )


def r12_acid(ctx, srv) -> None:
    p = f"r12a:{_hex()}:"
    with srv.conn(30) as c:
        before = _snapshot(c, p)
        begin = c.call_raw("BEGIN")
        if _acid_refused(ctx, "R1.2-acid", srv, begin):
            return
        writes = [c.call_raw("SET", p + "a", "1"), c.call_raw("SET", p + "b", "2")]
        rollback = c.call_raw("ROLLBACK")
        after = _snapshot(c, p)
    ok = after == before
    ctx.record(
        "R1.2-acid", srv, "PASS" if ok else "FAIL",
        f"BEGIN -> SET a=1, SET b=2 -> ROLLBACK: writes={show(writes)}; rollback={show(rollback)}; "
        f"snapshot before==after={ok} (keys before={len(before)}, after={len(after)})",
        begin=show(begin), rollback=show(rollback), before=len(before), after=len(after),
    )


def r13_acid(ctx, srv) -> None:
    rounds = 50
    p = f"r13a:{_hex()}:"
    rev, rcpt = p + "rev", p + "rcpt"
    with srv.conn(30) as setup:
        setup.call("SET", rev, "0")
    barrier = threading.Barrier(2, timeout=60)
    # Per round: (commit reply, wrote, BEGIN reply, GET reply, SET reply, HSET reply).
    rows: dict[int, list[tuple[Any, bool, Any, Any, Any, Any]]] = {0: [], 1: []}
    errors: list[str] = []

    def racer(tid: int) -> None:
        try:
            with srv.conn(timeout=120) as w:
                for r in range(rounds):
                    barrier.wait()
                    begin = w.call_raw("BEGIN")
                    seen = w.call_raw("GET", rev)
                    wrote = seen == str(r).encode()
                    set_r, hset_r = None, None
                    if wrote:
                        set_r = w.call_raw("SET", rev, str(r + 1))
                        hset_r = w.call_raw("HSET", rcpt, f"{tid}-{r}", "1")
                    commit = w.call_raw("COMMIT")
                    rows[tid].append((commit, wrote, begin, seen, set_r, hset_r))
        except BaseException as exc:
            errors.append(f"racer {tid}: {exc!r}")
            barrier.abort()

    threads = [threading.Thread(target=racer, args=(t,)) for t in (0, 1)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=500)
    if any(t.is_alive() for t in threads):
        ctx.record("R1.3-acid", srv, "FAIL", "racer did not finish within 500s", errors=errors)
        return
    begins = [row[2] for t in (0, 1) for row in rows[t]]
    refused = next((b for b in begins if isinstance(b, RespError)), None)
    if refused is not None and _acid_refused(ctx, "R1.3-acid", srv, refused):
        return
    with srv.conn(30) as c:
        final = c.call_raw("GET", rev)
        receipts = c.call_raw("HLEN", rcpt)
    complete = not errors and all(len(rows[t]) == rounds for t in (0, 1))
    winners = [sum(1 for t in (0, 1) if not isinstance(rows[t][r][0], RespError) and rows[t][r][1])
               for r in range(rounds)] if complete else []
    histogram = {n: winners.count(n) for n in sorted(set(winners))}
    commit_errors = sorted({show(rows[t][r][0])[:120] for t in (0, 1) for r in range(rounds)
                            if isinstance(rows[t][r][0], RespError)})[:5]
    write_errors = sorted({
        f"{op}:{show(rep)[:100]}"
        for t in (0, 1) for r in range(rounds)
        for op, rep in (("SET", rows[t][r][4]), ("HSET", rows[t][r][5]))
        if isinstance(rep, RespError)
    })[:5]
    seen_sample = [show(rows[t][r][3]) for t in (0, 1) for r in range(min(3, len(rows[t])))]
    ok = (
        bool(winners)
        and all(w == 1 for w in winners)
        and final == str(rounds).encode()
        and receipts == rounds
        and not write_errors
    )
    ctx.record(
        "R1.3-acid", srv, "PASS" if ok else "FAIL",
        f"{rounds} rounds x 2 native-tx racers (BEGIN, GET rev, SET+HSET if rev matched, COMMIT): "
        f"committed winners per round {histogram}; final rev={show(final)} (expected {rounds}); "
        f"receipts={show(receipts)} (expected {rounds}); write errors={write_errors}; "
        f"commit errors={commit_errors}; GET inside tx sample={seen_sample}; worker errors={errors}",
        histogram=histogram, final=show(final), receipts=show(receipts), write_errors=write_errors,
        commit_errors=commit_errors, worker_errors=errors,
    )


def _acid_writes(p: str) -> list[tuple[str, ...]]:
    return [("BEGIN",), ("SET", p + "marker", "1"), *[("SET", f"{p}k{i}", "v") for i in range(ACID_KEYS)]]


def _count_keys(c, prefix: str) -> int:
    assert not any(ch in prefix for ch in "*?[]\\"), "prefix must be glob-safe"
    keys: set[bytes] = set()
    cursor: Any = "0"
    while True:
        cursor, batch = c.call("SCAN", cursor, "MATCH", prefix + "*", "COUNT", "1000")
        keys.update(batch)
        if cursor in (b"0", "0"):
            return len(keys)


def r15e_acid_crash(ctx, srv) -> None:
    trials: list[dict[str, Any]] = []
    for t in (1, 2):
        p = f"r15ea{t}-{_hex()}:"
        commit_sent = t == 2
        c = srv.conn(timeout=120)
        try:
            replies = c.pipeline(_acid_writes(p))
            if _acid_refused(ctx, "R1.5e-acid-crash", srv, replies[0]):
                return
            if commit_sent:
                c.send("COMMIT")  # reply is not awaited: the kill races the commit
            readable = _reply_readable(c) if commit_sent else False
            srv.kill9()
        finally:
            c.close()
        srv.restart()
        with srv.conn(timeout=30) as c2:
            survived = _count_keys(c2, p)
        trials.append({
            "trial": t, "commit_sent": commit_sent, "write_errors": sum(isinstance(r, RespError) for r in replies[1:]),
            "commit_reply_readable_before_kill": readable, "keys_survived": survived,
        })

    t1, t2 = trials
    total = ACID_KEYS + 1  # marker + 5000 keys
    ok = t1["keys_survived"] == 0 and t2["keys_survived"] in (0, total)
    ctx.record(
        "R1.5e-acid-crash", srv, "PASS" if ok else "FAIL",
        f"trial 1: BEGIN + {total} writes, SIGKILL before COMMIT -> {t1['keys_survived']} keys survived (expected 0); "
        f"trial 2: same batch + COMMIT sent, SIGKILL -> {t2['keys_survived']} keys survived "
        f"(all-or-nothing: 0 or {total}); COMMIT reply readable before kill={t2['commit_reply_readable_before_kill']}",
        trials=trials,
    )


def _run_acid(ctx, spec: ServerSpec) -> None:
    with ctx.server(spec) as srv:
        _guard(ctx, "R1.1-acid", srv, lambda: r11_acid(ctx, srv))
        _guard(ctx, "R1.2-acid", srv, lambda: r12_acid(ctx, srv))
        _guard(ctx, "R1.3-acid", srv, lambda: r13_acid(ctx, srv))
    # Kills the server, so it runs last in its own lifetime.
    with ctx.server(spec) as srv:
        _guard(ctx, "R1.5e-acid-crash", srv, lambda: r15e_acid_crash(ctx, srv))


# ---------------------------------------------------------------- entry

def _r15e_group(ctx, srv) -> None:
    _conn_probe(ctx, "R1.5e-success", srv, r15e_success, timeout=120)
    _conn_probe(ctx, "R1.5e-fences", srv, r15e_fences, timeout=120)
    _conn_probe(ctx, "R1.5e-concurrency", srv, r15e_concurrency, timeout=120)


def _run_mset(ctx, srv) -> None:
    if srv.spec.family not in ("garnet", "eloqkv", "lavik"):
        return
    _guard(ctx, "R1.8-mset", srv, lambda: r18_mset(ctx, srv, transactional=False))
    _guard(ctx, "R1.8-mset-control", srv, lambda: r18_mset(ctx, srv, transactional=True))


def _run_durable(ctx, spec: ServerSpec) -> None:
    """Every probe on the server's durable profile."""
    with ctx.server(spec) as srv:
        _guard(ctx, "R1.1", srv, lambda: r11(ctx, srv))
        _guard(ctx, "R1.2", srv, lambda: r12(ctx, srv))
        _guard(ctx, "R1.3", srv, lambda: r13(ctx, srv))
        _guard(ctx, "R1.4", srv, lambda: r14(ctx, srv))
    with ctx.server(spec) as srv:
        _conn_probe(ctx, "R1.5a", srv, r15a)
        _conn_probe(ctx, "R1.5b", srv, r15b)
        _conn_probe(ctx, "R1.5c", srv, r15c)
        _conn_probe(ctx, "R1.5d", srv, r15d)
        _guard(ctx, "R1.6", srv, lambda: r16(ctx, srv))
        if not spec.supports_lua_time:
            _guard(ctx, "R1.5a-time", srv, lambda: r15a_time(ctx, srv))
    with ctx.server(spec) as srv:
        _r15e_group(ctx, srv)
    with ctx.server(spec) as srv:
        _guard(ctx, "R1.7a", srv, lambda: r17a(ctx, srv))
        _guard(ctx, "R1.7b", srv, lambda: r17b(ctx, srv))
        _guard(ctx, "R1.7c/d", srv, lambda: r17cd(ctx, srv))
    with ctx.server(spec) as srv:
        _guard(ctx, "R1.7e", srv, lambda: r17e(ctx, srv))
    with ctx.server(spec) as srv:
        _run_mset(ctx, srv)
    # Crash test kills the container, so it runs last in its own server lifetime.
    with ctx.server(spec) as srv:
        _guard(ctx, "R1.5e-crash", srv, lambda: r15e_crash(ctx, srv))
    _run_notify(ctx, spec)
    if spec.supports_acid_tx:
        _run_acid(ctx, spec)


def _run_garnet_notx(ctx, spec: ServerSpec) -> None:
    """Control profile without --lua-transaction-mode: the probes the brief asks to run on both."""
    with ctx.server(spec, "aof-wait-notx") as srv:
        _guard(ctx, "R1.4", srv, lambda: r14(ctx, srv))
        _conn_probe(ctx, "R1.5e-concurrency", srv, r15e_concurrency, timeout=120)
        _guard(ctx, "R1.6", srv, lambda: r16(ctx, srv))
        _run_mset(ctx, srv)
    with ctx.server(spec, "aof-wait-notx") as srv:
        _guard(ctx, "R1.5e-crash", srv, lambda: r15e_crash(ctx, srv))


def run(ctx) -> None:
    for spec in ctx.servers:
        _run_durable(ctx, spec)
        if spec.family == "garnet":
            _run_garnet_notx(ctx, spec)
