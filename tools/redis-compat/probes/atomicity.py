"""SFS-1040 atomicity probes: transactions, Lua semantics, fenced publication, script limits.

Requirements R1.1-R1.7 from the feasibility brief. Each server gets its own
containers (durable profile). Unsupported commands are recorded as
UNSUPPORTED with the server's error text; other server errors are FAIL.
"""

from __future__ import annotations

import secrets
import select
import threading
import time
import traceback
from typing import Any, Callable

from harness import wait_until  # noqa: F401  (kept for the documented harness API)
from resp import ConnectionClosed, RespError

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

BUSY_LUA = r"""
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


def _server_now_ms(c) -> int:
    secs, usecs = c.call("TIME")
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


def _publish(c, p: str, receipt: str, *, objects=(), events=(), fmt: str = "3", caps: int = 3,
             epoch: str = "7", session: str = "s1", token: str = "tok-1") -> Any:
    args: list[Any] = [
        "EVAL", PUBLISH_LUA, "0", p, fmt, str(caps), epoch, session, token, receipt,
        str(len(objects)), *objects, str(len(events)), *events,
    ]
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
    p = f"r15a:{_hex()}:"
    _r15_setup(c, p)
    res = _publish(c, p, "rcpt-1", objects=["obj-1", "obj-2"], events=[b"ev-1", b"ev-2"])
    head = c.call("GET", p + "head")
    entries = c.call("XRANGE", p + "events", "-", "+")
    receipt = c.call("HGET", p + "receipts", "rcpt-1")
    reach = [c.call("SISMEMBER", p + "reachable", o) for o in ("obj-1", "obj-2")]
    wm = c.call("GET", p + "watermark")
    checks = {
        "reply ok,1": res == [b"ok", 1],
        "head=1": head == b"1",
        "stream ids": [e[0] for e in entries] == [b"1-1", b"1-2"],
        "stream payloads": [e[1] for e in entries] == [[b"p", b"ev-1"], [b"p", b"ev-2"]],
        "receipt->1": receipt == b"1",
        "reachable": reach == [1, 1],
        "watermark=1": wm == b"1",
    }
    ok = all(checks.values())
    ctx.record(
        "R1.5a", srv, "PASS" if ok else "FAIL",
        f"success publication reply={show(res)}; checks={checks}",
        reply=show(res), entries=show(entries), checks=checks,
    )


def r15b(ctx, srv, c) -> None:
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
        res = _publish(c, p, "rcpt-fence", events=[b"should-not-write"], **{
            k: v for k, v in pub_kw.items() if k != "objects"}, objects=pub_kw.get("objects", []))
        after = _snapshot(c, p)
        refused = isinstance(res, RespError) and res.message.startswith("FENCED")
        unchanged = before == after
        all_ok = all_ok and refused and unchanged
        results.append({"case": label, "reply": show(res), "refused": refused,
                        "zero_writes": unchanged, "keys_before": len(before)})
    ctx.record(
        "R1.5b", srv, "PASS" if all_ok else "FAIL",
        "; ".join(f"{r['case']}: refused={r['refused']} zero_writes={r['zero_writes']} ({r['reply']})"
                  for r in results),
        cases=results,
    )


def r15c(ctx, srv, c) -> None:
    p = f"r15c:{_hex()}:"
    _r15_setup(c, p)
    first = _publish(c, p, "rcpt-dup", objects=["o1"], events=[b"first"])
    before = _snapshot(c, p)
    second = _publish(c, p, "rcpt-dup", objects=["o2"], events=[b"second"])
    after = _snapshot(c, p)
    ok = first == [b"ok", 1] and second == [b"duplicate", 1] and before == after
    ctx.record(
        "R1.5c", srv, "PASS" if ok else "FAIL",
        f"first={show(first)}; duplicate receipt={show(second)}; zero new writes={before == after}",
        first=show(first), second=show(second), zero_writes=before == after,
    )


def r15d(ctx, srv, c) -> None:
    p = f"r15d:{_hex()}:"
    _r15_setup(c, p)
    all_bytes = bytes(range(256))
    payloads = [bytes([b]) for b in range(256)] + [all_bytes, all_bytes[::-1], b"\x00" * 16]
    res = _publish(c, p, "rcpt-bin", objects=["obin"], events=payloads)
    entries = c.call("XRANGE", p + "events", "-", "+")
    ids_ok = [e[0] for e in entries] == [f"1-{i}".encode() for i in range(1, len(payloads) + 1)]
    values = [e[1][1] for e in entries]
    fields_ok = all(e[1][0] == b"p" for e in entries)
    mismatches = [i for i, (got, want) in enumerate(zip(values, payloads)) if got != want]
    ok = res == [b"ok", 1] and len(entries) == len(payloads) and ids_ok and fields_ok and not mismatches
    ctx.record(
        "R1.5d", srv, "PASS" if ok else "FAIL",
        f"{len(payloads)} binary events (all 0x00..0xff single bytes, full 256-byte sequences, "
        f"zero-padded); round-trip exact={not mismatches and len(entries) == len(payloads)}; "
        f"ids 1-1..1-{len(payloads)}={ids_ok}; mismatches={mismatches[:5]}",
        reply=show(res), count=len(entries), mismatch_indices=mismatches[:20],
    )


# ---------------------------------------------------------------- R1.6

def r16(ctx, srv) -> None:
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
                        c, p, f"t{tid}-{i}", objects=[f"o{tid}-{i}"],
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
        xlen = c.call("XLEN", p + "events")
        entries = c.call("XRANGE", p + "events", "-", "+")
        receipts = c.call("HLEN", p + "receipts")
        reach = c.call("SCARD", p + "reachable")
    flat = [r for lst in replies.values() for r in lst]
    not_ok = [show(r) for r in flat if not (isinstance(r, list) and r[0] == b"ok")]
    versions = sorted(r[1] for r in flat if isinstance(r, list) and r[0] == b"ok")
    ids = [e[0] for e in entries]
    id_versions = sorted({int(i.split(b"-")[0]) for i in ids})
    checks = {
        "no errors": not errors,
        "all publications ok": not not_ok and len(flat) == 2 * per_thread,
        "head==600": head == b"600",
        "versions dense 1..600": versions == list(range(1, 2 * per_thread + 1)),
        "stream XLEN==1200": xlen == 4 * per_thread,
        "stream ids unique": len(set(ids)) == len(ids),
        "stream version set 1..600": id_versions == list(range(1, 2 * per_thread + 1)),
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
        f"head={show(head)}; receipts={receipts}; XLEN={xlen}; errors={sum(err_kinds.values())}; checks={checks}",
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


def r17e(ctx, srv) -> None:
    attempts: list[dict[str, Any]] = []
    outcome = None
    for attempt in range(3):
        a = srv.conn(timeout=120)
        b = srv.conn(timeout=60)
        entry: dict[str, Any] = {"attempt": attempt}
        try:
            a.send("EVAL", BUSY_LUA, "0", "8000")
            t0 = time.monotonic()
            pong = b.call_raw("PING")
            entry["ping_reply"] = show(pong)
            entry["ping_latency_s"] = round(time.monotonic() - t0, 3)
            # Readable now means the EVAL already finished (PING was served after it).
            finished = bool(select.select([a.sock], [], [], 0)[0])
            entry["eval_finished_before_ping_returned_check"] = finished
            if isinstance(pong, RespError) and "BUSY" in pong.message:
                outcome = "BUSY"
            elif finished and entry["ping_latency_s"] >= 1.0:
                outcome = "BLOCKED"
            elif not finished:
                outcome = "CONCURRENT"
            else:
                outcome = None  # PING ordered before EVAL started: retry
            if outcome in ("BUSY", "CONCURRENT"):
                entry["kill_reply"] = show(_script_kill(srv))
            entry["eval_reply"] = show(a.read_reply())
        finally:
            a.close()
            b.close()
        attempts.append(entry)
        if outcome:
            break

    if outcome == "BUSY":
        status, obs = "INFO", (
            f"second client PING during 8s read-only EVAL got {attempts[-1]['ping_reply']} after "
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
        status, obs = "LIMIT", "inconclusive: PING was ordered before EVAL started in all 3 attempts"
    ctx.record("R1.7e", srv, status, obs, attempts=attempts, outcome=outcome)


def _script_kill(srv) -> Any:
    with srv.conn(10) as k:
        return k.call_raw("SCRIPT", "KILL")


# ---------------------------------------------------------------- entry

def run(ctx) -> None:
    for spec in ctx.servers:
        with ctx.server(spec) as srv:
            _guard(ctx, "R1.1", srv, lambda: r11(ctx, srv))
            _guard(ctx, "R1.2", srv, lambda: r12(ctx, srv))
            _guard(ctx, "R1.3", srv, lambda: r13(ctx, srv))
            _guard(ctx, "R1.4", srv, lambda: r14(ctx, srv))
        with ctx.server(spec) as srv:
            def sub(label: str, fn: Callable[..., None]) -> None:
                def inner() -> None:
                    with srv.conn(60) as c:
                        fn(ctx, srv, c)
                _guard(ctx, label, srv, inner)

            sub("R1.5a", r15a)
            sub("R1.5b", r15b)
            sub("R1.5c", r15c)
            sub("R1.5d", r15d)
            _guard(ctx, "R1.6", srv, lambda: r16(ctx, srv))
        with ctx.server(spec) as srv:
            _guard(ctx, "R1.7a", srv, lambda: r17a(ctx, srv))
            _guard(ctx, "R1.7b", srv, lambda: r17b(ctx, srv))
            _guard(ctx, "R1.7c/d", srv, lambda: r17cd(ctx, srv))
        with ctx.server(spec) as srv:
            _guard(ctx, "R1.7e", srv, lambda: r17e(ctx, srv))
