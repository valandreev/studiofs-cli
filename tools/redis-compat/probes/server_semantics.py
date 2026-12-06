"""SFS-1040 server-semantics probes R4.1-R4.8.

Covers Lua access to server TIME, server-clock leases with fencing tokens, key
TTL visibility, PEXPIRE precision, SELECT/namespaces, capability visibility
under a restricted ACL, WAITAOF durability acknowledgements, and shared/exclusive
lock leases with generation counters.

Each requirement block runs in its own fresh container (durable profile unless
noted). Probe-local readiness and requirepass handling live in ``_server``.
"""

from __future__ import annotations

import contextlib
import statistics
import sys
import time
import traceback
from typing import Any, Callable

from harness import wait_until
from resp import Conn, ConnectionClosed, RespError

# --------------------------------------------------------------------------
# Lua scripts
# --------------------------------------------------------------------------

TIME_SCRIPT = "local t=redis.call('TIME'); redis.call('SET',KEYS[1],t[1]..'.'..t[2]); return t"

# Server-clock now in ms, from TIME inside the script.
_NOW = """
local t = redis.call('TIME')
local now = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
"""

# ARGV: holder, ttl_ms. Returns {'acquired', token, expiry_ms, now_ms} or {'held', holder, expiry_ms, now_ms}.
ACQUIRE_LUA = _NOW + """
local exp = redis.call('HGET', KEYS[1], 'expiry_ms')
if (not exp) or tonumber(exp) <= now then
  local token = redis.call('HINCRBY', KEYS[1], 'token', 1)
  local new_exp = now + tonumber(ARGV[2])
  redis.call('HSET', KEYS[1], 'holder', ARGV[1], 'expiry_ms', new_exp)
  return {'acquired', token, new_exp, now}
end
return {'held', redis.call('HGET', KEYS[1], 'holder'), tonumber(exp), now}
"""

# ARGV: token, holder, ttl_ms. Returns new expiry_ms, or 0 when refused.
RENEW_LUA = _NOW + """
local tok = redis.call('HGET', KEYS[1], 'token')
local holder = redis.call('HGET', KEYS[1], 'holder')
local exp = redis.call('HGET', KEYS[1], 'expiry_ms')
if tok == ARGV[1] and holder == ARGV[2] and exp and tonumber(exp) > now then
  local new_exp = now + tonumber(ARGV[3])
  redis.call('HSET', KEYS[1], 'expiry_ms', new_exp)
  return new_exp
end
return 0
"""

# KEYS: lease, payload. ARGV: token, value. Returns 1 when the token is the live lease, else 0.
PUBLISH_LUA = _NOW + """
local tok = redis.call('HGET', KEYS[1], 'token')
local exp = redis.call('HGET', KEYS[1], 'expiry_ms')
if tok == ARGV[1] and exp and tonumber(exp) > now then
  redis.call('SET', KEYS[2], ARGV[2])
  return 1
end
return 0
"""

# KEYS: lock. ARGV: op ('acquire_s' | 'acquire_x' | 'release'), holder, ttl_ms.
# Holders are fields 's:<id>' (shared) and 'x:<id>' (exclusive) holding their expiry_ms.
# 'gen' bumps on every holder removal (release or server-clock expiry).
LOCK_LUA = _NOW + """
local key = KEYS[1]
local op, holder = ARGV[1], ARGV[2]
local ttl = tonumber(ARGV[3] or '0')
local shared, excl = 0, 0
local all = redis.call('HGETALL', key)
for i = 1, #all, 2 do
  local f = all[i]
  local prefix = string.sub(f, 1, 2)
  if prefix == 's:' or prefix == 'x:' then
    if tonumber(all[i + 1]) <= now then
      redis.call('HDEL', key, f)
      redis.call('HINCRBY', key, 'gen', 1)
    elseif prefix == 's:' then
      shared = shared + 1
    else
      excl = excl + 1
    end
  end
end
local gen = tonumber(redis.call('HGET', key, 'gen') or '0')
if op == 'acquire_s' then
  if excl > 0 then return {'refused', gen} end
  local exp = now + ttl
  redis.call('HSET', key, 's:' .. holder, exp)
  return {'granted', gen, exp, now}
elseif op == 'acquire_x' then
  if excl > 0 or shared > 0 then return {'refused', gen} end
  local exp = now + ttl
  redis.call('HSET', key, 'x:' .. holder, exp)
  return {'granted', gen, exp, now}
elseif op == 'release' then
  local n = redis.call('HDEL', key, 's:' .. holder, 'x:' .. holder)
  if n > 0 then gen = redis.call('HINCRBY', key, 'gen', 1) end
  return {'released', gen, n}
end
return {'error', gen}
"""

# KEYS: key. Reads TIME before PEXPIRE, so the returned time is never later than the server's
# expiry base; a key absent before (time + 1000 ms) is therefore expired early. Returns {accepted, sec, usec}.
PEXPIRE_LUA = """
local t = redis.call('TIME')
local r = redis.call('PEXPIRE', KEYS[1], 1000)
return {r, t[1], t[2]}
"""

# KEYS: key. Returns {exists, sec, usec} with the server TIME of this observation.
EXISTS_TIME_LUA = """
local t = redis.call('TIME')
return {redis.call('EXISTS', KEYS[1]), t[1], t[2]}
"""

# --------------------------------------------------------------------------
# Probe-local helpers
# --------------------------------------------------------------------------


def _server_class(ctx) -> type:
    """Harness Server subclass whose readiness check authenticates.

    The harness ``wait_ready`` PINGs without credentials, which Kvrocks answers
    with NOAUTH when ``requirepass`` is set. Subclassing (from the class the
    harness itself uses, so ``ctx.record`` isinstance checks still hold) avoids
    editing harness.py.
    """
    base = sys.modules[type(ctx).__module__].Server

    def wait_ready(self, timeout: float = 60) -> None:
        password = getattr(self, "ready_password", None)

        def ready() -> bool:
            with Conn("127.0.0.1", self.host_port, timeout=2, password=password) as c:
                return c.call("PING") == "PONG"

        wait_until(ready, timeout, f"{self.name} PING")

    return type("_AuthReadyServer", (base,), {"wait_ready": wait_ready})


@contextlib.contextmanager
def _server(ctx, spec, profile: str | None = None, *, extra_args: tuple[str, ...] = (), password: str | None = None):
    srv = _server_class(ctx)(
        spec,
        profile or ctx.durable_profile(spec),
        extra_args=tuple(extra_args),
        run_id=ctx.run_id,
    )
    srv.ready_password = password
    try:
        srv.start()
        yield srv
    finally:
        srv.remove()


def _conn(srv, password: str | None = None, username: str | None = None, timeout: float = 30.0) -> Conn:
    return Conn("127.0.0.1", srv.host_port, timeout=timeout, password=password, username=username)


def _show(value: Any) -> str:
    if isinstance(value, RespError):
        return f"error '{value.message}'"
    if isinstance(value, bytes):
        return repr(value.decode(errors="replace"))
    if isinstance(value, list):
        return "[" + ", ".join(_show(v) for v in value) + "]"
    return repr(value)


def _info_fields(raw: bytes) -> dict[str, str]:
    out: dict[str, str] = {}
    for line in raw.decode(errors="replace").splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k.strip()] = v.strip()
    return out


def _is_unsupported(msg: str) -> bool:
    """True when a server error reply says the command or feature is absent on this server."""
    m = msg.lower()
    return any(
        s in m
        for s in ("unknown command", "unknown subcommand", "not supported", "unsupported", "command is not supported")
    )


def _resp_status(exc: BaseException) -> str:
    """UNSUPPORTED for an unknown-command style error reply; otherwise FAIL (a server finding)."""
    if isinstance(exc, RespError) and _is_unsupported(exc.message):
        return "UNSUPPORTED"
    return "FAIL"


def _block(ctx, reqs: tuple[str, ...], target, body: Callable[[], None]) -> None:
    """Run a container block; a server-level failure is recorded against every requirement in it."""
    try:
        body()
    except (RespError, ConnectionClosed, TimeoutError) as exc:
        for req in reqs:
            ctx.record(req, target, _resp_status(exc), f"block aborted: {type(exc).__name__}: {exc}", error=str(exc))
    except Exception as exc:  # probe bug, not a server finding
        for req in reqs:
            ctx.record(req, target, "ERROR", f"probe bug: {type(exc).__name__}: {exc}", trace=traceback.format_exc())


def _try(ctx, req: str, target, fn: Callable[[], None]) -> None:
    """Run one requirement; a server error reply / lost connection is itself a finding (never an abort)."""
    try:
        fn()
    except (RespError, ConnectionClosed, TimeoutError) as exc:
        ctx.record(req, target, _resp_status(exc), f"aborted: {type(exc).__name__}: {exc}", error=str(exc))
    except Exception as exc:  # probe bug
        ctx.record(req, target, "ERROR", f"probe bug: {type(exc).__name__}: {exc}", trace=traceback.format_exc())


# --------------------------------------------------------------------------
# R4.1  TIME inside Lua
# --------------------------------------------------------------------------


def _r41(ctx, srv) -> None:
    with _conn(srv) as c:
        # Bare TIME first: whether the server has TIME at all decides how to read a Lua failure below.
        outside = c.call_raw("TIME")
        outside_status = "UNSUPPORTED" if isinstance(outside, RespError) and _is_unsupported(outside.message) else "INFO"
        ctx.record("R4.1", srv, outside_status, f"bare TIME outside Lua -> {_show(outside)}", reply=outside)
        t_before = time.time()
        reply = c.call_raw("EVAL", TIME_SCRIPT, 1, "r41:k")
        t_after = time.time()
        if isinstance(reply, RespError):
            # EloqKV rejects redis.call('TIME'); a clean record here keeps the block running.
            ctx.record("R4.1", srv, _resp_status(reply), f"EVAL with redis.call('TIME') -> {_show(reply)}",
                       reply=reply.message)
            return
        stored = c.call("GET", "r41:k")
        client_mid = (t_before + t_after) / 2
        script_t = int(reply[0]) + int(reply[1]) / 1e6
        expected = reply[0] + b"." + reply[1]
        ok = stored == expected
        skew_ms = (script_t - client_mid) * 1000
        if isinstance(outside, list):
            outside_t = int(outside[0]) + int(outside[1]) / 1e6
            script_vs_server_ms = round((outside_t - script_t) * 1000, 3)
            vs_text = f"{script_vs_server_ms:+.1f} ms"
        else:
            script_vs_server_ms = None
            vs_text = "n/a (bare TIME returned an error)"
        ctx.record(
            "R4.1",
            srv,
            "PASS" if ok else "FAIL",
            f"EVAL with TIME then SET then return succeeded; SET value matches script TIME={ok}; "
            f"script TIME minus client clock midpoint {skew_ms:+.1f} ms (EVAL round trip "
            f"{(t_after - t_before) * 1000:.1f} ms); TIME outside script minus script TIME {vs_text}",
            script_reply=reply,
            stored=stored,
            skew_ms=round(skew_ms, 3),
            script_vs_server_ms=script_vs_server_ms,
        )


# --------------------------------------------------------------------------
# R4.2  Server-clock lease with fencing token
# --------------------------------------------------------------------------


def _r42(ctx, srv) -> None:
    ttl = 1500
    lease, payload = "r42:lease", "r42:payload"
    attempts = {"n": 0}

    with _conn(srv) as c:
        c.call("DEL", lease, payload)

        def acquire(holder: str) -> list:
            return c.call("EVAL", ACQUIRE_LUA, 1, lease, holder, ttl)

        def acquire_when_free(holder: str) -> list:
            def attempt():
                attempts["n"] += 1
                r = acquire(holder)
                return r if r[0] == b"acquired" else None

            return wait_until(attempt, 10, f"{holder} acquire after lease expiry")

        def renew(token: int, holder: str) -> int:
            return c.call("EVAL", RENEW_LUA, 1, lease, token, holder, ttl)

        def publish(token: int, value: bytes) -> int:
            return c.call("EVAL", PUBLISH_LUA, 2, lease, payload, token, value)

        a1 = acquire("A")
        b0 = acquire("B")  # A still holds it: must be refused
        a_renew = renew(a1[1], "A")
        b_takeover = acquire_when_free("B")  # bounded wait for A's lease to expire on server TIME
        b_attempts = attempts["n"]
        stale_renew = renew(a1[1], "A")
        stale_publish = publish(a1[1], b"A-stale\x00\xff")
        b_publish = publish(b_takeover[1], b"B-value\x00\xff")
        payload_after_b = c.call("GET", payload)
        a2 = acquire_when_free("A")  # bounded wait for B's lease to expire on server TIME
        stale_b_publish = publish(b_takeover[1], b"B-stale\x00\xff")
        b_renew_after_loss = renew(b_takeover[1], "B")
        payload_final = c.call("GET", payload)

    checks = {
        "first_acquire": a1[0] == b"acquired",
        "held_while_live": b0[0] == b"held",
        "owner_renew": a_renew > 0,
        "takeover_after_expiry": b_takeover[3] >= a_renew,
        "stale_renew_refused": stale_renew == 0,
        "stale_publish_refused": stale_publish == 0,
        "current_publish_accepted": b_publish == 1 and payload_after_b == b"B-value\x00\xff",
        "reacquire_after_expiry": a2[3] >= b_takeover[2],
        "tokens_strictly_increase": a1[1] < b_takeover[1] < a2[1],
        "old_holder_renew_refused": b_renew_after_loss == 0 and stale_b_publish == 0,
        "payload_untouched_by_stale": payload_final == b"B-value\x00\xff",
    }
    passed = all(checks.values())
    ctx.record(
        "R4.2",
        srv,
        "PASS" if passed else "FAIL",
        f"tokens A={a1[1]} B={b_takeover[1]} A={a2[1]}; takeover {b_takeover[3] - a_renew} ms after A's "
        f"last expiry ({b_attempts} acquire attempts); stale renew={stale_renew}, stale publish="
        f"{stale_publish}, stale holder after loss renew={b_renew_after_loss}, publish={stale_b_publish}; "
        f"checks failed: {[k for k, v in checks.items() if not v] or 'none'}",
        checks=checks,
        acquire_a1=a1,
        acquire_b0_while_held=b0,
        renew_a=a_renew,
        takeover_b=b_takeover,
        reacquire_a2=a2,
        stale_renew=stale_renew,
        stale_publish=stale_publish,
        stale_b_publish=stale_b_publish,
        b_renew_after_loss=b_renew_after_loss,
        ttl_ms=ttl,
    )


# --------------------------------------------------------------------------
# R4.3  Key TTL visibility after expiry
# --------------------------------------------------------------------------


def _r43(ctx, srv) -> None:
    n_bulk = 200
    n_persist = 50
    with _conn(srv) as c:
        # Counter sanity first, on keys without TTL, so a lagging counter is not confused with expiry.
        c.pipeline([("SET", f"r43:persist:{i}", "v") for i in range(n_persist)])
        dbsize_immediate = c.call("DBSIZE")
        t0 = time.monotonic()
        try:
            wait_until(lambda: c.call("DBSIZE") == n_persist, 5, "DBSIZE to report 50 persistent keys")
            converge = f"converged to {n_persist} after {(time.monotonic() - t0) * 1000:.1f} ms"
        except TimeoutError:
            converge = f"did NOT reach {n_persist} within 5 s"
        ctx.record(
            "R4.3",
            srv,
            "PASS" if dbsize_immediate == n_persist else "LIMIT",
            f"DBSIZE immediately after {n_persist} persistent SETs = {dbsize_immediate}; {converge}",
            dbsize_immediate=dbsize_immediate,
        )

        cmds: list[tuple] = [("SET", f"r43:bulk:{i}", "v", "PX", 300) for i in range(n_bulk)]
        cmds.append(("SET", "r43:k", "v", "PX", 300))
        cmds.append(("SET", "r43:sentinel", "v", "PX", 300))  # set last, so it expires last
        replies = c.pipeline(cmds)
        bad = [r for r in replies if not (r == "OK")]
        if bad:
            raise RuntimeError(f"SET PX batch had non-OK replies: {bad[:3]}")
        dbsize_before = c.call("DBSIZE")
        # Wait on the sentinel only, so no read path touches r43:k or the bulk keys (lazy expiry would hide staleness).
        wait_until(lambda: c.call("GET", "r43:sentinel") is None, 10, "r43:sentinel PX 300 expiry")

        # Read paths, run before any read of r43:k or the bulk keys.
        dbsize_after = c.call("DBSIZE")
        info_ks = _info_fields(c.call("INFO", "keyspace"))
        db0 = info_ks.get("db0", "absent")
        keys_all = c.call("KEYS", "r43:*")
        keys_star = [k for k in keys_all if not k.startswith(b"r43:persist:")]
        keys_live_seen = len(keys_all) - len(keys_star)
        scan_all: list[bytes] = []
        cursor: bytes = b"0"
        for _ in range(10_000):
            cursor, batch = c.call("SCAN", cursor, "MATCH", "r43:*", "COUNT", 1000)
            scan_all.extend(batch)
            if cursor == b"0":
                break
        else:
            raise RuntimeError("SCAN did not terminate")
        scan_keys = [k for k in scan_all if not k.startswith(b"r43:persist:")]
        scan_live_seen = len(scan_all) - len(scan_keys)

        # Single-key read paths, in order (each may lazily delete r43:k).
        exists_k = c.call("EXISTS", "r43:k")
        ttl_k = c.call("TTL", "r43:k")
        pttl_k = c.call("PTTL", "r43:k")
        lua_get_k = c.call("EVAL", "return redis.call('GET', KEYS[1])", 1, "r43:k")
        get_k = c.call("GET", "r43:k")
        get_bulk = c.call("GET", "r43:bulk:0")

    live_before = n_persist + n_bulk + 2  # persistent + r43:bulk:* + r43:k + r43:sentinel
    live_after = n_persist  # only the persistent keys remain live once the TTL keys expire
    db0_keys = 0 if db0 == "absent" else int(db0.split(",")[0].split("=")[1])
    # A counter is PASS only if it matches live keys before expiry AND after expiry.
    counter_ok_before = dbsize_before == live_before
    ctx.record(
        "R4.3",
        srv,
        "PASS" if counter_ok_before and dbsize_after == live_after else "LIMIT",
        f"DBSIZE = {dbsize_before} before expiry (live {live_before}) and {dbsize_after} after expiry "
        f"(live {live_after}); stale-by-expiry keys counted: {dbsize_after - live_after}",
        dbsize_before=dbsize_before,
        dbsize_after=dbsize_after,
        live_before=live_before,
        live_after=live_after,
    )
    ctx.record(
        "R4.3",
        srv,
        "PASS" if db0_keys == live_after and counter_ok_before else "LIMIT",
        f"INFO keyspace db0 = {db0} (live expected {live_after} after expiry; counter matched live count "
        f"before expiry={counter_ok_before})",
        keyspace=info_ks,
    )
    # Absence of expired names proves nothing unless the same enumeration also returns the live keys.
    ctx.record(
        "R4.3",
        srv,
        ("FAIL" if keys_star else ("PASS" if keys_live_seen == n_persist else "LIMIT")),
        f"KEYS r43:* returned {len(keys_star)} expired names and {keys_live_seen}/{n_persist} live persistent keys "
        f"(value reads not performed)",
        sample=keys_star[:5],
    )
    ctx.record(
        "R4.3",
        srv,
        ("FAIL" if scan_keys else ("PASS" if scan_live_seen == n_persist else "LIMIT")),
        f"SCAN MATCH r43:* returned {len(scan_keys)} expired names and {scan_live_seen}/{n_persist} live persistent "
        f"keys over full cursor walk",
        sample=scan_keys[:5],
    )
    ctx.record(
        "R4.3",
        srv,
        "PASS" if exists_k == 0 else "FAIL",
        f"EXISTS r43:k = {exists_k} after expiry",
    )
    ctx.record(
        "R4.3",
        srv,
        "PASS" if ttl_k == -2 and pttl_k == -2 else "FAIL",
        f"TTL r43:k = {ttl_k}; PTTL r43:k = {pttl_k} (expected -2 for both)",
        ttl=ttl_k,
        pttl=pttl_k,
    )
    ctx.record(
        "R4.3",
        srv,
        "PASS" if lua_get_k is None else "FAIL",
        f"EVAL redis.call('GET') on r43:k returned {_show(lua_get_k)}",
    )
    ctx.record(
        "R4.3",
        srv,
        "PASS" if get_k is None and get_bulk is None else "FAIL",
        f"GET r43:k = {_show(get_k)}; GET r43:bulk:0 = {_show(get_bulk)}",
    )


# --------------------------------------------------------------------------
# R4.4  PEXPIRE precision
# --------------------------------------------------------------------------


def _server_us(reply: list) -> int:
    """Server TIME pair (sec, usec) from a Lua reply, as microseconds."""
    return int(reply[1]) * 1_000_000 + int(reply[2])


def _r44(ctx, srv) -> None:
    # All timing is on the server clock: acceptance is the TIME read inside the PEXPIRE script, and expiry
    # is the server TIME of the first poll that finds the key absent. Client-side timing is not used, since
    # request delivery delay would otherwise hide an early expiry.
    lags_ms: list[float] = []  # first-absent time minus (acceptance + 1000 ms): an upper bound on lateness
    lower_ms: list[float] = []  # last-present time minus (acceptance + 1000 ms): a lower bound on lateness
    gaps_ms: list[float] = []
    early = 0
    expired = 0
    with _conn(srv) as c:
        for i in range(10):
            key = f"r44:{i}"
            c.call("SET", key, "v")
            accept = c.call("EVAL", PEXPIRE_LUA, 1, key)
            if accept[0] != 1:
                ctx.record("R4.4", srv, "FAIL", f"PEXPIRE {key} 1000 returned {_show(accept[0])}")
                return
            accept_us = _server_us(accept)
            last_present_us: int | None = None
            prev_us: int | None = None

            def poll() -> list | None:
                nonlocal last_present_us, prev_us
                p = c.call("EVAL", EXISTS_TIME_LUA, 1, key)
                now_us = _server_us(p)
                if prev_us is not None:
                    gaps_ms.append((now_us - prev_us) / 1000)
                prev_us = now_us
                if p[0] == 1:
                    last_present_us = now_us
                    return None
                return p

            absent = wait_until(poll, 10, f"{key} expiry", interval=0.01)
            expired += 1
            absent_us = _server_us(absent)
            lags_ms.append((absent_us - accept_us - 1_000_000) / 1000)
            if last_present_us is not None:
                lower_ms.append((last_present_us - accept_us - 1_000_000) / 1000)
            # PEXPIRE stores the deadline in whole milliseconds, so compare at that
            # resolution: microsecond comparison would flag sub-ms rounding as early.
            if absent_us // 1000 < accept_us // 1000 + 1000:
                early += 1
    lo, med, hi = min(lags_ms), statistics.median(lags_ms), max(lags_ms)
    cadence = statistics.median(gaps_ms) if gaps_ms else float("nan")
    ctx.record(
        "R4.4",
        srv,
        "PASS" if expired == 10 and early == 0 else "FAIL",
        f"{expired}/10 keys absent on server TIME; first-absent minus (accept + 1000 ms): min {lo:.1f}, "
        f"median {med:.1f}, max {hi:.1f} ms; absent before accept + 1000 ms: {early}; "
        f"early-expiry resolution is the poll cadence (median {cadence:.2f} ms)",
        lags_ms=[round(d, 2) for d in lags_ms],
        lower_bound_lags_ms=[round(d, 2) for d in lower_ms],
        poll_cadence_ms=round(cadence, 3),
    )


# --------------------------------------------------------------------------
# R4.5  SELECT / namespaces
# --------------------------------------------------------------------------


def _r45_select(ctx, srv) -> None:
    with _conn(srv) as c:
        for db in (0, 1, 15):
            reply = c.call_raw("SELECT", db)
            ctx.record("R4.5", srv, "INFO", f"SELECT {db} -> {_show(reply)}", reply=reply)
        if c.call_raw("SELECT", 1) == "OK":
            c.call("SELECT", 0)
            c.call("SET", "r45:iso", "db0")
            c.call("SELECT", 1)
            c.call("SET", "r45:iso", "db1")
            db1_value = c.call("GET", "r45:iso")
            c.call("SELECT", 0)
            db0_value = c.call("GET", "r45:iso")
            isolated = db0_value == b"db0" and db1_value == b"db1"
            ctx.record(
                "R4.5",
                srv,
                "PASS" if isolated else "FAIL",
                f"SELECT 1 accepted; after SET in db1 and SET in db0, db0 GET={db0_value!r} and db1 GET={db1_value!r}; "
                f"isolated={isolated}",
            )
        else:
            ctx.record("R4.5", srv, "INFO", "SELECT 1 not accepted; db isolation not applicable")


def _r45_namespace(ctx, srv) -> None:
    with _conn(srv, password="adminpw") as admin:
        add = admin.call_raw("NAMESPACE", "ADD", "ns1", "tok1")
        ctx.record("R4.5", srv, "INFO", f"admin NAMESPACE ADD ns1 tok1 -> {_show(add)}", reply=add)
        admin.call("SET", "r45:admin-only", "adminval")
        with _conn(srv, password="tok1") as ns:
            ns.call("SET", "r45:ns-only", "nsval")
            ns_get_own = ns.call("GET", "r45:ns-only")
            ns_get_admin = ns.call("GET", "r45:admin-only")
            admin_get_ns = admin.call("GET", "r45:ns-only")
            admin_get_admin = admin.call("GET", "r45:admin-only")
    isolated = (
        ns_get_own == b"nsval"
        and ns_get_admin is None
        and admin_get_ns is None
        and admin_get_admin == b"adminval"
    )
    ctx.record(
        "R4.5",
        srv,
        "PASS" if isolated else "FAIL",
        f"AUTH tok1 SET/GET own={ns_get_own!r}; ns GET of admin key={_show(ns_get_admin)}; "
        f"admin GET of ns key={_show(admin_get_ns)}; admin GET of admin key={_show(admin_get_admin)}",
    )


# --------------------------------------------------------------------------
# R4.6  Restricted ACL capability visibility
# --------------------------------------------------------------------------


def _create_acl_users(ctx, srv, admin: Conn, req: str) -> list[tuple[str, str]]:
    """Create the restricted users the ACL probes measure; returns (name, password) pairs.

    The standard rule set comes first (``&*`` grants all pub/sub channels). Garnet rejects ``&*``, so there
    the exact rejection is recorded and the rules it accepts are used instead; a second user with the
    ``+@read +@write`` syntax Garnet also accepts is added so both kinds of restricted user are measured.
    Garnet's ``--auth ACL`` default user is ``nopass +@all``, so the admin connection needs no AUTH.
    """
    app_standard = ("ACL", "SETUSER", "app", "on", ">apppw", "~*", "&*", "+@all", "-@dangerous", "-config")
    if srv.spec.family != "garnet":
        admin.call(*app_standard)
        return [("app", "apppw")]
    standard = admin.call_raw(*app_standard)
    if isinstance(standard, RespError):
        ctx.record(req, srv, "INFO", f"standard ACL SETUSER with &* rejected: {standard.message}; "
                   f"retrying without &*")
        admin.call("ACL", "SETUSER", "app", "on", ">apppw", "~*", "+@all", "-@dangerous", "-config")
    else:
        ctx.record(req, srv, "INFO", f"standard ACL SETUSER with &* accepted -> {_show(standard)}")
    admin.call("ACL", "SETUSER", "ro", "on", ">ropw", "~*", "+@read", "+@write")
    return [("app", "apppw"), ("ro", "ropw")]


def _restricted_checks(ctx, srv, name: str, password: str) -> None:
    """What one restricted user can read and run, recorded as evidence (CONFIG, INFO, OBJECT, DEBUG, WAITAOF)."""
    with _conn(srv, password=password, username=name) as a:
        who = a.call_raw("ACL", "WHOAMI")
        ctx.record("R4.6", srv, "INFO", f"{name} ACL WHOAMI -> {_show(who)}")
        for label, args in (
            ("CONFIG GET appendfsync", ("CONFIG", "GET", "appendfsync")),
            ("CONFIG GET maxmemory-policy", ("CONFIG", "GET", "maxmemory-policy")),
        ):
            reply = a.call_raw(*args)
            if isinstance(reply, RespError):
                ctx.record("R4.6", srv, "LIMIT", f"{label} denied to {name}: {reply.message}", reply=reply.message)
            else:
                ctx.record("R4.6", srv, "INFO", f"{label} visible to {name}: {_show(reply)}", reply=reply)

        persistence = a.call_raw("INFO", "persistence")
        if isinstance(persistence, RespError):
            ctx.record("R4.6", srv, "LIMIT", f"INFO persistence denied to {name}: {persistence.message}")
        else:
            fields = _info_fields(persistence)
            fsync = sorted(k for k in fields if "fsync" in k)
            ctx.record(
                "R4.6",
                srv,
                "INFO",
                f"INFO persistence visible to {name}: aof_enabled={fields.get('aof_enabled', 'absent')}; "
                f"fsync-related fields={fsync or 'none'}",
                fields=fields,
            )

        memory = a.call_raw("INFO", "memory")
        if isinstance(memory, RespError):
            ctx.record("R4.6", srv, "LIMIT", f"INFO memory denied to {name}: {memory.message}")
        else:
            fields = _info_fields(memory)
            ctx.record(
                "R4.6",
                srv,
                "INFO",
                f"INFO memory visible to {name}: maxmemory_policy={fields.get('maxmemory_policy', 'absent')}",
            )

        obj = a.call_raw("OBJECT", "ENCODING", "r46:k")
        ctx.record("R4.6", srv, "INFO", f"OBJECT ENCODING r46:k for {name} -> {_show(obj)}")

        dbg = a.call_raw("DEBUG", "OBJECT", "r46:k")
        if isinstance(dbg, RespError):
            ctx.record("R4.6", srv, "LIMIT", f"DEBUG denied to {name}: {dbg.message}")
        else:
            ctx.record("R4.6", srv, "INFO", f"DEBUG OBJECT visible to {name}: {_show(dbg)}")

        # WAITAOF waits for this client's own last write offset, so the write must be issued on this same
        # connection right before WAITAOF; the write itself is permitted for both restricted users (+@write).
        # The bounded timeout returns numlocal instead of blocking the connection if the fsync never lands.
        a.call("SET", "r46:app-write", "v")
        waitaof = a.call_raw("WAITAOF", 1, 0, 5000)
        if isinstance(waitaof, list) and waitaof and waitaof[0] >= 1:
            ctx.record(
                "R4.6",
                srv,
                "PASS",
                f"{name} SET r46:app-write then WAITAOF 1 0 5000 on the same connection returned {_show(waitaof)} "
                f"(numlocal>=1: local AOF fsync confirmed without CONFIG access)",
                reply=waitaof,
            )
        elif isinstance(waitaof, RespError) and (not srv.spec.supports_waitaof or _is_unsupported(waitaof.message)):
            ctx.record(
                "R4.6",
                srv,
                "UNSUPPORTED",
                f"{name} SET then WAITAOF 1 0 5000 -> {_show(waitaof)}",
                reply=waitaof.message,
            )
        else:
            ctx.record(
                "R4.6",
                srv,
                "FAIL",
                f"{name} SET then WAITAOF 1 0 5000 on the same connection returned {_show(waitaof)}",
                reply=waitaof,
            )

        # Control: a fresh restricted connection that wrote nothing. Recorded for evidence only (INFO), to show
        # what WAITAOF reports without a write on the connection.
        with _conn(srv, password=password, username=name) as fresh:
            control = fresh.call_raw("WAITAOF", 1, 0, 1000)
        ctx.record(
            "R4.6",
            srv,
            "INFO",
            f"control: fresh {name} connection with no write, WAITAOF 1 0 1000 -> {_show(control)} "
            f"(not evidence of durability: no write offset to wait for)",
            reply=control,
        )


def _r46_acl(ctx, srv) -> None:
    with _conn(srv) as admin:
        users = _create_acl_users(ctx, srv, admin, "R4.6")
        admin.call("SET", "r46:k", "v")
    for name, password in users:
        _restricted_checks(ctx, srv, name, password)


def _r46_kvrocks(ctx, srv) -> None:
    with _conn(srv, password="adminpw") as admin:
        admin_cfg = admin.call_raw("CONFIG", "GET", "rocksdb.write_options.sync")
        ctx.record("R4.6", srv, "INFO", f"admin CONFIG GET rocksdb.write_options.sync -> {_show(admin_cfg)}")
    with _conn(srv, password="tok1") as ns:
        cfg = ns.call_raw("CONFIG", "GET", "rocksdb.write_options.sync")
        if isinstance(cfg, RespError):
            ctx.record("R4.6", srv, "LIMIT", f"namespace user CONFIG GET rocksdb.write_options.sync denied: {cfg.message}")
        else:
            ctx.record("R4.6", srv, "INFO", f"namespace user CONFIG GET rocksdb.write_options.sync -> {_show(cfg)}")
        info = ns.call_raw("INFO")
        if isinstance(info, RespError):
            ctx.record("R4.6", srv, "LIMIT", f"namespace user INFO denied: {info.message}")
        else:
            ctx.record("R4.6", srv, "INFO", f"namespace user INFO readable ({len(info)} bytes)")
        nsget = ns.call_raw("NAMESPACE", "GET", "ns1")
        ctx.record("R4.6", srv, "INFO", f"namespace user NAMESPACE GET ns1 -> {_show(nsget)}")


# --------------------------------------------------------------------------
# R4.7  WAITAOF
# --------------------------------------------------------------------------


def _r47(ctx, srv, profile: str) -> None:
    # everysec fsyncs about once a second (and may postpone a slow fsync), so the
    # timeout must comfortably exceed that; 1000 ms produced a spurious [0, 0].
    timeout_ms = 2500
    with _conn(srv) as c:
        c.call("SET", "r47:k", "v")
        started = time.monotonic()
        reply = c.call_raw("WAITAOF", 1, 0, timeout_ms)
        waited_ms = (time.monotonic() - started) * 1000
    if isinstance(reply, RespError):
        if not srv.spec.supports_waitaof or _is_unsupported(reply.message):
            status = "UNSUPPORTED"
        elif profile == "volatile":
            status = "PASS"  # expected: WAITAOF requires AOF on
        else:
            status = "FAIL"
        ctx.record("R4.7", srv, status, f"WAITAOF 1 0 {timeout_ms} -> {_show(reply)}", reply=reply.message)
        return
    numlocal = reply[0]
    status = "PASS" if (profile != "volatile" and numlocal == 1 and reply[1] == 0) else "FAIL"
    ctx.record("R4.7", srv, status,
               f"WAITAOF 1 0 {timeout_ms} -> {_show(reply)} (numlocal, numreplicas) after {waited_ms:.0f} ms",
               reply=reply, waited_ms=round(waited_ms, 1))


# --------------------------------------------------------------------------
# R4.8  Cross-client shared/exclusive lock lease
# --------------------------------------------------------------------------


def _r48(ctx, srv) -> None:
    key = "r48:lock"
    with _conn(srv) as c:
        c.call("DEL", key)

        def op(name: str, holder: str, ttl: int = 0) -> list:
            return c.call("EVAL", LOCK_LUA, 1, key, name, holder, ttl)

        def acquire_x_when_free() -> list:
            return wait_until(
                lambda: (lambda r: r if r[0] == b"granted" else None)(op("acquire_x", "G", 5000)),
                10,
                "exclusive grant after shared lease expiry",
            )

        a = op("acquire_s", "A", 5000)
        b = op("acquire_s", "B", 5000)
        x_refused_by_shared = op("acquire_x", "C", 5000)
        ra = op("release", "A")
        rb = op("release", "B")
        x_granted = op("acquire_x", "C", 5000)
        s_refused_by_excl = op("acquire_s", "D", 5000)
        x_refused_by_excl = op("acquire_x", "E", 5000)
        rc = op("release", "C")
        f = op("acquire_s", "F", 2000)
        g_refused_before_expiry = op("acquire_x", "G", 5000)
        g = acquire_x_when_free()
        gen_at_g = g[1]

    checks = {
        "shared_concurrent": a[0] == b"granted" and b[0] == b"granted" and a[1] == b[1],
        "excl_refused_with_shared": x_refused_by_shared[0] == b"refused",
        "release_bumps_gen": rb[1] - a[1] == 2 and ra[0] == b"released" and rb[0] == b"released",
        "excl_granted_when_free": x_granted[0] == b"granted",
        "shared_refused_by_excl": s_refused_by_excl[0] == b"refused",
        "excl_refused_by_excl": x_refused_by_excl[0] == b"refused",
        "release_excl_bumps_gen": rc[1] == x_granted[1] + 1,
        "shared_granted_when_free": f[0] == b"granted",
        "excl_refused_before_expiry": g_refused_before_expiry[0] == b"refused",
        "excl_granted_after_expiry_on_server_clock": g[3] >= f[2],
        "expiry_bumps_gen": gen_at_g == rc[1] + 1,
    }
    passed = all(checks.values())
    ctx.record(
        "R4.8",
        srv,
        "PASS" if passed else "FAIL",
        f"shared A/B granted at gen {a[1]}; excl refused with shared present; releases -> gen {rb[1]}; "
        f"excl granted, shared/excl refused while held; excl granted {g[3] - f[2]} ms after shared lease expiry "
        f"(gen {gen_at_g}); checks failed: {[k for k, v in checks.items() if not v] or 'none'}",
        checks=checks,
        grants={"a": a, "b": b, "x_refused": x_refused_by_shared, "x_granted": x_granted, "f": f, "g": g},
    )


# --------------------------------------------------------------------------
# Blocks
# --------------------------------------------------------------------------


def _acl_list_probe(ctx, srv) -> None:
    """A server without ACL support (EloqKV): record what ACL LIST answers instead of creating users."""
    with _conn(srv) as c:
        reply = c.call_raw("ACL", "LIST")
    if isinstance(reply, RespError):
        ctx.record("R4.6", srv, _resp_status(reply), f"ACL LIST -> {_show(reply)}", reply=reply.message)
    else:
        ctx.record("R4.6", srv, "INFO", f"ACL LIST answered {len(reply)} entries; restricted-user checks not run",
                   reply=reply)


# --------------------------------------------------------------------------
# Garnet and EloqKV: can a client verify durability and eviction settings?
# --------------------------------------------------------------------------

GARNET_VERIFY_PROFILES = ("aof-wait-tx", "aof-async-tx", "aof-wait-notx")


def _flat(reply) -> dict[str, str]:
    """A CONFIG GET reply (flat name/value list) as a dict of strings."""
    return {reply[i].decode(): reply[i + 1].decode() for i in range(0, len(reply), 2)}


def _garnet_dims(cfg: dict[str, str], memory: dict[str, str]) -> dict[str, str]:
    """The four settings the fail-closed check must see; 'absent' when the server does not report them."""
    return {
        "aof-commit-wait": cfg.get("aof-commit-wait", "absent"),
        "aof-commit-freq": cfg.get("aof-commit-freq", "absent"),
        "lua-transaction-mode": cfg.get("lua-transaction-mode", "absent"),
        "maxmemory-policy": cfg.get("maxmemory-policy", memory.get("maxmemory_policy", "absent")),
    }


def _r49_garnet_verify(ctx, spec) -> None:
    """Whether CONFIG GET / INFO let a client tell the three Garnet durability profiles apart."""
    req = "R4.9-garnet-verify"
    dims: dict[str, dict[str, str]] = {}
    evidence: dict[str, dict] = {}
    for profile in GARNET_VERIFY_PROFILES:
        with ctx.server(spec, profile) as srv, srv.conn() as c:
            cfg = _flat(c.call("CONFIG", "GET", "*"))
            sections = {sec: _info_fields(c.call("INFO", sec)) for sec in ("server", "persistence", "memory")}
        dims[profile] = _garnet_dims(cfg, sections["memory"])
        evidence[profile] = {"config_count": len(cfg), "dims": dims[profile], "info": sections}

    tx, asy, notx = dims["aof-wait-tx"], dims["aof-async-tx"], dims["aof-wait-notx"]
    verdicts: list[tuple[str, str, str]] = []
    # 1-2: the durable value must match the intended one, and the async profile must read differently.
    for name, expected in (("aof-commit-wait", "yes"), ("aof-commit-freq", "0")):
        if tx[name] != expected:
            status = "FAIL"
        elif asy[name] == tx[name]:
            status = "LIMIT"
        else:
            status = "PASS"
        verdicts.append((name, status,
                         f"durable profile shows {name}={tx[name]} (expected {expected}); "
                         f"async profile shows {asy[name]}"))
    # 3: Lua transaction mode is not reported, so wait-tx and wait-notx read the same.
    same = tx["lua-transaction-mode"] == notx["lua-transaction-mode"]
    verdicts.append(("lua-transaction-mode", "LIMIT" if same else "PASS",
                     f"wait-tx shows {tx['lua-transaction-mode']}, wait-notx shows {notx['lua-transaction-mode']}: "
                     f"{'indistinguishable' if same else 'distinguishable'} via CONFIG GET / INFO"))
    # 4: eviction policy is not reported by CONFIG GET or INFO memory.
    evicting = tx["maxmemory-policy"] != "absent"
    verdicts.append(("maxmemory-policy", "PASS" if evicting else "LIMIT",
                     f"maxmemory-policy reported as {tx['maxmemory-policy']} (CONFIG GET or INFO memory)"))

    # 5: restricted users. The check needs CONFIG GET, so a user without it cannot verify items 1-2 at runtime.
    with ctx.server(spec, "aof-wait-tx", extra_args=spec.acl_extra_args) as srv:
        with srv.conn() as admin:
            users = _create_acl_users(ctx, srv, admin, req)
        for name, password in users:
            with _conn(srv, password=password, username=name) as u:
                cfg_reply = u.call_raw("CONFIG", "GET", "*")
            if isinstance(cfg_reply, RespError):
                status = "LIMIT"
                text = f"{name} cannot run CONFIG GET *: {cfg_reply.message}; items 1-2 are not verifiable as {name}"
            else:
                status = "PASS"
                text = f"{name} can run CONFIG GET * ({len(cfg_reply) // 2} settings)"
            verdicts.append((f"restricted-{name}-config-read", status, text))

    for name, status, text in verdicts:
        ctx.record(req, spec, status, f"{name}: {text}", dims=dims)
    statuses = [s for _, s, _ in verdicts]
    overall = "FAIL" if "FAIL" in statuses else "LIMIT" if "LIMIT" in statuses else "PASS"
    summary = ", ".join(f"{name}={status}" for name, status, _ in verdicts)
    ctx.record(req, spec, overall, f"fail-closed verdict over {len(verdicts)} checks: {summary}", evidence=evidence)


def _eloqkv_visible(snap: dict, needles: tuple[str, ...]) -> dict[str, str]:
    """Settings whose names contain a needle, from CONFIG GET and the INFO sections that answered."""
    out: dict[str, str] = {}
    if isinstance(snap["config"], list):
        out.update({k: v for k, v in _flat(snap["config"]).items() if any(n in k for n in needles)})
    for sec, raw in snap["info"].items():
        if isinstance(raw, bytes):
            out.update({f"{sec}.{k}": v for k, v in _info_fields(raw).items() if any(n in k for n in needles)})
    return out


def _r49_eloqkv_verify(ctx, spec) -> None:
    """Whether a client can see the WAL setting and an eviction policy on EloqKV (wal vs nowal)."""
    req = "R4.9-eloqkv-verify"
    snaps: dict[str, dict] = {}
    for profile in ("wal", "nowal"):
        with ctx.server(spec, profile) as srv, srv.conn() as c:
            snaps[profile] = {
                "config": c.call_raw("CONFIG", "GET", "*"),
                "info": {sec: c.call_raw("INFO", sec) for sec in ("persistence", "memory", "server")},
            }
        for what, raw in [("CONFIG GET *", snaps[profile]["config"])] + list(snaps[profile]["info"].items()):
            if isinstance(raw, RespError):
                ctx.record(req, spec, _resp_status(raw), f"{profile}: {what} -> {_show(raw)}", reply=raw.message)

    wal = {p: _eloqkv_visible(snaps[p], ("wal",)) for p in snaps}
    evict = {p: _eloqkv_visible(snaps[p], ("evict", "maxmemory")) for p in snaps}
    wal_ok = bool(wal["wal"]) and wal["wal"] != wal["nowal"]
    ctx.record(req, spec, "PASS" if wal_ok else "LIMIT",
               f"WAL setting visible at connect time: wal={wal['wal'] or 'none'}; nowal={wal['nowal'] or 'none'}; "
               f"distinguishable={wal['wal'] != wal['nowal']}", wal=wal)
    ctx.record(req, spec, "PASS" if evict["wal"] else "LIMIT",
               f"eviction policy visible: {evict['wal'] or 'none reported by CONFIG GET or INFO'}", evict=evict)


def _r49_lavik_verify(ctx, spec) -> None:
    """Whether a client can see the CRC/flush settings and eviction policy on Lavik at connect time."""
    req = "R4.9-lavik-verify"
    snaps: dict[str, dict] = {}
    for profile in ("direct", "direct-default"):
        with ctx.server(spec, profile) as srv, srv.conn() as c:
            snaps[profile] = {
                "config": c.call_raw("CONFIG", "GET", "*"),
                "info": {sec: c.call_raw("INFO", sec) for sec in ("persistence", "memory", "server")},
            }
        for what, raw in [("CONFIG GET *", snaps[profile]["config"])] + list(snaps[profile]["info"].items()):
            if isinstance(raw, RespError):
                ctx.record(req, spec, _resp_status(raw), f"{profile}: {what} -> {_show(raw)}", reply=raw.message)

    knobs = {p: _eloqkv_visible(snaps[p], ("crc", "flush")) for p in snaps}
    evict = {p: _eloqkv_visible(snaps[p], ("evict", "maxmemory")) for p in snaps}
    distinct = bool(knobs["direct"]) and knobs["direct"] != knobs["direct-default"]
    ctx.record(req, spec, "PASS" if distinct else "LIMIT",
               f"CRC/flush settings visible at connect time: direct={knobs['direct'] or 'none'}; "
               f"direct-default={knobs['direct-default'] or 'none'}; distinguishable={distinct}", knobs=knobs)
    ctx.record(req, spec, "PASS" if evict["direct"] else "LIMIT",
               f"eviction policy visible: {evict['direct'] or 'none reported by CONFIG GET or INFO'}", evict=evict)


def _commit_survival(ctx, spec, profile: str) -> None:
    """SIGKILL right after a write, with and without COMMITAOF: which acknowledged writes survive a restart."""
    req = "R4.10-garnet-verify"
    # The container is removed when the context exits, so the SIGKILL and restart must happen inside it.
    with ctx.server(spec, profile) as srv:
        with srv.conn() as c:
            c.call("SET", "r410:kill:committed", "v1")
            commit = c.call_raw("COMMITAOF")
            c.call("SET", "r410:kill:uncommitted", "v2")
        srv.kill9()
        srv.restart()
        with srv.conn() as c2:
            committed = c2.call_raw("GET", "r410:kill:committed")
            uncommitted = c2.call_raw("GET", "r410:kill:uncommitted")
    commit_ok = not isinstance(commit, RespError)
    survived = commit_ok and committed == b"v1"
    ctx.record(req, srv, "PASS" if survived else "FAIL",
               f"SET, COMMITAOF -> {_show(commit)}, then SIGKILL+restart: committed key {_show(committed)}; "
               f"uncommitted key (no COMMITAOF) {_show(uncommitted)}",
               commit=_show(commit), committed=_show(committed), uncommitted=_show(uncommitted))


def _r410_garnet_verify(ctx, spec) -> None:
    """COMMITAOF: what it returns for each user, what it costs, and whether it survives a SIGKILL."""
    from statistics import median
    from time import perf_counter

    req = "R4.10-garnet-verify"
    with ctx.server(spec, "aof-wait-tx", extra_args=spec.acl_extra_args) as srv:
        with srv.conn() as admin:
            users = _create_acl_users(ctx, srv, admin, req)
        for name, password in users:
            with _conn(srv, password=password, username=name) as u:
                reply = u.call_raw("COMMITAOF")
            status = "LIMIT" if isinstance(reply, RespError) else "INFO"
            ctx.record(req, srv, status, f"COMMITAOF as {name} -> {_show(reply)}", reply=reply)

        with srv.conn(timeout=60) as c:
            plain, committed = [], []
            for i in range(200):
                t = perf_counter()
                c.call("SET", f"r410:cost:{i}", "v")
                plain.append(perf_counter() - t)
                t = perf_counter()
                c.call("SET", f"r410:cost:{i}", "v")
                c.call("COMMITAOF")
                committed.append(perf_counter() - t)
            fields = ("CommittedUntilAddress", "SafeAofAddress", "TailAddress")
            before = _info_fields(c.call("INFO", "persistence"))
            c.call("SET", "r410:probe", "v")
            commit_reply = c.call_raw("COMMITAOF")
            after = _info_fields(c.call("INFO", "persistence"))
        ctx.record(
            req, srv, "INFO",
            f"median SET {median(plain) * 1e3:.3f} ms; SET + COMMITAOF {median(committed) * 1e3:.3f} ms (200 each); "
            f"one SET then COMMITAOF -> {_show(commit_reply)}; "
            + ", ".join(f"{f} {before.get(f, 'absent')}->{after.get(f, 'absent')}" for f in fields),
            before={f: before.get(f) for f in fields}, after={f: after.get(f) for f in fields},
        )

    for profile in ("aof-wait-tx", "aof-async-tx"):
        _commit_survival(ctx, spec, profile)


def _core_block(ctx, spec) -> None:
    with _server(ctx, spec) as srv:
        _try(ctx, "R4.1", srv, lambda: _r41(ctx, srv))
        _try(ctx, "R4.2", srv, lambda: _r42(ctx, srv))
        _try(ctx, "R4.8", srv, lambda: _r48(ctx, srv))


def _ttl_block(ctx, spec) -> None:
    with _server(ctx, spec) as srv:
        _try(ctx, "R4.3", srv, lambda: _r43(ctx, srv))
        _try(ctx, "R4.4", srv, lambda: _r44(ctx, srv))


def _select_block(ctx, spec) -> None:
    with _server(ctx, spec) as srv:
        _try(ctx, "R4.5", srv, lambda: _r45_select(ctx, srv))


def _kvrocks_auth_block(ctx, spec) -> None:
    with _server(ctx, spec, extra_args=("--requirepass", "adminpw"), password="adminpw") as srv:
        _try(ctx, "R4.5", srv, lambda: _r45_namespace(ctx, srv))
        _try(ctx, "R4.6", srv, lambda: _r46_kvrocks(ctx, srv))


def _acl_block(ctx, spec) -> None:
    # Garnet's ACL mode needs --auth ACL before users can be created; other servers have no extra args.
    with _server(ctx, spec, extra_args=spec.acl_extra_args) as srv:
        _try(ctx, "R4.6", srv, lambda: _r46_acl(ctx, srv))


def _eloqkv_acl_block(ctx, spec) -> None:
    with _server(ctx, spec) as srv:
        _try(ctx, "R4.6", srv, lambda: _acl_list_probe(ctx, srv))


def _waitaof_block(ctx, spec, profile: str) -> None:
    with _server(ctx, spec, profile) as srv:
        _try(ctx, "R4.7", srv, lambda: _r47(ctx, srv, profile))


def _rewrite_fsync_block(ctx, spec) -> None:
    """R4.9 no-appendfsync-on-rewrite: the durability gate must see it set to "no".

    With "yes", Redis/Valkey skip AOF fsync while a background rewrite runs, so
    appendfsync always alone would not make an acknowledgement power-loss safe.
    """
    with ctx.server(spec, ctx.durable_profile(spec)) as srv, srv.conn() as c:
        default = c.call("CONFIG", "GET", "no-appendfsync-on-rewrite")
        c.call("CONFIG", "SET", "no-appendfsync-on-rewrite", "yes")
        changed = c.call("CONFIG", "GET", "no-appendfsync-on-rewrite")
        ctx.record(
            "R4.9", srv, "INFO",
            f"no-appendfsync-on-rewrite default={default[1].decode() if default else None!r}; an admin can set it "
            f"to {changed[1].decode() if changed else None!r} at runtime, so the gate must read it, not assume it",
            default=default, after_set=changed,
        )


_R410_PUB = "local v=redis.call('INCR',KEYS[1]); redis.call('XADD',KEYS[2],v..'-1','p',ARGV[1]); return v"


def _waitaof_gate_block(ctx, spec) -> None:
    """R4.10 per-publication WAITAOF as the durability gate.

    (a) cost: a publication alone vs the same publication pipelined with
        WAITAOF 1 0 on the same connection, under appendfsync always;
    (b) a runtime switch to no-appendfsync-on-rewrite yes during a background
        rewrite: the publication is still acknowledged, and WAITAOF must report
        numlocal = 0 instead of confirming it.
    """
    from statistics import median
    from time import perf_counter

    keys = ("{r410}:head", "{r410}:events")
    with ctx.server(spec, "aof-always", extra_args=("--enable-debug-command", "yes")) as srv, srv.conn(120) as c:
        alone, gated = [], []
        for _ in range(300):
            t = perf_counter()
            c.call("EVAL", _R410_PUB, 2, *keys, "x")
            alone.append(perf_counter() - t)
            t = perf_counter()
            c.pipeline([("EVAL", _R410_PUB, 2, *keys, "x"), ("WAITAOF", 1, 0, 1000)])
            gated.append(perf_counter() - t)
        ctx.record(
            "R4.10-cost", srv, "INFO",
            f"median publication {median(alone) * 1e3:.3f} ms; publication + same-connection WAITAOF 1 0 "
            f"pipelined {median(gated) * 1e3:.3f} ms (appendfsync always, 300 each)",
        )

        c.call("DEBUG", "POPULATE", 3_000_000, "r410fill", 100)  # makes the rewrite last long enough
        c.call("CONFIG", "SET", "no-appendfsync-on-rewrite", "yes")
        c.call("BGREWRITEAOF")
        wait_until(lambda: b"aof_rewrite_in_progress:1" in c.call("INFO", "persistence"), 30, "AOF rewrite running")
        pub, during = c.pipeline([("EVAL", _R410_PUB, 2, *keys, "during-rewrite"), ("WAITAOF", 1, 0, 200)])
        still_running = b"aof_rewrite_in_progress:1" in c.call("INFO", "persistence")
        wait_until(lambda: b"aof_rewrite_in_progress:0" in c.call("INFO", "persistence"), 300, "AOF rewrite done")
        after = c.pipeline([("EVAL", _R410_PUB, 2, *keys, "after-rewrite"), ("WAITAOF", 1, 0, 1000)])[1]
        acked = isinstance(pub, int)
        refused = isinstance(during, list) and during[0] == 0
        if not still_running:
            status = "LIMIT"  # the rewrite ended inside the WAITAOF window; nothing was shown
        else:
            status = "PASS" if acked and refused and isinstance(after, list) and after[0] >= 1 else "FAIL"
        ctx.record(
            "R4.10-rewrite", srv, status,
            f"no-appendfsync-on-rewrite yes during BGREWRITEAOF: publication acknowledged={acked} (version {pub!r}), "
            f"WAITAOF 1 0 200 -> {during!r} (rewrite still running={still_running}); after the rewrite WAITAOF -> "
            f"{after!r}. A CONFIG check made at connect time would have accepted this acknowledgement",
        )


def run(ctx) -> None:
    for spec in ctx.servers:
        _block(ctx, ("R4.1", "R4.2", "R4.8"), spec, lambda: _core_block(ctx, spec))
        _block(ctx, ("R4.3", "R4.4"), spec, lambda: _ttl_block(ctx, spec))
        _block(ctx, ("R4.5",), spec, lambda: _select_block(ctx, spec))
        if spec.family == "kvrocks":
            _block(ctx, ("R4.5", "R4.6"), spec, lambda: _kvrocks_auth_block(ctx, spec))
            _block(ctx, ("R4.7",), spec, lambda: _waitaof_block(ctx, spec, ctx.durable_profile(spec)))
        elif spec.family == "garnet":
            # Garnet has no WAITAOF, and its redis-only rewrite/profile probes do not apply to it.
            _block(ctx, ("R4.6",), spec, lambda: _acl_block(ctx, spec))
            _block(ctx, ("R4.7",), spec, lambda: _waitaof_block(ctx, spec, ctx.durable_profile(spec)))
            _block(ctx, ("R4.9-garnet-verify",), spec, lambda: _r49_garnet_verify(ctx, spec))
            _block(ctx, ("R4.10-garnet-verify",), spec, lambda: _r410_garnet_verify(ctx, spec))
        elif spec.family == "eloqkv":
            _block(ctx, ("R4.6",), spec, lambda: _eloqkv_acl_block(ctx, spec))
            _block(ctx, ("R4.7",), spec, lambda: _waitaof_block(ctx, spec, ctx.durable_profile(spec)))
            _block(ctx, ("R4.9-eloqkv-verify",), spec, lambda: _r49_eloqkv_verify(ctx, spec))
        elif spec.family == "lavik":
            _block(ctx, ("R4.6",), spec, lambda: _eloqkv_acl_block(ctx, spec))
            _block(ctx, ("R4.7",), spec, lambda: _waitaof_block(ctx, spec, ctx.durable_profile(spec)))
            _block(ctx, ("R4.9-lavik-verify",), spec, lambda: _r49_lavik_verify(ctx, spec))
        else:
            _block(ctx, ("R4.6",), spec, lambda: _acl_block(ctx, spec))
            _block(ctx, ("R4.9",), spec, lambda: _rewrite_fsync_block(ctx, spec))
            _block(ctx, ("R4.10",), spec, lambda: _waitaof_gate_block(ctx, spec))
            for profile in ("aof-always", "aof-everysec", "volatile"):
                _block(ctx, ("R4.7",), spec, lambda p=profile: _waitaof_block(ctx, spec, p))
