"""R3 script isolation and crash atomicity (decisive Kvrocks go/no-go probes).

R3.1 Concurrent scripts: the same publication-shaped script run from 4 clients,
     once declaring every touched key in KEYS and once with numkeys=0 (keys
     derived from ARGV). Redis/Valkey serialize all scripts; Kvrocks only locks
     declared keys.
R3.2 Mid-script SIGKILL: a script writes a marker, spins on server TIME for 12 s,
     then writes a counter. The server is killed while the script is provably
     still running (EVAL reply unread; BUSY or a dirty read observed).
R3.3 Dirty read during a script: whether another client sees the marker while
     the script is still running (part of R3.2's evidence).
R3.4 MULTI/EXEC visibility: a 1.5M-command EXEC polled every millisecond for
     the first and last key, to check whether its writes appear all at once.
"""

from __future__ import annotations

import select
import threading

from harness import wait_until
from resp import RespError, encode_command

DECLARED = """local v = redis.call('INCR', KEYS[1])
redis.call('XADD', KEYS[2], v .. '-1', 'p', v)
redis.call('XADD', KEYS[2], v .. '-2', 'p', v)
redis.call('HSET', KEYS[3], ARGV[1], v)
return v"""

UNDECLARED = """local p = ARGV[2]
local v = redis.call('INCR', p .. 'h')
redis.call('XADD', p .. 's', v .. '-1', 'p', v)
redis.call('XADD', p .. 's', v .. '-2', 'p', v)
redis.call('HSET', p .. 'r', ARGV[1], v)
return v"""

LONG = """redis.call('SET', KEYS[1], 'marker')
local s = tonumber(redis.call('TIME')[1])
while true do
  if tonumber(redis.call('TIME')[1]) - s >= 12 then break end
end
redis.call('INCR', KEYS[2])
return 1"""

THREADS = 4
PER_THREAD = 500
EXEC_COMMANDS = 1_500_000


def _concurrent(srv, mode: str) -> dict:
    oks: list[int] = []
    errs: list[RespError] = []
    lock = threading.Lock()

    def worker(t: int) -> None:
        with srv.conn(120) as c:
            for i in range(PER_THREAD):
                rid = f"{t}-{i}"
                if mode == "declared":
                    r = c.call_raw("EVAL", DECLARED, 3, "r31d:h", "r31d:s", "r31d:r", rid)
                else:
                    r = c.call_raw("EVAL", UNDECLARED, 0, rid, "r31u:")
                with lock:
                    (oks if isinstance(r, int) else errs).append(r)

    threads = [threading.Thread(target=worker, args=(t,)) for t in range(THREADS)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(600)
    prefix = "r31d:" if mode == "declared" else "r31u:"
    with srv.conn() as c:
        head = int(c.call("GET", prefix + "h") or 0)
        xlen = c.call("XLEN", prefix + "s")
        receipts = c.call("HLEN", prefix + "r")
    total = THREADS * PER_THREAD
    return {
        "ok": len(oks),
        "errors": len(errs),
        "duplicate_versions": len(oks) - len(set(oks)),
        "head": head,
        "xlen": xlen,
        "receipts": receipts,
        "first_error": errs[0].message[:200] if errs else None,
        "consistent": len(oks) == total and head == total and xlen == 2 * total and receipts == total
        and sorted(oks) == list(range(1, total + 1)),
    }


def r31(ctx, spec) -> None:
    with ctx.server(spec) as srv:
        for mode in ("declared", "undeclared"):
            res = _concurrent(srv, mode)
            ctx.record(
                f"R3.1-{mode}", srv, "PASS" if res["consistent"] else "FAIL",
                f"{THREADS}x{PER_THREAD} scripts with {mode} keys: ok={res['ok']} errors={res['errors']} "
                f"duplicate versions={res['duplicate_versions']} head={res['head']} XLEN={res['xlen']} "
                f"receipts={res['receipts']}" + (f"; first error: {res['first_error']}" if res["first_error"] else ""),
                **res,
            )


def _still_running(runner) -> bool:
    """True while the EVAL reply is unread. Non-consuming, so the reply can still be read later."""
    return not bool(select.select([runner.sock], [], [], 0)[0])


def r32(ctx, spec) -> None:
    outcomes = []
    for trial in range(2):
        with ctx.server(spec) as srv:
            runner = srv.conn(timeout=120)
            runner.send("EVAL", LONG, 2, "r32:marker", "r32:done")
            # (reply, EVAL still unfinished right after that reply arrived)
            seen: list[tuple[object, bool]] = []
            blocked_while_running = False

            def in_flight() -> str | None:
                nonlocal blocked_while_running
                # A fresh connection per probe: a timed-out request is never read later.
                try:
                    with srv.conn(timeout=0.5) as probe:
                        r = probe.call_raw("GET", "r32:marker")
                except TimeoutError:
                    if _still_running(runner):
                        blocked_while_running = True
                        return None
                    return "finished"
                running = _still_running(runner)
                seen.append((r, running))
                if not running:
                    return "finished"
                if r == b"marker" or (isinstance(r, RespError) and r.kind == "BUSY"):
                    return "inflight"
                return None

            try:
                in_flight_ok = wait_until(in_flight, 30, "long script in flight") == "inflight"
            except TimeoutError:
                in_flight_ok = False
            # The kill counts as mid-script only if the EVAL reply is still unread at this point.
            finished = not _still_running(runner)
            eval_reply_error = None
            if finished:
                try:
                    runner.read_reply()
                except Exception as exc:  # EOF, parse error, etc.: not a mid-script kill, and not a PASS input
                    eval_reply_error = repr(exc)[:200]
            runner.close()
            srv.kill9()
            srv.restart()
            with srv.conn() as c:
                marker, done = c.call("GET", "r32:marker"), c.call("GET", "r32:done")
            dirty = any(r == b"marker" and running for r, running in seen)
            outcomes.append({
                "trial": trial,
                "in_flight_observed": in_flight_ok,
                "observed_while_running": [repr(r) for r, _ in seen[-3:]],
                "eval_finished_before_kill": finished,
                "eval_reply_error": eval_reply_error,
                "dirty_read": dirty,
                "blocked_while_running": blocked_while_running,
                "marker_after_restart": marker,
                "done_after_restart": done,
            })
            if dirty:
                r33_status, r33_text = "FAIL", "another client read the script's uncommitted marker while it ran (dirty read)"
            elif in_flight_ok or blocked_while_running:
                r33_status, r33_text = "PASS", (
                    "no dirty read; other clients were blocked while the script ran "
                    f"(BUSY reply={in_flight_ok}, probe timeouts with the reply unread={blocked_while_running})"
                )
            else:
                r33_status, r33_text = "LIMIT", "inconclusive: no probe reached the server while the script was running"
            ctx.record("R3.3", srv, r33_status, r33_text, trial=trial)
    valid = [
        o for o in outcomes
        if o["in_flight_observed"] and not o["eval_finished_before_kill"] and o["eval_reply_error"] is None
    ]
    partial = [o for o in valid if o["marker_after_restart"] is not None and o["done_after_restart"] is None]
    status = "FAIL" if partial else ("PASS" if valid else "LIMIT")
    ctx.record(
        "R3.2", spec, status,
        f"{len(valid)}/{len(outcomes)} kills landed mid-script; partial state persisted in {len(partial)} "
        f"(marker present, completion counter absent)" if partial
        else f"{len(valid)}/{len(outcomes)} kills landed mid-script; no partial state survived restart",
        outcomes=outcomes,
    )


def r34(ctx, spec) -> None:
    with ctx.server(spec) as srv:
        c = srv.conn(timeout=600)
        c.call("MULTI")
        c.send_raw(b"".join(encode_command(("SET", f"r34:{i}", "x")) for i in range(EXEC_COMMANDS)))
        for _ in range(EXEC_COMMANDS):
            c.read_reply()
        c.call("SET", "r34:last", "x")
        c.send("EXEC")
        samples: list[list[int]] = []
        with srv.conn(timeout=60) as probe:
            def visible() -> bool:
                r = probe.pipeline([("EXISTS", "r34:0"), ("EXISTS", "r34:last")])
                samples.append(r)
                return r[0] == 1

            wait_until(visible, 120, "EXEC writes visible", interval=0.001)
        reply = c.read_reply()
        c.close()
        torn = [s for s in samples if s[0] == 1 and s[1] == 0]
        # One sample means EXEC had already finished before the first poll:
        # visibility atomicity was not observed either way.
        status = "FAIL" if torn else ("PASS" if len(samples) > 1 else "INFO")
        ctx.record(
            "R3.4", srv, status,
            f"{EXEC_COMMANDS}-command EXEC polled {len(samples)} times at 1 ms: first key visible with last key "
            f"absent in {len(torn)} samples; EXEC reply has {len(reply) if isinstance(reply, list) else reply!r} entries",
            torn_samples=len(torn),
            samples=len(samples),
        )


def run(ctx) -> None:
    for spec in ctx.servers:
        for fn in (r31, r32, r34):
            try:
                fn(ctx, spec)
            except Exception as exc:
                ctx.record(fn.__name__.upper(), spec, "ERROR", f"{type(exc).__name__}: {exc}")
