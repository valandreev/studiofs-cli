"""SFS-1040 durability probes R2.1-R2.4.

R2.1 ACK-then-SIGKILL: publication batches are acknowledged, the server is
     SIGKILLed right after the last ACK, and the restarted state is checked for
     lost ACKs, torn batches and stray events.
R2.2 fsync evidence: strace sidecar counts fsync-family syscalls while the
     server serves sequential single-batch publications.
R2.3 Kill during a large script: one EVAL writes 20000 keys and bumps the head;
     SIGKILL while the script is in flight; state must be all-or-nothing.
R2.4 Lost-reply retry: a publication is sent and the server is SIGKILLed before
     the reply is read; the retry must yield exactly one applied version.

The publication script is self-contained in this module. It validates a
fencing token, bumps the head with INCR, writes the event keys, and records a
receipt hash entry, all in one EVAL.
"""

from __future__ import annotations

import re
import select
import socket
import subprocess
import traceback
import uuid
from typing import Any

from harness import wait_until
from resp import Conn, ConnectionClosed, RespError

# KEYS: head, fence, receipts. ARGV: token, receipt id, batch size, event prefix.
PUBLISH_LUA = """
local fence = tonumber(redis.call('GET', KEYS[2]) or '0')
local token = tonumber(ARGV[1])
if token < fence then
  return {'fenced', 0}
end
if token > fence then
  redis.call('SET', KEYS[2], ARGV[1])
end
local prev = redis.call('HGET', KEYS[3], ARGV[2])
if prev then
  return {'duplicate', tonumber(prev)}
end
local v = redis.call('INCR', KEYS[1])
local n = tonumber(ARGV[3])
for i = 1, n do
  redis.call('SET', ARGV[4] .. 'ev:' .. v .. ':' .. i, ARGV[2] .. ':' .. v .. ':' .. i)
end
redis.call('HSET', KEYS[3], ARGV[2], v)
return {'ok', v}
"""

# Declared-key variants for servers that reject undeclared key access in Lua (Lavik).
# KEYS: head, fence, receipts, events_hash. ARGV: token, receipt id, batch size.
PUBLISH_DECLARED_LUA = """
local fence = tonumber(redis.call('GET', KEYS[2]) or '0')
local token = tonumber(ARGV[1])
if token < fence then
  return {'fenced', 0}
end
if token > fence then
  redis.call('SET', KEYS[2], ARGV[1])
end
local prev = redis.call('HGET', KEYS[3], ARGV[2])
if prev then
  return {'duplicate', tonumber(prev)}
end
local v = redis.call('INCR', KEYS[1])
local n = tonumber(ARGV[3])
for i = 1, n do
  redis.call('HSET', KEYS[4], v .. ':' .. i, ARGV[2] .. ':' .. v .. ':' .. i)
end
redis.call('HSET', KEYS[3], ARGV[2], v)
return {'ok', v}
"""

# KEYS: head. ARGV: key count, key prefix, value bytes, spin-at key, spin iterations.
# One large atomic script; a counting loop after the spin-at key keeps it in flight for seconds.
BIG_LUA = """
local spin = 0
for i = 1, tonumber(ARGV[1]) do
  redis.call('SET', ARGV[2] .. i, string.rep('x', tonumber(ARGV[3])))
  if i == tonumber(ARGV[4]) then
    for j = 1, tonumber(ARGV[5]) do spin = spin + 1 end
  end
end
return redis.call('INCR', KEYS[1])
"""

# Declared-key variant of BIG_LUA: writes into a declared Hash KEYS[2].
BIG_DECLARED_LUA = """
local spin = 0
local payload = string.rep('x', tonumber(ARGV[3]))
for i = 1, tonumber(ARGV[1]) do
  redis.call('HSET', KEYS[2], tostring(i), payload)
  if i == tonumber(ARGV[4]) then
    for j = 1, tonumber(ARGV[5]) do spin = spin + 1 end
  end
end
return redis.call('INCR', KEYS[1])
"""

# Runs inside a fresh alpine container that shares the server's PID namespace.
# The probe blocks on the TracerPid of the server and closes stdin to stop.
SIDECAR_SCRIPT = (
    "apk add -q strace || { echo APK_FAILED; exit 3; }; "
    "strace -f -c -e trace=fsync,fdatasync,sync_file_range,io_uring_enter -p 1 -o /tmp/strace.out 2>/tmp/strace.err & SP=$!; "
    "sleep 2; "
    "if ! kill -0 $SP 2>/dev/null; then echo STRACE_EXITED; cat /tmp/strace.err; exit 4; fi; "
    "echo ATTACHED; read _; kill -INT $SP; wait $SP; "
    "echo SUMMARY_BEGIN; cat /tmp/strace.out; cat /tmp/strace.err"
)
FSYNC_CALLS = ("fsync", "fdatasync", "sync_file_range")
# io_uring_enter carries writes as well as fsyncs, so it is reported on its own line.
IO_URING_CALLS = ("io_uring_enter",)
LOG_RE = re.compile(r"aof|truncat|short read|unexpected end|unrecoverable|corrupt|bad file|multi", re.I)

BATCHES_R21 = 200
ROUNDS_R21 = 5
EVENTS_PER_BATCH = 3
WRITES_R22 = 300
BIG_KEYS = 20000
BIG_VALUE_BYTES = 1024
BIG_TRIALS = 3
BIG_SPIN_AT = BIG_KEYS // 2  # the kill window opens after half the keys are written
BIG_SPIN_ITERS = 300_000_000  # calibrated so the script runs for several seconds
# Garnet's Lua loop is several times faster: 300M iterations finished in ~1.5 s there (3e9 took ~7.5 s).
BIG_SPIN_ITERS_BY_SERVER = {"garnet": 2_000_000_000, "lavik": 1_500_000_000}  # ~5 s in flight
RETRY_ITERATIONS = 10

# R2.1/R2.2 profiles. The low-RAM and tiered variants belong to limits.py, and
# aof-wait-notx shares aof-wait-tx's durability config, so it appears only in R2.3.
R2_PROFILES = {
    "kvrocks": ("sync", "nosync"),
    "redis": ("aof-always", "aof-everysec", "volatile"),
    "valkey": ("aof-always", "aof-everysec", "volatile"),
    "garnet": ("aof-wait-tx", "aof-async-tx"),
    "eloqkv": ("wal", "nowal"),
    "lavik": ("direct", "direct-default"),
}
# R2.3 runs the durable profile, plus the no-transaction-mode control where Garnet has one.
R23_PROFILES = {"garnet": ("aof-wait-tx", "aof-wait-notx")}
# Prefix for rows of profiles that are controls: they are not meant to pass the probe.
CONTROL_NOTE = {
    "aof-async-tx": "negative control (no commit wait); ",
    "nowal": "negative control (WAL disabled); ",
    "aof-wait-notx": "control (no transaction mode, expect non-atomic state); ",
    "direct-default": "control (upstream 100ms flush default, no CRC); ",
}


def _uses_declared_hash(spec: Any) -> bool:
    return getattr(spec, "family", "") == "lavik"


def _pub_args(prefix: str, rid: str, token: int = 1, spec: Any = None) -> tuple[Any, ...]:
    if _uses_declared_hash(spec):
        return (
            "EVAL", PUBLISH_DECLARED_LUA, 4,
            f"{prefix}:head", f"{prefix}:fence", f"{prefix}:rcpt", f"{prefix}:ev",
            token, rid, EVENTS_PER_BATCH,
        )
    return (
        "EVAL", PUBLISH_LUA, 3,
        f"{prefix}:head", f"{prefix}:fence", f"{prefix}:rcpt",
        token, rid, EVENTS_PER_BATCH, f"{prefix}:",
    )


def _pub_reply(reply: Any) -> tuple[str, int]:
    return reply[0].decode(), int(reply[1])


def _head(c: Conn, prefix: str) -> int:
    v = c.call("GET", f"{prefix}:head")
    return int(v) if v is not None else 0


def _scan_count(c: Conn, pattern: str) -> int:
    cursor, total = b"0", 0
    while True:
        cursor, keys = c.call("SCAN", cursor, "MATCH", pattern, "COUNT", 1000)
        total += len(keys)
        if cursor == b"0":
            return total


def _reply_ready(sock: socket.socket) -> bool:
    readable, _, _ = select.select([sock], [], [], 0)
    return bool(readable)


def _responds(srv: Any) -> bool:
    try:
        with Conn("127.0.0.1", srv.host_port, timeout=0.5) as pc:
            return pc.call("PING") == "PONG"
    except (socket.timeout, ConnectionClosed, OSError, RespError):
        return False


def _in_flight_probe(srv: Any, prefix: str) -> str | None:
    """What a fresh connection shows while the script runs, or None if nothing does.

    PING does not reveal a running script on Garnet tx mode (it still answers),
    so the probe reads the script's declared KEYS[1] instead:
    "blocked": the read gets no reply while PING answers (the script holds the key lock);
    "busy": the server rejects the read with BUSY (Redis, Valkey);
    "visible": the script's partial writes are readable (no isolation, Garnet notx).
    """
    try:
        with Conn("127.0.0.1", srv.host_port, timeout=0.5) as pc:
            pc.call("GET", f"{prefix}:head")
            if _uses_declared_hash(srv.spec):
                visible = pc.call("HEXISTS", f"{prefix}:big", str(BIG_SPIN_AT))
            else:
                visible = pc.call("EXISTS", f"{prefix}:big:{BIG_SPIN_AT}")
    except socket.timeout:
        return "blocked" if _responds(srv) else None
    except RespError as exc:
        return "busy" if exc.kind == "BUSY" else None
    except (ConnectionClosed, OSError):
        return None
    return "visible" if visible else None


def _tracer_pid(srv: Any) -> int:
    for line in srv.exec("cat", "/proc/1/status").stdout.splitlines():
        if line.startswith("TracerPid:"):
            return int(line.split(":", 1)[1])
    return 0


def _log_excerpt(srv: Any, limit: int = 8) -> list[str]:
    lines = [l.strip() for l in srv.logs(400).splitlines() if LOG_RE.search(l)]
    return lines[-limit:]


def _guarded(ctx: Any, requirement: str, label: str, fn: Any) -> None:
    try:
        fn()
    except Exception as exc:  # one profile's harness failure must not hide the others
        ctx.record(requirement, label, "ERROR", f"{type(exc).__name__}: {exc}"[:400], trace=traceback.format_exc())


# -- R2.1 ------------------------------------------------------------------
def _r21_verify(srv: Any, prefix: str, acks: list[int]) -> dict[str, Any]:
    n = len(acks)
    with srv.conn() as c:
        head = _head(c, prefix)
        rc = c.call("HMGET", f"{prefix}:rcpt", *[f"b{v}" for v in range(1, n + 1)])
        rcpt_count = c.call("HLEN", f"{prefix}:rcpt")
        if _uses_declared_hash(srv.spec):
            total_events = c.call("HLEN", f"{prefix}:ev")
            fields = [f"{v}:{i}" for v in range(1, n + 1) for i in range(1, EVENTS_PER_BATCH + 1)]
            vals = c.call("HMGET", f"{prefix}:ev", *fields)
        else:
            total_events = _scan_count(c, f"{prefix}:ev:*")
            keys = [f"{prefix}:ev:{v}:{i}" for v in range(1, n + 1) for i in range(1, EVENTS_PER_BATCH + 1)]
            vals = c.call("MGET", *keys)

    present: dict[int, bool] = {}
    torn: list[int] = []
    for v in range(1, n + 1):
        got = vals[(v - 1) * EVENTS_PER_BATCH: v * EVENTS_PER_BATCH]
        ev_ok = sum(
            1 for i, g in enumerate(got, start=1)
            if g == f"b{v}:{v}:{i}".encode()
        )
        has_rc = rc[v - 1] is not None and int(rc[v - 1]) == v
        present[v] = ev_ok == EVENTS_PER_BATCH and has_rc
        if (ev_ok not in (0, EVENTS_PER_BATCH)) or (has_rc != (ev_ok == EVENTS_PER_BATCH)):
            torn.append(v)

    lost = [v for v in acks if not present.get(v, False)]
    missing_within_head = [v for v in range(1, min(head, n) + 1) if not present[v]]
    present_beyond_head = [v for v in range(head + 1, n + 1) if present[v]]
    # The run sends nothing after the last ACK, so the durable state must end exactly there:
    # no version, receipt or event may exist beyond it.
    ok = (
        head == acks[-1]
        and not lost
        and not torn
        and not missing_within_head
        and not present_beyond_head
        and rcpt_count == n
        and total_events == EVENTS_PER_BATCH * n
    )
    return {
        "head": head,
        "last_ack": acks[-1],
        "lost_acks": len(lost),
        "torn_versions": torn,
        "missing_within_head": missing_within_head[:20],
        "present_beyond_head": present_beyond_head[:20],
        "receipts": rcpt_count,
        "event_keys": total_events,
        "ok": ok,
    }


def _r21(ctx: Any, spec: Any, profile: str) -> None:
    prefix = "r21"
    rounds: list[dict[str, Any]] = []
    last_srv = None
    for _ in range(ROUNDS_R21):
        with ctx.server(spec, profile) as srv:
            last_srv = srv
            acks: list[int] = []
            with srv.conn() as c:
                for i in range(1, BATCHES_R21 + 1):
                    status, ver = _pub_reply(c.call(*_pub_args(prefix, f"b{i}", spec=spec)))
                    if status != "ok" or ver != i:
                        raise AssertionError(f"unexpected publish reply {status!r}/{ver} at batch {i}")
                    acks.append(ver)
            # SIGKILL immediately after the last ACK; no further commands.
            srv.kill9()
            try:
                srv.restart()
            except Exception as exc:
                rounds.append({"ok": False, "lost_acks": len(acks), "restart_error": str(exc)[:300]})
                continue
            rounds.append(_r21_verify(srv, prefix, acks))
    _record_r21(ctx, last_srv, rounds)


def _record_r21(ctx: Any, srv: Any, rounds: list[dict[str, Any]]) -> None:
    lost_total = sum(r["lost_acks"] for r in rounds)
    total = BATCHES_R21 * len(rounds)
    torn_rounds = sum(1 for r in rounds if r.get("torn_versions"))
    stray_rounds = sum(1 for r in rounds if r.get("present_beyond_head"))
    status = "PASS" if lost_total == 0 and all(r["ok"] for r in rounds) and len(rounds) == ROUNDS_R21 else "FAIL"
    observed = (
        f"lost ACKed batches {lost_total}/{total} over {len(rounds)} SIGKILL-after-last-ACK rounds; "
        f"per-round lost={[r['lost_acks'] for r in rounds]}; torn rounds={torn_rounds}; "
        f"rounds with events beyond head={stray_rounds}"
    )
    ctx.record("R2.1", srv, status, CONTROL_NOTE.get(srv.profile, "") + observed, rounds=rounds)


# -- R2.2 ------------------------------------------------------------------
def _start_sidecar(srv: Any, flags: list[str]) -> tuple[subprocess.Popen | None, str]:
    name = f"sfs1040-r22-{uuid.uuid4().hex[:8]}"
    cmd = [
        "docker", "run", "--rm", "-i", "--name", name,
        "--pid", f"container:{srv.name}", *flags,
        "alpine:3.20", "sh", "-c", SIDECAR_SCRIPT,
    ]
    proc = subprocess.Popen(cmd, stdin=subprocess.PIPE, stdout=subprocess.PIPE, stderr=subprocess.STDOUT)
    try:
        wait_until(lambda: proc.poll() is not None or _tracer_pid(srv) > 0, 240, f"strace attach to {srv.name}")
    except TimeoutError as exc:
        proc.kill()
        out = proc.communicate()[0].decode(errors="replace")
        subprocess.run(["docker", "rm", "-f", name], capture_output=True, check=False)
        return None, f"{exc}; sidecar output: {out[-600:]}"
    if proc.poll() is not None:
        out = proc.communicate()[0].decode(errors="replace")
        return None, out[-600:]
    return proc, ""


def _data_fd_flags(srv: Any) -> list[dict[str, Any]]:
    """Inspect /proc/1/fdinfo open flags for files under the server's data_dir."""
    data_dir = srv.spec.data_dir.rstrip("/")
    script = (
        f'for fd in /proc/1/fd/*; do '
        f'tgt=$(readlink "$fd" 2>/dev/null) || continue; '
        f'case "$tgt" in "{data_dir}"/*) '
        f'while read -r k v; do [ "$k" = "flags:" ] && printf "%s\\t%s\\n" "$tgt" "$v"; done '
        f'< "/proc/1/fdinfo/${{fd##*/}}" 2>/dev/null;; esac; done'
    )
    res = srv.exec("sh", "-c", script)
    out: list[dict[str, Any]] = []
    seen: set[tuple[str, str]] = set()
    for line in res.stdout.splitlines():
        if "\t" not in line:
            continue
        path, raw_flags = line.split("\t", 1)
        raw_flags = raw_flags.strip()
        if (path, raw_flags) in seen:
            continue
        seen.add((path, raw_flags))
        try:
            val = int(raw_flags, 8)
        except ValueError:
            continue
        names = []
        if val & 0o40000:
            names.append("O_DIRECT")
        if val & 0o10000:
            names.append("O_DSYNC")
        if (val & 0o4010000) == 0o4010000:
            names.append("O_SYNC")
        out.append({"path": path, "flags_oct": raw_flags, "sync_flags": names})
    return out


def _r22(ctx: Any, spec: Any, profile: str) -> None:
    with ctx.server(spec, profile) as srv:
        proc: subprocess.Popen | None = None
        mode = ""
        errors: list[str] = []
        for label, flags in (("cap-add SYS_PTRACE", ["--cap-add", "SYS_PTRACE"]), ("--privileged", ["--privileged"])):
            proc, err = _start_sidecar(srv, flags)
            if proc is not None:
                mode = label
                break
            errors.append(f"{label}: {err.strip()}")
        if proc is None:
            ctx.record("R2.2", srv, "UNSUPPORTED", "strace attach to server PID 1 failed in both modes",
                       errors=errors)
            return

        out = ""
        fd_flags: list[dict[str, Any]] = []
        try:
            with srv.conn() as c:
                for i in range(WRITES_R22):
                    status, ver = _pub_reply(c.call(*_pub_args("r22", f"s{i}", spec=spec)))
                    if status != "ok" or ver != i + 1:
                        raise AssertionError(f"unexpected publish reply {status!r}/{ver} at write {i}")
            fd_flags = _data_fd_flags(srv)
        finally:
            out = proc.communicate(input=b"stop\n", timeout=120)[0].decode(errors="replace")

        if "SUMMARY_BEGIN" not in out:
            ctx.record("R2.2", srv, "UNSUPPORTED", "sidecar produced no summary marker", output=out[-800:])
            return
        # strace -c prints no table at all when none of the traced syscalls ran (counts are 0).
        summary = out.split("SUMMARY_BEGIN", 1)[1]
        counts = {name: 0 for name in FSYNC_CALLS + IO_URING_CALLS}
        for line in summary.splitlines():
            toks = line.split()
            if toks and toks[-1] in counts and len(toks) >= 4 and toks[3].isdigit():
                counts[toks[-1]] += int(toks[3])
        total = sum(counts[name] for name in FSYNC_CALLS)
        uring = sum(counts[name] for name in IO_URING_CALLS)
        fd_note = ""
        if fd_flags:
            interesting = [
                f"{f['path']}({f['flags_oct']}:{','.join(f['sync_flags']) or 'buffered'})"
                for f in fd_flags[:6]
            ]
            fd_note = f"; data_fds=[{', '.join(interesting)}]"
        ctx.record(
            "R2.2", srv, "INFO",
            f"{CONTROL_NOTE.get(srv.profile, '')}fsync-family syscalls={total} over {WRITES_R22} ACKed "
            f"single-batch writes ({total / WRITES_R22:.2f} per write); io_uring_enter={uring}; "
            f"counts={counts}; attach={mode}{fd_note}",
            counts=counts, fsync_family=total, io_uring_enter=uring, writes=WRITES_R22, attach=mode,
            data_fd_flags=fd_flags,
        )


# -- R2.3 ------------------------------------------------------------------
def _r23(ctx: Any, spec: Any, profile: str) -> None:
    spin_iters = BIG_SPIN_ITERS_BY_SERVER.get(spec.name, BIG_SPIN_ITERS)
    trials: list[dict[str, Any]] = []
    last_srv = None
    for trial in range(1, BIG_TRIALS + 1):
        with ctx.server(spec, profile) as srv:
            last_srv = srv
            main = srv.conn()
            if _uses_declared_hash(spec):
                main.send("EVAL", BIG_DECLARED_LUA, 2, "r23:head", "r23:big", BIG_KEYS, "r23:big:",
                          BIG_VALUE_BYTES, BIG_SPIN_AT, spin_iters)
            else:
                main.send("EVAL", BIG_LUA, 1, "r23:head", BIG_KEYS, "r23:big:", BIG_VALUE_BYTES,
                          BIG_SPIN_AT, spin_iters)
            seen = {"wait": "timeout (60s, neither reply nor an in-flight probe observed)", "probe": None}

            def script_state() -> bool:
                # An in-flight probe needs the reply still unread; a fresh connection per probe.
                if _reply_ready(main.sock):
                    seen["wait"] = "reply"
                    return True
                probe = _in_flight_probe(srv, "r23")
                if probe:
                    seen["probe"] = probe
                    seen["wait"] = probe
                    return True
                return False

            try:
                wait_until(script_state, 60, "large script in flight or done", interval=0.01)
            except TimeoutError:
                pass
            # Confirmed in flight only if a probe saw the script and the reply still has not arrived right before the kill.
            in_flight = seen["probe"] is not None and not _reply_ready(main.sock)
            phase = f"in flight ({seen['probe']} observed)" if in_flight else (
                "after reply" if seen["wait"] == "reply" else "unconfirmed (" + seen["wait"] + ")"
            )
            main.close()
            srv.kill9()
            try:
                srv.restart()
            except Exception as exc:
                trials.append({"trial": trial, "atomic": False, "restart_error": str(exc)[:300],
                               "phase": phase, "in_flight": in_flight, "probe": seen["probe"]})
                continue
            with srv.conn() as c:
                head = _head(c, "r23")
                count = c.call("HLEN", "r23:big") if _uses_declared_hash(spec) else _scan_count(c, "r23:big:*")
            atomic = (head == 1 and count == BIG_KEYS) or (head == 0 and count == 0)
            trials.append({
                "trial": trial, "phase": phase, "in_flight": in_flight, "probe": seen["probe"],
                "head": head, "big_keys": count, "atomic": atomic, "log": _log_excerpt(srv),
            })

    in_flight_n = sum(1 for t in trials if t.get("in_flight"))
    all_atomic = len(trials) == BIG_TRIALS and all(t.get("atomic") for t in trials)
    observed = "; ".join(
        f"trial {t['trial']} {t.get('phase')}: head={t.get('head')} keys={t.get('big_keys')} "
        f"{'atomic' if t.get('atomic') else 'PARTIAL/RESTART-FAIL'}"
        for t in trials
    )
    if not all_atomic:
        status = "FAIL"
    elif in_flight_n == 0:
        status = "LIMIT"
        observed = "inconclusive: kill landed after the script finished (no trial confirmed in flight); " + observed
    else:
        status = "PASS"
    observed = f"in-flight trials={in_flight_n}/{len(trials)}; " + observed
    ctx.record("R2.3", last_srv, status, CONTROL_NOTE.get(profile, "") + observed, trials=trials)


# -- R2.4 ------------------------------------------------------------------
def _batch_events_ok(c: Conn, prefix: str, rid: str, version: int, spec: Any = None) -> int:
    """Number of the batch's EVENTS_PER_BATCH events present with the expected content."""
    if _uses_declared_hash(spec):
        got = c.call("HMGET", f"{prefix}:ev", *[f"{version}:{j}" for j in range(1, EVENTS_PER_BATCH + 1)])
    else:
        got = c.call("MGET", *[f"{prefix}:ev:{version}:{j}" for j in range(1, EVENTS_PER_BATCH + 1)])
    return sum(1 for j, g in enumerate(got, start=1) if g == f"{rid}:{version}:{j}".encode())


def _orphan_events(c: Conn, prefix: str, version: int, spec: Any = None) -> int:
    if _uses_declared_hash(spec):
        vals = c.call("HMGET", f"{prefix}:ev", *[f"{version}:{j}" for j in range(1, EVENTS_PER_BATCH + 1)])
        return sum(1 for v in vals if v is not None)
    return _scan_count(c, f"{prefix}:ev:{version}:*")


def _r24(ctx: Any, spec: Any) -> None:
    """Lost reply, then retry with the same receipt: exactly one complete batch must exist.

    Odd iterations kill the server right after the request is sent, so the
    first attempt is usually applied ("reply lost"). Even iterations SIGSTOP
    the server before sending, so the request is still in the socket buffer
    when SIGKILL lands and the first attempt is never applied ("request
    lost"). A batch counts only if its head bump, receipt and every event are
    present; a torn first attempt fails the iteration.
    """
    profile = ctx.durable_profile(spec)
    prefix = "r24"
    iterations: list[dict[str, Any]] = []
    with ctx.server(spec, profile) as srv:
        for i in range(1, RETRY_ITERATIONS + 1):
            rid = f"rid-{i}"
            force_lost = i % 2 == 0
            c = srv.conn()
            h0 = _head(c, prefix)
            if force_lost:
                srv.stop_signal("STOP")  # server frozen: the request cannot be processed
            c.send(*_pub_args(prefix, rid, spec=spec))  # request sent, reply never read
            srv.kill9()
            c.close()
            try:
                srv.restart()
            except Exception as exc:
                iterations.append({"i": i, "ok": False, "restart_error": str(exc)[:300]})
                break
            with srv.conn() as c2:
                h1 = _head(c2, prefix)
                first_applied = h1 - h0
                # State left by the first attempt, before the retry.
                pre_rcpt = c2.call("HGET", f"{prefix}:rcpt", rid)
                pre_events = _batch_events_ok(c2, prefix, rid, h1, spec=spec) if first_applied == 1 else 0
                # Events above the recovered head are orphans of a torn attempt. Check
                # before the retry, which would otherwise overwrite them and hide the tear.
                pre_orphans = _orphan_events(c2, prefix, h1 + 1, spec=spec)
                first_torn = pre_orphans > 0 or (first_applied == 1 and (
                    pre_rcpt is None or int(pre_rcpt) != h1 or pre_events != EVENTS_PER_BATCH))
                first_none = first_applied == 0 and pre_rcpt is None and pre_orphans == 0
                status, ver = _pub_reply(c2.call(*_pub_args(prefix, rid, spec=spec)))  # retry, same receipt
                h2 = _head(c2, prefix)
                receipt = c2.call("HGET", f"{prefix}:rcpt", rid)
                final_events = _batch_events_ok(c2, prefix, rid, ver, spec=spec)
                stray = _orphan_events(c2, prefix, h2 + 1, spec=spec)
            if first_applied == 1:
                expect_status, expect_ver = "duplicate", h1
            else:
                expect_status, expect_ver = "ok", h0 + 1
            ok = (
                (first_none or (first_applied == 1 and not first_torn))
                and h2 == h0 + 1
                and status == expect_status
                and ver == expect_ver
                and receipt is not None and int(receipt) == ver
                and final_events == EVENTS_PER_BATCH
                and stray == 0
            )
            iterations.append({
                "i": i, "ok": ok, "mode": "request-lost (SIGSTOP)" if force_lost else "reply-lost",
                "first_attempt_applied": first_applied == 1, "first_attempt_torn": first_torn,
                "retry_status": status, "retry_version": ver, "head_before": h0, "head_after": h2,
                "after_crash_receipt_present": pre_rcpt is not None,
                "after_crash_events_present": pre_events, "after_crash_orphan_events": pre_orphans,
                "final_events_present": final_events, "events_beyond_head": stray,
            })
    ok_n = sum(1 for it in iterations if it.get("ok"))
    applied = sum(1 for it in iterations if it.get("first_attempt_applied"))
    not_applied = sum(1 for it in iterations if "first_attempt_applied" in it and not it["first_attempt_applied"])
    torn = [it["i"] for it in iterations if it.get("first_attempt_torn")]
    both_branches = applied > 0 and not_applied > 0
    if ok_n == RETRY_ITERATIONS and both_branches:
        status = "PASS"
    elif ok_n == RETRY_ITERATIONS:
        status = "LIMIT"  # correct, but one outcome branch was never exercised
    else:
        status = "FAIL"
    observed = (
        f"exactly-once with a complete batch in {ok_n}/{RETRY_ITERATIONS}; first attempt applied={applied}, "
        f"not applied={not_applied} (both branches exercised={both_branches})"
    )
    if torn:
        observed += (f"; TORN first attempt (head bumped with receipt or events missing, or orphan events "
                     f"above head) in iterations {torn}")
    ctx.record("R2.4", srv, status, observed, iterations=iterations)


def run(ctx: Any) -> None:
    for spec in ctx.servers:
        for profile in R2_PROFILES[spec.name]:
            _guarded(ctx, "R2.1", f"{spec.name}/{profile}", lambda s=spec, p=profile: _r21(ctx, s, p))
            _guarded(ctx, "R2.2", f"{spec.name}/{profile}", lambda s=spec, p=profile: _r22(ctx, s, p))

    for spec in ctx.servers:
        for profile in R23_PROFILES.get(spec.name, (ctx.durable_profile(spec),)):
            _guarded(ctx, "R2.3", f"{spec.name}/{profile}", lambda s=spec, p=profile: _r23(ctx, s, p))
        _guarded(ctx, "R2.4", f"{spec.name}/{ctx.durable_profile(spec)}", lambda s=spec: _r24(ctx, s))
