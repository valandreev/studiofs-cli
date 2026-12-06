"""SFS-1040 R8: large values, per-command event-loop stalls, memory caps, maxmemory policy.

Containers are started one at a time through the harness. Uncapped configs share
one container per server for R8.1/R8.2/R8.3/R8.6. Memory-capped configs run their
steps cumulatively in one container; if that container dies, the step is recorded
as FAIL and the next step starts a fresh (empty) container.
"""

from __future__ import annotations

import contextlib
import hashlib
import os
import subprocess
import threading
import time
import traceback
from typing import Any, Callable

from harness import wait_until
from resp import ConnectionClosed, RespError

MIB = 1 << 20
PIPELINE = 8
PING_INTERVAL_S = 0.01
MAXMEM_450 = ("--maxmemory", "450mb", "--maxmemory-policy", "noeviction")
MAXMEM_1500 = ("--maxmemory", "1500mb", "--maxmemory-policy", "noeviction")
# Brief R8.4 allows dropping the 256 MiB single-key step for capped runs if the
# module threatens the 15 minute budget. Kept on; see the report for the timing.
CAPPED_SINGLE_256 = True

# One random block per process; every MiB gets a distinct 16-byte index prefix so
# chunks differ but are cheap to generate and not trivially compressible.
_BASE = os.urandom(MIB - 16)


# -- payload helpers ---------------------------------------------------------
def chunk_bytes(index: int) -> bytes:
    return index.to_bytes(16, "big") + _BASE


def chunk_sha256(index: int) -> str:
    return hashlib.sha256(chunk_bytes(index)).hexdigest()


def payload_bytes(size_mib: int) -> bytes:
    return b"".join(chunk_bytes(i) for i in range(size_mib))


def sha256_hex(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _text(value: Any) -> str:
    if isinstance(value, bytes):
        return value.decode(errors="replace")
    return str(value)


# -- stall measurement ---------------------------------------------------------
class PingMonitor:
    """PING loop on its own connection (~10 ms pacing) while the context is open.

    ``__enter__`` waits until the first PING completed, so the monitor is live
    before the measured operation starts.
    """

    def __init__(self, srv: Any) -> None:
        self.srv = srv
        self.max_ms = 0.0
        self.pings = 0
        self.error: str | None = None
        self._stop = threading.Event()
        self._ready = threading.Event()
        self._thread = threading.Thread(target=self._run, name="ping-monitor", daemon=True)

    def _run(self) -> None:
        try:
            with self.srv.conn(timeout=900) as c:
                while True:
                    t0 = time.monotonic()
                    c.call("PING")
                    self.max_ms = max(self.max_ms, (time.monotonic() - t0) * 1000)
                    self.pings += 1
                    self._ready.set()
                    if self._stop.wait(PING_INTERVAL_S):
                        break
        except Exception as exc:  # recorded, never silently dropped
            self.error = f"{type(exc).__name__}: {exc}"
        finally:
            self._ready.set()

    def __enter__(self) -> "PingMonitor":
        self._thread.start()
        if not self._ready.wait(60):
            raise TimeoutError("ping monitor never completed a PING")
        return self

    def __exit__(self, *exc: object) -> None:
        self._stop.set()
        self._thread.join(timeout=900)


def monitored(srv: Any, fn: Callable[[], Any]) -> dict[str, Any]:
    """Run fn() while a PingMonitor runs. Errors are returned, not raised."""
    out: dict[str, Any] = {}
    with PingMonitor(srv) as mon:
        t0 = time.monotonic()
        try:
            out["value"] = fn()
        except RespError as exc:
            out["error"] = f"RespError: {exc.message}"
        except ConnectionClosed as exc:
            out["error"] = f"ConnectionClosed: {exc}"
        except Exception as exc:
            out["error"] = f"{type(exc).__name__}: {exc}"
        out["seconds"] = time.monotonic() - t0
    out["max_ping_ms"] = round(mon.max_ms, 1)
    out["pings"] = mon.pings
    if mon.error:
        out["monitor_error"] = mon.error
    return out


def _public(res: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in res.items() if k != "value"}


# -- config introspection ------------------------------------------------------
def config_get(srv: Any, name: str) -> Any:
    with srv.conn(timeout=60) as c:
        return c.call_raw("CONFIG", "GET", name)


def config_probe(srv: Any, name: str) -> tuple[str, str, dict[str, Any]]:
    reply = config_get(srv, name)
    if isinstance(reply, RespError):
        return "UNSUPPORTED", f"CONFIG GET {name} -> {reply.message}", {"reply": reply.message}
    if not reply:
        return "UNSUPPORTED", f"CONFIG GET {name} -> empty reply (parameter not exposed)", {"reply": []}
    value = _text(reply[1])
    return "INFO", f"{name} = {value}", {"value": value}


def bulk_params(srv: Any) -> dict[str, str]:
    with srv.conn(timeout=60) as c:
        flat = c.call_raw("CONFIG", "GET", "*")
    if isinstance(flat, RespError):
        return {"error": flat.message}
    return {
        _text(k): _text(v)
        for k, v in zip(flat[0::2], flat[1::2])
        if b"bulk" in k or b"proto" in k
    }


# -- lifecycle ---------------------------------------------------------------
class Lab:
    """Owns at most one live container for one config; can replace it after death."""

    def __init__(self, ctx: Any, spec: Any, profile: str, memory: str | None = None,
                 extra_args: tuple[str, ...] = ()) -> None:
        self.ctx = ctx
        self.spec = spec
        self.profile = profile
        self.memory = memory
        self.extra_args = extra_args
        self.srv: Any = None
        self._stack: contextlib.ExitStack | None = None

    def fresh(self) -> Any:
        self.close()
        stack = contextlib.ExitStack()
        self.srv = stack.enter_context(
            self.ctx.server(self.spec, self.profile, memory=self.memory, extra_args=self.extra_args)
        )
        self._stack = stack
        return self.srv

    def alive(self) -> bool:
        return self.srv is not None and self.srv.running()

    def close(self) -> None:
        if self._stack is not None:
            self._stack.close()
        self._stack = None
        self.srv = None


# -- uncapped requirements -----------------------------------------------------
def r81_proto_bulk(ctx: Any, srv: Any) -> None:
    try:
        status, text, ev = config_probe(srv, "proto-max-bulk-len")
    except (ConnectionClosed, OSError) as exc:
        status, text, ev = "ERROR", f"connect failed: {exc}", {}
    try:
        bulk = bulk_params(srv)
    except (ConnectionClosed, OSError) as exc:
        bulk = {"error": str(exc)}
    ctx.record("R8.1", srv, status, f"{text}; bulk/proto-named params: {bulk or 'none'}", bulk_params=bulk, **ev)


def info_memory(srv: Any) -> dict[str, str]:
    """INFO memory as a dict; a server error is returned under the "error" key."""
    with srv.conn(timeout=60) as c:
        raw = c.call_raw("INFO", "memory")
    if isinstance(raw, RespError):
        return {"error": raw.message}
    fields = {}
    for line in _text(raw).splitlines():
        key, sep, value = line.partition(":")
        if sep and not line.startswith("#"):
            fields[key] = value
    return fields


def r86_maxmemory_policy(ctx: Any, srv: Any) -> None:
    status, text, ev = config_probe(srv, "maxmemory-policy")
    _, mem_text, _ = config_probe(srv, "maxmemory")
    info = info_memory(srv)
    info_policy = info.get("maxmemory_policy")
    # Memory/eviction-related INFO fields (Garnet and EloqKV may expose only some of them).
    related = {k: v for k, v in info.items() if any(s in k for s in ("maxmemory", "policy", "evict", "used_memory"))}
    if "error" in info:
        info_text = f"INFO memory error: {info['error'][:120]}"
    elif info_policy is not None:
        info_text = f"INFO memory maxmemory_policy={info_policy}"
    else:
        info_text = "INFO memory has no maxmemory_policy field"
    if status == "INFO":
        note = "adapter can read the policy via CONFIG GET"
    elif info_policy is not None:
        status = "INFO"
        note = "adapter can read the policy via INFO memory (CONFIG GET does not expose it)"
    else:
        status = "UNSUPPORTED"
        note = "adapter cannot verify noeviction through CONFIG GET"
    ctx.record("R8.6", srv, status, f"{text}; {mem_text}; {info_text}; {note}",
               info_memory=related, info_maxmemory_policy=info_policy, **ev)


def r82_single(ctx: Any, srv: Any, size_mib: int) -> None:
    key = b"r8:u:s%d" % size_mib
    payload = payload_bytes(size_mib)
    want = sha256_hex(payload)
    try:
        c = srv.conn(timeout=900)
    except ConnectionClosed as exc:
        ctx.record("R8.2", srv, "FAIL", f"{size_mib} MiB single key: connect failed: {exc}", running=srv.running())
        return
    with c:
        s = monitored(srv, lambda: c.call("SET", key, payload))
        del payload
        g = monitored(srv, lambda: c.call("GET", key)) if "error" not in s else {"error": "skipped: SET failed"}
    got = g.get("value")
    if "error" in s:
        status = "FAIL"
        observed = f"{size_mib} MiB single key: SET failed after {s['seconds']:.2f}s: {s['error']}"
    elif "error" in g:
        status = "FAIL"
        observed = f"{size_mib} MiB single key: SET ok in {s['seconds']:.2f}s; GET failed: {g['error']}"
    else:
        match = isinstance(got, bytes) and sha256_hex(got) == want
        status = "PASS" if match and s.get("value") == "OK" else "FAIL"
        observed = (
            f"{size_mib} MiB single key: SET {s['seconds']:.2f}s (max PING {s['max_ping_ms']} ms, "
            f"{s['pings']} pings), GET {g['seconds']:.2f}s (max PING {g['max_ping_ms']} ms), "
            f"sha256 {'match' if match else 'MISMATCH'}"
        )
    if status == "FAIL" and not srv.running():
        observed += "; container EXITED"
    ctx.record(
        "R8.2", srv, status, observed,
        size_mib=size_mib,
        set=_public(s), get=_public(g),
        set_reply=s.get("value") if isinstance(s.get("value"), str) else None,
        get_len=len(got) if isinstance(got, bytes) else None,
        sha256_expected=want,
        sha256_actual=sha256_hex(got) if isinstance(got, bytes) else None,
    )


def r83_chunked(ctx: Any, srv: Any, size_mib: int) -> None:
    prefix = b"r8:u:c%d:" % size_mib
    want = hashlib.sha256()
    for i in range(size_mib):
        want.update(chunk_bytes(i))
    want_hex = want.hexdigest()
    try:
        c = srv.conn(timeout=900)
    except ConnectionClosed as exc:
        ctx.record("R8.3", srv, "FAIL", f"{size_mib} MiB chunked: connect failed: {exc}", running=srv.running())
        return
    written = {"n": 0}

    def write() -> None:
        for start in range(0, size_mib, PIPELINE):
            idxs = range(start, min(start + PIPELINE, size_mib))
            replies = c.pipeline([(b"SET", prefix + b"%05d" % i, chunk_bytes(i)) for i in idxs])
            for r in replies:
                if isinstance(r, RespError):
                    raise r
                written["n"] += 1

    def read() -> str:
        h = hashlib.sha256()
        for start in range(0, size_mib, PIPELINE):
            idxs = range(start, min(start + PIPELINE, size_mib))
            replies = c.pipeline([(b"GET", prefix + b"%05d" % i) for i in idxs])
            for r in replies:
                if isinstance(r, RespError):
                    raise r
                if r is None:
                    raise ValueError("missing chunk on read-back")
                h.update(r)
        return h.hexdigest()

    with c:
        w = monitored(srv, write)
        r = monitored(srv, read) if "error" not in w else {"error": "skipped: write failed"}
    if "error" in w:
        status = "FAIL"
        observed = f"{size_mib} MiB chunked: {written['n']}/{size_mib} chunks SET before error: {w['error']}"
    elif "error" in r:
        status = "FAIL"
        observed = f"{size_mib} MiB chunked: SET {w['seconds']:.2f}s (max PING {w['max_ping_ms']} ms); GET failed: {r['error']}"
    else:
        match = r.get("value") == want_hex
        status = "PASS" if match else "FAIL"
        observed = (
            f"{size_mib} MiB as {size_mib} x 1 MiB keys, pipeline {PIPELINE}: SET {w['seconds']:.2f}s "
            f"(max PING {w['max_ping_ms']} ms, {w['pings']} pings), GET {r['seconds']:.2f}s "
            f"(max PING {r['max_ping_ms']} ms), reassembly sha256 {'match' if match else 'MISMATCH'}"
        )
    if status == "FAIL" and not srv.running():
        observed += "; container EXITED"
    ctx.record("R8.3", srv, status, observed, size_mib=size_mib, write=_public(w), read=_public(r),
               chunks_written=written["n"])


def run_uncapped(ctx: Any, spec: Any) -> None:
    lab = Lab(ctx, spec, ctx.durable_profile(spec))
    try:
        srv = lab.fresh()
        r81_proto_bulk(ctx, srv)
        r86_maxmemory_policy(ctx, srv)
        for size in (1, 16, 64, 256):
            if not lab.alive():
                ctx.record("R8.2", lab.srv, "FAIL", f"container EXITED before the {size} MiB step", size_mib=size)
                lab.fresh()
            r82_single(ctx, lab.srv, size)
        for size in (64, 256):
            if not lab.alive():
                ctx.record("R8.3", lab.srv, "FAIL", f"container EXITED before the {size} MiB chunked step", size_mib=size)
                lab.fresh()
            r83_chunked(ctx, lab.srv, size)
    finally:
        lab.close()


# -- memory-capped steps (R8.4 / R8.5) -----------------------------------------
def act_write_single(size_mib: int, slug: str) -> Callable[[Any, list], dict[str, Any]]:
    key = b"r8:" + slug.encode()

    def action(srv: Any, entries: list) -> dict[str, Any]:
        payload = payload_bytes(size_mib)
        digest = sha256_hex(payload)
        try:
            c = srv.conn(timeout=900)
        except ConnectionClosed as exc:
            return {"error": f"ConnectionClosed: {exc}", "summary": f"SET {size_mib} MiB: connect failed"}
        with c:
            res = monitored(srv, lambda: c.call("SET", key, payload))
        if "error" not in res and res.get("value") != "OK":
            res["error"] = f"unexpected reply {res.get('value')!r}"
        if "error" in res:
            res["summary"] = f"SET {size_mib} MiB failed after {res['seconds']:.2f}s: {res['error']}"
        else:
            res["summary"] = f"SET {size_mib} MiB ok in {res['seconds']:.2f}s (max PING {res['max_ping_ms']} ms)"
            entries.append({"kind": "single", "key": key, "sha256": digest, "size_mib": size_mib})
        return res

    return action


def act_write_chunked(n: int, slug: str) -> Callable[[Any, list], dict[str, Any]]:
    prefix = b"r8:" + slug.encode() + b":"

    def action(srv: Any, entries: list) -> dict[str, Any]:
        written = {"n": 0}
        try:
            c = srv.conn(timeout=900)
        except ConnectionClosed as exc:
            return {"error": f"ConnectionClosed: {exc}", "summary": f"{n} chunks: connect failed"}

        def write() -> None:
            for start in range(0, n, PIPELINE):
                idxs = range(start, min(start + PIPELINE, n))
                replies = c.pipeline([(b"SET", prefix + b"%05d" % i, chunk_bytes(i)) for i in idxs])
                for r in replies:
                    if isinstance(r, RespError):
                        raise r
                    written["n"] += 1

        with c:
            res = monitored(srv, write)
        if written["n"]:
            entries.append({"kind": "chunked", "prefix": prefix, "n": written["n"]})
        if "error" in res:
            res["summary"] = (
                f"{written['n']}/{n} x 1 MiB chunks SET in {res['seconds']:.2f}s before error: {res['error']}"
            )
        else:
            res["summary"] = (
                f"{n} x 1 MiB chunks SET in {res['seconds']:.2f}s (max PING {res['max_ping_ms']} ms)"
            )
        res["chunks_written"] = written["n"]
        return res

    return action


def act_readback(srv: Any, entries: list) -> dict[str, Any]:
    if not entries:
        return {"skipped": True, "summary": "no data survived the previous step; nothing to read back"}
    from_entries = sum(e["n"] if e["kind"] == "chunked" else 1 for e in entries)
    res = monitored(srv, lambda: verify_entries(srv, entries, full=True))
    if "error" in res:
        res["mismatch"] = False
        res["summary"] = f"read back {from_entries} values in {res['seconds']:.2f}s: {res['error']}"
        return res
    ok, detail = res["value"]
    res["mismatch"] = not ok
    res["summary"] = f"read back in {res['seconds']:.2f}s (max PING {res['max_ping_ms']} ms): {detail}"
    return res


def verify_entries(srv: Any, entries: list, full: bool) -> tuple[bool, str]:
    """Verify stored values: full re-hash, or first/middle/last chunk per chunked entry."""
    if not entries:
        return True, "no entries written in this container"
    checked = 0
    try:
        with srv.conn(timeout=900) as c:
            for e in entries:
                if e["kind"] == "single":
                    got = c.call("GET", e["key"])
                    if not isinstance(got, bytes) or sha256_hex(got) != e["sha256"]:
                        return False, f"{e['key']!r} mismatch"
                    checked += 1
                    continue
                n = e["n"]
                idxs = list(range(n)) if full else sorted({0, n // 2, n - 1})
                for start in range(0, len(idxs), PIPELINE):
                    batch = idxs[start:start + PIPELINE]
                    replies = c.pipeline([(b"GET", e["prefix"] + b"%05d" % i) for i in batch])
                    for i, r in zip(batch, replies):
                        if isinstance(r, RespError):
                            raise r
                        if r is None or sha256_hex(r) != chunk_sha256(i):
                            return False, f"chunk {i} of {e['prefix']!r} mismatch"
                        checked += 1
    except (RespError, ConnectionClosed, OSError) as exc:
        return False, f"{type(exc).__name__}: {exc}"
    return True, f"{checked} values hash-checked ({'full' if full else 'sampled'})"


def run_capped(ctx: Any, req: str, lab: Lab, label: str,
               steps: list[tuple[str, Callable[[Any, list], dict[str, Any]]]],
               pre: Callable[[Any], None] | None = None) -> None:
    entries: list[dict[str, Any]] = []
    lab.fresh()
    if pre is not None:
        pre(lab.srv)
    for name, action in steps:
        fresh = False
        if not lab.alive():
            # Previous step's container died (already recorded FAIL): fresh container, no data.
            lab.fresh()
            entries.clear()
            fresh = True
        srv = lab.srv
        res = action(srv, entries)
        if res.get("skipped"):
            ctx.record(req, srv, "INFO", f"[{label}] {name}: {res['summary']}")
            continue
        if "ConnectionClosed" in res.get("error", ""):
            with contextlib.suppress(TimeoutError):
                wait_until(lambda: not srv.running(), 5, f"{srv.name} to exit after connection loss")
        alive = srv.running()
        state = srv.state() if not alive else {}
        if alive:
            mem = srv.stats().get("MemUsage", "n/a")
            ok, vdetail = verify_entries(srv, entries, full=False)
            container = "running"
        else:
            mem = "n/a"
            ok, vdetail = False, "skipped: container not running"
            container = f"EXITED (OOMKilled={state.get('OOMKilled')}, ExitCode={state.get('ExitCode')})"
        if not alive or res.get("mismatch") or not ok:
            status = "FAIL"
        elif "error" in res:
            status = "LIMIT" if res["error"].startswith("RespError") else "FAIL"
        else:
            status = "PASS"
        note = " | FRESH container: previous one exited, earlier data absent" if fresh else ""
        observed = (
            f"[{label}] {name}: {res['summary']} | container {container} | MemUsage {mem} | "
            f"verify: {vdetail}{note}"
        )
        ctx.record(
            req, srv, status, observed,
            step=name, running=alive, oom_killed=state.get("OOMKilled"),
            exit_code=state.get("ExitCode"), mem_usage=mem, verify=vdetail,
            fresh_container=fresh, result=_public(res),
        )


def steps_r84() -> list[tuple[str, Callable[[Any, list], dict[str, Any]]]]:
    steps: list[tuple[str, Callable[[Any, list], dict[str, Any]]]] = [
        ("64 MiB single key", act_write_single(64, "s64")),
    ]
    if CAPPED_SINGLE_256:
        steps.append(("256 MiB single key", act_write_single(256, "s256")))
    steps.append(("256 MiB chunked (1 MiB keys)", act_write_chunked(256, "c256")))
    steps.append(("~1.5 GiB dataset (1 MiB keys)", act_write_chunked(1536, "d1536")))
    return steps


def steps_r85() -> list[tuple[str, Callable[[Any, list], dict[str, Any]]]]:
    return [
        ("write 1 GiB (1 MiB keys)", act_write_chunked(1024, "d1024")),
        ("read back 1 GiB", act_readback),
    ]


CAPPED_R84 = [
    ("kvrocks", "sync-lowram", "700m", (), "kvrocks sync-lowram mem=700m"),
    ("kvrocks", "sync-lowram", "512m", (), "kvrocks sync-lowram mem=512m"),
    ("redis", "aof-always", "700m", MAXMEM_450, "redis aof-always mem=700m maxmemory=450mb noeviction"),
    ("valkey", "aof-always", "700m", MAXMEM_450, "valkey aof-always mem=700m maxmemory=450mb noeviction"),
    ("garnet", "aof-wait-tier", "700m", (), "garnet aof-wait-tier mem=700m"),
    ("garnet", "aof-wait-tier", "512m", (), "garnet aof-wait-tier mem=512m"),
    ("eloqkv", "wal-lowram", "700m", (), "eloqkv wal-lowram mem=700m"),
    ("eloqkv", "wal-lowram", "512m", (), "eloqkv wal-lowram mem=512m"),
    ("lavik", "direct-lowram", "700m", (), "lavik direct-lowram mem=700m"),
    ("lavik", "direct-lowram", "512m", (), "lavik direct-lowram mem=512m"),
]

CAPPED_R85 = [
    ("kvrocks", "sync", "2g", (), "kvrocks sync mem=2g (default block cache)"),
    ("kvrocks", "sync", "2g", ("--rocksdb.block_cache_size", "512"), "kvrocks sync mem=2g block_cache=512"),
    ("redis", "aof-always", "2g", MAXMEM_1500, "redis aof-always mem=2g maxmemory=1500mb noeviction"),
    ("valkey", "aof-always", "2g", MAXMEM_1500, "valkey aof-always mem=2g maxmemory=1500mb noeviction"),
    ("garnet", "aof-wait-tier", "2g", (), "garnet aof-wait-tier mem=2g"),
    ("eloqkv", "wal-2g", "2g", (), "eloqkv wal-2g mem=2g"),
    ("lavik", "direct-2g", "2g", (), "lavik direct-2g mem=2g"),
]


def _guard(ctx: Any, req: str, label: str, fn: Callable[[], None]) -> None:
    try:
        fn()
    except subprocess.CalledProcessError as exc:
        ctx.record(req, label, "FAIL", f"docker step failed: {(exc.stderr or str(exc)).strip()[-400:]}")
    except TimeoutError as exc:  # e.g. a server OOM-killed under its cgroup before it answers PING
        ctx.record(req, label, "FAIL", f"timed out during setup (server unresponsive or died): {exc}")
    except RuntimeError as exc:
        ctx.record(req, label, "FAIL", f"server did not start or died during setup: {exc}")
    except Exception as exc:  # probe/harness bug: keep the trace
        ctx.record(req, label, "ERROR", f"{type(exc).__name__}: {exc}", trace=traceback.format_exc())


def run(ctx: Any) -> None:
    specs = {s.name: s for s in ctx.servers}
    for name, spec in specs.items():
        _guard(ctx, "R8.1/R8.2/R8.3/R8.6", name, lambda spec=spec: run_uncapped(ctx, spec))

    for name, profile, memory, extra, label in CAPPED_R84:
        if name not in specs:
            continue
        spec = specs[name]

        def capped(spec=spec, profile=profile, memory=memory, extra=extra, label=label) -> None:
            lab = Lab(ctx, spec, profile, memory=memory, extra_args=extra)
            try:
                run_capped(ctx, "R8.4", lab, label, steps_r84())
            finally:
                lab.close()

        _guard(ctx, "R8.4", label, capped)

    for name, profile, memory, extra, label in CAPPED_R85:
        if name not in specs:
            continue
        spec = specs[name]

        def pre(srv: Any, spec=spec) -> None:
            if spec.name == "kvrocks":
                status, text, ev = config_probe(srv, "rocksdb.block_cache_size")
                ctx.record("R8.5", srv, status, f"[{label}] {text}", **ev)

        def capped85(spec=spec, profile=profile, memory=memory, extra=extra, label=label, pre=pre) -> None:
            lab = Lab(ctx, spec, profile, memory=memory, extra_args=extra)
            try:
                run_capped(ctx, "R8.5", lab, label, steps_r85(), pre=pre)
            finally:
                lab.close()

        _guard(ctx, "R8.5", label, capped85)
