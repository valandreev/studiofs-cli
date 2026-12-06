"""R1.9 publication atomicity at the memory limit (noeviction).

Concern: Lua does not roll back (R1.4). If a write in the middle of a
publication could fail with OOM, the head or some events could persist without
the receipt. This probe runs the same declared-key publication in three forms:

* ``eval``    -- EVAL without a shebang line (legacy script),
* ``shebang`` -- EVAL whose first line is ``#!lua`` (flagged script),
* ``fcall``   -- a Redis Function (FCALL),

in two memory states:

* ``over``  -- used_memory is above maxmemory before the call,
* ``edge``  -- used_memory is just below maxmemory and the publication writes
              3 MiB of events (generated inside Lua, so the request is small),
              far more than the remaining headroom. The first write passes the
              memory check; the later ones push used_memory over the limit.

Each call must be all-or-nothing: either refused with no writes, or applied
completely (head, every event, receipt). Kvrocks has no maxmemory limit and is
recorded as not applicable.

Garnet and EloqKV have no ``maxmemory`` or FUNCTION support, so they get their
own paths (``_run_garnet``, ``_run_eloqkv``): a ZADD-backed publication (sorted
set instead of Streams), ``fcall`` recorded as UNSUPPORTED, and memory limits
taken from the server's own flags (``-m`` / ``--storage-tier`` for Garnet,
``--node_memory_limit_mb`` for EloqKV). Their variant profiles are derived
from the pinned profiles in ``servers.py`` without editing that file.
"""

from __future__ import annotations

import dataclasses

from resp import ConnectionClosed, RespError

MAXMEMORY = "24mb"
FILL_VALUE = b"f" * (256 * 1024)
EVENT_SIZE = 1024 * 1024  # built inside Lua so the request itself stays small
EVENTS = 3
PIPELINE = 8

BODY = """
local v = redis.call('INCR', KEYS[1])
local payload = string.rep('e', tonumber(ARGV[3]))
for i = 1, tonumber(ARGV[2]) do
  redis.call('XADD', KEYS[2], v .. '-' .. i, 'p', payload)
end
redis.call('HSET', KEYS[3], ARGV[1], v)
return v
"""
EVAL_SCRIPT = BODY
SHEBANG_SCRIPT = "#!lua\n" + BODY
FUNCTION_LIB = (
    "#!lua name=sfs1040oom\n"
    "redis.register_function('sfs1040_publish', function(KEYS, ARGV)\n"
    + BODY
    + "\nend)\n"
)

# Garnet has no Streams: the same publication with one sorted-set member per event.
ZADD_BODY = """
local v = redis.call('INCR', KEYS[1])
local payload = string.rep('e', tonumber(ARGV[3]))
for i = 1, tonumber(ARGV[2]) do
  redis.call('ZADD', KEYS[2], v, v .. '-' .. i .. ':' .. payload)
end
redis.call('HSET', KEYS[3], ARGV[1], v)
return v
"""
ZADD_SCRIPT = ZADD_BODY
ZADD_SHEBANG = "#!lua\n" + ZADD_BODY

# Garnet RAM-only: log memory capped at 32 MiB, no storage tier. Garnet rejects
# -m 32m with its default 16 MiB log page ("Target size must be at least 4 pages"),
# so the page is set to 4 MiB (8 pages).
GARNET_LOG_FLAGS = ("-m", "32m", "-p", "4m")
GARNET_RAM_FLAGS = (*GARNET_LOG_FLAGS, "-i", "16m", "--aof-memory", "64m")
GARNET_FILL_KEYS = 1024  # 256 MiB ceiling; a 32 MiB log must refuse well before this
# Garnet SSD-tiered: 64 MiB of 256 KiB keys, twice the -m 32m budget.
TIER_FILL_KEYS = 256
# EloqKV: 100 MiB of 256 KiB keys against node_memory_limit_mb=64.
ELOQ_MEMORY_MB = 64
ELOQ_FILL_KEYS = 400


def _keys(form: str, state: str) -> list[str]:
    tag = f"{{oom-{form}-{state}}}"
    return [f"{tag}:head", f"{tag}:events", f"{tag}:receipts"]


def _call(c, form: str, keys: list[str]):
    argv = ["rcpt-1", EVENTS, EVENT_SIZE]
    if form == "fcall":
        return c.call_raw("FCALL", "sfs1040_publish", 3, *keys, *argv)
    script = SHEBANG_SCRIPT if form == "shebang" else EVAL_SCRIPT
    return c.call_raw("EVAL", script, 3, *keys, *argv)


def _call_zadd(c, form: str, keys: list[str]):
    argv = ["rcpt-1", EVENTS, EVENT_SIZE]
    script = ZADD_SHEBANG if form == "shebang" else ZADD_SCRIPT
    return c.call_raw("EVAL", script, 3, *keys, *argv)


def _state(c, keys: list[str], events_cmd: str = "XLEN") -> dict:
    head = c.call("GET", keys[0])
    return {
        "head": int(head) if head is not None else 0,
        "events": c.call(events_cmd, keys[1]),
        "receipt": c.call("HGET", keys[2], "rcpt-1"),
    }


def _used(c) -> int:
    info = c.call("INFO", "memory").decode()
    return int(next(line.split(":", 1)[1] for line in info.splitlines() if line.startswith("used_memory:")))


def _fill_until_oom(c, start: int) -> int:
    i = start
    while True:
        r = c.call_raw("SET", f"fill:{i}", FILL_VALUE)
        if isinstance(r, RespError):
            if r.kind != "OOM":
                raise r
            return i
        i += 1
        if i - start > 10_000:
            raise RuntimeError("maxmemory never reached")


def _to_edge(c, filled: int) -> None:
    """Free fill keys until a small write is accepted again (just below the limit)."""
    for i in range(filled - 1, -1, -1):
        c.call("DEL", f"fill:{i}")
        probe = c.call_raw("SET", "edge-probe", b"x")
        if not isinstance(probe, RespError):
            c.call("DEL", "edge-probe")
            return
    raise RuntimeError("could not get below maxmemory")


def _is_oom(reply: RespError) -> bool:
    """An OOM refusal, bare or wrapped by the scripting layer.

    The pinned servers return a bare ``OOM command not allowed ...`` even from
    inside a script, but a script error may also wrap it as ``ERR ... OOM
    command not allowed ...``. The full phrase is required so that unrelated
    errors that merely mention "OOM" are not accepted.
    """
    return reply.kind == "OOM" or "OOM command not allowed" in reply.message


def _classify(reply, after: dict) -> tuple[str, str]:
    complete = after["head"] == 1 and after["events"] == EVENTS and after["receipt"] == b"1"
    untouched = after["head"] == 0 and after["events"] == 0 and after["receipt"] is None
    if isinstance(reply, RespError):
        if not untouched:
            return "PARTIAL", reply.message[:120]
        # Only an OOM refusal tests maxmemory; any other error is a probe or server problem.
        return ("refused" if _is_oom(reply) else "other-error"), reply.message[:120]
    return ("applied" if complete else "PARTIAL"), repr(reply)


def run(ctx) -> None:
    for spec in ctx.servers:
        if spec.family == "kvrocks":
            ctx.record("R1.9", spec, "INFO",
                       "not applicable: Kvrocks has no maxmemory limit (R8.6); disk-full behavior is out of scope")
            continue
        if spec.family in ("garnet", "eloqkv", "lavik"):
            runner = {"garnet": _run_garnet, "eloqkv": _run_eloqkv, "lavik": _run_lavik}[spec.family]
            try:
                runner(ctx, spec)
            except (RuntimeError, OSError, ConnectionClosed) as exc:
                ctx.record("R1.9", spec, "FAIL", f"server did not start or died during the run: {type(exc).__name__}: {exc}")
            continue
        with ctx.server(spec, extra_args=("--maxmemory", MAXMEMORY, "--maxmemory-policy", "noeviction")) as srv:
            with srv.conn(60) as c:
                c.call("FUNCTION", "LOAD", "REPLACE", FUNCTION_LIB)
                limit = int(c.call("CONFIG", "GET", "maxmemory")[1])
                filled = 0
                for state in ("over", "edge"):
                    for form in ("eval", "shebang", "fcall"):
                        filled = _fill_until_oom(c, filled)
                        if state == "over":
                            # Put used_memory genuinely above the limit for a small request.
                            current_limit = _used(c) - 1024 * 1024
                            c.call("CONFIG", "SET", "maxmemory", current_limit)
                        else:
                            current_limit = limit
                            _to_edge(c, filled)
                        keys = _keys(form, state)
                        used_before = _used(c)
                        reply = _call(c, form, keys)
                        after = _state(c, keys)
                        used_after = _used(c)
                        c.call("CONFIG", "SET", "maxmemory", limit)
                        outcome, detail = _classify(reply, after)
                        precondition = used_before > current_limit if state == "over" else used_before < current_limit
                        if outcome in ("PARTIAL", "other-error"):
                            status = "FAIL"
                        elif not precondition:
                            status = "INFO"  # the memory state was not the one under test
                        elif state == "over" and outcome != "refused":
                            status = "FAIL"
                        else:
                            status = "PASS"
                        ctx.record(
                            f"R1.9-{state}-{form}", srv, status,
                            f"{state} limit, {form}: {outcome} ({detail}); head={after['head']} "
                            f"events={after['events']}/{EVENTS} receipt={after['receipt']!r}; "
                            f"used_memory {used_before} -> {used_after}, maxmemory {current_limit}"
                            + ("" if precondition else "; precondition not met"),
                            used_before=used_before, used_after=used_after, maxmemory=current_limit, after=after,
                        )
                        # Release the publication's memory so the next case starts clean.
                        c.call("DEL", *keys)


# -- shared helpers for Garnet / EloqKV ----------------------------------------
def _variant(spec, name: str, args: tuple[str, ...]):
    """The same server with one extra pinned profile; ``servers.py`` stays untouched."""
    return dataclasses.replace(spec, profiles={**spec.profiles, name: args})


def _with_flag(args: tuple[str, ...], flag: str, value: str) -> tuple[str, ...]:
    i = args.index(flag)
    return args[: i + 1] + (value,) + args[i + 2:]


def _fill(c, count: int) -> tuple[int, RespError | None]:
    """SET fill:i (256 KiB each) until ``count`` keys or the first error. Returns (accepted, error)."""
    for i in range(count):
        r = c.call_raw("SET", f"fill:{i}", FILL_VALUE)
        if isinstance(r, RespError):
            return i, r
    return count, None


def _verify_fill(c, count: int) -> tuple[int, int]:
    """(keys still present, keys reading back byte-identical) among fill:0..count-1.

    A missing key means evicted or lost; present-but-different means corrupted.
    """
    present = intact = 0
    for start in range(0, count, PIPELINE):
        idx = range(start, min(start + PIPELINE, count))
        replies = c.pipeline([(b"GET", f"fill:{i}".encode()) for i in idx])
        for r in replies:
            present += isinstance(r, bytes)
            intact += r == FILL_VALUE
    return present, intact


def _free_to_edge(c, accepted: int) -> bool:
    """Delete fill keys until a small write is accepted again. False if none of the deletes freed room."""
    for i in range(accepted - 1, -1, -1):
        c.call_raw("DEL", f"fill:{i}")
        probe = c.call_raw("SET", "edge-probe", b"x")
        if not isinstance(probe, RespError):
            c.call_raw("DEL", "edge-probe")
            return True
    return False


def _publish(ctx, srv, c, req: str, tag: str, form: str, state: str, expect: str,
             precondition: bool = True, streams: bool = False) -> None:
    """One publication (ZADD, or Streams/FCALL with ``streams``); ``expect`` is "refused", "applied" or "either". Partial writes always FAIL."""
    keys = _keys(f"{tag}-{form}", state)
    reply = _call(c, form, keys) if streams else _call_zadd(c, form, keys)
    after = _state(c, keys, "XLEN" if streams else "ZCARD")
    outcome, detail = _classify(reply, after)
    if not precondition:
        status = "INFO"
    elif outcome == "other-error" and "Compilation error" in detail and after["events"] == 0:
        # Garnet's EVAL rejects a #!lua shebang before running anything: the form is unsupported, nothing is written.
        status = "UNSUPPORTED"
    elif outcome in ("PARTIAL", "other-error"):
        status = "FAIL"
    elif expect == "either" or outcome == expect:
        status = "PASS"
    else:
        status = "FAIL"
    ctx.record(
        f"{req}-{state}-{form}", srv, status,
        f"{state}, {form} (ZADD publication): {outcome} ({detail}); head={after['head']} "
        f"events={after['events']}/{EVENTS} receipt={after['receipt']!r}; expected {expect}"
        + ("" if precondition else "; precondition not met"),
        after=after, outcome=outcome, expected=expect,
    )
    c.call_raw("DEL", *keys)


def _record_fcall(ctx, srv, family: str) -> None:
    ctx.record("R1.9-fcall", srv, "UNSUPPORTED",
               f"{family} has no FUNCTION LOAD / FCALL; publication covered by eval and shebang only")


# -- Garnet ----------------------------------------------------------------------
def _run_garnet(ctx, spec) -> None:
    _run_garnet_ram(ctx, spec)
    _run_garnet_tier(ctx, spec)


def _run_garnet_ram(ctx, spec) -> None:
    """RAM-only (no --storage-tier): does -m 32m refuse with OOM, or silently evict?"""
    ram = _variant(spec, "ram-32m", spec.profiles["aof-wait-tx"] + GARNET_RAM_FLAGS)
    with ctx.server(ram, "ram-32m") as srv:
        _record_fcall(ctx, srv, "Garnet 2.2.14")
        with srv.conn(60) as c:
            try:
                accepted, err = _fill(c, GARNET_FILL_KEYS)
                present, intact = _verify_fill(c, accepted)
            except (ConnectionClosed, OSError) as exc:
                ctx.record("R1.9-ram-fill", srv, "FAIL",
                           f"connection lost during fill: {type(exc).__name__}: {exc}; running={srv.running()}")
                return
            evidence = {"accepted": accepted, "present": present, "intact": intact,
                        "error": err.message if err else None}
            fill0 = c.call_raw("GET", "fill:0") == FILL_VALUE
            if err is not None and not _is_oom(err):
                status = "FAIL"
                observed = f"fill: SET {accepted} failed with a non-OOM error: {err.message[:120]}"
            elif intact < accepted:
                status = "FAIL"
                observed = (f"silent eviction: all {accepted} SETs returned OK, but only {present} keys remain "
                            f"({accepted - present} gone, {intact} identical); fill:0 readable={fill0}")
                if err is not None:
                    observed += f"; then refused: {err.message[:120]}"
            elif err is None:
                status = "INFO"
                observed = (f"no OOM and no eviction in {accepted} x 256 KiB "
                            f"({accepted // 4} MiB): -m 32m was not enforced without a storage tier")
            else:
                status = "PASS"
                observed = (f"OOM refusal at key {accepted} ({err.message[:100]}); all {accepted} earlier keys "
                            f"read back identical, fill:0 readable={fill0}")
            ctx.record("R1.9-ram-fill", srv, status, observed, **evidence)

            if err is None or not _is_oom(err) or intact < accepted:
                ctx.record("R1.9-ram-over", srv, "INFO",
                           "publication over/edge not run: memory was not refused with intact data first")
                return
            _publish(ctx, srv, c, "R1.9-ram", "ram", "eval", "over", expect="refused")
            _publish(ctx, srv, c, "R1.9-ram", "ram", "shebang", "over", expect="refused")
            if _free_to_edge(c, accepted):
                _publish(ctx, srv, c, "R1.9-ram", "ram", "eval", "edge", expect="either")
                _publish(ctx, srv, c, "R1.9-ram", "ram", "shebang", "edge", expect="either")
            else:
                ctx.record("R1.9-ram-edge", srv, "INFO",
                           f"edge state not reached: deleting all {accepted} fill keys did not free room "
                           f"for a 1 KiB write (log memory is reclaimed only by later compaction)")


def _run_garnet_tier(ctx, spec) -> None:
    """SSD tier (-m 32m, --storage-tier): 64 MiB must spill to disk without eviction or OOM."""
    tier_args = _with_flag(_with_flag(spec.profiles["aof-wait-tier"], "-m", "32m"), "-i", "16m")
    tier_args += ("-p", "4m")  # same 4 MiB log page as the RAM case (see GARNET_LOG_FLAGS)
    tier = _variant(spec, "tier-32m", tier_args)
    with ctx.server(tier, "tier-32m") as srv:
        with srv.conn(60) as c:
            try:
                accepted, err = _fill(c, TIER_FILL_KEYS)
                present, intact = _verify_fill(c, accepted)
            except (ConnectionClosed, OSError) as exc:
                ctx.record("R1.9-tier-fill", srv, "FAIL",
                           f"connection lost during fill: {type(exc).__name__}: {exc}; running={srv.running()}")
                return
            fill0 = c.call_raw("GET", "fill:0") == FILL_VALUE
            if err is not None:
                status = "FAIL"
                observed = f"SET refused at key {accepted} with -m 32m --storage-tier: {err.message[:120]}"
            elif intact < accepted:
                status = "FAIL"
                observed = (f"{accepted - present} of {accepted} keys (64 MiB, -m 32m) gone and "
                            f"{present - intact} changed (fill:0 readable={fill0})")
            else:
                status = "PASS"
                observed = (f"{accepted} x 256 KiB = {accepted // 4} MiB written with -m 32m; all keys read back "
                            f"identical, fill:0 readable={fill0}")
            ctx.record("R1.9-tier-fill", srv, status, observed, accepted=accepted, present=present,
                       intact=intact, error=err.message if err else None)
            for form in ("eval", "shebang"):
                _publish(ctx, srv, c, "R1.9-tier", "tier", form, "spill", expect="applied")


# -- EloqKV ----------------------------------------------------------------------
def _run_eloqkv(ctx, spec) -> None:
    """WAL with a 64 MiB node memory cap: 100 MiB of 256 KiB keys must not be evicted."""
    args = tuple(a for a in spec.profiles["wal"] if not a.startswith("--node_memory_limit_mb="))
    small = _variant(spec, "wal-64mb", args + (f"--node_memory_limit_mb={ELOQ_MEMORY_MB}",))
    with ctx.server(small, "wal-64mb") as srv:
        _record_fcall(ctx, srv, "EloqKV 1.3.8")
        with srv.conn(60) as c:
            try:
                accepted, err = _fill(c, ELOQ_FILL_KEYS)
                present, intact = _verify_fill(c, accepted)
            except (ConnectionClosed, OSError) as exc:
                ctx.record("R1.9-eloq-fill", srv, "FAIL",
                           f"connection lost during fill: {type(exc).__name__}: {exc}; running={srv.running()}")
                return
            fill0 = c.call_raw("GET", "fill:0") == FILL_VALUE
            if err is not None and not _is_oom(err):
                status = "FAIL"
                observed = f"SET {accepted} failed with a non-OOM error: {err.message[:120]}"
            elif intact < accepted:
                status = "FAIL"
                observed = (f"lost: {accepted - present} of {accepted} accepted keys gone and "
                            f"{present - intact} changed (fill:0 readable={fill0})")
            elif err is None:
                status = "PASS"
                observed = (f"{accepted} x 256 KiB = {accepted // 4} MiB against node_memory_limit_mb={ELOQ_MEMORY_MB}; "
                            f"all keys read back identical (disk-tiered, not evicted), fill:0 readable={fill0}")
            else:
                status = "INFO"
                observed = (f"OOM refusal at key {accepted} ({err.message[:100]}); all {accepted} earlier keys "
                            f"read back identical, fill:0 readable={fill0}")
            ctx.record("R1.9-eloq-fill", srv, status, observed, accepted=accepted, present=present,
                       intact=intact, error=err.message if err else None)
            _publish(ctx, srv, c, "R1.9-eloq", "eloq", "eval", "loaded", expect="either")


# -- Lavik -----------------------------------------------------------------------
# --max-memory=280mb over 2 threads: idle used_memory is ~237 MiB, leaving ~40 MiB for data.
LAVIK_PROFILE = ("--data-size-mb=256", "--threads=2", "--max-memory=280mb", "--record-crc", "--flush-max-ms=1")
LAVIK_FILL_KEYS = 400  # 100 MiB of 256 KiB keys: well past the limit


def _run_lavik(ctx, spec) -> None:
    """Lavik with a 280 MB memory cap: fill until OOM (or spill), then eval/shebang/fcall at both edges."""
    small = _variant(spec, "oom-280m", LAVIK_PROFILE)
    with ctx.server(small, "oom-280m") as srv:
        with srv.conn(60) as c:
            c.call("FUNCTION", "LOAD", "REPLACE", FUNCTION_LIB)
            info = c.call("INFO", "memory").decode()
            policy = next((ln.split(":", 1)[1] for ln in info.splitlines() if ln.startswith("maxmemory_policy:")),
                          "absent")
            idle = _used(c)
            accepted, err = _fill(c, LAVIK_FILL_KEYS)
            present, intact = _verify_fill(c, accepted)
            fill0 = c.call_raw("GET", "fill:0") == FILL_VALUE
            if err is not None and not _is_oom(err):
                status = "FAIL"
                observed = f"SET {accepted} failed with a non-OOM error: {err.message[:120]}"
            elif intact < accepted:
                status = "FAIL"
                observed = (f"lost: {accepted - present} of {accepted} accepted keys gone and "
                            f"{present - intact} changed (fill:0 readable={fill0})")
            elif err is None:
                status = "INFO"
                observed = (f"no OOM and no eviction in {accepted} x 256 KiB ({accepted // 4} MiB) under maxmemory 280mb; "
                            f"all keys read back identical, fill:0 readable={fill0}")
            else:
                status = "PASS"
                observed = (f"OOM refusal at key {accepted} ({err.message[:100]}); all {accepted} earlier keys "
                            f"read back identical, fill:0 readable={fill0}")
            ctx.record("R1.9-lavik-fill", srv, status,
                       f"{observed}; maxmemory_policy:{policy}; idle used_memory {idle}",
                       accepted=accepted, present=present, intact=intact, error=err.message if err else None)

            if err is None or not _is_oom(err) or intact < accepted:
                ctx.record("R1.9-lavik-over", srv, "INFO",
                           "publication over/edge not run: memory was not refused with intact data first")
                return
            for form in ("eval", "shebang", "fcall"):
                _publish(ctx, srv, c, "R1.9-lavik", "lavik", form, "over", expect="refused", streams=True)
            if _free_to_edge(c, accepted):
                for form in ("eval", "shebang", "fcall"):
                    _publish(ctx, srv, c, "R1.9-lavik", "lavik", form, "edge", expect="either", streams=True)
            else:
                ctx.record("R1.9-lavik-edge", srv, "INFO",
                           f"edge state not reached: deleting all {accepted} fill keys did not free room for a 1 KiB write")
