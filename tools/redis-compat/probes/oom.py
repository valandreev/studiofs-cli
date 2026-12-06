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
"""

from __future__ import annotations

from resp import RespError

MAXMEMORY = "24mb"
FILL_VALUE = b"f" * (256 * 1024)
EVENT_SIZE = 1024 * 1024  # built inside Lua so the request itself stays small
EVENTS = 3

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


def _keys(form: str, state: str) -> list[str]:
    tag = f"{{oom-{form}-{state}}}"
    return [f"{tag}:head", f"{tag}:events", f"{tag}:receipts"]


def _call(c, form: str, keys: list[str]):
    argv = ["rcpt-1", EVENTS, EVENT_SIZE]
    if form == "fcall":
        return c.call_raw("FCALL", "sfs1040_publish", 3, *keys, *argv)
    script = SHEBANG_SCRIPT if form == "shebang" else EVAL_SCRIPT
    return c.call_raw("EVAL", script, 3, *keys, *argv)


def _state(c, keys: list[str]) -> dict:
    head = c.call("GET", keys[0])
    return {
        "head": int(head) if head is not None else 0,
        "events": c.call("XLEN", keys[1]),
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
