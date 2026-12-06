"""SFS-1040 R7: Pub/Sub semantics, reconnect behaviour, and durable streams/zsets.

Pub/Sub is treated as a best-effort hint channel: the probes record whether
messages are delivered at all, whether Lua-issued PUBLISH is visible only after
commit, whether missed messages are replayed (they are not expected to be),
and how a subscriber observes server restarts and slow consumption.

Streams and sorted sets are checked as a durable ordered version log: range
boundaries, monotonic-id enforcement, pruning, blocking reads, and survival of a
SIGKILL with the durable profile.
"""

from __future__ import annotations

import contextlib
import hashlib
import select
import socket
import time
import traceback

from harness import wait_until
from resp import ConnectionClosed, RespError

P = b"sfs1040:r7:"
TIMEOUT = object()

PUBSUB_REQS = ("R7.1", "R7.2", "R7.3", "R7.6")
SLOW_REQS = ("R7.5",)
RECONNECT_REQS = ("R7.4",)
STREAM_REQS = ("R7.7a", "R7.7b", "R7.7c", "R7.7d", "R7.7e", "R7.8", "R7.9")


# ---------------------------------------------------------------------------
# helpers
# ---------------------------------------------------------------------------

def _is_unsupported(message: str) -> bool:
    """Same rule as server_semantics: an unknown-command style reply means the feature is absent, not broken."""
    m = message.lower()
    return any(
        s in m
        for s in ("unknown command", "unknown subcommand", "not supported", "unsupported", "command is not supported")
    )


@contextlib.contextmanager
def guarded(ctx, req, srv):
    """Turn a failing check into a record instead of aborting the container group.

    Server-side errors and connection failures are findings (FAIL, or UNSUPPORTED
    for unknown-command replies). Anything else is a probe bug and is ERROR.
    """
    try:
        yield
    except RespError as exc:
        status = "UNSUPPORTED" if _is_unsupported(exc.message) else "FAIL"
        ctx.record(req, srv, status, f"RespError: {exc.message}")
    except (ConnectionClosed, TimeoutError, OSError) as exc:
        ctx.record(req, srv, "FAIL", f"{type(exc).__name__}: {exc}")
    except Exception as exc:  # probe bug
        ctx.record(req, srv, "ERROR", f"{type(exc).__name__}: {exc}", trace=traceback.format_exc())


def _group(ctx, spec, reqs, fn) -> None:
    """Run one container (durable profile) for a group of requirements."""
    with contextlib.ExitStack() as stack:
        try:
            srv = stack.enter_context(ctx.server(spec))
        except Exception as exc:
            for r in reqs:
                ctx.record(r, spec, "FAIL", f"container did not start: {type(exc).__name__}: {exc}")
            return
        try:
            fn(ctx, srv)
        except Exception as exc:  # probe bug: keep the other groups running
            for r in reqs:
                ctx.record(r, srv, "ERROR", f"group aborted: {type(exc).__name__}: {exc}", trace=traceback.format_exc())


def _subscribe(srv, chan: bytes, timeout: float = 10.0):
    sub = srv.conn(timeout=timeout)
    sub.send("SUBSCRIBE", chan)
    ack = sub.read_reply()
    return sub, ack


def _try_read(conn, timeout: float):
    """Read one reply, returning TIMEOUT instead of raising on a bounded wait."""
    conn.settimeout(timeout)
    try:
        return conn.read_reply()
    except socket.timeout:
        return TIMEOUT


def _show(value) -> str:
    return "TIMEOUT" if value is TIMEOUT else repr(value)


def _bin_payload(i: int) -> bytes:
    return bytes((j * 7 + i) & 0xFF for j in range(256)) + i.to_bytes(2, "big") + b"\x00\r\n\xff"


# ---------------------------------------------------------------------------
# R7.1-R7.3, R7.6: functional Pub/Sub on one durable container
# ---------------------------------------------------------------------------

def _r71(ctx, srv) -> None:
    chan = P + b"basic"
    sub, ack = _subscribe(srv, chan)
    with sub, srv.conn(timeout=10) as pub:
        payloads = [_bin_payload(i) for i in range(100)]
        counts = [pub.call("PUBLISH", chan, p) for p in payloads]
        got = [sub.read_reply() for _ in payloads]
    expected = [[b"message", chan, p] for p in payloads]
    mismatch = next((i for i, (g, e) in enumerate(zip(got, expected)) if g != e), None)
    ok = len(got) == 100 and mismatch is None and set(counts) == {1}
    ctx.record(
        "R7.1", srv, "PASS" if ok else "FAIL",
        f"{len(got)}/100 messages delivered, order and bytes exact={mismatch is None}; "
        f"PUBLISH receiver counts={sorted(set(counts))}",
        subscribe_ack=ack, publish_counts=counts, first_mismatch=mismatch,
    )


def _r72(ctx, srv) -> None:
    chan, key = P + b"lua:chan", P + b"lua:key"
    sub, _ = _subscribe(srv, chan)
    with sub, srv.conn(timeout=10) as pub, srv.conn(timeout=10) as obs:
        ok_script = "redis.call('SET', KEYS[1], ARGV[1]); return redis.call('PUBLISH', KEYS[2], ARGV[1])"
        reply = pub.call_raw("EVAL", ok_script, 2, key, chan, b"v-ok")
        if isinstance(reply, RespError):
            ctx.record("R7.2", srv, "UNSUPPORTED", f"EVAL with PUBLISH rejected: {reply.message}")
            return
        msg = _try_read(sub, 10)
        delivered = msg == [b"message", chan, b"v-ok"]
        visible = obs.call("GET", key) == b"v-ok"
        ctx.record(
            "R7.2", srv, "PASS" if delivered and visible else "FAIL",
            f"SET+PUBLISH in one EVAL: script PUBLISH returned {reply!r}; subscriber got "
            f"{'the message' if delivered else _show(msg)}; SET visible from another conn after receipt={visible}",
            script_publish_reply=reply, received=_show(msg),
        )

        # Negative case: a script that writes, publishes, then raises.
        err_script = "redis.call('SET', KEYS[1], ARGV[1]); redis.call('PUBLISH', KEYS[2], ARGV[1]); error('boom')"
        err_reply = pub.call_raw("EVAL", err_script, 2, key, chan, b"v-err")
        msg2 = _try_read(sub, 10)
        val = obs.call("GET", key)
        ctx.record(
            "R7.2", srv, "INFO",
            f"script that raises after SET+PUBLISH: EVAL reply={getattr(err_reply, 'message', err_reply)!r}; "
            f"message delivered={msg2 is not TIMEOUT}; key after error={val!r} "
            f"(writes are not rolled back when value is b'v-err')",
            eval_reply=err_reply, received=_show(msg2), key_after=val,
        )


def _r73(ctx, srv) -> None:
    chan = P + b"noreplay"
    with srv.conn(timeout=10) as pub:
        sub, _ = _subscribe(srv, chan)
        sub.close()
        wait_until(lambda: pub.call("PUBLISH", chan, b"probe") == 0, 15, "closed subscriber to leave the channel")
        missed_counts = [pub.call("PUBLISH", chan, f"missed-{i}".encode()) for i in range(10)]
        sub2, ack = _subscribe(srv, chan)
        with sub2:
            pub.call("PUBLISH", chan, b"sentinel")
            first = _try_read(sub2, 10)
        info = pub.call("INFO").decode(errors="replace")
    pubsub_info = [line.strip() for line in info.splitlines() if "pubsub" in line.lower()]
    missed_payloads = {f"missed-{i}".encode() for i in range(10)}
    if first == [b"message", chan, b"sentinel"]:
        status, verdict = "INFO", "the first message was the sentinel, so missed messages were not replayed"
    elif isinstance(first, list) and len(first) == 3 and first[0] == b"message" and first[1] == chan \
            and first[2] in missed_payloads:
        status, verdict = "INFO", f"the first message was a replayed missed message ({first[2].decode()})"
    else:
        status, verdict = "LIMIT", f"inconclusive: first reply {_show(first)} is neither the sentinel nor a missed message"
    ctx.record(
        "R7.3", srv, status,
        f"10 messages published while unsubscribed (receivers={sorted(set(missed_counts))}); after resubscribe {verdict}",
        resubscribe_ack=ack, first_received=_show(first), pubsub_info=pubsub_info,
    )


def _r76(ctx, srv) -> None:
    key = P + b"ks:key"
    with srv.conn(timeout=10) as pub:
        cfg = pub.call_raw("CONFIG", "SET", "notify-keyspace-events", "KEA")
        if isinstance(cfg, RespError):
            ctx.record("R7.6", srv, "UNSUPPORTED", f"CONFIG SET notify-keyspace-events rejected: {cfg.message}")
            return
        with srv.conn(timeout=10) as sub:
            sub.send("PSUBSCRIBE", b"__keyspace@0__:*")
            ack = sub.read_reply()
            pub.call("SET", key, b"v")
            msg = _try_read(sub, 5)
    ok = isinstance(msg, list) and len(msg) == 4 and msg[0] == b"pmessage" and msg[3] == b"set"
    if ok:
        ctx.record("R7.6", srv, "PASS", f"keyspace notification delivered: channel={msg[2]!r} payload={msg[3]!r}",
                   psubscribe_ack=ack, received=msg)
    else:
        ctx.record("R7.6", srv, "UNSUPPORTED",
                   f"CONFIG SET accepted but no keyspace notification within 5s (received {_show(msg)})",
                   psubscribe_ack=ack, received=_show(msg))


def _pubsub_group(ctx, srv) -> None:
    for req, fn in (("R7.1", _r71), ("R7.2", _r72), ("R7.3", _r73), ("R7.6", _r76)):
        with guarded(ctx, req, srv):
            fn(ctx, srv)


# ---------------------------------------------------------------------------
# R7.5: slow subscriber
# ---------------------------------------------------------------------------

def _r75(ctx, srv) -> None:
    chan = P + b"slow"
    big = bytes(range(256)) * 256  # 64 KiB per message
    with srv.conn(timeout=10) as pub:
        cfg = pub.call_raw("CONFIG", "SET", "client-output-buffer-limit", "pubsub 1mb 512kb 10")
        cfg_note = "accepted" if not isinstance(cfg, RespError) else f"rejected: {cfg.message}"
        cfg_now = pub.call_raw("CONFIG", "GET", "client-output-buffer-limit")

        sub, ack = _subscribe(srv, chan, timeout=10)  # never read during the publish phase
        listing = pub.call_raw("CLIENT", "LIST")  # evidence only: a server may refuse it or omit sub=
        clients_subscribed = None if isinstance(listing, RespError) else sum(
            1 for line in listing.decode(errors="replace").splitlines() if " sub=1" in line
        )
        published, receivers, pub_error = 0, [], None
        t0 = time.monotonic()
        for _ in range(320):  # 320 x 64 KiB = 20 MiB
            try:
                r = pub.call_raw("PUBLISH", chan, big)
            except TimeoutError:
                # socket.timeout: the server stopped accepting from the publisher while the subscriber is unread.
                pub_error = f"PUBLISH stalled for the 10 s socket timeout after {published} messages"
                break
            if isinstance(r, RespError):
                pub_error = r.message
                break
            published += 1
            receivers.append(r)
            if r == 0:  # server already dropped the subscriber
                break
        publish_s = round(time.monotonic() - t0, 3)

        def probe_receivers() -> int:
            # A fresh connection per attempt: a publisher that timed out may still receive a late reply.
            with srv.conn(timeout=10) as p:
                return p.call("PUBLISH", chan, b"probe")

        try:
            wait_until(lambda: probe_receivers() == 0, 30, "slow subscriber to be dropped")
            gone = True
        except TimeoutError:
            gone = False

        # Drain whatever the server still had queued for the subscriber.
        sub.settimeout(5)
        drained, probes, end = 0, 0, None
        t1 = time.monotonic()
        while end is None:
            try:
                reply = sub.read_reply()
                if isinstance(reply, list) and len(reply) == 3 and reply[2] == big:
                    drained += 1
                elif isinstance(reply, list):
                    probes += 1
            except ConnectionClosed:
                end = f"ConnectionClosed after {time.monotonic() - t1:.2f}s"
            except socket.timeout:
                end = "read timeout 5s (socket still open from the client view)"
        sub.close()

    observed_common = (
        f"CONFIG SET client-output-buffer-limit {cfg_note}; published {published} x 64 KiB in {publish_s}s "
        f"(last receiver count={receivers[-1] if receivers else None}); subscriber dropped by server={gone}; "
        f"subscriber then read {drained} of the 64 KiB messages (+{probes} wait-probe messages) and saw {end}"
    )
    evidence = dict(config_set=cfg_note, config_get=cfg_now, subscribe_ack=ack, publish_error=pub_error,
                    receiver_counts=receivers, drained=drained, end=end, clients_with_sub=clients_subscribed)
    # Receiver count 0 only means "dropped" if the subscriber was registered in the first place.
    subscribed = ack == [b"subscribe", chan, 1] and bool(receivers) and receivers[0] >= 1
    if not subscribed:
        ctx.record("R7.5", srv, "LIMIT",
                   f"inconclusive: subscription not confirmed (subscribe ack={ack!r}, first PUBLISH receivers="
                   f"{receivers[:1]}); " + observed_common, **evidence)
    elif isinstance(cfg, RespError):
        # The limit was never applied, so a drop under the server default would not test the stated limit.
        ctx.record("R7.5", srv, "UNSUPPORTED", observed_common, **evidence)
    elif gone:
        ctx.record("R7.5", srv, "PASS", observed_common, **evidence)
    else:
        ctx.record("R7.5", srv, "FAIL", observed_common, **evidence)


# ---------------------------------------------------------------------------
# R7.4: reconnect detection after SIGKILL and SIGTERM
# ---------------------------------------------------------------------------

def _detect_close(conn, timeout: float) -> str:
    conn.settimeout(timeout)
    t0 = time.monotonic()
    try:
        reply = conn.read_reply()
        return f"UNEXPECTED reply {reply!r} after {time.monotonic() - t0:.3f}s"
    except ConnectionClosed as exc:
        return f"ConnectionClosed after {time.monotonic() - t0:.3f}s ({exc})"
    except socket.timeout:
        return f"read timeout after {timeout}s bound (no close observed)"


def _resubscribe_check(ctx, srv, chan: bytes, label: str) -> None:
    sub, ack = _subscribe(srv, chan)
    with sub, srv.conn(timeout=10) as pub:
        n = pub.call("PUBLISH", chan, label.encode())
        msg = _try_read(sub, 10)
    ok = n == 1 and msg == [b"message", chan, label.encode()]
    ctx.record("R7.4", srv, "PASS" if ok else "FAIL",
               f"{label}: resubscribe on a new connection, receivers={n}, message delivered={ok}",
               subscribe_ack=ack, received=_show(msg))


def _r74(ctx, srv) -> None:
    chan = P + b"reconnect"

    sub, _ = _subscribe(srv, chan, timeout=5)
    srv.kill9()
    detect = _detect_close(sub, 5)
    sub.close()
    ctx.record("R7.4", srv, "INFO", f"SIGKILL: subscriber detection {detect}", detection=detect)
    srv.restart()
    _resubscribe_check(ctx, srv, chan, "after SIGKILL+restart")

    sub, _ = _subscribe(srv, chan, timeout=5)
    t0 = time.monotonic()
    srv.stop_signal("TERM")
    try:
        wait_until(lambda: not srv.running(), 60, "container to exit after SIGTERM")
        exited = True
        exit_note = f"exited after {time.monotonic() - t0:.2f}s, ExitCode={srv.state().get('ExitCode')}"
    except TimeoutError:
        exited = False
        exit_note = "still running 60s after SIGTERM"
    detect = _detect_close(sub, 5)
    sub.close()
    ctx.record("R7.4", srv, "INFO", f"SIGTERM: {exit_note}; subscriber detection {detect}",
               detection=detect, exited=exited)
    if not exited:
        srv.kill9()
    srv.restart()
    _resubscribe_check(ctx, srv, chan, "after SIGTERM+restart")


# ---------------------------------------------------------------------------
# R7.7-R7.9: streams and sorted sets as a durable version log
# ---------------------------------------------------------------------------

SKEY = P + b"stream"
ZKEY = P + b"zset"


def _count(v: int) -> int:
    return 1 + (v % 5)  # 1..5 events per version


def _events(lo: int = 1, hi: int = 50) -> list[tuple[int, int]]:
    return [(v, s) for v in range(lo, hi + 1) for s in range(_count(v))]


def _id(v: int, s: int) -> str:
    return f"{v}-{s}"


def _payload(v: int, s: int) -> bytes:
    return f"v={v};s={s};".encode() + b"\x00\xff" + bytes([v % 256])


def _phash(v: int, s: int) -> str:
    return hashlib.sha256(_payload(v, s)).hexdigest()[:16]


def _zmember(v: int, s: int) -> bytes:
    return f"{v}:{s}:{_phash(v, s)}".encode()


def _vs(id_bytes: bytes) -> tuple[int, int]:
    a, b = id_bytes.decode().split("-")
    return int(a), int(b)


def _write_stream(c) -> None:
    cmds = [("XADD", SKEY, _id(v, s), b"payload", _payload(v, s)) for v, s in _events()]
    replies = c.pipeline(cmds)
    for r in replies:
        if isinstance(r, RespError):
            raise r
    bad = [(cmd[2], r) for cmd, r in zip(cmds, replies) if r.decode() != cmd[2]]
    if bad:
        raise AssertionError(f"XADD returned unexpected ids: {bad[:3]}")


def _write_zset(c) -> None:
    # Separate from the stream write: a server without XADD must still get the sorted-set log for R7.8 and R7.9.
    zargs: list = []
    for v, s in _events():
        zargs += [v, _zmember(v, s)]
    c.call("ZADD", ZKEY, *zargs)


def _r77a(ctx, srv, c) -> None:
    ranges = [(0, 50), (10, 20), (49, 50), (25, 25), (0, 1), (19, 20)]
    detail, all_ok = {}, True
    for after, target in ranges:
        start, end = f"{after + 1}-0", f"{target}-18446744073709551615"
        entries = c.call("XRANGE", SKEY, start, end)
        ids = [e[0].decode() for e in entries]
        exp = [_id(v, s) for v, s in _events(after + 1, target)]
        match = ids == exp
        payload_ok = all(e[1] == [b"payload", _payload(*_vs(e[0]))] for e in entries)
        all_ok &= match and payload_ok
        detail[f"({after},{target}]"] = f"{len(ids)}/{len(exp)} ids match={match} payload_ok={payload_ok}"
    split = [e[0].decode() for e in c.call("XRANGE", SKEY, "1-0", "20-0")]
    split_note = f"an end of '20-0' returns {len(split)} of {len(_events(1, 20))} entries (splits batch 20)"
    ctx.record("R7.7a", srv, "PASS" if all_ok else "FAIL",
               f"XRANGE '<v+1>-0'..'<t>-18446744073709551615' matched expected id lists for {len(ranges)} "
               f"(after,target] pairs; {split_note}", ranges=detail)


def _r77b(ctx, srv, c) -> None:
    before = c.call("XLEN", SKEY)
    last = _id(*_events()[-1])
    attempts = [last, _id(49, 0), _id(1, 0)]
    replies = [(a, c.call_raw("XADD", SKEY, a, b"payload", b"x")) for a in attempts]
    rejected = all(isinstance(r, RespError) for _, r in replies)
    after = c.call("XLEN", SKEY)
    shown = [(a, r.message if isinstance(r, RespError) else repr(r)) for a, r in replies]
    ctx.record("R7.7b", srv, "PASS" if rejected and after == before else "FAIL",
               f"XADD with ids <= last id {last} rejected for {len(attempts)} attempts; XLEN unchanged="
               f"{after == before}; replies={shown}", replies=shown)


def _r77c(ctx, srv, c) -> None:
    xlen = c.call("XLEN", SKEY)
    full = len(c.call("XRANGE", SKEY, "-", "+"))
    exp = len(_events())
    ctx.record("R7.7c", srv, "PASS" if xlen == full == exp else "FAIL",
               f"XLEN={xlen}, full XRANGE={full}, expected={exp}")


def _r77d(ctx, srv, c) -> None:
    exp_removed = len(_events(1, 19))
    removed = c.call("XTRIM", SKEY, "MINID", _id(20, 0))
    again = c.call("XTRIM", SKEY, "MINID", _id(20, 0))
    ids = [e[0].decode() for e in c.call("XRANGE", SKEY, "-", "+")]
    exp_ids = [_id(v, s) for v, s in _events(20, 50)]
    ok = removed == exp_removed and again == 0 and ids == exp_ids
    ctx.record("R7.7d", srv, "PASS" if ok else "FAIL",
               f"XTRIM MINID {_id(20, 0)} removed {removed} (expected {exp_removed}); repeat removed {again}; "
               f"remaining ids equal versions 20..50 exactly={ids == exp_ids} (remaining {len(ids)})")


def _r77e(ctx, srv, c) -> None:
    last = _id(*_events(20, 50)[-1])
    new_id = _id(51, 0)
    rd = srv.conn(timeout=10)
    try:
        rd.send("XREAD", "BLOCK", 2000, "STREAMS", SKEY, last)

        def blocked() -> bool:
            # The reader has been parsed (cmd=xread in CLIENT LIST) and has not replied yet.
            out = c.call("CLIENT", "LIST").decode(errors="replace")
            if not any("cmd=xread" in line for line in out.splitlines()):
                return False
            readable, _, _ = select.select([rd.sock], [], [], 0)
            return not readable

        try:
            wait_until(blocked, 5, "XREAD to block")
            was_blocked = True
        except TimeoutError:
            was_blocked = False
        t0 = time.monotonic()
        c.call("XADD", SKEY, new_id, b"payload", b"wake")
        reply = rd.read_reply()
        elapsed_ms = round((time.monotonic() - t0) * 1000, 1)
    finally:
        rd.close()
    got_ids = []
    if isinstance(reply, list) and reply:
        got_ids = [e[0] for e in reply[0][1]]
    woke = got_ids == [new_id.encode()] and elapsed_ms < 2000
    if woke and was_blocked:
        status = "PASS"
    elif woke:
        status = "LIMIT"  # entry returned, but the reader was not observed blocked first
    else:
        status = "FAIL"
    ctx.record("R7.7e", srv, status,
               f"XREAD BLOCK 2000 from {last}: reply {reply!r} {elapsed_ms} ms after XADD; "
               f"reader observed blocked (cmd=xread, no reply yet) before XADD={was_blocked}",
               reply=reply, blocked_state_seen=was_blocked)


def _r78(ctx, srv, c) -> None:
    ranges = [(0, 50), (10, 20), (49, 50), (25, 25)]
    detail, ok = {}, True
    for after, target in ranges:
        got = c.call("ZRANGEBYSCORE", ZKEY, f"({after}", str(target))
        exp = [_zmember(v, s) for v, s in _events(after + 1, target)]
        m = got == exp
        ok &= m
        detail[f"({after},{target}]"] = f"{len(got)}/{len(exp)} match={m}"
    removed = c.call("ZREMRANGEBYSCORE", ZKEY, "-inf", "(20")
    exp_removed = len(_events(1, 19))
    remaining = c.call("ZRANGEBYSCORE", ZKEY, "-inf", "+inf")
    exp_rem = [_zmember(v, s) for v, s in _events(20, 50)]
    zcard = c.call("ZCARD", ZKEY)
    prune_ok = removed == exp_removed and remaining == exp_rem and zcard == len(exp_rem)
    ok &= prune_ok
    ctx.record("R7.8", srv, "PASS" if ok else "FAIL",
               f"ZRANGEBYSCORE (after,target] matched for {len(ranges)} ranges; ZREMRANGEBYSCORE -inf (20 "
               f"removed {removed} (expected {exp_removed}); remaining ZCARD={zcard} members match={remaining == exp_rem}",
               ranges=detail)


def _stream_digest(c) -> dict:
    return {
        "xlen": c.call("XLEN", SKEY),
        "xrange_sha256": hashlib.sha256(repr(c.call("XRANGE", SKEY, "-", "+")).encode()).hexdigest(),
    }


def _zset_digest(c) -> dict:
    return {
        "zcard": c.call("ZCARD", ZKEY),
        "zrange_sha256": hashlib.sha256(repr(c.call("ZRANGE", ZKEY, 0, -1, "WITHSCORES")).encode()).hexdigest(),
    }


def _snapshot(c) -> dict:
    """Digest of the stream and of the sorted set, each taken on its own so one unsupported type cannot hide the other."""
    snap: dict = {}
    for name, digest in (("stream", _stream_digest), ("zset", _zset_digest)):
        try:
            snap[name] = digest(c)
        except RespError as exc:
            snap[name] = {"error": exc.message}
    return snap


def _record_r79(ctx, srv, before: dict, after: dict) -> None:
    """One R7.9 verdict per structure: an unsupported stream is UNSUPPORTED and the sorted set is still judged."""
    b_stream, a_stream = before["stream"], after["stream"]
    if "error" in b_stream:
        status = "UNSUPPORTED" if _is_unsupported(b_stream["error"]) else "FAIL"
        ctx.record("R7.9", srv, status, f"stream SIGKILL durability not tested: {b_stream['error']}",
                   before=b_stream, after=a_stream)
    else:
        # + 51-0 from R7.7e
        ok = b_stream == a_stream and b_stream["xlen"] == len(_events(20, 50)) + 1
        ctx.record("R7.9", srv, "PASS" if ok else "FAIL",
                   f"stream after SIGKILL+restart: XLEN {b_stream['xlen']} -> {a_stream.get('xlen', a_stream)}; "
                   f"XRANGE digest equal={b_stream == a_stream}",
                   before=b_stream, after=a_stream)

    b_zset, a_zset = before["zset"], after["zset"]
    if "error" in b_zset:
        status = "UNSUPPORTED" if _is_unsupported(b_zset["error"]) else "FAIL"
        ctx.record("R7.9", srv, status, f"sorted-set SIGKILL durability not tested: {b_zset['error']}",
                   before=b_zset, after=a_zset)
    else:
        ok = b_zset == a_zset and b_zset["zcard"] == len(_events(20, 50))
        ctx.record("R7.9", srv, "PASS" if ok else "FAIL",
                   f"sorted set after SIGKILL+restart: ZCARD {b_zset['zcard']} -> {a_zset.get('zcard', a_zset)}; "
                   f"ZRANGE digest equal={b_zset == a_zset}",
                   before=b_zset, after=a_zset)


def _streams_group(ctx, srv) -> None:
    with srv.conn(timeout=30) as c:
        with guarded(ctx, "R7.7a", srv):
            _write_stream(c)
            _r77a(ctx, srv, c)
        for req, fn in (("R7.7b", _r77b), ("R7.7c", _r77c), ("R7.7d", _r77d), ("R7.7e", _r77e)):
            with guarded(ctx, req, srv):
                fn(ctx, srv, c)
        with guarded(ctx, "R7.8", srv):
            _write_zset(c)
            _r78(ctx, srv, c)
        before: dict | None = None
        with guarded(ctx, "R7.9", srv):
            before = _snapshot(c)
    if before is None:
        return  # the connection failed before the snapshot; guarded already recorded it
    with guarded(ctx, "R7.9", srv):
        srv.kill9()
        srv.restart()
        with srv.conn(timeout=30) as c2:
            after = _snapshot(c2)
        _record_r79(ctx, srv, before, after)


def _single(req, fn):
    """Adapt a one-requirement check to the (ctx, srv) group signature."""
    def group(ctx, srv) -> None:
        with guarded(ctx, req, srv):
            fn(ctx, srv)
    return group


def run(ctx) -> None:
    for spec in ctx.servers:
        _group(ctx, spec, PUBSUB_REQS, _pubsub_group)
        _group(ctx, spec, SLOW_REQS, _single("R7.5", _r75))
        _group(ctx, spec, RECONNECT_REQS, _single("R7.4", _r74))
        _group(ctx, spec, STREAM_REQS, _streams_group)
