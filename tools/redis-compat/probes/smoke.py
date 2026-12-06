"""Smoke probe: every pinned server starts in every profile and reports its version."""

from __future__ import annotations

REQ = "R0 pinned-server-boot"


def run(ctx) -> None:
    for spec in ctx.servers:
        for profile in spec.profiles:
            with ctx.server(spec, profile) as srv:
                with srv.conn() as c:
                    info = c.call("INFO", "server").decode()
                    fields = dict(l.split(":", 1) for l in info.splitlines() if ":" in l)
                    # Valkey, Garnet and EloqKV may also report redis_version for client compatibility,
                    # so their own fields come first.
                    version = next(
                        (fields[k].strip() for k in (
                            "garnet_version", "eloqkv_version", "valkey_version", "kvrocks_version",
                            "version", "lavik_version", "redis_version",
                        ) if k in fields),
                        "?",
                    )
                    c.call("SET", b"k\x00\xff", b"v\x00\xff")
                    ok = c.call("GET", b"k\x00\xff") == b"v\x00\xff"
                ctx.record(REQ, srv, "PASS" if ok else "FAIL", f"version {version}; binary SET/GET round-trip={ok}",
                           version=version)
