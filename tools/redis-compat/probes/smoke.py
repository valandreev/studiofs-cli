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
                    # Valkey also reports redis_version:7.2.4 for client compatibility.
                    version = next(
                        (fields[k].strip() for k in ("valkey_version", "kvrocks_version", "version", "redis_version")
                         if k in fields),
                        "?",
                    )
                    c.call("SET", b"k\x00\xff", b"v\x00\xff")
                    ok = c.call("GET", b"k\x00\xff") == b"v\x00\xff"
                ctx.record(REQ, srv, "PASS" if ok else "FAIL", f"version {version}; binary SET/GET round-trip={ok}",
                           version=version)
