#!/usr/bin/env python3
"""SFS-1051 Valkey 9.2.1 VPS sizing benchmark orchestrator.

Starts Valkey in a memory-capped container (swap disabled for the container),
drives the real StudioFS Redis metadata clients through the
``valkey_metadata_bench`` example, samples the server and its cgroup, and
writes a report under ``target/valkey-bench/<run-id>/``.

    python3 tools/valkey-bench/valkey_bench.py sizing --profile vps1g-700
    python3 tools/valkey-bench/valkey_bench.py fsync-compare --profile vps1g-700
    python3 tools/valkey-bench/valkey_bench.py cleanup

Requirements: Docker with cgroup v2, Python 3.11+ (stdlib only), and a built
generator (``cargo build --release -p studiofs-meta --features redis
--example valkey_metadata_bench``). The server password is random per run and
never printed. See tools/valkey-bench/README.md.
"""

from __future__ import annotations

import argparse
import json
import os
import re
import secrets
import shutil
import subprocess
import sys
import threading
import time
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

HERE = Path(__file__).resolve().parent
REPO = HERE.parent.parent
sys.path.insert(0, str(REPO / "tools" / "redis-compat"))
import resp  # noqa: E402  (stdlib-only RESP client shared with the SFS-1040 harness)

LABEL = "sfs1051.run"
GENERATOR = REPO / "target" / "release" / "examples" / "valkey_metadata_bench"
OUT_ROOT = REPO / "target" / "valkey-bench"
KEY_PREFIX = "sfs1051"


def now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def run(cmd: list[str], **kw: Any) -> subprocess.CompletedProcess[str]:
    return subprocess.run(cmd, text=True, capture_output=True, **kw)


# ---------------------------------------------------------------------------
# Server lifecycle
# ---------------------------------------------------------------------------


@dataclass
class Server:
    name: str
    port: int
    password: str
    data_dir: Path
    container_id: str = ""
    cgroup: Path = Path("/nonexistent")

    @property
    def url(self) -> str:
        return f"redis://:{self.password}@127.0.0.1:{self.port}/0"

    def conn(self, timeout: float = 30.0) -> resp.Conn:
        return resp.Conn("127.0.0.1", self.port, timeout=timeout, password=self.password)

    def cgroup_dir(self) -> Path:
        return self.cgroup


def container_cgroup(container: str) -> Path:
    """The container's cgroup-v2 directory, whichever cgroup driver Docker uses."""
    pid = run(["docker", "inspect", "--format", "{{.State.Pid}}", container]).stdout.strip()
    try:
        for line in Path(f"/proc/{pid}/cgroup").read_text().splitlines():
            if line.startswith("0::"):
                path = Path("/sys/fs/cgroup") / line[3:].lstrip("/")
                if (path / "memory.current").exists():
                    return path
    except OSError:
        pass
    raise RuntimeError(f"no cgroup-v2 memory controller found for container {container} (pid {pid})")


def write_config(path: Path, profile: dict[str, Any], password: str, appendfsync: str) -> None:
    lines = [
        "bind 0.0.0.0",
        "port 6379",
        "protected-mode no",
        f"requirepass {password}",
        "dir /data",
        "appendonly yes",
        f"appendfsync {appendfsync}",
        "no-appendfsync-on-rewrite no",
        f"auto-aof-rewrite-percentage {profile['auto_aof_rewrite_percentage']}",
        f"auto-aof-rewrite-min-size {profile['auto_aof_rewrite_min_size_mib']}mb",
        'save ""',
        f"maxmemory {profile['maxmemory_mib']}mb",
        "maxmemory-policy noeviction",
        "latency-tracking yes",
        # Records aof-fsync-always / fork stalls above 50 ms for LATENCY LATEST.
        "latency-monitor-threshold 50",
    ]
    # Owner-only: the container runs as this user, and the file holds the run's password.
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
    with os.fdopen(fd, "w") as fh:
        fh.write("\n".join(lines) + "\n")


def require_rootful_docker() -> None:
    """Owner-only bind mounts and host cgroup reads need container UIDs to be host UIDs."""
    opts = run(["docker", "info", "--format", "{{json .SecurityOptions}}"]).stdout
    if "rootless" in opts or "userns" in opts:
        raise RuntimeError("rootless or user-namespace-remapped Docker is not supported; "
                           "use rootful Docker so --user maps to the host UID")


def start_server(run_dir: Path, run_id: str, image: str, profile_name: str,
                 profile: dict[str, Any], appendfsync: str) -> Server:
    require_rootful_docker()
    name = f"sfs1051-{run_id[-12:].lower()}-{profile_name}-{appendfsync}"
    data_dir = run_dir / f"data-{profile_name}-{appendfsync}"
    data_dir.mkdir(parents=True)
    data_dir.chmod(0o700)  # the container runs as this user (--user below)
    conf = run_dir / f"valkey-{profile_name}-{appendfsync}.conf"
    password = secrets.token_hex(16)
    write_config(conf, profile, password, appendfsync)
    mem = f"{profile['cgroup_mib']}m"
    res = run([
        "docker", "run", "-d", "--name", name, "--label", f"{LABEL}={run_id}",
        "--memory", mem, "--memory-swap", mem,
        # Run as the host user so the AOF directory is measurable from the host.
        "--user", f"{os.getuid()}:{os.getgid()}",
        "-p", "127.0.0.1::6379",
        "-v", f"{data_dir}:/data", "-v", f"{conf}:/etc/valkey/valkey.conf:ro",
        image, "valkey-server", "/etc/valkey/valkey.conf",
    ])
    if res.returncode != 0:
        raise RuntimeError(f"docker run failed: {res.stderr.strip()}")
    cid = res.stdout.strip()
    try:
        server = Server(name=name, port=published_port(cid), password=password, data_dir=data_dir,
                        container_id=cid, cgroup=container_cgroup(cid))
        wait_ready(server, 60)
    except BaseException:  # includes Ctrl+C during startup
        run(["docker", "rm", "-f", name])
        conf.unlink(missing_ok=True)
        shutil.rmtree(data_dir, ignore_errors=True)
        raise
    return server


def published_port(container: str) -> int:
    out = run(["docker", "port", container, "6379/tcp"]).stdout.strip().splitlines()[0]
    return int(out.rsplit(":", 1)[1])


def restart_server(server: Server) -> None:
    """Docker assigns a new host port on restart; the sampler and generator follow it."""
    run(["docker", "restart", "-t", "30", server.name])
    server.port = published_port(server.name)


def wait_ready(server: Server, timeout_s: float) -> float:
    """Polls until the server answers PING and is not loading; returns seconds."""
    started = time.monotonic()
    deadline = started + timeout_s
    while time.monotonic() < deadline:
        try:
            with server.conn(timeout=2) as c:
                if c.call("PING") == "PONG" and info(c).get("loading") == "0":
                    return time.monotonic() - started
        except (resp.ConnectionClosed, resp.RespError, OSError):
            pass
        time.sleep(0.05)
    raise RuntimeError(f"{server.name} not ready after {timeout_s}s")


def stop_server(server: Server) -> None:
    run(["docker", "rm", "-f", server.name])


def info(c: resp.Conn, section: str = "everything") -> dict[str, str]:
    raw = c.call("INFO", section).decode()
    out: dict[str, str] = {}
    for line in raw.splitlines():
        if ":" in line and not line.startswith("#"):
            k, v = line.split(":", 1)
            out[k] = v
    return out


def container_state(server: Server) -> dict[str, Any]:
    res = run(["docker", "inspect", "--format", "{{json .State}}", server.name])
    if res.returncode != 0:
        return {"Status": "missing"}
    return json.loads(res.stdout)


def read_int(path: Path) -> int | None:
    try:
        return int(path.read_text().split()[0])
    except (OSError, ValueError, IndexError):
        return None


def cgroup_events(server: Server) -> dict[str, int]:
    out: dict[str, int] = {}
    try:
        for line in (server.cgroup_dir() / "memory.events").read_text().splitlines():
            k, v = line.split()
            out[k] = int(v)
    except OSError:
        pass
    return out


def dir_bytes(path: Path) -> int:
    total = 0
    for root, _, files in os.walk(path):
        for f in files:
            try:
                total += os.path.getsize(os.path.join(root, f))
            except OSError:
                pass
    return total


def meminfo() -> dict[str, int]:
    out = {}
    for line in Path("/proc/meminfo").read_text().splitlines():
        k, v = line.split(":", 1)
        out[k] = int(v.split()[0]) * 1024
    return out


# ---------------------------------------------------------------------------
# Sampling
# ---------------------------------------------------------------------------


class Sampler(threading.Thread):
    """Samples cgroup memory, INFO and AOF disk usage every ``interval`` seconds."""

    FIELDS = ("used_memory", "used_memory_rss", "used_memory_peak", "mem_fragmentation_ratio",
              "aof_rewrite_in_progress", "aof_current_size", "aof_base_size",
              "current_fork_perc", "loading", "instantaneous_ops_per_sec",
              "total_commands_processed", "errorstat_OOM")

    def __init__(self, server: Server, out: Path, interval: float = 0.5) -> None:
        super().__init__(daemon=True)
        self.server, self.out, self.interval = server, out, interval
        self.stop_event = threading.Event()
        self.phase = "start"
        self.max: dict[str, float] = {}
        self.max_phase: dict[str, str] = {}
        self.generator_pid: int | None = None

    def bump(self, key: str, value: float | None) -> None:
        if value is not None and value > self.max.get(key, float("-inf")):
            self.max[key] = value
            self.max_phase[key] = self.phase

    def run(self) -> None:
        conn: resp.Conn | None = None
        with self.out.open("a") as fh:
            while not self.stop_event.is_set():
                row: dict[str, Any] = {"t": time.time(), "phase": self.phase}
                cg = self.server.cgroup_dir()
                row["cg_current"] = read_int(cg / "memory.current")
                row["cg_peak"] = read_int(cg / "memory.peak")
                self.bump("cg_current", row["cg_current"])
                try:
                    if conn is None:
                        conn = self.server.conn(timeout=2)
                    i = info(conn)
                    for k in self.FIELDS:
                        if k in i:
                            row[k] = i[k]
                    for k in ("used_memory", "used_memory_rss", "aof_current_size"):
                        if k in i:
                            self.bump(k, float(i[k]))
                    if i.get("aof_rewrite_in_progress") == "1":
                        self.bump("cg_current_during_rewrite", row["cg_current"])
                except (resp.ConnectionClosed, resp.RespError, OSError):
                    conn = None
                    row["info_error"] = True
                data_bytes = dir_bytes(self.server.data_dir)
                row["data_dir_bytes"] = data_bytes
                self.bump("data_dir_bytes", data_bytes)
                mi = meminfo()
                row["host_available"] = mi.get("MemAvailable")
                row["host_swap_used"] = mi.get("SwapTotal", 0) - mi.get("SwapFree", 0)
                self.bump("host_swap_used", row["host_swap_used"])
                if self.generator_pid:
                    rss = proc_rss(self.generator_pid)
                    row["generator_rss"] = rss
                    self.bump("generator_rss", rss)
                fh.write(json.dumps(row) + "\n")
                fh.flush()
                self.stop_event.wait(self.interval)
        if conn is not None:
            conn.close()


def proc_rss(pid: int) -> int | None:
    try:
        for line in Path(f"/proc/{pid}/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except OSError:
        return None
    return None


# ---------------------------------------------------------------------------
# Key-family footprint
# ---------------------------------------------------------------------------

FAMILY_RE = [
    (re.compile(r"chk:blob:\d+:\d+$"), "chk:blob:*"),
    (re.compile(r"snap:proofs:.+$"), "snap:proofs:*"),
]


def family_of(key: str) -> str:
    # Keys look like  sfs1051:{v:1}:snap:reach:open  or  sfs1051:{global}:layout
    rest = key.split("}:", 1)[1] if "}:" in key else key
    for pattern, name in FAMILY_RE:
        if pattern.search(rest):
            return name
    return rest


def key_footprint(server: Server) -> dict[str, Any]:
    """MEMORY USAGE (all samples) and element counts per key family."""
    families: dict[str, dict[str, int]] = {}
    with server.conn(timeout=120) as c:
        cursor = b"0"
        while True:
            cursor, keys = c.call("SCAN", cursor, "MATCH", f"{KEY_PREFIX}*", "COUNT", 1000)
            if keys:
                cmds = []
                for k in keys:
                    cmds.append(("MEMORY", "USAGE", k, "SAMPLES", "0"))
                    cmds.append(("TYPE", k))
                replies = c.pipeline(cmds)
                size_cmds = []
                for idx, k in enumerate(keys):
                    t = replies[2 * idx + 1]
                    size_cmds.append({
                        "hash": ("HLEN", k), "zset": ("ZCARD", k), "stream": ("XLEN", k),
                        "set": ("SCARD", k), "string": ("STRLEN", k),
                    }.get(t, ("EXISTS", k)))
                sizes = c.pipeline(size_cmds)
                for idx, k in enumerate(keys):
                    fam = family_of(k.decode(errors="replace"))
                    f = families.setdefault(fam, {"keys": 0, "bytes": 0, "elements": 0})
                    usage = replies[2 * idx]
                    f["keys"] += 1
                    f["bytes"] += usage if isinstance(usage, int) else 0
                    f["elements"] += sizes[idx] if isinstance(sizes[idx], int) else 0
            if cursor in (b"0", "0"):
                break
    total = sum(f["bytes"] for f in families.values())
    return {"total_key_bytes": total,
            "families": dict(sorted(families.items(), key=lambda kv: -kv[1]["bytes"]))}


# ---------------------------------------------------------------------------
# Generator
# ---------------------------------------------------------------------------


class Generator:
    def __init__(self, server: Server, state_dir: Path, log: Path, sampler: Sampler,
                 extra_env: dict[str, str]) -> None:
        self.server, self.state_dir, self.log, self.sampler = server, state_dir, log, sampler
        self.env = dict(os.environ)
        self.env.update(extra_env)
        self.env["STUDIOFS_BENCH_REDIS_URL"] = server.url
        self.env.setdefault("RUST_LOG", "warn")

    def __call__(self, sub: str, *flags: str, timeout: float = 7200) -> dict[str, Any]:
        cmd = [str(GENERATOR), sub, "--state-dir", str(self.state_dir), *flags]
        with self.log.open("a") as err:
            err.write(f"\n=== {now_iso()} {sub} {' '.join(flags)}\n")
            err.flush()
            proc = subprocess.Popen(cmd, env=self.env, stdout=subprocess.PIPE,
                                    stderr=err, text=True)
            self.sampler.generator_pid = proc.pid
            try:
                out, _ = proc.communicate(timeout=timeout)
            except subprocess.TimeoutExpired:
                # Never leave a writer running against a server the caller tears down.
                proc.kill()
                proc.wait()
                raise
            finally:
                self.sampler.generator_pid = None
        lines = [l for l in out.splitlines() if l.startswith("{")]
        if not lines:
            return {"command": sub, "error": f"no report (exit {proc.returncode})"}
        report = json.loads(lines[-1])
        report["exit_code"] = proc.returncode
        return report


def load_s3_env(path: str | None) -> dict[str, str]:
    """Imports STUDIOFS_BENCH_S3_* from an env file without echoing values."""
    if not path:
        return {}
    out = {}
    for line in Path(path).read_text().splitlines():
        line = line.strip()
        if line and not line.startswith("#") and "=" in line:
            k, v = line.split("=", 1)
            if k.startswith("STUDIOFS_BENCH_S3_"):
                out[k] = v
    return out


def server_snapshot(server: Server) -> dict[str, Any]:
    try:
        snap = redis_snapshot(server)
    except (resp.ConnectionClosed, resp.RespError, OSError) as error:
        # A dead (e.g. OOM-killed) server still gets its cgroup and container state recorded.
        snap = {"used_memory": None, "cg_current": None, "aof_current_size": None,
                "redis_error": str(error)}
    snap["cg_current"] = read_int(server.cgroup_dir() / "memory.current")
    snap["cg_peak"] = read_int(server.cgroup_dir() / "memory.peak")
    snap["cg_events"] = cgroup_events(server)
    snap["data_dir_bytes"] = dir_bytes(server.data_dir)
    st = container_state(server)
    snap["container"] = {"status": st.get("Status"), "oom_killed": st.get("OOMKilled"),
                         "restarting": st.get("Restarting")}
    return snap


def redis_snapshot(server: Server) -> dict[str, Any]:
    with server.conn(timeout=60) as c:
        i = info(c)
    keep = ("used_memory", "used_memory_rss", "used_memory_peak", "used_memory_dataset",
            "used_memory_overhead", "used_memory_scripts", "used_memory_functions",
            "mem_fragmentation_ratio", "mem_allocator", "aof_current_size", "aof_base_size",
            "aof_rewrites", "aof_last_bgrewrite_status", "aof_last_rewrite_time_sec",
            "aof_last_cow_size", "rdb_last_cow_size", "total_forks", "latest_fork_usec",
            "errorstat_OOM", "total_error_replies", "connected_clients", "pubsub_channels",
            "db0", "valkey_version", "server_name")
    snap = {k: i.get(k) for k in keep}
    with server.conn(timeout=60) as c:
        lat = info(c, "latencystats")
        snap["server_latency_usec"] = {k.removeprefix("latency_percentiles_usec_"): v
                                       for k, v in lat.items()
                                       if any(x in k for x in ("fcall", "waitaof", "publish", "xrange"))}
        snap["latency_events"] = [[e.decode() if isinstance(e, bytes) else e for e in ev]
                                  for ev in c.call("LATENCY", "LATEST")]
    return snap


def aof_load_seconds(server: Server) -> float | None:
    logs = run(["docker", "logs", server.name]).stdout + run(["docker", "logs", server.name]).stderr
    found = re.findall(r"DB loaded from (?:append only file|disk): ([0-9.]+) seconds", logs)
    return float(found[-1]) if found else None


def bgrewrite(server: Server, timeout_s: float = 900) -> dict[str, Any]:
    """Forces BGREWRITEAOF and waits (bounded) for it to finish."""
    with server.conn(timeout=30) as c:
        before = info(c)
        reply = c.call_raw("BGREWRITEAOF")
        started = time.monotonic()
        while time.monotonic() - started < timeout_s:
            i = info(c)
            if i.get("aof_rewrite_in_progress") == "0" and i.get("aof_rewrite_scheduled") == "0" \
                    and int(i.get("aof_rewrites", "0")) > int(before.get("aof_rewrites", "0")):
                return {"reply": str(reply), "seconds": time.monotonic() - started,
                        "status": i.get("aof_last_bgrewrite_status"),
                        "aof_last_cow_size": i.get("aof_last_cow_size"),
                        "aof_size_after": i.get("aof_current_size")}
            time.sleep(0.1)
    return {"reply": str(reply), "status": "timeout"}


# ---------------------------------------------------------------------------
# Commands
# ---------------------------------------------------------------------------


def cmd_sizing(args: argparse.Namespace) -> int:
    cfg = json.loads((HERE / "profiles.json").read_text())
    profile = cfg["profiles"][args.profile]
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(3)
    run_dir = OUT_ROOT / f"{run_id}-{args.profile}"
    run_dir.mkdir(parents=True)
    results: dict[str, Any] = {
        "run_id": run_id, "started_at": now_iso(), "profile_name": args.profile,
        "profile": profile, "image": cfg["image"], "args": {k: v for k, v in vars(args).items() if k != "func"},
        "host": host_facts(), "rounds": [],
    }
    server = start_server(run_dir, run_id, cfg["image"], args.profile, profile, "always")
    sampler = Sampler(server, run_dir / "timeline.jsonl")
    sampler.start()
    gen = Generator(server, run_dir / "state", run_dir / "generator.log", sampler,
                    load_s3_env(args.s3_env))
    try:
        sampler.phase = "init"
        results["init"] = gen("init", "--prefix", KEY_PREFIX)
        results["empty_server"] = server_snapshot(server)
        refused = False
        for rnd in range(args.max_rounds):
            sampler.phase = f"populate-{rnd}"
            rewrite: dict[str, Any] = {}
            rewriter = None
            if args.rewrite_every and rnd % args.rewrite_every == args.rewrite_every - 1:
                # Rewrite while the clients write: the fork/COW peak under load.
                def _rw() -> None:
                    time.sleep(args.rewrite_delay)
                    rewrite.update(bgrewrite(server))
                rewriter = threading.Thread(target=_rw, daemon=True)
                rewriter.start()
            pop = gen("populate", "--clients", str(args.clients), "--files", str(args.files),
                      "--tag", f"r{rnd}", "--seed", str(1051 + rnd),
                      "--flush-every", str(args.flush_every))
            if rewriter is not None:
                rewriter.join(timeout=900)
            snap = server_snapshot(server)
            entry = {"round": rnd, "populate": pop, "server": snap, "forced_rewrite": rewrite or None}
            if snap["container"]["status"] != "running":
                results["rounds"].append(entry)
                results["server_died"] = snap["container"]
                break
            if args.snapshot_every and rnd % args.snapshot_every == args.snapshot_every - 1 \
                    and not pop.get("errors"):
                sampler.phase = f"snapshot-{rnd}"
                entry["snapshot"] = gen("snapshot", "--count", "1")
            if args.footprint_every and (rnd % args.footprint_every == 0 or pop.get("errors")):
                sampler.phase = f"footprint-{rnd}"
                entry["footprint"] = key_footprint(server)
            results["rounds"].append(entry)
            save(run_dir, results, sampler)
            print(f"[{now_iso()}] round {rnd}: creates={pop.get('creates')} "
                  f"used={int(snap['used_memory'] or 0) >> 20}MiB cg={int(snap['cg_current'] or 0) >> 20}MiB "
                  f"aof={int(snap['aof_current_size'] or 0) >> 20}MiB errors={len(pop.get('errors') or [])}",
                  flush=True)
            if pop.get("error"):
                pop["errors"] = [pop["error"]]
            if pop.get("errors"):
                refused = bool(pop.get("refused_oom"))
                results["stopped_on_error"] = {"round": rnd, "errors": pop.get("errors"),
                                               "refused_oom": refused}
                break
        if results.get("server_died"):
            results["refused_oom"] = refused
            print(f"server died; report: {run_dir / 'results.json'}")
            return 1
        sampler.phase = "post-fill"
        results["post_fill"] = {"server": server_snapshot(server), "footprint": key_footprint(server)}
        # Reads must still work at the ceiling; a cold join also registers a session (a write).
        sampler.phase = "cold-join-warm"
        results["cold_join_warm"] = gen("cold-join")
        if results["post_fill"]["server"]["container"]["status"] == "running":
            sampler.phase = "restart"
            restart_server(server)
            gen.env["STUDIOFS_BENCH_REDIS_URL"] = server.url
            ready_s = wait_ready(server, 900)
            results["restart"] = {"ready_seconds": ready_s, "aof_load_seconds": aof_load_seconds(server),
                                  "server": server_snapshot(server)}
            sampler.phase = "cold-join-after-restart"
            results["cold_join_after_restart"] = gen("cold-join")
            sampler.phase = "final-rewrite"
            results["final_rewrite"] = bgrewrite(server)
            results["final_server"] = server_snapshot(server)
        results["refused_oom"] = refused
    finally:
        sampler.stop_event.set()
        sampler.join(timeout=5)
        results["completed_at"] = now_iso()
        save(run_dir, results, sampler)
        logs = run(["docker", "logs", server.name])
        (run_dir / "valkey.log").write_text(logs.stdout + logs.stderr)
        if not args.keep:
            stop_server(server)
            remove_configs(run_dir)
            if not args.keep_data:
                shutil.rmtree(server.data_dir, ignore_errors=True)
                shutil.rmtree(run_dir / "state", ignore_errors=True)
    print(f"report: {run_dir / 'results.json'}")
    return 0


def cmd_fsync_compare(args: argparse.Namespace) -> int:
    cfg = json.loads((HERE / "profiles.json").read_text())
    profile = cfg["profiles"][args.profile]
    run_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ") + "-" + secrets.token_hex(3)
    run_dir = OUT_ROOT / f"{run_id}-fsync-{args.profile}"
    run_dir.mkdir(parents=True)
    results: dict[str, Any] = {"run_id": run_id, "started_at": now_iso(), "profile_name": args.profile,
                               "profile": profile, "args": {k: v for k, v in vars(args).items() if k != "func"}, "host": host_facts(), "modes": {}}
    for mode in ("always", "everysec"):
        server = start_server(run_dir, run_id, cfg["image"], args.profile, profile, mode)
        sampler = Sampler(server, run_dir / f"timeline-{mode}.jsonl")
        sampler.start()
        gen = Generator(server, run_dir / f"state-{mode}", run_dir / "generator.log", sampler,
                        load_s3_env(args.s3_env))
        try:
            gen("init", "--prefix", KEY_PREFIX)
            out = {}
            for conc in (1, 3):
                for fpb in (1, 30):
                    sampler.phase = f"c{conc}-f{fpb}"
                    out[f"concurrency{conc}_files{fpb}"] = gen(
                        "publish-latency", "--batches", str(args.batches), "--concurrency", str(conc),
                        "--files-per-batch", str(fpb))
            out["server"] = server_snapshot(server)
            results["modes"][mode] = out
        finally:
            sampler.stop_event.set()
            sampler.join(timeout=5)
            stop_server(server)
            shutil.rmtree(server.data_dir, ignore_errors=True)
            # Client redb state holds the S3 credentials from --s3-env.
            shutil.rmtree(run_dir / f"state-{mode}", ignore_errors=True)
    remove_configs(run_dir)
    results["completed_at"] = now_iso()
    (run_dir / "results.json").write_text(json.dumps(results, indent=2))
    print(f"report: {run_dir / 'results.json'}")
    return 0


def remove_configs(run_dir: Path) -> None:
    """The server configs hold the run's password; drop them with the server."""
    for conf in run_dir.glob("valkey-*.conf"):
        conf.unlink(missing_ok=True)


def cmd_cleanup(_: argparse.Namespace) -> int:
    ids = run(["docker", "ps", "-aq", "--filter", f"label={LABEL}"]).stdout.split()
    if ids:
        run(["docker", "rm", "-f", *ids])
    print(f"removed {len(ids)} container(s)")
    return 0


def host_facts() -> dict[str, Any]:
    mi = meminfo()
    def cat(p: str) -> str | None:
        try:
            return Path(p).read_text().strip()
        except OSError:
            return None
    return {
        "nproc": os.cpu_count(), "mem_total": mi.get("MemTotal"), "swap_total": mi.get("SwapTotal"),
        "kernel": os.uname().release, "thp": cat("/sys/kernel/mm/transparent_hugepage/enabled"),
        "overcommit_memory": cat("/proc/sys/vm/overcommit_memory"),
        "docker": run(["docker", "version", "--format", "{{.Server.Version}}"]).stdout.strip(),
    }


def save(run_dir: Path, results: dict[str, Any], sampler: Sampler) -> None:
    results["maxima"] = sampler.max
    results["maxima_phase"] = sampler.max_phase
    (run_dir / "results.json").write_text(json.dumps(results, indent=2))


def main() -> int:
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    s = sub.add_parser("sizing", help="fill one profile to its ceiling, restart, cold join")
    s.add_argument("--profile", required=True)
    s.add_argument("--clients", type=int, default=3)
    s.add_argument("--files", type=int, default=2000, help="files created per client per round")
    s.add_argument("--flush-every", type=int, default=200)
    s.add_argument("--max-rounds", type=int, default=200)
    s.add_argument("--snapshot-every", type=int, default=10)
    s.add_argument("--footprint-every", type=int, default=5)
    s.add_argument("--rewrite-every", type=int, default=4)
    s.add_argument("--rewrite-delay", type=float, default=2.0)
    s.add_argument("--s3-env", help="env file with STUDIOFS_BENCH_S3_* values")
    s.add_argument("--keep", action="store_true", help="leave the container running")
    s.add_argument("--keep-data", action="store_true")
    s.set_defaults(func=cmd_sizing)
    f = sub.add_parser("fsync-compare", help="appendfsync always vs everysec publish latency")
    f.add_argument("--profile", required=True)
    f.add_argument("--batches", type=int, default=300)
    f.add_argument("--s3-env")
    f.set_defaults(func=cmd_fsync_compare)
    c = sub.add_parser("cleanup", help="remove containers labelled by this tool")
    c.set_defaults(func=cmd_cleanup)
    args = p.parse_args()
    if args.cmd != "cleanup" and not GENERATOR.exists():
        print(f"generator not built: {GENERATOR}", file=sys.stderr)
        return 2
    return args.func(args)


if __name__ == "__main__":
    sys.exit(main())
