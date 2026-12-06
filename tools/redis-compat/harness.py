#!/usr/bin/env python3
"""SFS-1040 external-server compatibility harness.

Runs probe modules from ``tools/redis-compat/probes`` against pinned Kvrocks,
Redis OSS, Valkey, Garnet, EloqKV and Lavik containers and records requirement-by-requirement
evidence as JSON and Markdown under ``target/redis-compat/<run-id>/``.

Usage (from the repository root)::

    python3 tools/redis-compat/harness.py run                     # all probes, all servers
    python3 tools/redis-compat/harness.py run --probes atomicity  # one module
    python3 tools/redis-compat/harness.py run --servers kvrocks,valkey
    python3 tools/redis-compat/harness.py list

Every container is named ``sfs1040-*`` and removed (with its volume) when the
probe that started it finishes. Readiness and state waits are bounded polls on
observable server state; there are no fixed coordination sleeps.
"""

from __future__ import annotations

import argparse
import contextlib
import datetime as _dt
import importlib
import json
import os
import pkgutil
import re
import socket
import subprocess
import sys
import time
import traceback
import uuid
from dataclasses import asdict, dataclass, field
from pathlib import Path
from typing import Any, Callable, Iterator

HERE = Path(__file__).resolve().parent
sys.path.insert(0, str(HERE))

from resp import Conn, ConnectionClosed, RespError  # noqa: E402
from servers import ALL_SERVERS, DURABLE_PROFILE, ServerSpec  # noqa: E402

REPO_ROOT = HERE.parent.parent
STATUSES = ("PASS", "FAIL", "LIMIT", "INFO", "UNSUPPORTED", "ERROR")


def _docker(*args: str, check: bool = True, timeout: float = 120) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        ["docker", *args],
        check=check,
        capture_output=True,
        text=True,
        timeout=timeout,
    )


def ensure_image(spec: ServerSpec) -> None:
    """Build a locally built image (``spec.dockerfile``) when missing or wrong platform."""
    if spec.dockerfile is None:
        return
    inspect = _docker("image", "inspect", "--format", "{{.Os}}/{{.Architecture}}", spec.image, check=False)
    if inspect.returncode == 0 and (spec.platform is None or inspect.stdout.strip() == spec.platform):
        return
    build_cmd = ["build"]
    if spec.platform:
        build_cmd += ["--platform", spec.platform]
    build_cmd += [
        "-f", str(REPO_ROOT / spec.dockerfile), "-t", spec.image,
        str(REPO_ROOT / (spec.build_context or ".")),
    ]
    res = _docker(*build_cmd, check=False, timeout=600)
    if res.returncode != 0:
        raise RuntimeError(f"docker build of {spec.image} failed: {(res.stdout + res.stderr)[-2000:]}")


def _image_details(image: str) -> dict[str, str] | None:
    """Resolved image ID and platform for the report; best-effort, never fatal."""
    try:
        res = _docker("image", "inspect", "--format", "{{.Id}}\t{{.Os}}/{{.Architecture}}", image, check=False)
    except (OSError, subprocess.SubprocessError):
        return None
    image_id, _, platform = res.stdout.strip().partition("\t")
    return {"id": image_id, "platform": platform} if res.returncode == 0 and image_id else None


def wait_until(predicate: Callable[[], Any], timeout: float, what: str, interval: float = 0.05) -> Any:
    """Bounded poll on an observable condition. Raises TimeoutError on expiry."""
    deadline = time.monotonic() + timeout
    last_exc: BaseException | None = None
    while True:
        try:
            value = predicate()
            if value:
                return value
        except (ConnectionClosed, OSError, RespError) as exc:
            last_exc = exc
        if time.monotonic() >= deadline:
            raise TimeoutError(f"timed out after {timeout}s waiting for {what} (last error: {last_exc!r})")
        time.sleep(interval)


@dataclass
class Record:
    probe: str
    requirement: str
    server: str
    profile: str
    status: str
    observed: str
    evidence: dict[str, Any] = field(default_factory=dict)


class Server:
    """A running pinned server container with one named data volume."""

    def __init__(
        self,
        spec: ServerSpec,
        profile: str,
        *,
        memory: str | None = None,
        extra_args: tuple[str, ...] = (),
        cap_add: tuple[str, ...] = (),
        run_id: str,
    ) -> None:
        if profile not in spec.profiles:
            raise ValueError(f"{spec.name} has no profile {profile!r}")
        self.spec = spec
        self.profile = profile
        self.memory = memory
        suffix = uuid.uuid4().hex[:8]
        self.name = f"sfs1040-{spec.name}-{profile}-{suffix}"
        self.volume = f"{self.name}-data"
        self.args = (*spec.base_args, *spec.profiles[profile], *extra_args)
        self.cap_add = cap_add
        self.run_id = run_id
        self.host_port: int | None = None

    # -- lifecycle -------------------------------------------------------
    def _owner_labels(self) -> list[str]:
        labels = []
        for key, value in (
            ("sfs1040.run", self.run_id),
            ("sfs1040.pid", str(os.getpid())),
            ("sfs1040.host", socket.gethostname()),
        ):
            labels += ["--label", f"{key}={value}"]
        return labels

    def start(self) -> "Server":
        ensure_image(self.spec)
        # Create the volume explicitly so it carries the same ownership labels as
        # the container; cleanup only ever touches labelled resources.
        _docker("volume", "create", *self._owner_labels(), self.volume)
        cmd = [
            "run",
            "-d",
            "--name",
            self.name,
            *self._owner_labels(),
            "-p",
            f"127.0.0.1::{self.spec.port}",
            "-v",
            f"{self.volume}:{self.spec.data_dir}",
            "--entrypoint",
            self.spec.entrypoint,
        ]
        if self.memory:
            cmd += ["--memory", self.memory, "--memory-swap", self.memory]
        for cap in self.cap_add:
            cmd += ["--cap-add", cap]
        if self.spec.platform:
            cmd += ["--platform", self.spec.platform]
        for opt in self.spec.security_opt:
            cmd += ["--security-opt", opt]
        cmd += [self.spec.image, *self.args]
        _docker(*cmd)
        self._resolve_port()
        self.wait_ready()
        return self

    def _resolve_port(self) -> None:
        def mapped() -> int | None:
            if not self.running():
                raise RuntimeError(f"{self.name} exited during startup: {self.logs(20)}")
            out = _docker("port", self.name, f"{self.spec.port}/tcp", check=False).stdout.strip()
            if not out:
                return None
            return int(out.splitlines()[0].rsplit(":", 1)[1])

        self.host_port = wait_until(mapped, 30, f"{self.name} port mapping")

    def wait_ready(self, timeout: float = 60) -> None:
        def ready() -> bool:
            with self.conn(timeout=2) as c:
                return c.call("PING") == "PONG"

        wait_until(ready, timeout, f"{self.name} PING")

    def conn(self, timeout: float | None = 30.0) -> Conn:
        assert self.host_port is not None
        return Conn("127.0.0.1", self.host_port, timeout=timeout)

    def kill9(self) -> None:
        """SIGKILL the server process (container keeps its volume)."""
        _docker("kill", "--signal", "KILL", self.name)
        wait_until(lambda: not self.running(), 30, f"{self.name} to exit after SIGKILL")

    def stop_signal(self, signal: str) -> None:
        _docker("kill", "--signal", signal, self.name)

    def restart(self) -> None:
        """Start the same container (same volume and arguments) after it exited."""
        _docker("start", self.name)
        self._resolve_port()
        self.wait_ready()

    def running(self) -> bool:
        out = _docker("inspect", "-f", "{{.State.Running}}", self.name, check=False).stdout.strip()
        return out == "true"

    def state(self) -> dict[str, Any]:
        out = _docker("inspect", "-f", "{{json .State}}", self.name, check=False).stdout.strip()
        return json.loads(out) if out else {}

    def exec(self, *cmd: str, check: bool = False, timeout: float = 120) -> subprocess.CompletedProcess[str]:
        return _docker("exec", self.name, *cmd, check=check, timeout=timeout)

    def logs(self, tail: int = 50) -> str:
        res = _docker("logs", "--tail", str(tail), self.name, check=False)
        return (res.stdout + res.stderr)[-8000:]

    def stats(self) -> dict[str, Any]:
        out = _docker("stats", "--no-stream", "--format", "{{json .}}", self.name, check=False).stdout.strip()
        return json.loads(out) if out else {}

    def remove(self) -> str | None:
        """Remove the container and its volume; return a description of any real failure.

        An already-absent container or volume is not a failure. Anything else
        is reported so the run does not silently leave resources behind.
        """
        problems = []
        for args in (("rm", "-f", "-v", self.name), ("volume", "rm", "-f", self.volume)):
            res = _docker(*args, check=False)
            err = (res.stderr or "").strip()
            if res.returncode != 0 and "no such" not in err.lower():
                problems.append(f"docker {' '.join(args)} exited {res.returncode}: {err[:300]}")
        return "; ".join(problems) or None

    def describe(self) -> dict[str, Any]:
        return {
            "image": self.spec.image,
            "profile": self.profile,
            "args": list(self.args),
            "memory": self.memory,
        }


class Context:
    def __init__(self, servers: list[ServerSpec], out_dir: Path, run_id: str) -> None:
        self.servers = servers
        self.out_dir = out_dir
        self.run_id = run_id
        self.records: list[Record] = []
        self.current_probe = "?"

    def durable_profile(self, spec: ServerSpec) -> str:
        return DURABLE_PROFILE[spec.name]

    @contextlib.contextmanager
    def server(
        self,
        spec: ServerSpec,
        profile: str | None = None,
        *,
        memory: str | None = None,
        extra_args: tuple[str, ...] = (),
        cap_add: tuple[str, ...] = (),
    ) -> Iterator[Server]:
        srv = Server(
            spec,
            profile or self.durable_profile(spec),
            memory=memory,
            extra_args=extra_args,
            cap_add=cap_add,
            run_id=self.run_id,
        )
        try:
            srv.start()
            yield srv
        finally:
            problem = srv.remove()
            if problem:
                self.record("harness-teardown", srv, "ERROR", f"teardown failed: {problem}")

    def record(
        self,
        requirement: str,
        server: Server | ServerSpec | str,
        status: str,
        observed: str,
        **evidence: Any,
    ) -> None:
        if status not in STATUSES:
            raise ValueError(f"bad status {status!r}")
        if isinstance(server, Server):
            name, profile = server.spec.name, server.profile
            evidence.setdefault("server", server.describe())
        elif isinstance(server, ServerSpec):
            name, profile = server.name, "-"
            evidence.setdefault("server", {"image": server.image})
        else:
            name, profile = server, "-"
        rec = Record(self.current_probe, requirement, name, profile, status, observed, _jsonable(evidence))
        self.records.append(rec)
        print(f"  [{status:<11}] {requirement} {name}/{profile}: {observed}", flush=True)


def _jsonable(value: Any) -> Any:
    if isinstance(value, bytes):
        try:
            return value.decode()
        except UnicodeDecodeError:
            return {"hex": value[:256].hex(), "len": len(value)}
    if isinstance(value, RespError):
        return {"error": value.message}
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    if isinstance(value, (str, int, float, bool)) or value is None:
        return value
    return repr(value)


def discover_probe_modules() -> list[str]:
    import probes  # noqa: F401

    return sorted(m.name for m in pkgutil.iter_modules([str(HERE / "probes")]) if not m.name.startswith("_"))


def write_reports(ctx: Context, started: float) -> None:
    ctx.out_dir.mkdir(parents=True, exist_ok=True)
    payload = {
        "run_id": ctx.run_id,
        "started_utc": _dt.datetime.fromtimestamp(started, _dt.timezone.utc).isoformat(),
        "duration_s": round(time.time() - started, 1),
        "docker": _docker("version", "--format", "{{.Server.Version}} {{.Server.Os}}/{{.Server.Arch}}", check=False).stdout.strip(),
        "servers": {s.name: s.image for s in ctx.servers},
        "image_details": {s.name: _image_details(s.image) for s in ctx.servers},
        "records": [asdict(r) for r in ctx.records],
    }
    (ctx.out_dir / "results.json").write_text(json.dumps(payload, indent=2) + "\n")
    lines = [
        f"# SFS-1040 harness run {ctx.run_id}",
        "",
        f"Docker: {payload['docker']}",
        "",
        "| Requirement | Server | Profile | Status | Observed |",
        "| --- | --- | --- | --- | --- |",
    ]
    for r in ctx.records:
        observed = r.observed.replace("|", "\\|").replace("\n", " ")
        lines.append(f"| {r.requirement} | {r.server} | {r.profile} | {r.status} | {observed} |")
    (ctx.out_dir / "summary.md").write_text("\n".join(lines) + "\n")


OWNER_LABEL = "sfs1040.run"


def _owner_alive(labels: dict[str, str]) -> bool:
    """Whether the harness process that created a resource may still be running.

    Answers True whenever liveness cannot be established safely, so cleanup errs
    on the side of keeping resources: Windows, a foreign host, and resources
    from older harness revisions without owner labels are all kept until
    ``cleanup --force``. On Windows ``os.kill(pid, 0)`` terminates the
    process instead of probing it, so no probe is made there at all.
    """
    if os.name != "posix":
        return True  # no safe liveness probe here
    host = labels.get("sfs1040.host")
    if host is None or host != socket.gethostname():
        return True  # unknown or foreign owner: staleness cannot be established
    try:
        pid = int(labels["sfs1040.pid"])
    except (KeyError, ValueError):
        return True  # no usable owner PID: keep it; --force is the explicit way out
    try:
        os.kill(pid, 0)  # POSIX: signal 0 only checks existence and permission
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    return True


def _parse_labels(raw: str) -> dict[str, str]:
    return dict(kv.split("=", 1) for kv in raw.split(",") if "=" in kv)


# Volume names produced by harness revisions that did not label volumes:
# sfs1040-<server>-<profile>-<8 hex>-data. Matching is exact and opt-in.
LEGACY_VOLUME_RE = re.compile(r"^sfs1040-(kvrocks|redis|valkey)-[a-z0-9-]+-[0-9a-f]{8}-data$")


def legacy_volumes(names: list[str]) -> list[str]:
    """Unlabelled volumes left by older harness revisions, by exact name pattern."""
    return [n for n in names if LEGACY_VOLUME_RE.match(n)]


def _legacy_candidates() -> list[str] | None:
    """Unattached, unlabelled volumes whose name matches the old harness pattern."""
    unlabelled = _docker("volume", "ls", "--filter", "dangling=true", "--format", "{{.Name}}\t{{.Labels}}",
                         check=False)
    if unlabelled.returncode != 0:
        print(f"docker volume ls failed: {unlabelled.stderr.strip()[:300]}", file=sys.stderr)
        return None
    names = [name for name, raw in (line.split("\t", 1) for line in unlabelled.stdout.splitlines())
             if not _parse_labels(raw)]
    return legacy_volumes(names)


def list_legacy_volumes() -> int:
    """List unattached, unlabelled volumes matching the older harness naming pattern.

    Nothing is removed; a name match does not prove ownership, so removal
    requires naming each volume explicitly via ``remove_legacy_volumes``.
    """
    candidates = _legacy_candidates()
    if candidates is None:
        return 1
    for name in candidates:
        print(f"legacy candidate (not removed): {name}")
    if candidates:
        print("remove a volume you know to be a harness leftover with: "
              "harness.py cleanup --remove-legacy-volume NAME")
    return 0


def remove_legacy_volumes(names: list[str]) -> int:
    """Remove explicitly named legacy volumes, each re-checked as a current candidate.

    The operator names every volume; a name is refused unless it is still
    unattached, unlabelled and matches the old harness naming pattern.
    """
    candidates = _legacy_candidates()
    if candidates is None:
        return 1
    refused = [n for n in names if n not in candidates]
    for name in refused:
        print(f"refusing {name}: not an unattached, unlabelled legacy harness volume", file=sys.stderr)
    allowed = [n for n in names if n in candidates]
    failures = 0
    if allowed:
        res = _docker("volume", "rm", *allowed, check=False)
        if res.returncode == 0:
            print(f"removed {len(allowed)} named legacy volume(s)")
        else:
            failures += 1
            removed = [line.strip() for line in res.stdout.splitlines() if line.strip()]
            if removed:
                print(f"removed {len(removed)} named legacy volume(s)")
            detail = res.stderr.strip()[:300] or f"exit code {res.returncode}"
            print(f"docker volume rm failed: {detail}", file=sys.stderr)
    return 1 if (failures or refused) else 0


def select_stale(entries: list[tuple[str, dict[str, str]]], force: bool) -> tuple[list[str], int]:
    """Split labelled resources into removal targets and a count of kept ones.

    The same ownership rule applies to containers and volumes: a resource is a
    target only with ``force`` or when its owning harness process is known to
    have exited.
    """
    targets = [rid for rid, labels in entries if force or not _owner_alive(labels)]
    return targets, len(entries) - len(targets)


def cleanup_stale(force: bool = False) -> int:
    """Remove leftover harness containers and volumes.

    Only resources carrying the ``sfs1040.run`` label, which this harness sets on
    everything it creates, are considered; a name match alone is never enough,
    so other projects' resources on a shared Docker host are not touched. A
    labelled container or volume is kept while its owning harness process may
    be alive. That covers a container a crash probe SIGKILLed and has not
    restarted yet, and a volume created by a starting run whose container does
    not exist yet. ``force`` removes labelled resources regardless of their
    owner; on Windows it is the only way to remove them, because the owner
    cannot be checked safely there. Docker discovery failures make the command
    exit non-zero.
    """
    listing = _docker(
        "ps", "-a", "--filter", f"label={OWNER_LABEL}",
        "--format", "{{.ID}}\t{{json .Labels}}", check=False,
    )
    if listing.returncode != 0:
        print(f"docker ps failed: {listing.stderr.strip()[:300]}", file=sys.stderr)
        return 1
    containers = [
        (cid, _parse_labels(json.loads(raw)))
        for cid, raw in (line.split("\t", 1) for line in listing.stdout.splitlines())
    ]
    targets, kept = select_stale(containers, force)
    failures = 0
    if targets:
        res = _docker("rm", "-f", "-v", *targets, check=False)
        failures += res.returncode != 0
    # Volumes: only unattached ones (a kept container keeps its volume attached),
    # and only when their owner has exited, so a volume created by a run that is
    # still starting its container is left alone.
    vols = _docker(
        "volume", "ls", "--filter", f"label={OWNER_LABEL}", "--filter", "dangling=true",
        "--format", "{{.Name}}\t{{.Labels}}", check=False,
    )
    if vols.returncode != 0:
        print(f"docker volume ls failed: {vols.stderr.strip()[:300]}", file=sys.stderr)
        return 1
    volumes = [
        (name, _parse_labels(raw))
        for name, raw in (line.split("\t", 1) for line in vols.stdout.splitlines())
    ]
    vol_targets, vols_kept = select_stale(volumes, force)
    if vol_targets:
        res = _docker("volume", "rm", *vol_targets, check=False)
        failures += res.returncode != 0
    if kept or vols_kept:
        print(f"keeping {kept} container(s) and {vols_kept} volume(s) whose owner may still be running; "
              "use --force to remove them")
    return 1 if failures else 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = parser.add_subparsers(dest="cmd", required=True)
    run = sub.add_parser("run")
    run.add_argument("--servers", default=",".join(ALL_SERVERS))
    run.add_argument("--probes", default="")
    run.add_argument("--out", default="")
    sub.add_parser("list")
    clean = sub.add_parser("cleanup")
    clean_mode = clean.add_mutually_exclusive_group()
    clean_mode.add_argument("--legacy", action="store_true",
                            help="list unattached, unlabelled volumes that match the naming pattern of older "
                                 "harness revisions; nothing is removed")
    clean_mode.add_argument("--remove-legacy-volume", action="append", metavar="NAME", default=[],
                            help="remove this named legacy volume (repeatable); refused unless it is a listed candidate")
    clean_mode.add_argument("--force", action="store_true",
                            help="remove all labelled harness containers and volumes, whatever their owner")
    args = parser.parse_args(argv)

    if args.cmd == "list":
        for m in discover_probe_modules():
            print(m)
        return 0
    if args.cmd == "cleanup":
        if args.legacy:
            return list_legacy_volumes()
        if args.remove_legacy_volume:
            return remove_legacy_volumes(args.remove_legacy_volume)
        return cleanup_stale(force=args.force)

    servers = [ALL_SERVERS[s] for s in args.servers.split(",") if s]
    modules = [m for m in args.probes.split(",") if m] or discover_probe_modules()
    run_id = (
        _dt.datetime.now(_dt.timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        + "-" + uuid.uuid4().hex[:6] + "-" + "+".join(modules)
    )
    out_dir = Path(args.out) if args.out else REPO_ROOT / "target" / "redis-compat" / run_id
    if (out_dir / "results.json").exists():
        parser.error(f"{out_dir} already holds results; choose another --out")
    ctx = Context(servers, out_dir, run_id)
    started = time.time()
    failures = 0
    try:
        for mod_name in modules:
            mod = importlib.import_module(f"probes.{mod_name}")
            ctx.current_probe = mod_name
            print(f"== probe module {mod_name}", flush=True)
            try:
                mod.run(ctx)
            except Exception as exc:  # keep the remaining modules running, retain the trace
                failures += 1
                ctx.record("harness", "-", "ERROR", f"{type(exc).__name__}: {exc}", trace=traceback.format_exc())
    finally:
        write_reports(ctx, started)
    print(f"results: {out_dir / 'results.json'}")
    errors = sum(1 for r in ctx.records if r.status == "ERROR")
    return 1 if (failures or errors) else 0


if __name__ == "__main__":
    os.chdir(REPO_ROOT)
    raise SystemExit(main())
