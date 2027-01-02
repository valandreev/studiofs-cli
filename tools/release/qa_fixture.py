"""Non-mutating checks for an isolated StudioFS qualification worktree."""

import hashlib
import os
from pathlib import Path
import platform
import re
import runpy
import shutil
import socket
import subprocess
import sys
import tomllib

ROOT = Path(__file__).resolve().parents[2]
TARGET = ROOT / "target"
BACKEND = runpy.run_path(str(ROOT / "tools/local-backend.py"))
PORTS = tuple(BACKEND[k] for k in ("PG_PORT", "VALKEY_PORT", "VALKEY_TLS_PORT", "S3_PORT", "S3_TLS_PORT"))
MANUAL = ("Operator must qualify disposable volumes and tier rule, loopback credentials, "
          "mount permissions, official IPC digest, storage budget and exclusive local checkout.")


def require(condition, message):
    if not condition:
        raise ValueError(message)


def fresh_valkey_init(*, checkpoint: int, head: int, floor: int) -> dict[str, int]:
    """Check completed default Valkey init for v0.3.0 and v0.3.6 before any client writes."""
    observed = {"checkpoint": checkpoint, "head": head, "floor": floor}
    # Default init seeds checkpoint zero, then publishes the zstd policy as event one.
    require(
        all(type(value) is int for value in observed.values())
        and (checkpoint, head, floor) == (0, 1, 0),
        f"unexpected fresh Valkey state, checkpoint={checkpoint} head={head} floor={floor}",
    )
    return observed


def check_rust(rust, cargo, minimum):
    """Accept any stable host toolchain at or above the workspace rust-version."""
    versions = [re.match(name + r" (\d+)\.(\d+)\.(\d+) ", text)
                for name, text in (("rustc", rust), ("cargo", cargo))]
    require(all(versions), "select a stable Rust toolchain")
    found, cargo_version = (tuple(map(int, match.groups())) for match in versions)
    require(found == cargo_version, "select rustc and cargo from the same toolchain")
    require(found >= tuple(map(int, minimum.split("."))), "select Rust " + minimum + " or newer")


def digest(path):
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def probe(*cmd):
    result = subprocess.run(cmd, cwd=ROOT, capture_output=True, text=True, timeout=15,
                            env=dict(os.environ, RUSTUP_AUTO_INSTALL="0"))
    require(result.returncode == 0, "check failed: " + " ".join(cmd[:2]))
    return result.stdout.strip()


def source():
    require(not probe("git", "status", "--porcelain", "--untracked-files=normal"), "need clean committed source")
    return dict(head=probe("git", "rev-parse", "HEAD"), tree=probe("git", "rev-parse", "HEAD^{tree}"))


def fresh(root):
    for name in (".backend", ".env", ".env.bak"):
        require(not os.path.lexists(root / name), f"existing {name}: use a fresh isolated checkout")


def check_mount_root(path, levels):
    require(not path.is_symlink() and not os.path.ismount(path) and path.is_dir(),
            "inspect macOS mount root for live mounts, links or unexpected files")
    for child in path.iterdir():
        require(levels > 0, "expected empty macOS mount directory")
        check_mount_root(child, levels - 1)


def diagnostics_dir(tmp):
    return tmp / f"studiofs-diagnostics-{os.getuid()}"


def native(host, env, tmp, expected, *, resume=False):
    if host == "win32":
        drive = env.get("STUDIOFS_WINFSP_TEST_MOUNT_POINT", "")
        require(re.fullmatch("[A-Za-z]:", drive) and not Path(drive + "/").exists(),
                "set STUDIOFS_WINFSP_TEST_MOUNT_POINT to a free drive")
        fio = env.get("STUDIOFS_WINFSP_FIO_PATH") or shutil.which("fio.exe") or r"C:\Program Files\fio\fio.exe"
        require(Path(fio).is_file() or shutil.which(fio), "install fio or set STUDIOFS_WINFSP_FIO_PATH")
        require("RUNNING" in probe("sc.exe", "query", "WinFsp.Launcher"), "check WinFsp.Launcher")
        return
    if host == "linux":
        # discovery_transport::unix_socket_path uses this fallback before shared /tmp.
        # Reserve the full decimal u32 PID and the 16 hex characters of the name digest.
        socket_path = diagnostics_dir(tmp) / "sfsdiag-4294967295-0000000000000000.sock"
        require(len(os.fsencode(socket_path)) <= 100,
                "shorten --tmp so the Linux diagnostics socket fits in 100 bytes")
        require(os.access("/dev/fuse", os.R_OK | os.W_OK) and shutil.which("fusermount3"), "check /dev/fuse and fusermount3")
        probe("pkg-config", "--exists", "fuse3")
    elif host == "darwin":
        mount = Path(env.get("STUDIOFS_E2E_MOUNT_ROOT", ""))
        require(mount.is_absolute(), "set STUDIOFS_E2E_MOUNT_ROOT to an absolute mount directory")
        # client.rs leaves <client>/<volume> directories outside the cleaned run sandbox.
        check_mount_root(mount, 2 if resume else 0)
        require(Path("/Library/Filesystems/macfuse.fs").is_dir(), "install and qualify macFUSE")
    else:
        raise ValueError("unsupported platform")
    binary = Path(env.get("STUDIOFS_V033_BIN", ""))
    require(binary.is_absolute() and binary.is_file() and os.access(binary, os.X_OK)
            and digest(binary) == expected, "verify official STUDIOFS_V033_BIN against --ipc-sha256")


def docker():
    require(not os.getenv("DOCKER_HOST"), "unset DOCKER_HOST and select a local Docker context")
    endpoint = probe("docker", "context", "inspect", "--format", "{{.Endpoints.docker.Host}}")
    require(endpoint.startswith(("unix:///", "npipe:////./pipe/")), "require local Docker socket")
    return [endpoint, probe("docker", "info", "--format", "{{.ID}}"), probe("docker", "compose", "version")]


def namespace(project, existing):
    label = "label=com.docker.compose.project=" + project
    if existing:
        rows = probe("docker", "ps", "-a", "--filter", label, "--format",
                     '{{.ID}} {{.Status}} {{.Label "com.docker.compose.service"}}').splitlines()
        require(sorted(r.split()[-1] for r in rows if "(healthy)" in r) == sorted(BACKEND["SERVICES"])
                and len(rows) == 4, "verify owned backend containers and health")
        return sorted(r.split()[0] for r in rows)
    for command in (["ps", "-a"], ["volume", "ls"], ["network", "ls"]):
        for selector in (label, "name=" + project):
            require(not probe("docker", *command, "-q", "--filter", selector), "Compose namespace in use")


def free_ports(ports):
    for port in ports:
        with socket.socket() as sock:
            try:
                sock.bind(("127.0.0.1", port))
            except OSError:
                raise ValueError(f"loopback port {port} busy or reserved") from None


def backend_identity(project):
    return dict(containers=namespace(project, True),
                files=[digest(ROOT / name) for name in (".env", ".backend/docker-compose.yml", ".backend/certs/ca.crt")])


def preflight(args, existing=None):
    env = os.environ
    tmp = args.tmp
    project = "sfsqa-" + args.fixture
    require(re.fullmatch("[a-z0-9]{12,24}", args.fixture), "choose a new 12-24 character lowercase alphanumeric fixture id")
    require(not any(k.startswith("STUDIOFS_WINFSP_") and "THROUGHPUT" in k for k in env),
            "remove throughput overrides and use the registered test thresholds")
    require(not any(k.startswith("COMPOSE_") for k in env), "clear inherited COMPOSE_* overrides")
    require(tmp.is_absolute() and tmp.parent.is_dir() and tmp == tmp.resolve(), "use explicit canonical local temp path")
    require(tmp != args.logs and tmp not in args.logs.parents and args.logs not in tmp.parents,
            "keep temp and evidence directories separate")
    require(tmp not in (ROOT / ".backend", ROOT / ".env", ROOT / ".env.bak"), "reserved fixture path")
    if args.mode == "resume":
        require(tmp.is_dir(), "missing owned temp directory")
    else:
        require(not os.path.lexists(tmp), "select a new disposable temp directory")
    require(not any(os.path.lexists(p / ".env") for p in ROOT.parents), "ancestor dotenv would affect tests")
    require(Path(env.get("CARGO_TARGET_DIR", TARGET)).resolve() == TARGET.resolve(), "use repository target only")
    require(not env.get("CARGO_BUILD_TARGET"), "unset cross-compilation target")
    require(probe("git", "rev-parse", "--git-dir") != ".git", "use an isolated linked worktree")
    info = source()
    rust = probe("rustc", "-Vv")
    cargo = probe("cargo", "-V")
    workspace = tomllib.loads((ROOT / "Cargo.toml").read_text(encoding="utf-8"))["workspace"]
    check_rust(rust, cargo, workspace["package"]["rust-version"])
    tools = [rust, cargo, probe("cargo", "fmt", "--version"), probe("cargo", "clippy", "--version")]
    for path in (TARGET.resolve() if TARGET.exists() else ROOT, ROOT, tmp.parent):
        require(shutil.disk_usage(path).free >= args.min_gb * 10**9, f"insufficient free space on {path}")
    native(sys.platform, env, tmp, args.ipc_sha256, resume=bool(existing))
    mount_id = None
    if sys.platform == "darwin":
        stat = Path(env["STUDIOFS_E2E_MOUNT_ROOT"]).stat()
        mount_id = [stat.st_dev, stat.st_ino]
    tier = env.get("STUDIOFS_TEST_TIER_ADDRESS", "")
    require(re.fullmatch(r"127\.0\.0\.1:\d{1,5}", tier) and 0 < int(tier.split(":")[1]) < 65536
            and all(env.get("STUDIOFS_TEST_TIER_" + k) for k in ("ACCESS", "SECRET")),
            "qualify separate loopback tier and set STUDIOFS_TEST_TIER_ADDRESS, ACCESS and SECRET")
    require(1024 <= args.port <= 65435 and not set(PORTS).intersection(range(args.port, args.port + 101)),
            "select 101 E2E ports separate from backend")
    context = docker()
    if existing:
        require(backend_identity(project) == existing, "backend changed since setup")
    else:
        fresh(ROOT)
        namespace(project, False)
        free_ports(PORTS)
    free_ports(range(args.port, args.port + 101))
    refs = {tag: probe("git", "rev-parse", "--verify", "refs/tags/" + tag + "^{commit}") for tag in args.tags}
    return dict(**info, mount_id=mount_id, checkout=str(ROOT), target=str(TARGET.resolve()), platform=sys.platform,
                machine=platform.machine(), fixture=project, tmp=str(tmp), port=args.port,
                min_gb=args.min_gb, ipc=args.ipc_sha256, docker=context, tools=tools,
                logs=str(args.logs), tags=list(args.tags), refs=refs, python=sys.executable,
                config=hashlib.sha256(repr(sorted((k, v) for k, v in env.items()
                    if k.startswith(("CARGO_", "RUST", "STUDIOFS_", "DOCKER_"))
                    or k in ("PATH", "CC", "CXX", "LDFLAGS", "SDKROOT"))).encode()).hexdigest())
