"""upgrade a stopped 0.2.5 cache to 0.2.6 on WinFSP, Linux FUSE or macFUSE, then roll back.

Usage (repository root, `.env` present):

    py -3 tools/release/windows_cache_upgrade.py <run-id> [--candidate target/release/studiofs.exe]
    python3 tools/release/windows_cache_upgrade.py <run-id> [--candidate target/release/studiofs]

On Linux mount points are directories under the run directory, artifacts go to
target/sfs-1145/upgrade/<run-id>/ and the schema is `sfs1145_<run-id>`; Linux needs libfuse3
(`fusermount3`) instead of WinFSP. macOS works the same way with macFUSE, under
target/sfs-1146/ and schema `sfs1146_<run-id>`; mount state comes from `/sbin/mount` and
residual handles from `lsof`. Process environment variables also override the `.env`
S3 endpoint and bucket, so a run can target disposable local services.

Uses the `.env` RustFS bucket and PostgreSQL, isolated in schema `sfs1144_<run-id>`,
and the published v0.2.5 Windows binary, downloaded and SHA-256-verified the
same way as the mixed-release matrix. Prerequisites: WinFSP, `psql` (creates and drops
the schema) and an authenticated `gh` (downloads v0.2.5) on PATH. The S3 keys
and the DSN must be at least 8 characters so logs can be redacted; process
environment variables override `.env`. `studiofs init` takes the S3 keys and the
DSN only as arguments (no environment or stdin form), so they are visible in the
child's command line to local processes that may query it; use test credentials. One client root and one `--cache-dir` go through:

  1. 0.2.5 init and mount; writes; clean stop with uploads throttled (pending work).
  2. Stopped-cache probes from both binaries (`compatibility`, `upgrade --dry-run`,
     `status --verbose`); 0.2.6 probes must leave the redb files byte-identical.
  3. 0.2.6 mounts the same cache (upgrade): reads every earlier file, then
     busy-database rejection of a second mount by 0.2.6 and by 0.2.5.
  4. 0.2.6 writes through FILE_FLAG_WRITE_THROUGH handles (Linux, macOS: write + fsync), then is killed
     (unclean stop); 0.2.6 restarts on the same cache and must read every
     write-through file; unsynced changes may be lost but never torn; clean stop.
  5. Rollback: 0.2.5 mounts the same cache, reads, writes, deletes, and a second
     mount by 0.2.6 and by 0.2.5 is rejected as busy; clean stop.
  6. 0.2.6 drains the cache next to a fresh 0.2.6 client that must read every file.

After every clean stop: the mount process exits 0, the drive letter (Linux: mount) is gone, and every
file under the client root and cache directory opens with share mode 0 (Linux: no process has it
open in /proc/*/fd; macOS: `lsof` lists no open file), so no residual handles remain. No silent
reset: 0.2.6 reads every file while unpublished events or pending uploads > 0, and both later
drain to 0; the redb files also keep their NTFS file ID and creation time (Linux, macOS: device and inode).
Artifacts: target/sfs-1144/upgrade/<run-id>/ (`results.json`, per-step logs).
"""

import argparse
import hashlib
import importlib.util
import json
import os
import re
import shutil
import subprocess
import sys
import threading
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
LINUX = sys.platform.startswith("linux")
MACOS = sys.platform == "darwin"
POSIX = LINUX or MACOS
TAG = "sfs1145" if LINUX else "sfs1146" if MACOS else "sfs1144"
EXE = "" if POSIX else ".exe"
MOUNT_TIMEOUT_S = 120
BUSY_TIMEOUT_S = 60
CREDENTIAL_KEYS = ("STUDIOFS_S3_ACCESS_KEY", "STUDIOFS_S3_SECRET_KEY", "STUDIOFS_TEST_PG_DSN")
MIN_SECRET_LEN = 8
RUN_ID_RE = re.compile(r"[a-z0-9][a-z0-9-]{0,31}")
UMOUNT_TIMEOUT_S = 60


def run_id_arg(value):
    """The run ID names a SQL schema, a volume and a directory, so it must be a plain slug."""
    if not RUN_ID_RE.fullmatch(value):
        raise argparse.ArgumentTypeError(f"run ID must match {RUN_ID_RE.pattern}")
    return value


def schema_dsn(base, schema):
    """Set search_path on a libpq URI or keyword/value DSN."""
    if "://" in base:
        return f"{base}{'&' if '?' in base else '?'}options=-csearch_path%3D{schema}"
    return f"{base} options='-c search_path={schema}'"


class Timeout(RuntimeError):
    pass


def run_bounded(argv, what, timeout, **kwargs):
    """subprocess.run whose timeout error omits argv, which can hold --secret-key or the DSN."""
    try:
        return subprocess.run(argv, capture_output=True, text=True, timeout=timeout, **kwargs)
    except subprocess.TimeoutExpired:
        raise Timeout(f"{what} timed out after {timeout}s") from None


def umount_quietly(binary, drive, env):
    """Cleanup unmount; bounded so a stuck WinFSP dispatcher cannot hang the driver."""
    try:
        subprocess.run([str(binary), "umount", drive], env=env, capture_output=True, timeout=UMOUNT_TIMEOUT_S)
    except subprocess.TimeoutExpired:
        pass


def load_compat_matrix():
    spec = importlib.util.spec_from_file_location("compat", ROOT / "tools/test_successor/run_compat_matrix.py")
    module = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(module)
    return module


def load_env(path=None):
    """Read `.env` when present, then apply process overrides; `.env` is optional when the
    environment supplies every required key (as the compaction rollback command does)."""
    path = ROOT / ".env" if path is None else path
    env = {}
    if path.is_file():
        for line in path.read_text(encoding="utf-8").splitlines():
            line = line.strip()
            if line and not line.startswith("#") and "=" in line:
                key, value = line.split("=", 1)
                env[key.strip()] = value.strip().strip('"')
    overrides = (*CREDENTIAL_KEYS, "STUDIOFS_S3_ENDPOINT", "STUDIOFS_S3_BUCKET")
    env.update((k, os.environ[k]) for k in overrides if os.environ.get(k))
    missing = [k for k in overrides if not env.get(k)]
    if missing:
        # Names only: values may be secrets.
        raise SystemExit(f"missing {', '.join(missing)}: set them in .env or the environment")
    return env


def secret_pattern(values):
    """Match each secret only as a whole token; longest first, so a DSN wins over its prefix."""
    values = sorted(set(values), key=len, reverse=True)
    return re.compile("|".join(rf"(?<![A-Za-z0-9]){re.escape(v)}(?![A-Za-z0-9])" for v in values))


def sha(data):
    return hashlib.sha256(data).hexdigest()


def mount_point(run, letter, vol):
    """The Windows drive letter, or `mnt-<letter>/<vol>` under the run directory on Linux and macOS.

    `studiofs mount` there mounts at `<mount point>/<vol>` unless the path already ends with `<vol>`.
    """
    if not POSIX:
        return letter
    path = run.out / f"mnt-{letter[0].lower()}" / vol
    path.mkdir(parents=True, exist_ok=True)
    return str(path)


def mount_root(drive):
    return Path(drive) if POSIX else Path(drive + "\\")


def mounted(drive):
    if MACOS:
        # The mount table, as the e2e runner probes it: a stat of a stale macFUSE mount can block.
        r = run_bounded(["/sbin/mount"], "mount table", 30)
        if r.returncode != 0:
            stderr = r.stderr.strip()[:200]
            raise RuntimeError(f"/sbin/mount failed (exit={r.returncode}){f': {stderr}' if stderr else ''}")
        return any(m and m.group(1) == str(drive)
                   for m in (re.fullmatch(r".+? on (.+) \([^()]*\)", line) for line in r.stdout.splitlines()))
    if not LINUX:
        return os.path.exists(drive + "\\")
    # mountinfo octal-escapes space, tab, newline and backslash (e.g. "\040").
    unescape = lambda s: re.sub(r"\\([0-7]{3})", lambda m: chr(int(m.group(1), 8)), s)
    with open("/proc/self/mountinfo", encoding="utf-8") as f:
        return any(unescape(line.split()[4]) == str(drive) for line in f)


def open_paths_under(d):
    """Paths under `d` that any visible process holds open (the POSIX counterpart of share mode 0)."""
    if MACOS:
        # lsof exits 1 both for "no matches" and for real errors; -F pn prints "p<pid>" then "n<path>".
        r = run_bounded(["lsof", "-n", "-P", "-F", "pn", "+D", str(d)], "lsof", 120)
        if r.returncode == 0:
            roots = {str(d).rstrip("/"), str(Path(d).resolve()).rstrip("/")}
            held, pid = [], None
            for line in r.stdout.splitlines():
                if line.startswith("p"):
                    pid = line[1:]
                elif line.startswith("n"):
                    path = line[1:]
                    if path in roots or any(path.startswith(f"{root}/") for root in roots):
                        held.append(f"{path} (pid {pid})")
            return held
        stderr_lines = [line.strip() for line in r.stderr.splitlines() if line.strip()]
        if r.returncode == 1 and not r.stdout.strip() and all(line.startswith("lsof: WARNING") for line in stderr_lines):
            return []
        stderr_tail = " | ".join(stderr_lines[-5:])[-300:] if stderr_lines else ""
        detail = f"lsof failed (exit={r.returncode})"
        if stderr_tail:
            detail += f": {stderr_tail}"
        elif r.stdout.strip():
            detail += f": unexpected stdout ({len(r.stdout.splitlines())} lines)"
        raise RuntimeError(detail)
    held = []
    for fd in Path("/proc").glob("[0-9]*/fd/*"):
        try:
            target = os.readlink(fd)
        except OSError:
            continue  # the process or descriptor went away during the scan
        if target.startswith(f"{d}/"):
            held.append(f"{target} (pid {fd.parts[2]})")
    return held


def probe_mount_ready(root, probe_path, write_probe, timeout):
    """Run a mount readiness probe on a daemon thread so a stuck FUSE request cannot bypass timeout."""
    outcome = []

    def target():
        try:
            if write_probe:
                probe_path.write_bytes(b"probe")
                probe_path.unlink()
            else:
                os.listdir(root)  # readiness without journaling new local events
        except Exception as e:
            outcome.append(e)
        else:
            outcome.append(None)

    t = threading.Thread(target=target, daemon=True)
    t.start()
    t.join(timeout=max(0.0, timeout))
    if t.is_alive():
        raise Timeout(f"mount readiness probe timed out after {timeout:.1f}s")
    if not outcome:
        raise RuntimeError("mount readiness probe exited without result")
    if outcome[0] is not None:
        raise outcome[0]


class Run:
    def __init__(self, run_id, bins):
        self.bins = bins
        self.out = ROOT / f"target/{TAG[:3]}-{TAG[3:]}/upgrade" / run_id
        self.out.mkdir(parents=True, exist_ok=True)
        self.log = open(self.out / "driver.log", "a", encoding="utf-8")
        self.results = []
        env = load_env()
        self.env = env
        self.schema = f"{TAG}_{run_id_arg(run_id).replace('-', '_')}"
        self.base_dsn = env["STUDIOFS_TEST_PG_DSN"]
        self.dsn = schema_dsn(self.base_dsn, self.schema)
        secrets = {k: env[k] for k in CREDENTIAL_KEYS if env.get(k)}
        short = [k for k, v in secrets.items() if len(v) < MIN_SECRET_LEN]
        if short:
            # A short value also occurs inside ordinary words, so redacting it would reveal it.
            raise SystemExit(f"{', '.join(short)} is shorter than {MIN_SECRET_LEN} characters and cannot be "
                             "redacted safely from logs; use longer credentials (environment variables override .env)")
        self.secret_re = secret_pattern([*secrets.values(), self.dsn])

    def say(self, msg):
        line = f"{time.strftime('%H:%M:%S')} {msg}"
        print(line, flush=True)
        self.log.write(line + "\n")
        self.log.flush()

    def redact(self, text):
        return self.secret_re.sub("<redacted>", text)

    def check(self, name, ok, detail="", fatal=True):
        self.results.append({"check": name, "ok": bool(ok), "fatal": fatal, "detail": detail})
        self.say(f"{'PASS' if ok else 'FAIL'} {name} {detail}")
        if not ok and fatal:
            raise RuntimeError(f"check failed: {name}")

    def psql(self, sql):
        r = run_bounded(["psql", self.base_dsn, "-v", "ON_ERROR_STOP=1", "-q", "-c", sql], "psql", 120)
        if r.returncode != 0:
            raise SystemExit(f"psql failed: {self.redact(r.stderr)}")


class Client:
    def __init__(self, run, label, drive):
        self.run = run
        self.label = label
        self.drive = drive
        self.dir = run.out / label
        self.root = self.dir / "client"
        self.cache = self.dir / "cache"
        self.root.mkdir(parents=True, exist_ok=True)
        # The dashboard outlives a mount and would keep its log and lock in the client root open.
        self.env = dict(os.environ, STUDIOFS_CLIENT_ROOT=str(self.root), STUDIOFS_E2E_DISABLE_DASHBOARD="1")
        self.step = 0
        self.proc = None

    def cli(self, ver, args, name, expect_ok=True, stdin=None, timeout=600):
        try:
            r = run_bounded([str(self.run.bins[ver]), *args], f"{ver} {args[0]}", timeout, env=self.env, input=stdin)
        except Timeout:
            if expect_ok:
                raise
            return None, "timed out"
        out = self.run.redact(r.stdout + r.stderr)
        (self.dir / f"{name}.{ver}.log").write_text(out, encoding="utf-8")
        if expect_ok and r.returncode != 0:
            raise RuntimeError(f"{ver} {args[0]} failed ({r.returncode}); see {name}.{ver}.log")
        return r.returncode, out

    def path(self, rel):
        return mount_root(self.drive) / rel

    def mount(self, ver, vol, extra=(), write_probe=True):
        self.step += 1
        log = open(self.dir / f"mount{self.step}.{ver}.log", "w", encoding="utf-8")
        self.proc = subprocess.Popen(
            [str(self.run.bins[ver]), "mount", vol, self.drive, "--cache-dir", str(self.cache), *extra],
            env=self.env, stdout=log, stderr=subprocess.STDOUT,
        )
        deadline = time.monotonic() + MOUNT_TIMEOUT_S
        probe = self.path(f".upgrade-probe-{self.step}")
        while time.monotonic() < deadline:
            if self.proc.poll() is not None:
                raise RuntimeError(f"{ver} mount exited early ({self.proc.returncode})")
            if not mounted(self.drive):
                time.sleep(0.25)  # a Linux mount point directory is writable before the mount
                continue
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                break
            try:
                probe_mount_ready(self.path(""), probe, write_probe, remaining)
                self.run.say(f"{self.label}: {ver} mounted on {self.drive} and {'writable' if write_probe else 'listable'}")
                return
            except Timeout:
                break
            except OSError:
                time.sleep(0.25)  # bounded poll of observable state, not coordination
        raise RuntimeError(f"{ver} mount did not become {'writable' if write_probe else 'listable'}")

    def detach_after_kill(self):
        """Detach a stale Linux FUSE or macFUSE mount left behind after SIGKILL."""
        if LINUX and mounted(self.drive):
            # SIGKILL leaves the FUSE mount stale (ENOTCONN); detach it lazily, as the e2e runner does.
            self.run.say(f"{self.label}: {self.drive} stale after kill; fusermount3 -u -z")
            try:
                subprocess.run(["fusermount3", "-u", "-z", self.drive], capture_output=True, timeout=60)
            except (subprocess.TimeoutExpired, OSError) as e:
                self.run.say(f"{self.label}: fusermount3 -u -z failed for {self.drive}: {e}")
        # macOS: force-unmount a mount left behind, with the e2e runner's bounded fallbacks.
        for cmd in (["umount", "-f"], ["umount"], ["diskutil", "unmount", "force"]) if MACOS else ():
            if not mounted(self.drive):
                break
            self.run.say(f"{self.label}: {self.drive} still mounted after kill; {' '.join(cmd)}")
            try:
                subprocess.run([*cmd, self.drive], capture_output=True, timeout=60)
            except (subprocess.TimeoutExpired, OSError) as e:
                self.run.say(f"{self.label}: {' '.join(cmd)} failed for {self.drive}: {e}")

    def stop_quietly(self):
        """Cleanup stop: bounded unmount, then kill, and wait so `destroy` never races a live mount.

        Returns True only when no live mount process remains; callers must not run `destroy` on False.
        """
        needs_detach = False
        if self.proc:
            if self.proc.poll() is None:
                umount_quietly(self.run.bins["new"], self.drive, self.env)
                try:
                    self.proc.wait(timeout=120)
                except subprocess.TimeoutExpired:
                    self.proc.kill()
                    try:
                        self.proc.wait(timeout=60)
                    except subprocess.TimeoutExpired:
                        self.run.say(f"{self.label}: mount process did not exit after kill")
                        return False
                    needs_detach = True
                self.proc = None
            else:
                # Process already exited uncleanly; detach if a stale FUSE/macFUSE mount remains.
                self.proc = None
                needs_detach = True
        if needs_detach:
            try:
                self.detach_after_kill()
                if not self.wait_drive_gone():
                    self.run.say(f"{self.label}: {self.drive} still mounted after cleanup")
            except (RuntimeError, OSError) as e:
                self.run.say(f"{self.label}: cleanup detach failed for {self.drive}: {e}")
        return True

    def wait_drive_gone(self):
        deadline = time.monotonic() + 60
        while time.monotonic() < deadline:
            if not mounted(self.drive):
                return True
            time.sleep(0.25)
        return False

    def umount(self, ver):
        self.cli(ver, ["umount", self.drive], f"umount{self.step}")
        try:
            code = self.proc.wait(timeout=180)
        except subprocess.TimeoutExpired:
            raise RuntimeError(f"{ver} mount process did not exit after umount")
        self.proc = None
        self.run.check(f"{self.label} {ver} clean stop", code == 0, f"exit={code}")
        self.run.check(f"{self.label} {ver} drive {self.drive} removed", self.wait_drive_gone())
        self.no_residual_handles(ver)

    def kill(self, ver):
        self.proc.kill()
        code = self.proc.wait(timeout=60)
        self.proc = None
        self.run.check(f"{self.label} {ver} killed (unclean stop)", code != 0, f"exit={code}")
        self.detach_after_kill()
        self.run.check(f"{self.label} {ver} drive {self.drive} removed after kill", self.wait_drive_gone())

    def no_residual_handles(self, ver):
        # Share mode 0 fails with a sharing violation while any other handle to the file is open,
        # whatever share flags that handle allowed (a rename would pass FILE_SHARE_DELETE handles).
        for d in (self.root, self.cache):
            try:
                busy = open_paths_under(d) if POSIX else []
            except (RuntimeError, OSError) as e:
                busy = [str(e)]
            for p in sorted(p for p in d.rglob("*") if p.is_file() and not POSIX):
                try:
                    close_handle(open_exclusive(p))
                except OSError as e:
                    busy.append(f"{p.relative_to(d)}: {e}")
            self.run.check(f"{self.label} {ver} no residual handles under {d.name}", not busy, "; ".join(busy))

    def redb_files(self, vol):
        files = [self.root / "meta" / vol / f"{vol}.db"]
        files += sorted(p for p in self.cache.rglob("*.redb"))
        return files

    def identities(self, vol):
        # NTFS file ID plus creation time; tunneling can carry creation time over to a recreated file.
        # Linux os.stat has no birth time and ctime moves on every write, so use device and inode
        # there and on macOS.
        return {str(p.relative_to(self.dir)): (st.st_dev, st.st_ino) if POSIX
                else (st.st_ino, getattr(st, "st_birthtime_ns", st.st_ctime_ns))
                for p in self.redb_files(vol) for st in (os.stat(p),)}

    def migration_command(self, ver):
        # Published 0.2.x binaries still use upgrade. Probe help without opening a volume.
        help_text = run_bounded([str(self.run.bins[ver]), "--help"], "CLI help", 60).stdout
        return "mupdate" if any(line.strip().startswith("mupdate ") for line in help_text.splitlines()) else "upgrade"

    def stopped_reports(self, ver, vol):
        """compatibility/migration dry run/status from both binaries on the stopped cache."""
        reports = {}
        for v in ("old", "new"):
            for cmd in ("compatibility", self.migration_command(v), "status"):
                args = [cmd, vol]
                if cmd == "status":
                    args += ["--cache-dir", str(self.cache), "--verbose"]
                if cmd in ("upgrade", "mupdate"):
                    args += ["--dry-run", "--cache-dir", str(self.cache)]
                before = {str(p): sha(p.read_bytes()) for p in self.redb_files(vol)}
                code, out = self.cli(v, args, f"stopped{self.step}-{cmd}", expect_ok=False)
                after = {str(p): sha(p.read_bytes()) for p in self.redb_files(vol)}
                reports[f"{cmd}.{v}.exit"] = code
                # Only 0.2.5 status may rewrite stopped files (fixed by redb access, documented exception).
                fatal = v == "new" or cmd != "status"
                self.run.check(f"{self.label} {v} {cmd} after {ver} step {self.step} leaves redb files unchanged",
                               before == after, fatal=fatal)
                self.run.check(f"{self.label} {v} {cmd} after {ver} step {self.step} exits 0", code == 0,
                               out.strip().splitlines()[-1] if code and out.strip() else "", fatal=fatal)
                if cmd == "status":
                    # Payload uploads still queued in the cache; their slice events publish after upload.
                    m = re.search(r"Pending uploads:\s+(\d+)", out)
                    reports[f"pending_uploads.{v}"] = m and int(m.group(1))
                if cmd == "compatibility":
                    m = re.search(r"Unpublished events: (\d+)", out)
                    reports[f"unpublished.{v}"] = m and int(m.group(1))
                    self.run.check(f"{self.label} {v} compatible_rw, layout 6 after {ver} step {self.step}",
                                   "Overall: compatible_rw" in out and "Layout:             6" in out)
        self.run.check(f"{self.label} both binaries agree on unpublished events after {ver} step {self.step}",
                       reports["unpublished.new"] is not None
                       and reports["unpublished.old"] == reports["unpublished.new"], str(reports))
        self.run.say(f"{self.label}: stopped reports after {ver}: {reports}")
        return reports


def kernel32():
    import ctypes
    from ctypes import wintypes

    k32 = ctypes.WinDLL("kernel32", use_last_error=True)
    k32.CreateFileW.restype = wintypes.HANDLE
    k32.CreateFileW.argtypes = [wintypes.LPCWSTR, wintypes.DWORD, wintypes.DWORD, wintypes.LPVOID,
                                wintypes.DWORD, wintypes.DWORD, wintypes.HANDLE]
    # c_void_p.from_param accepts bytes, so WriteFile takes a bytes buffer directly.
    k32.WriteFile.argtypes = [wintypes.HANDLE, wintypes.LPCVOID, wintypes.DWORD,
                              ctypes.POINTER(wintypes.DWORD), wintypes.LPVOID]
    k32.CloseHandle.argtypes = [wintypes.HANDLE]
    return k32


def create_file(path, access, disposition, flags=0):
    """CreateFileW with share mode 0: it fails while any other handle to the file is open."""
    import ctypes
    from ctypes import wintypes

    handle = kernel32().CreateFileW(str(path), access, 0, None, disposition, flags, None)
    if handle in (None, wintypes.HANDLE(-1).value):
        raise ctypes.WinError(ctypes.get_last_error())
    return handle


def close_handle(handle):
    kernel32().CloseHandle(handle)


def open_exclusive(path):
    generic_read, open_existing = 0x80000000, 3
    return create_file(path, generic_read, open_existing)


def write_through(path, data):
    """Write with FILE_FLAG_WRITE_THROUGH, the WinFSP handle mode with a local durability barrier.

    FlushFileBuffers (os.fsync) is volatile writeback on WinFSP by contract (docs/platform-bridges.md).
    """
    import ctypes
    from ctypes import wintypes

    k32 = kernel32()
    generic_write, create_always, file_flag_write_through = 0x40000000, 2, 0x80000000
    handle = create_file(path, generic_write, create_always, file_flag_write_through)
    try:
        view, offset = memoryview(data), 0
        while offset < len(data):
            done = wintypes.DWORD()
            if not k32.WriteFile(handle, bytes(view[offset:offset + (1 << 20)]),
                                 min(1 << 20, len(data) - offset), ctypes.byref(done), None):
                raise ctypes.WinError(ctypes.get_last_error())
            offset += done.value
    finally:
        k32.CloseHandle(handle)


def write(c, rel, data, durable=False):
    p = c.path(rel)
    p.parent.mkdir(parents=True, exist_ok=True)
    if durable and POSIX:
        # Linux FUSE and macFUSE fsync is the strict local durability barrier (docs/platform-bridges.md).
        with open(p, "wb") as f:
            f.write(data)
            f.flush()
            os.fsync(f.fileno())
    elif durable:
        write_through(p, data)
    else:
        p.write_bytes(data)


def verify(c, ver, expected, absent):
    for rel, data in expected.items():
        got = c.path(rel).read_bytes()
        c.run.check(f"{c.label} {ver} read {rel}", sha(got) == sha(data), f"{len(got)} bytes")
    for rel in absent:
        c.run.check(f"{c.label} {ver} absent {rel}", not c.path(rel).exists())


def mutate(c, ver, expected, absent, tag, pending=False, durable=False):
    new = {f"{tag}/small.txt": f"written by {ver} {tag}\n".encode(),
           f"{tag}/random-3m.bin": os.urandom(3 * 1024 * 1024),
           "shared/overwrite.txt": f"overwritten by {ver} {tag}\n".encode() * 100}
    if pending:
        new[f"{tag}/pending-24m.bin"] = os.urandom(24 * 1024 * 1024)
    victim = next((r for r in expected if r.endswith("random-3m.bin")), None)
    for rel, data in new.items():
        write(c, rel, data, durable=durable)
    expected.update(new)
    if victim:
        c.path(victim).unlink()
        expected.pop(victim)
        absent.append(victim)
    c.run.say(f"{c.label}: {ver} wrote {tag} (deleted {victim})")


def busy_rejection(c, vol, holder):
    """A second mount of a cache held by `holder` must fail promptly and leave the holder serving."""
    for v in ("new", "old"):
        drive = mount_point(c.run, "T:", vol)
        started = time.monotonic()
        code, out = c.cli(v, ["mount", vol, drive, "--cache-dir", str(c.cache)], f"busy-mount-{holder}",
                          expect_ok=False, timeout=BUSY_TIMEOUT_S)
        if code is None:
            umount_quietly(c.run.bins["new"], drive, c.env)
        elapsed = time.monotonic() - started
        # Same redb version: ordinary contention. Across 4.4/5.0 a locking protocol mismatch is also
        # possible (docs/persisted-format-compatibility.md).
        pattern = r"already open" if v == holder else r"already open|locking protocol mismatch"
        lock_msg = re.search(pattern, out, re.I)
        c.run.check(f"{c.label} {v} second mount rejected while {holder} holds the cache",
                    code not in (0, None) and lock_msg is not None,
                    f"exit={code} {elapsed:.1f}s: {lock_msg.group(0) if lock_msg else out.strip()[-200:]}")
        c.run.check(f"{c.label} {v} rejected mount left no drive {drive}", not mounted(drive))


def sequence(run, keep):
    vol = f"{TAG}-{run.out.name}"
    c = Client(run, "client", mount_point(run, "P:", vol))
    fresh = Client(run, "fresh", mount_point(run, "R:", vol))
    expected, absent = {}, []
    env = run.env
    try:
        # Inside the cleanup scope: a failed or timed-out init may still have created remote state.
        c.cli("old", ["init", vol, "--endpoint", env["STUDIOFS_S3_ENDPOINT"], "--bucket", env["STUDIOFS_S3_BUCKET"],
                      "--access-key", env["STUDIOFS_S3_ACCESS_KEY"], "--secret-key", env["STUDIOFS_S3_SECRET_KEY"],
                      "--meta", run.dsn], "init")
        run.say(f"0.2.5 initialized {vol}")
        # 1. 0.2.5 creates the cache and stops with pending work.
        c.mount("old", vol, ["--upload-limit", "2"])
        mutate(c, "old", expected, absent, "s1-old", pending=True)
        verify(c, "old", expected, absent)
        c.umount("old")
        ids = c.identities(vol)
        run.check("0.2.5 cache has a metadata redb and a payload index", len(ids) >= 2, str(ids))
        r = c.stopped_reports("old", vol)
        # A fast local store can publish every event before the stop; queued uploads are then the hand-over.
        run.check("0.2.5 stop left unpublished events or pending uploads to hand over",
                  (r["unpublished.new"] or 0) > 0 or (r["pending_uploads.new"] or 0) > 0, str(r))

        # 2. 0.2.6 upgrades the stopped 0.2.5 cache in place.
        c.mount("new", vol, ["--upload-limit", "2"])
        verify(c, "new", expected, absent)
        busy_rejection(c, vol, "new")
        verify(c, "new", expected, absent)
        # 3. Unclean stop of 0.2.6, then restart on the same cache. Metadata durability is
        # relaxed by default and FlushFileBuffers is volatile on WinFSP, so only
        # write-through files are guaranteed; an unsynced write or
        # delete may be lost, but whatever survives must be byte-exact.
        victim = next(r for r in expected if r.endswith("random-3m.bin"))
        victim_data = expected[victim]
        mutate(c, "new", expected, absent, "s2-new", pending=True, durable=True)
        write(c, "s2-new/unsynced.bin", unsynced := os.urandom(1024 * 1024))
        c.kill("new")
        c.mount("new", vol, ["--upload-limit", "2"])
        for rel, data in ((victim, victim_data), ("s2-new/unsynced.bin", unsynced)):
            exists = c.path(rel).exists()
            run.check(f"client new after crash: unsynced {rel} is absent or exact",
                      not exists or sha(c.path(rel).read_bytes()) == sha(data), "present" if exists else "absent")
            if exists:
                expected[rel] = data
                if rel in absent:
                    absent.remove(rel)
            elif rel not in absent:
                absent.append(rel)
        verify(c, "new", expected, absent)
        c.umount("new")
        run.check("redb files keep their identity across upgrade and crash restart", c.identities(vol) == ids,
                  str(c.identities(vol)))
        c.stopped_reports("new", vol)

        # 4. Sequential rollback to 0.2.5 after a clean 0.2.6 stop.
        c.mount("old", vol, ["--upload-limit", "2"])
        verify(c, "old", expected, absent)
        busy_rejection(c, vol, "old")
        mutate(c, "old", expected, absent, "s3-old", pending=True)
        verify(c, "old", expected, absent)
        c.umount("old")
        run.check("redb files keep their identity after rollback", c.identities(vol) == ids, str(c.identities(vol)))
        c.stopped_reports("old", vol)

        # 5. 0.2.6 drains the cache; a fresh 0.2.6 client must read every file.
        c.mount("new", vol)
        verify(c, "new", expected, absent)
        fresh.cli("new", ["discover", vol, "--meta", run.dsn], "discover")
        fresh.mount("new", vol)
        deadline = time.monotonic() + 900
        while time.monotonic() < deadline:
            try:
                if all(fresh.path(r).exists() and sha(fresh.path(r).read_bytes()) == sha(d) for r, d in expected.items()) \
                        and not any(fresh.path(r).exists() for r in absent):
                    break
            except OSError:
                pass
            time.sleep(1)  # bounded poll for publication to reach the fresh client
        verify(fresh, "new", expected, absent)
        fresh.umount("new")
        c.umount("new")
        r = c.stopped_reports("new", vol)
        # A clean stop does not wait for remote publication, so the readiness probe's own events from
        # the drain mount can still be pending (seen on macOS). A 0.2.6 mount without that probe
        # publishes them at startup.
        for _ in range(3):
            if r.get("unpublished.new") == 0 and r.get("pending_uploads.new") == 0:
                break
            run.say(f"client: work still pending after a clean stop {r}; one more 0.2.6 mount")
            c.mount("new", vol, write_probe=False)
            c.umount("new")
            r = c.stopped_reports("new", vol)
        run.check("pending work drained after the drain pass",
                  r.get("unpublished.new") == 0 and r.get("pending_uploads.new") == 0, str(r))
        run.check("redb files keep their identity through the whole run", c.identities(vol) == ids)
    finally:
        stopped = [cl.stop_quietly() for cl in (c, fresh)]
        if not keep:
            if all(stopped):
                code, _ = c.cli("new", ["destroy", vol], "destroy", expect_ok=False, stdin=f"y\n{vol}\n")
                run.check(f"destroy {vol} exits 0", code == 0, f"exit={code}", fatal=False)
            else:
                run.check(f"destroy {vol} skipped: mount process still alive after cleanup", False, fatal=False)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_id", type=run_id_arg)
    parser.add_argument("--candidate", default=str(ROOT / f"target/release/studiofs{EXE}"))
    parser.add_argument("--keep-volume", action="store_true", help="skip `destroy` at the end")
    args = parser.parse_args()
    if sys.platform != "win32" and not POSIX:
        sys.exit("this driver mounts WinFSP drive letters or Linux FUSE and macFUSE directories only")

    compat = load_compat_matrix()
    old = compat.ensure_published_binary(ROOT, compat.V025_TAG, None, False)
    if old is None:
        sys.exit(f"no published {compat.V025_TAG} binary for this host; the upgrade check needs one")
    bin_dir = ROOT / f"target/{TAG[:3]}-{TAG[3:]}/upgrade" / args.run_id / "bin"
    bin_dir.mkdir(parents=True, exist_ok=True)
    # Copies keep the candidate under test fixed even if target/release is rebuilt meanwhile.
    bins = {"old": bin_dir / f"studiofs-0.2.5{EXE}", "new": bin_dir / f"studiofs-0.2.6{EXE}"}
    shutil.copy2(old, bins["old"])  # copy2 keeps the executable bit on Linux and macOS
    shutil.copy2(args.candidate, bins["new"])
    run = Run(args.run_id, bins)
    identity = {k: {"path": str(p), "sha256": sha(p.read_bytes())} for k, p in bins.items()}
    identity["candidate_source"] = args.candidate
    for k, p in bins.items():
        identity[k]["version"] = subprocess.run([str(p), "--version"], capture_output=True, text=True).stdout.strip()
    run.say(f"binaries: {json.dumps(identity)}")
    run.psql(f'CREATE SCHEMA "{run.schema}"')
    ok = False
    try:
        sequence(run, args.keep_volume)
        ok = True
    finally:
        failed = [r for r in run.results if not r["ok"]]
        (run.out / "results.json").write_text(json.dumps(
            {"passed": ok and not any(r["fatal"] for r in failed), "binaries": identity,
             "checks": run.results, "failed": failed}, indent=1), encoding="utf-8")
        run.psql(f'DROP SCHEMA "{run.schema}" CASCADE')
        run.say(f"done passed={ok} checks={len(run.results)} failed={len(failed)}")
        run.log.close()
    # A failed destroy is non-fatal to the verdict but leaves a volume behind, so it fails the command.
    return 0 if ok and not any(r["check"].startswith("destroy ") for r in failed) else 1


if __name__ == "__main__":
    sys.exit(main())
