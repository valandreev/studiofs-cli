#!/usr/bin/env python3
"""Run the supported-release forward-compatibility mounted E2E matrix.

1. Builds and verifies the 0.2.5 baseline and compiled `test-successor` binaries
   via `tools/test_successor/build.py --require-complete`.
2. Builds `studiofs-e2e`.
3. Downloads and SHA-256-verifies the host's published `v0.2.4` binary for
   the fenced-client upgrade cell (or uses `--v024-bin`), and with
   `--crash-rollback` the `v0.2.2` binary for format-5 adoption (or
   `--v022-bin`). A host without a published asset skips those cells.
4. Runs `studiofs-e2e run mounted-forward-compat-matrix --infra compose` and
   prints the path to the published `forward-compat-matrix.json` artifact.

With --mixed-baseline-workspace, run published v0.2.5 and the current
workspace build. For 0.3.x also run v0.2.8 against that build on PostgreSQL
and Valkey. --mixed-025-026 is an alias for this mode.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import re
import subprocess
import sys
import tarfile
import time
import zipfile
from pathlib import Path

V025_TAG = "v0.2.5"
V024_TAG = "v0.2.4"
V022_TAG = "v0.2.2"
# JSON provenance for the published 0.2.5 and workspace pair.
MIXED_RELEASE_INPUTS_ENV = "STUDIOFS_E2E_MIXED_RELEASE_INPUTS"

# Published release assets per (tag, OS, CPU) with their release SHA-256 digests.
PUBLISHED_ASSETS = {
    ("v0.2.8", "windows", "x86_64"): (
        "studiofs-0.2.8-x86_64-pc-windows.zip",
        "da1305837e19f86cef062f3d8c1ca160d9460e6572d785bd682d8ec0bd239c33",
    ),
    ("v0.2.8", "windows", "aarch64"): (
        "studiofs-0.2.8-aarch64-pc-windows.zip",
        "ce85cd820e5fe5d456e8cdf50dcd6c5c67684b608d0cd70eaad60b5334e81cad",
    ),
    ("v0.2.8", "linux", "x86_64"): (
        "studiofs-0.2.8-x86_64-linux-gnu.tar.gz",
        "13c76cbc6516c826d1476cc193b9757627ab0f1d942dfbd5d8584e0da3c8c0ec",
    ),
    ("v0.2.8", "linux", "aarch64"): (
        "studiofs-0.2.8-aarch64-linux-gnu.tar.gz",
        "1e01f36c16adf87bf3593743f079c4d15495b3795e022dc4017316f192474c97",
    ),
    ("v0.2.8", "macos", "aarch64"): (
        "studiofs-0.2.8-aarch64-apple-darwin.tar.gz",
        "6083fbac30bfe70e6b2e33ff502368ef35159bc23bca6817da813ee22bc2bda5",
    ),
    ("v0.2.5", "windows", "x86_64"): (
        "studiofs-0.2.5-x86_64-pc-windows.zip",
        "f3053b559bb3170b30db719032a8c95730e513b86ce35ee199dbabd8b99d1579",
    ),
    ("v0.2.5", "windows", "aarch64"): (
        "studiofs-0.2.5-aarch64-pc-windows.zip",
        "ffdc32fe136cb77ee956621b3306727c665f91ddaf8a8e7915d17f36ff2c040f",
    ),
    ("v0.2.5", "linux", "x86_64"): (
        "studiofs-0.2.5-x86_64-linux-gnu.tar.gz",
        "1bbb6027875b260543a7f04bcdec3d6a985137ec6f7fa450b428dfb5cbdfa91e",
    ),
    ("v0.2.5", "linux", "aarch64"): (
        "studiofs-0.2.5-aarch64-linux-gnu.tar.gz",
        "a9569f94a0c712f65ce767b1f05511e0c26380f44b72d60b6787cba980d6f052",
    ),
    ("v0.2.5", "macos", "aarch64"): (
        "studiofs-0.2.5-aarch64-apple-darwin.tar.gz",
        "932eeab4240a90439b8af75d2ba9243e6f2287177b52cdd0719da99242c2cc5e",
    ),
    ("v0.2.4", "windows", "x86_64"): (
        "studiofs-0.2.4-x86_64-pc-windows.zip",
        "cbd877327d86adc2e77395578298f9cc5f9a3d4a517559f9d8904698b805c3a6",
    ),
    ("v0.2.4", "windows", "aarch64"): (
        "studiofs-0.2.4-aarch64-pc-windows.zip",
        "baabae59dd58f5a12293c71af9f1df4e924a756bee14b498aab5a27ab0f8aeb1",
    ),
    ("v0.2.4", "linux", "x86_64"): (
        "studiofs-0.2.4-x86_64-linux-gnu.tar.gz",
        "c5872a9b4fdc4fb6f451cb91d8661a28784a921d04efe9848a070eac80cc8b7d",
    ),
    ("v0.2.4", "linux", "aarch64"): (
        "studiofs-0.2.4-aarch64-linux-gnu.tar.gz",
        "87a33dd6e6110beea583cc050feff1fe75d64320f8890c796bb501db710ce6bb",
    ),
    ("v0.2.4", "macos", "aarch64"): (
        "studiofs-0.2.4-aarch64-apple-darwin.tar.gz",
        "c1e7a31334ec8ab8206877c2b4141866fe379f5473a1386a1498b0a2d936c66b",
    ),
    ("v0.2.2", "windows", "x86_64"): (
        "studiofs-0.2.2-x86_64-pc-windows-msvc.zip",
        "10748f832568b8f918b1b316e48d819139ff9aaaccb190a77abf5aca5cbebff0",
    ),
    ("v0.2.2", "windows", "aarch64"): (
        "studiofs-0.2.2-aarch64-pc-windows-msvc.zip",
        "977e9189044b882867fd4ce6ad2946ccd60ae4661442374161986b8cb79d6b9e",
    ),
    ("v0.2.2", "linux", "x86_64"): (
        "studiofs-0.2.2-x86_64-unknown-linux-gnu.tar.gz",
        "6d0e85842c46a6812773b27df7a212cd0bb90a77af95a14b4eec6efe4e77673b",
    ),
    ("v0.2.2", "linux", "aarch64"): (
        "studiofs-0.2.2-aarch64-unknown-linux-gnu.tar.gz",
        "563614fb17b9a18f62ba14203c132b61b466148b709cc3e35ef8f1db8e602f14",
    ),
    ("v0.2.2", "macos", "aarch64"): (
        "studiofs-0.2.2-aarch64-apple-darwin.tar.gz",
        "76ad12836ad1fd382bb2821445bb24be3d8a7e57e65928619a8a538338a500e6",
    ),
}


def sha256_file(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        for chunk in iter(lambda: fh.read(65536), b""):
            h.update(chunk)
    return h.hexdigest()


def studiofs_exe_name() -> str:
    return "studiofs.exe" if sys.platform == "win32" else "studiofs"


def host_key() -> tuple[str, str]:
    os_name = {"win32": "windows", "darwin": "macos"}.get(sys.platform, sys.platform)
    machine = platform.machine().lower()
    cpu = {"amd64": "x86_64", "x64": "x86_64", "arm64": "aarch64"}.get(machine, machine)
    return os_name, cpu


def read_archive_member(archive: Path, basename: str) -> bytes:
    if archive.suffix == ".zip":
        with zipfile.ZipFile(archive) as zf:
            matches = [name for name in zf.namelist() if Path(name).name == basename]
            if len(matches) == 1:
                return zf.read(matches[0])
    else:
        with tarfile.open(archive, "r:gz") as tf:
            matches = [m for m in tf.getmembers() if m.isfile() and Path(m.name).name == basename]
            if len(matches) == 1:
                return tf.extractfile(matches[0]).read()
    raise ValueError(f"expected one {basename} inside {archive}, found {len(matches)}")


# Back-off before each retry of a GitHub download; absorbs transient 5xx responses.
DOWNLOAD_RETRY_DELAYS_SECONDS = (5, 20)


def download_release_asset(repo: Path, tag: str, name: str, work_dir: Path) -> None:
    command = ["gh", "release", "download", tag, "--pattern", name, "--dir", str(work_dir), "--clobber"]
    for delay in (*DOWNLOAD_RETRY_DELAYS_SECONDS, None):
        try:
            subprocess.run(command, cwd=repo, check=True)
            return
        except subprocess.CalledProcessError:
            if delay is None:
                raise
            print(f"note: downloading {name} from {tag} failed; retrying in {delay}s", file=sys.stderr)
            time.sleep(delay)


def ensure_published_binary(repo: Path, tag: str, explicit: str | None, skip: bool) -> Path | None:
    """Return a SHA-256-verified published `studiofs` for this host, downloading it once.

    Returns None when skipped or when the release has no asset for this host.
    """
    if skip:
        return None
    if explicit:
        path = Path(explicit)
        if not path.is_file():
            raise FileNotFoundError(f"{tag} binary not found: {path}")
        return path

    asset = PUBLISHED_ASSETS.get((tag, *host_key()))
    if asset is None:
        print(f"note: {tag} publishes no binary for {host_key()}; its cells are skipped", file=sys.stderr)
        return None
    name, expected = asset

    work_dir = repo / "target" / "sfs-1002-published" / tag
    work_dir.mkdir(parents=True, exist_ok=True)
    archive = work_dir / name
    # A cached archive can be partial: gh writes the destination in place.
    if not archive.is_file() or sha256_file(archive) != expected:
        download_release_asset(repo, tag, name, work_dir)
    actual = sha256_file(archive)
    if actual != expected:
        raise ValueError(f"{name} SHA-256 mismatch: expected {expected}, got {actual}")

    exe = studiofs_exe_name()
    verified = read_archive_member(archive, exe)
    cached = work_dir / "bin" / exe
    if not cached.is_file() or sha256_file(cached) != hashlib.sha256(verified).hexdigest():
        cached.parent.mkdir(parents=True, exist_ok=True)
        cached.write_bytes(verified)
    cached.chmod(0o755)
    return cached


def libfuse3_soname_shim(binary: Path, shim_dir: Path) -> Path | None:
    """Return `shim_dir` aliasing `libfuse3.so.3` to the host's `libfuse3.so.4`, if `binary` needs it.

    Published v0.2.x Linux binaries link `libfuse3.so.3`; distributions with libfuse
    3.17+ (Ubuntu 26.04) ship only `libfuse3.so.4`, which still exports the `FUSE_3.x`
    symbol versions those binaries import. Returns None when no alias is needed or it
    does not make the binary start.
    """
    if not sys.platform.startswith("linux"):
        return None
    binary = binary.resolve()
    try:
        ldd = subprocess.run(["ldd", str(binary)], capture_output=True, text=True).stdout
        if "libfuse3.so.3 => not found" not in ldd:
            return None
        cache = subprocess.run(["ldconfig", "-p"], capture_output=True, text=True).stdout
    except FileNotFoundError as error:
        print(f"note: cannot inspect {binary} libraries: {error}", file=sys.stderr)
        return None
    # Multiarch hosts list one entry per ABI; keep the first that makes the binary start.
    host_libs = [
        line.split("=>")[-1].strip() for line in cache.splitlines() if line.strip().startswith("libfuse3.so.4 ")
    ]
    shim_dir.mkdir(parents=True, exist_ok=True)
    alias = shim_dir / "libfuse3.so.3"
    probe_env = {**os.environ, "LD_LIBRARY_PATH": str(shim_dir)}
    for host_lib in host_libs:
        alias.unlink(missing_ok=True)
        alias.symlink_to(host_lib)
        if subprocess.run([str(binary), "--version"], env=probe_env, capture_output=True).returncode == 0:
            print(f"note: {binary} runs with libfuse3.so.3 aliased to {host_lib}", file=sys.stderr)
            return shim_dir
    alias.unlink(missing_ok=True)
    return None


PRODUCTION_REDB_CRATES = ("studiofs-cache", "studiofs-meta")


def locked_redb(lock_text: str) -> str:
    """Return the one redb version every production crate locks in `lock_text`.

    Cargo.lock does not mark dev-dependencies, so each crate must lock exactly
    one redb; use `workspace_redb` for a checkout with dev-only redb pins.
    """
    import tomllib

    packages = tomllib.loads(lock_text)["package"]
    versions = [package["version"] for package in packages if package["name"] == "redb"]
    resolved = set()
    for crate in PRODUCTION_REDB_CRATES:
        package = next(package for package in packages if package["name"] == crate)
        deps = [dep for dep in package.get("dependencies", []) if dep.split()[0] == "redb"]
        if len(deps) != 1:
            raise ValueError(f"{crate} locks {len(deps)} redb versions; resolve it with cargo metadata")
        dep, = deps
        if dep == "redb":
            version, = versions
        else:
            version = dep.split()[1]
            if version not in versions:
                raise ValueError(f"missing locked package for {dep}")
        resolved.add(version)
    if len(resolved) != 1:
        raise ValueError(f"production crates lock different redb versions: {sorted(resolved)}")
    return resolved.pop()


def workspace_redb(metadata: dict) -> str:
    """Return the one redb version all workspace members resolve as a non-dev dependency."""
    packages = {package["id"]: package for package in metadata["packages"]}
    members = set(metadata["workspace_members"])
    dependents: dict[str, set[str]] = {}
    for node in metadata["resolve"]["nodes"]:
        if node["id"] not in members:
            continue
        for dep in node["deps"]:
            package = packages[dep["pkg"]]
            if package["name"] == "redb" and any(kind["kind"] != "dev" for kind in dep["dep_kinds"]):
                dependents.setdefault(package["version"], set()).add(packages[node["id"]]["name"])
    covered = set().union(*dependents.values())
    missing = sorted(set(PRODUCTION_REDB_CRATES) - covered)
    if missing or len(dependents) != 1:
        raise ValueError(
            f"expected one non-dev redb version covering {', '.join(PRODUCTION_REDB_CRATES)}; "
            f"resolved {{{', '.join(f'{v}: {sorted(c)}' for v, c in sorted(dependents.items()))}}}"
            + (f", missing {missing}" if missing else "")
        )
    version, = dependents
    return version


def redb_028(commit: str, lock_hash: str) -> str:
    # Both production crates inherit redb 5. The second meta dependency is dev-only.
    if (commit, lock_hash) != (
        "b4e2327c12dae232e92c3f31b35f7f37701fe451",
        "f5649770d3e89e38c8062ab58892d90239736591ddf61f47ee67821227c51fbb",
    ):
        raise ValueError("unexpected 0.2.8 producer or lock")
    return "5.0.0"


def requires_rolling_matrix(release: str) -> bool:
    match = re.fullmatch(r"0\.([23])\.(0|[1-9][0-9]*)", release)
    if not match or (match[1] == "2" and int(match[2]) < 6):
        raise ValueError(f"FAIL: unsupported candidate release {release}")
    return match[1] == "3"


def mixed_pair_inputs(repo: Path, tag: str = V025_TAG) -> tuple[Path, dict]:
    import tomllib

    with (repo / "Cargo.toml").open("rb") as manifest:
        candidate_release = tomllib.load(manifest)["workspace"]["package"]["version"]
    rolling = requires_rolling_matrix(candidate_release)
    baseline = ensure_published_binary(repo, tag, None, False)
    if baseline is None:
        raise ValueError(f"the required {tag} release asset is unavailable for {host_key()}")
    candidate = repo / "target" / "debug" / studiofs_exe_name()
    if tag == V025_TAG:
        command = (["cargo", "build", "-p", "studiofs", "--bin", "studiofs", "--locked",
                    "--target-dir", str(repo / "target")] if not rolling else
                   [sys.executable, str(repo / "tools/test_successor/build.py"), "--require-complete"])
        subprocess.run(command, cwd=repo, check=True)

    def git(*args: str) -> bytes:
        return subprocess.check_output(["git", *args], cwd=repo)

    asset, archive_sha = PUBLISHED_ASSETS[(tag, *host_key())]
    baseline_commit = git("rev-parse", tag + "^{commit}").decode().strip()
    baseline_lock = git("show", tag + ":Cargo.lock")
    baseline_sha = sha256_file(baseline)
    build_info = json.loads(read_archive_member(baseline.parent.parent / asset, "BUILD-INFO.json"))
    if (build_info["source_commit"], build_info["cargo_lock_sha256"], build_info["binary_sha256"]) != (
        baseline_commit, hashlib.sha256(baseline_lock).hexdigest(), baseline_sha
    ):
        raise ValueError("published release binary, tag and Cargo.lock disagree with BUILD-INFO.json")
    candidate_redb = workspace_redb(json.loads(subprocess.check_output(
        ["cargo", "metadata", "--locked", "--format-version", "1"], cwd=repo
    )))
    if not candidate_redb.startswith("5."):
        raise ValueError(f"workspace {candidate_release} crates resolve redb {candidate_redb}, expected 5.x")
    provenance = {
        "candidate_path": str(candidate),
        "candidate_release": candidate_release,
        "candidate_sha256": sha256_file(candidate),
        "candidate_commit": git("rev-parse", "HEAD").decode().strip(),
        "candidate_dirty": bool(git("status", "--porcelain").strip()),
        "candidate_redb": candidate_redb,
        "baseline_sha256": baseline_sha,
        "baseline_tag": tag,
        "baseline_commit": baseline_commit,
        "baseline_archive": asset,
        "baseline_archive_sha256": archive_sha,
        "baseline_redb": (locked_redb(baseline_lock.decode()) if tag == V025_TAG else
                          redb_028(baseline_commit, hashlib.sha256(baseline_lock).hexdigest())),
    }
    return baseline, provenance


def main() -> int:
    parser = argparse.ArgumentParser(
        description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter
    )
    parser.add_argument("--run-id", default="release-compat-matrix")
    parser.add_argument("--root", default="target/e2e-runs")
    parser.add_argument("--platform", default="auto")
    parser.add_argument("--retain", default="always")
    parser.add_argument("--port-range", default=None)
    parser.add_argument("--timeout", default=None)
    parser.add_argument("--v024-bin", default=None)
    parser.add_argument(
        "--v022-bin",
        default=None,
        help="verified native v0.2.2 binary for format-5 adoption; used only with --crash-rollback, downloaded when omitted",
    )
    parser.add_argument(
        "--skip-v022", action="store_true", help="with --crash-rollback, leave the v0.2.2 cell out"
    )
    parser.add_argument("--skip-v024", action="store_true")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument(
        "--crash-rollback", action="store_true", help="enable crash and rollback fault injection"
    )
    parser.add_argument(
        "--mixed-baseline-workspace", "--mixed-025-026", action="store_true",
        help="run published 0.2.5 and, for 0.3.x, 0.2.8 against the workspace (requires Python 3.11+)",
    )
    args = parser.parse_args()
    if args.mixed_baseline_workspace and any((args.crash_rollback, args.v024_bin, args.v022_bin, args.skip_v024, args.skip_v022)):
        parser.error("--mixed-baseline-workspace runs independently of the synthetic and legacy cells")
    if args.mixed_baseline_workspace and args.skip_build:
        parser.error("--mixed-baseline-workspace builds the candidate from the current locked workspace")

    repo = Path(__file__).resolve().parents[2]
    manifest_path = repo / "target" / "test-successor" / "manifest.json"

    env = os.environ.copy()
    env.pop(MIXED_RELEASE_INPUTS_ENV, None)
    published_binaries = []
    if args.mixed_baseline_workspace:
        baseline_bin, provenance = mixed_pair_inputs(repo)
        if provenance["candidate_dirty"]:
            raise ValueError("FAIL: mixed releases require a clean commit")
        env[MIXED_RELEASE_INPUTS_ENV] = json.dumps(provenance)
        published_binaries.append(baseline_bin)
    else:
        if not args.skip_build:
            subprocess.run(
                [sys.executable, str(repo / "tools" / "test_successor" / "build.py"), "--require-complete"],
                cwd=repo,
                check=True,
            )
        if not manifest_path.is_file():
            print(f"missing test-successor manifest: {manifest_path}", file=sys.stderr)
            return 1
        manifest = json.loads(manifest_path.read_text(encoding="utf-8"))
        if manifest.get("verified") is not True:
            print("test-successor manifest is not verified", file=sys.stderr)
            return 1
        baseline_bin = repo / manifest["baseline_binary"]
        env["STUDIOFS_E2E_SUCCESSOR_MANIFEST"] = str(manifest_path)
        env["STUDIOFS_E2E_SUCCESSOR_BIN"] = str(repo / manifest["binary"])
        v024_bin = ensure_published_binary(repo, V024_TAG, args.v024_bin, args.skip_v024)
        if v024_bin is not None:
            env["STUDIOFS_E2E_V024_BIN"] = str(v024_bin)
            env["STUDIOFS_E2E_REQUIRE_V024"] = "1"
            published_binaries.append(v024_bin)
        if args.crash_rollback:
            env["STUDIOFS_E2E_CRASH_ROLLBACK"] = "1"
            v022_bin = ensure_published_binary(repo, V022_TAG, args.v022_bin, args.skip_v022)
            if v022_bin is not None:
                env["STUDIOFS_E2E_V022_BIN"] = str(v022_bin.resolve(strict=True))
                published_binaries.append(v022_bin)

    if not args.skip_build:
        subprocess.run(
            ["cargo", "build", "-p", "studiofs-e2e", "--locked", "--target-dir", str(repo / "target")],
            cwd=repo,
            check=True,
        )

    e2e_exe = repo / "target" / "debug" / ("studiofs-e2e.exe" if sys.platform == "win32" else "studiofs-e2e")
    cmd = [
        str(e2e_exe),
        "run",
        "mounted-forward-compat-matrix",
        "--studiofs-bin",
        str(baseline_bin),
        "--root",
        args.root,
        "--run-id",
        args.run_id,
        "--platform",
        args.platform,
        "--infra",
        "compose",
        "--retain",
        args.retain,
    ]
    if args.port_range:
        cmd.extend(["--port-range", args.port_range])
    if args.timeout:
        cmd.extend(["--timeout", args.timeout])

    # The runner's client processes inherit this; current binaries link libfuse3.so.4 and ignore it.
    # Kept under target/ so an explicit --v024-bin/--v022-bin never gets a library written beside it.
    shim_dir = repo / "target" / "sfs-1002-published" / "lib"
    # A list, not a generator: any() would stop at the first shimmed binary, and
    # every published binary must be probed so the shim covers all of them.
    if any([libfuse3_soname_shim(binary, shim_dir) for binary in published_binaries]):
        env["LD_LIBRARY_PATH"] = os.pathsep.join([str(shim_dir), *filter(None, [env.get("LD_LIBRARY_PATH")])])

    proc = subprocess.run(cmd, cwd=repo, env=env)
    artifact = (
        repo
        / args.root
        / args.run_id
        / "artifacts"
        / "scenarios"
        / "mounted-forward-compat-matrix"
        / "forward-compat-matrix.json"
    )
    if artifact.is_file():
        print(f"matrix artifact: {artifact}")
    if args.mixed_baseline_workspace and proc.returncode:
        print("FAIL: 0.2.5 mixed-release matrix", file=sys.stderr)
    if not args.mixed_baseline_workspace or proc.returncode:
        return proc.returncode

    def require_report(run_id, count):
        directory = repo / args.root / run_id / "artifacts/scenarios/mounted-forward-compat-matrix"
        report = json.loads((directory / artifact.name).read_bytes())
        if (report["passed"] is not True or report["source_commit"] != provenance["candidate_commit"]
                or report["summary"] != dict(total_cells=count, passed=count, failed=0, skipped=0)
                or not (directory / "mixed-release-final-tree.json").is_file()):
            raise ValueError(f"FAIL: incomplete matrix {run_id}")

    require_report(args.run_id, 4)
    if requires_rolling_matrix(provenance["candidate_release"]):
        baseline, inputs = mixed_pair_inputs(repo, "v0.2.8")
        manifest = json.loads(manifest_path.read_bytes())
        successor = repo / manifest["binary"]
        if (manifest["verified"] is not True or manifest["source_dirty"] is not False or
                provenance["candidate_sha256"] != inputs["candidate_sha256"] or
                provenance["candidate_commit"] != inputs["candidate_commit"] or
                manifest["source_commit"] != inputs["candidate_commit"] or
                manifest["baseline_binary_sha256"] != inputs["candidate_sha256"] or
                manifest["binary_sha256"] != sha256_file(successor)):
            raise ValueError("FAIL: successor provenance mismatch")
        env[MIXED_RELEASE_INPUTS_ENV] = json.dumps(inputs)
        env["STUDIOFS_E2E_SUCCESSOR_MANIFEST"] = str(manifest_path)
        env["STUDIOFS_E2E_SUCCESSOR_BIN"] = str(successor)
        if libfuse3_soname_shim(baseline, shim_dir):
            env["LD_LIBRARY_PATH"] = os.pathsep.join(filter(None, [str(shim_dir), env.get("LD_LIBRARY_PATH")]))
        prefix = args.run_id + "-028"
        cmd[1:5] = ["backend-matrix", "--scenario", cmd[2], "--studiofs-bin", str(baseline)]
        index = cmd.index("--run-id")
        cmd[index:index+2] = ["--run-id-prefix", prefix]
        result = subprocess.run(cmd, cwd=repo, env=env)
        summary_path = repo / args.root / f"{prefix}-backend-matrix.json"
        if result.returncode or not summary_path.is_file():
            print("FAIL: cross-release backend matrix did not complete", file=sys.stderr)
            return result.returncode or 1
        summary = json.loads(summary_path.read_bytes())
        if summary["status"] != "passed" or [
            row["backend"] for row in summary["backends"] if row["status"] == "passed" and row["executed"] == 1
        ] != ["postgres", "valkey"]:
            print("FAIL: cross-release backend matrix", file=sys.stderr)
            return 1
        require_report(prefix + "-postgres", 4)
        require_report(prefix + "-valkey", 3)
    print("PASS: mixed releases")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
