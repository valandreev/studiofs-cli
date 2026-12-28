#!/usr/bin/env python3
"""Run the supported-release forward-compatibility mounted E2E matrix.

Standalone synthetic mode:
1. Builds and verifies the workspace and compiled `test-successor` binaries
   via `tools/test_successor/build.py --require-complete`.
2. Builds `studiofs-e2e`.
3. Optionally add historical v0.2.4 and (with --crash-rollback) v0.2.2
   cells via --include-legacy (verified gh downloads) or explicit binary paths.
4. Runs `studiofs-e2e run mounted-forward-compat-matrix --infra compose` and
   prints the path to the published `forward-compat-matrix.json` artifact.

For 0.3 patch candidates, --release-forward and --mixed-baseline-workspace
upgrade published 0.3.0 and the preceding patch on PostgreSQL and Valkey.
--historical-028 selects only the optional 0.2.8 migration. These modes
require Python 3.11+ and local Git tags. Only historical downloads need gh.
"""

from __future__ import annotations

import argparse
import hashlib
import http.client
import json
import os
import platform
import re
import subprocess
import sys
import tarfile
import time
import urllib.error
import urllib.parse
import urllib.request
import zipfile
from pathlib import Path

V025_TAG = "v0.2.5"
V024_TAG = "v0.2.4"
V022_TAG = "v0.2.2"
# JSON provenance for one published release and workspace pair.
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


class GitHubRedirect(urllib.request.HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        target = urllib.parse.urlsplit(newurl)
        if target.scheme != "https" or target.hostname not in {
            "github.com", "release-assets.githubusercontent.com", "objects.githubusercontent.com",
        }:
            raise ValueError("unexpected GitHub release redirect")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def public_release(tag: str, name: str | None = None) -> bytes:
    project = "valandreev/studiofs-cli"
    url = (f"https://github.com/{project}/releases/download/{tag}/{name}" if name else
           f"https://api.github.com/repos/{project}/releases/tags/{tag}")
    opener = urllib.request.build_opener(GitHubRedirect())
    for delay in (*DOWNLOAD_RETRY_DELAYS_SECONDS, None):
        try:
            with opener.open(url, timeout=60) as response:
                return response.read()
        except (OSError, http.client.HTTPException) as error:
            if delay is None or (isinstance(error, urllib.error.HTTPError) and error.code < 500):
                raise ValueError(f"cannot read public release {tag} {name or 'metadata'}: {error}") from error
            print(f"note: public release {tag} download failed; retrying in {delay}s", file=sys.stderr)
            time.sleep(delay)


def download_release_asset(repo: Path, tag: str, name: str, work_dir: Path) -> None:
    if tag.startswith("v0.3."):
        (work_dir / name).write_bytes(public_release(tag, name))
        return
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


def published_patch_asset(tag: str) -> tuple[str, str]:
    os_name, cpu = host_key()
    suffix = {"linux": "linux-gnu.tar.gz", "macos": "apple-darwin.tar.gz", "windows": "pc-windows.zip"}
    if os_name not in suffix or cpu not in ("x86_64", "aarch64"):
        raise ValueError(f"unsupported host for {tag}: {host_key()}")
    name = f"studiofs-{tag[1:]}-{cpu}-{suffix[os_name]}"
    sidecar = name + ".sha256"
    release = json.loads(public_release(tag))
    if release["tag_name"] != tag or release["draft"] is not False or release["prerelease"] is not False:
        raise ValueError(f"required stable release {tag} is not published")
    if not {name, sidecar} <= {asset["name"] for asset in release["assets"]}:
        raise ValueError(f"required release {tag} lacks {name} or its checksum")
    checksum = public_release(tag, sidecar).decode("ascii").split()
    if len(checksum) != 2 or checksum[1] != name or not re.fullmatch("[0-9a-f]{64}", checksum[0]):
        raise ValueError(f"invalid published SHA-256 for {name}")
    return name, checksum[0]


def ensure_published_binary(
    repo: Path, tag: str, explicit: str | None, skip: bool, *, asset: tuple[str, str] | None = None,
) -> Path | None:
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

    asset = asset or PUBLISHED_ASSETS.get((tag, *host_key()))
    if asset is None:
        print(f"note: {tag} publishes no binary for {host_key()}; its cells are skipped", file=sys.stderr)
        return None
    name, expected = asset

    work_dir = repo / "target" / "sfs-1002-published" / tag
    work_dir.mkdir(parents=True, exist_ok=True)
    archive = work_dir / name
    # A previous partial download must never be used as a verified archive.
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


def locked_redb(lock_text: str, *, patch_release: bool = False) -> str:
    """Return the one redb version every production crate locks in `lock_text`.

    Cargo.lock does not mark dev-dependencies. Only the known 0.3 metadata
    test pin is excluded here. Use `workspace_redb` for the current checkout.
    """
    import tomllib

    packages = tomllib.loads(lock_text)["package"]
    versions = [package["version"] for package in packages if package["name"] == "redb"]
    resolved = set()
    for crate in PRODUCTION_REDB_CRATES:
        package = next(package for package in packages if package["name"] == crate)
        deps = [dep for dep in package.get("dependencies", []) if dep.split()[0] == "redb"]
        # The 0.3 line pins redb 4.4.0 only for studiofs-meta interoperability tests.
        if patch_release and crate == "studiofs-meta" and len(deps) == 2 and "redb 4.4.0" in deps:
            deps.remove("redb 4.4.0")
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


def workspace_release(repo: Path) -> str:
    import tomllib

    with (repo / "Cargo.toml").open("rb") as manifest:
        return tomllib.load(manifest)["workspace"]["package"]["version"]


def forward_tags(release: str, *, mixed: bool = False) -> tuple[str, ...]:
    """Only explicit mixed runs include the historical initial-release pairs."""
    if not requires_rolling_matrix(release):
        return (V025_TAG,) if mixed else ()
    if release == "0.3.0":
        return (V025_TAG, "v0.2.8") if mixed else ()
    patch = int(release.split(".")[2])
    return ("v0.3.0",) if patch == 1 else ("v0.3.0", f"v0.3.{patch - 1}")


def mixed_pair_inputs(repo: Path, tag: str = V025_TAG) -> tuple[Path, dict]:
    candidate_release = workspace_release(repo)
    patch = tag.startswith("v0.3.")
    published = published_patch_asset(tag) if patch else PUBLISHED_ASSETS.get((tag, *host_key()))
    baseline = ensure_published_binary(repo, tag, None, False, asset=published)
    if baseline is None or published is None:
        raise ValueError(f"the required {tag} release asset is unavailable for {host_key()}")
    asset, archive_sha = published
    candidate = repo / "target" / "debug" / studiofs_exe_name()

    def git(*args: str) -> bytes:
        return subprocess.check_output(["git", *args], cwd=repo)

    try:
        baseline_commit = git("rev-parse", f"refs/tags/{tag}^{{commit}}").decode().strip()
        baseline_lock = git("show", baseline_commit + ":Cargo.lock")
    except subprocess.CalledProcessError as error:
        raise ValueError(f"required local Git tag {tag} or its Cargo.lock is missing") from error
    baseline_sha = sha256_file(baseline)
    build_info = json.loads(read_archive_member(baseline.parent.parent / asset, "BUILD-INFO.json"))
    if patch and build_info["version"] != tag[1:]:
        raise ValueError(f"published BUILD-INFO.json version does not match {tag}")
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
        "baseline_redb": (redb_028(baseline_commit, hashlib.sha256(baseline_lock).hexdigest())
                          if tag == "v0.2.8" else locked_redb(baseline_lock.decode(), patch_release=patch)),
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
    parser.add_argument("--include-legacy", action="store_true", help="opt in to historical v0.2.4 and crash v0.2.2 cells")
    parser.add_argument("--v024-bin", default=None)
    parser.add_argument(
        "--v022-bin",
        default=None,
        help="verified native v0.2.2 binary for format-5 adoption; used only with --crash-rollback",
    )
    parser.add_argument(
        "--skip-v022", action="store_true", help="with --crash-rollback, leave the v0.2.2 cell out"
    )
    parser.add_argument("--skip-v024", action="store_true")
    parser.add_argument("--skip-build", action="store_true")
    parser.add_argument(
        "--crash-rollback", action="store_true", help="enable crash and rollback fault injection"
    )
    modes = parser.add_mutually_exclusive_group()
    modes.add_argument("--release-forward", action="store_true", help="run the release gate forward checks")
    modes.add_argument("--historical-028", action="store_true", help="manually upgrade only v0.2.8 to 0.3.x")
    modes.add_argument(
        "--mixed-baseline-workspace", "--mixed-025-026", action="store_true",
        help="build and check published releases against the workspace (requires Python 3.11+)",
    )
    args = parser.parse_args()
    published = args.mixed_baseline_workspace or args.release_forward or args.historical_028
    if published and any((args.include_legacy, args.crash_rollback, args.v024_bin, args.v022_bin,
                          args.skip_v024, args.skip_v022)):
        parser.error("published release mode runs independently of the synthetic and legacy cells")
    if args.mixed_baseline_workspace and args.skip_build:
        parser.error("--mixed-baseline-workspace builds the candidate from the current locked workspace")

    repo = Path(__file__).resolve().parents[2]
    manifest_path = repo / "target" / "test-successor" / "manifest.json"

    env = os.environ.copy()
    for key in (MIXED_RELEASE_INPUTS_ENV, "STUDIOFS_E2E_V024_BIN", "STUDIOFS_E2E_V022_BIN",
                "STUDIOFS_E2E_REQUIRE_V024", "STUDIOFS_E2E_CRASH_ROLLBACK"):
        env.pop(key, None)
    tags = ()
    if published:
        release = workspace_release(repo)
        if args.historical_028:
            if not requires_rolling_matrix(release):
                parser.error("--historical-028 requires a 0.3.x candidate")
            tags = ("v0.2.8",)
        else:
            tags = forward_tags(release, mixed=args.mixed_baseline_workspace)
        if args.release_forward and tags:
            # Keep all backend sandboxes within the gate's per-step cleanup boundary.
            args.root = str(Path(args.root) / args.run_id)

    if not args.skip_build:
        if tags == (V025_TAG,):
            subprocess.run(["cargo", "build", "-p", "studiofs", "--bin", "studiofs", "--locked",
                            "--target-dir", str(repo / "target")], cwd=repo, check=True)
        else:
            subprocess.run(
                [sys.executable, str(repo / "tools" / "test_successor" / "build.py"), "--require-complete"],
                cwd=repo, check=True,
            )
        subprocess.run(
            ["cargo", "build", "-p", "studiofs-e2e", "--locked", "--target-dir", str(repo / "target")],
            cwd=repo, check=True,
        )

    e2e_exe = repo / "target" / "debug" / ("studiofs-e2e.exe" if sys.platform == "win32" else "studiofs-e2e")
    common = ["--root", args.root, "--platform", args.platform, "--infra", "compose", "--retain", args.retain]
    if args.port_range:
        common.extend(["--port-range", args.port_range])
    if args.timeout:
        common.extend(["--timeout", args.timeout])

    shim_dir = repo / "target" / "sfs-1002-published" / "lib"
    scenario = "mounted-forward-compat-matrix"
    root = repo / args.root

    def require_report(run_id: str, count: int, inputs: dict, backend: str) -> None:
        directory = root / run_id / "artifacts/scenarios" / scenario
        report = json.loads((directory / "forward-compat-matrix.json").read_bytes())
        evidence = report["mixed_release"]
        if (report["passed"] is not True or report["source_commit"] != inputs["candidate_commit"]
                or evidence["binaries"] != inputs or evidence["backend"] != backend
                or report["summary"] != dict(total_cells=count, passed=count, failed=0, skipped=0)
                or not (directory / "mixed-release-final-tree.json").is_file()):
            raise ValueError(f"FAIL: incomplete matrix {run_id}")

    # Resolve both required releases against the same clean build before starting Compose.
    pairs = [mixed_pair_inputs(repo, tag) for tag in tags]
    if any(inputs["candidate_dirty"] for _, inputs in pairs):
        raise ValueError("FAIL: mixed releases require a clean commit")
    if any(tag != V025_TAG for tag in tags):
        manifest = json.loads(manifest_path.read_bytes())
        successor = repo / manifest["binary"]
        if (manifest["verified"] is not True or manifest["source_dirty"] is not False or
                manifest["binary_sha256"] != sha256_file(successor) or
                any(manifest["source_commit"] != inputs["candidate_commit"] or
                    manifest["baseline_binary_sha256"] != inputs["candidate_sha256"] or
                    inputs["candidate_release"] != release for _, inputs in pairs)):
            raise ValueError("FAIL: successor provenance mismatch")
        env["STUDIOFS_E2E_SUCCESSOR_MANIFEST"] = str(manifest_path)
        env["STUDIOFS_E2E_SUCCESSOR_BIN"] = str(successor)

    for baseline, inputs in pairs:
        tag = inputs["baseline_tag"]
        pair_env = {**env, MIXED_RELEASE_INPUTS_ENV: json.dumps(inputs)}
        if libfuse3_soname_shim(baseline, shim_dir):
            pair_env["LD_LIBRARY_PATH"] = os.pathsep.join(filter(None, [str(shim_dir), env.get("LD_LIBRARY_PATH")]))
        if tag == V025_TAG:
            cmd = [str(e2e_exe), "run", scenario, "--studiofs-bin", str(baseline), "--run-id", args.run_id]
            result = subprocess.run(cmd + common, cwd=repo, env=pair_env)
            if result.returncode:
                return result.returncode
            require_report(args.run_id, 4, inputs, "postgres")
            continue

        prefix = args.run_id + "-" + tag[1:].replace(".", "")
        cmd = [str(e2e_exe), "backend-matrix", "--scenario", scenario, "--studiofs-bin", str(baseline),
               "--run-id-prefix", prefix]
        result = subprocess.run(cmd + common, cwd=repo, env=pair_env)
        summary_path = root / f"{prefix}-backend-matrix.json"
        if result.returncode or not summary_path.is_file():
            print(f"FAIL: {tag} backend matrix did not complete", file=sys.stderr)
            return result.returncode or 1
        summary = json.loads(summary_path.read_bytes())
        if summary["status"] != "passed" or [
            row["backend"] for row in summary["backends"] if row["status"] == "passed" and row["executed"] == 1
        ] != ["postgres", "valkey"]:
            print(f"FAIL: {tag} backend matrix", file=sys.stderr)
            return 1
        require_report(prefix + "-postgres", 4, inputs, "postgres")
        require_report(prefix + "-valkey", 3, inputs, "valkey")
    if pairs:
        print("PASS: mixed releases", *tags)
        return 0

    published_binaries = []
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
    v024_bin = ensure_published_binary(
        repo, V024_TAG, args.v024_bin, args.skip_v024 or not (args.include_legacy or args.v024_bin)
    )
    if v024_bin is not None:
        env["STUDIOFS_E2E_V024_BIN"] = str(v024_bin)
        env["STUDIOFS_E2E_REQUIRE_V024"] = "1"
        published_binaries.append(v024_bin)
    if args.crash_rollback:
        env["STUDIOFS_E2E_CRASH_ROLLBACK"] = "1"
        v022_bin = ensure_published_binary(
            repo, V022_TAG, args.v022_bin, args.skip_v022 or not (args.include_legacy or args.v022_bin)
        )
        if v022_bin is not None:
            env["STUDIOFS_E2E_V022_BIN"] = str(v022_bin.resolve(strict=True))
            published_binaries.append(v022_bin)

    cmd = [str(e2e_exe), "run", scenario, "--studiofs-bin", str(baseline_bin), "--run-id", args.run_id, *common]
    # A list, not a generator: any() would stop at the first shimmed binary, and
    # every published binary must be probed so the shim covers all of them.
    if any([libfuse3_soname_shim(binary, shim_dir) for binary in published_binaries]):
        env["LD_LIBRARY_PATH"] = os.pathsep.join([str(shim_dir), *filter(None, [env.get("LD_LIBRARY_PATH")])])

    proc = subprocess.run(cmd, cwd=repo, env=env)
    artifact = root / args.run_id / "artifacts/scenarios" / scenario / "forward-compat-matrix.json"
    if artifact.is_file():
        print(f"matrix artifact: {artifact}")
    return proc.returncode


if __name__ == "__main__":
    raise SystemExit(main())
