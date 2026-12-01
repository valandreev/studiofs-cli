"""SFS-1144/1145/1146: mounted WinFSP, Linux FUSE or macFUSE `studiofs bench`, v0.2.5 against the 0.2.6 candidate.

Usage (Windows, Linux or macOS, repository root, `.env` present), after an upgrade run has copied both binaries:

    py -3 tools/release/sfs1144_mounted_bench.py bench --bin-dir target/sfs-1144/upgrade/r5/bin
    python3 tools/release/sfs1144_mounted_bench.py bench --bin-dir target/sfs-1145/upgrade/r1/bin

Three trials per binary in alternating order (0.2.5, 0.2.6 / 0.2.6, 0.2.5 / 0.2.5, 0.2.6). Each trial
inits a new volume in the `.env` RustFS bucket and PostgreSQL (schema `sfs1144_<run-id>`, dropped at
the end) with a fresh client root and `--cache-dir`, then mounts, benches, unmounts and destroys it
with the binary under test. Prerequisites, credential overrides and log redaction are those of
`sfs1144_windows_cache_upgrade.py`, including S3 keys and DSN in `init` argv. Exits 1 if any `destroy`
fails. Reports: target/sfs-1144/upgrade/<run-id>/<ver>-<trial>/bench.json (Linux: target/sfs-1145/..., macOS: target/sfs-1146/...).
"""

import argparse
import importlib.util
import sys
from pathlib import Path

spec = importlib.util.spec_from_file_location("upgrade", Path(__file__).with_name("sfs1144_windows_cache_upgrade.py"))
u = importlib.util.module_from_spec(spec)
spec.loader.exec_module(u)


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("run_id", type=u.run_id_arg)
    parser.add_argument("--bin-dir", required=True, type=Path,
                        help="directory holding studiofs-0.2.5[.exe] and studiofs-0.2.6[.exe] from an upgrade run")
    args = parser.parse_args()
    if sys.platform != "win32" and not u.POSIX:
        sys.exit("this driver mounts WinFSP drive letters or Linux FUSE and macFUSE directories only")
    bins = {"old": args.bin_dir / f"studiofs-0.2.5{u.EXE}", "new": args.bin_dir / f"studiofs-0.2.6{u.EXE}"}
    run = u.Run(args.run_id, bins)
    env = run.env
    run.psql(f'CREATE SCHEMA "{run.schema}"')
    try:
        for i, order in enumerate([("old", "new"), ("new", "old"), ("old", "new")], 1):
            for ver in order:
                label = f"{ver}-{i}"
                vol = f"{u.TAG}-{args.run_id}-{label}"
                c = u.Client(run, label, u.mount_point(run, "B:", vol))
                try:
                    c.cli(ver, ["init", vol, "--endpoint", env["STUDIOFS_S3_ENDPOINT"], "--bucket",
                                env["STUDIOFS_S3_BUCKET"], "--access-key", env["STUDIOFS_S3_ACCESS_KEY"],
                                "--secret-key", env["STUDIOFS_S3_SECRET_KEY"], "--meta", run.dsn], "init")
                    c.mount(ver, vol)
                    c.cli(ver, ["bench", str(u.mount_root(c.drive)), "--report", str(c.dir / "bench.json")], "bench",
                          timeout=3600)
                    run.say(f"{label}: bench done")
                    c.umount(ver)
                finally:
                    if c.stop_quietly():
                        code, _ = c.cli(ver, ["destroy", vol], "destroy", expect_ok=False, stdin=f"y\n{vol}\n")
                        run.check(f"{label}: destroy {vol} exits 0", code == 0, f"exit={code}", fatal=False)
                    else:
                        run.check(f"{label}: destroy {vol} skipped: mount process still alive after cleanup",
                                  False, fatal=False)
    finally:
        run.psql(f'DROP SCHEMA "{run.schema}" CASCADE')
        run.log.close()
    return 1 if any(not r["ok"] for r in run.results) else 0


if __name__ == "__main__":
    sys.exit(main())
