"""Prepare a disposable sibling of a test binary or verify a stopped fixture.

Run only in a private, trusted local test directory with no concurrent writers.
No controller, client database, or production paths are needed.
"""
import argparse
import hashlib
from pathlib import Path
import stat
import tempfile


# Independent final oracle from docs/exec-plans/backup-recovery-linux.md.
EXPECTED = {
    "after-checkpoint": None,
    "collision": None,
    "empty": None,
    "reborn": None,
    "media": (67108864, "d0cc658e6c4e0f8f0e85dd3ce51be14e454e118ee39ea1edb6e9e2a065fd94f4"),
    "side": (16, "0585b9e7bc3fa88bb6b33a9791b2ae6382f50e16a42b064e258d3a156bd585c7"),
}


def inspect(path):
    info = path.lstat()
    if stat.S_ISLNK(info.st_mode) or (
        getattr(info, "st_file_attributes", 0) & stat.FILE_ATTRIBUTE_REPARSE_POINT
    ):
        raise ValueError("link or reparse point")
    return info


def prepare(binary):
    if not stat.S_ISREG(inspect(binary).st_mode):
        raise ValueError("expected test executable")
    root = Path(tempfile.mkdtemp(prefix="backup-smoke-", dir=binary.resolve().parent))
    for name in ("client", "mirror output"):
        (root / name).mkdir(mode=0o700)
    return root


def verify(mirror, expected):
    if not stat.S_ISDIR(inspect(mirror).st_mode):
        raise ValueError("expected mirror directory")
    marker = ".studiofs-backup"
    if {item.name for item in mirror.iterdir()} != set(expected) | {marker}:
        raise ValueError("unexpected or missing entries")
    for name, oracle in {**expected, marker: (16, None)}.items():
        item = mirror / name
        info = inspect(item)
        if oracle is None:
            if not stat.S_ISDIR(info.st_mode) or any(item.iterdir()):
                raise ValueError(f"expected empty directory {name}")
            continue
        size, digest = oracle
        if not stat.S_ISREG(info.st_mode) or info.st_nlink != 1 or info.st_size != size:
            raise ValueError(f"unexpected file identity or size {name}")
        if digest:
            with item.open("rb") as stream:
                actual = hashlib.file_digest(stream, "sha256").hexdigest()
            if actual != digest:
                raise ValueError(f"SHA-256 mismatch {name}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--prepare", type=Path, metavar="TEST_BINARY")
    action.add_argument("--verify", type=Path, metavar="STOPPED_MIRROR")
    args = parser.parse_args()
    if args.prepare:
        print(prepare(args.prepare))
    else:
        verify(args.verify, EXPECTED)
        print("Offline tree and SHA-256 match")
