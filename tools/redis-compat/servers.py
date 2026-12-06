"""Pinned server matrix for the SFS-1040 Redis-compatible feasibility spike.

Images are pinned by tag *and* digest so a rerun tests byte-identical server
builds. The digests below were resolved on 2026-12-06 (linux/arm64 index
entries from Docker Hub). Bump a tag only together with its digest and a fresh
evidence run recorded in docs/architecture/redis-compatible-backend-feasibility.md.
"""

from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class ServerSpec:
    name: str
    family: str  # "kvrocks" | "redis" | "valkey"
    image: str  # tag@digest
    port: int
    data_dir: str
    entrypoint: str
    base_args: tuple[str, ...]
    profiles: dict[str, tuple[str, ...]] = field(default_factory=dict)

    @property
    def tag(self) -> str:
        return self.image.split("@", 1)[0]


KVROCKS = ServerSpec(
    name="kvrocks",
    family="kvrocks",
    image="apache/kvrocks:2.12.1@sha256:90ec54027bcad4abc786c70b2b4ec3b9f2ac0d8a5879907738707c7330ddc89c",
    port=6666,
    # The named volume is mounted over the image's kvrocks-owned directory so
    # Docker seeds it with the right ownership (uid 999) and kvrocks.conf.
    data_dir="/var/lib/kvrocks",
    entrypoint="kvrocks",
    base_args=(
        "-c",
        "/var/lib/kvrocks/kvrocks.conf",
        "--dir",
        "/var/lib/kvrocks",
        "--bind",
        "0.0.0.0",
        "--port",
        "6666",
        "--pidfile",
        "/tmp/kvrocks.pid",
    ),
    profiles={
        # Durable profile: every acknowledged write batch is fsync'ed in the WAL.
        "sync": ("--rocksdb.write_options.sync", "yes"),
        # Default upstream profile: WAL written to the OS but not fsync'ed per write.
        "nosync": ("--rocksdb.write_options.sync", "no"),
        # Low-RAM profile for the 1 GiB VPS minimum (512-700 MiB cgroup).
        "sync-lowram": (
            "--rocksdb.write_options.sync",
            "yes",
            "--workers",
            "2",
            "--rocksdb.block_cache_size",
            "64",
            "--rocksdb.write_buffer_size",
            "16",
            "--rocksdb.max_write_buffer_number",
            "2",
            "--rocksdb.metadata_block_cache_size",
            "32",
            "--rocksdb.subkey_block_cache_size",
            "32",
        ),
    },
)

REDIS = ServerSpec(
    name="redis",
    family="redis",
    image="redis:8.0.3@sha256:be0a135f1955140436b9114da96dd22fbedb874469400b6ef458cc0d42155de0",
    port=6379,
    data_dir="/data",
    entrypoint="redis-server",
    base_args=("--bind", "0.0.0.0", "--protected-mode", "no", "--dir", "/data"),
    profiles={
        "aof-always": ("--appendonly", "yes", "--appendfsync", "always", "--save", ""),
        "aof-everysec": ("--appendonly", "yes", "--appendfsync", "everysec", "--save", ""),
        "volatile": ("--appendonly", "no", "--save", ""),
    },
)

VALKEY = ServerSpec(
    name="valkey",
    family="valkey",
    image="valkey/valkey:8.1.3@sha256:fea8b3e67b15729d4bb70589eb03367bab9ad1ee89c876f54327fc7c6e618571",
    port=6379,
    data_dir="/data",
    entrypoint="valkey-server",
    base_args=("--bind", "0.0.0.0", "--protected-mode", "no", "--dir", "/data"),
    profiles={
        "aof-always": ("--appendonly", "yes", "--appendfsync", "always", "--save", ""),
        "aof-everysec": ("--appendonly", "yes", "--appendfsync", "everysec", "--save", ""),
        "volatile": ("--appendonly", "no", "--save", ""),
    },
)

ALL_SERVERS: dict[str, ServerSpec] = {s.name: s for s in (KVROCKS, REDIS, VALKEY)}

# Profile used by probes that only need "a durable configuration".
DURABLE_PROFILE = {"kvrocks": "sync", "redis": "aof-always", "valkey": "aof-always"}
