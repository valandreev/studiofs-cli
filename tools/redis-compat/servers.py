"""Pinned server matrix for the SFS-1040 / SFS-1166 Redis-compatible feasibility spikes.

Images are pinned by tag *and* digest so a rerun tests byte-identical server
builds. The digests below were resolved on 2026-12-06 (linux/arm64 index
entries from Docker Hub). Bump a tag only together with its digest and a fresh
evidence run recorded in docs/architecture/redis-compatible-backend-feasibility.md.

Garnet 2.2.14 is pinned to its multi-arch index digest. EloqKV 1.3.8 is built
locally from ``docker/eloqkv.Dockerfile`` over the official release tarball,
because the Docker Hub 1.3.2-1.3.6 images fail at startup; the harness builds
the image when it is missing.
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
    supports_streams: bool = True
    supports_functions: bool = True
    supports_waitaof: bool = True
    supports_acl: bool = True
    supports_lua_time: bool = True
    supports_acid_tx: bool = False
    # Opt-in only: applying these makes the server demand AUTH, which breaks the unauthenticated smoke connection.
    acl_extra_args: tuple[str, ...] = ()
    dockerfile: str | None = None  # repo-relative; built locally when the image is missing
    build_context: str | None = None  # repo-relative docker build context
    platform: str | None = None  # optional Docker --platform pin (e.g. "linux/amd64" for x86_64-only tarballs)
    supports_time: bool = True  # bare TIME command; Lavik 0.3.2 lacks it
    security_opt: tuple[str, ...] = ()  # extra `docker run --security-opt` values; Lavik needs seccomp=unconfined for io_uring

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
    supports_waitaof=False,
    supports_acl=False,  # uses NAMESPACE ADD / AUTH instead of Redis ACL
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

GARNET = ServerSpec(
    name="garnet",
    family="garnet",
    image="ghcr.io/microsoft/garnet:2.2.14@sha256:9ea4c7f379e0366e5647c94ddbe17710d3aba434a92d974658dd90e4a3efc4ed",
    port=6379,
    data_dir="/data",
    entrypoint="/app/GarnetServer",
    base_args=("--bind", "0.0.0.0", "--port", "6379", "--recover"),
    profiles={
        "aof-wait-tx": (
            "--aof", "--aof-commit-wait", "--aof-commit-freq", "0",
            "--checkpointdir", "/data", "--lua", "--lua-transaction-mode",
        ),
        "aof-wait-notx": (
            "--aof", "--aof-commit-wait", "--aof-commit-freq", "0",
            "--checkpointdir", "/data", "--lua",
        ),
        "aof-async-tx": (
            "--aof", "--aof-commit-freq", "1000",
            "--checkpointdir", "/data", "--lua", "--lua-transaction-mode",
        ),
        "aof-wait-tier": (
            "--aof", "--aof-commit-wait", "--aof-commit-freq", "0",
            "--storage-tier", "--logdir", "/data/log", "--checkpointdir", "/data/ckpt",
            "-m", "256m", "-i", "64m", "--aof-memory", "64m", "--lua", "--lua-transaction-mode",
        ),
    },
    supports_streams=False,
    supports_functions=False,
    supports_waitaof=False,
    supports_acl=True,
    supports_lua_time=True,
    supports_acid_tx=False,
    acl_extra_args=("--auth", "ACL"),
)

ELOQKV = ServerSpec(
    name="eloqkv",
    family="eloqkv",
    image="sfs1166-eloqkv:1.3.8-ubuntu24-amd64",
    port=6379,
    data_dir="/data",
    entrypoint="/usr/local/bin/eloqkv-entrypoint.sh",
    base_args=(),
    profiles={
        "wal": ("--enable_wal=true", "--enable_io_uring=false", "--core_number=2", "--node_memory_limit_mb=512"),
        "nowal": ("--enable_wal=false", "--enable_io_uring=false", "--core_number=2", "--node_memory_limit_mb=512"),
        "wal-lowram": ("--enable_wal=true", "--enable_io_uring=false", "--core_number=2", "--node_memory_limit_mb=384"),
        "wal-2g": ("--enable_wal=true", "--enable_io_uring=false", "--core_number=2", "--node_memory_limit_mb=1200"),
    },
    supports_streams=False,
    supports_functions=False,
    supports_waitaof=False,
    supports_acl=False,
    supports_lua_time=False,
    supports_acid_tx=True,
    dockerfile="tools/redis-compat/docker/eloqkv.Dockerfile",
    build_context="tools/redis-compat/docker",
    platform="linux/amd64",
)

LAVIK = ServerSpec(
    name="lavik",
    family="lavik",
    image="sfs1166-lavik:0.3.2-ubuntu24-amd64",
    port=6379,
    data_dir="/data",
    entrypoint="/usr/local/bin/lavik-entrypoint.sh",
    base_args=(),
    profiles={
        "direct": ("--data-size-mb=1024", "--threads=2", "--record-crc", "--flush-max-ms=1"),
        "direct-default": ("--data-size-mb=1024", "--threads=2"),
        "direct-lowram": ("--data-size-mb=3072", "--threads=2", "--max-memory=384mb", "--record-crc", "--flush-max-ms=1"),
        "direct-2g": ("--data-size-mb=3072", "--threads=2", "--max-memory=1500mb", "--record-crc", "--flush-max-ms=1"),
    },
    supports_streams=True,
    supports_functions=True,
    supports_waitaof=False,
    supports_acl=False,
    supports_lua_time=False,
    supports_time=False,
    supports_acid_tx=False,
    security_opt=("seccomp=unconfined",),
    dockerfile="tools/redis-compat/docker/lavik.Dockerfile",
    build_context="tools/redis-compat/docker",
    platform="linux/amd64",
)

ALL_SERVERS: dict[str, ServerSpec] = {s.name: s for s in (KVROCKS, REDIS, VALKEY, GARNET, ELOQKV, LAVIK)}

# Profile used by probes that only need "a durable configuration".
DURABLE_PROFILE = {
    "kvrocks": "sync",
    "redis": "aof-always",
    "valkey": "aof-always",
    "garnet": "aof-wait-tx",
    "eloqkv": "wal",
    "lavik": "direct",
}
