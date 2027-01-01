# Configuration Reference

This page describes the operator surface for the canonical mounted-IO contract
in [local-first-rust-contract.md](./local-first-rust-contract.md).

## Global

```bash
studiofs [--log-level <trace|debug|info|warn|error>] <command> ...
```

StudioFS stores global defaults for mount in the OS-standard config path under:

- macOS: `~/Library/Application Support/studiofs/config.toml`
- Linux: `~/.config/studiofs/config.toml`
- Windows: `%APPDATA%\studiofs\config.toml`

Values in the config file are used by `studiofs mount` when the corresponding
CLI flags are omitted.

Local per-client runtime state lives under the StudioFS client root. By default
that root is `~/.studiofs`. Set `STUDIOFS_CLIENT_ROOT=<path>` to isolate a
client sandbox without changing remote volume identity, PostgreSQL metadata, or
S3 object layout. Relative values are resolved to absolute paths when the client
starts. The root contains local metadata databases, mount records, daemon logs,
investigation artifacts, and the default cache path `<client-root>/meta/<name>/cache`
when neither `--cache-dir` nor persisted `cache_dir` is set.

On Unix, StudioFS requests mode `0700` for new client state directories
and its settings directory, and `0600` for new local metadata databases,
settings files and coordination locks. The process umask can restrict these
modes further. These creation defaults leave existing client roots, custom
cache directories and mount points alone.

Mount records can contain a live diagnostics authentication token. Keep the
client root private and exclude raw mount records from support bundles. The
mount process publishes diagnostics and lifecycle changes by replacing the
record atomically. On Unix it creates the replacement with mode `0600`.

The operator-facing mount surface intentionally stays small. Regular operators
should primarily use:

- `cache_dir`
- `cache_size`
- `read_buffer`
- `readahead`
- `prefetch`

Metadata-cache defaults and most runtime heuristics remain internal.

On macOS, the legacy native macFUSE bridge is the default mount backend.
`STUDIOFS_MOUNT_BACKEND=legacy` and `STUDIOFS_MOUNT_BACKEND=macfuse` select it
explicitly. `STUDIOFS_MOUNT_BACKEND=fskit` fails without fallback because FSKit
is deferred. Unset the variable to use macFUSE.
See [macOS Native Bridge Readiness](./perf/sfs-485-macos-native-bridge-readiness.md)
for legacy validation commands and rollout notes.

Priority for each setting:

1. CLI flag (`--mount-point`, `--cache-dir`, `--cache-size`)
2. Value from `config.toml`
3. Built-in default (`cache-size=100GB`)
4. For `mount-point`, no implicit default is used; `cache-dir` still falls back to `<meta-dir>/cache` when neither CLI nor config provides a value.

For the public runtime IO knobs (`--read-buffer`, `--readahead`, `--prefetch`,
`--upload-limit`, `--download-limit`)
the effective precedence is:

1. CLI flag
2. Transitional `STUDIOFS_*` environment override for the same setting
3. Persisted `studiofs settings` default
4. Built-in VFS default

## Commands

### `init`

Creates local metadata DB and registers volume in PostgreSQL.

```bash
studiofs init <name> \
  --endpoint <s3-endpoint> \
  --bucket <s3-bucket> \
  --access-key <s3-access-key> \
  --secret-key <s3-secret-key> \
  --meta <postgres-server-dsn> \
  [--region <region>] \
  [--trash-days <days>]
```

Important:
- PostgreSQL metadata backend is required.
- StudioFS always uses database `studiofs` and will create it during `init` when permissions allow.
- `init` validates data bucket access (connect/read/write/delete where needed) and PostgreSQL connectivity before creating local metadata.
- `init` no longer performs conditional-write CAS checks (`If-Match` / `If-None-Match`) during initialization.
- The current CLI does not expose a public block-size flag on `init`; newly
  initialized volumes report the canonical 4 MiB block size.
- `--trash-days` sets how many whole days native Move to Trash entries are
  kept; `0` (default) disables trash. Change it later with `studiofs trash-days`.

### Transparent encryption at rest

StudioFS encrypts remote payload objects automatically. Operators do not enable
or configure encryption through `init`, `discover`, `mount`, or `settings`.

The remote object-store boundary receives encrypted `SFEC` objects. The local
payload cache, upload stage, local metadata, PostgreSQL metadata, filenames,
file sizes, process memory, and bridge buffers remain plaintext by design. The
current implementation supports only XChaCha20-Poly1305 and does not provide
AES-256-GCM, RSA wrapping, user passphrases, KMS integration, or legacy
plaintext remote-volume compatibility.

### Transport encryption

StudioFS' transport policy is defined in
[transport-encryption-contract.md](./transport-encryption-contract.md). In
short, S3-compatible endpoints honor the operator-selected `https://` or
`http://` scheme; bare host-port S3 endpoints without a scheme are accepted only
for loopback development/test endpoints. Non-local PostgreSQL DSNs use
TLS-preferred or TLS-required transport unless the operator explicitly sets
`sslmode=disable`; that cleartext operator choice is accepted and logged at info
level. Local loopback PostgreSQL DSNs may also use `sslmode=disable` for
development/test fixtures.

Production example:

```bash
studiofs init projectfs --endpoint https://s3.example.com --bucket studiofs-prod --access-key YOUR_ACCESS_KEY --secret-key YOUR_SECRET_KEY --meta "postgresql://user:pass@db.example.com/studiofs?sslmode=require"
```

Loopback-only development/test example:

```bash
studiofs init projectfs --endpoint http://127.0.0.1:9000 --bucket studiofs-test --access-key studiofs --secret-key studiofs123 --meta "postgres://studiofs:studiofs@127.0.0.1:5432?sslmode=disable"
```

### `upgrade`

Run `studiofs upgrade --check` to check the stable release or `studiofs upgrade` to install it. See [binary updates](releases.md#update-the-installed-binary).

### `mupdate`

Applies pending PostgreSQL schema migrations and adopts a stopped, locally
discovered 0.2.x volume into format 7. Format 5 passes through format 6 in
the same command. Repeat the upgrade for each stopped local cache. If a mount
uses a custom `--cache-dir`, pass that same directory to `mupdate`.
Keep the cache in place if the command is interrupted and rerun it.

```bash
studiofs mupdate <name> --dry-run   # report only; changes nothing
studiofs mupdate <name>
```

Notes:
- Before upgrading, stop every mount and janitor of every volume in the
  PostgreSQL database, back up the database (for example with `pg_dump`) and
  run `studiofs dump` with the version that last opened each volume. Schema
  migrations are database-wide and never move back.
- `--dry-run` lists the recorded schema components, the migrations that would
  run with their phase (`additive`, `backfill` or `contract`), and the local
  and shared volume format. It refuses a database with a newer or unknown
  component, or with a migration history that differs from this binary.
- Each migration commits with its version marker. After a failure, the
  committed migrations stay applied; rerun the same command to resume. A
  second concurrent `mupdate` waits for the schema lock up to two seconds and
  then fails without changes. `init` and `load` apply only additive migrations
  and refuse with "run `studiofs mupdate NAME`" when another kind is pending.
- `--repair-schema` re-applies the idempotent 0.2.5 baseline to restore a
  dropped table or guard trigger. It runs only while no later schema
  migration is recorded; otherwise no command runs DDL against a verified
  schema.
- Unmount the volume and stop its janitors first; `mupdate` refuses an active
  local mount and holds the exclusive local `redb` lock for the whole command.
- It upgrades the shared PostgreSQL schema and volume format, then completes
  the local metadata upgrade. Both steps are retryable: after a timeout or a
  local failure, keep the cache and rerun the same command; do not
  reinitialize or clear it.
- Repeat `mupdate` on every other client cache before remounting it, and use an
  updated janitor: the upgraded `payload_gc` schema fences older janitors.

### `discover`

Attaches another client to an existing PG-backed volume.

```bash
studiofs discover <name> --meta <postgres-server-dsn>
```

Current behavior (checkpoint bootstrap):

- reads one consistent latest remote-visible checkpoint and frozen startup
  target from PostgreSQL,
- creates local `redb` metadata DB for this client,
- stores discovered `FormatInfo` locally,
- imports the checkpoint before bounded, paged, resumable replay of later
  PostgreSQL delta batches,
- keeps the fresh client read-only until the startup target and write authority
  are both available,
- persists the checkpoint replay cursor and fresh-client read-only marker,
- installs the completed local redb database atomically after a durability
  barrier, and
- returns before constructing `PgMetaEngine` or replaying the PostgreSQL event
  log. Runtime convergence begins when the local database is mounted.

`discover` is the bootstrap path for a new client and a manual repair tool. A
normal client restart/reopen should recover pending PG metadata convergence
without requiring `discover`; it serves a valid local view independently of
remote catch-up progress. See
[PostgreSQL Sync Contract](./pg-sync-contract.md) for the lifecycle and
finite-history recovery rules.

### `mount`

One tray icon stands for all mounted volumes; no option is needed. It certifies remote
synchronization only after the accepted work of every mounted volume has been uploaded
and its metadata durably acknowledged. See the
[tray indicator manual](tray.md) for colors, unavailable status and shutdown limits.

```bash
studiofs mount <name> [<mount-point>] \
  [--cache-dir <path>] \
  [--cache-size <e.g. 100GB>] \
  [--read-buffer <e.g. 4GB>] \
  [--readahead <blocks>] \
  [--prefetch <count>] \
  [--upload-limit <Mbps>] \
  [--download-limit <Mbps>] \
  [--principal <name>] \
  [--foreground] \
  [--detach | -d]
```

Notes:
- You can persist defaults with `studiofs settings`.
- If `<mount-point>` is omitted, `studiofs mount` uses the configured default from `settings` on non-Windows platforms.
- Precedence for mount path knobs is: CLI args -> persisted `studiofs settings` values -> built-in defaults.
- Public runtime IO tuning starts from persisted `studiofs settings` values, then applies transitional `STUDIOFS_*` env overrides, and finally applies explicit mount flags before validation.
- Cross-client metadata convergence is handled through bounded PostgreSQL sync
  after local serving readiness; one sync operation targets a frozen remote
  version rather than chasing a moving head.
- `local-ready`, `catching-up`, `target-reached`, and read/write authority are
  separate runtime observations. A fresh discovered client may serve its
  imported local state read-only while catch-up continues.
- Client-side PG batching/sync policy is controlled at mount/runtime via environment variables, not stored in the volume.
- `STUDIOFS_PG_EVENT_LOG_PRUNE_BATCHES` limits complete event-log batch groups
  removed by one background maintenance transaction; it defaults to `64`, and
  nonpositive or invalid values use the default.
- Ordinary local redb commits use `Durability::None`. Each metadata-engine instance supplies its own idle-progress worker with a one-second maximum group-commit interval; explicit sync and clean shutdown execute an immediate barrier.
- If `<mount-point>` does not already end with `<name>`, StudioFS mounts at `<mount-point>/<name>` and creates the directory automatically.
- If neither `--foreground` nor `--detach` is provided, StudioFS mounts in the foreground by default.
- On Windows, `<mount-point>` must be a drive letter (for example `Z:`). Directory mount points are not supported.
- On Windows, StudioFS mounts drive letters through WinFSP Mount Manager syntax (`\\.\X:`). If Mount Manager access is denied, mount fails with an explicit error (run elevated or configure WinFSP `MountUseMountmgrFromFSD=1`).
- On Windows, `studiofs mount` now performs a one-time bootstrap: if `MountUseMountmgrFromFSD=1` is missing, StudioFS requests UAC elevation once to set it automatically. After that, regular mounts can run from non-elevated terminals.
- In non-interactive Windows sessions (for example CI/background services), UAC cannot be confirmed; preconfigure `MountUseMountmgrFromFSD=1` manually before running `studiofs mount`.
- If mount still fails after the registry setup, especially immediately after a WinFSP install or upgrade, refresh the WinFSP runtime state before retrying. Restart the WinFSP service stack or reboot Windows if needed.
- On Windows, WinFSP uses the adaptive metadata-cache policy by default. `STUDIOFS_WINFSP_METADATA_CACHE_POLICY=conservative` is the rollback/benchmark mode; unknown values also fail safe to conservative. Adaptive mounts use `FileInfoTimeout=max` and 60-second directory, volume, security/name, stream, and extended-attribute timeouts. The individual `STUDIOFS_WINFSP_*_TIMEOUT_MS` variables override those defaults. These timeout fields are mount-time settings; coherence health gates new read-only file-cache admission through `Create.Opened.DisableCache`, while unsafe transitions retire known state and enqueue root/inode invalidations. Queue acceptance and native delivery remain observable and bounded, so directory/name cache retirement is not claimed to be instantaneous. Write-capable file handles always disable the WinFSP/Windows file cache. Regular-file cache-manager identity includes the committed content epoch so remote same-inode overwrites do not reuse stale cached file data. On Windows, WinFSP `FlushAndPurgeOnCleanup` is disabled by default so clean read-only handles can survive close/reopen cycles; enable it only for targeted stale-cache regression experiments.
- `STUDIOFS_DAEMON_MOUNT_POINT` is not used for Windows mounts.
- `--detach` starts a background daemon. If the daemon is still running but has
  not reported attachment within 60 seconds, the command exits with an error.
  The mount may still complete. Check the reported PID, mount point and daemon
  log before retrying.
- After attachment, `--detach` waits up to 10 seconds for `live` (write authority
  granted) or `degraded`. If the wait expires, it returns with `status: mounted`.
  A fresh client rejects new files and writes with `EACCES` until startup sync
  reaches `live`. For a writable mount, the command warns when write access
  is still pending.
- `--foreground` and `--detach` are mutually exclusive; providing both returns a CLI argument conflict error.
- `--cache-size` uses the shared size parser and accepts fractional values (for example `1.5GB`); the value must be greater than `0`.
- `--read-buffer` uses the same size parser and is rounded up to MiB units for VFS config.
- Local data-cache backend provisioning is automatic for the per-volume root under `<cache-dir>/<volume-uuid>` and is owned by `studiofs-cache`; the CLI only resolves cache location and budget inputs.
- Internal runtime thresholds (dirty headroom, upload local-I/O slots, transit headroom) are derived automatically from cache budget.
- AIMD fetch/upload windows reset to their initial window after an idle gap by default. Advanced tuning can set `fetch_idle_reset_secs` and `upload_idle_reset_secs` independently; `0` disables idle reset for that traffic class.
- On Windows, macOS, and Linux, StudioFS uses the standard Local-First runtime
  path for every mount. Foreground `flush()` / `close()` confirm local
  acceptance while upload and file-version publication continue
  asynchronously. Linux `create` uses deferred metadata admission; ordinary
  `flush` and final `release` use the volatile/deferred local durability paths,
  while `fsync`/`fdatasync` remain strict local barriers without remote
  publication.
- Linux mounts use the libfuse3 low-level bridge. Current
  `STUDIOFS_FUSE_ASYNC_WRITE`, `STUDIOFS_FUSE_ASYNC_WRITE_DISABLED`, and
  `STUDIOFS_FUSE_ASYNC_DIO` compatibility toggles remain supported; removed
  raw-transport queue/profile tuning is not restored.
- `STUDIOFS_FUSE_ASYNC_DIO` is read once when each Linux mount session is
  created. After trimming whitespace, `1`, `true`, `yes`, and `on` enable it
  case-insensitively; unset, empty, false, and invalid values disable it.
  The session uses the same stored decision for capability negotiation and
  parallel direct writes on file opens. Set the variable before mounting;
  changing it requires a new mount session.
- `STUDIOFS_LINUX_FUSE_CACHE_POLICY=adaptive` is the Linux default. Clean,
  read-only files participate in the kernel page cache when their size does
  not exceed sampled available memory; write-capable, dirty, actively written,
  unknown, or larger-than-memory files use direct I/O. Set `direct` (or a
  retained direct-mode alias) and remount for the operational rollback.
  `kernel` enables kernel caching/writeback capability explicitly. Unset,
  empty, `adaptive`, `auto`, and unknown values select adaptive; unknown values
  also emit a warning. Retained direct aliases are `direct_io`, `dio`, `0`,
  `false`, `no`, and `off`; retained kernel aliases are `cached`,
  `page_cache`, `1`, `true`, `yes`, and `on`.
- `STUDIOFS_LINUX_FUSE_WORKER_THREADS` sets the Linux libfuse callback worker
  limit (positive integer; remount to apply). Unset selects
  `max(16, 2 * available CPUs)`; every value is capped by the kernel background
  queue (`max_background`, default 128) and 128 workers. Invalid values fail
  before mounting. Requires libfuse 3.12+: older system libfuse (Rocky 9.x
  ships 3.10) rejects any explicit value as unsupported and keeps the
  CPU-based default.
- Read access is tracked per handle in core VFS, so sequential media readers keep prefetch/L1 promotion behavior even when another handle on the same inode is doing random seeks.
- `--principal` overrides `STUDIOFS_PRINCIPAL` for this mount process.
- `--profile` enables optional Pyroscope profiling for the mount runtime.
- `--profile=off` disables profiling explicitly, even if `STUDIOFS_PROFILE` is set.
- `STUDIOFS_PROFILE=pyroscope|off` controls the same toggle from the environment.
- `STUDIOFS_PYROSCOPE_URL` or `PYROSCOPE_URL` configures the Pyroscope endpoint for the mount process.
- `STUDIOFS_PYROSCOPE_APP_NAME` or `PYROSCOPE_APPLICATION_NAME` overrides the service name.
- `STUDIOFS_PYROSCOPE_SAMPLE_RATE` or `PYROSCOPE_SAMPLE_RATE` sets the CPU sampling rate in Hz.
- `STUDIOFS_PYROSCOPE_TAGS` or `PYROSCOPE_TAGS` adds comma-separated `key=value` labels.
- Default mount tags include platform, volume name, mount mode, bridge, and `runtime=mount`.
- When no endpoint is configured, StudioFS still writes a gzipped pprof artifact under `<cache-dir>/<uuid>/profiles/`.
- `--endpoint <URL>` overrides the S3 endpoint URL for the current mount session.
  - Use `https://` for TLS or `http://` to explicitly select plain HTTP transport.
  - Plain HTTP is accepted for explicit `http://` endpoint URLs, including non-loopback private-network endpoints such as `http://192.168.1.20:10000`.
  - Bare loopback host-port overrides such as `127.0.0.1:9000` are normalized to `http://127.0.0.1:9000`; non-loopback bare host-port values are rejected unless the operator writes the `http://` scheme explicitly.
  - This override only applies to the current process and is NOT saved to the configuration file.
  - When the endpoint is an IP address, StudioFS automatically uses path-style addressing (required for IP-based S3-compatible services like MinIO).

Windows one-time registry setup (manual alternative):

Set `MountUseMountmgrFromFSD=1` manually (run in elevated PowerShell):

```powershell
$paths = @(
  'HKLM:\SOFTWARE\WOW6432Node\WinFsp',
  'HKLM:\SOFTWARE\WinFsp'
)
foreach ($p in $paths) {
  New-Item -Path $p -Force | Out-Null
  New-ItemProperty -Path $p -Name 'MountUseMountmgrFromFSD' -PropertyType DWord -Value 1 -Force | Out-Null
}
```

Verify value:

```powershell
Get-ItemProperty -Path 'HKLM:\SOFTWARE\WOW6432Node\WinFsp' -Name 'MountUseMountmgrFromFSD' -ErrorAction SilentlyContinue
Get-ItemProperty -Path 'HKLM:\SOFTWARE\WinFsp' -Name 'MountUseMountmgrFromFSD' -ErrorAction SilentlyContinue
```

Remove value (rollback):

```powershell
Remove-ItemProperty -Path 'HKLM:\SOFTWARE\WOW6432Node\WinFsp' -Name 'MountUseMountmgrFromFSD' -ErrorAction SilentlyContinue
Remove-ItemProperty -Path 'HKLM:\SOFTWARE\WinFsp' -Name 'MountUseMountmgrFromFSD' -ErrorAction SilentlyContinue
```

### Background cache scrub

StudioFS verifies checksummed local payloads and refetches damaged objects
using the shared background download budget. Local verification waits for
foreground local cache I/O to go idle. After a restart, verification resumes
from its last saved page.

Set these options with `studiofs settings` to save defaults. The same options
on `studiofs mount` override those defaults for a mount.

| Option | Default | Meaning |
| --- | --- | --- |
| `--cache-scrub <BOOL>` | `true` | Enable the worker. Use `false` to disable it. |
| `--cache-scrub-interval-secs <SECONDS>` | `604800` (7 days) | Wait after each completed pass. |
| `--cache-scrub-bytes-per-sec <BYTES>` | `20971520` (20 MiB/s) | Local verification byte rate. |
| `--cache-scrub-iops <COUNT>` | `200` | Local payload verification operations per second. |

### `settings`

```bash
studiofs settings [--mount-point <path>] [--cache-dir <path>] [--cache-size <e.g. 200GB>] [--read-buffer <e.g. 4GB>] [--readahead <blocks>] [--prefetch <count>] \
  [--upload-limit <Mbps>] [--download-limit <Mbps>]
```

Stores global defaults in `config.toml` for future `studiofs mount` runs.

Notes:
- CLI arguments override existing config values.
- `studiofs settings --mount-point` is not supported on Windows and is ignored there.
  On Windows, specify the drive letter directly when running `studiofs mount`.
- `studiofs settings --mount-point` creates the mount directory if needed on non-Windows systems.
- `studiofs settings --cache-dir` creates the cache directory if needed.
- `studiofs settings` with no options prints current defaults and leaves the file unchanged.
- `studiofs settings` persists the small public runtime IO defaults without turning the full internal `settings.vfs` structure into a user-facing product surface.
- When either payload limit is supplied, `settings` also updates every discovered local mount. A mount that is not running uses the saved value on its next start.
- Supported transitional `STUDIOFS_*` environment variables still override persisted runtime defaults for a single mount process before explicit CLI flags are applied.
- Internal cache thresholds are derived from cache budget and are not configurable through `studiofs settings`.

### `trash-days`

```bash
studiofs trash-days <name> [<days>]
```

Shows or changes the shared retention period for native Move to Trash entries.

Notes:
- The volume must be discovered locally; it may be mounted.
- `<days>` is a whole non-negative number. `0` stops new retention; entries
  already in trash still expire on their previous schedule.
- Omit `<days>` to print the current shared setting.
- The setting is stored in PostgreSQL; mounted clients apply it after
  replication. Every cache must use the current volume format (see `mupdate`).

### `quota`

```bash
studiofs quota <name> [<limit>|unlimited]
```

Shows or changes the shared logical byte quota of a volume.

Notes:
- The volume must be discovered locally; it may be mounted.
- `<limit>` uses the shared size syntax (`100M`, `100GB`, `1.5G`, or a plain
  byte count, binary units); `unlimited` removes the quota.
- Omit the limit to print the current quota.
- Mounted clients apply the change after replication. Usage accounting and
  admission are local-first, so clients may temporarily overshoot the shared
  limit.

### `compression`

```bash
studiofs compression <name> [off|zstd[:<level>]]
```

Defined by [ADR 0015](adr/0015-adaptive-zstd-payload-compression.md). Shows or
changes the shared compression policy for remote payload fragments.

Notes:
- New volumes default to `zstd:3`; levels are 1 to 19. There is no client-local
  override.
- A fast probe stores incompressible fragments raw. The local cache always
  stays uncompressed.
- Mounted clients apply the change after replication, to fragments prepared for
  upload afterwards. Existing objects are not rewritten.
- Logical quota counts logical bytes regardless of compression.

### `umeta`

```bash
studiofs umeta --meta <postgres-server-dsn> <name> [update flags]
studiofs umeta --disk <name> [update flags]
```

Updates mutable S3 settings stored in shared PostgreSQL volume metadata.

Update flags (at least one is required): `--endpoint`, `--bucket`,
`--access-key`, `--secret-key`, `--region`, `--trash-days`.

Notes:
- `--meta` looks the volume up by name in shared metadata; `--disk` reuses the
  PostgreSQL connection of an existing locally discovered volume (an optional
  positional name must match it).
- Empty endpoint, bucket, or key values are rejected; an empty `--region`
  resets it to `us-east-1`.
- When `--endpoint` or `--bucket` is given, `umeta` checks `<name>/.studiofs-volume`
  at the target location before saving: a matching UUID is accepted, a missing
  marker is claimed automatically, and a foreign UUID is refused.
- Running upgraded mounts pick up access/secret key changes after their next
  successful metadata poll; endpoint, bucket, and region changes need a remount.

### `umount`

```bash
studiofs umount <mount-point>
```

### `status`

```bash
studiofs status <name>
```

`status` makes no Redis network calls. For a Redis-backed volume, `studiofs compatibility <name>`
also probes the Redis server (persistence, eviction policy, memory, admission);
see [Operating a Redis-compatible metadata server](./redis-operations.md).

#### Mounted path status

```text
studiofs status <name> --path <relative-path> [--recursive [--all]] [--json]
studiofs status --path <absolute-mounted-path> [--recursive [--all]] [--json]
```

Both path commands require a live mount with diagnostics protocol v6.
With a v5 mount, the CLI reports `unsupported` in JSON and exits with code 1.
Omit `..` components. The final symlink is inspected without following it.
Volume options `--verbose` and `--cache-dir` conflict with `--path`.
Exit 0 means the query returned a report. Inspect its `state` for publication.
An absent or lost mount gives exit 3.

`--recursive` reports counts and lists up to 20 non-synced entries.
`--all` requires `--recursive` and includes synced entries too. Neither
option bypasses the 1,000,000-entry walk limit.

`--json` emits one object with `schema_version` 1. On exit 0 the report
includes the mount-relative `path`, `state`, `detail`,
`logical_bytes`, `pending_bytes`, `cached_bytes`, `cached_bytes_granularity`
(`object`), `skipped` and `truncated`. Recursive reports add `visible_entries`,
`unique_inodes`, `counts`, `entries` and `omitted`. Unavailable counts are
`null`. A truncated walk reports `unknown` even with `--all`.

If the query fails, the object contains an `error` code (for example,
`unsupported` on v5 or `status_unavailable` on an IPC timeout) and
`state` is `unknown`. The three byte counts, `skipped` and `truncated`
are `null`. `cached_bytes_granularity` remains `object`. The CLI omits
`path`, `detail` and all recursive report fields, even if it received
some pages before the failure.

### `wait-synced`

```text
studiofs wait-synced <path> [--timeout <duration>] [--node-budget <n>] [--json]
```

Use an absolute mounted path or a path relative to the current directory.
The live mount captures one file or subtree and waits for publication,
including shared acknowledgement of metadata that finalizes captured uploads.
Unflushed handle buffers are excluded. The wait never flushes them.

- `--timeout` sets the overall deadline, including discovery and capture.
  Examples include `500ms`, `30s`, `2m` and `1h`. By default the client sets
  no deadline. The mount expires a snapshot after 300 seconds of inactivity.
  Valid steps renew the idle timer, so an active wait can exceed five minutes
  without extending the caller's deadline. If the mount reports
  `unknown_or_expired_token`, the CLI exits 1 without taking a new snapshot.
- `--node-budget` limits visible entries at capture. The default and maximum
  are 1,000,000.
- `--json` writes one final object to stdout with `schema_version` 1, `result`,
  `remaining_inodes`, `remaining_bytes`, `metadata_gap`, `skipped`,
  `unflushed_handles` and `reasons`. Progress and warnings go to stderr.
  Missing counts are `null`. A zero metadata gap alone cannot prove success.
  The result is `synced`, `error`, `timeout`, `not_mounted` or `truncated`.
  For `error`, exit 4 identifies a sticky upload failure and exit 1 covers
  other errors. A timeout can occur during capture or while awaiting progress.

See the [wait exit codes](user-guide/en/22-settings-status-and-activity.md#wait-for-publication)
and [review handoff example](user-guide/en/19-sync-bad-wi-fi-and-other-surprises.md#hand-off-a-review-export).

### `perf`

```bash
studiofs perf <mountpoint>
studiofs perf <mountpoint> --interval 500 --count 10
studiofs perf <mountpoint> --section vfs --section upload
studiofs perf <mountpoint> --json-lines --count 5
```

Reads the mounted `.studiofs-runtime-stats` surface and prints live interval
rates, gauges, optional verbose latency averages, and clear errors when the
path is not a mounted StudioFS volume. See
[studiofs perf command](./perf/studiofs-perf-command.md) and
[runtime stats schema](./perf/runtime-stats-schema.md).

### `janitor`

```bash
studiofs janitor <name> [--dry-run] [--loop] [--interval-minutes <u64>] [--skip-newer-minutes <u64>] [--max-deletes <u64>] [--max-scan-entries <u64>] [--max-runtime-minutes <u64>] [--s3-requests-per-second <1..32>] [--full-scan] [--output <text|jsonl>] [--cache-dir <path>]
```

Operator walkthrough: [user guide chapter 27](user-guide/en/27-maintenance-and-removing-a-volume.md).
Each cycle first drains the PostgreSQL GC candidate queue, then continues the
S3 orphan sweep from the volume's saved position. It requires local metadata
for the volume on this computer, opened read-only, so a mount of the same
volume on this computer must be stopped first.

- `--skip-newer-minutes` (default 15) is the grace period; younger or
  unknown-age objects are kept.
- `--loop` repeats cycles every `--interval-minutes` (default 30); a busy lock
  waits for the next interval instead of exiting.
- `--cache-dir` only adds local pending-upload diagnostics to the banner.
- There is no `--reset-scan` (use `--full-scan`) and no PostgreSQL or S3
  concurrency option: both are used one request at a time.

Each cycle stops admitting new work at the first limit it meets and reports an
`outcome`:
- `--max-deletes` (default 500, at least 1) counts only confirmed successful
  deletions; protected objects and failed deletes do not consume it. In
  `--dry-run` it counts would-be deletions, so a dry run also stops at the cap.
  Once it is met, the rest of the bucket is not listed (`capped`).
- `--max-scan-entries` and `--max-runtime-minutes` (optional, at least 1) stop
  listing and report `partial`. A deletion that was already claimed always
  finishes first. The scan position is saved in PostgreSQL after every
  completed batch, so the next run or `--loop` cycle resumes there, also after
  a failed cycle. `--full-scan` ignores the saved position for the first cycle.
  `--dry-run` starts at the saved position too and never saves one; add
  `--full-scan` to preview the whole prefix.
- `--s3-requests-per-second` (default 4, range 1–32) paces S3 HTTP request
  starts: listing pages, stat/HEAD, and every DELETE request, including
  retries. The janitor issues S3 and PostgreSQL requests one at a time, so this
  rate is the only throughput setting. Where the provider supports it, the
  canonical keys of up to 64 claimed objects go in one multi-object DELETE.
- The local metadata database must have nothing unpublished and must not be
  ahead of PostgreSQL. It may be behind: other clients can keep writing while
  the janitor runs, because every deletion is re-checked in PostgreSQL.
- Exit status: 0 complete; 2 partial (delete cap, scan or time budget,
  cancellation); 3 another janitor holds the lock; 4 unsafe metadata state;
  5 backend, schema or other failure, including a single cycle in which any
  object's HEAD or DELETE failed (even if a limit was also reached) or the
  overload circuit opened. A second Ctrl+C exits at once
  with 130. `--output jsonl` prints the same outcome in a final `summary` event.
- Janitor work is admitted in eligibility batches of at most 1,000 candidates,
  and deletions are claimed and settled in PostgreSQL in batches of at most 64
  objects. S3 operations
  have explicit deadlines: 60 seconds per listing step, 20 seconds per
  stat/HEAD, and 40 seconds per claimed delete batch, inside the 60-second
  claim lease; PostgreSQL commands use the metadata crate's
  command timeout. These are per-process limits, not a cluster-wide capacity
  guarantee.
- Failures are classified. S3 throttling (429, `SlowDown`, 503), other 5xx,
  network errors and timeouts are transient: each LIST page, HEAD and DELETE is
  retried at most 3 times with jittered exponential backoff (100 ms to 2 s).
  A throttle response halves the request rate (down to one start per 8 s),
  pauses all requests for its `Retry-After` (at most 30 s), and the rate
  recovers by 1/8 per later response. Access denied, a missing bucket and
  similar provider errors are terminal and stop the run. PostgreSQL
  `backend_unavailable` (lost connection, timeout) is transient;
  `unsafe_to_delete` (volume or binding mismatch) is terminal; a stale claim
  fence leaves that object queued for a later cycle.
- After 5 objects in a row fail transiently, the cycle stops admitting work and
  reports `partial (S3 overload circuit open)`; unprocessed candidates stay in
  the queue or before the saved scan position. A single run then exits with an
  error. Under `--loop`, a transient or overloaded cycle waits
  `interval x 2^(n-1)` (at most 8x the interval) and the command exits with an
  error after 5 such cycles in a row; terminal errors exit immediately.

### `fsck`

For a local inspection, unmount the volume and close other clients using
these files. Pass the same cache base directory you used to mount it.

```bash
studiofs fsck myvolume --check-only
studiofs fsck myvolume --check-only --cache-dir /data/cache --json
```

Check-only reads existing local metadata and the payload index without
synchronizing, recovering, prompting or repairing. A scan may take time and
memory proportional to the volume. It checks namespace reachability, link
counts, pending operations, scratch records and scratch payload references.
It does not verify remote state or payload contents.

| Exit | JSON outcome | Meaning |
| --- | --- | --- |
| 0 | `clean` | All checks ran and found no issues. |
| 1 | `findings` | All checks ran and found issues. |
| 3 | `incomplete` or no valid report | If evidence was unavailable, review findings in the completed report. If writing the report failed, discard partial output. |

A missing, locked, incompatible or recovery-required store gives incomplete
coverage. Check the selected paths and close writers before retrying.
`--json` requires `--check-only`, which conflicts with `--repair`.
Invalid arguments exit 2.

JSON version 1 contains `version`, `outcome`, boolean `coverage` fields
(`metadata`, `scratch`, `payload`), a `findings` array and a `reason` code
(`null` for complete scans). For example, `index_repair_required` means
the local index needs recovery before it can be inspected. Each nonzero
kind has a full `count` and at most eight numeric `sample_ids`. Samples are
inode numbers for namespace and scratch metadata, object IDs for payloads,
and empty for pending and undo counts. An empty array only indicates a
clean scan when all coverage fields are true.

A copied database whose stored name differs from the requested volume
returns `volume_name_mismatch` before any checks receive coverage.
`metadata_needs_migration` and `metadata_local_adoption_pending` identify
a required migration and unfinished local adoption, respectively.
`metadata_incompatible` and `index_incompatible` indicate unsupported formats.
`metadata_busy` and `index_busy` indicate lock contention that may clear on
retry. For `metadata_lock_protocol_mismatch` or `index_lock_protocol_mismatch`,
check that the clients use compatible redb locking protocols.

If payload comparison fails (`payload_unreadable`) or reaches its `deadline`,
the report retains completed metadata and scratch findings and omits both
payload categories.

| Check | Finding kinds |
| --- | --- |
| Metadata | `dangling_dentry`, `orphan_inode`, `nlink_mismatch`, `pending_create`, `deferred_delete`, `undo_pending_create`, `undo_deferred_delete` |
| Scratch metadata | `scratch_dangling_dentry`, `scratch_orphan_inode`, `scratch_orphan_aux_row` |
| Scratch payloads | `scratch_payload_without_entry`, `scratch_entry_without_payload` |

Regular fsck opens writable stores and synchronizes shared metadata before
scanning. This can change local state even if you decline repairs.

```bash
studiofs fsck myvolume
studiofs fsck myvolume --repair
```

- if findings exist, interactive mode asks for confirmation before repair.
- `--repair` applies repairs immediately:
  - undo replay (`recover_undo_logs`)
  - dangling dentry cleanup
  - orphan regular/symlink inode cleanup (payload objects are moved to pending GC)
- orphan directories and hardlink-like orphan cases (`nlink > 1`) are reported
  and skipped for safety.
- `nlink` mismatches are currently report-only.

### Benchmark Profiling Environment

Benchmark and statistics tooling is being consolidated under the mounted
filesystem benchmark path. `studiofs bench <mountpoint>` runs the fixed public
mounted filesystem benchmark. `studiofs devbench <mountpoint>` preserves the
developer benchmark surface and accepts workload controls such as
`--block-size`, `--big-file-size`, `--small-file-size`,
`--small-file-count`, and `--threads`.

Public example:

```bash
studiofs bench /mnt/studio/myvolume --report reports/studiofs-bench.json
```

`studiofs bench` uses a fixed pseudo-random workload that is repeatable across
machines: the file mix, access order, and large-file offsets are part of the
public benchmark contract. The optional `--report <path>` flag saves the JSON
report; without it the public command prints the console summary only.

Developer example:

```bash
studiofs devbench /mnt/studio/myvolume \
  --block-size 4MB \
  --big-file-size 1GB \
  --small-file-size 128KB \
  --small-file-count 1000 \
  --threads 4 \
  --json-output reports/studiofs-bench.json
```

The command requires an active StudioFS mount and does not silently run the
legacy direct cache path outside a mount.

By default, `studiofs devbench` writes a pretty JSON report under `target/perf`
with an auto-generated file name and prints `JSON report: <path>`. Passing
`--json-output <file-or-dir>` overrides that location. Reports include command,
platform, build, mount, and runtime-stats metadata. If the mounted
`.studiofs-runtime-stats` surface is unavailable or malformed, the benchmark
still completes, prints a warning, and records `runtime_stats.available: false`
with the warning text in JSON.

For repeatable Windows, macOS, and Linux developer evidence capture around
`studiofs devbench`, use the validation scripts documented in
[docs/perf/benchmark-validation.md](./perf/benchmark-validation.md). They
standardize `target/perf` artifact directories, command capture, stdout
capture, JSON reports, summary files, and before/after comparison guidance.

Profiling environment variables:
- `STUDIOFS_PYROSCOPE_URL` or `PYROSCOPE_URL`: endpoint base URL for Grafana
  Pyroscope
- `STUDIOFS_PYROSCOPE_APP_NAME` or `PYROSCOPE_APPLICATION_NAME`: service name
  shown in Pyroscope/Grafana
- `STUDIOFS_PYROSCOPE_SAMPLE_RATE` or `PYROSCOPE_SAMPLE_RATE`: CPU sampling
  frequency in Hz (default `100`)
- `STUDIOFS_PYROSCOPE_USERNAME` / `STUDIOFS_PYROSCOPE_PASSWORD`: optional
  basic-auth credentials
- `STUDIOFS_PYROSCOPE_TENANT_ID`: optional Grafana Cloud / multi-tenant header

Notes:
- Benchmark reports should include a stable `run_id` for correlating output
  with tracing/profile hooks.
- Mounted benchmark reports should include `local_first_read_comparison` with
  `during-upload-read`, upload drain, and `post-upload-read` rows plus the
  pending-upload observations used to gate each phase.
- When the mounted runtime exposes process and write-path observability,
  benchmark JSON output should include `mounted_memory` with `mount_pid`,
  `rss_bytes_steady_state`, `rss_bytes_peak`, `dirty_bytes_steady_state`,
  `dirty_bytes_peak`, `staged_bytes_peak`, and `dirty_limit_bytes`.
  RSS and dirty-pressure fields are best-effort samples and may be omitted when
  StudioFS cannot observe that signal for the measured run.
- Pyroscope profiling is on-demand. The run still
  completes if profiling backends or the endpoint are missing; the command emits
  warnings and continues.
- When profiling is enabled, local pprof artifacts are written beside the JSON
  report:
  - `...-cpu.pprof.gz`
  - `...-memory.pprof.gz`
- Benchmark output should include blocking-task pressure counters for cache hot
  paths (`active`, `active_peak`, `submitted/started/completed`,
  wait-before-exec and execution timings).
- For the focused mounted benchmark recipes and the surrounding Local-First
  validation matrix, see
  [docs/local-first-validation-matrix.md](./local-first-validation-matrix.md).
- For the operator methodology that explains when to use `studiofs perf`,
  `studiofs bench`, and legacy developer diagnostics, see
  [benchmark-methodology.md](./perf/benchmark-methodology.md).

### `destroy`

```bash
studiofs destroy <name>
studiofs destroy <name> --local
```

Notes:
- `destroy` removes StudioFS local metadata files for the volume.
- After confirmation, both modes acquire exclusive ownership of this client's local metadata database. If a local mount holds it (already active, or acquired during confirmation), destroy fails before deleting remote objects or shared metadata. Full destroy retains ownership throughout remote cleanup and releases it immediately before removing the local metadata directory.
- Both modes recheck the selected directory and any confirmed local identity and storage binding under exclusive ownership. `--local` can clean up an interrupted initialization or unreadable header offline. It removes only the selected local directory and refuses if redb cannot acquire ownership.
- PostgreSQL-backed full destroy shows the shared S3 binding. If the registered volume has no published format yet, it shows the local binding. After confirmation, PostgreSQL locks the matching name, ID, UUID and exact format (including an empty format) through payload cleanup and metadata deletion.
- PostgreSQL connection, lookup, locking and metadata deletion each have a 30-second timeout. If the deletion reply is lost, the transaction may have committed. The command keeps the local metadata and reports the uncertainty. Check the remote volume before retrying. The timeout does not cover S3 cleanup.
- Full destroy requires the effective payload prefix `<name>/objects/` on both backends. For a custom prefix, use `studiofs destroy <name> --local` and manage the objects separately.
- StudioFS preserves the optional `metadata.remote` field when rebinding a volume, but current clients neither write nor read standalone remote metadata manifests. Full destroy leaves any such manifests outside `<name>/objects/` in place. The stored location and filename alone do not establish ownership.
- This excludes mounts using the same local database; it does not stop remote peers. Unmount other clients before full destroy.
- Known limit: a partitioned peer whose session lease already expired is not seen as live, so it can still upload objects after full destroy has listed the S3 prefix. Those objects leak. PostgreSQL-backed destroy has the same limit.
- Ownership marker guard (both backends): before deleting any S3 object, full destroy verifies or claims `<name>/.studiofs-volume` (refusing if it names a different volume UUID). It deletes the volume's payload first and removes `<name>/.studiofs-volume` last.
- One S3 layout for every metadata backend: `studiofs init` records the data prefix `<name>/objects/` for PostgreSQL and Redis volumes alike, and `<name>/.studiofs-volume` allows one volume per name per bucket, so a second `init` of the same name in the same bucket refuses on either backend. A `load` between backends keeps the prefix, so its objects are never copied. Full destroy deletes only the volume's configured `data_prefix` (including payload objects and snapshot artifacts under it), never `<name>/` recursively, so sibling prefixes such as `<name>/objects2/` or `<name>x/` and `<name>/.studiofs-volume` are untouched during payload deletion. An absent marker is claimed on both backends (volumes from before the marker have none); a marker with the volume's UUID is accepted whichever backend wrote it, so a volume loaded from PostgreSQL into Redis keeps its PostgreSQL-era marker.
- Redis-backed volumes: before the confirmation prompt, full destroy reads the volume's shared format from Redis (read-only), refuses on a UUID or name mismatch or a foreign `<name>/.studiofs-volume` marker, and shows the S3 endpoint, bucket and the exact `<name>/objects/` prefix stored there (which `studiofs umeta` updates), never this client's local copy and never credentials. A Redis volume whose stored data prefix is not its canonical `<name>/objects/` (a custom, shared or bucket-root prefix) is refused before anything is written, because the ownership marker guards only `<name>/`; run `studiofs destroy <name> --local` and remove its objects from the bucket manually. After confirmation, destroy fences the volume (`sfs_begin_destroy`), which refuses unless the stored format is still exactly the one shown ("stored S3 binding changed ... rerun destroy") and while any client session lease is live; a fenced volume also refuses `umeta`. Only then does it verify/claim `<name>/.studiofs-volume`, delete the `<name>/objects/` S3 prefix under the shown settings, remove `<name>/.studiofs-volume` last, and then delete the volume's Redis keys and registry entries; it never deletes `<name>/` as a whole, flushes the Redis database or deletes bucket-wide. The marker is removed only after every payload delete has returned, so a replacement volume with the same name can claim the name only afterwards. As on PostgreSQL, do not run two concurrent full destroys of one volume: with a same-name volume initialized between them, the slower one can delete the new volume's `<name>/objects/` and marker. If the run is interrupted, rerun `studiofs destroy <name>` to resume on the same fenced volume. Once an earlier run has released the volume identity, the retry skips the S3 prefix; it still finishes deleting the old volume's Redis keys even if a replacement has taken the name, because those keys are per volume ID and IDs are never reused. If a rerun finds the remote volume already gone (an earlier run finished the Redis deletion before local cleanup, or the volume was an unfinished init that the fence rolled back), it skips the S3 and Redis steps and removes the local copy. The admin session uses the volume's stored `key_prefix`.
- Custom local data cache directories are not auto-detected; remove them manually after destroy (the command prints the volume UUID for this).

### `dump`

Dumps a volume's shared metadata, from PostgreSQL or a Redis-compatible
server, to a portable file (dump version 6).

```bash
studiofs dump <name> --path-to-dump <dump.json> [--allow-snapshots]
```

What it does:
- for a PostgreSQL volume, opens local metadata and flushes it
  (`flush_metadata` + `sync_metadata`); for a Redis volume, unmounting every
  client is the flush,
- connects through the volume's stored binding (the Redis key prefix included),
- refuses while any client session is live, and while the volume has Snapshot
  v2 catalog entries unless `--allow-snapshots` is given,
- exports the published baseline checkpoint, the event tail, the volume policy
  and the allocator counters.

Note:
- The shared metadata server is the source of truth for the dump.
- A dump never carries snapshots. With `--allow-snapshots`, keep the
  destination Janitor stopped while the old backend's snapshots still pin S3
  objects: it cannot see them and would delete those objects.
- The output is written to a temporary file beside the destination, flushed and
  synced, then atomically replaces the previous backup. A write or replacement
  error preserves the previous file and removes the temporary file.
- The destination directory must be writable. Replacement uses a new file with
  temporary-file permissions (owner-only on Unix); it does not preserve the old
  file's permissions or sync the parent directory for power-loss durability.

### `load`

Loads a dump into PostgreSQL or a Redis-compatible server. A dump from either
backend loads into either; the `--meta` scheme selects the target.

```bash
studiofs load --path-to-dump <dump.json> --meta <postgres://...|redis://...|rediss://...>
```

Aliases:
- `--postgresql-address` and the legacy `--postgresql-adress`.

What it does:
- validates the whole dump (versions 5 and 6) before any write,
- rebinds the dumped format to the target backend, URL and volume ID (Redis:
  default key prefix), keeping name, UUID, block size, data prefix, object
  store and encryption,
- PostgreSQL: restores the volume record (matched by UUID) and replaces
  `metadata_state`, `counters`, and `event_log` in one transaction,
- Redis checks the 128-byte limit on optional client IDs in events to replay
  before creating a volume. It refuses an existing name or UUID and publishes
  the checkpoint last.

To move a volume between metadata servers or backends:

1. Unmount the volume on every client and stop its Janitor and scheduled jobs.
   Only the operator running the export keeps access to the old metadata
   server.
2. `studiofs dump <name> --path-to-dump <file>`.
3. Close the old volume to everyone, the operator included (stop or firewall
   the old metadata server, revoke its credentials), and keep it closed.
   Stopping only the old Janitor is not enough: a change after the dump would
   be missing from the new volume, and both backends reference the same S3
   objects, so any write or admin command on the old volume can corrupt or
   delete the new one's data.
4. `studiofs load --path-to-dump <file> --meta <new server>`.
5. On each client: `studiofs destroy <name> --local`, then
   `studiofs discover <name> --meta <new server>`.

Never retire the old volume with a full `studiofs destroy`: it deletes the
shared `<name>/objects/` payloads the new volume uses. `destroy --local` is
only for re-binding clients.

### Snapshot v2 metadata source

The PostgreSQL metadata layer now captures Snapshot v2 sources without putting a
full filesystem view into the ordinary checkpoint or event stream. Each source
retains:

- one immutable `cut_version` and capture time in `snapshot_catalog`,
- the serving checkpoint bytes and checksum in `snapshot_source_checkpoints`,
- the bounded event sequence/version range needed to replay that cut.

### Snapshot v2 operator workflow

Snapshot commands require an explicit volume name and validate that volume's
name, immutable UUID, and numeric volume ID against the configured shared
metadata backend before reading or changing snapshot state. They never infer a current volume from the client root
or use local redb as catalog authority, and do not accept a directory root or
caller-selected snapshot ID for creation. Unknown or invalid volume names
produce an actionable error without falling back to another volume.

```text
studiofs snapshot <volume-name> create [--ttl <duration>]
studiofs snapshot <volume-name> list
studiofs snapshot <volume-name> inspect <snapshot-id>
studiofs snapshot <volume-name> delete <snapshot-id>
studiofs snapshot <volume-name> policy set --daily-at <HH:MM> [--timezone <IANA zone>] --retention <duration>
studiofs snapshot <volume-name> policy show
studiofs snapshot <volume-name> policy cancel
studiofs smount [--cache-dir <path>] [--detach] <volume-name> <snapshot-id> <mount-point>
```

Manual creation waits for the shared materializer to publish `Ready`; a
terminal failure is returned as a nonzero command result. `list` and `inspect`
show origin, captured cut, lifecycle, creation state, Ready time, expiry,
artifact checksum, and the latest redacted failure. `smount` is the only public
snapshot mount form and is always read-only; unmount it with ordinary `umount`.
If `smount --detach` reports that startup is still pending, the command has
exited with an error but the background process may still mount the snapshot.
Check the reported PID, mount point and daemon log before retrying.

An omitted policy timezone is persisted as `UTC`. Retention durations use
integer values with `s`, `m`, `h`, `d`, or `w` suffixes (for example `7d`).

Daily snapshots run on PostgreSQL and, starting with StudioFS 0.3.1, on Valkey
or Redis. Keep a supporting client mounted with write access. On Valkey or
Redis, `policy show` warns when an older client saved an inactive schedule. Run
`policy set` again to confirm it or `policy cancel` to remove it. Even an
identical replacement by an older client needs confirmation. If you confirm a
09:00 schedule at noon, the first eligible snapshot is tomorrow at 09:00. After
an outage, a client can catch up on the latest eligible slot. The scheduled
instant must be strictly later than confirmation, so confirming at exactly 09:00
also skips that day. Manual snapshots work on every shared backend.

On Valkey and Redis, the account running `policy set` and each mounted client
that evaluates daily schedules need permission to run `EVAL` and the commands
in the [policy script](architecture/redis-metadata-keyspace-protocol.md#snapshot-policy-confirmation).
Showing or cancelling a schedule does not require `EVAL`.

## Multi-Client Workflow

Production snippets should use HTTPS S3 endpoints and TLS-capable PostgreSQL
DSNs. The following workflow is a loopback-only development/test example.

Client A:
```bash
studiofs init projectfs --endpoint http://127.0.0.1:9000 --bucket studiofs-test --access-key studiofs --secret-key studiofs123 --meta "postgres://studiofs:studiofs@127.0.0.1:5432?sslmode=disable"
studiofs mount projectfs /mnt/studio/projectfs
```

Client B:
```bash
studiofs discover projectfs --meta "postgres://studiofs:studiofs@127.0.0.1:5432?sslmode=disable"
studiofs mount projectfs /mnt/studio/projectfs-b
```

## Environment Variables

### Runtime

Size-formatted values (for `*_BYTES` variables and size-like CLI flags) accept
fractional inputs such as `1.5GB`; parsing rounds down fractional bytes.
Supported suffixes are `B`, `KB`, `MB`, `GB`, `TB`, `PB`, `EB` using binary
multipliers (`1KB = 1024B`).

Operator stance:

- Normal mount UX should stay focused on local data-cache and I/O behavior.
- Metadata-cache knobs are internal runtime defaults for developers and
  diagnostics, not the primary operator-facing surface.
- There is intentionally no separate user-facing `dir-entry-cache` knob because
  namespace resolution already runs against the local metadata database.

### Public mount/runtime knobs

| Surface | Default | Description |
|---|---|---|
| `--cache-dir` | `<meta-dir>/cache` | Local data-cache root |
| `--cache-size` | `100GB` | Local data-cache budget |
| `--read-buffer` | `300MB` | Foreground read-buffer budget |
| `--readahead` | `64` | Sequential readahead width in 4 MiB blocks |
| `--prefetch` | `16` | Background prefetch batch concurrency budget |
| `--upload-limit` | `0` | Aggregate encoded object upload limit in Mbps; `0` means unlimited |
| `--download-limit` | `0` | Aggregate encoded object download limit in Mbps; `0` means unlimited |
| `--principal` / `STUDIOFS_PRINCIPAL` | `*` | Principal used for ACL checks |
| `STUDIOFS_CLIENT_ROOT` | `~/.studiofs` | Local per-client metadata, mount records, logs, investigations, and default cache root |

Payload limits apply to encoded object request bodies and are shared by all
background transfer workers in one mount. Mbps uses decimal units:
`1 Mbps = 125,000 bytes/second`. Each mount has its own aggregate budget.
`0` disables the limit and preserves the original unlimited transfer path.
Before each upload attempt, the complete encrypted object is charged to the shared
budget. Full downloads charge the measured encrypted body after GET. Range reads
reserve the fixed SFEC prefix before GET and charge the remaining encrypted bytes
afterward, including frame zero and any additional frames fetched. This is an
accounting limit and may differ from wire bytes due to protocol overhead or range
coalescing. Budget waits are excluded from network request timeouts. Each admitted request uses the original transfer path, so short-term
bursts can reach one object per concurrent transfer; the limit controls the
accounted average exactly: a charged interval is encrypted bytes divided by
`125,000 * Mbps` seconds. Actual throughput may be lower because network and
scheduler delays add time; requests are not packet-paced. Values range from 0
to 1,000,000 Mbps.
The settings command applies changes through the authenticated diagnostics
controller lease, overriding even an explicit mount-time limit. Finite changes
wake budget waiters. Requests already in flight finish without being repaced.
If all discovered mounts reject the update, the command returns an error and
clearly reports that the TOML defaults were saved.

Upload limits reduce how quickly the background queue drains. If uploads arrive
faster than the configured rate, the pending upload backlog can grow and use
available local cache space; the limit does not block local writes by itself.
Runtime status reports each direction's configured Mbps limit and cumulative
throttle wait time so operators can compare transfer pressure with backlog and
cache headroom.

For cold sequential reads, leave `--read-buffer` at `300MB` or higher unless
memory is constrained. The runtime derives the foreground fetch AIMD ceiling
from `--read-buffer` and block size, so the default 4 MiB block layout starts
with multiple foreground S3 GETs in flight. `--readahead` controls how far the
sequential detector looks ahead, while `--prefetch` controls how many
background prefetch batches may run; foreground reads still have priority
through fetch reserve slots and the transit-memory budget. The effective
prefetch reserve is capped to at most half of the current fetch AIMD window so
the default foreground reserve cannot collapse cold sequential prefetch to only
one or two active S3 GETs during ramp-up.

The writer dirty-byte budget (`max_dirty_bytes`) defaults to **800 MiB**,
independently of `--read-buffer`. At mount time the VFS divides the cache size
by 128 and clamps the result between a floor and a cache-tier cap. The floor
and all current caps are 800 MiB, so changing `--cache-size` alone leaves this
budget unchanged. An explicit VFS configuration value overrides the derived
budget. Validation raises a configured zero to one byte.

The admission controller records soft pressure estimates for diagnostics.
For opportunistic writes it waits for local drain when writer-stack dirty bytes
exceed twice the larger of the dirty budget and one block (1,600 MiB with the
defaults). This threshold measures logical bytes. Backing allocations and
process memory can exceed it. Upload backlog alone does not stall ordinary
writes while local cache headroom remains available.

`STUDIOFS_WRITER_PAGE_SIZE_BYTES` is an expert-only mount/runtime override for
the mounted writer stack's internal page geometry. Leave it unset to preserve
the existing logical-block-sized default on all platforms. Use values such as
`64KB` only for focused FUSE write-geometry validation and benchmark runs before
changing platform defaults. The override is normalized to at least `4KB`, rounded
up to a power of two, and capped at the volume block size. For the canonical
4 MiB block size this produces clean divisors; non-standard block sizes fall
back to block-sized writer pages when the normalized override does not divide
the block size cleanly.

### Expert overrides

The code accepts additional `STUDIOFS_*` runtime overrides through the
raw/validated VFS config pipeline. They are not the normal operator API.

Use them only when one of these is true:

- you are migrating existing scripts during the `CLI migration` cleanup window
- you are debugging or benchmarking a specific runtime heuristic
- you are working on bridge-specific tuning
- you are changing maintenance/recovery behavior

For the public IO knobs, the env mapping is:

| Public flag | Environment override |
|---|---|
| `--read-buffer` | `STUDIOFS_READ_BUFFER_MB` |
| `--readahead` | `STUDIOFS_READAHEAD_WIDTH` |
| `--prefetch` | `STUDIOFS_PREFETCH_CONCURRENCY` |
| `--upload-limit` | `STUDIOFS_UPLOAD_LIMIT` |
| `--download-limit` | `STUDIOFS_DOWNLOAD_LIMIT` |

Important families supported in code:

- metadata-cache internals: `STUDIOFS_DENTRY_CACHE_*`,
  `STUDIOFS_PATH_SHORTCUT_CACHE_*`, `STUDIOFS_ATTR_READ_CACHE_*`,
  `STUDIOFS_READDIR_ATTR_BATCH_*`,
  `STUDIOFS_EFFECTIVE_ACL_CACHE_CAPACITY`,
  `STUDIOFS_METADATA_INVALIDATION_SYNC_INTERVAL_MS`
- read/upload/fetch internals: `STUDIOFS_FETCH_*`, `STUDIOFS_UPLOAD_*`,
  `STUDIOFS_QOS_*`, `STUDIOFS_PREFETCH_*`,
  `STUDIOFS_WRITER_PAGE_SIZE_BYTES`,
  `STUDIOFS_SEQUENTIAL_RAM_READAHEAD_BYTES` (idle RAM read-ahead depth per
  opted-in sequential handle; default 32 MiB on macOS and Windows (`0` on Linux; `0`
  disables it),
  `STUDIOFS_SEQUENTIAL_RAM_READAHEAD_SHARED_BYTES` (depth while background
  disk work is active; default 12 MiB on macOS and Windows (`0` on Linux; `0` disables
  read-ahead while busy), capped at the idle depth)
- janitor/admin policy: `STUDIOFS_JANITOR_*`, `STUDIOFS_PG_*`
- bridge-specific knobs: `STUDIOFS_WINFSP_*`

`STUDIOFS_DEBUG_PENDING_PATH_SUFFIX` enables pending-upload diagnostics for
matching inode paths. It is read once at mount/VFS construction; later environment
changes have no effect on that VFS instance. Set it before mounting and recreate
the mount/VFS to change or disable it. Unset, blank, and separator-only values
disable the probe. Matching ignores ASCII case, treats `/` and `\` as equivalent,
and compares a raw string suffix or the configured suffix's basename, even when
the configured value includes directories. The suffix comparison has no path
component boundary: `target.txt` also matches `mytarget.txt`. See
[`DebugPendingPathSuffix`](../crates/studiofs-vfs/src/vfs.rs) for the matching
implementation.

If an override is still needed regularly by ordinary operators, promote it to a
documented CLI/config flag instead of teaching the whole env matrix again.

Internal metadata-cache defaults:

- `STUDIOFS_DENTRY_CACHE_*`, `STUDIOFS_PATH_SHORTCUT_CACHE_*`,
  `STUDIOFS_ATTR_READ_CACHE_*`, `STUDIOFS_READDIR_ATTR_BATCH_*`,
  `STUDIOFS_EFFECTIVE_ACL_CACHE_CAPACITY`, and
  `STUDIOFS_METADATA_INVALIDATION_SYNC_INTERVAL_MS` are internal defaults, not
  part of the intended simple operator UX.
- Numeric defaults live in `crates/studiofs-vfs/src/vfs.rs` as
  `DEFAULT_*` constants.
- Typed config fields and validation live in
  `crates/studiofs-vfs/src/vfs/config.rs` (`VfsConfig` and `VfsConfigRaw`).
- If these values need to move, change them as a code change with supporting
  reasoning rather than treating them as routine mount-time tuning.

Metadata cache observability is split between runtime log events and the mounted
write-path observability snapshot used by `studiofs status --verbose` and cache
test reports.

PostgreSQL metadata invalidation uses push-plus-poll behavior:

- `LISTEN/NOTIFY` on `studiofs_meta_vol_<volume_id>` wakes peers promptly after
  remote-visible event-log batches commit.
- `STUDIOFS_PG_SYNC_POLL_SECS` remains the fallback discovery interval when a
  notification is missed or the listener reconnects.
- `STUDIOFS_PG_CONNECT_TIMEOUT_MS` and `STUDIOFS_PG_COMMAND_TIMEOUT_MS` bound
  metadata listener reconnect and sync attempts.
- `STUDIOFS_PG_SYNC_MAX_BATCHES_PER_PAGE` and
  `STUDIOFS_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE` bound each foreign event-log
  page. They default to `64` complete batches and `8388608` estimated response
  bytes; the first oversized batch is returned atomically and marked for
  explicit handling.
- Keep `STUDIOFS_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE` at or above the encoded
  size of the largest single event that the client can publish. If a producer
  event cannot fit, the flush returns the typed `EventTooLarge` error once and
  does not restore that claim for retry; the event remains local and unflushed.
  Raise the limit and restart the client to resume that event. This avoids
  head-of-line blocking while preserving the local event and cursor.
- `STUDIOFS_PG_POOL_SIZE` sets the per-client PostgreSQL command-pool capacity;
  it defaults to `4` and overrides the runtime option field when present.
  Values must be positive integers within the runtime semaphore capacity; zero,
  malformed, or oversized values fail startup.
  Budget the sum of all client pool sizes below PostgreSQL `max_connections`,
  with headroom for administrative and other server connections.
- Bootstrap checkpoint freshness requests use conservative defaults of `10000`
  metadata versions, `67108864` encoded event-payload bytes, or `3600` seconds
  of age while the volume is changing. Override them with positive
  `STUDIOFS_PG_CHECKPOINT_MAX_VERSION_LAG`,
  `STUDIOFS_PG_CHECKPOINT_MAX_EVENT_BYTES`, and
  `STUDIOFS_PG_CHECKPOINT_MAX_AGE_SECS` values when measuring a deployment.
  The policy records the request reason in metadata diagnostics; it does not
  build a checkpoint in the foreground mutation path.
- `STUDIOFS_PG_CHECKPOINT_LEASE_SECS` controls the PostgreSQL checkpoint lease
  duration and defaults to `300` seconds. `STUDIOFS_PG_CHECKPOINT_RETRY_MS`
  controls the initial retry interval and defaults to `1000` milliseconds.
  Failed coordination attempts use exponential backoff with jitter, capped at
  30 seconds (or the configured retry interval when it is larger).
  Missing, malformed, zero, or negative values use these defaults.
- Lock lease notifications stay on `studiofs_lock_vol_<volume_id>` and are not
  part of general namespace/attr/payload invalidation.

On PostgreSQL notify wakeups, the metadata listener syncs from the event log
before waking the VFS invalidation worker. If local namespace or metadata
version tokens already advanced, the worker skips the fallback poll's remote
event-log query and only performs cache invalidation work. Timer-driven fallback
polls still always query PostgreSQL to cover missed notifications.

The existing `upload pipeline` / `upload pipeline counters` log events include:

- dentry cache, full-path shortcut cache, and attr read cache metrics: hits/misses/evictions, occupancy, protected-tier (hotset) occupancy, and hot-hit contribution
- writer/cache recovery counters and checkpoint stats
- cached-store staging batch metrics (batch size in payloads/bytes, batch duration histogram, concurrent batch depth/peak)
- cache shim read/write throughput and latency histograms
- VFS synchronous read fast-path counters (`vfs_read_sync_fast_path_hits`, `vfs_read_sync_fast_path_misses`)
- queue depth/backpressure metrics (`upload_queue_depth`, `upload_queue_depth_peak`, `write_backpressure_wait_ms`, `write_backpressure_events`)
- writer/cache backpressure metrics (`fast_backpressure_wait_ms`, `fast_backpressure_events`, `fast_backpressure_stall_max_ms`)
- upload local payload-read metrics (`upload_local_payload_reads`, `upload_local_payload_read_bytes`, `upload_fallback_deferrals`, `upload_fallback_rereads`, `upload_fallback_reread_bytes`, `upload_fallback_reread_cache_misses`, `upload_fallback_wait_ms`, `upload_fallback_wait_max_ms`, `upload_fallback_read_ms`, `upload_fallback_read_max_ms`)
- transit-memory budget metrics (`transit_memory_budget_bytes`, `transit_memory_used_bytes`, `transit_memory_available_bytes`, `transit_memory_waiting_foreground`, `transit_memory_waiting_background`)
- foreground access-policy metrics (`dominant_access_class`, `dominant_prefetch_enabled`, `dominant_cache_promotion_on_read`, `dominant_readahead_base_width`, `dominant_readahead_max_width`, `dominant_readahead_min_prefetch`, `dominant_upload_pressure_boost`, `active_sequential_media_reads`, `active_random_interactive_reads`, `active_sequential_writers`, `active_random_writers`)

The mounted write-path observability snapshot additionally reports soft/hard
write-path events (`soft_throttle_events`, `hard_events`) and dirty-pressure
fields (`total_dirty_bytes`, `dirty_peak_bytes`, `dirty_limit_bytes`,
`pending_persisted_slice_bytes`, `staged_peak_bytes`, `pending_upload_bytes`,
`cache_pressure_bytes`).

Dentry/path shortcut logs also include negative-hit ratio. The summary `upload pipeline` line is emitted while uploads or metadata replication are active and then once more with `pending_uploads=0` and `pending_metadata_ops=0` after the pipeline fully drains. Its `pending_uploads` field reports the queued upload volume in a human-readable size (`1904MB`, `1.9GB`) instead of a block count.
Local backend read/write throughput metrics are lifetime averages since the current backend instance was opened (not short-window/EMA samples).

Upload local-I/O tuning notes:
- upload workers source payload bytes from persisted local payload sources after dequeue: hot upload buffer, upload helpers, or local backend fallback.
- upload local-cache I/O slots are held only around the local payload-read phase and then released before remote upload work continues.
- upload local rereads use `get_for_upload()` on the local backend, which issues a best-effort post-read `DONT_NEED` advisory over the full on-disk block span (header + payload, aligned to block start) on Linux and does not refresh LRU recency.
- adaptive upload penalty is enforced before local-cache read permits are acquired, so throttling creates disk idle gaps before background L2 reads.
- per-upload foreground cache cost is derived internally from cache budget; there is no separate user-tuned penalty knob.
- if an upload worker already delayed an op for coalescing, adaptive pre-read sleep is reduced by the already waited delay for that op.
- fetch transit-budget accounting includes assembled object payload plus bounded in-flight fragment headroom. Single-fragment 4 MiB object reads avoid reserving extra assembled-copy headroom.
- if a single fetch request exceeds the derived transit-memory budget, StudioFS returns a fetch error instead of silently clamping the credit request.
- fetch observability reports S3 GET, object decode/checksum, assemble/copy, local cache put, and total fetch timings separately.
- speedometer logs include `foreground_read_p90_present`, `foreground_read_p90_ms`, `foreground_read_window_bytes`, `foreground_read_window_coverage_ms`, and `foreground_read_throughput_bytes_per_sec` for stable parsing even when upload interference is intermittent.
- upload throttling uses the same foreground-read speedometer plus the dominant access policy's `upload_pressure_boost`, so sequential media reads raise upload penalty faster than random interactive probes without adding a separate scheduler loop.
- background/emergency pressure-maintenance eviction can switch to bounded batch mode for large reclaim targets to reduce per-block lock/scheduler overhead while preserving lock release between batches.

Configuration validation notes:
- StudioFS resolves user input through a raw/validated configuration pipeline before creating `StudioVfs`.
- `STUDIOFS_PREFETCH_CONCURRENCY` is normalized to a minimum of `1` when an explicit lower value is supplied in raw config.
- `STUDIOFS_UPLOAD_WORKER_COUNT=0` is treated as "use runtime default", which resolves to `20` workers.

### Testing

Primary local development and infra-backed tests use RustFS as the
S3-compatible backend.

| Variable | Default | Description |
|---|---|---|
| `STUDIOFS_S3_ENDPOINT` | `http://127.0.0.1:9000` | Test S3 endpoint |
| `STUDIOFS_S3_ACCESS_KEY` | `studiofs` | Test access key |
| `STUDIOFS_S3_SECRET_KEY` | `studiofs123` | Test secret key |
| `STUDIOFS_S3_BUCKET` | `studiofs-test` | Test bucket |
| `STUDIOFS_TEST_PG_DSN` | none | PostgreSQL server DSN for ignored PG tests; StudioFS uses DB `studiofs` |
