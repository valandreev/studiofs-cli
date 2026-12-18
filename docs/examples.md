# Usage Examples

## 1. Create a New Virtual Volume (Init)

Initialize a volume using loopback-only local RustFS and PostgreSQL for
metadata:

```bash
studiofs init myvolume \
  --endpoint http://127.0.0.1:9000 \
  --bucket mybucket \
  --access-key studiofs \
  --secret-key studiofs123 \
  --meta "postgres://studiofs:studiofs@127.0.0.1:5432?sslmode=disable"
```

Production endpoints should use HTTPS S3 transport and TLS-capable PostgreSQL
DSNs:

```bash
studiofs init myvolume \
  --endpoint https://s3.example.com \
  --bucket mybucket \
  --access-key YOUR_ACCESS_KEY \
  --secret-key YOUR_SECRET_KEY \
  --meta "postgresql://studiofs:secret@db.example.com/studiofs?sslmode=require"
```

## 2. Mount a Volume

### On Windows

Mount directly to a drive letter (for example `Z:`):

```bash
studiofs mount myvolume Z:
```

### On Linux / macOS

Mount to a base directory (`/mnt/studio` becomes `/mnt/studio/myvolume`):

```bash
studiofs mount myvolume /mnt/studio
```

## 3. Daemon Mode (Background)

Mount a volume in the background (terminal will not be blocked):

```bash
studiofs mount myvolume Z: -d
```

Mount with Pyroscope profiling enabled:

```bash
STUDIOFS_PROFILE=pyroscope \
STUDIOFS_PYROSCOPE_URL=http://localhost:4040 \
STUDIOFS_PYROSCOPE_TAGS=team=vfx,cache_contract=fast-local-authority \
studiofs mount myvolume Z: --profile
```

Mount with a small explicit IO tuning surface:

```bash
studiofs mount myvolume Z: \
  --cache-size 500GB \
  --read-buffer 4GB \
  --readahead 256 \
  --prefetch 192
```

Use these flags for the main operator-facing data-cache and IO controls. The
broader `STUDIOFS_*` runtime matrix is still accepted only as
developer/transitional compatibility, and metadata-cache internals remain on
strong built-in defaults.

Mount with a non-local S3 endpoint:

```bash
studiofs mount myvolume Z: --endpoint https://minio.internal.example:9000
```

Plain HTTP endpoint overrides are allowed when the operator explicitly writes
the `http://` scheme:

```bash
studiofs mount myvolume Z: --endpoint http://192.168.1.20:10000
```

To unmount a volume running in the background:

```bash
studiofs umount Z:
```

## 4. Mount an Existing Volume on a New Client (Discover)

If a volume has already been initialized on another machine, you do not need to call `init`. You only need to retrieve the latest metadata:

```bash
studiofs discover myvolume \
  --meta "postgres://studiofs:studiofs@127.0.0.1:5432?sslmode=disable"
```
After that, you can mount the volume:
```bash
studiofs mount myvolume /mnt/shared/projects
```

On Windows, use a free drive letter (for example `Z:`) instead of a folder path.

## 5. Clean Up Old Objects (Janitor)

The standalone janitor requires PostgreSQL-backed metadata and a local metadata
database with nothing unpublished; it may be behind PostgreSQL, so other clients
can keep writing. It validates the volume UUID and storage endpoint,
bucket, and prefix against PostgreSQL's published format information, checks
snapshot reachability and local sync/recovery state, and holds the per-volume
janitor lock during each scan. A mount is not required.

If the binding or protection state is missing or uncertain, the command stops
with `unsafe_to_delete`; unavailable metadata reports `backend_unavailable`,
and a competing janitor reports `lock_busy`. Resolve the reported prerequisite
before retrying. The janitor does not bootstrap, replay, repair, or backfill
metadata, and offers no safety bypass.

See which objects are no longer used (dry-run):

```bash
studiofs janitor myvolume --dry-run
```

Dry-run performs the same validation and reports candidates without modifying
metadata or deleting objects. It also requires complete protection state. It
starts at the saved sweep position; add `--full-scan` to preview the whole prefix.

Run a capped cleanup (at most 100 confirmed deletions, 60-minute grace):

```bash
studiofs janitor myvolume --max-deletes 100 --skip-newer-minutes 60
```

A large bucket takes several runs. Each run resumes from the position saved in
PostgreSQL and prints `scan coverage: partial` until a sweep reaches the end:

```bash
studiofs janitor myvolume --max-scan-entries 100000
studiofs janitor myvolume --loop --interval-minutes 30
```

Exit codes: 0 complete, 2 partial (limit reached or Ctrl+C), 3 lock busy,
4 unsafe metadata state, 5 backend/schema failure or any object that failed
its HEAD or DELETE. In PowerShell read
`$LASTEXITCODE`. For automation, `--output jsonl` emits `progress`, `cycle` and
a final `summary` event. See the
[user guide](user-guide/en/27-maintenance-and-removing-a-volume.md) for recovery steps.

## 6. Snapshot v2 source capture

Snapshot v2 capture is PostgreSQL-authoritative. The current metadata layer
retains a bounded serving checkpoint plus the exact event range for each
Creating snapshot; it does not replicate a full local snapshot through
`metadata_state` or `event_log`. The public create/list/materialize/mount
commands are delivered by the follow-up Snapshot v2 CLI and artifact tickets.

## 7. Run Metadata FSCK

Unmount the volume and generate a local read-only integrity report.

```bash
studiofs fsck myvolume --check-only
studiofs fsck myvolume --check-only --json
```

Report includes:
- dangling dentries
- orphan inodes
- `nlink` mismatches
- pending/deferred undo state

Check-only exits 0 for clean, 1 for findings and 3 for incomplete coverage
or failure to write the report. Discard partial output on a write failure.
Regular `studiofs fsck myvolume` may synchronize shared metadata and prompts
for repair when it finds issues.

Apply repair immediately without interactive prompt:

```bash
studiofs fsck myvolume --repair
```

Repair mode currently:
- replays undo logs
- removes dangling dentries
- removes orphan regular/symlink inodes and schedules their payload objects for GC
- leaves orphan directories / hardlink-like orphan cases and `nlink` mismatch
  entries as report-only

## 8. Benchmarks

Run a configurable mounted filesystem benchmark against an
already mounted StudioFS path:

```bash
studiofs devbench /mnt/studio/myvolume \
  --block-size 4MB \
  --big-file-size 1GB \
  --small-file-size 128KB \
  --small-file-count 1000 \
  --threads 4 \
  --json-output reports/studiofs-bench.json
```

On Windows, pass the mounted drive or directory:

```powershell
studiofs devbench Z:\ --block-size 4MB --big-file-size 1GB --threads 4
```

The command must run inside an active StudioFS mount. It does not fall back to
the legacy direct cache benchmark.

Without `--json-output`, reports are saved under `target/perf` with an
auto-generated file name. Each report includes command, platform, build, mount,
and runtime-stats sections. Missing runtime stats are warnings, not benchmark
failures, and are represented as `runtime_stats.available: false` in JSON.

See [benchmark-methodology.md](./perf/benchmark-methodology.md) for command
selection, cross-platform comparison rules, artifact handling, and known limits.
