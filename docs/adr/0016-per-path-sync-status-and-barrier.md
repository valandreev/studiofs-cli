# Per-Path Sync Status Comes From The Mounted Process And Backs A Snapshot Barrier

Status: Accepted. The design uses [sync health schema v1](../diagnostics-sync-health.md).
Implementation and the [planned validation gate](../local-first-validation-matrix.md#planned-per-path-sync-status-gate-adr-0016)
belong to the 0.3.3 per-path sync and cache status project.

## Context

Before starting a downstream job, an artist or pipeline script needs to know
which files in a shot folder still await publication and how much of the
sequence is cached locally. `studiofs status` and `.studiofs-runtime-stats`
report on the whole volume. There is no barrier that waits for one path.

The mounted process already tracks most of the evidence a path query needs.

- The [regular-file lifecycle](../../crates/studiofs-meta/src/schema.rs)
  and local and published content epochs in redb.
- Local dirty payloads, writer dirty bytes, dirty attributes, the per-inode
  upload queue index, and sticky upload errors, in memory.
- Overlay rows (`inodes`, `dentries`, `symlinks`, `xattrs`) for local metadata
  that is not yet remote-visible, over the `base_*` tables.
- A [volume-level metadata acknowledgement](../../crates/studiofs-meta/src/engine.rs)
  with two exclusive positions, the journal end (`local_event_end`) and the
  first event still awaiting acknowledgement (`durable_cursor`). There is no
  per-inode metadata publication marker.
- A diagnostics channel between the CLI and the mounted process (Unix socket or
  Windows named pipe, owner-only discovery, auth token, JSON frames, protocol
  v5).

The local payload cache is indexed by object ID. WinFSP has no extended
attribute support. The [shared VFS](../../crates/studiofs-vfs/src/vfs/misc_ops.rs)
already serves the read-only `user.studiofs.scratch` marker from
[ADR 0014](0014-local-only-scratch-layer.md).

## Decision

### Per-path state

The four path states describe this mount's outbound work at sample time.
They use the meanings of the [health classifier](../../crates/studiofs/src/diagnostics/model.rs)
at inode scope. A volume verdict alone cannot classify a path. For example,
an upload for another inode can keep the volume `pending` while this file is
`synced`.

| Path state | Health `outbound` | Evidence for a tracked path |
|---|---|---|
| `error` | `failed` | A sticky upload error for this inode (`sync_failed`) takes precedence. |
| `local` | `pending` | The file is `LocalOnly`, `Uploading` or `PublishReady`, or there are dirty writer bytes, local dirty payloads, dirty attributes, overlay rows or outstanding publication for this path. |
| `synced` | `synchronized` | Fresh, consistent evidence confirms publication to the selected shared backend. All applicable payloads are complete in S3. A regular file is `Published` with matching content epochs. No local work above remains, including metadata for the version. |
| `unknown` | `unknown` | The mount lacks trustworthy evidence to decide. A missing input or `status_unavailable` blocks confirmation. |

Use the [health validity rules](../diagnostics-sync-health.md#precedence-and-actions)
for sample identity, time, restart, reset and conflicts. Only a fresh live
observation for the matching mount with a known generation and shared backend
can confirm publication. A retained success cannot. Preserve known failure
and pending evidence in that order, even when other evidence is missing.
Without either, a degraded or fatal metadata lifecycle or unreadable input
leaves the path `unknown`. Show unavailable counts as unknown (JSON `null`).
Never render `unknown` as `synced` or zero pending. An empty queue cannot
prove success.

Optional JSON `detail` reuses [VFS reasons](../../crates/studiofs-vfs/src/vfs/metrics.rs)
for [health phases](../diagnostics-sync-health.md#phase-evidence) and errors.
The existing design reserves `local-only` for exclusions.

| `detail` | Meaning |
|---|---|
| `pending_writes` | Writer data or dirty local state awaits `staging`. Accepted bytes can still be in memory. |
| `uploading` | `upload` is pending, including queued, active and retrying uploads. |
| `publishing_metadata` | `metadata_publication` is pending for uploaded content, including `PublishReady`. |
| `metadata_sync_pending` | `metadata_publication` awaits shared acknowledgement, including a rename or chmod with no payload upload. |
| `sync_failed` | The inode has a sticky upload failure. |
| `status_unavailable` | Required synchronization evidence is unavailable. |
| `local-only` | Scratch, ignored and trash entries are excluded from publication. They report `local` and are skipped by barriers. This exclusion has no outbound phase. A tracked `LocalOnly` file still needs publication. |

Under the [local-first contract](../local-first-rust-contract.md#4-flush-fsync-and-close),
`accepted_writes` records local acceptance. A flush or final release can
return before a redb commit. Observed `local_durability` reports disk sync
activity and cannot certify a particular write. The caller's `fsync` boundary
depends on cache mode. None of these operations waits for publication.

Observed `s3_completion` alone cannot confirm `metadata_publication` to
PostgreSQL or a Redis-compatible backend such as Valkey. Connection health
(`metadata_service`) and this mount's `inbound` catch-up are independent of
outbound publication. Peers see changes after applying them. Neither a
`synced` observation nor a successful barrier guarantees peer catch-up or
replaces an orderly unmount.

### Mounted process only

The CLI asks the mounted process over the diagnostics channel. Only that
process sees live writer and upload state. Both commands exit 3 for an
unmounted volume. There is no offline redb fallback. Classification reads
local state, takes locks singly in `lock_order.rs` order and takes no
file-session permit. It never probes a service or forces publication.

### Byte counters

- `logical_bytes` reports the locally visible size.
- `pending_bytes` counts local dirty payloads plus queued upload objects for
  the inode.
- `cached_bytes` sums `payload_len` for the inode's objects present in the
  local payload index. A packed object shared with other files counts in
  full. JSON output indicates this with
  `cached_bytes_granularity: "object"`. Computing it costs one per-inode graph
  scan plus one index lookup per object. There is no inode-to-object cache
  index.

Non-regular inodes report zero for all three. A known zero payload count
can coexist with pending metadata. It cannot establish `synced`.

### Directory aggregation

A directory's own status covers only its own metadata. Recursive aggregation is
done on demand by the mounted process for CLI and IPC requests, never inside a
FUSE callback and never cached.

- Walk the local serving view (overlay over base) iteratively, yield between
  directories and honor cancellation. Enumeration must leave payloads, cache
  recency and prefetch demand untouched.
- Report symlinks without following them. Distinguish visible entries from
  unique inodes. Count each inode once for state counts and byte sums, even
  with hard links. Two different inodes can each count the same packed object
  in full, so summed `cached_bytes` cannot measure unique physical usage.
- Skip scratch, ignored and trash subtrees and report them as `skipped`.
- Stop at the requested node budget (default 1,000,000). Report `truncated`
  and an `unknown` aggregate. Partial counts cannot certify the whole tree.

### Barrier snapshot

`studiofs wait-synced` waits for one target, `synced`, for a snapshot taken
when it starts.

- For each regular file in scope, the snapshot records `local_content_epoch`.
  It also records the volume metadata watermark `local_event_end`.
- Require `durable_cursor >= local_event_end` using the captured end. This
  covers metadata-only changes and can include unrelated earlier metadata.
- Also require `published_content_epoch` at or past each captured epoch and
  durable shared acknowledgement of its finalization metadata. For example,
  an upload can finish after the cursor reaches the original watermark.
  [Finalizing that epoch](../../crates/studiofs-vfs/src/commit.rs) can then
  add metadata to the journal. The barrier must still wait for that
  publication, even if the local lifecycle already reads `Published`.
- Follow captured inodes through rename and unlink. Only deletion before
  publication with no remaining obligation (`DeletedBeforePublish`) releases
  the inode from the wait. A missing name alone proves nothing.
- Later independent writes and new files do not extend the snapshot. Do not
  keep replacing the watermark with the current journal end.
- Data that exists only in open handles' write buffers is not included and is
  not flushed. The barrier reports the number of such handles as a warning.
  The `write`, `flush`, `fsync`, and release durability contracts are
  unchanged.
- A sticky upload error on a recorded inode ends the wait with an error.
- Metadata service degradation or S3 unavailability is a progress reason.
  Keep waiting for proof until the caller's timeout.
- The wait is driven by notifications on epoch finalization and on
  `durable_cursor` advance, with a deadline. It uses no fixed sleeps.

### IPC

IPC v6 adds two distinct [request tags](../../crates/studiofs/src/diagnostics/protocol.rs).
The shapes below omit the existing authentication field. Neither request
extends `Health`, `RuntimeSummary`, `RuntimeSnapshot` or `RecentEvents`.
Sync health v1, runtime snapshot v2 and runtime stats v1 retain their own
schemas. Routine [health collection](../diagnostics-sync-health.md#local-evidence-reader)
must remain bounded and independent of path walks and barrier waits.

Keep existing v5 requests working in both directions. The current
[collector](../../crates/studiofs/src/diagnostics/collector/transport.rs)
requires an exact discovery version and matching session version. Simply
advertising v6 would break v5 discovery. Compatibility must cover discovery,
session identity and actual requests. A new path request against a v5 mount
must report unsupported. Persisted formats stay unchanged. Under the
[client support window](../persisted-format-compatibility.md#scope-and-binding-decisions),
supported 0.2.x peers (from 0.2.5 on PostgreSQL and 0.2.7 on Valkey) and
earlier 0.3.x peers retain mount, read, write and delete access.

- `PathStatus { path, recursive, node_budget }` returns per-entry results and an
  aggregate. Page large results within the existing frame limit.
- `WaitSynced { path | token, node_budget, step_timeout }` takes the snapshot on
  the first call and returns an opaque token. Each call waits at most a short,
  server-capped step (default 5 s), then returns progress or a final result.
  Progress includes remaining inode and byte counts, metadata watermark gap,
  `skipped`, unflushed handle count and reasons. A zero gap alone cannot
  finish the wait. Final results are `synced`, `error` or `truncated`.
  Snapshots live on the server with a TTL and a per-mount limit and hold no
  locks. Unknown or expired tokens and mount loss give typed errors.

For both requests, resolve paths relative to the mount root, reject escapes
and leave a final symlink unresolved. Verify the volume and mount session
through owner-only discovery and authenticated IPC. Run requests on IPC
workers outside platform callback threads.

### CLI

- `studiofs status <volume> --path <relpath>` or
  `studiofs status --path <absolute path inside a mount>`, with `--recursive`
  and `--json`. Recursive output shows state counts and a bounded list of
  entries other than `synced`. Use `--all` for the full list. JSON includes
  `schema_version`, `truncated` and `skipped`. Output without `--path` is
  unchanged.
- `studiofs wait-synced <path> [--timeout <duration>] [--json]
  [--node-budget <n>]`. Continue with the same token without client sleeps.
  Progress and the unflushed-handle warning go to stderr. JSON emits one
  final object with the result, counts, `skipped` and reasons.

  | Code | Meaning |
  |---|---|
  | 0 | synced |
  | 1 | other error |
  | 2 | timeout |
  | 3 | not mounted, or the mount went away during the wait |
  | 4 | sticky upload error in the snapshot |
  | 5 | node budget exceeded |

### Xattr contract (stage 2)

- Read-only virtual attributes `user.studiofs.sync_state`,
  `user.studiofs.logical_bytes`, `user.studiofs.cached_bytes`, and
  `user.studiofs.pending_bytes`, with the same literal names on Linux and
  macOS. Values are ASCII without a trailing newline. Numbers are decimal.
- Directories report only their own state. There is no recursive xattr.
- The whole `user.studiofs.` prefix is reserved, including
  `user.studiofs.scratch` from ADR 0014. Reserved names are hidden from
  `listxattr`, so `cp -a`, `rsync -X`, backups, and xfstests such as
  generic/020 do not see them. `setxattr` and `removexattr` fail with `EPERM`.
  Stored xattrs that already use the prefix are shadowed. Other `user.*`
  names are unaffected.
- The intercept lives in the shared VFS xattr path, so Linux FUSE, macFUSE,
  and FSKit (if shipped) behave the same. Reads never take the xattr mutation
  path or a file-session permit. They take locks singly in `lock_order.rs` order.
- Byte values are memoized per inode in a bounded LRU for about one second and
  cleared on inode change, so a size probe and the following read return the
  same value. `sync_state` is always computed fresh.
- WinFSP has no xattrs. Windows uses the CLI.

### Scope and non-goals

- Stage 1 is `status --path` and `wait-synced`. Stage 2 adds the four status
  xattrs.
- Finder Sync and Explorer badge overlays are out of scope. The IPC requests
  are versioned so a later integration can use them.
- Offline inspection, peer visibility, and an `--until` choice of earlier
  stages are out of scope.

## Consequences

Scripts get a deterministic barrier with stable exit codes that does not hang
on files that keep changing. Status reads cost a few lock acquisitions and redb
reads per inode, and recursive requests are bounded and run off callback
threads.

The volume-wide metadata watermark can make a barrier wait for unrelated
metadata changes made before it started. A per-inode event index would require
a schema change and a write on every event. It is outside this decision.

`cached_bytes` can overstate per-file residency for packed objects.

Users need documentation to discover names hidden from `listxattr`. Any
stored `user.studiofs.*` xattr becomes inaccessible through this mount.

## Acceptance

- Stage 1 requires a mounted `studiofs-e2e` scenario on Linux FUSE and WinFSP,
  plus a macFUSE smoke run. Reuse the scenario with disposable PostgreSQL
  and one of Valkey or Redis OSS, each with S3.
- Stage 2 requires a mounted xattr scenario on Linux FUSE and macFUSE, with no
  regressions in the xfstests xattr subset.
- FSKit counts only once FSKit support ships.
