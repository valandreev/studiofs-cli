# Architecture Overview

The canonical mounted-IO contract lives in
[local-first-rust-contract.md](./local-first-rust-contract.md).
This page summarizes the same architecture at system level.

The canonical PostgreSQL lifecycle and replay contract lives in
[pg-sync-contract.md](./pg-sync-contract.md). It separates local serving
readiness, remote catch-up, and read/write authority.

Persisted-format boundaries and the 0.2.5 forward-compatibility policy live in
[persisted-format-compatibility.md](./persisted-format-compatibility.md) and
[ADR 0018](./adr/0018-version-identities-and-capability-model.md).

The backend-neutral shared metadata protocol and capability contracts live in
[shared-metadata-protocol.md](./architecture/shared-metadata-protocol.md) and
[ADR 0019](./adr/0019-backend-neutral-shared-metadata-protocol.md). The files a
future non-PostgreSQL backend must implement, with a layering diagram, are
listed in [backend-adapter-guide.md](./architecture/backend-adapter-guide.md).
The Redis-compatible metadata keyspace and atomic transaction protocol live in
[redis-metadata-keyspace-protocol.md](./architecture/redis-metadata-keyspace-protocol.md)
and [ADR 0020](./adr/0020-redis-compatible-metadata-keyspace-and-protocol.md).

## System Design

StudioFS mounts S3-compatible object storage as a local-first filesystem with a
Rust-native chunk/slice/payload-object data plane.

Core principles:
- Foreground metadata operations read and write local `redb`; the local `redb`
  view is the only metadata authority used by mounted foreground IO.
- PostgreSQL is the bootstrap source, ordered replication bus, checkpoint
  store, and shared-lock authority when cross-client file locks are enabled.
- File payloads live in immutable payload objects addressed by chunk-relative slices.
- Encryption-at-rest is a remote object-store boundary contract documented in
  [encryption-at-rest-contract.md](./encryption-at-rest-contract.md): local
  cache/runtime payloads stay plaintext, while remote payload fragments are
  encrypted before S3-compatible storage upload.
- Transport encryption is a separate link contract documented in
  [transport-encryption-contract.md](./transport-encryption-contract.md):
  S3-compatible endpoints honor the operator-selected `https://` or `http://`
  scheme, PostgreSQL carries shared metadata and active volume key material,
  and PostgreSQL transport follows the shared `connect_studiofs_postgres`
  policy.
- Runtime visibility is split into writer state, the local metadata view, and
  asynchronously replicated shared state.
- The UUID-scoped cache root itself is the runtime boundary of the current
  local cache backend.
- Remote visibility switches atomically at the file-version boundary after
  payload upload, metadata publication, and peer apply.

## Mount admission and revocation

Before native attachment, every shared mount authenticates to PostgreSQL or
a Redis-compatible controller and reads the UUID of its configured volume
under a deadline. A local root, a saved client slot or a previously verified
storage marker cannot substitute for this check. Local-only volumes and
offline administrative opens retain their existing behavior.

After admission, a controller outage leaves local serving in place. The
replication worker checks access with a fresh connection on its session
heartbeat so pooled connections cannot indefinitely hide account changes.
For live mounts, only a rejected login on that connection or an explicit
denial of the volume UUID read triggers graceful unmount. A snapshot mount
repeats admission on its own heartbeat and also unmounts if the controller
successfully reports a different or missing volume UUID.

If the controller denies a subscription,
the listener retries and polling continues. Denials of individual commands or
publications remain operation errors. Shutdown preserves unpublished metadata
and payloads for replay after an authorized remount.

## Workspace Graph

```text
studiofs (CLI)
  ├── studiofs-meta       local metadata + PostgreSQL delta sync
  ├── studiofs-data       S3 object I/O + object format
  ├── studiofs-cache      local cache backend + upload runtime
  ├── studiofs-vfs        filesystem core
  ├── studiofs-linux-fuse Linux libfuse3 low-level bridge
  ├── studiofs-macfuse    macOS native bridge
  ├── studiofs-winfsp     Windows bridge
  └── studiofs-e2e        real mounted E2E runner
```

Future deterministic simulation work is scoped in
[deterministic-simulation-architecture.md](./deterministic-simulation-architecture.md).
That layer is planned as a seed-reproducible logical multi-client test surface
for metadata replication, object upload, publication, cache/replay, and
invariant validation. It does not replace Contract/Core checks or real mounted
E2E validation.

## Metadata Architecture

`PgMetaEngine` keeps a local metadata view and a replication path:

- a valid local `redb` view becomes serving-ready before remote catch-up
- a fresh client selects a compatible published checkpoint with a replayable
  tail
- bounded steady-state sync exchanges ordered delta pages through `event_log`
  toward a frozen target version
- local reads resolve against local `redb` only, then converge toward newer
  foreign state through invalidation and replay
- crash recovery rebuilds pending local state from local metadata and
  upload/replication bookkeeping
- persisted `MetaEvent` rows use a versioned, explicitly tagged envelope;
  readers accept both the historical postcard ordinal payload and the current
  envelope, while unknown versions and event kinds fail closed
- each PostgreSQL-backed root registers one durable per-volume inode namespace
  and one payload namespace during bootstrap, then reuses the persisted paired
  allocator state on later mounts instead of minting a fresh pair on reconnect
- foreground inode and object IDs advance their local redb counters without
  steady-state PostgreSQL calls; `client-slot:<slot>` remains only the
  replication identity used for self-batch detection

The rollout gate is operational: upgrade every client that can read or
write the shared event log to a build containing the dual-read codec before
allowing a client with the new writer to publish events. Older writers remain
readable during that window, but older readers cannot consume the new envelope;
the minimum reader version for new writes is therefore the build that introduced them.

Core invariants:
- opening local metadata does not require replaying remote history
- serving readiness, catch-up progress, and read/write authority are separate
  lifecycle observations
- fresh clients remain read-only until their frozen startup target and required
  write authority are both available
- checkpoint lag is governed by an explicit bounded policy
- finite remote history is recovered through checkpoint rebootstrap or a
  recoverable degraded read-only state
- local-only destruction does not require PostgreSQL or S3
- local `size` and local slices may be ahead of peer-visible replicated state
- the writing mount keeps newer local state ahead of foreign replicated state
- foreign apply updates replicated/base tables and must not clobber newer local
  authority state
- ordinary restart/reopen recovers pending convergence without requiring local
  metadata wipe + `discover`

## High-Level Mutation Flow

1. App calls a VFS mutation.
2. Accepted bytes enter the file writer, chunk writer, and slice writer page
   buffers.
3. Same-mount reads observe the accepted bytes through writer state.
4. Frozen slices finish through `CachedStore` staging and local slice metadata
   commit.
5. `flush(ino)`, `fsync(ino)`, and last-handle release force the required local
   slice/cache boundary for the inode or handle.
6. Background workers upload immutable payload objects from the cached-store
   backlog to object storage.
7. Publication emits the new file version only after the referenced objects and
   metadata line up.
8. Other clients converge later through PostgreSQL invalidation/replay and
   local apply into their own `redb`.

## Read Resolution

Reads resolve data in this order:
1. active writer state for the current mount/handle
2. local slice metadata in `redb`
3. local cache / object-store fetches supplying the payload objects needed by
   the selected slice view
4. zero-fill for holes

Metadata lookups are served from local `redb`; PostgreSQL is not part of the
foreground read path.

On Linux, adaptive page-cache participation is decided per file handle.
Read-only handles of stable generations, and locally dirty ones without an
open writer, let the kernel own readahead; direct or memory-bypassed
handles retain VFS prefetch. A generation identity built from content epoch,
logical size, and the ordered resolved-slice graph prevents `keep_cache` from
reusing stale content. Writer opens and inode invalidation synchronously retire
that generation before any kernel invalidation is queued.

## Cache and Upload Runtime

- `studiofs-cache` provides the single cached-store pipeline for writer pages,
  local staging, cached reads, pending-upload queueing, upload helpers, and
  pending-upload pinning.
- The current disk layout lives directly under `<cache-root>/**`; the
  UUID-scoped cache root itself is the runtime boundary.
- Upload is a background payload data plane seeded from cached-store staging and
  startup replay. Publication is a separate control-plane step that flips remote
  visibility at file-version granularity after payload readiness is confirmed.

## Local-Only Scratch Layer

Temporary build artifacts, editor scratch files, and macOS AppleDouble (`._*`)
sidecars matched by `.studiofsignore` rules (or built-in defaults) live in a
mount-local scratch layer backed by non-replicated `redb` tables
(`scratch_inodes`, `scratch_dentries`, `scratch_overlay`, `scratch_xattrs`,
`scratch_symlinks`, `scratch_conflicts`, `scratch_orphans`) and the local
payload cache:

- Entry class (`Tracked` vs `Scratch`) is decided once at `create`, `mkdir`, or
  `symlink` time using cached per-directory compiled rules and stored with the
  entry; `lookup` never re-evaluates ignore rules. Every descendant of a scratch
  directory is scratch.
- `lookup`, `readdir` (merging tracked and scratch children in deterministic
  byte order for stable offsets), `getattr`, `setattr`/truncate, `read`
  (including unflushed writer pages), `write`, `flush`, `fsync`, `release`, and
  `xattrs` behave like ordinary files, with ACL enforcement inherited from
  tracked ancestors.
- Scratch entries expose the read-only virtual xattr `user.studiofs.scratch`
  (`"1"`, omitted from `listxattr`).
- Scratch operations emit zero `event_log` rows and zero S3 upload submissions.
  Payload objects of unlinked scratch files are reclaimed once the last open
  handle closes; `rmdir` on a tracked directory containing scratch children
  returns `ENOTEMPTY`.
- Same-class scratch renames stay scratch. Tracked entries renamed to a
  matching name inside a tracked parent stay tracked. Moving a tracked entry
  into a scratch directory removes its old tracked name for peers and retains
  its bytes locally. A missing local payload or a subtree over the configured
  entry limit causes `EXDEV`. Hardlinks touching a scratch inode or directory
  also return `EXDEV`.

## Mounted Benchmark Engine

- The internal `cli::benchmark_engine` module is the reusable entry point for
  mounted filesystem benchmarks. It accepts mounted runtime metadata, workload
  parameters, and returns the existing benchmark report schema.
- `studiofs bench` and `studiofs devbench` both call the mounted engine instead
  of reimplementing workload planning, latency sampling, phase aggregation,
  profiling artifact collection, JSON reporting, or mounted observability
  capture. `bench` keeps the public workload fixed; `devbench` keeps the
  developer tuning flags.

## Concurrency Model

- Tokio owns async upload/fetch/background work.
- Local locks protect VFS/cache hot structures, with explicit lock ordering for
  shared subsystems.
- PostgreSQL `batch_version` ordering drives cross-client metadata convergence.
- Per-file writer and per-inode session coordination keep
  write/flush/fsync/release boundaries ordered without forcing synchronous
  remote publication into the foreground path.
- Linux asynchronous writes use sequence-number watermarks: `flush` and
  `fsync` wait only for earlier writes to the same inode, and `release` closes
  admission for its file handle and waits only for that handle's predecessors.
