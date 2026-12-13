# Cache System

This page describes the cache subsystem under the canonical mounted-IO contract
in [juicefs-local-first-rust-contract.md](./juicefs-local-first-rust-contract.md).

The cache subsystem (`studiofs-cache`) provides the single JuiceFS-equivalent
cache/object pipeline centered on `CachedStore` plus the local cache backend.

## Runtime Scope

Runtime components:

| Component | Modules | Role |
|---|---|---|
| Local cache backend | `payload_layout`, `payload_index`, `payload_store`, `startup_recovery` | Persistent local payloads + lifecycle/index state |
| Local-backend contract | `local` | Backend-agnostic trait used by VFS read/write/upload paths |
| Cached-store runtime | `cached_store`, `upload_queue`, `upload_stage` | Writer pages, staging, cached reads, pending-upload queue, upload helpers, pinning, and runtime metrics |

## Cache budget admission

Single puts and batches share a byte budget within each local backend runtime.
A batch reserves space for all writer blocks first, then admits downloads in
input order using the remaining space. Downloads can trigger eviction but never
wait for uploads. Scratch payloads bypass this budget.

Reservations count alongside committed index bytes until publication or failure.
When a reservation ends, other admissions refresh their index snapshot before
using the released space. The reservation mutex is released before index reads,
eviction, upload waits, and payload I/O.

Budget eviction pages through `eviction_order`, a derived redb table whose
candidate links cover uploaded, evictable, non-scratch objects. Changes update
it in the same transaction as the payload row and original `access_order` links.
The reserved key `u64::MAX` records completion of the initial build. Sequence
allocation cannot return this key, and candidate scans and bounds exclude it.

Normal writable restarts check two markers without walking the payload or
access tables. After pruning scratch links and building the derived table,
the same transaction leaves `scratch_excluded_from_access_order` at zero.
On a downgrade, 0.2.5 through 0.2.7 run their idempotent scratch migration
once and set that counter to one before accepting writes. The next upgrade
therefore reconciles tracked links even if a legacy upload changed eligibility
without changing bytes, counts or access order. A missing readiness row also
forces reconciliation. Read-only status leaves both markers untouched.
The index format and payload row encoding are unchanged.

A pass stops at the highest candidate sequence observed when it starts.
Planned bytes only size deletion batches. The runtime rechecks eligibility
under the mutation stripes, credits actual removals and continues through the
page when another writer or pin prevents reclamation.

Read descriptor misses open outside the shard lock. Both descriptor caches
check the shard generation again before admitting the result. Removal also
invalidates after unlink to discard handles reopened during deletion.
Before a batch intent exists, each staged entry owns its temporary file.
A failed write or sync cleans up the partial file, and a staging failure drops
the completed entries from all workers.

## Physical filesystem headroom

The existing mount maintenance worker checks the filesystem containing the
configured cache root, with at least 30 seconds between attempts. Reads, writes,
and diagnostic snapshots do not query filesystem space. This policy is separate
from the configured cache budget's 90%/80% eviction watermarks: a small cache can
still reclaim downloaded data when other applications fill its host filesystem.

A cache payload write that fails with a full-filesystem or quota error
(`StorageFull`/`QuotaExceeded`, e.g. `ENOSPC`, `EDQUOT`, `ERROR_DISK_FULL`) only
sets a flag; the next maintenance tick then samples immediately instead of
waiting out the 30-second interval. The write error is still returned unchanged.

Below 10% available capacity, a pass aims toward 11% to avoid oscillation. Each
pass examines at most 512 access-order rows and removes at most 128 objects and
64 MiB of logical payload (one larger indivisible object may exceed that byte
limit). A cursor continues the scan on later intervals. The existing eviction
mutex and mutation gates serialize removals and recheck eligibility.

Physical pressure removes only unpinned, uploaded, evictable payloads downloaded
from the published remote view. Dirty, pending, staged, uploading and locally
originated payloads remain intact, including local uploads that may still await
metadata publication. Active readers retain their open file handles. Insufficient
eligible cache is reported without a destructive fallback or suppression of
normal disk-full errors.

Scratch payloads (ADR 0014) use the same object files with a `Scratch` origin.
They are never evictable, never pending upload, and excluded from the cache
budget through a separate `scratch_bytes` counter. They are also excluded from
the `access_order` index so budget and physical-pressure eviction passes do not
scan them; opening an older cache index prunes any pre-existing scratch links
from `access_order` once on startup. A scratch batch writes its
files durably before the index row commits. It is rejected with `StorageFull`
when the cached sample shows available space below the 10% reserve; admission
never samples the filesystem, and no sample admits the write. Maintenance
publishes a low sample with outcome `reclaiming` before scanning or removing
payloads. Scratch admission uses that sample until a fresh measurement arrives.

The native sampler follows the cache location, including secondary volumes and
directory links. Windows uses actual filesystem capacity and quota-limited
caller availability. Unix uses `statvfs` capacity and `f_bavail`, including its
reserved-block restrictions; `statvfs` does not guarantee per-user quota reporting.
Separate caches on one filesystem observe its shared availability independently.

After a successful removal, maintenance samples again: removed logical payload
bytes do not prove physical bytes were released. Open handles, sparse files,
snapshots, delayed accounting and concurrent external allocations can prevent
recovery. Both sampling failures and continued pressure wait for the next
interval. The reserve is best-effort and cannot guarantee 10% free space.

`LocalPayloadBackendRuntime::physical_space_status()` exposes the last successful
sample's age, available/total/reserve bytes, last pass's removed logical payload
bytes and outcome without I/O. Structured maintenance logs report recovery,
sampling/eviction failures and pressure limited by the scan bound or protected/
exhausted cache. Native mounted low-disk acceptance is separate from deterministic
policy tests; the User Manual rollout update remains gated on that validation.

## Snapshot v2 Artifact Cache

Snapshot v2 immutable metadata artifacts use the configured snapshot cache
root with the compact layout:

```text
<cache-root>/<compact-volume-uuid>/<snapshot-component>-<sha256>.redb
```

The UUID has its hyphens removed and the volume-name prefix is omitted from
the snapshot component to keep Windows paths below the path-length budget.
The full SHA-256 digest remains part of the filename and is the cache identity
for the immutable artifact.

This layout replaced the older
`<cache-root>/metadata/snapshots/volume-*/name-*/uuid-*/snapshot-*.redb`
layout. Existing files in the legacy directory are not imported into the new
index and are not evicted by the Snapshot v2 cache session; they are safe to
remove manually after confirming no older StudioFS process still uses them.

## Architecture

```text
                ┌────────────────────────────┐
                │        CachedStore         │
                │ (cache + upload runtime)   │
                └───────────┬────────────────┘
                            │
          ┌─────────────────┴──────────────────┐
          │                                    │
   ┌──────▼────────┐                  ┌────────▼─────────┐
   │ Writer pages  │                  │ Upload Queue     │
   │ + pin tracking│                  │ (staged payloads │
   │               │                  │  + startup replay)│
   └───────────────┘                  └──────────────────┘
                            │
                            ▼
                ┌────────────────────────────┐
                │ Local cache backend        │
                │      (UUID cache root)     │
                └────────────────────────────┘
```

## Metadata Lookup Caches

In addition to payload-object caching, VFS keeps bounded metadata lookup caches:

- `DentryCache` for `(parent ino, name) -> child ino | negative`
- `PathShortcutCache` for full-path shortcut resolution
- `AttrReadCache` for read-through inode attributes with TTL

These share one generic two-tier implementation (`TwoTierCache`) with
cache-specific `CachePolicy` hooks.

## Startup Recovery

On backend startup, reconciliation runs before serving reads/writes:

1. Default (`lightweight`) mode replays single/batch put and removal intents,
   removing final payload files only when their index row is absent. It also
   removes orphan temp files under `tmp/**`. Both fast and durable writes stage
   there so an interruption before the put intent leaves a recoverable file.
   Lightweight recovery also prunes dirty/uploading index rows that
   point to missing payload files. Indexed payloads and their upload-stage
   hardlinks survive regardless of upload lifecycle state.
2. Lightweight mode removes unindexed final payloads only at paths named by
   put or removal intents. Optional full sweep
   (`STUDIOFS_LOCAL_PAYLOAD_STARTUP_RECONCILE_MODE=full`) additionally removes
   stale index rows and scans for orphan payload files, including historical
   orphans and shard temporary files without a put intent. Lightweight startup
   does not enumerate the payload object tree.
3. VFS startup replay scans local metadata and durable local payload state,
   restores upload-stage links for live unpublished objects, and rebuilds the
   runtime pending-upload queue.

Reconciliation is scoped to the runtime root and does not mutate unrelated
files under `<cache-root>`.
Fast cache mode retains its existing no-fsync guarantees.

The put-intent directory is created once when the payload store opens and must
remain present while the backend is open; Durable mode syncs its parent before
writes begin. On the successful same-device path, a
Durable put syncs the payload temp file and the intent temp file, with three
directory barriers for the intent, source temp, and destination payload
directories. The `durable_mode_keeps_per_put_sync_barriers` regression measures these barrier
calls; on Windows, directory barriers are intentionally no-ops. Fast mode writes
the intent without adding file or directory syncs. A failed index commit retires
its intent only after confirming payload removal; a Durable single-put rollback
adds a fourth directory barrier to persist deletion first. Batch rollback adds
one barrier per distinct touched payload shard, including when another unlink
fails; any error retains the intent. These operation counts do not establish mounted
throughput or wall-clock cost.

Single and batch index failures share this rollback path. Payloads with an
existing index row are retained; only unindexed outputs are removed. Failed
index checks, payload removal, or directory barriers retain the intent for
startup recovery and produce a rollback warning. Object IDs identify immutable
content: retrying or rehydrating the same bytes may reuse an ID, while changed
content requires a fresh ID.
Runtime mutation gates serialize conflicting puts, rollback, deletion and
upload/pin transitions. Batches acquire unique gates in stable order, budget
admission precedes publication gates, and eviction rechecks eligibility while
holding the gate. The fixed 64 gates bound memory; colliding IDs may serialize.

Single and batch store errors after payload rename retain the committed files
and intent; startup uses the index to preserve committed data and remove
unindexed outputs. Failed intent creation removes uncommitted staged files.
The startup report counts final orphan files removed by intent replay in both
Lightweight and Full modes, and the repair log includes resolved intent count.

Single removal, batch removal and eviction persist a final-path intent before
removing index rows. Intent creation failure leaves the index, files and runtime
pins intact. Index errors leave files and runtime pins untouched and retain the
intent: a redb commit error may arrive after the index changes became durable.
Startup checks actual index ownership before removing any file.
After successful index removal, unlink errors propagate to
the caller and retain the intent; the index no longer advertises those payloads.
Batch cleanup attempts every unlink, logs each non-NotFound failure with its
object ID, path and OS error, and returns the first error. NotFound is
idempotent, including for a never-created payload shard. Durable mode syncs the
intent before index removal and each touched payload directory before retiring
it; Fast mode adds no sync barriers. Failed directory barriers also retain the
intent. Callers can retry removal immediately, and lightweight startup retires
outstanding markers while preserving any payload that has since been reindexed.
Removal of IDs absent from both the index and disk skips intent persistence,
index writes, unlink and directory barriers under the mutation gates. Each
removal chunk shares one index read snapshot and still clears runtime pins,
access touches and cached read handles. Dangling symlink paths continue through
normal deletion.

Batch removal runs in chunks of at most 32 IDs, each with its own gates and
intent, and stops at the first failed chunk. Deleting a multi-gigabyte file
covers every gate; holding them for the whole removal stalled concurrent
materialization of new writes for more than a second. Earlier chunks stay
removed after a failure, and a retry of the whole batch is idempotent.
Presence-check errors propagate rather than being treated as absence.

Reads only enqueue access touches. An owned `studiofs-access-touch` thread
commits them to the index in batches (128 IDs or 250 ms) and is joined before
the final forced flush on drop. Committing on the read path put a redb write
on whichever read crossed the threshold and stalled it for tens of
milliseconds. Eviction and `sync_data` still force a synchronous flush.

On Windows, after a payload is committed, the bounded read-descriptor cache retains the
read-capable handle that wrote its staging file. A read of that newly materialized
payload can reuse the handle without opening the final path again. The handle
keeps its actual I/O mode, and a displaced entry closes outside the cache shard lock.
The default Windows writer is buffered, so every read of a payload stays buffered
while its handle is retained, even under the unbuffered read policy; that can
duplicate payload and mounted-file pages. Later cold opens use unbuffered reads
where supported. Batched staging retains handles for at most the existing
read-cache capacity, keeping temporary open descriptors bounded. Entries beyond
that bound, cache evictions and restarts still require a cold open. Other platforms
keep their existing read-open behavior. Staging file creation and renames are not
covered by this retention.

Outstanding markers are
replayed only before startup begins serving operations; a successful live retry
can leave an older marker until the next startup.

Recovery is deliberately bounded by the local durability boundary. Bytes that
only lived in writer memory before `flush`, `fsync`, close/release, or another
local-sync barrier may be discarded by a crash. Bytes already staged into the
local payload backend plus metadata graph remain locally readable and can be
uploaded/published later without requiring PostgreSQL or object storage to be
available during local recovery.

The zero-IO status snapshot reports startup recovery with counters for
replayed staged bytes, queued uploads, discarded memory-only bytes, orphan dirty
payload cleanup, and unreferenced warm-payload cleanup.

Upload completion and cancellation retain the local payload's inode ownership
until reclamation. Every five seconds, local maintenance sweeps inodes with a
terminal upload since their last completed sweep, so an idle mount does no
namespace work, and reclaims objects absent from the local base, overlay and
recovery graphs. An inode with an open handle stays deferred until release, so
a long-lived writer's displaced objects remain until it closes or the mount
stops. Maintenance try-acquires the same exclusive inode session as stale-upload
cleanup and skips a busy inode rather than queueing ahead of its readers. It
preserves live extents, queued uploads and pins, skips reclamation while
prefetch holds a payload snapshot, drains admitted volatile metadata, and makes
metadata removal durable before deleting dirty payload bytes; one recheck and
sync covers up to 64 inodes. Upload-stage links are removed before the payload
backend, in batches of at most 32 objects; failed cleanup retains candidates for
retry. Shutdown joins maintenance, which stops between inode batches, and runs a
final sweep over every candidate after a successful metadata barrier, bounded by
the shutdown metadata flush timeout. Crash leftovers and whatever that budget
misses use startup cleanup. This maintenance performs no PostgreSQL queries or remote
deletion; immutable payloads retained by remote snapshots remain in object
storage and follow the existing remote retention protocol.

## CachedStore Responsibilities

`CachedStore` is the canonical cache/object-store pipeline owner for the mount
runtime. It is intentionally focused on:

- writer-page ownership, slice/block staging, cache hits, range/full-payload
  rereads, and payload lifecycle
- pending-upload pinning near upload boundaries
- runtime pending-upload queue bookkeeping
- upload helpers used by the background uploader
- runtime metrics used by `status`

Upload queue ownership is unique by object ID. Single and batch submissions
reserve a pin before worker dispatch, then retain it only for a new accepted
entry. Ignored submissions and newer-epoch updates release their provisional
reference; updates, retries and rebases retain the existing owner's pin.
Completion or cancellation releases that pin only when the operation matches
the current entry. Closed-channel rollback preserves any prior owner, and
dirty lifecycle state remains protected independently of runtime pins.

The uploader claims due pending descriptors in bounded pages. Ready, delayed
and active uploads share a scheduling window of twice the effective worker
count. Future retries and initial upload delays remain in the authoritative
pending index until due, leaving window slots available for fresh ready work.
The worker refills free slots after dispatch or completion and wakes at the
earliest pending deadline without requiring another external channel wakeup.
Deleted inodes bypass deadline eligibility so cancellation still drains in
bounded pages. Admission rotates across inodes and through object IDs within
each inode; a frozen sweep boundary prevents continuous arrivals or requeued
low IDs from starving earlier work. Paging preserves cancellation and pin
ownership. Normal ready refills dispatch directly; cancellation-only pages
yield cooperatively.

Writer pending-upload bytes count each accepted staged object once. Accepted
updates replace that object's byte contribution; ignored and closed-channel
submissions preserve prior accounting. Staged submission and terminal removal
share the accounting mutex so completion cannot outrun byte registration or
remove a newly accepted owner's contribution.
Backend provisional pin acquisition and compensation run outside that accounting
lock. Queue submission samples its resulting depth under the queue lock, keeping
per-attempt counts and peak observations without a second queue lock acquisition.

Durable local payload state lives in the cached store plus local metadata; the
mount must not create a second foreground payload pipeline.

## Operational Notes

- Runtime local payload durability and lifecycle state come from cached-store
  staging, backend persistence, and index state.
- Upload intent is seeded from staged payloads and startup replay; the
  in-memory upload queue is intentionally rebuilt from durable cache and
  metadata state after restart.
- Upload workers read committed payloads through `CachedStore` local payload
  sources: hot upload buffer, upload helpers, or local backend fallback.
- `studiofs status` reports local cache layout/index/payload health and the
  dirty/staged/upload counters needed for JuiceFS comparison.
