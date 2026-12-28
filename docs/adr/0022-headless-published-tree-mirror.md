# Headless backup mirrors the current published tree

Status: proposed for 0.3.5 (SFS-1259). The commands below describe the
[planned workflow](../roadmap.md). The [validation gate](../local-first-validation-matrix.md#headless-backup-gate-adr-0022)
tracks implementation evidence separately.

## Context and decision

A metadata dump cannot supply file bytes. A StudioFS snapshot still needs
its payload store. A disaster-recovery operator needs files that remain
readable after disconnecting StudioFS, its controllers and object storage.

On a separate Linux host or in an unprivileged Docker container, use a
dedicated persistent client directory and an independently provisioned
destination. Run `studiofs discover <volume>` with the existing required
`--meta` connection argument, then `studiofs backup <volume> <target>`.
Keep the service running for initial copy, ordered updates and periodic
reconciliation. Neither command needs a mounted source, FUSE device,
native bridge, elevated capabilities, tray or dashboard.

The result is a one-way mirror. Each completed file comes from one verified
published generation. Different files can reflect different publication
times. Once publication settles and dependencies recover, eligible paths
converge. A busy path can lag independently. A confirmed deletion propagates.
There is no volume-wide snapshot, exact freshness guarantee, history,
reverse sync or metadata restore. Ordinary output and temporary copies
contain **plaintext** even for encrypted sources. The operator controls
directory access, disk encryption and any independent target-side history.

## Source authority

1. Reuse [discovery](../../crates/studiofs/src/cli/discovery.rs) to install a
   compatible serving checkpoint. Use private, exclusively owned per-volume
   redb state. Persist a local backup role marker separate from writable
   client state. Refuse a conflicting role or owner, even on restart. Never
   open the same redb twice. Bypass fresh writer registration, client slot
   allocation and heartbeat. Keep all session progress local. Bind the
   immutable volume UUID on first use. Check it, protocol compatibility and
   current read authorization on start, reconnect and before accepting
   destructive work. A reused volume name cannot rebind a mirror.
2. For PostgreSQL and Valkey or Redis OSS, expose only the read operations
   of the [shared ports](../../crates/studiofs-meta/src/shared_metadata/ports.rs)
   for volume/protocol, compatible checkpoint, head and ordered event pages.
   Reuse [replay](../../crates/studiofs-meta/src/shared_metadata/replication/replay.rs)
   for local atomic apply. Notifications only trigger catch-up. Never start
   mount writers, allocator registration, publication, checkpoint production,
   Janitor, locks or retention leases. No source metadata or object writes,
   access-time updates, hot recall, GC pin or Janitor pause. Keep existing
   [client compatibility](../persisted-format-compatibility.md), shared formats,
   publication and [foreground IO](../local-first-rust-contract.md) unchanged.
3. At a validated head, walk the replicated published namespace locally in
   bounded pages. Preserve complete event batches and a contiguous replay
   position. Use a consistent local read for each binding and its generation.
   The [mounted walker](0021-mounted-metadata-search.md) includes dirty state.
   Reuse cursor mechanics only. Exclude local overlays, pending creates,
   scratch, ignored platform entries, private/virtual trees, trash, snapshots
   and external BYOS origins. Respect current ACLs. Hidden or inaccessible
   entries never prove removal.
4. Bind each raw relative path through its parent/name chain to inode and
   kind. Track binding changes through replay, including unlink/recreate
   and ancestor moves. Identify content by volume UUID, inode, published
   content epoch, published length and ordered resolved base spans (logical
   range, immutable object ID and offset, or hole). Compare a stable digest
   of that mapping if stored compactly. Size, mtime and replay position
   alone cannot identify a generation. Use the [schema resolver](../../crates/studiofs-meta/src/schema.rs)
   with no overlay on a validated published base. Require published payload
   references. Reject incomplete graphs before interpreting gaps as holes.
   Distinguish a published empty file from an unpublished create.

## Access and configuration refresh

Resolve the backup ACL principal as for a mount. An explicit `--principal`
overrides `STUDIOFS_PRINCIPAL`. Trim the effective value and default to
`*` when unset or blank. Bind it durably with the volume UUID and target.
Refuse to resume under a different principal, including a lost override.
Apply existing inherited ACL and wildcard rules to the published view.
Root `NoAccess` blocks the mirror. Subtree denial suspends affected work
and invalidates coverage there. Preserve the last good replica and output.
Recheck access before commit and rebuild affected coverage after recovery.
Neither ACL loss nor controller or object-store authentication failure
authorizes removal. Report these failures separately.

S3-only `umeta` changes emit no replay event. At every periodic reconcile
and on object-store authentication or endpoint failure, call the read-only
`resolve_volume` even if the head is unchanged. Before adopting refreshed
settings, verify the bound UUID, storage identity (including bucket and
data prefix), current read authority and authorized endpoint configuration.
Use only validated settings for retries. On failed validation or controller
access, suspend affected work without falling back to stale credentials,
another endpoint or a different volume. Keep credentials and connection
strings out of the manifest, diagnostics and errors.

## Durable progress and convergence

Keep a private persistent manifest outside the output tree, bound to the
source UUID and destination identity. Record the last verified destination
identity and generation per path, pending obligations, scan coverage and
input cursor separately from the replica's applied position.

- Capture a starting cut for initial traversal. Retain intervening changes
  and catch up through a checked ending head. Repeat periodically to repair
  missed or damaged output. Skip verified unchanged files. A page limit,
  corrupt entry, access error, gap or interrupted scan leaves coverage
  incomplete. Keep the previous baseline. After pruning, rebootstrap from a
  compatible checkpoint and rebuild coverage before resuming removals.
- Commit coalesced work for all affected bindings (including both rename
  endpoints and hard-link aliases) before advancing the input cursor.
  If local apply runs ahead, recover from retained events or reconcile.
  Replay alone never acknowledges a copy. Use bounded queues, paged scans,
  limited concurrent streams and backpressure. Retry with bounded backoff
  and fair scheduling. Persist deferrals across shutdown.
- Treat absence as a candidate only. Require a contiguous authoritative
  published removal or a complete authorized reconciliation with intervening
  changes accounted for, then refresh authority and positively verify the
  old binding is gone and the path has no successor before unlinking.
  Never infer deletion from a missing object, empty result, partial listing,
  stale checkpoint, lost access or outage. A successor requires replacement.
  Revalidate ownership and the expected destination identity. Remove managed
  children first and only empty managed directories. Never recursively purge.
- For a confirmed move, reuse a verified matching destination file by safe
  atomic rename when possible. Otherwise commit the new path before retiring
  the old one. Recheck both bindings, including any displaced destination.
  Defer ambiguous moves and type conflicts without destroying good output.

## Copy and commit

Accept a local filesystem path, including a directory presented to a
container. No FTP, FTPS or SFTP transport. Start with an existing empty
dedicated root and exclusive ownership. Persist and recheck its ownership
marker, directory identity and filesystem/mount identity at restart and
before mutations. Stop on mismatch, unavailable mount or lost state.
Never recreate a missing root on underlying storage. Resolve raw components
relative to trusted directory handles with no symlink following or mount
escape, including during temporary creation, rename and cleanup. Reject
absolute paths, traversal, unrepresentable names and target collisions.
Protect unowned or externally replaced entries. Report conflicts explicitly.

Preserve exact names and empty directories. Export each regular hard-link
alias as an independent readable file. Never follow source symlinks. Report
them and unsupported special entries as incomplete, without materializing
unsafe links. Preserve portable timestamps and safe permission bits where
supported within target policy. Report losses. Do not promise ownership,
ACL, extended attribute or hard-link fidelity, or restore privilege bits.

Stream into a private unique sibling temporary file. Use the
[data store](../../crates/studiofs-data/src/store.rs) bounded payload reader
and existing decryption, decompression and integrity checks. Validate span
bounds and exact logical length, including trailing sparse holes. Only
proven holes read as zero. Bound memory by in-flight objects and pages.
Flush and sync the completed file, refresh through a current authorized
head and compare the full path binding and generation again. Recheck target
identity and atomically replace on the same filesystem. Never unlink first.
Sync the parent where supported and record completion only after successful
commit. Report durability limitations. If safe replacement is unavailable,
leave the prior file intact. A later publication queues another update.

| Observation | Required recovery |
|---|---|
| Binding or generation changed, including when Janitor retired old bytes | Discard the attempt, refresh and queue the newest eligible binding. Process confirmed removals separately. |
| Object missing or invalid for the same confirmed generation | Report source data failure and retry. Never mix generations, synthesize bytes or mark complete. |
| Controller, authorization or object service unavailable | Suspend affected work, preserve the manifest and output, reconnect and revalidate before classifying missing data. |
| Target unavailable, full or unsafe, or write/replace failed | Report target failure, keep pending work and previous good file. Clean only proven owned temporary files under a validated root. |
| Crash after replacement but before manifest commit, or uncertain sync | Revalidate actual output against the intended binding and verified bytes, then finish bookkeeping or recopy safely. |

Expose phase, last completed source cut and lag, pending files and bytes,
retries, incomplete coverage and source/target health. Keep errors redacted.
On shutdown stop intake, persist unfinished work and join workers before
releasing ownership. Never equate a caught-up replica with a complete mirror.
