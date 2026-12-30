# Read-only BYOS attachments and mixed-client safety

The per-volume compatibility exception for [SFS-1178](https://linear.app/valandreev/issue/SFS-1178)
was approved on 2026-12-29. Shipping 0.3.6+ builds advertise both BYOS
capabilities and support explicit, irreversible per-volume activation via
`studiofs mupdate` on both PostgreSQL and Valkey while preserving all
mixed-client fencing, conflict recovery, and snapshot root placeholder
safeguards. The `test-byos` Cargo feature remains strictly test-only for
fault-injection hooks and disposable contract harnesses; release profiles refuse
to compile it and packaging rejects any binary carrying its marker.

## Explicit, irreversible volume activation

The [support window](../persisted-format-compatibility.md#scope-and-binding-decisions)
continues unchanged for ordinary volumes, including other volumes on the same
server. Only a volume explicitly selected for BYOS may require BYOS-capable
0.3.6+ clients for all operations. No automatic activation on upgrade, mount,
discovery, first attachment or session expiry. Shipping 0.3.6+ builds advertise
both BYOS capabilities and writer level 2, and require the explicit guarded
`studiofs mupdate` cutover sequence to activate BYOS on a volume. The Cargo
feature `test-byos` is restricted to fault-injection hooks and disposable test
harnesses; release profiles refuse to compile that feature and packaging rejects
a binary that contains its marker.

An offline 0.3.0 or 0.3.5 writer can report local success creating a name
that another peer has attached. Even an empty read-only directory is unsafe.
Removal and replacement can be authorized by the parent. There is no legacy
projection. Stop incompatible mounts before cutover. An unreachable old mount
can continue local IO, but its writes must never reach the shared namespace.

Use [ADR 0018](0018-version-identities-and-capability-model.md) and the
[existing policy](../../crates/studiofs-meta/src/volume_protocol.rs).

1. Expand and migrate `byos.namespace.v1` and `byos.history.v1` separately.
   These inert declarations confer no binding authority. Do not create a root
   or store attachment data during preparation.
2. Require explicit acceptance of offline fencing even with no sessions.
   Retain the normal blockers for incompatible live sessions, local pending
   work, lag, maintenance and missing checkpoints. A future operator command
   must pin the selected UUID and expected epoch, verify stopped cache and
   payload readiness, and display the irreversible boundary before commit.
3. Activate both capabilities together for read, write and maintenance.
   Advance one epoch and set floor 2 with the requirements and audit record
   in the [PostgreSQL transaction](../../crates/studiofs-meta/src/pg_engine/volume_protocol.rs)
   or [Valkey compare-and-set](../../crates/studiofs-meta/src/redis_engine/cutover.rs).
   Re-read after ambiguous replies. A stale epoch or a level-1 publisher
   fails the atomic version advance even after obtaining a new lease.
   Reject missing read authority at admission and replay, and missing
   maintenance authority before destructive work.
4. Keep both requirements forever, even after the last detach. Namespace
   protection and retirement history each require writer support.
   The published 0.3.0 and 0.3.5 single-feature Deactivate can remove a
   lone unknown capability. With this pair either removal leaves a required
   non-baseline writer, so their check_update refuses floor 1 and their
   maximum excludes floor 2. This protects normal client operations, not
   direct administrative rewrites of the database.
5. On refusal preserve redb, journals, staged bytes, upload state and
   acknowledgements. Stop the old client. A capable recovery client must
   validate both histories and reconcile pending work against active and
   retired identities before publishing. Quarantine conflicts for explicit
   recovery. Never clear a cache, acknowledge discarded work, or replay a
   stale name claim blindly.

The debug client advertises both capabilities and writer level 2. The
existing session and maintenance fences remain in force. The fixture
activation helper takes a disposable volume, with no operator cache selection.
It is unsuitable for user volumes.

## Binding and authority

Both backends implement the [same transitions](../../crates/studiofs-meta/src/shared_metadata/byos.rs). A volume maps canonical `(parent_ino, name)` to
one active descriptor with fresh attachment UUID, dedicated root UUID,
monotonically allocated volume generation, S3 configuration reference (bucket
or bounded prefix) and opaque credential reference. Never reuse identities or
wrap counters. Detach compares the exact identity, retires it permanently and
releases the slot. Reconnect at that path is a new attach. An ordinary tracked
ancestor rename carries the binding by inode and changes inherited access.

Require a writable live mount, current mutation authority and effective
[`ReadWrite`](../../crates/studiofs-vfs/src/vfs/acl.rs) on the parent for
both operations. Use the existing principal and inheritance rules. No admin
role. Serialize local namespace changes during validation, require a published
parent and resolve aliases against the committed view. Reject pending conflicting
local edits. Reject volume root, invalid names, occupied or equivalent names,
Trash, Scratch, discard, virtual parents and nesting at any depth. Check both
local classification and shared ancestry. Never replace a file or directory.

## Online commit and conflict contract

Submit `Apply(request_id, expected_head, expected_revision, operation)` only
online. Never enqueue an offline journal intent. Resolve ambiguous replies by
request ID and identical operation digest before testing preconditions again.
Return the original outcome on duplicate, reject ID reuse with different input.
Do not install a speculative local binding.

1. Read a consistent published namespace and ACL cut from checkpoint plus
   replay through head H, with attachment revision R. Check the parent, slot,
   principal and identity there. Revalidate live write authority and the
   publication fence at commit. Compare H and R atomically, including any
   independent ACL/authority epochs used by the implementation. On change,
   reread and reauthorize. Never retry detach against a replacement identity.
2. PostgreSQL uses additive volume-keyed tables under the migration lock,
   then one transaction locking metadata_state and the attachment revision
   in publication order. Valkey uses same-volume hash-slot keys and a separate
   validated EVAL, following [`publish_tier_cmd`](../../crates/studiofs-meta/src/redis_engine/lua_library.rs).
   Validate types, bounds and predicates before mutation. Require a single
   indivisible state change including binding/tombstone, generation, ordered
   record (H, R+1), retry receipt and sealed credential install/removal.
   Script isolation alone cannot roll back a partial write. Prove failure
   atomicity before enabling either adapter.
3. The [journal](../../crates/studiofs-meta/src/shared_metadata/replication/journal.rs)
   checks pending events before projection. The [namespace simulation](../../crates/studiofs-meta/src/redb_engine/byos_publication.rs)
   uses ordinary replay's directory merge rules in an aborted local transaction.
   It checks equivalent names, link and rename targets, displaced inodes,
   removals and ancestor moves. A tracked rename carries the slot by parent
   inode. A winning ordinary publication changes H and forces connect to
   reauthorize. A winning attach changes R even when H is unchanged.
4. The [PostgreSQL adapter](../../crates/studiofs-meta/src/pg_engine/shared_adapter.rs)
   checks the prior H and reads R after locking the metadata row. A mismatch
   rolls back the bump. The [Valkey adapter](../../crates/studiofs-meta/src/redis_engine/lua_library.rs)
   uses a separate EVAL on activated volumes. It reuses the frozen v1
   validation and commit functions, resolving duplicate acknowledgements
   before comparing H and the extension header, including initial absence.
   A stale check requires a new selection. Do not stamp an unchecked retry
   at level 2 after lease refresh.
5. The losing client retains its local overlay. Quarantine the conflicting
   journal ranges and dependent names and inodes, then project independent
   work through the normal upload and publication barriers. Never advance
   the contiguous acknowledgement past a held event. Status reports a count
   even after detach. No automatic rename, deletion or resolution is safe.

## Encoding, replay and recovery

* Keep format 7, the policy encoding, wire-1 tags, checkpoint 4 and Valkey registry/library
  unchanged. [Unknown event tags fail decode](../../crates/studiofs-meta/src/events.rs).
  Use a separate volume-scoped v1 stream of length-delimited attach and
  retire records with explicit kind, H, R and descriptor or retired identity.
  The [extension codec](../../crates/studiofs-meta/src/shared_metadata/byos/codec.rs)
  frames canonical Postcard records with `BYO1`, kind, big-endian length
  and SHA-256. Baseline replay sees no attachment tags, dentries or synthetic
  inodes. Policy gates access. Before the first connect the extension may
  be absent. Missing previously observed state, gaps, unknown encodings or
  mismatched cuts suspend projection and publication pending verified resync.
* Background refresh catches up ordinary replay and accepts an extension
  image only when its H matches the local cursor. PostgreSQL stores a
  checkpoint and ordered tail in separate volume-keyed tables. Valkey stores
  a bounded string with a fixed-width revision header, checkpoint and tail.
  Each image contains active descriptors, retired identities, generation
  high-water mark and retry receipts. Compaction folds the tail independently
  of ordinary event pruning. No baseline checkpoint can clear a binding.
* The [optional projection](../../crates/studiofs-meta/src/shared_metadata/byos/local.rs)
  installs redb tables together at verified (volume, H, R). `byos_v1_roots`
  maps slots to attachment IDs, `byos_v1_records` stores descriptors or retired
  identities, and `byos_v1_state` carries the cut, generation, receipts and
  checksum. `byos_v1_retirements` records the exclusive local journal end
  when a retirement first becomes visible. Earlier claims require recovery
  even if both transitions happened offline. Later work may reuse the slot.
  Check a stale create even when normal directory merging would drop it and
  redirect private children to a new owner. If an old parent has disappeared,
  hold its pending edits without blocking unrelated work.
  A mount refreshes attachments before serving. A direct engine caller
  that writes a long-freed name before its first refresh cannot distinguish
  that work from a stale offline claim. It can get a durable false hold.
  Synchronize first. Never guess freshness from an empty local journal.
  The optional redb table `byos_v1_recovery` maps byte keys to postcard
  records. Key 0 holds quarantined and completed half-open journal ranges.
  Key 1 records local-only completions. Their rows still protect draft
  bindings from foreign apply and cannot be reclaimed as shared writes.
  Before dispatch, key 2 records the expected version, ordered event digest
  and source ranges for each part of the single outstanding publication.
  The shared head comparison reserves consecutive versions if the request
  succeeds. Replay requires the same publisher, version and digest before
  recovering a lost acknowledgement. It never infers an acknowledgement
  from later edits with equal bytes. A crash before the durable dispatch
  record cannot have sent the request. One redb transaction commits the
  replay position, completed ranges and retirement of the dispatch record.
  Keep the whole held operation for recovery. A separate parent `SetAttr`
  that records a child change has no authority over peer edits. Identify
  these rows from intact writer groups, including after pruning and reopen.
  Reconcile them at discovery, replay and restart against the replicated
  base, preserving real pending or held edits. Local link counts include
  private directories. When publishing around a hold, derive link counts
  from shared directory entries at each selected operation. An activated
  publisher keeps the three mkdir or rmdir rows in a single replay batch.
  A peer can stop between batches and must see the count for the children
  visible at that version. A rename already carries its parent updates
  in one event. A sibling or ancestor rename queued before catch-up
  carries its namespace changes and times without republishing stale
  permissions or ownership. Likewise, the attribute row for a queued
  directory xattr carries a ctime change only. On local restart and
  self-acknowledgement, recount both ends of a directory rename in the
  writer's merged view. Refresh held rename timestamps from the shared
  base without erasing explicit pending edits.
  Use ordinary replay semantics to count shared children. A concurrent
  mkdir can merge with a peer directory through lowercase lookup without
  Unicode normalization. A rename destination is exact and may create a
  case sibling. Resolve the rename source by identity when its spelling
  differs. For a moved alias, count the canonical directory's children
  and keep its owner and permissions. Use the latest surviving attributes
  of that canonical inode before the move, including earlier operations
  in the same publication. Fall back to the replicated base only when
  there are no earlier projected attributes. Ignore the losing alias's
  discarded edits, including their timestamps.
  For rmdir, honor both the inode
  removal and the exact name removal that survive alias resolution. A
  stale removal may therefore unlink a replacement at the same key.
  On an activated volume, close the replay batch after a directory
  replaces another directory. Replay resolves each rename against the
  batch's final namespace. Finishing the replacement first lets serving
  retire the displaced entry before the new directory moves again.
  Consecutive batches can still be applied in one page and one local
  transaction.
  The attachment reservation key is unsuitable for counting these names.
  A held range pins the volume acknowledgement. Already published siblings
  can complete and their rows can be pruned. Ordinary volumes create none
  of these tables and keep their existing redb layout.
* Disable new connects first if necessary. Keep disconnect available to
  authorized capable clients, retain all receipts and retired identities,
  and never deactivate either required capability after activation.
* Portable dump/load must pair the same cut across backends and require a
  BYOS-aware importer for extension-bearing dumps. Refuse lossy export,
  unsupported target or overwrite. Restore protected roots without credentials.
  Backup captures descriptors and retirement state only for this feature.
  Never import object inventory. Keep even sealed secrets out of replication,
  redb, checkpoints, dumps and diagnostics. SFS-1182 owns the separate bound
  credential store and on-demand access. Missing credentials give a typed
  error and still permit disconnect without provider access.

## Projection and isolation

SFS-1181–1183 expose completed S3 objects through scoped listing, stat and
conditioned range reads only. Inherit parent ACL on every access including
cache hits. NoAccess hides, ReadOnly and ReadWrite permit reads. Use virtual
inodes disjoint from tracked, scratch and ignored ranges. Ignore rules cannot
reclassify roots. Reject all content, attribute and namespace mutations,
including cross-boundary moves, with EROFS or STATUS_MEDIA_WRITE_PROTECTED.
Read-only flush and fsync are harmless. Keep provider calls outside locks and
mount startup. A kernel may refuse a change by mode bits with EACCES first.

One mount worker installs verified states. A first directory access waits for
one bounded provider listing. Listing entries take their size from that listing,
not from one metadata request per object. An unreachable metadata service
suspends views after a grace period, contradictory metadata at once.

SFS-1188 keys handles, caches and in-flight results by attachment ID and
generation. Serialize final delivery with detach apply, invalidate parent and
entry caches, bypass native file-data caching, drop credentials and deny new
opens and stale reads including warm hits. Reclaim inaccessible chunks
asynchronously. Reattach never redirects handles. Partitioned peers cannot
observe retirement until replay. Returned bytes and provider keys are outside
detach's control.

The [snapshot manifest](../../crates/studiofs-meta/src/snapshot/root_manifest.rs)
binds volume, snapshot ID, H and R to parent, name, attachment UUID, root UUID
and generation. On `studiofs smount` these names remain unavailable placeholders
even after detach or reattach. External mutable objects are never snapshotted.
No live provider lookup or bytes. Exclude external content from logical and
hot quota, tiering, backup, snapshot creation/cleanup, fsck, Janitor, GC and
destroy. No source copy, write or delete, including during disconnect.

## Evidence required before activation

Start each change with a failing focused test, then rerun it and regression
controls. The [validation matrix](../local-first-validation-matrix.md#external-attachment-gate-adr-0024)
records focused evidence. The [Linux client test](../../crates/studiofs/tests/byos_fence_test.rs)
checks published 0.3.0 and 0.3.5 binaries on each backend. It verifies ordinary
read, write, rename and remount, then disconnects one peer from metadata,
waits for lease expiry and activates a disposable volume. After reconnect
the old client cannot advance H or remount. The capable client recovers
a sibling while keeping the conflicting bytes and reporting quarantine.
A publisher may reuse its verified image after a fresh revision check.
The backend still compares H and R atomically. Only a definite rejection
allows a bounded retry after releasing the replication lock. A lost reply
requires catch-up before sending another batch.
The following broader release gates still apply.

1. Run published 0.3.0 and 0.3.5 peers on PostgreSQL and Valkey before,
   during and after attach, including remount, stale offline create, rename
   over target, ancestor deletion and mixed pending batches. Prove ordinary
   volumes stay read/write. On selected volumes prove admission, publication,
   maintenance and rollback refusal, retained work and safe capable recovery.
2. Share backend tests for both race orders, ACL revocation, authority loss,
   reserved paths, duplicate/lost replies, interrupted commits, unchanged H,
   checkpoint pruning, old checkpoint writers, redb reopen, non-BYOS rollback,
   bidirectional portable restore, missing credentials and stale generations.
3. Use the registered backend-matrix scenario with bounded state barriers for
   warm and in-flight detach, reconnect and native invalidation. Assert zero
   external maintenance calls, placeholder-only snapshots, quota exclusion
   and secret-free artifacts with controlled fixtures.
