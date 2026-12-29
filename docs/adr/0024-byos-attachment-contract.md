# Read-only BYOS attachments and mixed-client safety

The per-volume compatibility exception for [SFS-1178](https://linear.app/valandreev/issue/SFS-1178)
was approved on 2026-12-29. **Public activation and connect remain blocked
on both backends.** The rest of this attachment design is proposed.

## Explicit, irreversible volume activation

The [support window](../persisted-format-compatibility.md#scope-and-binding-decisions)
continues unchanged for ordinary volumes, including other volumes on the same
server. Only a volume explicitly selected for BYOS may require BYOS-capable
0.3.6+ clients for all operations. No automatic activation on upgrade, mount,
discovery, first attachment or session expiry. Shipping builds do not
advertise these capabilities. Only test builds with the Cargo feature
`test-byos` can perform the cutover. Release profiles refuse to compile that
feature and packaging rejects a binary that contains its marker.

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
   stale name claim blindly. Block publication until this recovery exists.

The internal proof exercises policy and backend fences only. Before public
use, independently resolve the foundation review, implement capable session
and writer stamps, require the activated policy inside every binding mutation
and restore, prove pending-work recovery, and pass native isolation gates.
No provider access or user-facing connect is authorized by the policy proof.

## Binding and authority

SFS-1179 owns one shared_metadata state machine and contract suite. SFS-1180
implements the same port. A volume maps canonical `(parent_ino, name)` to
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
3. Every ordinary publisher must serialize against that same state. Evaluate
   the complete namespace effect including aliases, replacement, links,
   recursive removal, directory merges and moves into excluded trees. If
   create wins, attach fails occupied. If attach wins, reject the conflicting
   claim or destructive ancestor operation without losing dependent edits,
   blocking independent writes or exposing a second owner. Preserve a valid
   tracked ancestor move. A new-client head comparison like the
   [tier check](../../crates/studiofs-meta/src/pg_engine/shared_adapter.rs)
   solves only the attach side of this race.

## Encoding, replay and recovery

* Keep format 7, the policy encoding, wire-1 tags, checkpoint 4 and Valkey registry/library
  unchanged. [Unknown event tags fail decode](../../crates/studiofs-meta/src/events.rs).
  Use a separate volume-scoped v1 stream of length-delimited attach and
  retire records with explicit kind, H, R and descriptor or retired identity.
  Reuse the event codec machinery behind a separate decoder. Never emit
  these tags, a dentry or a synthetic inode into baseline replay. Negotiate
  v1 by probing the extension header (volume UUID, schema, revision, floor)
  during existing background sync. Absent on an unexpanded volume means
  disabled. Unknown, missing previously observed state, gaps or mismatched
  cuts suspend projection and control operations pending verified resync.
* Sample both heads consistently on catch-up, including when H is unchanged.
  Apply records at H in revision order before ordinary H+1. On reconnect
  recheck authority and catch up before serving cached external data. Use
  existing replay wakeups and periodic reconciliation. No foreground remote
  dependency for ordinary IO. Preserve newer local edits on collision.
* Pair the unchanged [serving checkpoint](../../crates/studiofs-meta/src/snapshot.rs)
  with a separately versioned extension image at the same volume and cut
  (H,R), containing active descriptors, retired identities and generation
  high-water mark. Retain a reconstructible image and ordered tail across
  pruning. A legacy checkpoint cannot erase the extension. For an unpaired
  bootstrap require a consistent current full extension image and ordinary
  replay to its H before projection. Never infer detach from absence.
* Optional redb tables `byos_v1_roots` (slot to identity), `byos_v1_records`
  (identity to descriptor or tombstone) and `byos_v1_state` (volume, cut,
  generation floor) update together with replay progress. Rebuild from a
  verified cut on mismatch. No layout bump or table creation on ordinary
  volumes. Preserve existing local rollback there. Disable new connects
  first, retain disconnect and protection until all roots retire, preserve
  receipts and retirement history through recovery. Never strip active state.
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

Capture only root placeholders at the snapshot cut. On aware `smount` they
remain unavailable even after detach or reattach. Legacy views omit them.
No live provider lookup or bytes. Exclude external content from logical and
hot quota, tiering, backup, snapshot creation/cleanup, fsck, Janitor, GC and
destroy. No source copy, write or delete, including during disconnect.

## Evidence required before activation

Start each change with a failing focused test, then rerun it and regression
controls. These are future gates. No runtime behavior is claimed here.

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
