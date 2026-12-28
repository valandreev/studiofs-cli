# Manual tier policy and provider observations

[SFS-1243](https://linear.app/valandreev/issue/SFS-1243) records the manual
Stage A contract. Implementation and mounted acceptance are pending.
[Provider qualification](../sfs-1242-provider-qualification.md) remains open
for expiry and exact residency. Automatic placement stays disabled.
See the [validation matrix](../local-first-validation-matrix.md#tier-policy-gate-adr-0023).

## Decision

A volume can opt into manual placement without a hot target. An operator maps
desired tiers to verified operations on the existing S3 endpoint. A user can
request a tier for a file, set a directory default, explicitly apply it to
existing descendants, reset a selection, inspect progress or request a supported
temporary restore. Keep the same paths, immutable keys, checksums, encryption,
publication and GC rules. Tiering never copies over a key, deletes data, adds
a namespace or needs credentials for the provider's destination.

### Policy and identity

- Store a revisioned volume mapping and optional inode policy. Distinguish
  default (no manual preference), hot protection and a selected cold mapping.
  Record whether the selection was explicit or inherited. On creation capture
  the parent's effective default, including for new directories. Subsequent
  parent edits and renames leave existing selections intact. Reset clears
  the selection to volume default. A reset or removal of a tag cannot undo a
  completed transition. A hot request on cold data protects against further
  demotion and reports any unmet placement. A temporary restore has a deadline.
- Hard links share the inode policy. Link creation cannot reassign it. A new
  content generation keeps the policy but needs fresh placement evidence.
  Overwrite by rename preserves the incoming inode's policy. Never transfer
  intent by path reuse. For older writers lacking a proven creation-time
  parent revision, leave inheritance unresolved and protect the data. Never
  infer permission to demote from today's parent.
- Use authenticated mounted diagnostics and the local serving view from
  [status](0016-per-path-sync-status-and-barrier.md) and
  [search](0021-mounted-metadata-search.md). Honor ACLs and mutation authority.
  Keep search and sync status meanings unchanged. For explicit recursion,
  preview scope and conflicts. Preserve and report explicitly selected descendant
  policies, including hot protection. Change those selections only by targeting
  the inode directly. Walk in bounded batches, never follow symlinks,
  deduplicate aliases and report skipped, failed and truncated work. Revalidate
  membership and revisions on resume. Cancel stops new work. Report committed
  changes and provider work already in flight. A live walk can miss changes.
- Resolve each stable published generation to its actual
  [canonical payload keys](../../crates/studiofs-data/src/object.rs), including
  legacy objects or individual fragments. Protect dirty, unpublished, ambiguous
  and locally newer data. Exclude scratch, trash traversal, markers, internal
  metadata, snapshot manifests and external sources. Account for all retained
  references, including snapshots, before demotion. An explicit hot reference
  wins across shared slices and packed objects. Any manual choice takes
  precedence over automation. Unresolved references, incompatible mappings
  or incomplete authority block movement. Never expose hidden references.

### Provider boundary

Qualify each operation separately for the endpoint, release, bucket mode,
rule and class. Recheck when configuration changes. An unconfigured volume
keeps ordinary uploads and reads. No automatic cold writes. A fresh manual
class selection needs verified immutable publication and immediate original-key
full and range access for every supported reader. Otherwise publish normally
and report unsupported placement. Existing data requires an identity-preserving
native transition. No generic same-key migration is qualified.

| Operation | Scope of available evidence |
| --- | --- |
| Ordinary S3 | RustFS 1.1.0 accepted STANDARD and REDUCED_REDUNDANCY writes and reads and up to ten tags. Neither class accepted restore. This establishes no cold semantics or support on another endpoint. Archive classes requiring restore before GET cannot serve transparent mounted reads and are excluded. |
| RustFS named tier | Only the tested unversioned S3 tier configuration supports the narrower manual evidence. Require an operator-managed transition-only rule restricted to the volume payload prefix and reserved tag, correct size eligibility and no conflicting or destructive policy. Never PUT the tier name as a class, edit lifecycle rules, or call the destination directly. |
| Manual selection | Tag eligible published keys only. Preserve unrelated tags and metadata. Reject collisions, exhausted tag slots and unsafe concurrent tag replacement. Require exclusive tag update authority or verified conditional updates. Read back the result. Removing the owned selection stops future requests where possible. Reconcile late completions. |
| Reads and recall | Keep the [existing authenticated full and range path](../../crates/studiofs-data/src/store.rs) through the original key and normal cache. A miss may incur remote latency, fees or failure. Surface ordinary read errors. Explicit temporary recall and renewal require provider support. Never restore an entire file on a one-off read. |

### State and failure handling

Report desired mapping and revision, work state and latest provider evidence
separately. Bind observations to volume, provider configuration, canonical key,
published generation, available version or validator, encoded length and sample
time. An ETag alone cannot establish content integrity. Preserve original
verification. A path with mixed fragments reports the breakdown and incomplete
coverage. Never promote partial observations to a file-wide success.

| Evidence | Permitted report |
| --- | --- |
| Policy committed, tag accepted or job queued | Requested or pending. Show transitioning only on a provider signal. No confirmed movement or space credit. |
| Matching full HEAD | Report the observed class. On the qualified RustFS configuration an omitted standard class denotes STANDARD and the named tier indicates completed transition. A class alone cannot establish absence of a local copy. |
| Restore accepted or ongoing | Requested or restoring respectively. Coalesce duplicate work. A completed HEAD with valid future expiry reports temporary restoration while retaining the cold class. Reobserve renewal. |
| Deadline reached | Report deadline passed and current copy state unknown until revalidated. Never infer reclamation from a clock, missing response or successful GET. |
| Unsupported, stale, partial, conflicting, missing or denied | Distinguish unsupported operation, unknown observation and failed request with a redacted reason. Preserve dated prior evidence separately. Timeout may leave a completed side effect. Observe before retry. |

Fence work by volume, mapping and policy revisions, inode identity and published
generation. Recheck references and authority before dispatch and result commit.
Discard stale results, reconcile ambiguous outcomes and never promise cancellation
of a provider operation already accepted. Bound concurrency, bytes, requests,
deadlines and retries with backoff. Pause on lost authority. Keep network work
outside locks, foreground callbacks and ordinary metadata reads. No new
publication or restore wait in write, flush, fsync or release.

### Shared compatibility

Follow [ADR 0018](0018-version-identities-and-capability-model.md),
[shared ports](0019-backend-neutral-shared-metadata-protocol.md) and the
[Valkey protocol](0020-redis-compatible-metadata-keyspace-and-protocol.md).
Use the same versioned optional records, atomic revision checks, stale-write
rejection and restart semantics on PostgreSQL and Valkey. Commit before
invalidation, use notifications as hints and reconcile missed changes.
Preserve policy across unrelated writes, replay, checkpoint pruning, restart
and dump/load. Observations can be rebuilt and start unknown after loss.
Never append incompatible fields to strict formats, change baseline events,
raise ordinary capability requirements or open redb from a second process.

The [support window](../persisted-format-compatibility.md#scope-and-binding-decisions)
starts at 0.2.5 for PostgreSQL and 0.2.7 for Valkey and includes earlier
0.3.x peers. They retain
mount, remount, read, write and delete access without tier awareness. Missing
or newer tier capabilities disable tier operations only. If an old writer or
maintenance operation can erase policy or break reads, block feature activation.
No additional requirement on an existing mount.

Keep optional tier capabilities outside the safety-critical `event.`,
`payload.` and `checkpoint.` namespaces. Keep Valkey's `P:{global}:layout`
and `studiofs_meta_v1` frozen while 0.2.7 or 0.2.8 is supported. Follow
ADR 0020's same-connection `WAITAOF 1 0` durability gate for durable writes,
including any compatible `EVAL` extension. Include new per-volume keys in
destroy cleanup and account for them in dump/load.

## Observed hot payload bytes remain unknown

An eventual **logical** observation would sum each distinct current canonical
payload key's encoded S3 length once when the provider confirms hot service,
including an active temporary copy. It measures bytes of payload, independent
of file length, local cache, physical allocation, redundancy, billing or free
space. It cannot replace logical quota. Today return unknown (JSON null).

RustFS 1.1.0 [LIST](https://github.com/rustfs/rustfs/blob/1.1.0/rustfs/src/app/bucket_usecase/list_objects.rs#L414-L438)
offers discovery, size and class. RestoreStatus was absent even when requested.
Use an un-ranged [HEAD](https://github.com/rustfs/rustfs/blob/1.1.0/rustfs/src/app/object/head.rs#L720-L741)
for length, [effective class](https://github.com/rustfs/rustfs/blob/1.1.0/rustfs/src/app/object/shared.rs#L965-L977)
and [restore metadata](https://github.com/rustfs/rustfs/blob/1.1.0/rustfs/src/app/object/head.rs#L909-L916).
The two restored test keys contributed 4,205 + 131,072 = 135,277 B of
confirmed readable payload during isolation. Both retained the remote class.
[Read routing](https://github.com/rustfs/rustfs/blob/1.1.0/crates/ecstore/src/bucket/lifecycle/bucket_lifecycle_ops.rs#L5729-L5746)
uses [expiry metadata](https://github.com/rustfs/rustfs/blob/1.1.0/crates/filemeta/src/fileinfo.rs#L1732-L1740).
[Cleanup](https://github.com/rustfs/rustfs/blob/1.1.0/crates/ecstore/src/bucket/lifecycle/bucket_lifecycle_ops.rs#L5112-L5158)
is separate. Headers cannot prove physical reclamation. Cluster inventory
and prefix totals missed the restored increment.

Only after qualifying restore, renewal, actual expiry and the meaning of
absent headers could bounded reconciliation support a time-stamped logical
estimate. Page the exact volume payload prefix, reconcile with published and
retained identities including untagged older writes, and HEAD each unique key.
Bound each pass and persist progress with its configuration and scan interval.
Revisit changes, expiry boundaries and overlapping pages. Require matching
identity, length and fresh complete coverage. Do not add aliases, duplicate
pages or remote copies twice. Keep pending work and unknown keys separate.
Invalidate totals on gaps, races, stale samples or restart without a valid
baseline. LIST plus HEAD spans time and cannot provide an atomic snapshot.

## Deferred automatic target

[SFS-1251](../sfs-1251-protection.md) permits storing an optional shared,
revisioned per-volume `--hot-quota` planning target, off by default. Saving
a target grants no authority to activate automatic placement, now or after
an upgrade. Reject activation until Stage A acceptance, immediate read-through,
trustworthy residency including expiry, safe coordination and explicit approval
are all present. A logical estimate alone does not unlock it. Never reject
writes or promise physical headroom. With those gates met, one fenced coordinator
would reconcile old and new writes, reserve for bursts and pending recalls,
demote only eligible less-used unprotected payloads above target and stop below
a lower watermark. Repeated foreground demand could recall selected fragments
within budget and cooldown. Respect manual cold intent, yield to foreground
work and pause on stale evidence or lost authority. No credit for pending
demotions. No automation is authorized here.

Before implementation confirm with the owner the mapping and tag ownership
convention, treatment of unprovable old-client inheritance and whether any
future observed logical estimate suffices for a soft target. Until then retain
manual-only scope and defer automation for provider evidence.
