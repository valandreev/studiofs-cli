# Persisted Formats Use Separate Version Identities And A Per-Volume Capability Policy

Status: Accepted, extended for rolling upgrades.
See the [production identities](../persisted-format-compatibility.md#025-baseline-identities)
and [support matrix](../persisted-format-compatibility.md#030-rolling-upgrade).

## Context before 0.2.5

StudioFS uses one number, `CURRENT_FORMAT_VERSION`
(`crates/studiofs-meta/src/schema.rs:46`, value 6), for the local redb header,
the shared `FormatInfo`, the PostgreSQL `metadata_format_version` column, the
bootstrap checkpoint descriptor, and the publication predicate. Every check is
exact equality. A harmless additive change and an incompatible change look the
same, so the only safe move today is to bump the number and lock out every
older reader and writer at once.

Other boundaries already carry their own versions: event wire version and tags,
serving checkpoint format 4, STFS v2/v3, SFEC v1, payload index format 2 and
entry encoding 3, snapshot artifact format 1, dump version 4, and the
`payload_gc` schema component. They are checked independently and nothing ties
them to a volume's policy.

0.2.5 is the baseline. 0.2.7 adds a Redis-compatible metadata backend and is
the first real successor. The 0.2.5 binary cannot be patched later, so it must
carry every check a successor needs to fence it.

## Decision

### Rolling upgrades through 0.3.x

The support window applies per backend. PostgreSQL starts at 0.2.5 (format 7)
and Valkey at 0.2.7. Throughout 0.3.x these clients, including 0.2.8, must
remain mounted, remount and perform ordinary reads, writes and deletes on
the same volume as 0.3.0. Admission still requires the appropriate capabilities
and access rights. A release string or an empty session list cannot grant
write authority or justify a cutover.

[ADR 0024](0024-byos-attachment-contract.md) records the sole BYOS exception.
Only explicit activation on the selected volume may exclude supported older
clients. Both namespace and retirement-history capabilities stay required
for all roles, including after detach. The generic deactivation rule below
does not apply. Ordinary volumes retain the rolling upgrade contract.

The planned 0.3.0 rollout on format 7 requires no shared-format change.
Replace the binary and remount. The 0.3.0 mount runs no DDL.

For later 0.3.x and 0.N updates, the first upgraded client automatically
applies pending safe, backward-compatible additions at mount or connect.
Recheck and apply missing steps idempotently under the PostgreSQL migration
lock (`MigrationPhase::Additive`) or the Valkey prefix layout lease with an
ownership check at commit. Supported older peers must stay mounted read/write
and be able to remount. Reserve `mupdate` for explicit preflight, recovery
or deliberate cutover. Unsafe or non-additive steps require explicit
`mupdate` cutover and never run automatically.

Valkey expansion requires every supported peer to tolerate the result.
Keep `P:{global}:layout` and `studiofs_meta_v1` frozen while 0.2.7 or 0.2.8
is supported. Their `validate_layout_registry` checks reject unknown or
newer components and changed library checksums.

Each commit must be safe for an
older peer and for retry after interruption. Preserve local journals, pending
payloads, snapshots and the baseline bootstrap and replay path. Rollback to
0.2.8 keeps committed additions. Use the existing [shared protocol](0019-backend-neutral-shared-metadata-protocol.md)
and [Valkey layout checks](0020-redis-compatible-metadata-keyspace-and-protocol.md).

Apply this test before **each** lifecycle phase. If an older client would
reject an optional declaration, misread data or see a writable placeholder,
keep the feature inactive. No automatic destructive migration or switch of
event encoding is part of a rolling upgrade.

### Version identities

Each persisted boundary gets its own identity. A successor changes only the
identity it touches.

| Identity | At the original decision | Owner of the split |
|---|---|---|
| Client release | binary version, not persisted | version identities |
| Shared metadata schema (backend schema components) | `studiofs_schema_components`, only `payload_gc` | migration registry |
| Volume protocol (what writers must speak) | `volume_protocol` policy record plus `metadata_state.write_requirement` | version identities, volume policy |
| Local metadata (redb layout) | shared format number | version identities, local formats |
| Event codec | wire version 1 plus append-only tags | event codec |
| Checkpoint | serving checkpoint format 4, schema 1 | checkpoint format |
| Remote payload object | STFS v2/v3, SFEC v1, codec byte | event codec |
| Local payload index | index format 2, entry encoding 3 | local formats |
| Dump | `dump_version` 4 | dump compatibility |
| Snapshot artifact | format 1, schema 1 | dump compatibility |

Format 7 is the shared format number that `studiofs mupdate` writes when it
adopts a 0.2.x volume. From format 7 on, the format number names
the baseline layout only; later changes move the identities above, not the
format number.

### Capabilities

A capability is a named, versioned feature, for example
`event.volume_settings.v4` or `checkpoint.v5`. Each binary declares the
capabilities it can read, the capabilities it can write, and the
capabilities it can maintain (delete or prune data for). Each volume declares:

- required-for-read: a binary missing any of these must not mount or replay;
- required-for-write: a binary missing any of these must not publish;
- required-for-maintenance: a binary missing any of these must not delete,
  prune, or run GC.

Compression (STFS v3, 64 KiB SFEC frames, `VolumeSettings.compression`) is
part of the 0.2.5 baseline set and is not a separate capability (ADR 0015).

A capability is optional for a reader when the data it adds can be ignored
without changing what the reader serves, for example a new table that only
the successor reads. Only capabilities that pass this test may be exposed
to an older binary as optional.

### Evaluator

One evaluator (`crates/studiofs-meta/src/compat.rs`) decides every
operation. Its inputs are the binary's declared capability sets
(`ClientCapabilities`), the volume requirements (`VolumeRequirements`: shared
format, the three required sets, optional capabilities in use, the schema
components present in the shared backend, and the latest checkpoint
descriptor), and the local identities read from redb and the payload index. The
inputs hold no PostgreSQL types, so the 0.2.7 backend reuses them. The
evaluator is a pure function so it can be tested without a backend and adds no
round trip to a hot path.

It assesses each operation (bootstrap, replay, publication, checkpoint,
maintenance) and reports one overall class: `CompatibleRw`, `CompatibleRo`
(publication refused), `NeedsMigration` (the volume, its shared schema or a
local store must be migrated, for example a format 5 or 6 volume that
`studiofs mupdate` adopts), `UpgradeRequired` (this binary is too old), or
`Incompatible` (no supported path). Every refusal carries a stable
machine-readable reason code (for example `event_kind_unknown`,
`write_capability_missing`, `maintenance_capability_missing`) and a human
action. A refused maintenance operation is reported per operation with
`maintenance_capability_missing`, `schema_component_newer` or
`schema_component_unknown`; it does not change the overall class. Each
operation keeps its worst-class refusal (the first in check order on a tie),
so a pending migration never hides an `UpgradeRequired` or `Incompatible`
reason. Unknown names in any required set are treated as
missing, and write authority comes only from the declared write set, never
from a version range.

Payload object formats (`payload.stfs.v3`, `payload.sfec.v1`) are read
capabilities, so a binary learns about an unsupported payload format before it
reads one. Names in the `event.`, `payload.` and `checkpoint.` namespaces are
safety-critical: an unknown one is refused wherever the volume declares it,
including the optional set.

Boundary decoders report their own typed errors (an unknown event tag, an
unknown checkpoint format, an unsupported dump version, an unknown
`FormatInfo` field); these map into the evaluator's `UpgradeRequired`. A local
redb or payload index newer than the binary maps into `UpgradeRequired`; an
older one that the binary cannot open maps into `NeedsMigration`.

### Per-volume policy and policy epoch

Each volume has one policy record in the shared backend holding the three
required sets, the serving checkpoint format and state schema, the activation
state of every feature (`available`, `compatible`, `required`, `retired`),
and a policy epoch that increases on every change
(`crates/studiofs-meta/src/volume_protocol.rs`).
`init` and `load` write the baseline policy when provisioning a volume.
The PostgreSQL schema baseline creates the policy tables. The downgrade fence writes the
baseline policy for a selected format 5 or 6 volume during explicit adoption.
A policy change moves a feature one lifecycle step. A `required` feature
returns only to `compatible`, and `retired` is terminal. The acting binary
must declare any newly required capability and support any newly selected
checkpoint format and schema. Adding a write capability raises the write
requirement. Lowering it requires the actor to declare all remaining write
capabilities. Returning to the baseline write requirement also requires
baseline writers to support those capabilities. Every change records the
new policy in the same transaction as its audit row. Changing the record
is the Activate step of an Expand–Migrate–Activate–Contract cutover:

1. Expand adds optional schema objects and capabilities. Older binaries keep
   working.
2. Migrate rewrites or backfills data while both formats are readable.
3. Activate adds the new capability to a required set and bumps the epoch in
   the same transaction that raises the per-volume write-requirement field
  . Publication checks that field in the same UPDATE as
   `BUMP_METADATA_VERSION`. Activate never raises `metadata_format_version`:
   readers check it by exact equality, so raising it would lock out 0.2.5
   readers too. From format 7 on that field stays fixed.
4. Contract removes what no supported binary needs. Contract on a database-wide
   object needs agreement from every volume in the database.

### Sessions

Each mounted client and each maintenance actor registers a session with its
client release, declared capabilities, the policy epoch it validated, and a
lease that expires on the server clock. This extends the existing
lease pattern of `bootstrap_checkpoint_leases`. Activate reports sessions that
lack the new capability and refuses unless the operator accepts that they will
be fenced.

### Fencing

Fencing is enforced by the backend, not by trusting the client.

- Every publication stamps its session and policy epoch, and checks the
  write-requirement field in the same atomic step that advances the volume
  version. In PostgreSQL this is the `BUMP_METADATA_VERSION` predicate, extended
  with the write-requirement field, plus a
  transaction GUC read by a trigger, following the existing
  `studiofs.deletion_format` pattern.
- Every destructive maintenance step first declares its maintenance capability
  in the same transaction; a backend guard rejects deletion without it
 .
- After any reconnect the client revalidates the policy epoch before its first
  publication or replay batch.

The 0.2.7 adapter must provide the same guarantees with its own primitives:
an atomic conditional version advance and a per-operation capability stamp
that a server-side check can reject.

## Consequences

- An additive change must preserve older binaries' access. Even an optional
  unknown safety-critical capability can cause a typed refusal before Activate.
- The 0.2.5 binary must ship the evaluator, the policy read, the session
  registration, the publication stamp, the maintenance stamp, typed
  `UpgradeRequired` for unknown `FormatInfo` fields, backend variants, event
  tags, checkpoint formats, and payload formats, and typed
  `LocalUpgradeRequired` for unknown local redb and payload index formats. Gaps
  found in the audit are listed there with owners.
- Pre-0.2.5 volumes are adopted only by `studiofs mupdate` to format 7, which
  fences 0.2.0–0.2.4 writers. Those releases are not part of any support
  matrix.
- Database-wide DDL becomes a coordinated operation: an older binary must not
  run DDL against a database whose schema components are newer than it knows.
- Rollback is possible only before Activate, or before Contract when the
  successor documents a deactivate step.
