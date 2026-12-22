# Sync health schema v1

Use **outbound** to answer “Has this mount published my work?” Only
`synchronized` confirms remote durability at the sample time. A new write can
change the answer immediately. This observation is neither a barrier nor a
promise that any other client has applied your changes.

See [doctor](doctor.md) for how the CLI reports missing sync evidence and the
[local status API](local-status-api.md) for the read-only dashboard contract.

The shared [classifier](../crates/studiofs/src/diagnostics/model.rs) consumes
a Health observation and a caller-supplied clock. It reads no files and makes
no service calls. Its JSON `schema_version` is 1, independent of diagnostics
IPC v5 and runtime snapshot v2. The existing Health and runtime field names
stay unchanged. Compare the [publishing](../crates/studiofs/src/diagnostics/model/fixtures/publishing.json)
and [missing](../crates/studiofs/src/diagnostics/model/fixtures/unknown.json) reports.

## How to read a sample

- `source` is `live` for a reply from the selected mount, `retained` for an
  earlier observation (including after a lost reply), or `missing` for no sample.
  A missing source with a supplied sample counts as retained evidence.
  The collector verifies the volume and mount session, checks protocol support,
  and supplies restart and counter-reset evidence. Never reuse another mount's
  successful reply. After a restart or reset, establish a new baseline before
  relying on the next independent sample.
- `generated_unix_ms` is the mount's Unix time in milliseconds. Zero means
  missing. `age_ms` is observation time minus sample time in milliseconds.
  Missing or future times have null age. Display null and `unknown` as
  “unknown”. Never substitute zero, idle, healthy or a default backend.
- `verdict`, `generation` and `reasons` describe the VFS proof. Generation is
  the local metadata event end, scoped to this mount. An explicit zero can be
  valid. An omitted generation remains absent on the wire and null in the
  report. It cannot establish a generation regression. Missing proof cannot certify completion. `status_unavailable` blocks
  confirmation even when all queues appear empty.
- `backend` identifies the selected metadata service. The legacy field
  `synchronization.state.pg_sync` covers both `postgres` and
  `redis_compatible` (including Valkey). `redb_local` has no shared service.
  For legacy samples without a reported backend, the selected shared backend
  identifies the service. Missing or entirely defaulted `pg_sync` leaves both
  `metadata_service` and `inbound` unknown.
  `metadata_service` describes the last observed connection, never a fresh
  probe of metadata or S3. A disconnect alone says nothing about outstanding
  work. `inbound` describes this mount applying shared changes. A remaining
  startup distance or a newer observed head means `catching_up`. Only a
  known applied version reaching the observed head can show `caught_up`.
  This requires a connected, live lifecycle without a current sync error
  or a rebootstrap requirement. Older heads cannot override these conditions.
  Positive lag remains visible even when progress is blocked.

## Precedence and actions

Use the first applicable `validity` code. Missing sample wins, followed by
`incompatible`, `restarted`, `reset` (including generation regression),
missing timestamp (`missing`), `future`, `stale` (age above 2,000 ms),
`retained`, `conflict` and finally `fresh`. A backend mismatch or a
`safe` verdict contradicted by reasons or pending work is a conflict.
Only fresh samples give current service and inbound claims. The two-second
limit includes the boundary and matches the tray.

1. `sync_failed` wins over all other evidence. For `failed`, follow
   `investigate_failure`. Keep the local cache and inspect upload and
   publication errors before retrying.
2. A `syncing` verdict, pending work reasons or positive backlog gives
   `pending`. For `wait_for_publication`, keep the mount running and check
   again. Even if the sample expired, show the last known pending or failed
   evidence with its age and validity.
3. A fresh, consistent `safe` verdict yields `synchronized` only with an explicit
   generation (including zero) and a known shared backend. The selected backend
   can supply this identity when a legacy sample omits it. With an unknown or
   local backend, or a missing generation, outbound remains `unknown` unless
   pending or failed. For `refresh`, check the mount and clock and request
   another sample. Avoid deleting local data while confirmation is missing.
4. Actions can coexist. For `check_connection`, check access to the selected
   metadata service. For `wait_for_catch_up`, let this mount apply changes
   and refresh before relying on peer updates. Investigate degraded or fatal
   lifecycles, sync errors and required rebootstrap before waiting for progress.
   Refresh incomplete startup observations before relying on their heads.

## Phase evidence

Each member of `phases` describes evidence in the sample. `observed` means
the event occurred, `pending` means work remains, and `unknown` means the
sample gives no affirmative evidence. Several phases can overlap across
files. Historical counters cannot establish completion for a particular write.

| Field | Evidence |
| --- | --- |
| `accepted_writes` | Foreground write bytes or dirty writer memory |
| `local_durability` | Unsynced local bytes or observed payload sync bytes. A flush alone cannot certify durability. |
| `staging` | Local dirty slices or `pending_writes`, which can include deferred work |
| `upload` | Queued, active or retrying uploads, active workers in either sample or `uploading` |
| `s3_completion` | A positive completed upload count in either sample. Startup replay can queue metadata finalization while uploads remain. |
| `metadata_publication` | Pending or in-flight metadata operations, `publishing_metadata` or `metadata_sync_pending` |

See the [local-first contract](local-first-rust-contract.md) for the distinct
write, flush, fsync and publication guarantees.

## Local evidence reader

Construct [LocalEvidenceReader](../crates/studiofs/src/diagnostics/collector.rs)
with the existing client root, volume name, volume UUID and optional known
metadata backend. Reuse one reader per selected volume. Call `health().await`
for a classified `SyncHealth` or `poll().await` for the same result with optional
counter readings and deltas. These calls never open a metadata writer, read
through the mount, contact a service, acquire a controller or start publication.

The reader checks existing records and locks under `mounts` before and after
a request. It requires one active matching session. A live read-only mount
qualifies. Snapshot runtime caches under `snapshot-v2/mount-runtime/smount-*`
are excluded. The reader sends authenticated SessionInfo and Health requests
over the same local connection and checks the session identity, start time
and volume against discovery. Discarding the future closes the connection.
The one-second deadline covers discovery, connection and all replies. Each
discovery pass allows 256 directory entries and 64 KiB per record. Each reply
is limited to 256 KiB including the newline.

Counter fields distinguish missing readings from zero. The reader tracks
accepted write bytes, completed upload count and completed upload bytes.
Only successive compatible observations from the same mount can produce
deltas. A decrease invalidates the interval. Upload queue length and bytes
are gauges. Health counts every pending operation, with pending bytes limited
to recorded lengths. When `pending_upload_bytes_complete` is false, the
health byte count is a lower bound. The same queue sample supplies `upload`,
`write_path.upload`, and the pending bytes in the dirty-pressure gauge. Linux FUSE
supplies aggregate write gauges without enumerating inodes. When
`write_path.fuse_async_write_available` is false, ignore the placeholder
write gauges. Either explicit limitation prevents a synchronized verdict.
Older v5 producers can omit both markers. Full runtime diagnostics include
per-inode bridge state and look up missing lengths in the payload index.
If a lookup fails, the full runtime count uses the block size as an estimate.
When `pending_upload_bytes_complete` is false, that count can exceed the
actual pending bytes.

Call `live_sample().await` when a local consumer also needs measurements. It
tries the bounded summary below, falls back to Health for older v5 producers
and keeps both attempts within one second. It returns the classified sample
with the wire snapshot, so an absent field stays distinguishable from zero.

### Explicit detail

Use `details(limit).await` for a bounded runtime v2 summary and up to 16
recent event headers. The additive IPC v5 `runtime_summary` request uses a
distinct tag because an older server would silently ignore an optional
limit on `runtime_snapshot` and enumerate the entire volume. Unsupported
servers leave detail unavailable. Existing expert RuntimeSnapshot and
RecentEvents requests keep their full diagnostic behavior. The summary
omits scratch and ZeroIO walks, arbitrary event fields and titles. The reader
requires a snapshot timestamp within the session and a matching publisher
PID. It discards headers from before the session began. Historic
events and supplied stats v1 text provide context only. They cannot prove
current synchronization or replace a lost Health response.

The caller can pass already collected data to `retained_runtime` (snapshot
JSON), `retained_events` (event array JSON) or `retained_stats` (stats text).
Supply the observation time in Unix milliseconds. Each parser accepts at most
256 KiB. Event headers include sequence, generation time, subsystem and kind,
with a 128-byte limit on each string. Missing fields or unsupported versions
leave evidence unavailable. A stats counter needs its canonical unit and an
explicit schema gauge. None of these parsers opens a file.
