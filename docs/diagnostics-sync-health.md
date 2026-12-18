# Sync health schema v1

Use **outbound** to answer “Has this mount published my work?” Only
`synchronized` confirms remote durability at the sample time. A new write can
change the answer immediately. This observation is neither a barrier nor a
promise that any other client has applied your changes.

See [doctor](doctor.md) for how the CLI reports missing sync evidence.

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
