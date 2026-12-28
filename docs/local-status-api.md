# Local status API v1

One loopback HTTP endpoint describes every volume known to this client. It is
the contract for the dashboard page (SFS-995, SFS-996) and its launchers
(SFS-997). The implementation is
[dashboard.rs](../crates/studiofs/src/dashboard.rs).

```text
GET http://127.0.0.1:<port>/api/v1/status
```

There is no login, remote mode or mutating route. The bridge reads the same
mount records, authenticated diagnostics IPC and
[sync classifier](diagnostics-sync-health.md) as `status` and `doctor`. It never
contacts PostgreSQL, Valkey or object storage, never reads through a mount and
never opens a volume database.

## Service lifecycle

`LocalStatusServer::start(client_root, port)` binds `127.0.0.1` and returns once
the socket listens. The address is not configurable. Port 0 picks a free port,
and `address()` returns the result. A port in use is an ordinary bind error.
`stop()` (or dropping the value) closes the listener and all connections.

The server serves one client root, whether or not a volume is mounted. The
[dashboard page](#dashboard-page) is on the same listener, because the bridge
rejects requests from any other origin. Launchers open `http://127.0.0.1:<port>/`.

### Launching

`studiofs dashboard` and the tray action **Open Dashboard** share one launcher,
[cli/dashboard.rs](../crates/studiofs/src/cli/dashboard.rs). It starts or reuses
one detached process per client root and opens the browser. The process belongs
to no mount and no terminal. The command always prints the URL. Without a usable
browser it also says why and still succeeds. The tray writes such problems to
`<client-root>/logs/tray.log.<date>`.

Every mount uses the same launcher, but never opens a browser. See
[mounts](#mounts).

The service prefers port 11515. When it is taken, for example by the dashboard of
another account, the service uses a free port and the command says so. Later
launches find the actual port in the service record.

`<client-root>/dashboard` holds the coordination files:

| File | Purpose |
| --- | --- |
| `service.lock` | Locked by the serving process. The system releases it after a crash. |
| `service.json` | Instance, PID, port and version. Without the lock it is only a leftover. |
| `launch.lock` | Lets one launcher at a time decide whether to start a service. |

The service exits when `service.json` no longer names it. A launcher removes that
file to replace a service that has not answered for five seconds. The command and
the tray also replace a service of another StudioFS version. There is no HTTP
route for this. The user guide tells Windows users to remove the file themselves
before they replace or delete `studiofs.exe`, which Windows locks while it runs. A process that still
does not stop is reported with its PID and is never killed. A launcher checks a
service with `OPTIONS /api/v1/status`: the 405 reply needs no report, so a slow
mount cannot make the service look unresponsive.

Without an active mount, the service also exits after eight hours without a
connection. A visible page keeps it alive, but a hidden tab makes no requests. If the service has stopped,
the page cannot start it, so launch the dashboard again. A tab left open recovers
only when the new service gets the same port. Its log is `dashboard.log.<date>`
in the logs directory.

### Mounts

Once the native mount is attached, the mount process starts or reuses the service
in the background. This applies to foreground, detached and snapshot mounts on
every platform. It reuses a responsive service of any version, so mounts of
different versions do not take it from each other. After an update,
`studiofs dashboard` brings the new page. The mount does not wait for the service. A failure is a warning in the log
of the mount and changes nothing else.

A mount is active while its process holds `<client-root>/mounts/<name>.lock`,
whatever its record says. The service checks these locks once a minute and again
before an idle exit. It does not contact the mounts for this. While one lock is
held, or cannot be checked, the service stays. The eight hours start when the last
mount ends, to within a minute.

Each mount also checks once a minute that some process still serves. If none does,
the mount starts one. This covers a crash and a service manager that stops the
dashboard together with the mount that started it. A mount does not restart a
service that is only unresponsive; the next launch replaces it.

The service holds no open file or socket of the mount that started it. On Linux
such a copy would keep `fusermount3` from detaching a killed mount. On Windows it
would keep whoever captures the output of a script with a mount waiting.

`STUDIOFS_E2E_DISABLE_DASHBOARD=1` turns the start by mounts off for test drivers.
It also stops mounts from starting the [tray icon](tray.md#lifecycle). It is not a
user setting and does not affect `studiofs dashboard`.

## Requests

`GET` and `HEAD` are the only methods. Query strings are ignored.

| Status | `error` | Cause |
| --- | --- | --- |
| 200 | | Report. Check each volume, since one of them can be unknown. |
| 403 | `forbidden_host` | `Host` is not `127.0.0.1:<port>` or `localhost:<port>` |
| 403 | `cross_origin` | A foreign `Origin`, or `Sec-Fetch-Site` other than `same-origin` or `none` |
| 404 | `not_found` | Any other path |
| 405 | `method_not_allowed` | Any other method |
| 503 | `discovery_unavailable` | The client root could not be read in time. This is not an empty list. |

Errors have the body `{"api_version":1,"error":"<code>"}`. Responses never carry
CORS headers and are marked `no-store`.

Nothing is collected between requests. Simultaneous requests share one
collection and its result is reused for one second, however many pages are
open. A two-second refresh is a reasonable default. Discovery may take one
second and all mounts together two more; one unresponsive mount becomes
`unknown` without delaying the others further. The bridge serves 16 connections
at once and closes each after its reply or after ten seconds.

## Report

```json
{
  "api_version": 1,
  "generated_unix_ms": 1798000000000,
  "discovery_complete": true,
  "volumes": [
    {
      "name": "projects",
      "uuid": "6f0c0f0e-5c0e-4a53-9d53-2f6d3c0f9a11",
      "state": "mounted",
      "reason": null,
      "mount": {
        "mount_point": "/mnt/projects",
        "bridge": "fuse",
        "read_only": false,
        "started_unix_ms": 1797990000000
      },
      "sync": { "schema_version": 1, "validity": "fresh", "outbound": "pending" },
      "metadata": { "lifecycle": "live", "local_applied_version": 91, "remote_head_version": 91 },
      "cache": { "used_bytes": 73400320, "dirty_bytes": 4096, "disk_available_bytes": 800000000000 },
      "transfer": { "pending_uploads": 2, "pending_upload_bytes": 4096 },
      "recent_events": []
    },
    {
      "name": "archive",
      "uuid": null,
      "state": "disconnected",
      "reason": null,
      "mount": null,
      "sync": null,
      "metadata": null,
      "cache": null,
      "transfer": null,
      "recent_events": null
    }
  ]
}
```

The nested objects above are abbreviated. Every key below is always present.
Null means unknown or unavailable. Never display it as zero, idle or healthy.
Within v1, fields and enum values can be added but not removed or redefined, so
treat an unrecognized `state` as `unknown` and ignore unrecognized keys.

`volumes` is sorted by name, which is the unique key. It holds every directory
`meta/<name>` with a `<name>.db` file and every volume with an active mount
record. Snapshot mounts (`smount`) are separate from the live volume and are not
listed. `discovery_complete` is false when some entry could not be read or
attributed, or when a directory exceeds 256 entries. Volumes can then be missing.

### State

| `state` | `reason` | Meaning |
| --- | --- | --- |
| `mounted` | null | A verified mount answered with current evidence |
| `starting` | `mount_starting` | The mount process is running but not attached yet |
| `degraded` | `reported_degraded` | The mount recorded degraded synchronization |
| `degraded` | `attention_required` | The sample shows a failure, required rebootstrap or a lost metadata connection. See `sync.actions`. |
| `failed` | `mount_failed` | The process still holds the mount after reporting a failure |
| `disconnected` | null | Known locally, not mounted |
| `disconnected` | `stale_record` | Not mounted. An earlier mount left its record, so unpublished work may remain. |
| `unknown` | `diagnostics_unavailable` | A mount is active but did not give a verifiable answer in time |
| `unknown` | `sample_not_fresh` | The answer is stale, future or otherwise invalid. See `sync.validity`. |
| `unknown` | `multiple_mounts` | More than one active mount of this volume |
| `unknown` | `unrecognized_status` | The record comes from a newer client |
| `unknown` | `discovery_incomplete` | An unreadable local file or active record prevents a conclusion |

`mounted` describes the mount only. It never means that work is published. For
that use `sync.outbound`, where only `synchronized` confirms publication at the
sample time. Startup catch-up after attach appears as `mounted` with
`sync.inbound` `catching_up`.

### Volume objects

- `uuid` is set only after the mount session confirmed it.
- `mount` is null without a single active mount. Before verification only
  `mount_point` is set.
- `sync` is the unchanged [sync health schema v1](diagnostics-sync-health.md),
  including `age_ms`, `validity`, `phases` and `actions`. Ages are relative to
  the collection, at most one second before the response.
- `metadata`: `lifecycle`, `local_applied_version`, `remote_head_version`,
  `remaining_version_distance`, `pending_ops`, `inflight_ops`,
  `rebootstrap_required`, `sync_errors`, `last_error`,
  `last_successful_sync_unix_ms`. It covers PostgreSQL and Redis-compatible
  services. `last_error` is a code such as `remote_unavailable` or `timeout`,
  never error text.
- `cache`: `used_bytes`, `stored_dirty_bytes`, `evictable_bytes`, `pinned_bytes`,
  `dirty_bytes`, `dirty_limit_bytes`, `hits`, `hit_bytes`,
  `disk_available_bytes`, `disk_total_bytes`. Disk capacity is known only for the
  default cache location. See [cache occupancy](#cache-occupancy).
- `transfer`: `pending_uploads`, `pending_upload_bytes`,
  `pending_upload_bytes_complete`, `oldest_pending_upload_age_ms`,
  `active_uploads`, `pending_retries`, `completed_uploads`,
  `completed_upload_bytes`, `downloads`, `downloaded_bytes`, `download_errors`,
  `download_retries`, `download_attempts`, `download_attempt_ms`,
  `queued_prefetches`. `pending_retries` is the sum of retries of the queued
  uploads, not a number of uploads. `pending_upload_bytes` is exact when
  `pending_upload_bytes_complete` is true and a lower bound when it is false.
  When it is null, an older mount did not report coverage and the bytes can be
  an estimate, so treat the size as unknown. The upload count stays valid.
- `recent_events`: up to 16 objects with `sequence`, `generated_unix_ms`,
  `subsystem` and `kind`. These are activity headers, not only errors; upload
  publication failures have the kind `publish_failed`. Null means that the mount
  predates event headers, and an empty list means no events.

Completed counts, `hits`, downloads, attempts and errors are totals since the mount
started or an operator reset them. To show a rate, compare two reports with the
same `mount.started_unix_ms` and drop the interval if a counter decreased.

### Cache occupancy

The cache index maintains these totals with every change. The mount reads them
once per health sample, as it already did for cache pressure, without listing
objects. They are null for a mount older than 0.3.2 and when the index could not
be read.

| Field | Bytes |
| --- | --- |
| `used_bytes` | All stored payloads, including local scratch |
| `stored_dirty_bytes` | Stored payloads that are not uploaded yet |
| `evictable_bytes` | Payloads that the cache may evict now |
| `pinned_bytes` | `used_bytes` minus `evictable_bytes`: not uploaded, in use or scratch |

`stored_dirty_bytes` is a part of `pinned_bytes`, so do not add them.
`dirty_bytes` is separate. It measures writes that are not stored as payloads
yet, against `dirty_limit_bytes`.

### Download time

`download_attempt_ms` divided by `download_attempts` gives the mean time of one
attempt to read from object storage, not of a successful or end-to-end read.
Failed attempts and timeouts count, and each retry is a separate attempt. One
attempt can send several requests.

The time includes decryption. For a partial read it also includes decompression.
For a full read, decompression and the checksum check run later and are excluded.
Delays between attempts and waits for the download speed limit are never included.

### Not in v1

The mount does not measure the time of one upload, so there is no such field.
Error text is also absent. Only codes, counts and event headers are reported.

## Dashboard page

`GET /` serves one page for all volumes, with `/dashboard.css` and
`/dashboard.mjs`. The three files are embedded in the binary from
[dashboard/web](../crates/studiofs/src/dashboard/web). They follow the request
rules above, and loading them collects nothing. The content security policy
allows only this listener. There are no controls, external files or packages.
The address must be opened directly or by a launcher: browsers mark a link on
another site as `cross-site`, which gets 403.

The page requests the report two seconds after the previous reply, one request
at a time with an eight-second limit. A hidden tab makes no requests.

| Situation | Display |
| --- | --- |
| Empty list, `discovery_complete` true | No volumes found |
| `discovery_complete` false | Volumes may be missing. An empty list is unknown. |
| 503, failed request or unsupported report | Every volume becomes unknown, with its last reported state |
| Last report older than ten seconds, or the clock moved back | The same |
| `sync.validity` other than `fresh` | Pending or failed work is marked as last known. Publication is never confirmed. |
| Null measurement | Unknown. A measured zero is shown as 0. |
| `sync.validity` other than `fresh`, for metrics | Titles say “Last known values”. Speed and download time are unknown. |
| Disconnected volume | Metrics are unavailable |
| Unrecognized enum value | Unknown |
| `pending_upload_bytes_complete` true, false or null | Exact size, “at least”, or size unknown |

“Local data” comes from `phases.accepted_writes` and `phases.local_durability`,
and “Published” only from `sync.outbound`. The low-space warning uses the same
10 percent limit as Doctor. It needs a known disk capacity, so a custom cache
location shows unknown and never warns. The last successful check is the newest
fresh sample that this page received. Reloading the page forgets it.

### Activity history

The page keeps the history in memory. The bridge and the mount store nothing.
Each pair of consecutive fresh samples of one mount gives one interval. The page
keeps at most 30 intervals and one minute for each listed volume. It shows the
latest speed, the average, the peak and one bar for each interval.

An interval is dropped, never estimated, when a counter went back, the mount
restarted, the clock moved back, a sample was not fresh, a request or its report
failed, or more than ten seconds passed. A failure keeps the earlier intervals.
Bytes are counted when an object is completed, so a large object appears
as one peak. Reloading the page or losing the mount clears the history.

Metadata rows are the same for PostgreSQL and Valkey or Redis. Codes longer than
64 characters are cut.

The UI checks run the page code against a small DOM stand-in with a fixed clock
and fixed replies. They need Node.js and no packages:

```bash
node --test crates/studiofs/src/dashboard/web/dashboard.test.mjs
cargo test -p studiofs --bin studiofs dashboard::
```

A Rust test compares the keys of `report.fixture.json` with a real report. Update
the fixture when a field is added. These checks do not cover layout.

## Privacy

The report contains volume names, UUIDs and mount points. It omits diagnostics
tokens, IPC endpoints, cache paths, process and session identifiers, service
addresses, event titles and error text. Loopback TCP is not restricted to one
account: another user logged in to the same computer can read this report. Mount
diagnostics IPC keeps its own token and owner-only access.

## Optional local tier evidence (SFS-1256)

The presentation contract accepts an optional `tier` object on the existing
authenticated Health response, runtime snapshot and each path-status entry.
Health copies the bounded local `StudioVfs::tier_status()` snapshot. The
runtime snapshot copies Health. Only a verified observed cycle with a
controller cut supplies volume totals. Standby, scanning, reconciling,
blocked and disabled workers supply no totals. A failed pass can report
`blocked_by_provider` or `blocked_by_authority` and an independently known
target for at most 30 seconds after the failure. Freshness then describes
only the diagnostic. Placement and all measured bytes remain unknown.
Status requests perform
no manual tier inspection, namespace inventory or provider or controller
poll.

The worker reports logical service across the volume. Desired hot and cold
labels summarize explicit requests on single-owner keys. Observed hot and
cold summarize confirmed service bytes. A mix of both is mixed. Pending
work is separate and unclassified bytes keep placement unknown. An empty
inventory can have measured zero bytes without a known placement. The
worker supplies no per-path generation evidence, so mounted path entries
omit `tier`. A future path observation must match both identity and
generation. Never apply a volume estimate to a file.

The same object appears on a dashboard volume and on applicable
`status --path --json` rows, with the additional computed `freshness`.
Absent or null objects leave the previous response shape intact. Old
publishers and disconnected mounts have unknown placement. The UI never
derives placement from upload counts or cached bytes. The recursive summary
does not claim aggregate placement from a filtered list of children.

| Field | Meaning |
| --- | --- |
| desired | hot, cold, default, mixed or unknown |
| observed | hot, cold, mixed, pending, restoring or unknown |
| sampled_unix_ms, valid_until_unix_ms | UTC milliseconds from the local snapshot, with an exclusive validity deadline |
| restore_expires_unix_ms | Optional earlier deadline for temporary restore evidence |
| target_bytes | Optional configured hot planning target |
| hot_bytes, remote_bytes | Confirmed logical encoded bytes for this scope |
| pending_bytes, unknown_bytes | Pending placement and unclassified logical encoded bytes |
| reason | Closed code such as budget, cooldown, protected or paused |
| freshness | fresh, stale or unknown |

Missing measurements remain null. A measured zero is meaningful. Only a
current sample with both hot and target counts can show excess. Pending
movement earns no credit. These figures make no claim about physical
capacity or residency. The worker owns coverage, deduplication and validity
deadlines. The display suppresses observations after either deadline and
rejects future samples. Placement is independent of publication. A fully
synced file may be cold, and `wait-synced` uses the existing sync barrier.
