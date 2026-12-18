# Doctor

Run `studiofs doctor myvolume --local-only` to inspect local evidence without
DNS or service probes. Add `--json` for a single JSON object on stdout.
Without `--local-only`, network checks currently report unavailable. Use a local client root.
Doctor reads existing local files and can request Health over authenticated
local IPC from a running mount. It never initializes a volume, takes a
controller lease, starts a mount, attempts recovery, writes logs or saves a report.

Doctor checks for the volume directory under the client root.
With `--local-only`, doctor uses a nonempty `STUDIOFS_CLIENT_ROOT` or, when
that variable is unset, `.studiofs` under a nonempty `HOME` (`USERPROFILE` on
Windows). An empty override or missing home yields `unknown` with reason
`root_unavailable`. Doctor skips account lookups in this mode. Use a local
path because filesystem access can still follow a network mount.
Normal mode uses the standard client root and platform home lookup.
An existing directory alone says nothing about database health or publication.
No check certifies write access.

## Local evidence

For a running mount, doctor uses the [authenticated Health reader](diagnostics-sync-health.md#local-evidence-reader).
A verified mount normally owns the database lock. Doctor uses a single reply for
publication status and queue gauges. Check the sample source, age and validity
before relying on these numbers. An unreachable owner, an unlocked record or a
failed mount record alone cannot prove a failed shutdown or an orphaned launcher.
Leave locks in place and check the original process before starting another owner.

For a stopped volume, doctor reads the metadata header and the default payload
index under `meta/<volume>/cache/<uuid>`. A different recorded cache location
makes this check incomplete. A clean index cannot confirm publication. Keep
metadata and cache together until unpublished work is safe. Seek recovery help
before any reset, rebootstrap or repair.

`storage` uses bytes and counts. Null means unknown. Stopped `dirty_bytes` and
`dirty_objects` are index counters. Live `dirty_bytes` measures write-path dirty
pressure. `pending_uploads` counts queued operations. `pending_bytes` reports
complete queue lengths and `pending_bytes_lower_bound` reports partial Health
lengths. Runtime pins are absent from the stopped index and bounded Health
sample. Doctor leaves `pinned_bytes` unknown instead of estimating from dirty
or non-evictable data. The space check warns below the 10% reserve. It uses
the default cache path only when the live session or stopped header identifies
that cache. An unverified or custom location leaves space unknown. Free space
outside StudioFS if necessary.

Use `studiofs doctor myvolume --local-only --deep` to request the read-only
consistency scan on a stopped volume. The default skips this walk. Busy or
incomplete scans cannot establish consistency. Inspect coverage and any findings
already returned. The scanner stops early to leave time to report completed
phases. A cooperative timeout returns `scan_incomplete` with scan reason
`deadline`. If blocked I/O outlasts the outer timeout, partial coverage may
be unavailable. No scan prompts for repairs.

## Schema version 1

`schema_version`, `local_only`, `observed_at_unix_ms`, `elapsed_ms`, `result` and `checks` are the
top-level fields. Checks appear in registration order. Each has a stable
`id`, `status`, `severity`, `elapsed_ms`, machine-readable `reason`, safe
`evidence` and suggested `action`. The report header and JSON record `observed_at_unix_ms` at the end of collection
using the wall clock in milliseconds since the Unix epoch (zero for a clock
before the epoch). This does not indicate the freshness of a sync sample.
Values of `elapsed_ms` are monotonic durations in whole
milliseconds. A check without a measurement can take zero milliseconds.
Treat reason codes as extensible. Do not parse the human-readable messages.

| ID | Evidence |
| --- | --- |
| `local.volume_directory` | Whether the selected local metadata directory exists |
| `sync.outbound` | [Sync health](diagnostics-sync-health.md) under `sync_health` when available. Pending work warns and failed publication fails. |
| `network.metadata` | Selected metadata service, currently unavailable |
| `network.s3` | Object storage, currently unavailable |
| `platform.driver` | Local driver, currently unavailable |
| `local.storage` | Mount or stopped index evidence and nullable `storage` counters |
| `local.space` | Available and total filesystem bytes under `space` |
| `local.consistency` | Optional check-only `scan` with coverage and findings |

The first matching row determines the aggregate result and process exit.

| Condition | Result | Exit |
| --- | --- | --- |
| Any confirmed failure | fail | 1 |
| Any unknown check or no evaluated checks | unknown | 3 |
| Any warning | warning | 0 |
| Remaining evaluated checks pass | pass | 0 |

A deliberately excluded network check is `skipped` with reason `local_only`
and does not count toward the requested coverage. Missing evidence for a
requested check is `unknown`. Severity is error for failures, warning for
warnings and unknowns, and info otherwise. Exit 2 indicates invalid invocation
or inability to run or emit the report. Help exits 0.

Each check gets up to two seconds within a ten-second total budget. A
`check_timeout` allows the next check to run. On `overall_timeout` or Ctrl-C
(`cancelled`), unfinished requested checks become unknown. Completed findings
retain their original status. The deadlines require cooperative asynchronous
checks. If Ctrl-C registration fails, checks continue under these deadlines.
Before writing the report, doctor waits up to 100 ms for runtime shutdown.
Root resolution and the metadata read share the directory check deadline.
A timed-out account lookup or filesystem read cannot be forcibly cancelled and may continue
until process exit. The budgets exclude output and cannot bound a blocked
output stream or kernel-level process teardown.
