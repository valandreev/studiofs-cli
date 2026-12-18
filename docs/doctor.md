# Doctor

Run `studiofs doctor myvolume --local-only` to inspect local evidence without
DNS or service probes. Add `--json` for a single JSON object on stdout.
Without `--local-only`, network checks currently report unavailable. Use a local client root.
Doctor does not initialize a volume, open its database, acquire a controller
lease, start a mount, attempt recovery, write logs or save a report.

This first version checks for the volume directory under the client root.
With `--local-only`, doctor uses a nonempty `STUDIOFS_CLIENT_ROOT` or, when
that variable is unset, `.studiofs` under a nonempty `HOME` (`USERPROFILE` on
Windows). An empty override or missing home yields `unknown` with reason
`root_unavailable`. Doctor skips account lookups in this mode. Use a local
path because filesystem access can still follow a network mount.
Normal mode uses the standard client root and platform home lookup.
An existing directory alone says nothing about database health or publication.
Until the collector and probes are connected, expect incomplete coverage.
No check certifies write access.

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
