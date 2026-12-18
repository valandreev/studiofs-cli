# Doctor

Run `studiofs doctor myvolume --local-only` to inspect local evidence without
DNS or service probes. Add `--json` for a single JSON object on stdout.
Use a local client root.
Doctor does not initialize a volume, start a metadata engine, acquire a controller
lease, start a mount, attempt recovery, write logs or save a report.

Doctor checks for the volume directory under the client root.
With `--local-only`, doctor uses a nonempty `STUDIOFS_CLIENT_ROOT` or, when
that variable is unset, `.studiofs` under a nonempty `HOME` (`USERPROFILE` on
Windows). An empty override or missing home yields `unknown` with reason
`root_unavailable`. Doctor skips account lookups in this mode. Use a local
path because filesystem access can still follow a network mount.
Normal mode uses the standard client root and platform home lookup.
An existing directory alone says nothing about database health or publication.
The outbound sync sample is still unavailable. Expect incomplete coverage.
No check certifies write access.

## Service checks

Normal mode reads the named volume’s saved configuration once from local
redb in read-only mode. If the configuration is missing, locked, unreadable
or mismatched, both service checks can report `configuration_unavailable`.
Doctor never opens a writer or guesses an endpoint to bypass a lock. Saved
endpoints can differ from transient mount overrides. Local-only mode skips
this read and both network checks, including name resolution.

* PostgreSQL uses the StudioFS database and a read-only transaction to check
  volume identity, format and the schema component registry. Doctor does not
  provision a database, apply migrations or register a client.
* Redis-compatible volumes use the configured server’s admission facts, layout
  registry and volume hash. Unsupported admission fails. If only read-only
  admission is established, Doctor reports unknown and suggests which server
  settings and grants to verify. Even with `noeviction` confirmed, missing
  `INFO persistence` or `CONFIG GET` evidence for AOF and fsync settings
  leaves durability unknown. Doctor does not test write access.
  No PostgreSQL connection is needed. A local-only
  metadata backend skips the metadata service check.
* S3 receives at most two signed HEAD requests, for the bucket and the
  `<volume>/.studiofs-volume` marker. Doctor follows no redirects, lists no
  objects and reads no object bodies. It honors the same proxy environment
  variables as the data client, uses `us-east-1` for an empty region and
  accepts bare host-port addresses only for loopback endpoints. Bucket inspection can be denied while
  marker headers remain readable. HTTP 401 indicates an authentication failure.
  A HEAD response of 403 cannot distinguish bad credentials or signing from
  policy denial and cannot establish marker existence. A missing marker can be
  normal on older volumes.

## Platform checks

Linux checks the linked libfuse3 runtime, worker override, executable
`fusermount3`, helper privileges and access to the FUSE device. When saved `allow_other` is
enabled, Doctor reports unknown if permission to read `/etc/fuse.conf` is
denied and the actual mount would defer to the helper. When relying on the
setuid-root helper, Doctor also checks that `NoNewPrivs` is clear and the
capability bounding set includes `CAP_SYS_ADMIN`. It reads Linux settings
from absolute `XDG_CONFIG_HOME` or `$HOME/.config` without creating them. The dynamic
loader must first start StudioFS. See [Linux archive selection](releases.md)
for ABI requirements. Windows checks the architecture-specific WinFsp runtime
and its file version against the 2.1 interface. macOS follows
`STUDIOFS_MOUNT_BACKEND`, checking the legacy helper and `allow_other` policy
or FSKit build support and access to `/Volumes`. Extension approval can remain
unknown. No check mounts, installs software, elevates privileges or proves
access to a particular mount directory.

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
| `network.metadata` | Selected PostgreSQL or Redis-compatible metadata service |
| `network.s3` | Signed bucket and ownership marker HEAD requests |
| `platform.driver` | Local platform and driver prerequisites |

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

Each check gets up to two seconds within a ten-second total budget. Service
work has a 1.8-second deadline from the start of its check, shared by all
requests in that check. A silent service yields `service_timeout`.
After a `check_timeout`, Doctor continues with the next check. On `overall_timeout` or Ctrl-C
(`cancelled`), unfinished requested checks become unknown. Completed findings
retain their original status. The deadlines require cooperative asynchronous
checks. If Ctrl-C registration fails, checks continue under these deadlines.
Before writing the report, doctor waits up to 100 ms for runtime shutdown.
The first network check reads the saved service configuration within its own budget.
A timed-out account lookup or filesystem read cannot be forcibly cancelled and may continue
until process exit. The budgets exclude output and cannot bound a blocked
output stream or kernel-level process teardown.
