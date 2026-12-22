# Doctor

Run `studiofs doctor myvolume --local-only` to inspect local evidence without
DNS or service probes. Add `--json` for a single JSON object on stdout.
Use a local client root. Doctor can request Health over authenticated local IPC
from a running mount. It never initializes a volume, opens metadata for writing,
takes a controller lease, starts a mount, attempts recovery or writes logs.
It saves a support file only with `--report`.

Doctor checks for the volume directory under the client root.
With `--local-only`, doctor uses a nonempty `STUDIOFS_CLIENT_ROOT` or, when
that variable is unset, `.studiofs` under a nonempty `HOME` (`USERPROFILE` on
Windows). An empty override or missing home yields `unknown` with reason
`root_unavailable`. Doctor skips account lookups in this mode. Use a local
path because filesystem access can still follow a network mount.
Normal mode uses the standard client root and platform home lookup.
An existing directory alone says nothing about database health or publication.
No check certifies write access.

## Prepare a local support file

Start with `studiofs status myvolume` to check the age and publication state
of a sample. For more context, choose a private local directory outside the
mount, client root and cache. Use a new filename in an existing directory.

```sh
studiofs doctor myvolume --report doctor.json
studiofs doctor myvolume --local-only --report offline.json
```

Doctor runs the same checks once. The first command can contact configured
services. The second skips those probes and DNS. Neither sends a support
file. Review the file locally, including times and findings, and decide
whether to share a copy through an agreed channel. See the
[sharing checklist](user-guide/en/29-logs-diagnostics-and-asking-for-help.md).

Support schema version 1 includes observation time, elapsed time, local-only
mode, aggregate result, coverage and the sanitization policy. Each row keeps
the check ID, status, severity, reason, safe explanation, duration and next
action. A sync sample includes age and validity. A deep scan keeps phase
coverage, reason, finding types and counts. Unknown checks leave coverage
`incomplete` even if another failure determines the exit code. Deliberate
skips remain visible. Complete coverage applies only to requested checks.

The file omits credentials, tokens, connection strings, URLs, private paths,
filenames, user and volume identifiers, sample IDs, raw errors, events, logs,
configuration, cache data and file contents. The support file intentionally omits
raw storage, disk space and per-phase metrics. Ordinary `--json` stdout has
its own schema below and can include scan sample IDs. With both flags the
save notice and policy go to stderr so stdout remains one JSON object.

Doctor stages the file in the destination directory and will not replace an
existing file or symlink. The immediate parent directory cannot be a symlink.
Doctor rejects destinations under known mounts and caches even when Health
is unavailable. It also refuses to save if it cannot determine the client root
or complete mount discovery, or if a recorded payload root cannot be verified.
This includes relative paths, paths containing `..` and missing cache paths
for any locked volume. To guard against cache base aliases, Doctor also
rejects directories named after a recorded UUID and their descendants.
Doctor also rejects saves in or below any directory with an `index/cache.redb`
entry in a real `index` directory, even if a symlink hides the UUID. It checks
for the entry without opening the index.
If saving fails, Doctor still prints the checks,
reports the failure on stderr and exits 2. Check permissions and free space,
then choose an unused name in a writable directory outside mounts, the client
root and caches. A successful save preserves the diagnostic exit code.

## Local evidence

For a running mount, doctor uses the [authenticated Health reader](diagnostics-sync-health.md#local-evidence-reader).
A verified mount normally owns the database lock. Doctor uses a single reply for
publication status and queue gauges. Check the sample source, age and validity
before relying on these numbers. An unreachable owner, an unlocked record or a
failed mount record alone cannot prove a failed shutdown or an orphaned launcher.
Leave locks in place and check the original process before starting another owner.

For a stopped volume, doctor reads the metadata header and looks for the payload
index under `meta/<volume>/cache/<uuid>`. For a custom cache, run
`studiofs doctor myvolume --local-only --cache-dir /path/to/base --deep`.
As with `fsck --check-only`, supply the base directory. Doctor appends the
volume UUID. The override must match the recorded writable cache and applies
to storage, free space and the deep scan. It cannot override a live owner.
Use the real directory path. Doctor cannot verify an explicit base without
a saved location or when the base or UUID directory is a symbolic link.

A different recorded location leaves storage and space unknown and skips
the scan. If the expected cache is missing, doctor reports `index_missing`
without creating it. A deep scan can still report metadata and scratch
findings with incomplete payload coverage. A clean index cannot confirm
publication. Keep metadata and cache together until unpublished work is
safe. Seek recovery help before any reset, rebootstrap or repair.

`storage` uses bytes and counts. Null means unknown. Stopped `dirty_bytes` and
`dirty_objects` are index counters. Live `dirty_bytes` measures write-path dirty
pressure. `pending_uploads` counts queued operations. `pending_bytes` reports
complete queue lengths and `pending_bytes_lower_bound` reports partial Health
lengths. Runtime pins are absent from the stopped index and bounded Health
sample. Doctor leaves `pinned_bytes` unknown instead of estimating from dirty
or non-evictable data. The space check warns below the 10% reserve. It uses
the default cache for a verified live session or the selected cache for a
stopped volume. An unverified location leaves space unknown. Free space
outside StudioFS if necessary.

Use `studiofs doctor myvolume --local-only --deep` to request the read-only
consistency scan on a stopped volume. The default skips this walk. Busy or
incomplete scans cannot establish consistency. Inspect coverage and any findings
already returned. The scanner stops early to leave time to report completed
phases. A cooperative timeout returns `scan_incomplete` with scan reason
`deadline`. If blocked I/O outlasts the outer timeout, partial coverage may
be unavailable. No scan prompts for repairs.

## Service checks

Normal mode loads the service configuration for both network checks from local
redb in read-only mode. If the configuration is missing, locked, unreadable
or mismatched, both service checks can report `configuration_unavailable`.
Doctor never opens a writer or guesses an endpoint to bypass a lock. Saved
endpoints can differ from transient mount overrides. Local-only mode skips
both network checks, including name resolution. It still reads local metadata.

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
for ABI requirements. Versions follow the [platform requirements](releases.md#install-the-platform-requirements).
Windows checks the file version of the architecture-specific WinFsp DLL that
StudioFS loaded, not the installed package. macOS follows
`STUDIOFS_MOUNT_BACKEND`, checking the legacy helper, macFUSE version and `allow_other` policy
or FSKit build support and access to `/Volumes`. Extension approval can remain
unknown. A component older than the minimum that can still work is a warning.
A newer major version, or one that cannot be read, is unknown. Doctor cannot check
glibc or the Visual C++ runtime because StudioFS does not start without them.
It does not check binutils, which only `studiofs upgrade` uses. No check mounts, installs software, elevates privileges or proves
access to a particular mount directory.

## Stdout schema version 1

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

Each check gets up to two seconds within a ten-second total budget. Service
work has a 1.8-second deadline from the start of its check, shared by all
requests in that check. If the operating system reports a refused connection
before the deadline, Doctor returns `connection_failed`. If the deadline
expires first, Doctor returns `service_timeout`. A timeout alone cannot tell
you whether a service is listening. Check the host, port and service state
before investigating network latency.
After a `check_timeout`, Doctor continues with the next check. On `overall_timeout` or Ctrl-C
(`cancelled`), unfinished requested checks become unknown. Completed findings
retain their original status. The deadlines require cooperative asynchronous
checks. If Ctrl-C registration fails, checks continue under these deadlines.
Before writing the report, doctor waits up to 100 ms for runtime shutdown.
The first network check reads the saved service configuration within its own budget.
A timed-out account lookup or filesystem read cannot be forcibly cancelled and may continue
until process exit. The budgets exclude output and cannot bound a blocked
output stream or kernel-level process teardown.
