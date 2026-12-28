# SFS-1255 mounted background scheduling

## Contract

Start from the [reviewed recall loop](sfs-1255-recall.md). A writable Linux mount owns background scheduling and joins it before VFS teardown. Preserve [local-first IO](../local-first-rust-contract.md) and require explicit operator attestation of RustFS 1.1.0 and exclusive tag authority plus a shared soft target. Ordinary symbolic mappings cannot opt a client in. Reuse the existing controller lease, ledger and publication checks. No copy, reupload or lifecycle writes. Expose a bounded per-mount read-only status snapshot. Dashboard presentation is separate.

## Steps

- [x] Demonstrate the missing CLI opt-in and test an isolated two-client FUSE fixture.
- [x] Persist provider qualification separately from old symbolic mapping, support manual cold while preserving hot references and bounded admission.
- [x] Activate only on live writable mounted sessions, join and release on shutdown. Publish demand independently and keep manual renewal independent of advisory service failures.
- [x] Verify both controllers, synthetic RustFS results, failure paths and cleanup. Independent review follows the tested commit.

## Implementation and decisions

The [CLI contract](../manual-tier.md) requires an explicit version and reserved
tag attestation. The operator supplies a native lifecycle rule on an
unversioned source. A versioned destination remains provider-managed. A
separate 4096-byte fixture with a 169-byte range and temporary restore
retained its destination version until source DELETE removed it. This is
controller-supplied evidence only. Never rely on that tier as an archive or
enable automatic expiry. No source deletion is part of this scheduler.

A mounted-ready gate scopes the guard to writable Linux foreground mounts.
Drop cancels, joins and releases the lease before teardown. A dormant session
checks only a local redb point every ten seconds or on configuration change.
The ordinary CLI build includes shared demand. It creates no observation table
or controller session for an unconfigured mount. A configured owner uses
bounded pages, a two-second advisory timeout, eight-second rule check and
two to thirty seconds of error backoff. Normal reads issue no tier requests.
Advisory publication precedes lease acquisition, so a standby can contribute.
The first PostgreSQL connection initializes the optional summary table.
Failure to access demand disables discretionary selection. An attested manual
request still uses metadata authority, original-key evidence and reservations.
A protected candidate can be skipped. A changed publication cut aborts
admission. The four-probe recall bound includes protected candidates.

`StudioVfs::tier_status()` returns a local value copy. For the dashboard
adapter, use Unix seconds times 1000 for sample, validity and earliest
temporary restore deadline. The exclusive validity limit is the earliest
of 30 seconds from publication, the immutable evidence horizon and the first
temporary expiry. Expose only observed counts for this scope. Scanning,
standby, failure and disabled states have no confirmed totals. Leave unmatched
per-path generations unknown. Avoid deriving desired state for a particular
path from volume counts. Presentation and backup integration have separate
owners.

## Reproduction and evidence

Initial CLI parser rejected the explicit tag flag. The local status test
failed with a null validity deadline. A live regression caught an unexpected
renewal in the plain API when default features changed (one pass and one
Conflict at tier_live.rs line 1199). Restricted independent renewal to
attested mappings. Commands used with isolated roots and two build jobs:

```sh
cargo test -p studiofs-meta --features redis --test pg_engine_test_layout --test tier_policy
cargo test -p studiofs-meta --features redis --lib -- tier::
cargo test -p studiofs-vfs --features shared-demand --lib -- mounted_tier_stops demand:: vfs::tier::cycle vfs::tier::budget --test-threads=1
cargo test -p studiofs --bin studiofs -- tier_cli_parses tier_ipc_requires_authentication attached_hook_runs_only_for_an_attached_mount prepared_mount_launch_failure_removes_foreground_record mount_runtime_guard_removes_critical_artifacts_when_backend_panics mount_runtime_guard_continues_after_mount_record_cleanup_failure --test-threads=1
cargo test -p studiofs --test tier_live -- --ignored tier_live_automatic tier_pages_recall --test-threads=1 --nocapture
cargo build -p studiofs --bin studiofs
cargo check -p studiofs
cargo fmt -p studiofs-meta -p studiofs-vfs -p studiofs -p studiofs-data --check
cargo clippy -p studiofs-meta -p studiofs-data -p studiofs-vfs -p studiofs --all-targets -- -D warnings
git diff --check
```

Focused tests passed with six layout checks, thirteen metadata integration
cases, five metadata unit tests, thirteen VFS tests, six CLI and mount tests
and two live tier tests (45 passed). The separate trust-only shared controller
test stayed ignored. The live tests used password-authenticated disposable
controllers. Formatting, check, strict Clippy and whitespace checks passed.

The focused Linux fixture used the ordinary debug CLI, SHA-256
`ea42214aeff5abcf73095588b91662d6184287614ce19c2d9972cec7f53f36f1`.
A pair of loopback RustFS 1.1.0 services (image digest
`sha256:2b7ab5b97481d4670de29826b09999ec809ad94e1825cec39642023477742620`)
served separate source buckets for PostgreSQL and Valkey. Each controller had
two independent client roots and two actual /dev/fuse mounts. The direct CLI
fixture covers a scenario absent from the registered runner. It is not a
platform suite, backup integration, native release or production-scale gate.

For each pair, start unconfigured. Attest the mapping, write nine nested
64 KiB deterministic payloads and mark 02 hot. Reset the project recursively,
preserving 02. Check new 09 inherits default. A recursive batch can stop at
a stale cut and resume by repeating it. Mark 00 cold with quota off. Wait for
original-key class evidence. Each of ten encoded objects measured 65,710 bytes.
At an eight-object target, both owners reported 525,680 hot and 131,420
remote, with zero unknown or pending. Direct per-key probes found exactly
00 and 01 transitioned. Raise the target to nine objects. One full read
left 01 remote. Repeated 4096-byte reads at offset 8192 through the standby
recalled 01 alone. Both totals settled at 591,390 hot and 65,710 remote.
Verify full and range identity, unmount the owner, wait for standby takeover,
restart, verify all files and disable the mapping. All mounts exited zero.
The concurrent harness inherited ignored SIGINT, so those mounts used
normal fusermount3 unmount. Outage tests run as foreground subprocesses.

Lock only the PostgreSQL demand table. While blocked for demand, change 00
to hot. The pending 65,710 bytes stayed separate. Independent HEADs confirmed
two temporary restores with January 1, 2027 deadlines before releasing the
lock. Pause and resume each controller in turn. Cached reads succeeded for
both clients during each pause (four observations from 0.88 to 1.32 ms,
not a benchmark). PostgreSQL reported blocked authority. The Valkey pause
did not capture a blocked snapshot. Both produced new estimates on recovery.
With the Valkey target then off, 00 also restored under manual hot policy.
Both final estimates were 657,100 logical hot bytes. Both buckets retained
identical versioning and lifecycle responses, including the independent rule.
No real expiry elapsed. No physical occupancy or permanent recall claim.

Local evidence under `target/mount035` includes the red and green runs.
`target/mountfinal035` retains the isolated harness, binary digest, pg.log,
vk.log, both outage logs, restore.log, headers.log, headersvk.log, ids.log
and cleanup.log. Both disposable projects were removed. The approved dashboard
leaf was inspected read-only. It is not merged here. The maintenance-origin
tests cover VFS reads outside the mounted foreground path. A complete
headless backup and integrated status publication still need separate gates.
