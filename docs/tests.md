# Tests Guide

For an isolated pre-release run, use the [native qualification checklist and recovery guide](lean-qa.md).
The wrapper delegates mounted selection and compatibility to the existing gate.

## Verification Matrix

StudioFS runs Linux PR verification automatically in GitHub Actions
(`.github/workflows/linux.yml`). The macOS, Windows, and smoke workflows are manual-only and can be started from the GitHub Actions UI
when hosted signal is useful.

For the native FSKit invalidation and rejected-open regressions, dispatch
Rust CI with `fskit_only` enabled. This runs the focused macOS tests with
MFMount.framework and skips the workspace and Windows jobs. It requires no
mounted filesystem. Leave the option off for the usual verification matrix.

FSKit work is [deferred](roadmap.md), so its unit tests are excluded from the
default `studiofs-macfuse` test run. All-features Clippy still compiles them.
Run them on macOS with `MFMount.framework` installed:

```bash
cargo test -p studiofs-macfuse --features fskit-tests --lib fskit
```

The authoritative matrix — what each job checks, what is not covered
automatically, and the compile/unit/smoke distinctions — lives in
[docs/contributing.md](contributing.md#verification-matrix).

For the final 2026-04-19 canonical contract validation surface, start with
[docs/local-first-validation-matrix.md](local-first-validation-matrix.md).
That document is the focused `local validation` entrypoint and splits fast/local,
offline/replay, infra-backed, and bridge checks before you jump to the broader
workspace commands below.

For final encryption-at-rest acceptance, use the
[final encrypted-at-rest acceptance gate](local-first-validation-matrix.md#final-encrypted-at-rest-acceptance-gate).
It collects the encrypted-object unit, integration, E2E, platform smoke, and
performance checks that should be recorded before closing the feature.

For the measured POSIX conformance of the Linux FUSE mount (pjdfstest and fsx
against a live mount with an ext4 control, plus failure classification and
reproduction steps), see [docs/posix-conformance.md](posix-conformance.md).
The runners live in `tools/posix-conformance/` and are manual, root-gated
measurements, not CI gates.

### PostgreSQL sync contract

The PostgreSQL lifecycle contract is documented in
[pg-sync-contract.md](pg-sync-contract.md). It is a documentation-level gate
for serving-first mount, checkpoint-first bootstrap, bounded/paged/resumable
catch-up, frozen startup targets, read/write authority, checkpoint lag,
finite-history recovery, and local-only destruction. It does not claim live
PostgreSQL or mounted runtime behavior. The canonical contract's Validation
Boundary summarizes focused runtime coverage and lists the remaining benchmark
and environment-gated checks. Keep focused coverage for local-only destruction.

Run the four focused contract checks:

```powershell
cargo test -p studiofs --test architecture_vocabulary_test pg_sync_contract_contains_required_invariants -- --nocapture
cargo test -p studiofs --test architecture_vocabulary_test related_docs_link_to_canonical_pg_sync_contract -- --nocapture
cargo test -p studiofs --test architecture_vocabulary_test configuration_docs_describe_pg_sync_checkpoint_bootstrap -- --nocapture
cargo test -p studiofs --test architecture_vocabulary_test active_docs_drop_superseded_pg_startup_wording -- --nocapture
```

---

## Test Layers

1. Fast local/unit tests (default).
2. PostgreSQL-only ignored metadata and CLI regressions, run automatically in Linux CI.
3. Selected live S3 and combined S3/PostgreSQL regressions, run automatically in Linux CI.
4. Other ignored integration tests that need RustFS/S3, mounted filesystems, or multiple processes.

### Mounted adaptive compression

The registered `mounted-compression` scenario writes 2 MiB USDA-like text,
repetitive float scanlines, and deterministic high-entropy bytes with volume
policy `zstd:3`. It waits for observable safe publication, authenticates remote
SFEC envelopes, and checks STFS v3 plus 64 KiB encryption frames and at least
50% storage savings for compressible fixtures. Entropy must remain STFS v2.
Independent empty-cache peers perform seeded cold ranges of 4, 16, 64, and
256 KiB before a separate complete-file readback. Per-file GET/decode counters
substantiate each cold read; complete-cache insertion counters are also retained.
Cold describes the state before the read, and permits the reader to cache a
complete object while serving it.
The sizes describe mounted requests; this scenario does not require a particular
S3 range-transfer strategy or measure bandwidth.
After switching to `off`, distinct new data must be v2 and a fresh peer must
still read all old v3 and new v2 bytes.

Rebuild the native product and runner, then run only this scenario:

```bash
cargo build -p studiofs -p studiofs-e2e
cargo run -p studiofs-e2e -- run mounted-compression --studiofs-bin target/debug/studiofs --platform linux-fuse --run-id compression-linux --retain always
```

Use `macos-fuse` on a macOS host with macFUSE for the second acceptance platform.
Native `windows-winfsp` with `target/debug/studiofs.exe` is a separate gate.
All require working S3/PostgreSQL services and the platform's native driver.
Retain `compression.json`, per-object evidence, cold-start records, per-file
read hashes/ranges, runtime snapshots, and runner logs under the run sandbox.
This is correctness acceptance without a performance threshold. The manual
Linux full gate also selects it; focused helper/runner tests do not establish
mounted acceptance. See [the execution plan](plans/sfs-1094-mounted-compression.md)
for focused checks and evidence requirements.

### Upload deletion dispatch

Run the focused uploader tests and the release-mode bounded-work checks:

```powershell
cargo test -p studiofs-vfs --lib vfs::upload_lifecycle::worker::tests:: -- --nocapture
cargo test -p studiofs-vfs --release --lib deletion_sweep -- --nocapture
cargo test -p studiofs-vfs --lib unlink_immediate_cleanup_removes_pending_upload_payload_artifacts -- --nocapture
```

The deletion-sweep tests count copied markers and inspected delayed entries
while dispatching a known ready burst, including zero initial delay. These
checks establish bounded algorithmic work, not measured latency or throughput.
With 128 retained markers and 128 ready dispatches, the unchanged-state checks
expect zero additional marker copies and delayed-entry inspections. A newly
inserted marker still triggers a full cleanup of the current queues; the
source-derived marker-copy and delayed-filter cost is `O(D + Q)` per observed
deletion-state change, rather than per dispatch, for `D` retained markers and
`Q` queued delayed items.
The uploader retains deletion markers for the VFS lifetime and rejects late
admission of work for an already-deleted inode. No mount or remote service is
required for these checks.

### Lock-order guard doctests

The Ubuntu "Local-first offline VFS fast checks" step in `.github/workflows/linux.yml`
runs the focused `LockOrderGuard` doctests:

```powershell
cargo test -p studiofs-vfs --doc lock_order
```

Expect three tests: one passing usage example that checks the public guard
export and two `compile_fail` checks for `!Send` and `!Sync`. A filter matching
no tests still exits successfully, so the CI task first lists the doctests and
fails unless exactly three match; update that count when adding, moving, or
removing these doctests. Stable rustdoc does not check `compile_fail` error
codes, so the usage example's export check is what keeps an unresolved import
from satisfying the `compile_fail` cases. The unit-test
`assert_not_impl_any!(LockOrderGuard: Send, Sync)` in `lock_order.rs` covers
the same property under `--all-targets`, which excludes doctests. Rocky Linux
and the manual macOS/Windows jobs do not run this doctest command.

### PostgreSQL CI gate

The automatic Linux gate in `.github/workflows/linux.yml` starts an ephemeral `postgres:18-alpine`
service and runs the ignored tests in `studiofs-meta`'s `pg_engine` module and
the `studiofs` CLI binary, serially. It skips the scalability benchmark,
which remains a separate [performance measurement](plans/sfs-720-validate-monolithic-bootstrap-checkpoint-scalability.md).
It also runs the selections below in the same task, where RustFS and
PostgreSQL are both available. The gate lists each selection before running it,
prints the selected count and Cargo's pass/failure totals, and fails if a
service is unhealthy or a selection matches zero tests. PostgreSQL uses
test-only trust authentication.

For local runs, the ignored test helpers load `STUDIOFS_TEST_PG_DSN` from the
workspace `.env` file when it is not already set. On macOS, use the OrbStack
Docker context for the local PostgreSQL service.

```bash
cargo test -p studiofs-meta pg_engine::tests:: --lib -- --ignored --test-threads=1 --nocapture --skip checkpoint_scalability
cargo test -p studiofs --bin studiofs cli:: -- --ignored --test-threads=1 --nocapture
```

The `cli::dump_load::tests` PostgreSQL cases cover the dump/load
contract: a 0.2.5+ dump round-trips through a different volume ID, `dump`
refuses a volume whose baseline checkpoint is not published, and a failed load
rolls back every row. Unit cases refuse a version 4 (0.2.4) dump with the
upgrade instruction, refuse a manifest with a newer component, and reject a
mixed `client_id` batch before PostgreSQL is contacted. Take a backup before
you run `load` against anything but a disposable test database.

```bash
cargo test -p studiofs --bin studiofs cli::dump_load::tests -- --include-ignored --test-threads=1
```

The two `redis` cases in that module also need `STUDIOFS_TEST_REDIS_URL`
(see the Redis-compatible transport live tests below). The PostgreSQL CI job
runs the CLI suite with `--skip redis`.

### Live S3 and Combined S3/PostgreSQL CI Gate

The automatic Linux gate in `.github/workflows/linux.yml` starts the
`rustfs/rustfs:latest` image on a loopback-only dynamic port, then checks
service health before running tests. The DataStore tests create the disposable
`studiofs-test` bucket before the later VFS and combined tests use it. The gate
passes fixed `studiofs` / `studiofs123` test-only credentials to RustFS through
environment variable names, so the launch command does not echo their values.
Each selection is listed and checked for a nonzero count before execution, and
all selected tests run serially.

The S3-only regression set covers DataStore upload/read/delete behavior and VFS
published-payload retrieval after a cold reopen and partial-overwrite
publication:

- `put_and_get_object`
- `put_and_get_by_key`
- `object_exists_lifecycle`
- `delete_object_idempotent`
- `large_multi_object_write`
- `committed_random_unaligned_reads_match_payload_after_publish_and_cold_reopen`
- `large_file_partial_overwrite_reuploads_only_touched_extents`

The CI gate selects each listed test by exact name and verifies every
selection is nonzero, so adding another ignored test does not silently expand
the gate.

The eight tests below require both S3 and PostgreSQL and are selected explicitly
by name in the same gate:

- `destroy_fails_cleanly_with_incorrect_s3_permissions`
- `destroy_local_only_removes_local_state_and_keeps_remote`
- `destroy_full_removes_local_s3_and_postgres_state`
- `dump_load_restores_volume_and_discovery_reads_data`
- `dump_load_rejects_target_with_snapshot_v2_without_breaking_other_volumes`
- `dump_load_rejects_replacing_uuid_with_reachability_or_upload_state`
- `dump_load_into_new_metadata_server_ignores_other_volume_accounting`
- `dump_load_rejects_accounting_row_committed_while_load_waits`

For local runs, start RustFS and PostgreSQL and configure the `STUDIOFS_S3_*`
and `STUDIOFS_TEST_PG_DSN` variables as described in
[Local Setup](development.md#local-setup). Run the DataStore commands first
because their setup creates the bucket used by later commands:

```bash
cargo test -p studiofs-data --test integration_test put_and_get_object -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs-data --test integration_test put_and_get_by_key -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs-data --test integration_test object_exists_lifecycle -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs-data --test integration_test delete_object_idempotent -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs-data --test integration_test large_multi_object_write -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs-vfs --test vfs_test committed_random_unaligned_reads_match_payload_after_publish_and_cold_reopen -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs-vfs --test vfs_test large_file_partial_overwrite_reuploads_only_touched_extents -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test destroy_test destroy_fails_cleanly_with_incorrect_s3_permissions -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test destroy_test destroy_local_only_removes_local_state_and_keeps_remote -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test destroy_test destroy_full_removes_local_s3_and_postgres_state -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test dump_load_test dump_load_restores_volume_and_discovery_reads_data -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test dump_load_test dump_load_rejects_target_with_snapshot_v2_without_breaking_other_volumes -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test dump_load_test dump_load_rejects_replacing_uuid_with_reachability_or_upload_state -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test dump_load_test dump_load_into_new_metadata_server_ignores_other_volume_accounting -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test dump_load_test dump_load_rejects_accounting_row_committed_while_load_waits -- --ignored --exact --test-threads=1 --nocapture
```

The optional HTTPS S3 fixture is excluded because the disposable RustFS service
is plain HTTP. Mounted FUSE/WinFSP smoke gates and the remaining ignored S3 tests
stay separate.

### Local Ownership During Full Destroy

The process regression waits for the destroy confirmation prompt, opens the same
local database in the test process, then confirms full destroy. It checks that
destroy fails before remote deletion, the S3 marker bytes are unchanged, and the
PostgreSQL volume row remains. It requires the S3/PostgreSQL environment above
and an existing test bucket:

```bash
cargo test -p studiofs --test destroy_test destroy_full_refuses_active_local_metadata_before_deleting_remote_state -- --ignored --exact --test-threads=1 --nocapture
cargo test -p studiofs --test destroy_test destroy_local_only_refuses_active_local_metadata -- --exact
```

This proves exclusion against another process using the same local database;
it does not prove that remote peers are quiescent.

### Shutdown and Upload-Idle Regressions

Run these focused regressions when changing shutdown ownership, shutdown error
replay, or the upload-idle notification protocol:

```bash
cargo test -p studiofs-cache wait_for_idle_wakes_after_last_completion -- --nocapture
cargo test -p studiofs-vfs concurrent_shutdown_callers_observe_first_error -- --nocapture
cargo test -p studiofs-vfs cancelled_shutdown_owner_can_be_retried -- --nocapture
cargo test -p studiofs-vfs shutdown_result_reports_local_payload_sync_failure -- --nocapture
cargo test -p studiofs-vfs shutdown_replay_preserves_typed_error_for_owner_and_waiter -- --nocapture
```

### Adversarial CLI Janitor safety

Run the deterministic writer/claim and server-applied DELETE response-loss
regressions without external services:

```sh
cargo test -p studiofs --bin studiofs janitor_safety_ -- --nocapture
```

The live CLI acceptance tests use the shared test services from
`STUDIOFS_TEST_PG_DSN` and `STUDIOFS_S3_*` (process environment first, then the
workspace `.env`). Each test isolates itself with a fresh volume row and a unique
bucket prefix, and the bucket must already exist. Run the focused selection
serially, because the janitor holds one global PostgreSQL lock (the same commands
work in PowerShell):

```sh
cargo build -p studiofs --bin studiofs
cargo test -p studiofs --bin studiofs live_cli_disposable_ -- --ignored --nocapture --test-threads=1
```

For the workspace command `cargo test --workspace --all-targets -- --ignored
--nocapture --test-threads=1`, Cargo builds the standalone CLI because integration
test targets are selected. The ignored tests locate it from their harness path in
either `deps` or `build`, so that command needs no separate build step. CLI output
is retained under `target/janitor-live/`. Existing opt-in provider verification
remains separately selectable with
`live_s3_resumable_listing_covers_every_object`.

Scenarios that control the services themselves run in `studiofs-e2e` with Compose
infrastructure. `janitor-postgres-restart-recovery` stops PostgreSQL around a CLI
deletion and is part of the full E2E target. `janitor-live-benchmark` is the
opt-in synthetic listing benchmark described in
[the benchmark notes](perf/sfs-979-janitor-benchmark.md):

```sh
cargo run -p studiofs-e2e -- run janitor-postgres-restart-recovery --studiofs-bin target/debug/studiofs --infra compose --retain always
```

`published-volume-fixture-capture` is the opt-in fixture capture of the bytes a
published release writes at `init`. Pass the published binary; the scenario
requires Compose infrastructure so only the runner's test-only credentials reach
the artifacts under
`target/e2e-runs/<run-id>/artifacts/scenarios/published-volume-fixture-capture/published-volume/`.
`tools/fixtures/capture-published-volume-fixtures.ps1` downloads and verifies
v0.2.2 and v0.2.4, runs the scenario, and copies the artifacts into
`crates/studiofs-meta/tests/fixtures/published-<tag>/`:

```sh
cargo run -p studiofs-e2e -- run published-volume-fixture-capture --studiofs-bin <published studiofs> --infra compose --run-id fixture-capture-v0-2-4 --retain always
```

### Release E2E Gate

### Local redb ownership

The native release build jobs run these focused checks on Windows, Linux,
and macOS. Run the same commands from the repository root on the platform
being checked.

```text
cargo test --locked -p studiofs-meta --lib redb_access_
cargo test --locked -p studiofs-cache --lib redb_access_
cargo test --locked -p studiofs --test redb_ownership redb_access_
cargo test --locked -p studiofs-vfs --lib shutdown_owns_epoch_retry_before_reopening_local_stores
```

The tests cover real file locks, redb 4.4.0 and 5.0.1 access in both
directions, read-only snapshot reads, interrupted close followed by explicit
recovery, and immediate reopen after shutdown joins workers. Windows tests
check byte preservation after close or under a generation-byte lock, since
Win32 exclusive byte-range locks also deny raw file reads by other handles.
The process-level CLI checks exercise local probes. Compatibility and dry-run
stop at the missing PostgreSQL binding on their disposable fixture.

### Mounted release gate

Before a release, run `tools/release/e2e_gate.py` once on each release platform:
Windows/WinFSP, Linux/FUSE and macOS/macFUSE. Run it from a clean commit,
because the summary records the source commit. The script refuses uncommitted
changes unless `--allow-dirty` is passed, and such a run is not release evidence.
It needs Cargo, Python 3.11+, Docker Compose, the native mount driver, access to
public GitHub releases and local Git tags for the required published sources.
On Windows, run `python` instead of `python3`.

```sh
python3 tools/release/e2e_gate.py
```

The gate first builds `target/release/studiofs`, `studiofs-e2e` and the verified
compiled test successor (`tools/test_successor/build.py --require-complete`).
Then it runs four steps, each with its own run id `<prefix>-<step>`:

| Step | What runs | Notes |
|---|---|---|
| `scenarios` | `studiofs-e2e run --scenario release-gate` with the release binary | Excludes fixture capture, the Janitor benchmark, the forward-compat matrix and Valkey-only scenarios. Scenarios for another OS, such as `mounted-macos-mmap-exec` off macOS, are reported as `skipped`. |
| `valkey` | `studiofs-e2e run --scenario mounted-metadata-access-revocation-valkey --meta-backend valkey` | The Valkey-only release scenarios (`VALKEY_SCENARIOS` in the gate), which the PostgreSQL `release-gate` run would only skip. Part of `--scenarios-only`. |
| `forward` | `tools/test_successor/run_compat_matrix.py --release-forward` | For 0.3 patches, upgrade from [the two required sources](persisted-format-compatibility.md#forward-verification-for-03-patches) on PostgreSQL and Valkey. Count 0.3.0 once for 0.3.1. |
| `crash` | `tools/test_successor/run_compat_matrix.py --crash-rollback` | Synthetic successor and crash/rollback fault injection. Historical binaries are opt-in for standalone runs. |

The forward step reads the workspace version from `Cargo.toml`. For 0.3.6
it requires published `v0.3.0` and `v0.3.5` and their host archive checksums.
It verifies each archive, binary, tagged lockfile and build provenance before
starting the backend runs. A missing release fails the step. Each source has
a backend summary and separate PostgreSQL and Valkey sandboxes under
`<root>/<prefix>-forward/`. Require four PostgreSQL cells and three Valkey
cells per source, with no skips and a final tree for each run.

Before it builds, the gate checks that `cargo` and `docker` are on `PATH`
and that `docker info` reaches a running engine. On macOS that engine is
OrbStack through its Docker context, so start OrbStack first. Every step runs even when an earlier one fails. The gate prints a summary,
writes `target/e2e-runs/<prefix>-summary.json` with each step's status,
failed and skipped scenarios and matrix cell counts, and exits 1 when any step
failed. Retained sandboxes follow `--retain` (default `on-failure`).

Report the gate result as recorded. Under the
[compatibility policy](persisted-format-compatibility.md#scope-and-binding-decisions),
a client downgrade failure alone does not block release. A failed supported
upgrade, loss of interoperability between supported peers or a data integrity
failure still blocks release. Historical rollback requirements apply only to
the releases named in those reports.

To rerun one failed step against the binaries from the previous build, pass
`--skip-build` and `--step` (repeatable). Without `--allow-dirty`, the gate
refuses `--skip-build` when the test-successor manifest was built from a commit
other than `HEAD`:

```sh
python3 tools/release/e2e_gate.py --skip-build --step forward --run-id-prefix release-gate-retry
```

`--scenarios-only` selects just `scenarios` and `valkey`. Use it for repeated
runs, then run `--step forward` separately or include it in the full final gate.
`--repeat N` builds once and runs the selected steps N times, with run ids
`<prefix>-r<i>-<step>`, and stops after the first iteration with a failed step.
One iteration's sandboxes take a lot of disk space, so `--cleanup` deletes the
run directories of each passed iteration before the next one starts. The
summary keeps their results without the deleted `report` path and marks them
`"cleaned": true`. The last iteration and a failed one stay on disk. A run
directory that still contains a mount point is never deleted: the gate keeps it,
prints a warning and records `"cleaned": false`, because a mount that outlived a
passing run is a leak to investigate:

```sh
python3 tools/release/e2e_gate.py --scenarios-only --repeat 10 --cleanup
```

`v0.2.4` and `v0.2.2` publish no Intel macOS binary. On that host the
historical crash cells are reported as `skipped`, which makes that step
incomplete. A missing required forward archive fails the gate.

Selecting the forward-compat matrix outside the gate, for example through a
numbered range that covers every registered scenario, fails it immediately when
the compiled test successor has not been built.

On macOS, set `STUDIOFS_E2E_MOUNT_ROOT` in the repository `.env` first; the
runner reads it for every mounted client. `--timeout` is the per-scenario child
timeout (default five minutes) and is passed to every step.

### Valkey daily snapshot policy

Both scenarios require a working Linux FUSE mount environment, Docker Compose
with Valkey, and a real StudioFS 0.2.8 executable. Both check its version.
The current CLI needs debug assertions for the runner-controlled policy clock.
Only policy decisions and confirmation use that clock. Leases, publication
and polling use real time. Run each scenario independently from the repository
root with a fresh run ID. Set the path below to the 0.2.8 executable.

```bash
export STUDIOFS_E2E_LEGACY_028=/absolute/path/to/studiofs-0.2.8
cargo build --locked -p studiofs -p studiofs-e2e --bin studiofs --bin studiofs-e2e
target/debug/studiofs-e2e run snapshot-valkey-daily --studiofs-bin "$PWD/target/debug/studiofs" --meta-backend valkey --infra compose --retain always --run-id "daily-$(date +%s)"
target/debug/studiofs-e2e run snapshot-valkey-mixed --studiofs-bin "$PWD/target/debug/studiofs" --meta-backend valkey --infra compose --retain always --run-id "mixed-$(date +%s)"
```

The daily scenario checks restart and handoff. After cancelling the schedule,
it holds a separate read-only snapshot mount past the 60-second retention
period. It verifies that the payload stays readable through expiry and that
cleanup removes the artifact record, cut and lease after unmounting.
The mixed scenario checks
policy replacement by the legacy writer. Both are opt-in and excluded from
Linux full E2E, the release gate and the shared backend matrix.

### Daily snapshot timezone handoff (SFS-1227)

Scenarios 62 and 63 are opt-in. Linux full E2E, `release-gate` and
`backend-matrix` exclude both by default.

Use Linux FUSE, Docker Compose and two debug CLIs. Build the pre-update
fixture from `a9fe8ce5d` in a separate checkout. It supports the controlled
policy clock and Valkey activation with IANA 2025b. Released 0.2.8 lacks
the clock. Its PostgreSQL handoff is a separate historical check below.
No released legacy Valkey evaluator exists.

Run each order in its own Compose environment. These single-scenario
commands run directly, so they have no overall five-minute deadline.
The runner applies `--timeout` to [supervised scenario children](e2e-runner-contract.md#scenario-supervision-and-cleanup-gates)
in multi-scenario runs.

```bash
export STUDIOFS_E2E_TZDB_BASELINE=/absolute/path/to/pre-update/target/debug/studiofs
cargo build --locked -p studiofs -p studiofs-e2e --bin studiofs --bin studiofs-e2e
stamp=$(date +%s)
for backend in postgres valkey; do
  for order in old-first new-first; do
    target/debug/studiofs-e2e run "snapshot-tzdb-$order" \
      --studiofs-bin "$PWD/target/debug/studiofs" --meta-backend "$backend" \
      --infra compose --retain always --run-id "tzdb-$backend-$order-$stamp" || exit 1
  done
done
```

Each opt-in run sets one 01:01 America/Vancouver policy and switches clients
after the December 15, 2026 snapshot. Only the policy clock advances. The
new owner, higher fencing token and clock marker prove evaluation at 09:02Z
after both deadlines. The first ID must survive and December 16 must have
no early slot one minute before the second client's deadline (08:01Z for
2026f, 09:01Z for 2025b). Check all four exits and cleanup reports under
`target/e2e-runs/<run-id>/`. Inspect client logs and
`artifacts/scenarios/<scenario>/validation.json` for both SHA-256 hashes,
the four observations, generation 1 local slot keys, UTC due times and one
completed job and Ready snapshot per day.

### Mounted Find

Use the registered `mounted-find` scenario (66) on an approved disposable
host. It creates a synthetic volume in a per-run Compose project and
**stops and restarts its RustFS service** to force an upload failure.
Use a fresh run ID and keep the artifacts. Rebuild both binaries from
the same checkout after product changes.

```bash
cargo run -p studiofs-e2e -- list
cargo build --locked -p studiofs -p studiofs-e2e
target/debug/studiofs-e2e run mounted-find --studiofs-bin "$PWD/target/debug/studiofs" --platform linux-fuse --infra compose --meta-backend postgres --retain always
```

For a separate Valkey run, replace `--meta-backend postgres` with
`--meta-backend valkey` and use a new run ID.

Linux requires libfuse3, a usable `/dev/fuse` and `fusermount3`. Unix
runs also require `xargs -0` and `stat`. On Windows run the same scenario
with the two `.exe` paths and `--platform windows-winfsp`. For macOS smoke,
[configure the mount root](#real-mounted-e2e-runner-contract) and use
`--platform macos-fuse`. The scenario selects macFUSE. FSKit does not
qualify. Only an actual pass and successful cleanup on each native host
count for that platform.

Inspect `report.json`, `cleanup.json` and
`artifacts/scenarios/mounted-find/{find.ndjson,paths.nul}` under
`target/e2e-runs/<run-id>/`. The [Find gate](local-first-validation-matrix.md#metadata-search-gate-adr-0021)
checks the local serving view against known bytes and mounted attributes,
including a dirty child under a synced parent. Linux and Windows require
a deferred create with distinct admission and commit timestamps. On macFUSE,
the first stat after open can already reflect the commit. The `open-drafts`
phase checks all 64 live drafts against open handles and checks the settled
attributes after release. The scenario lists `open-drafts.json` in
`report.json` with both counts and `deferred_verified: false`. It does
not establish pre-commit visibility.
Run the VFS tests `serving_view_matches_mount_without_payload_demand` and
`direct_roots_see_scratch_and_pending_creates_under_a_readable_parent`
separately for that invariant.

Linux FUSE and macFUSE must create both links. Find must return both hard
link names with one inode and list the directory symlink without descending
into it. Unix passes the original NUL-delimited path bytes, including an
invalid UTF-8 name, through `xargs -0 stat` outside the UTF-8 tree validator.

Windows attempts both native operations and records their outcomes in
`windows-links.json` beside `find.ndjson`. A successful creation requires
the same link checks as Unix. The scenario accepts two fallback cases.

- `distinct_file_os_error` 50 (`ERROR_NOT_SUPPORTED`) for a hard link.
  The scenario creates a separate file with the same bytes and requires a
  different inode.
- `missing_symlink_os_error` 31 (`ERROR_GEN_FAILURE`), 50 or 1314
  (`ERROR_PRIVILEGE_NOT_HELD`) for a directory symlink. On error 31 the
  scenario first verifies the target frame is readable and retries once.
  If creation still fails with an accepted error, the tree must omit the
  link and `--type l` must return no matches.

On WinFSP 2.2.26286.14d6e02, both the PostgreSQL and Valkey runs recorded
error 50 for the hard link and error 31 for the directory symlink. Both
operations succeeded on the same host's local drive. The mounted runs
verified the separate file and empty symlink result. They do not establish
native link support on that WinFSP mount.

Check the exact frame paths, scratch inclusion, retained trash exclusion,
filter counts and a budget stop (exit 5).
Two paused readers must finish across a rename, while the third search
gets 6. Check the sticky upload error and exclusion from synced results,
then exit 3 after unmount.

For the separate [million-path benchmark](perf/sfs-1112-find-benchmark.md#reproduce),
use a quiet host and run the single ignored release probe from the repository
root. The temporary database lives under `target/studiofs-tests`.

```bash
cargo test --locked --release -p studiofs-vfs --lib vfs::find::benchmark::million_paths -- --exact --ignored --nocapture --test-threads=1
```

Require one selected test. The benchmark measures the warm local metadata
walk, memory and concurrent foreground calls. The five-second target
applies to a standalone warm walk. It excludes IPC, CLI formatting and
native filesystem operations.

### Mounted path sync qualification

Scenarios 64 and 65 are registered. Native qualification for
[ADR 0016](adr/0016-per-path-sync-status-and-barrier.md) is pending. The
[validation matrix](local-first-validation-matrix.md#planned-per-path-sync-status-gate-adr-0016)
lists the ordinary tests that can run without a mount.

Use an approved disposable host with its native driver and an isolated
Compose project. The scenarios stop and restart the run's RustFS and
metadata services. Build both binaries from the same candidate. For
`mounted-path-sync` (64), run both backend choices on Linux FUSE and
WinFSP, plus a macFUSE smoke run. Use the corresponding `.exe` paths on
Windows.

```bash
cargo build -j2 -p studiofs -p studiofs-e2e
target/debug/studiofs-e2e run mounted-path-sync --studiofs-bin target/debug/studiofs --infra compose --meta-backend postgres --retain always
target/debug/studiofs-e2e run mounted-path-sync --studiofs-bin target/debug/studiofs --infra compose --meta-backend valkey --retain always
```

Check recursive status and a timeout (exit 2) while RustFS is stopped.
The runner establishes the outage. The CLI reports `uploading`, which
does not identify an S3 outage on its own. Start a second wait. Require
that same wait to show a zero metadata gap during upload, then a positive
gap for late finalization before shared acknowledgement. After success, check peer
bytes and EOF separately. Verify that a later write stays outside the
rename snapshot and that losing the mount during a wait returns exit 3.

For `mounted-sync-xattrs` (65), use PostgreSQL on Linux FUSE and macFUSE.
Provide `getfattr` and `setfattr` on Linux or `xattr` on macOS, plus
`cp -a` and an rsync that preserves extended attributes. The runner
first tries `rsync -aX -n` on empty off-mount directories. If that exits
nonzero, it tests `rsync -a --extended-attributes` with a real disposable
off-mount copy because Apple openrsync can fail on sidecars during a dry run.
The control and both copies from the mount must preserve the exact bytes,
EOF and ordinary file and directory attributes, with no reserved names
listed. Each tool copies from the mount once, without retries. WinFSP uses
the CLI.

```bash
target/debug/studiofs-e2e run mounted-sync-xattrs --studiofs-bin target/debug/studiofs --infra compose --meta-backend postgres --retain always
```

Check all four attributes on a file and directory before and after
publication. Reserved names must stay hidden from listings and reject
mutation. For each run, inspect `report.json` and
`artifacts/scenarios/<scenario>/path-sync.ndjson` under
`target/e2e-runs/<run-id>/`. Require an actual pass and successful cleanup.

Separately, use the [pinned xfstests harness](../tools/xfstests/README.md)
on an approved Linux ext4 host with fresh dedicated volumes. Compare
`generic/020`, `037`, `093`, `097`, `337`, `377`, `403`, `486`, `611`,
`618` and `728` with the pre-change baseline under the same profile.
Investigate skips, missing reports, timeouts and failures before claiming
no regressions.

### Supported-Release Forward-Compatibility Matrix

`mounted-forward-compat-matrix` (alias `forward-compat-matrix`) is the opt-in
mounted compatibility matrix. Its standalone synthetic mode runs the workspace baseline binary, the compiled
`test-successor` binary (successor build, verified via
`python3 tools/test_successor/build.py --require-complete`), and optionally the published
`v0.2.4` binary against isolated Docker Compose PostgreSQL and RustFS services
with a separate local `redb` per client. It writes
`artifacts/scenarios/mounted-forward-compat-matrix/forward-compat-matrix.json`
recording binary SHA-256 digests, format/PostgreSQL schema versions,
event/checkpoint protocol versions, declared successor changes, and per-cell
pass/fail/skipped outcomes. Future released pairs (such as `0.2.5/0.2.7`,
cross-backend runs) append to the `pairs` array in that report.

```sh
python3 tools/test_successor/run_compat_matrix.py --run-id release-matrix --retain always
```

With `--include-legacy`, the wrapper uses authenticated `gh` to download and SHA-256-verify the published `v0.2.4`
binary on Windows, Linux and Apple-silicon macOS, and the `v0.2.2` binary
when `--crash-rollback` is passed. `--v024-bin`/`--v022-bin` use a local binary
instead, and `--skip-v024`/`--skip-v022` leave those cells out. The published
Linux binaries link `libfuse3.so.3`. On distributions that ship only
`libfuse3.so.4` (libfuse 3.17+, such as Ubuntu 26.04), the wrapper aliases
`libfuse3.so.3` to the host library in `target/sfs-1002-published/lib`
and adds that directory to `LD_LIBRARY_PATH`. libfuse 3.17+ still exports the
`FUSE_3.x` symbols those binaries use.

On Windows/WinFSP, native POSIX `setxattr`/`getxattr` syscalls are reported as
platform-gated (`skipped`), while the xattr capability cutover and refusal
(`event.set_user_xattr.v1`) run on every platform. The fenced `v0.2.4` cell
runs only when explicitly selected and a binary is available.

For crash recovery, run the same registered scenario with the crash and rollback
checks enabled. For optional historical coverage, verify the native v0.2.2 and v0.2.4 binaries against their
published release checksums. The v0.2.2 binary provides the format-5 adoption
case. Use a fresh run ID and keep the report and CLI logs.

```sh
python3 tools/test_successor/run_compat_matrix.py --crash-rollback --run-id compat-crash --retain always --v022-bin <verified-native-v0.2.2-binary> --v024-bin <verified-native-v0.2.4-binary>
cargo run -p studiofs-e2e --locked -- run janitor-postgres-restart-recovery --scenario snapshot-materializer-takeover --studiofs-bin target/debug/studiofs --infra compose --retain always --run-id compat-maintenance
```

The crash run records cancellation and recovery operations in the matrix
report. PostgreSQL faults are installed only inside the runner's disposable
Compose database. An unclean exit at the redb revision marker is available
only in the compiled test successor. Cell 4 also cancels lease renewal on
both mounted clients and force-kills the baseline while its restart replay
waits behind an `event_log` lock. Every crash and restart step records an
operation showing that the policy and publication epochs did not decrease.
Each platform uses its native
`studiofs` executable name. See
[the ExecPlan](exec-plans/SFS-1020-crash-rollback-validation.md)
for the exact evidence commands and remaining failures.

To count SQL statements in a file-payload publication batch, run
`python3 tools/test_successor/check_publication_statements.py <compose.log>`
with the instrumented PostgreSQL log described in the ExecPlan.

For backend recovery, select
`live_cli_disposable_retires_abandoned_upload_but_protects_delayed_publication`
to verify actual S3 removal of a retired upload and protection through delayed
metadata publication. Its focused metadata counterpart is
`abandoned_uploaded_objects_retire_only_after_local_publication_is_settled`
in `studiofs-meta`; it requires an explicitly configured disposable
`STUDIOFS_TEST_PG_DSN` and `-- --ignored`. The write, delete, unmount, CLI
Janitor path is covered by
`janitor_session_retires_uploads_its_client_abandoned_before_publication` under
the same prerequisites.

The deterministic writer interleaving uses test metadata, and process acceptance
seeds PostgreSQL ownership rows. Neither substitutes for a live mounted writer
or Windows signal-delivery acceptance. See the living
[Janitor safety plan](exec-plans/SFS-978-adversarial-janitor.md) for exact verified
coverage and outstanding platform gates.

### Rolling upgrade and encrypted payloads

For a 0.3 patch, `--mixed-baseline-workspace` builds the locked workspace
and runs the same published sources as [the forward step](#mounted-release-gate).
Use the release gate for final evidence. The optional historical command below
runs only the official 0.2.8 source on PostgreSQL and Valkey. For 0.3.4 the
owner runs it once at final qualification. Use a fresh run ID.

```sh
python3 tools/test_successor/run_compat_matrix.py --historical-028 --run-id manual-028-to-034 --retain always
```

Keep the published peer mounted while the other client upgrades on its
original cache. Check writes in both directions, peer remount, a cold snapshot
and pending upload recovery after forced termination. The PostgreSQL run also
interrupts and retries automatic core expansion with the compiled successor.
While the retry is blocked before commit, the published peer must publish a
marker that the successor then reads. Valkey fingerprints the volume namespace
and verifies that adding and removing a snapshot proof changes and restores
the digest. Valkey has no product expansion mechanism in 0.3.0. The release
introducing one must add mounted coverage.

The PostgreSQL run uploads immutable SFEC v1 captures from v0.2.0 and v0.2.4
to RustFS. It checks full and selective reads, authentication failures and
restoration. The manifest in crates/studiofs-data/tests/fixtures/cross-release
pins both producers. Never regenerate these objects in CI.

Retain `forward-compat-matrix.json` and `mixed-release-final-tree.json` under
each run's `artifacts/scenarios/mounted-forward-compat-matrix/`. For the
manual command, the run ID suffixes are `-028-postgres` and `-028-valkey`.
Keep the `-028-backend-matrix.json` summary alongside those directories.
A skipped operation or missing report fails verification.

The following historical evidence used the initial 0.3.0 selection.

On 2026-12-15, clean commit `db2b93ac45c83864db457c03217ad39fcec99c30`
passed on Windows x64 with WinFSP 2.2.26286.14d6e02, postgres:18-alpine,
rustfs/rustfs:latest and Valkey 9.2.1. The run used `--port-range 37200-37249`
and one candidate SHA-256 `aa55838251aa8bac52df6a34ac833a489108571dfac01aa1366be651e5f84e13`.

| Run ID | UTC including cleanup | Result |
| --- | --- | --- |
| `sfs985-20261215093411` | 07:35:34-07:37:21 | 0.2.5 PostgreSQL 4/4 |
| `sfs985-20261215093411-028-postgres` | 07:37:23-07:38:43 | 0.2.8 PostgreSQL 4/4 |
| `sfs985-20261215093411-028-valkey` | 07:38:45-07:40:00 | 0.2.8 Valkey 3/3 |

All trees converged. Refusal checks cover mounted access and raw bucket
contents. They do not fingerprint every metadata relation or session.

### Published 0.2.5 and Workspace Release Matrix

This historical selection applies to 0.2.x candidates after 0.2.5 and to the
initial 0.3.0 rollout. For 0.3.0 the explicit command also exercises 0.2.8
on both backends. Later 0.3 patches use the [patch selection](#mounted-release-gate)
instead. Use Python 3.11+ and a native host with Docker Compose and a supported
mount driver.

```sh
python3 tools/test_successor/run_compat_matrix.py --mixed-baseline-workspace --run-id mixed-release-matrix --retain always
```

The wrapper verifies the host's published v0.2.5 archive by SHA-256 and
builds the current workspace debug client (`target/debug/studiofs`) with
`--locked` from a clean commit. The candidate's `client_release` must match
`[workspace.package].version` in the root `Cargo.toml` and be a 0.2.x release
newer than 0.2.5 or a 0.3.x release. The provenance records the expected release. The report
rejects dirty and synthetic builds. All non-dev `redb` dependencies of the
workspace must resolve to one 5.x version. `--mixed-025-026` remains an
alias. Windows, Linux and macOS checks cover release profiles and packaged
artifacts. The 0.2.5 client creates and populates the shared volume before
the workspace client joins. Each mount uses its own cache and metadata database.
Both clients must pass
`compatibility` and a migration dry run (`upgrade --dry-run` on 0.2.5, `mupdate --dry-run` on the candidate) before the first candidate mount
and after final convergence.

The four cells cover bidirectional namespace and file mutations, fresh
checkpoint bootstrap after pruning, warm event replay across a stop and
remount, and publication of previously unpublished payloads after a restart
with S3 offline. Restore the metadata controller before remounting. Both releases read the other's checkpoint and payloads.
Each checkpoint check validates the published `metadata_state` checkpoint
the way a bootstrapping client does and requires format 4 read from the
checkpoint bytes, with no alternative encodings.

In each warm-replay gap, the peer is stopped and PostgreSQL triggers cancel
every checkpoint and prune. The writer then truncates, renames, unlinks and
removes entries the peer saw before it stopped, and writes a new file. After
remount, the peer must show the exact result. The report must list the
`add_entry`, `publish_regular_file_base_slices`, `set_attr`, `rename_entry`
and `remove_entry` event types.

The volume uses the default `init` settings, so compression is off. Both
binaries write raw STFS v2 fragments sealed with SFEC v1, and the marker
check requires that. The policy also lists `payload.stfs.v3` as required.
Both releases support it, but this matrix never writes v3 objects. The
`mounted-compression` scenario above covers STFS v3.

The 0.2.5 pair runs side by side, each client with its own cache. In this
pair a client switches releases only on a fresh cache. Same-cache rollback is
covered by the evidence in
[persisted-format-compatibility.md](persisted-format-compatibility.md#rollback-evidence).

The report records:

- the exact binary SHA-256 digests and production redb resolutions;
- the Compose service images and ports;
- the allowlisted non-secret client overrides (`client_settings`) and the
  maintenance fault (`maintenance_fault`);
- per-cell outcomes;
- the volume policy and format observations.

Its `observed_protocol` lists the checkpoint formats and the event types
captured in each warm-replay gap, before pruning removes those events. The
final tree comparison includes payload checksums.

### Snapshot-Policy Handoff Release Check (Required for 0.3.0)

Status: passed on PostgreSQL. It does not apply to Valkey, where no release runs
daily policies and 0.3.0 refuses to set one. The mixed-release matrix above
never transfers the snapshot evaluator lease, and the single-version timestamp
fixtures cannot show a skipped or duplicate slot across an upgrade. Snapshot
scheduling must record this check for the final 0.3.0 release candidate, and
that candidate must pass it.

If the Jiff candidate fails, the replacement is not an automatic release
blocker. Record the affected backend and the evidence, then ask the project
owner whether to fix and retest, keep the previous dependency for this release,
or revisit scope. The candidate chosen after that decision still has to pass
its applicable compatibility and data-safety checks.

Run it on PostgreSQL with the published 0.2.8 binary and the exact 0.3.0
candidate on the same volume:

1. Set one daily policy in `America/Vancouver`. Let the 0.2.8 client hold the
   evaluator lease and complete a slot.
2. Stop the 0.2.8 client. Let the candidate take the lease under the same policy
   generation. Setting the policy again resets the completed slot and would
   invalidate the check.
3. Reach the next slot. Assert its expected UTC instant, and exactly one job and
   one ready snapshot for each of the two slots.

Place the two slots around the 2026 Vancouver rule change where the published
client can run at that date. Both releases use the mount's system clock for
slot selection and controller time for lease fencing. Moving only the
controller clock cannot advance a daily slot. Use disposable runner-owned
services. Never change a host or shared service clock. Record both binary hashes.

### 0.3.0 release gate

Run on 2026-12-15 on commit `3b0680521b66a8f104602164e59bea65a6d5d9be` from clean
checkouts. Every step passed on the first attempt on this commit. Reports stay under
`target/e2e-runs/` on each test host and are not committed.

**Later product changes.** These runs do not cover two changes merged afterwards:

- `47f58772a`: on PostgreSQL, `read_client_sessions` reports a closed session as
  inactive even if the server clock steps back. Compatibility and activation checks
  use this result.
- `8c454ad21`: the WinFSP directory read callback emits one more trace event.

The other later commits change only tests, test tools and documentation.

| | Windows | Native Linux | macOS |
| --- | --- | --- | --- |
| System | Windows 11 26300, WinFSP 2.2.26286 | Ubuntu 26.04.1 (KVM), kernel 7.0.0-48, ext4, FUSE 3.18.2 | macOS 27.3 (26C62), Apple M5, macFUSE 5.5.0 |
| Docker, Compose | 29.10.1, 5.8.1 | 29.10.1, 5.8.1 | 29.8.2, 5.5.0 |
| Python | 3.13.7 | 3.14.4 | 3.14.3 |
| Run ID prefix `P` | `g31w` | `g31l` | `g30n` |
| `release-gate` scenarios, `P-scenarios` | 44 passed, 8 skipped | 50 passed, 2 skipped | 46 passed, 6 skipped |
| Valkey access revocation, `P-valkey` | 1/1 | 1/1 | 1/1 |
| Forward compatibility, `P-forward` | 8/8 | 8/8 | 8/8 |
| Crash and rollback, `P-crash` | 9/9 | 9/9 | 9/9 |
| Mixed 0.2.5 and candidate, PostgreSQL, `Pm` | 4/4 | 4/4 | 4/4 |
| Mixed 0.2.8 and candidate, PostgreSQL, `Pm-028-postgres` | 4/4 | 4/4 | 4/4 |
| Mixed 0.2.8 and candidate, Valkey, `Pm-028-valkey` | 3/3 | 3/3 | 3/3 |
| Client crash, metadata server and S3 outages, `Pf-postgres` | 3/3 | 3/3 | 3/3 |
| The same three faults, `Pf-valkey` | 3/3 | 3/3 | 3/3 |

Every skipped scenario needs another operating system. The scenario, Valkey access
and fault rows used the release build. The mixed-version rows used the debug build
listed below. The forward and crash rows used the debug binaries that
`tools/test_successor/build.py` builds from the same commit.

| Candidate SHA-256 | Release build | Debug build, mixed-version runs |
| --- | --- | --- |
| Windows | `75021bcefd2af83d2897afb4625b526ac5b915f4f55650b21dab85976a052c37` | `8a62cf41c3b933323f9e4ec932219b9703e9193645b7c6abf44873257112b062` |
| Native Linux | `74f7a41e4cb124902271ea6daf14a0d30a0212ddae1c0e849c1febed9ffe705f` | `64f9db53767b043c8aeeded26b10463de096cac44c1eca5071092ca73b2eabd0` |
| macOS | `36686b871fc2b7bda9f0d17ddfebb4a1e1e61f11944351862f35f345ed315a1a` | `2fd4f87900ba3f946a7a53aa0af87616177a63208b1f8510044666506cae43ce` |

**Snapshot policies.** These checks used the release build on native Linux. On
PostgreSQL, one policy generation moved from 0.2.8 to the candidate. The slots
`2026-12-14T14:39:00Z` and `2026-12-15T14:39:00Z` each have one completed job and
one ready snapshot. On Valkey, `policy set` returned an error and left the policy
stored by 0.2.8 unchanged, and `policy cancel` removed it. A manual snapshot
reached `Ready` and returned the original files after the volume changed.

**Earlier attempt.** On commit `ccc732187`, the forward and crash steps failed on
all three systems. The test mounted a client with its own `--cache-dir` but ran the
activation without it, so the cache guard refused first. Commit `5935c6160` fixed
the test; product code is the same in both commits. On macOS, the recoverable trash
scenario also failed, and two later scenarios were skipped, because the app that
started the runner had no Full Disk Access. All three passed from Terminal with
that access.

**Dependencies.** On the release lockfile, `cargo audit` found no vulnerabilities
and eight warnings. The license check passed, with notices for all 668 third-party
packages.

**Not covered:** the later product changes above, the downloadable archives, a
physically full disk and the November 2026 Vancouver transition.

### 0.3.0 packaged archive check

Status: passed on 2026-12-17 for Windows x86-64, Linux x86-64 and macOS ARM64. The
ARM64 archives for Windows and Linux were not tested. The release
workflow builds new executables from the tag. Its checksum step verifies the
archives, but does not compare their executables with the tested binaries above.

1. Record the tag commit, and the ID and attempt of the workflow run that created
   the draft. If the run is retried, start this check again.
2. Download each archive from the draft and verify its `.sha256` file. Extract it
   and hash the executable. The hash and the tag commit must match `binary_sha256`
   and `source_commit` in `BUILD-INFO.json`.
3. Compare the executable hash with the release build for the same target in the
   table above. Expect a difference: a tag build reports version `0.3.0`, while the
   tested builds contain a development version and the commit `3b068052`.
4. Install each package on a matching system and run `studiofs --version`. Mount a
   disposable volume, write and read a file, and unmount.
5. If the hash differs, also run the `release-gate`, Valkey access and fault
   scenarios with `--studiofs-bin` set to the extracted executable. Use disposable
   services. If it matches, the release-build results above already apply.
6. If the native Linux x86-64 hash differs, also repeat both snapshot checks on that
   system with the extracted executable. The scenarios in step 5 do not cover them.
   Record the executable hash with each result:
   - On PostgreSQL, run the
     [policy handoff](#snapshot-policy-handoff-release-check-required-for-030) from
     the published 0.2.8 binary to the extracted executable.
   - On Valkey 9.2.1, confirm that `policy set` fails and leaves the stored policy
     unchanged. Then create a manual snapshot, change the volume, and read the
     original files back from the snapshot.
7. Windows ARM64 and Linux ARM64 have no tested build above, so treat them as
   different. If no such host is available, record the target as not tested and
   say so in the release notes.

| Target | Run ID / attempt | Archive SHA-256 | Executable SHA-256 | Matches tested build | Result |
| --- | --- | --- | --- | --- | --- |
| `x86_64-pc-windows-msvc` | 49916446819 / 1 | `02d2905251ad7b86340e666a03a99f3ad12cc715e97901eb8df1de219659411c` | `9149f3d4fd6733cb9a8e2ec1dbc725a0a70fd446c87d5ba209f3ebc79deb6b76` | no | passed |
| `aarch64-pc-windows-msvc` | 49916446819 / 1 | `142bc29339163540cef83f510888d80391329427b189d16d51cad6ced68aa446` | `5985d22ab5435d6350b69d2a64e64aeabb5a5a01b3cefaab71006c53bce70f1b` | no tested build | not tested, experimental |
| `x86_64-unknown-linux-gnu` | 49916446819 / 1 | `2948461c87825fb64e3108dc08911ba78b67abb0ff703637375b2d473089964e` | `22edb6aa1dadc5c01d0ed98789c478577b02fee3c96ec861e4d8f6413c517647` | no | passed |
| `aarch64-unknown-linux-gnu` | 49916446819 / 1 | `30a55bbe81d7d8c2fe69f682ead53e1e3846fb5b8f546603687273d4a41626a8` | `9d852412fd56c6148f3595b7466f61564122c43346fac0c4d1946406a3ef88a1` | no tested build | not tested, experimental |
| `aarch64-apple-darwin` | 49916446819 / 1 | `3ffea1c6d33becaa045793cbcf7469f0a42e6c708e9de4b0c1b0e4bb88d6d69c` | `050043d781f7056b394e8266fb697aa79258431a2f98b694ff1341671ed6ac8a` | no | passed |

| Snapshot check on native Linux x86-64 | Executable SHA-256 | Result |
| --- | --- | --- |
| PostgreSQL policy handoff from 0.2.8 | `22edb6aa1dadc5c01d0ed98789c478577b02fee3c96ec861e4d8f6413c517647` | passed |
| Valkey `policy set` refusal and manual snapshot readback | `22edb6aa1dadc5c01d0ed98789c478577b02fee3c96ec861e4d8f6413c517647` | passed |

All archives come from commit `8e3519ba37f77c5f1f14ded9413e674c16f75e3a`. Every
checksum, `binary_sha256` and `source_commit` matched. No scenario failed, and every
skipped one needs another operating system.

| Extracted executable | Windows x86-64 | Linux x86-64 | macOS ARM64 |
| --- | --- | --- | --- |
| System | Windows 11 26300, WinFSP 2.2.26286 | Ubuntu 26.04.1 container, kernel 6.18.15, FUSE 3.18.2 | macOS 27.3 (26C62) |
| Run ID prefix `P` | `g30a` | `g30a` | `g30v` |
| `release-gate`, `P-scenarios` | 44 passed, 8 skipped | 50 passed, 2 skipped | 46 passed, 6 skipped |
| Valkey access revocation, `P-valkey` | 1/1 | 1/1 | 1/1 |
| Three faults, `Pf-postgres` | 3/3 | 3/3 | 3/3 |
| Three faults, `Pf-valkey` | 3/3 | 3/3 | 3/3 |

**Deviations.** Linux ran in a container on a Debian 12 host, not on the virtual
machine used for the gate. `libfuse3.so.3` was aliased to the host's
`libfuse3.so.4`. The alias is a test workaround, not an installation method: the two
libraries have different ABIs, and these runs cover only the calls they exercised.
On Ubuntu 24.04.5 with its own `libfuse3.so.3` (3.14.0), the same executable passed
a mount, write, read, unmount and remount check. On macOS, the archive
was extracted in a terminal; a browser download under Gatekeeper was not tested.

**Defect found.** On Linux, `rename` into a directory created less than about 20 ms
earlier returned `ENOENT` in every attempt. A retry after 20 ms succeeded, and the
source stayed in place. The published 0.2.8 also returned `ENOENT` on Ubuntu 24.04.
No registered scenario caught this. Windows and macOS were not checked for it.

**Snapshot details.** The policy slots were `2026-12-15T23:13:00Z` and
`2026-12-16T23:13:00Z`, each with one completed job and one ready snapshot. The first
snapshot ID stayed the same, and 0.2.8 read the snapshot created by 0.3.0.

The mixed-version, forward and crash rows used debug builds. They stay evidence for
the source code, not for the packages, unless those runs are repeated with the
extracted executable as the candidate.

Update the draft release notes with the results before publishing, and record them
in this table on `main`. Do not move the tag.

### Rolling release verification on Windows and WSL2

These are passing development runs. The [0.3.0 release gate](#030-release-gate)
records the runs on the release commit.

Every check recorded below passed. Some focused checks and the policy handoff ran
under WSL2 only. The cases under "Not covered" were not run.

The mounted matrix and fault runs on 2026-12-15 used the product code of commit
`1b2a4aea537c380b7a339d0e84a8c58a010d8400`, before `policy set` was refused on
Valkey. The Windows checkout had one extra
commit on top, with documentation and a test helper only.

| | Windows | Linux (WSL2) |
| --- | --- | --- |
| System | Windows 11 26300, WinFSP 2.2.26286.14d6e02 | Ubuntu 24.04.5 on WSL2 6.6.114.1, FUSE 3.14.0, ext4 |
| Python | 3.13.7 | 3.12.3 |
| Both | x86-64, rustc and Cargo 1.100.1, Docker 29.10.1, Compose 5.8.1, PostgreSQL 18, Valkey 9.2.1, RustFS | same |

| Binary SHA-256 | Windows | Linux (WSL2) |
| --- | --- | --- |
| Published 0.2.5 | `3209db3985bf0a83ea3c87920e9a873bf3419aa3d3da3d7c75dbcaf6146eb74c` | `5d9e521dd9aab7488d5307bf56fab73b86a2bdc52c400407c5b1d1f10b027e68` |
| Published 0.2.8 | `63e213391dce27a11fadfff3fe71d4f7ddd975bfe957add30bd11e0351338e00` | `b41d277c881c2cabe72ea600b62eaa31968ebd60dde84287068b28ea25286931` |
| Build of `1b2a4aea5` | `6ed3091acae7ee4188916a88e82f9cfc3d13ceebb55fab81fd73961863ab97f5` | `352c100d065118365cad40ad11773035fee394967b749306ed3cf23a65efea38` |

**Mounted compatibility and fault checks.** Run IDs start with `s999-w3` on Windows
and `s999-l3` on Linux, shown as `P`. Reports are in `target/e2e-runs/<id>/`.

| Check | Run ID | Windows | Linux (WSL2) |
| --- | --- | --- | --- |
| Mixed 0.2.5 and candidate, PostgreSQL | `P` | 4/4 | 4/4 |
| Mixed 0.2.8 and candidate, PostgreSQL | `P-028-postgres` | 4/4 | 4/4 |
| Mixed 0.2.8 and candidate, Valkey | `P-028-valkey` | 3/3 | 3/3 |
| Client crash, metadata server outage, S3 outage, PostgreSQL | `Pf-postgres` | 3/3 | 3/3 |
| The same three faults, Valkey | `Pf-valkey` | 3/3 | 3/3 |

To repeat them, use new run IDs and free port ranges. Set `platform` to
`windows-winfsp` or `linux-fuse`, and `bin` to `target/debug/studiofs[.exe]`.

```sh
python3 tools/test_successor/run_compat_matrix.py --mixed-baseline-workspace --platform "$platform" --run-id "$P" --retain always --port-range "$mixed"
target/debug/studiofs-e2e backend-matrix --scenario mounted-client-crash-restart-recovery --scenario postgres-outage-multi-client-recovery --scenario rustfs-outage-multi-client-recovery --studiofs-bin "$bin" --infra compose --retain always --run-id-prefix "${P}f" --port-range "$faults"
```

**Checks on the earlier commit.** The checks in this paragraph ran on `749f34646d08fa21a92e76695a78ba8d10ddc47a` and were not repeated.
Product behavior changed once between the two commits: a new Valkey volume can
finish its first mount again. The first run found that defect, and the final
Valkey fault runs cover the fix. The other source changes are renames and comments.

- `mounted-logical-quota` on PostgreSQL passed on both platforms. The runner
  does not support this scenario on Valkey.
- The VFS `storage_full` tests passed on both platforms, as did the WinFSP
  `storage_full` tests and, under WSL2, the `studiofs-bridge` `posix::tests::` tests.
- Under WSL2, these `studiofs-meta` library tests passed:
  `concurrent_mounts_apply_once` (needs `--features test-successor`),
  `cutover_dry_run_blocks_active_and_expired_unsupported_sessions_on_live_postgres`,
  `rolling_expansion_migrate_respects_offline_supported_readers`,
  `unknown_required_capabilities_never_grant_write_authority` and
  `timestamp_contract_policy_zone_names_and_vancouver`. The first two need
  disposable PostgreSQL and `-- --ignored`.
- Under WSL2 with disposable Valkey,
  `rolling_expansion_valkey_lost_lease_and_lost_reply_preserve_registry` passed
  (`-p studiofs-meta --features redis --test redis_mount_live -- --ignored`).
  0.3.0 ships no Valkey expansion.

**Daily policy handoff on PostgreSQL.** It passed under WSL2 with commit
`2fe741eb7c80d0ae30e1994acd4fcb82cb2724b0`, which adds only the Valkey policy
refusal to the product code above (binary SHA-256
`281afcf3edc0d5bbaf0692a7141135a983ebae75dee068b20ec6c6c5fe67f148`). One policy
generation moved from a 0.2.8 client to the candidate. The two slots were
`2026-12-14T11:12:00Z` and `2026-12-15T11:12:00Z`, each with one completed job
and one ready snapshot. The first snapshot ID stayed the same.

An earlier run on `749f34646` moved the PostgreSQL clock 600 s ahead, through
libfaketime in its container only. The second slot did not start when the server
clock reached it, only when the client clock did.

These steps reproduce only the historical PostgreSQL handoff between
0.2.8 and 0.3.0. Both clients used IANA 2025b.

1. Create a volume with 0.2.8 on disposable PostgreSQL and RustFS. The
   PostgreSQL server must hold only this volume.
2. Choose a Vancouver time a few minutes ahead, and calculate today's and
   yesterday's slots in UTC under the 2025b rules. Run
   `snapshot <volume> policy set --daily-at <HH:MM> --timezone America/Vancouver --retention 14d`.
3. Mount the volume with 0.2.8 before that time. The client catches up
   yesterday's slot. Then run
   `python3 tools/test_successor/check_policy_slot.py <container> <mount-pid> 1 <yesterday-UTC>`.
4. Stop 0.2.8 before today's slot, mount the candidate and change a file. After
   the slot, run the same command with the new PID and `<yesterday-UTC> <today-UTC>`.
   The first snapshot ID must be the same in both outputs.

**Historical 0.3.0 time zone rules.** The IANA 2025b rules place
03:12 in Vancouver at 11:12Z in December 2026. The 2026f rules place it at
10:12Z. 0.3.0 keeps 2025b so that old and new clients compute the same slot.

**Daily policies on Valkey through 0.3.0.** Neither release ran them.
The evaluator required PostgreSQL configuration to start. A 0.2.8 client stored a policy
but took no lease within 120 s and created no snapshot. There is no handoff to
check. On Valkey 9.2.1 with commit `2fe741eb7`, `policy set` returned an error and
left a policy stored by 0.2.8 unchanged, and `policy cancel` removed it. A manual
snapshot reached `Ready`. Its read-only mount returned the original file contents
after the volume changed.

**Updated dependencies.** Reading old encrypted objects exercises
ChaCha20-Poly1305 0.11, HKDF 0.13 and SHA-2 0.11. Checkpoint and event replay
exercise serde 1.0.230. Expansion, publication and restart exercise standard
locks, parking_lot 0.12.5 and Tokio 1.54.2. The policy handoff exercises Jiff.

**Not covered:** the November 2026 Vancouver transition and a physically full disk.
Native Linux and macOS have their own sections. None of the failures found came from a dependency update.

### Rolling release rehearsal on native Linux

Run on 2026-12-15 on commit `2fe741eb7c80d0ae30e1994acd4fcb82cb2724b0` from a clean
clone. This development run does not qualify the final 0.3.0 release. Reports stay
under `target/e2e-runs/` on the test host and are not committed.

**Host.** Ubuntu 26.04.1 x86-64 in a KVM virtual machine, kernel 7.0.0-48-generic,
ext4, FUSE 3.18.2, rustc 1.100.1, Python 3.14.4, Docker 29.10.1, Compose 5.8.1.

| Check | Run ID | Result |
| --- | --- | --- |
| Mixed 0.2.5 and candidate, PostgreSQL | `gate-r1` | 4/4 |
| Mixed 0.2.8 and candidate, PostgreSQL | `gate-r1-028-postgres` | 4/4 |
| Mixed 0.2.8 and candidate, Valkey | `gate-r1-028-valkey` | 3/3 |
| Client crash, metadata server outage, S3 outage, PostgreSQL | `gate-r1f-postgres` | 3/3 |
| The same three faults, Valkey | `gate-r1f-valkey` | 3/3 |

No cell or scenario was skipped or retried. The matrix rebuilds the debug binaries,
so record hashes after it finishes. Afterward `studiofs` had SHA-256
`517904459177de01ae5ec66a2994b2b0907fbf01012b65d161db39217961a17c`. The policy
handoff and the Valkey snapshot checks were not run on this host.

### Windows/WinFSP Release Verification for redb 5

Run on 2026-12-01 on the Windows reference host. Artifacts stay under
`target/` and are not committed.

**Host and toolchain.** Intel Core Ultra 9 275HX, 95 GiB RAM, NTFS on NVMe,
Windows 11 Pro 10.0.26300, WinFSP 2.2.26286 (`winfsp-x64.dll`, product
"2026 Beta5"), rustc 1.100.0 (0ef1bc386 2026-11-09), cargo 1.100.0
(3acc79c0c 2026-11-05), Python 3.13.7, Docker 29.9.3 with Compose v5.7.1.

**Candidate binary.** Built from a clean tree at `ff70a01b` (tip of `main`,
redb 5.0.0). Later commits on the verification branch change only `tools/`
and `docs/`, so the product sources are the same.

```powershell
cargo build --release --locked -p studiofs -p studiofs-e2e
```

| Binary | Version | SHA-256 |
|---|---|---|
| `target/release/studiofs.exe` | `studiofs 0.2.6-dev.9 (ff70a01b)` | `a8779d52fb579533558ea09ab552c90bdbfd39630425dc44ffa4b03bc36c5bd4` |
| `target/release/studiofs-e2e.exe` | 0.2.6 | `e950d2dab46332e1046f0876c4583c8fe9678461e1f4f1c1731623f6420cf43f` |
| published v0.2.5 `studiofs.exe` | `studiofs 0.2.5` | `3209db3985bf0a83ea3c87920e9a873bf3419aa3d3da3d7c75dbcaf6146eb74c` |

The runs below used copies of the two release binaries in `target/sfs-1144/bin/`,
so later builds could not change the binary under test. This is the
`cargo build --release` binary, not the packaged release archive.

**Focused tests** (all passed, none ran 0 tests):

| Command | Result |
|---|---|
| `cargo test --locked -p studiofs-meta --lib` | 1,177 passed, 241 ignored. Includes `redb_access_` (6), `redb_recovery_` (1), `baseline_fixtures::` with `baseline_caches_round_trip_through_redb_5_compaction` and `damaged_local_cache_fails_closed_without_reset`, `local_storage_compaction` |
| `cargo test --locked -p studiofs-meta --test baseline_fixture_manifest` | 2 passed |
| `cargo test --locked -p studiofs-cache --lib` | 309 passed, 3 ignored. Includes `redb_access_` (4), `redb_recovery_` (2), `baseline_payload_index_fixture_round_trips_through_redb_5_compaction`, `damaged_payload_index_fails_closed_without_reset` |
| `cargo test --locked -p studiofs --test redb_ownership` | 2 passed |
| `cargo test --locked -p studiofs --bin studiofs redb_access_` | 1 passed |
| `cargo test --locked -p studiofs-vfs --lib compaction` | 17 passed |
| `cargo test --locked -p studiofs-vfs --lib shutdown_owns_epoch_retry_before_reopening_local_stores` | 1 passed |

**Mounted WinFSP scenarios** with the release binary and runner-owned Compose
services (`postgres:18-alpine`, `rustfs/rustfs:latest`, toxiproxy 2.12.0):

```powershell
target\sfs-1144\bin\studiofs-e2e.exe run --scenario basic-multi-client-smoke,mounted-client-crash-restart-recovery,mounted-crash-before-write-acceptance,mounted-crash-after-partial-write-acceptance,mounted-crash-after-full-write-acceptance,mounted-stale-remount-cold-discover-catchup-convergence,mounted-cache-scrub,mounted-scratch-durability --studiofs-bin target\sfs-1144\bin\studiofs.exe --infra compose --retain always --run-id sfs1144-win-e2e
py -3 tools\test_successor\run_compat_matrix.py --mixed-025-026 --run-id sfs1144-mixed-matrix --retain always
```

The mixed-release matrix builds its own debug candidate, as described above. Here it
was `b5ec268dd02732ac7fa2ae44f850bca0343b3ee0aa4e5ba149a799a6542a0d34` at
`521221f7`, a clean tree. The report records `platform: windows-winfsp`.

**Stopped 0.2.5 cache upgrade and rollback.** For this check,
`tools/release/windows_cache_upgrade.py` mounts one client root and
`--cache-dir` with the published v0.2.5 binary and the candidate in turn. The
volume uses the `.env` RustFS bucket and PostgreSQL, isolated in a disposable
`sfs1144_<run>` schema. The script gets v0.2.5 the same way as the mixed-release
wrapper (`gh release download` plus a SHA-256 check). Its docstring lists the
steps.

```powershell
py -3 tools\release\windows_cache_upgrade.py r5 --candidate target\sfs-1144\bin\studiofs.exe
```

The script needs WinFSP, `psql` and an authenticated `gh` on `PATH`. It
redacts the S3 keys and the DSN from its logs only as whole tokens and refuses
to start when one of them is shorter than 8 characters, because a short value
also matches inside ordinary words. Process environment variables override
`.env`; run `r5` used a longer RustFS key pair supplied that way.

On WinFSP, `FlushFileBuffers` (`os.fsync`) is volatile writeback by contract
(see [platform bridges](platform-bridges.md)), and local metadata durability
is relaxed by default. So the crash step writes its required files through
`FILE_FLAG_WRITE_THROUGH` handles. It only requires that an unsynced write or
delete is either absent or byte-exact after restart. Earlier runs `r1` and `r2`
of this script failed because they expected plain and fsynced writes to survive
`TerminateProcess`. That expectation was the script's error, not a product
bug. Runs `r3` and `r4` passed but are superseded by `r5`, which adds the
busy-database check under a 0.2.5 holder, NTFS file IDs and stricter checks.

| Scenario | Result | Evidence |
|---|---|---|
| Mount, write, read, delete with three clients (`basic-multi-client-smoke`) | pass | `target/e2e-runs/sfs1144-win-e2e/report.json` |
| Crash and restart recovery (`mounted-client-crash-restart-recovery`; crash before, during and after write acceptance) | pass (4 scenarios) | same report |
| Unmount, remount and cold discover catch-up (`mounted-stale-remount-cold-discover-catchup-convergence`) | pass | same report |
| Cache scrub keeps an unpublished payload (`mounted-cache-scrub`) | pass | same report |
| Scratch data survives clean remount and forced kill (`mounted-scratch-durability`) | pass | same report |
| Upgrade of a stopped 0.2.5 cache in place: 34 unpublished events and a pending 24 MiB file handed over, every earlier file read by 0.2.6 | pass | `target/sfs-1144/upgrade/r5/results.json` |
| Busy database: a second mount fails within 0.1 s with `already open` and creates no drive, from both 0.2.6 and 0.2.5, while 0.2.6 holds the cache and again while 0.2.5 holds it. Same-version attempts must report `already open`; cross-version attempts may also report a locking protocol mismatch, but did not | pass | same |
| Stopped-cache `compatibility`, `upgrade --dry-run` and `status --verbose`: every probe except 0.2.5 `status` leaves both redb files byte-identical and exits 0 after every stop, both binaries report `compatible_rw`, layout 6 and the same unpublished event count (34, 13, 47, 0) | pass | same, `client/stopped*-*.log` |
| Unclean stop of 0.2.6 (`TerminateProcess`), then restart on the same cache: write-through files intact, the unsynced file and the unsynced delete each absent or exact | pass | same |
| Sequential rollback: 0.2.5 reopens the cache after a clean 0.2.6 stop, reads, writes and deletes | pass | same |
| No residual handles: after every clean stop, the mount process exits 0, the drive letter disappears, and every file under the client root and cache directory opens with share mode 0 (r6; r5 only renamed the directories, which still succeeds past handles opened with `FILE_SHARE_DELETE`) | pass (10 checks) | `target/sfs-1144/upgrade/r6/results.json` |
| No silent cache reset. Primary evidence: 0.2.6 reads every file while the stopped cache still reports unpublished events (34 after the 0.2.5 stop), and those events later drain to 0 with a fresh 0.2.6 client reading every file. Supporting evidence: the metadata redb and `index/cache.redb` keep their NTFS file ID and creation time through the whole run (creation time alone is not proof, because NTFS tunneling can carry it over to a recreated file) | pass | same |
| Mixed 0.2.5/0.2.6 clients (mixed-release matrix): `existing_volume_preflight`, `two_way_read_write`, `checkpoint_and_warm_replay`, `dirty_restart_and_convergence` | pass (4/4) | `target/e2e-runs/sfs1144-mixed-matrix/artifacts/scenarios/mounted-forward-compat-matrix/forward-compat-matrix.json` |
| redb 4.4 vs 5 A/B workloads | pass, with one accepted candidate | [redb comparison report, Windows section](perf/sfs-1143-redb5-performance.md#results-windows-2026-12-01) |

Run `r5` had 160 checks and 4 non-fatal failures, and `destroy` exited 0. All
four failures are the expected 0.2.5 `status` rewrite of a stopped cache, the
only probe allowed to fail without stopping the run (see
[persisted-format compatibility](persisted-format-compatibility.md#redb-5-storage-engine-026)).

**Rerun `r6` with the packaged binary.** `r6` is the first mounted run of the
share-mode-0 residual-handle check, the `schema_dsn()` builder, bounded cleanup
and `run_id` validation. Its candidate is `studiofs.exe` extracted from the
packaged archive below (`studiofs 0.2.6-dev.16 (24678083)`, SHA-256
`cfcb9d335f336a45d51b66695e2733b55a2acab432ea0e4c8331ece0188301f3`), against
the same published v0.2.5 binary:

```powershell
py -3 tools\release\windows_cache_upgrade.py r6 --candidate target\sfs1144-verify\extracted\studiofs-0.2.6-x86_64-pc-windows\studiofs.exe
```

`r6` passed with 160 checks and the same 4 expected 0.2.5 `status` failures.
`destroy` exited 0 and the `sfs1144_r6` schema was dropped. Every row of the
table above held again. The unpublished event counts after each stop were 34,
13, 59 and 0, with the same `already open` busy rejections within 0.1 s and the
same redb file identity. Artifacts: `target/sfs-1144/upgrade/r6/`
(`results.json`, `driver.log`). The mounted bench was not rerun, because the
product sources are unchanged since the table below.

**Mounted WinFSP latency, 0.2.5 against 0.2.6.** `studiofs bench <drive>:\
--report <file>` ran three times per binary in alternating order, each time on
a new volume, client root and `--cache-dir` against the `.env` services, with
the v0.2.5 and candidate binaries listed above:

```powershell
py -3 tools\release\mounted_bench.py bench --bin-dir target\sfs-1144\upgrade\r5\bin
```

Medians of three trials, in ms:

| Phase | 0.2.5 p95 / p99 | 0.2.6 p95 / p99 | Δ p95 / p99 |
|---|---|---|---|
| stat (1,000 files) | 0.243 / 0.368 | 0.294 / 0.392 | +21% / +7% |
| small-file write (1,000) | 18.0 / 35.1 | 17.7 / 31.5 | −2% / −10% |
| medium-file write (80) | 21.3 / 27.6 | 19.7 / 20.1 | −7% / −27% |
| read during upload (1,081) | 8.79 / 11.4 | 9.15 / 12.9 | +4% / +13% |
| first read (1,081) | 6.13 / 7.79 | 6.12 / 7.80 | 0% / 0% |
| hot read (1,081) | 6.03 / 7.95 | 6.82 / 8.45 | +13% / +6% |
| pseudo-random read (1,081) | 5.91 / 7.86 | 6.16 / 7.95 | +4% / +1% |
| sequential medium read (80) | 8.49 / 8.81 | 9.55 / 10.3 | +12% / +16% |

Only `stat` p95 is slower in every trial, by about 0.05 ms; all other ranges
overlap. Ranges, p50 values and the procedure are in the
[redb comparison report](perf/sfs-1143-redb5-performance.md#mounted-winfsp-latency-sfs-1144-windows).

**Packaged release archive.** These steps are the same as the
`x86_64-pc-windows-msvc` job in `.github/workflows/release.yml`. They ran on a
clean tree at `24678083`, which differs from `ff70a01b` only in `tools/` and
`docs/`:

```bash
cargo deny --locked check licenses
py -3 docs/legal/check-license-policy.py
py -3 docs/legal/generate-third-party-notices.py --self-test
py -3 tools/release/test_package.py
py -3 docs/legal/generate-third-party-notices.py --release --output-dir target/license-compliance
RUSTUP_TOOLCHAIN=1.95.0 cargo build -p studiofs --release --locked --target x86_64-pc-windows-msvc
RUSTUP_TOOLCHAIN=1.95.0 py -3 tools/release/package.py --target x86_64-pc-windows-msvc
(cd target/release-assets && sha256sum -c studiofs-0.2.6-x86_64-pc-windows.zip.sha256)
```

All of these passed. The inventory reports 0 unresolved third-party evidence.

| Check | Result |
|---|---|
| Archive name | `studiofs-0.2.6-x86_64-pc-windows.zip` (v0.2.3+ naming) |
| Archive SHA-256 and `.sha256` sidecar | `d432de74271113cb06a7e2be414242a2f7bd172c214e4416af77bc4f3288e9e5`; `sha256sum -c` OK |
| Contents, one `studiofs-0.2.6-x86_64-pc-windows/` folder | `studiofs.exe`, `LICENSE`, `THIRD-PARTY-NOTICES.txt`, `rust-dependency-inventory.json`, `INSTALL.md`, `PLATFORM-DISTRIBUTION.md`, `BUILD-INFO.json`, as listed in [releases](releases.md) |
| `BUILD-INFO.json` | source commit `24678083b6891a7052ae194202347f790ed94229`, target `x86_64-pc-windows-msvc`, rustc 1.95.0, `binary_sha256` equal to the extracted executable |
| Extracted `studiofs.exe` | `studiofs 0.2.6-dev.16 (24678083)`, SHA-256 `cfcb9d335f336a45d51b66695e2733b55a2acab432ea0e4c8331ece0188301f3` |
| `dumpbin /headers /dependents` (release.yml check) | `8664 machine`; `winfsp-x64.dll` is delay-loaded |
| Mounted smoke with the extracted binary (`basic-multi-client-smoke`, Compose infra) | pass, `target/e2e-runs/sfs1144-pkg-smoke/report.json` |
| `r6` upgrade and rollback with the extracted binary | pass, see above |

The first packaging attempt reported `0.2.6-dev.15-dirty`. The cause was the
tracked `tools/release/__pycache__/package.cpython-313.pyc`, which `test_package.py`
rewrites. CI does not hit this, because it runs that test in another job. The
file is now untracked, and the archive above was built after that fix.

**Full release gate.** It ran on a clean tree at `24678083` (summary
`source_dirty: false`), with runner-owned Compose services:

```powershell
py -3 tools\release\e2e_gate.py --retain on-failure --run-id-prefix sfs1144-gate
```

The gate built `target/release/studiofs.exe`
(`5b07f653133d705282fdc6037676a5c07fa624efdfd526ee977097df2ae7f6e5`, rustc
1.100.0, `studiofs 0.2.6-dev.16 (24678083)`), the debug `studiofs-e2e` and the
compiled test successor.

| Step | Run id | Result |
|---|---|---|
| `scenarios` (`release-gate`) | `sfs1144-gate-scenarios` | pass: 50 scenarios, 42 passed, 0 failed, 8 skipped |
| `forward` (compatibility matrix) | `sfs1144-gate-forward` | pass: 8/8 cells, 0 skipped |
| `crash` (crash/rollback) | `sfs1144-gate-crash` | pass: 9/9 cells, 0 skipped |

All 8 skips need another OS: `mounted-macos-mmap-exec`,
`mounted-macos-recoverable-trash-two-client` (macOS), and
`mounted-posix-acl-xattr-rejection` plus the five `mounted-recoverable-trash-*`
scenarios (Linux). The summary is
`target/e2e-runs/sfs1144-gate-summary.json` (`passed: true`,
`complete: true`).

The new artifacts were scanned for the `.env` credential values: 0 hits in
logs, reports and summaries. The only matches are inside the local client
metadata database of the `r6` fresh client
(`target/sfs-1144/upgrade/r6/fresh/client/meta/`). That database is persisted
volume state, not output.

Not covered by this run, so it blocks the release until it runs or is
explicitly accepted:

- A 0.2.5 rollback after a 0.2.6 local compaction did not run. Mounted local
  compaction has no CLI trigger. It starts only after about 15 minutes without
  foreground activity, with a 24-hour cooldown after a compaction, and only
  for a file of at least 4 MiB with at least 1 MiB and a quarter of it
  fragmented
  (`crates/studiofs-vfs/src/vfs/workers.rs`). The driver's cache never meets
  those conditions within one run.

### Linux/FUSE Release Verification for redb 5

Run on 2026-12-01. Artifacts stay under `target/` and are not committed.

**Host and toolchain.** WSL2 Linux kernel `6.6.114.1-microsoft-standard-WSL2`
(a real Linux kernel with `/dev/fuse`, not Windows emulation) on the Windows
reference machine (Intel Core Ultra 9 275HX), with 24 logical CPUs and 46 GiB
RAM given to the VM. Ubuntu 24.04.5 LTS, x86_64. The repository, `target/`,
every client root and every `--cache-dir` are on the VM's ext4 root
filesystem, never on `/mnt/c` or another 9p, NFS or shared path. libfuse3
3.14.0 (`fusermount3` 3.14.0, `user_allow_other` set), rustc 1.97.1
(8bab26f4f 2026-07-14), cargo 1.97.1, Python 3.12.3, Docker 29.9.3 with
Compose v5.7.1. This is not bare-metal Linux; see the gaps at the end.

**Candidate binary.** Built from a clean tree at `5c6bdd04` (tip of `main`,
redb 5.0.0). The branch commits that follow change one test and `tools/` only,
so the product sources are the same.

```bash
cargo build --release --locked -p studiofs -p studiofs-e2e
```

| Binary | Version | SHA-256 |
|---|---|---|
| `target/release/studiofs` | `studiofs 0.2.6-dev.10 (5c6bdd04)` | `9a52e4e6294978555a731f77c41100e3bdefe29c7c788dea51ce423f110e1c1a` |
| `target/release/studiofs-e2e` | 0.2.6 | `3ca1fd7d90f7397c0cc5e784ca91a678e70a26b17e36b810114c99b750722321` |
| published v0.2.5 `studiofs` (`studiofs-0.2.5-x86_64-linux-gnu.tar.gz`) | `studiofs 0.2.5` | `5d9e521dd9aab7488d5307bf56fab73b86a2bdc52c400407c5b1d1f10b027e68` |

Both link the host `libfuse3.so.3`. The runs below used copies in
`target/sfs-1145/bin/`.

**Focused tests** (all passed, none ran 0 tests):

| Command | Result |
|---|---|
| `cargo test --locked -p studiofs-meta --lib` | 1,178 passed, 241 ignored. Includes `redb_access_` (6), `redb_recovery_` (1), the new `redb_44_and_50_handles_conflict_across_processes`, `baseline_caches_round_trip_through_redb_5_compaction`, `damaged_local_cache_fails_closed_without_reset` and `local_storage_compaction` (6) |
| `cargo test --locked -p studiofs-meta --test baseline_fixture_manifest` | 2 passed |
| `cargo test --locked -p studiofs-cache --lib` | 290 passed, 3 ignored (Windows-only tests account for the difference from Windows validation). Includes `redb_access_` (4), `redb_recovery_` (2), `baseline_payload_index_fixture_round_trips_through_redb_5_compaction`, `damaged_payload_index_fails_closed_without_reset` |
| `cargo test --locked -p studiofs --test redb_ownership` | 2 passed |
| `cargo test --locked -p studiofs --bin studiofs redb_access_` | 1 passed |
| `cargo test --locked -p studiofs-vfs --lib compaction` | 17 passed |
| `cargo test --locked -p studiofs-vfs --lib shutdown_owns_epoch_retry_before_reopening_local_stores` | 1 passed |
| `cargo clippy --locked -p studiofs-meta --all-targets -- -D warnings` | clean |

On Linux both redb 4.4.0 and 5.0.0 lock with open-file-description
(`F_OFD_SETLK`) byte-range locks, so the in-process `redb_access_` tests are
already meaningful there. `redb_44_and_50_handles_conflict_across_processes`
adds the separate-process proof: the test re-runs itself as a child prober
while the parent holds the handle. A redb 4.4 writer makes both redb 5 opens
fail with `RedbDatabaseBusy`, and a redb 4.4 read-only handle makes them fail
with `RedbLockProtocolMismatch`. A redb 5 writer makes both redb 4.4 opens
fail with `DatabaseAlreadyOpen`. Every rejected probe leaves the file bytes
unchanged. After a clean redb 5 close, redb 4.4 reopens the file
(downgrade), and redb 5 then reads it intact. The child must exit with a
dedicated code, so a filter that matched no test cannot pass.

**Mounted FUSE scenarios** with the release binary and runner-owned Compose
services (`postgres:18-alpine`, `rustfs/rustfs:latest`, toxiproxy 2.12.0):

```bash
target/sfs-1145/bin/studiofs-e2e run --scenario basic-multi-client-smoke,mounted-client-crash-restart-recovery,mounted-crash-before-write-acceptance,mounted-crash-after-partial-write-acceptance,mounted-crash-after-full-write-acceptance,mounted-stale-remount-cold-discover-catchup-convergence,mounted-cache-scrub,mounted-scratch-durability --studiofs-bin target/sfs-1145/bin/studiofs --infra compose --retain always --run-id sfs1145-linux-e2e
python3 tools/test_successor/run_compat_matrix.py --mixed-025-026 --run-id sfs1145-mixed-matrix --retain always
python3 tools/release/e2e_gate.py --step forward --step crash --retain on-failure --run-id-prefix sfs1145-gate
```

The mixed-release matrix refuses a dirty candidate, so it ran after the branch
commits, on a clean tree at `07abb886`. Its debug candidate was
`5957056f76c7a405a50c0b5623ec40765aa5afc0a81d80d351eac1cf2abd5797`, and the
report records `platform: linux-fuse`. The gate built
`target/release/studiofs` at `07abb886` (`studiofs 0.2.6-dev.12 (07abb886)`,
SHA-256 `bfef2f2a3bae3b6762435ef7a906a5493cef5db9828a76e23e8f69ba0fff6158`)
and reported `source_dirty: false`.

**Stopped 0.2.5 cache upgrade and rollback.** The driver is now
platform-aware. On Linux, the mount points are directories under the run
directory (`studiofs mount` mounts at `<dir>/<volume>`). Mount state comes
from `/proc/self/mountinfo`. The residual-handle check scans `/proc/*/fd` for
any descriptor under the client root or cache directory. The crash step makes
its required files durable with `fsync`, the strict local barrier on Linux
FUSE ([platform bridges](platform-bridges.md)). redb file identity is the
device and inode number. The `.env` access key is shorter than the driver's
8-character redaction minimum, so the run used disposable services from
`docker/compose.e2e.yml` (project `sfs1145-upgrade`, ports 25545/29545) with
their test credentials. Process environment variables override the endpoint,
bucket, keys and DSN.

```bash
STUDIOFS_E2E_POSTGRES_PORT=25545 STUDIOFS_E2E_RUSTFS_PORT=29545 STUDIOFS_E2E_RUSTFS_CONSOLE_PORT=29546 \
  docker compose -p sfs1145-upgrade -f docker/compose.e2e.yml up -d --wait postgres rustfs
# export STUDIOFS_S3_ENDPOINT, STUDIOFS_S3_BUCKET, STUDIOFS_S3_ACCESS_KEY, STUDIOFS_S3_SECRET_KEY, STUDIOFS_TEST_PG_DSN
python3 tools/release/windows_cache_upgrade.py r3 --candidate target/sfs-1145/bin/studiofs
```

Run `r1` stopped at its first mount, because the driver waited on the
directory instead of `<dir>/<volume>`. Run `r2` found that a killed Linux
mount stays behind as a stale `ENOTCONN` mount point, even with
`auto_unmount`. The driver now lazily detaches it with `fusermount3 -u -z`,
as the e2e runner's `lazy_unmount_stale_mount` already does. This is existing
Linux FUSE behavior (the trash work records the same) and is outside
the redb upgrade. Both were driver errors, not product failures. `r3`
superseded them.

| Scenario | Result | Evidence |
|---|---|---|
| Mount, write, read, delete with three clients (`basic-multi-client-smoke`) | pass | `target/e2e-runs/sfs1145-linux-e2e/report.json` (8/8 scenarios, 0 skipped, 68.7 s) |
| Crash and restart recovery (`mounted-client-crash-restart-recovery`; crash before, during and after write acceptance) | pass (4 scenarios) | same report |
| Unmount, remount and cold discover catch-up | pass | same report |
| Cache scrub keeps an unpublished payload | pass | same report |
| Scratch data survives clean remount and forced kill | pass | same report |
| Upgrade of a stopped 0.2.5 cache in place: 2 unpublished events and a pending 24 MiB file handed over, every earlier file read by 0.2.6 | pass | `target/sfs-1145/upgrade/r3/results.json` |
| Busy database: a second mount fails within 0.1 s and creates no mount, from both 0.2.6 and 0.2.5, while 0.2.6 holds the cache and again while 0.2.5 holds it. 0.2.6 reports `local redb database is already open; unmount the volume or close the process using this cache`; 0.2.5 reports `Database already open. Cannot acquire lock.` No protocol mismatch occurred | pass | same, `client/busy-mount-*.log` |
| Stopped-cache `compatibility`, `upgrade --dry-run` and `status --verbose`: every probe except 0.2.5 `status` leaves both redb files byte-identical and exits 0 after every stop. Both binaries report `compatible_rw`, layout 6 and the same unpublished event count (2, 0, 31, 0) | pass | same, `client/stopped*-*.log` |
| Unclean stop of 0.2.6 (`SIGKILL`), then restart on the same cache: `fsync`ed files intact, the unsynced file and the unsynced delete each absent or exact (both absent) | pass | same |
| Sequential rollback: 0.2.5 reopens the cache after a clean 0.2.6 stop, reads, writes and deletes | pass | same |
| No residual handles: after every clean stop, the mount process exits 0, the mount disappears from `mountinfo`, and no process holds a descriptor under the client root or cache directory | pass (10 checks) | same |
| No silent cache reset: 0.2.6 reads every file while the stopped cache reports unpublished events, which later drain to 0 with a fresh 0.2.6 client reading every file. The metadata redb and `index/cache.redb` keep their device and inode through the whole run | pass | same |
| Mixed 0.2.5/0.2.6 clients (mixed-release matrix): `existing_volume_preflight`, `two_way_read_write`, `checkpoint_and_warm_replay`, `dirty_restart_and_convergence` | pass (4/4, 108 s) | `target/e2e-runs/sfs1145-mixed-matrix/artifacts/scenarios/mounted-forward-compat-matrix/forward-compat-matrix.json` |
| Release gate `forward` (compatibility matrix) and `crash` (crash/rollback) | pass: 8/8 and 9/9 cells, 0 skipped (6.6 min with the build) | `target/e2e-runs/sfs1145-gate-summary.json` (`passed: true`, `complete: true`) |
| redb 4.4 vs 5 A/B workloads | pass, with the same accepted candidate as macOS and Windows | [redb comparison report, Linux section](perf/sfs-1143-redb5-performance.md#results-linux-wsl2-2026-12-01) |

Run `r3` had 160 checks and 4 non-fatal failures, and `destroy` exited 0. All
four are the expected 0.2.5 `status` rewrite of a stopped cache (see
[persisted-format compatibility](persisted-format-compatibility.md#redb-5-storage-engine-026)).
With local services, the whole sequence took about 8 s. Fewer events were left
unpublished than on Windows (2 against 34 after the first 0.2.5 stop), but
the count was still above 0, and the pending 24 MiB payload was handed over.

**Mounted FUSE latency, 0.2.5 against 0.2.6.** `studiofs bench <mount>
--report <file>` ran in two rounds of three alternating trials per binary
(`bench`, then `bench2`), each time on a new volume, client root and
`--cache-dir` against the same local Compose services, with the two binaries
from `r3`. All 12 benches, unmounts and `destroy` calls passed, and so did
the residual-handle checks:

```bash
python3 tools/release/mounted_bench.py bench --bin-dir target/sfs-1145/upgrade/r3/bin
python3 tools/release/mounted_bench.py bench2 --bin-dir target/sfs-1145/upgrade/r3/bin
```

Medians of six trials, in ms:

| Phase | 0.2.5 p95 / p99 | 0.2.6 p95 / p99 | Δ p95 / p99 |
|---|---|---|---|
| stat (1,000 files) | 0.198 / 0.299 | 0.197 / 0.277 | 0% / −7% |
| small-file write (1,000) | 39.0 / 55.6 | 38.3 / 58.2 | −2% / +5% |
| medium-file write (80) | 44.3 / 53.0 | 45.1 / 62.4 | +2% / +18% |
| read during upload (1,081) | 7.11 / 8.51 | 7.04 / 8.50 | −1% / 0% |
| first read (1,081) | 8.95 / 10.8 | 8.08 / 9.85 | −10% / −9% |
| hot read (1,081) | 5.68 / 7.30 | 5.60 / 6.63 | −1% / −9% |
| pseudo-random read (1,081) | 5.64 / 7.22 | 5.35 / 6.53 | −5% / −10% |
| sequential medium read (80) | 6.25 / 6.78 | 5.54 / 5.80 | −11% / −14% |

Every row's ranges overlap. In the first round alone, 0.2.6 write p99 was
higher in every trial: small files 58.8–76.2 ms against 52.6–57.5 ms, and
medium files 59.4–67.5 ms against 45.6–52.6 ms. The second round did not
reproduce this (49.3–57.6 against 52.2–55.9, and 48.8–66.2 against
53.4–81.2), so it is recorded as WSL2 noise to watch, not a regression.
Ranges and file sizes are in the
[redb comparison report](perf/sfs-1143-redb5-performance.md#mounted-fuse-latency-sfs-1145-linux).

Not covered by this run, so these block the release until they run or are
explicitly accepted:

- Bare-metal Linux. This host is a WSL2 VM with a real Linux kernel and ext4,
  but its virtual disk, scheduler and page cache are not those of a native
  install, so the latency numbers do not transfer to one.
- The `.env` remote RustFS and PostgreSQL. Their access key is too short to
  redact safely, so the upgrade driver and the bench used local Compose
  services instead.
- The full `release-gate` scenario step (`e2e_gate.py --step scenarios`) and
  the packaged Linux release archive. The repository rules exclude full
  suites without an explicit request.
- A 0.2.5 rollback after a 0.2.6 local compaction, for the reason given in
  the section above.

### macOS/macFUSE Release Verification for redb 5

Run on 2026-12-01. Artifacts stay under `target/` and are not committed.

**Host and toolchain.** Apple M5 (arm64, 10 cores), 16 GiB RAM, macOS 27.2.1
(26B131), on AC power with low-power mode off. macFUSE 5.5.0: the kernel
extension `io.macfuse.filesystems.macfuse.25` 5.5.0 was loaded, and every
mount used the default legacy macFUSE backend, not FSKit. rustc 1.100.1
(20ddd0171 2026-11-25), cargo 1.100.1, Python 3.14.3, Docker 29.8.2
(OrbStack 2.2.5, a linux/arm64 VM) with Compose v5.5.0. `psql` is not
installed on this host.

The repository, `target/`, every client root and every `--cache-dir` are on
`/Volumes/Storage`. That is a local APFS volume on an external USB disk
(`diskutil`: protocol USB, device location external, mounted `local,
journaled, noowners`). It is not a network or shared filesystem. The runner's
mount points are under `/Volumes/studiofs` (`STUDIOFS_E2E_MOUNT_ROOT` in
`.env`), a directory on the internal system data volume. The upgrade driver
and the bench mount under their run directories on `/Volumes/Storage`.

**Candidate binary.** Built from a clean tree at `ddc0f40a` (tip of `main`,
redb 5.0.0). The branch commits that follow change `tools/` and `docs/` only,
so the product sources are the same.

```bash
cargo build --release --locked -p studiofs -p studiofs-e2e
gh release download v0.2.5 --pattern studiofs-0.2.5-aarch64-apple-darwin.tar.gz --dir target/sfs-1146/v025-download
```

| Binary | Version | SHA-256 |
|---|---|---|
| `target/release/studiofs` | `studiofs 0.2.6-dev.12 (ddc0f40a)` | `a38b2e1689abb3bdeb38c256724f0713922130b22e8ac14d58cf4ff45c8fd3a1` |
| `target/release/studiofs-e2e` | 0.2.6 | `247c4678ae50a4f62c1be90f4e361d087b7ffbf6c242964587c9967a04702444` |
| published v0.2.5 `studiofs` (`studiofs-0.2.5-aarch64-apple-darwin.tar.gz`, archive `932eeab4240a90439b8af75d2ba9243e6f2287177b52cdd0719da99242c2cc5e`) | `studiofs 0.2.5` | `ce0cf7162ac776242e63eaf6c5599257b226d37d7890384edb94e292aad3fbd9` |

Both link `/usr/local/lib/libfuse.2.dylib` from macFUSE. The archive
SHA-256 matches the value pinned in `run_compat_matrix.py`. The runs below
used copies in `target/sfs-1146/bin/`.

**Focused tests** (all passed, none ran 0 tests):

| Command | Result |
|---|---|
| `cargo test --locked -p studiofs-meta --lib` | 1,178 passed, 241 ignored. Includes `redb_access_` (6), `redb_recovery_` (1), `redb_44_and_50_handles_conflict_across_processes`, `baseline_caches_round_trip_through_redb_5_compaction`, `damaged_local_cache_fails_closed_without_reset` and `local_storage_compaction` (6) |
| `cargo test --locked -p studiofs-meta --test baseline_fixture_manifest` | 2 passed |
| `cargo test --locked -p studiofs-cache --lib` | 292 passed, 3 ignored. Includes `redb_access_` (4), `redb_recovery_` (2), `baseline_payload_index_fixture_round_trips_through_redb_5_compaction`, `damaged_payload_index_fails_closed_without_reset` |
| `cargo test --locked -p studiofs --test redb_ownership` | 2 passed |
| `cargo test --locked -p studiofs --bin studiofs redb_access_` | 1 passed |
| `cargo test --locked -p studiofs-vfs --lib compaction` | 17 passed |
| `cargo test --locked -p studiofs-vfs --lib shutdown_owns_epoch_retry_before_reopening_local_stores` | 1 passed |

On macOS, redb 4.4.0 and 5.0.0 use the same byte-range lock code
(`range_lock.rs` is identical in both crates). Both take open-file-description
locks with `F_OFD_SETLK` on Apple targets, as on Linux. Only Linux adds the
whole-file `flock` probe. `redb_44_and_50_handles_conflict_across_processes`
is already compiled for `linux` and `macos`, so it needed no change. It ran
here with its child prober in a separate process and passed: busy writers
exclude each other in both directions, a redb 4.4 read-only holder gives a
redb 5 lock protocol mismatch, and redb 4.4 reopens a file after a clean
redb 5 close.

**Mounted macFUSE scenarios** with the release binary and runner-owned Compose
services (`postgres:18-alpine`, `rustfs/rustfs:latest`, toxiproxy 2.12.0):

```bash
target/sfs-1146/bin/studiofs-e2e run --scenario basic-multi-client-smoke,mounted-client-crash-restart-recovery,mounted-crash-before-write-acceptance,mounted-crash-after-partial-write-acceptance,mounted-crash-after-full-write-acceptance,mounted-stale-remount-cold-discover-catchup-convergence,mounted-cache-scrub,mounted-scratch-durability --studiofs-bin target/sfs-1146/bin/studiofs --infra compose --retain always --run-id sfs1146-macos-e2e
python3 tools/test_successor/run_compat_matrix.py --mixed-025-026 --run-id sfs1146-mixed-matrix --retain always
python3 tools/release/e2e_gate.py --step forward --step crash --retain on-failure --run-id-prefix sfs1146-gate
```

The mixed-release matrix and the gate refuse a dirty tree, so they ran after the
tools commit, on a clean tree at `386e8e6c`. The matrix's debug candidate was
`a3688af1ef75fc5d2b28e385b497957fc0c3b0159654de100ee6a795f0049ad0`, and the
report records `platform: macos-fuse` and the v0.2.5 archive above. The gate
built `target/release/studiofs` at `386e8e6c` (`studiofs 0.2.6-dev.13
(386e8e6c)`, SHA-256
`f626803cb984807c83d1498fe050d635082fcf8c3f5632df47c79c408dc67b2e`) and
reported `source_dirty: false`.

**Stopped 0.2.5 cache upgrade and rollback.** The driver now runs on
macOS too. Mount points are directories under the run directory, as on Linux.
Mount state comes from the `/sbin/mount` table, which is also what the e2e
runner probes. The residual-handle check asks `lsof +D` for any open file
under the client root or cache directory. Without root, `lsof` sees only this
user's processes, which include every mount the driver starts. The crash step
makes its required files durable with `fsync`, the strict local barrier on
macFUSE ([platform bridges](platform-bridges.md)). redb file identity is the
device and inode number. The `.env` access key is shorter than the driver's
8-character redaction minimum, so the run used disposable services from
`docker/compose.e2e.yml` (project `sfs1146-upgrade`, ports 25546/29546), as
Linux validation did. A `psql` shim under `target/sfs-1146/shim/` runs `psql` inside
that PostgreSQL container to create and drop the schema.

```bash
STUDIOFS_E2E_POSTGRES_PORT=25546 STUDIOFS_E2E_RUSTFS_PORT=29546 STUDIOFS_E2E_RUSTFS_CONSOLE_PORT=29547 \
  docker compose -p sfs1146-upgrade -f docker/compose.e2e.yml up -d --wait postgres rustfs
# export STUDIOFS_S3_ENDPOINT, STUDIOFS_S3_BUCKET, STUDIOFS_S3_ACCESS_KEY, STUDIOFS_S3_SECRET_KEY, STUDIOFS_TEST_PG_DSN
python3 tools/release/windows_cache_upgrade.py r7 --candidate target/sfs-1146/bin/studiofs
```

Two driver checks were too strict for this host, so they changed before the
passing runs. Neither is a product failure:

- In `r1`, the 0.2.5 stop published every event to the fast local services.
  Its pending work was 7 queued payload uploads (27 MiB dirty), which
  `status` reports as `Pending uploads`. The hand-over check now accepts
  unpublished events or pending uploads, and the final drain requires both
  to reach 0.
- In `r2` and `r3`, 12 events were still unpublished after the final clean
  stop, although a fresh client already read every file. The next 0.2.6
  mount published them at once (diagnostic runs `d1` and `d2`; with a mount
  kept open for 10 s, nothing stayed pending). A clean stop does not wait
  for remote publication by contract. The events were most likely those of
  the driver's own readiness probe, which writes and deletes a file right
  after each mount. In run `r5`, each extra mount with the probe left 12
  events pending again, while mounts without it left none. The final drain
  now allows up to three more clean 0.2.6 mounts without that probe. In `r6`
  and `r7`, the first drain already reached 0, so no extra mount ran.

| Scenario | Result | Evidence |
|---|---|---|
| Mount, write, read, delete with three clients (`basic-multi-client-smoke`) | pass | `target/e2e-runs/sfs1146-macos-e2e/report.json` (8/8 scenarios, 0 skipped, 78.5 s) |
| Crash and restart recovery (`mounted-client-crash-restart-recovery`; crash before, during and after write acceptance) | pass (4 scenarios) | same report |
| Unmount, remount and cold discover catch-up | pass | same report |
| Cache scrub keeps an unpublished payload | pass | same report |
| Scratch data survives clean remount and forced kill | pass | same report |
| Upgrade of a stopped 0.2.5 cache in place: 7 pending uploads and a pending 24 MiB file handed over, every earlier file read by 0.2.6 | pass | `target/sfs-1146/upgrade/r7/results.json` (`r4` and `r6` also passed) |
| Busy database: a second mount fails within 0.1 s and creates no mount, from both 0.2.6 and 0.2.5, while 0.2.6 holds the cache and again while 0.2.5 holds it. 0.2.6 reports `local redb database is already open; unmount the volume or close the process using this cache`; 0.2.5 reports `Database already open. Cannot acquire lock.` No protocol mismatch occurred | pass | same, `client/busy-mount-*.log` |
| Stopped-cache `compatibility`, `upgrade --dry-run` and `status --verbose`: every probe except 0.2.5 `status` leaves both redb files byte-identical and exits 0 after every stop. Both binaries report `compatible_rw`, layout 6 and the same counts (unpublished events 0, 70, 51, 0; pending uploads 7, 15, 21, 0) | pass | same, `client/stopped*-*.log` |
| Read-only probes on a mounted cache, 0.2.6 and 0.2.5 holders, probes from both binaries: `compatibility` exits 1 at once and says the mount holds the local metadata lock; `upgrade --dry-run` exits 1 at once with `Error: Unmount this volume before running upgrade.`; `status --verbose` exits 0, warns that the metadata is locked and shows the mounted process diagnostics | pass, as documented in [persisted-format compatibility](persisted-format-compatibility.md#redb-5-storage-engine-026) | `target/sfs-1146/busy-probes.sh` (an uncommitted one-off script), its output `target/sfs-1146/busy-probes.out` and logs in `target/sfs-1146/busy-probes/` |
| Unclean stop of 0.2.6 (`SIGKILL`), then restart on the same cache: `fsync`ed files intact, the unsynced file and the unsynced delete each absent or exact (both absent). The killed mount was still in the mount table right after the kill, and the driver removed it with `umount -f`, as the runner's stale-mount cleanup does | pass | same |
| Sequential rollback: 0.2.5 reopens the cache after a clean 0.2.6 stop, reads, writes and deletes. Every writable mount logs `startup compacted local metadata storage`, so 0.2.5 reopened a metadata redb that redb 5 had just compacted | pass | same, `client/mount*.log` |
| No residual handles: after every clean stop, the mount process exits 0, the mount leaves the mount table, and `lsof` lists no open file under the client root or cache directory | pass (10 checks) | same |
| No silent cache reset: 0.2.6 reads every file while the stopped cache reports pending work, which later drains to 0 with a fresh 0.2.6 client reading every file. The metadata redb and `index/cache.redb` keep their device and inode through the whole run | pass | same |
| Mixed 0.2.5/0.2.6 clients (mixed-release matrix): `existing_volume_preflight`, `two_way_read_write`, `checkpoint_and_warm_replay`, `dirty_restart_and_convergence` | pass (4/4, 85 s) | `target/e2e-runs/sfs1146-mixed-matrix/artifacts/scenarios/mounted-forward-compat-matrix/forward-compat-matrix.json` |
| Release gate `forward` (compatibility matrix) and `crash` (crash/rollback) | pass: 8/8 and 9/9 cells, 0 skipped (6.6 min with the build) | `target/e2e-runs/sfs1146-gate-summary.json` (`passed: true`, `complete: true`) |
| redb 4.4 vs 5 A/B workloads, including the storage churn and compaction workload | pass: six alternating trials, 42 processes, no unexplained regression. Churn sizes match the first macOS run byte for byte; per-file churn time −4% to −7%; the known fragmented-bytes candidate stays accepted | [redb comparison report, macOS rerun](perf/sfs-1143-redb5-performance.md#macos-rerun-with-the-release-candidate-sfs-1146-2026-12-01) |

Run `r7` had 160 checks and 4 non-fatal failures, and `destroy` exited 0. All
four are the expected 0.2.5 `status` rewrite of a stopped cache (see
[persisted-format compatibility](persisted-format-compatibility.md#redb-5-storage-engine-026)).
With local services, the whole sequence took about 11 s.

**Mounted macFUSE latency, 0.2.5 against 0.2.6.** `studiofs bench <mount>
--report <file>` ran in two rounds of three alternating trials per binary
(`bench`, then `bench2`), each time on a new volume, client root and
`--cache-dir` against the same local Compose services, with the two binaries
from `r7`. All 12 benches, unmounts and `destroy` calls passed, and so did
the 24 residual-handle checks:

```bash
python3 tools/release/mounted_bench.py bench --bin-dir target/sfs-1146/upgrade/r7/bin
python3 tools/release/mounted_bench.py bench2 --bin-dir target/sfs-1146/upgrade/r7/bin
```

Medians of six trials, in ms:

| Phase | 0.2.5 p95 / p99 | 0.2.6 p95 / p99 | Δ p95 / p99 |
|---|---|---|---|
| stat (1,000 files) | 0.0651 / 0.0777 | 0.0666 / 0.0792 | +2% / +2% |
| small-file write (1,000) | 143 / 207 | 146 / 214 | +2% / +3% |
| medium-file write (80) | 139 / 196 | 137 / 184 | −1% / −6% |
| read during upload (1,081) | 13.0 / 16.0 | 12.9 / 15.7 | −1% / −2% |
| first read (1,081) | 3.82 / 4.22 | 3.81 / 4.35 | 0% / +3% |
| hot read (1,081) | 8.43 / 9.76 | 3.85 / 4.37 | −54% / −55% |
| pseudo-random read (1,081) | 3.93 / 4.74 | 3.81 / 4.10 | −3% / −13% |
| sequential medium read (80) | 4.06 / 4.14 | 4.14 / 4.26 | +2% / +3% |

Every row's p99 ranges overlap. The read tails are bimodal on this host: in
each binary, some trials have a p99 near 4 ms and others near 16 ms. The
hot-read difference only reflects how many trials of each binary fell into
the slow mode (three of six for 0.2.5, one of six for 0.2.6), so it is not
an improvement claim. Ranges and payload-index sizes are in the
[redb comparison report](perf/sfs-1143-redb5-performance.md#mounted-macfuse-latency-sfs-1146-macos).

Not covered by this run, so these block the release until they run or are
explicitly accepted:

- The `.env` remote RustFS and PostgreSQL. Their access key is too short to
  redact safely, so the upgrade driver, the busy probes and the bench used
  local Compose services instead.
- The full `release-gate` scenario step (`e2e_gate.py --step scenarios`) and
  the packaged, signed macOS release archive of 0.2.6. The repository rules
  exclude full suites without an explicit request.
- The FSKit backend (`STUDIOFS_MOUNT_BACKEND=fskit`). It is opt-in and out of
  scope for this issue.
- An internal-disk run. Repository, caches and client roots were on an
  external USB APFS volume, so the latency numbers do not transfer to an
  internal SSD.
- A 0.2.5 rollback after the idle background compaction worker, or after a
  compaction of the payload index (`index/cache.redb`). Only the startup
  compaction of the metadata redb ran before the rollback; the reason the
  background worker does not run is given in the section above.
- A live macFUSE rerun of the upgrade driver after the post-review hardening of
  `tools/release/windows_cache_upgrade.py` (fail-closed `lsof` and
  `/sbin/mount` error handling, bounded readiness probe, and cleanup-stop
  termination checks); `r7` ran before those driver hardening edits, which are
  verified by `tools/release/test_lsof.py`.

### Rolling release verification on macOS

Run on 2026-12-15 for the 0.3.0 candidate, commit
`2fe741eb7c80d0ae30e1994acd4fcb82cb2724b0`, from a clean checkout. Every check
below passed. This development run does not qualify the final 0.3.0 release.
Artifacts stay under `target/` and are not committed.

**Host.** Apple M5 (arm64), macOS 27.2.1 (26B131), macFUSE 5.5.0 with the default
kernel backend, rustc 1.100.1, Python 3.14.3, OrbStack 2.2.5 with Docker 29.8.2
and Compose 5.5.0. Services: `postgres:18-alpine`, Valkey 9.2.1 and
`rustfs/rustfs:latest`. The repository and client data were on an external APFS
disk, with mount points under `/Volumes/studiofs`.

| Binary | SHA-256 |
| --- | --- |
| Published 0.2.5 | `ce0cf7162ac776242e63eaf6c5599257b226d37d7890384edb94e292aad3fbd9` |
| Published 0.2.8 | `f59bdda91000270926783df5fe297f43ed8bdfaa4c3c177d9140a0783cbc6fef` |
| Candidate, debug build, `studiofs 0.3.0-dev.14 (2fe741eb)` | `240e1d3b1b8a5e80b9d56e0f8c841422ca73176b956b3fcfe9f53ec201fe88b1` |
| Test successor, debug build from the same commit | `b6aa14518b1c0ed9137d200aa8baba16daa39b965784b3086b333a71fd90ff38` |

**Mounted checks.** Reports are in `target/e2e-runs/<run ID>/`.

| Check | Run ID | Result |
| --- | --- | --- |
| Mixed 0.2.5 and candidate, PostgreSQL | `s1225-m1` | 4/4 |
| Mixed 0.2.8 and candidate, PostgreSQL | `s1225-m1-028-postgres` | 4/4 |
| Mixed 0.2.8 and candidate, Valkey | `s1225-m1-028-valkey` | 3/3 |
| Client crash, metadata server outage, S3 outage, PostgreSQL | `s1225-m1f-postgres` | 3/3 |
| The same three faults, Valkey | `s1225-m1f-valkey` | 3/3 |

No cell or scenario was skipped. To repeat the runs, use new run IDs and free
port ranges:

```sh
python3 tools/test_successor/run_compat_matrix.py --mixed-baseline-workspace --platform macos-fuse --run-id s1225-m1 --retain always --port-range 37200-37249
target/debug/studiofs-e2e backend-matrix --scenario mounted-client-crash-restart-recovery --scenario postgres-outage-multi-client-recovery --scenario rustfs-outage-multi-client-recovery --studiofs-bin target/debug/studiofs --infra compose --retain always --run-id-prefix s1225-m1f --port-range 37300-37349
```

In the 0.2.8 runs on both backends:

- One client upgraded to the candidate on its original cache, then rolled back
  to 0.2.8 on the same cache.
- The 0.2.8 peer stayed mounted in the same process and kept reading and
  writing while the other client ran the candidate.
- The candidate read a snapshot created by 0.2.8 through a cold cache.

The Valkey run killed the candidate in `pending_restart`. The PostgreSQL run
killed the test successor in `successor_expansion` after its synthetic core
schema expansion. In both cases, the writer had a pending upload while S3 was
offline and recovered the file on restart. The 0.2.8 peer then remounted,
caught up and converged with the writer.

For the candidate on PostgreSQL, the 0.2.5 run `s1225-m1` covered restart with
unpublished data while S3 was offline and subsequent convergence in
`dirty_restart_and_convergence`. Run `s1225-m1f-postgres` covered client crash
recovery.

The PostgreSQL run also read SFEC v1 objects captured from 0.2.0 and 0.2.4.

**Daily policy handoff on PostgreSQL.** One policy generation in
`America/Vancouver` moved from a 0.2.8 client to the candidate. The slots were
`2026-12-14T11:40:00Z` and `2026-12-15T11:40:00Z`, each with one completed job
and one ready snapshot. The first snapshot ID stayed the same. The candidate
then read both snapshots, and 0.2.8 read the one the candidate created. Output is
in `target/sfs-1225/policy3.log`. An earlier attempt, `policy2`, passed the same
slot checks, but its script then failed: it opened a snapshot from a client root
that a running mount held, and the candidate refused with
`local redb database is already open`.

**Dependency changes.** These focused tests passed on the same commit:

| Change | Tests | Passed |
| --- | --- | --- |
| Standard file locks instead of fs2 | `studiofs` `mount_lock`, `pid_file` and `investigation` filters; `studiofs-e2e` `lifecycle_lock` | 30 + 2 |
| redb file ownership | `studiofs` `redb_ownership`; `studiofs-meta` `redb_access_`, `redb_44_and_50` and `redb_recovery_` | 2 + 8 |
| Jiff instead of chrono | `timestamp_contract` and the related snapshot, policy and report filters in `studiofs-meta`, `studiofs-vfs`, `studiofs` and `studiofs-e2e` | 43 + 12 + 9 + 3 |
| RustCrypto | `rustcrypto_`, `crypto::tests::` and the payload range and checksum filters in five crates | 64 |
| Full storage errors | `studiofs-bridge` `posix::tests::` | 9 |

The `studiofs-vfs` count includes its `storage_full` tests. The lock tests check
exclusion between processes on macOS. The candidate keeps `parking_lot` 0.12.5,
as the [evaluation](perf/parking-lot-013-evaluation.md) recommends. The mounted
runs, 28 `studiofs-vfs` `lock_order` tests and the normally ignored
`fsx_like_write_truncate_stress_keeps_overlay_payloads` test passed with it.

**Not covered:**

- A release build or the packaged macOS archive. The mounted runs used the debug
  candidate.
- The full `release-gate` scenario set and the FSKit backend.
- An in-place upgrade of a 0.2.5 cache to 0.3.0. The 0.2.5 runs use separate caches.
- Daily policies on Valkey. Version 0.3.0 refuses to set them on Valkey.
  That refusal was not retested on macOS.
- `parking_lot` 0.13 performance on macOS.
- The November 2026 Vancouver transition and a physically full disk.

### WinFSP 0.13.2 bindings verification

Run on 2026-12-02 on the Windows reference host (WinFSP 2.2.26286).
`winfsp` moves from 0.12.4 to 0.13.2; `winfsp-sys` stays 0.12.1, so the
WinFSP 2.1 ABI, the import library and the driver requirement are unchanged.
0.13 makes the operation guard a type parameter (`FileSystemHost<T, S>`).
The adapter pins `FineGuard`, the 0.12 default: concurrent I/O callbacks with
a shared/exclusive namespace lock, which requires a `Sync` context.
`StudioFsContext` already satisfies it. 0.13 also completes an async IRP with
`STATUS_CANCELLED` when its future is dropped, and host `Drop` waits for
spawned async callbacks. Async read and write futures borrow the IRP buffer
mapping, which `stop` removes, so the mount now drains admitted callbacks
before it stops the dispatcher; the closed tracker rejects later callbacks
before they touch a buffer. If the drain times out, the mount removes the
drive letter, leaks the host without `stop` or `Drop`, and returns the error.
A rerun of the same 15 scenarios with this order (run `sfs1151-win-e2e-order`)
passed, with 48 drains before host stop and no drain timeout.

A later rerun of `mount_sanity -- --ignored` passed 23 of 24. The failing test,
`winfsp_mount_sequential_writer_validation_smoke`, measured
42–62 MiB/s against its 64 MiB/s floor. Interleaved reruns failed the same way
on an `origin/main` (0.12.4) build: 42.4–55.5 MiB/s for 0.12.4 and
46.2–54.7 MiB/s for 0.13.2, four runs each. The floor is unstable on this host
for both versions, so it is not a 0.13 regression.

| Check | Result |
|---|---|
| `cargo test -p studiofs-winfsp` | 193 lib + 13 `mount_sanity` passed |
| `mount_sanity -- --ignored` on `Z:` | 24 passed |
| `winfsp_cached_handle_reloads_after_queue_overflow` on `Z:` | 1 passed |
| `dumpbin /headers /dependents` on the release `studiofs.exe` | `8664 machine`; `winfsp-x64.dll` delay-loaded, as with 0.12.4 |
| 15 mounted scenarios (`--infra compose`, run `sfs1151-win-e2e`): smoke, crash/restart and three write-acceptance crashes, stale remount, open handles, readdir/stat and rename/unlink collisions, invalidation dropout, hot-spot churn, sync safety, symlink attributes, cache scrub, scratch durability | 15 passed; 48 graceful host drops, the slowest 153 ms |

`tools/release/mounted_bench.py` compared the two release binaries in
three alternating trials (run `sfs1151-bench-r3`). The 0.12.4 binary is an
`origin/main` build at `38a8a010`, not the published 0.2.5 release, so the A/B
isolates the binding change; the comparison with 0.2.5 belongs to the Windows validation
release verification. The percentiles are client-side file-operation latency;
per-callback latency was not measured separately. Medians, in ms and MB/s:

| Phase | 0.12.4 p95 / p99 | 0.13.2 p95 / p99 | 0.12.4 / 0.13.2 MB/s |
|---|---|---|---|
| small-file write | 390 / 624 | 401 / 595 | 1.1 / 1.1 |
| medium-file write | 356 / 601 | 358 / 579 | 51.8 / 56.1 |
| read during upload | 32.0 / 88.3 | 35.2 / 86.8 | 41.8 / 40.8 |
| first read | 8.31 / 9.70 | 7.31 / 9.26 | 482 / 483 |
| hot read | 7.88 / 9.37 | 6.98 / 8.45 | 833 / 844 |
| pseudo-random read | 6.64 / 8.74 | 6.82 / 8.95 | 142 / 144 |
| sequential medium read | 9.67 / 10.0 | 8.64 / 9.46 | 842 / 933 |

Every median falls inside the other binary's trial range. Sampled mount-process
CPU time was 66.7 s (0.12.4) and 62.8 s (0.13.2), median per trial. Both
binaries exceeded the 15 s `studiofs umount` exit timeout after every bench
trial: about 12 s pass in VFS shutdown between the local dirty drain and
metadata persistence, before the host is dropped. That is not WinFSP code. The
first two attempts aborted at this check, so run `r3` used an uncommitted
wrapper that records the clean-stop check as a non-fatal failure.

### Postcard compatibility regressions

Run the pinned 0.2.5 event, checkpoint and local cache checks, plus the
self-replay, ignore-rules and E2E fixture checks:

```sh
cargo test --locked -p studiofs-meta --lib baseline_fixtures::
cargo test --locked -p studiofs-meta --lib pending_self_replay_row_keeps_0_2_5_postcard_bytes
cargo test --locked -p studiofs-vfs --lib persisted_rule_sources_keep_0_2_5_postcard_bytes
cargo test --locked -p studiofs-e2e --lib large_history_fixture::
```

The baseline filter includes `baseline_serving_checkpoint_reencodes_byte_for_byte`
and `baseline_local_postcard_values_reencode_byte_for_byte`. The focused checks
use immutable fixtures and include truncated-input rejection. Run the
[mixed-release matrix](#published-025-and-workspace-release-matrix) with
the candidate build to verify native interoperability.

### CLI Janitor Budget Regressions

Run these focused checks when changing CLI janitor admission, the delete cap,
or scan/time budgets:

```bash
cargo test -p studiofs --bin studiofs janitor -- --nocapture
```

They cover `delete_cap_counts_only_confirmed_successes_and_stops_listing`,
`failed_deletes_never_consume_the_delete_cap`,
`scan_budget_stops_listing_and_finishes_already_listed_candidates`,
`exhausted_time_budget_admits_no_listing_or_candidate`,
`stalled_head_probe_times_out_as_unknown_age`,
`janitor_budget_flags_reject_zero_and_loop_mode`, and the OpenDAL
fake-S3 check `janitor_delete_cap_stops_opendal_listing_after_first_page`.

The transport regression runs concurrent LIST, HEAD, and DELETE requests
through the real OpenDAL S3 adapter with a loopback server. It checks the
wire-request peak and request-start pacing, including serial mode:

```powershell
cargo test -p studiofs --bin studiofs s3_transport_budget_limits_live_http_requests_and_request_rate -- --nocapture
```

The fault-injection checks script 429/503 (with and without
`Retry-After`), dropped connections, 403 and 404 answers on the same loopback
server, and drive the pipeline and `--loop` breaker with fake stores and
PostgreSQL errors. They verify bounded request counts, failure classes, a
slower request gate under throttling, and that an overloaded cycle keeps its
claims retryable and its scan position unchanged:

```powershell
cargo test -p studiofs --bin studiofs cli::janitor::tests::s3_ -- --nocapture
cargo test -p studiofs --bin studiofs cli::janitor::tests::failure_classes_follow_the_retry_policy
cargo test -p studiofs --bin studiofs cli::janitor::tests::loop_breaker_backs_off_recovers_and_stops_after_bounded_failures
cargo test -p studiofs --bin studiofs cli::janitor::tests::transient_object_errors_fail_cycles_and_healthy_cycles_reset_loop_breaker
cargo test -p studiofs --bin studiofs cli::janitor::tests::transient_object_failures_open_the_overload_circuit_without_losing_work
cargo test -p studiofs --bin studiofs cli::janitor::tests::terminal_delete_failure_releases_its_claim_and_stops_the_cycle
```

The live check runs the resumable janitor sweep against a real S3
listing. It verifies `start_after` resume, partial hex prefixes without a trailing `/`,
and repeated one-entry runs of both the `start_after` and the forced prefix-trie
strategy. It needs the bucket created by the DataStore tests above:

```bash
cargo test -p studiofs --bin studiofs cli::janitor::tests::live_s3_resumable_listing_covers_every_object -- --ignored --exact --nocapture
```

### PostgreSQL Lifecycle and Schema Regressions

Run these focused checks when changing PostgreSQL worker ownership, startup
schema validation, or foreground lock schema behavior:

```bash
cargo test -p studiofs-meta prepare_for_close_retains_timed_out_worker_for_successful_retry -- --nocapture
cargo test -p studiofs-meta prepare_for_close_serializes_lazy_worker_registration -- --nocapture
cargo test -p studiofs-meta successful_shutdown_joins_every_registered_worker_type -- --nocapture
cargo test -p studiofs-meta concurrent_shutdown_callers_wait_for_terminal_result -- --nocapture
cargo test -p studiofs-meta metadata_notify_start_skips_start_lock_when_already_registered -- --nocapture
cargo test -p studiofs-meta prepare_for_close_is_idempotent_when_no_workers_are_running -- --nocapture
cargo test -p studiofs-meta dropping_engine_signals_background_workers_without_waiting -- --nocapture
cargo test -p studiofs-meta postgres_startup_reachability_classification_keeps_timeout_typed -- --nocapture
cargo test -p studiofs-meta startup_schema -- --nocapture
cargo test -p studiofs-meta startup_schema_distinguishes_additive_optional_absent_and_incompatible_schemas -- --ignored --nocapture
cargo test -p studiofs-meta test_pg_foreground_file_lock_does_not_repair_missing_schema -- --ignored --nocapture
cargo test -p studiofs-meta test_pg_lock_notify_listener_releases_engine_after_drop -- --ignored --nocapture
cargo test -p studiofs init_pg_schema_provisions_volume_encryption_metadata -- --nocapture
cargo test -p studiofs init_repairs_existing_schema_before_volume_guard -- --ignored --nocapture
```

### Volume Protocol Policy

Run the policy unit tests, then select the two live policy cases with a local
`STUDIOFS_TEST_PG_DSN`. They cover initial provisioning, the publication fence,
audit rollback, and a writer that waits on another policy update.

```bash
cargo test -p studiofs-meta --lib volume_protocol
cargo test -p studiofs-meta --lib pg_engine::tests::volume_protocol:: -- --ignored
```

### Shared Metadata Protocol Contracts

The backend-neutral port contracts run without external services. They cover
the in-memory port implementor, fail-closed backend primitives, the
`MetaError` mapping (including caller vs worker-shutdown cancellation),
redaction of backend diagnostics and S3 endpoints, and the source scan that
refuses default bodies on port trait methods.

```bash
cargo test -p studiofs-meta --lib shared_metadata
cargo test -p studiofs-meta --lib compat::
```

### External attachments (BYOS)

Default tests cover the binding rules, the mounted behavior over a synthetic
source, the IPC gate and the CLI inputs:

```bash
cargo test -p studiofs-vfs --lib byos
cargo test -p studiofs --bin studiofs byos
```

The ignored tests activate volumes irreversibly. Give them disposable loopback
servers only. The feature `test-byos` cannot be built in a release profile. The
last command also needs an S3 bucket (`STUDIOFS_S3_*`), `STUDIOFS_TEST_PG_DSN`,
`STUDIOFS_TEST_REDIS_URL`, `fusermount3` and Git. Its ordinary Valkey control
runs `git status` from a working directory held across a peer update without
activating BYOS. The other commands use `ATTACHMENTS_PG_URL` and
`ATTACHMENTS_VALKEY_URL`.

```bash
cargo test -p studiofs-meta --features test-byos,redis --test attachments_live -- --ignored
cargo test -p studiofs-vfs --features test-byos,studiofs-meta/redis --lib replicated_peers -- --ignored
cargo test -p studiofs --features test-byos --test byos_mounted_test -- --ignored
```

For the explicit mounted acceptance run, use a fresh prefix on each pass.
The runner provisions disposable Compose services on loopback. A native
FUSE or WinFSP mount must be available. `studiofs-e2e` must be built with
`--features test-byos` to drive the disposable fixture, while `--studiofs-bin`
accepts either a shipping release build (`target/release/studiofs`) or a debug
build that advertises `shared write requirement` >= 2. Missing prerequisites
fail this run. The automatic release and backend selections exclude this
scenario.

```bash
cargo build -p studiofs --release
cargo build -p studiofs-e2e --features test-byos
target/debug/studiofs-e2e backend-matrix --scenario mounted-byos --studiofs-bin target/release/studiofs --run-id-prefix byos-01 --retain always --timeout 6m
```

On Windows append `.exe` to both binary paths and use local NTFS for
the sandbox. On macOS use low-level macFUSE and an owner-managed local
APFS sandbox without symlinked path components. The backup command
checks both local directories. Use a separate run ID for each pass.

Each backend retains `artifacts/scenarios/mounted-byos/byos.ndjson`.
Check both stale-handle denials and the SHA-256 observations. While the
second prefix is attached, the runner compares source inventory, LIST,
HEAD, GET, copy, write and delete counts before quota and after every
maintenance step through destroy. It verifies logical bytes, observes
ordinary payloads with `tier show --recursive --observe`, waits for
`backup` to mirror the ordinary copy and proxy at the current cut and
checks that the external directory is absent. The backup progress log
is `backup.ndjson` in the same directory.

After snapshot creation, placeholder inspection and cleanup, the runner
unmounts and uses the tier worker directly to check hot bytes against the
two observed payloads. This accounting pass uses a synthetic RustFS tier
mapping, no cold selection and a hot target above the full payload.
It does not qualify lifecycle transitions. Check-only fsck and a complete
non-dry-run janitor scan follow. Janitor reads the GC candidate queue
before the object scan. This exercises GC indirectly and requires no
eligible deletion. See the [qualification plan](exec-plans/sfs-1188-e2e.md).

### Shared Metadata Adapter Boundaries

These source and manifest checks run without external services.

- `shared_and_domain_modules_have_no_postgres_dependencies` checks shared,
  domain, and local-engine production source for driver and adapter references.
  `boundary_scan_helpers_match_words_and_skip_only_inline_test_modules` checks
  identifier boundaries and visibility or whitespace variants of inline test
  modules. `boundary_scan_checks_production_after_inline_tests` verifies that
  the scan resumes after the inline module.
- `cli_production_code_has_no_postgres_driver_or_adapter_dependency` scans
  CLI production sources. `studiofs_binary_keeps_postgres_driver_out_of_production_dependencies`
  checks the CLI manifest. `test_only_cli_files_are_declared_only_under_cfg_test`
  verifies the source walk's exclusions are test-only.

```bash
cargo test -p studiofs-meta --test pg_engine_test_layout
cargo check -p studiofs-meta --no-default-features --all-targets --locked
cargo test -p studiofs --test architecture_vocabulary_test
```

### Redis-compatible transport live tests

These tests need a real server and are `#[ignore]`. Each test skips with a
note when its variable is unset. The workspace `.env` is loaded first. URLs
and passwords are never printed.

#### Local test server (Docker, plain + TLS)

Requirements: Docker and `openssl`. There are two equivalent scripts.

Windows (PowerShell 7). If `openssl` is not on `PATH`, the script uses the
copy that ships with Git for Windows:

```powershell
pwsh tools/redis-test/start-redis-test-server.ps1   # start or recreate the server, write .env
cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored
pwsh tools/redis-test/start-redis-test-server.ps1 -Stop   # remove the container
```

Linux and macOS (bash 3.2 or later):

```bash
tools/redis-test/start-redis-test-server.sh   # start or recreate the server, write .env
cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored
tools/redis-test/start-redis-test-server.sh --stop   # remove the container
```

The PowerShell script takes `-PlainPort`, `-TlsPort`, `-ContainerName` and
`-EnvFile`. The bash script takes `--plain-port`, `--tls-port`, `--name` and
`--env-file`. It creates
the secrets owner-only (`umask 077`: directories `0700`, files `0600`) and runs
Redis as the invoking user (`docker run --user $(id -u):$(id -g)`), so no file
is widened for the container. Redis keeps its AOF in `/tmp` inside the
container for the same reason.

Each script does the following:

- It writes a private test CA, a server certificate for
  `localhost`/`127.0.0.1`, a random ACL password and `redis.conf` under
  `target/redis-test/stands/<container name>/`. Every run regenerates that
  stand's files and leaves other stands alone. The CA key and CSR stay in
  `ca/` and are never mounted; only `server/` (CA certificate, server key
  and certificate, `redis.conf`) is mounted read-only into the container.
- It removes or replaces only a container that carries its ownership label
  `studiofs.test-server=redis-sfs1042`. A container with the same name but
  without the label is left alone and the script stops with an error; remove
  it yourself or pick another name.
- It starts `studiofs-test-redis` from the pinned `valkey/valkey:9.2.1` image,
  the same one the disposable live tests and the local test backend use. The
  historical server qualification harness (`tools/redis-compat`) still runs Redis OSS
  8.0.3 and Valkey 8.1.3; its results describe those versions. The server
  listens on `127.0.0.1:6379` (plain) and `localhost:6380` (TLS), and
  `-PlainPort` / `-TlsPort` change the ports.
  The config satisfies admission: `appendonly yes`, `appendfsync always`,
  `no-appendfsync-on-rewrite no`, `maxmemory-policy noeviction`, and an ACL
  user with the `default` user disabled.
- It waits until both endpoints answer `PING`. Then it sets
  `STUDIOFS_TEST_REDIS_URL` and `STUDIOFS_TEST_REDIS_TLS_URL` in the env file
  (the repository `.env` unless `-EnvFile`/`--env-file` names another). The
  TLS URL carries `tls_ca_file`. Other lines are kept.

To run a second stand next to the first, give it its own name, ports and env
file, for example `-ContainerName sfs-redis-b -PlainPort 6381 -TlsPort 6382
-EnvFile target/redis-b.env`. The first stand's files and `.env` entries stay
valid. Container names are lowercase letters, digits, `_` and `-`, so each
name maps to exactly one directory on case-insensitive filesystems. Both
scripts refuse to work when any directory below the repository root on the
way to the stand (`target`, `target/redis-test`, `stands` or the stand
directory) is a symlink or junction. A relocated `target` therefore needs
the scripts run from a checkout whose `target` is a real directory.

To run the live tests against the second stand, name its env file with
`STUDIOFS_TEST_REDIS_ENV_FILE`, relative to the workspace root. That file is
loaded before `.env`, so its URLs win:

```powershell
$env:STUDIOFS_TEST_REDIS_ENV_FILE = "target/redis-b.env"
cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored
```

```bash
STUDIOFS_TEST_REDIS_ENV_FILE=target/redis-b.env \
  cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored
```

TLS is fully validated, as in production, so the URL host must match the
certificate SAN (`localhost` or `127.0.0.1`). There is no option to skip
certificate checks.

#### Variables and server requirements

- `STUDIOFS_TEST_REDIS_URL`: Valkey 9.2.1, the tested server (`redis://` or
  `rediss://`). Redis OSS 8.0.3 or later and Valkey 8.1.3 or later are
  admitted too, but tests run on Valkey 9.2.1.
- `STUDIOFS_TEST_REDIS_TLS_URL` (optional): the same database over
  `rediss://...?tls_ca_file=<pem>`.

The tests never wipe a database and never change server-wide config. They
write only random `sfs-test:sfs1042:` keys (including the durability anchor
key) and channels, and delete the keys again. The eviction-policy revocation
scenario runs as the unit test `eviction_policy_change_revokes_read_write`
against an in-process server that the test starts itself, so it needs no live
server.

The server must run with `appendonly yes`, `appendfsync always`, and
`maxmemory-policy noeviction`. Keep `no-appendfsync-on-rewrite no`, its
default. Otherwise admission refuses the server, and the tests fail with the
reason. On Redis Cloud, persistence must be set to AOF every write.

Managed services restrict admin commands. The reconnect test skips when
`CLIENT ID` or `CLIENT KILL` is refused. It kills only its own connection, by
client ID.

### Shared PostgreSQL/Valkey backend matrix

`studiofs-e2e` runs mounted scenarios against either metadata backend.
`--meta-backend valkey` starts `valkey/valkey:9.2.1` (pinned by digest) from
`docker/compose.e2e.yml` through the `valkey` Compose profile, with the
settings admission requires (`appendonly yes`, `appendfsync always`,
`no-appendfsync-on-rewrite no`, `maxmemory-policy noeviction`, an ACL user,
and the `default` user disabled). PostgreSQL runs are unchanged.

One command runs the matrix:

```bash
cargo build -p studiofs -p studiofs-e2e
target/debug/studiofs-e2e backend-matrix --studiofs-bin target/debug/studiofs \
  --run-id-prefix <prefix> --infra compose --retain always
```

Without `--scenario` it runs the `backend-matrix` selector, which includes
dual-backend scenarios except the opt-in forward-compatibility matrix and
the two [timezone handoffs](#daily-snapshot-timezone-handoff-sfs-1227).
Scenarios that read or stop PostgreSQL directly (Snapshot v2 recovery, the
large-history fixture, Recoverable Trash durability, the Janitor CLI
scenarios) stay PostgreSQL-only, and so do the
scenarios that have not been run on Valkey yet (compression, cache scrub,
logical quota, Recoverable Trash, Scratch, POSIX ACL xattrs). On a Valkey run
they are skipped with `skip_kind: unsupported_meta_backend`.
`redis-multi-client-smoke` now runs only with `--meta-backend valkey`. Outage scenarios
stop the run's metadata service (`postgres` or `valkey`), not always
PostgreSQL. The matrix summary `<root>/<prefix>-backend-matrix.json` records
each backend's run id, status, report path, per-scenario status, and the
scenarios that passed on one backend only (`parity_failures`). Every selected
scenario is required on every backend unless explicitly passed with
`--optional-scenario`; a skipped or missing required scenario, or a backend
that skipped every scenario, fails the matrix. With `--infra env`,
`STUDIOFS_TEST_REDIS_URL` and `STUDIOFS_TEST_PG_DSN` are checked against the
selected `--meta-backend` so a misconfigured URL cannot silently test the wrong
backend. The Linux mounted E2E workflow runs the same command with
`target: backend-matrix`.

`mounted-metadata-chaos-multi-client` is the multi-client chaos scenario. Three
clients mount one volume through a Toxiproxy listener (`studiofs-meta`) in
front of the run's metadata server and run parallel creates, renames, deletes
and directory creates in their own subtrees plus a shared directory. After the
initial `base` batch converges and every writer reports `sync_safety=safe`, the
harness unmounts all three writers (so nothing can republish), `SIGKILL`s and
restarts the metadata server, and boots the cold observer alone to prove every
acknowledged `base` file and directory survived on disk. The writers then
remount and the harness `SIGKILL`s the metadata server before, during (using a
Toxiproxy latency toxic and a wave-2 gate so `SIGKILL` lands only after a
writer reports `inflight_metadata_ops > 0` while wave 2 resumes
concurrently), and after a batch, restarting it each time; stalls every
metadata connection with a Toxiproxy `timeout` toxic until every writer reports
a metadata-publication wait and no peer sees a stalled file; and kills one
mounted client right after an `fsync`ed write and remounts it. The three
writers and the remounted observer must each show exactly the expected namespace
model (`metadata-chaos-summary.json`), alongside explicit
`durability_after_sigkill` and `kill_during_evidence` proofs.

Note on pre-release Valkey stands: Redis/Valkey metadata support is unreleased
in `0.2.7` (not present in `v0.2.6` or earlier releases). The Lua upload-ledger
fix changes `studiofs_meta_v1`'s checksum, so any `0.2.7-dev` Valkey stand
initialized by an earlier development build will fail closed with
`RepairRequired`. Start a fresh isolated Valkey container/volume for the new
development build rather than modifying or flushing an existing shared
instance; Compose E2E creates fresh disposable volumes per run.

Results on macOS/macFUSE, Docker 29.8 (2026-12-08):

- PostgreSQL passed the chaos scenario 3 of 3 runs.
- `backend-matrix` with `basic-multi-client-smoke`,
  `postgres-outage-multi-client-recovery`,
  `mounted-concurrent-mkdir-merge-convergence`, `collision-rename-vs-rename`,
  `mounted-fault-chaos-convergence` and
  `mounted-sync-safety-two-client-acceptance` passed 6 of 6 on both backends
  with no parity failures.
- Valkey exposed two product defects. A client killed after its PUT was
  confirmed replayed `begin_fragment_uploads` for an object the Redis upload
  ledger already held as `uploaded`; Lua refused it forever while PostgreSQL
  keeps the row. `sfs_frag_upload_begin` now accepts an exact replay of every
  recorded fragment of an `uploaded` or `published` object as a no-op
  (`upload_ledger_begin_reconcile_and_deletion_fences_on_live_redis`
  covers it, red before the fix). The second defect, a client that stops
  publishing after an unknown-outcome publication (`CasConflict` on
  `client_ack`), is TLS trust; see below.

Not covered yet: cross-backend Dump v6 migration, Windows 11 WinFSP
and Linux FUSE runs of the matrix (the workflow target exists but has not run
in CI from this change), and mixed-release `(0.2.5, 0.2.7)` /
`(0.2.6, 0.2.7)` runs on Valkey volumes. Cross-backend runs checked the
migration, a 0.2.6 version-5 dump loaded into Valkey, and the refusal of 0.2.6
on a Valkey URL by hand on macOS (2026-12-09); see the pre-release evidence in
[the 0.2.7 release notes](release-notes/v0.2.7.md#pre-release-evidence).

### Metadata controller access gate (Compose PostgreSQL and Valkey)

`mounted-metadata-access-revocation-postgres` (PostgreSQL runs) and
`mounted-metadata-access-revocation-valkey` (`--meta-backend valkey` runs) mount
two clients against the run's own controller and check four things:

1. A running mount survives a 35 s controller outage (two access rechecks) and
   keeps accepting writes.
2. A cold mount is refused with `metadata controller unavailable; mount refused`
   while the controller is stopped. On Valkey, the scenario then denies only
   channel subscription (`ACL SETUSER studiofs resetchannels`): that is not a
   revocation, so the mount must stay up for 35 s and keep accepting writes.
3. With object storage stopped, a write is accepted and then the fixture account
   is revoked: `ALTER ROLE studiofs PASSWORD ...` over PostgreSQL's trusted unix
   socket, or `ACL SETUSER studiofs resetpass ...` in the Valkey container. The
   running mount exits by itself, and a cold mount is refused with
   `access to volume metadata was revoked/denied`.
4. After the secret is restored, the writer remounts with the pending write, and
   once object storage is back the peer reads the same bytes.

The scenario always restores the secret; a Valkey restart is the fallback,
because its ACL comes from the container command. `tools/release/e2e_gate.py`
runs the PostgreSQL scenario in its `scenarios` step and the Valkey one in its
`valkey` step:

```bash
target/debug/studiofs-e2e run mounted-metadata-access-revocation-valkey \
  --meta-backend valkey --infra compose --studiofs-bin target/release/studiofs
```

### Redis transport failure handling (Compose Valkey)

`redis-transport-failure-handling` checks how the Redis transport reacts to
backend failures. A managed database cannot do this: it has no AOF, restricts
`CLIENT`/`CONFIG`, and cannot be crashed. The scenario mounts nothing and needs
no `studiofs` binary. It runs only with `--meta-backend valkey --infra compose`
and drives `studiofs_meta::redis_transport` against the run's own Valkey:

```bash
cargo build -p studiofs-e2e
target/debug/studiofs-e2e run redis-transport-failure-handling \
  --meta-backend valkey --infra compose
```

- `durable-write`: `execute_durable_write` returns `numlocal >= 1` over plain
  TCP and over the TLS listener.
- `aof-off`: with `appendonly no`, the durable write is refused (`Unsupported`
  or `NotDurable`), the re-proof and a fresh connect return `Unsupported`, and
  admission is read-only. After `appendonly yes`, read-write comes back.
- `reconnect`: after `CLIENT KILL ID` of the only pooled connection, the next
  command fails with `Unavailable` or succeeds, and the command after that runs
  on a new connection.
- `eviction-policy`: under `allkeys-lru` the re-proof returns `Unsupported`
  naming `noeviction`, and durable writes fail. After `noeviction`, the next
  re-proof restores read-write.
- `subscriber-disconnect`: after one message arrives, the subscribed connection
  is killed by ID, and `next_message` returns `Unavailable`.
- `restore-server-config`: sets `appendonly yes` and `noeviction` again and
  waits for a durable write, so later scenarios in the run get a safe server.

Server config is changed through a raw admin connection. Each wait is bounded
(30 s, 100 ms polls). `redis-transport-summary.json` holds the check names and
redacted transport errors only, never a URL or password.

For the TLS listener, the runner writes the run's CA and `localhost`/`127.0.0.1`
server certificate (see TLS migration below) to `<sandbox>/valkey-tls/` (`rcgen`)
before `compose up`.
Compose mounts that directory read-only through `STUDIOFS_E2E_VALKEY_TLS_DIR`.
Valkey listens with TLS on container port 6380 (host
`STUDIOFS_E2E_VALKEY_TLS_PORT`, default 26380). The client validates the
certificate with `tls_ca_file`. No key is committed or reused between runs.

Results on Windows 11, Docker 29.10 (2026-12-09): 3 of 3 runs passed
(`sfs1167-transport-1` to `-3`).

### Compose PostgreSQL over TLS

The Compose PostgreSQL (`postgres:18-alpine`) serves TLS for every
`--infra compose` run. Before `compose up`, the runner writes one fresh CA and
one `localhost`/`127.0.0.1` server certificate (`rcgen`) to
`<sandbox>/postgres-tls/`, plus a `pg_hba.conf`. A Valkey run gets the same CA
and certificate in `<sandbox>/valkey-tls/`, so one `STUDIOFS_TLS_CA_FILE`
trusts both listeners. No key or certificate is committed or reused between
runs.

- Compose mounts the directory read-only through
  `STUDIOFS_E2E_POSTGRES_TLS_DIR`. PostgreSQL refuses a key with group or world
  access, and a Windows bind mount shows 0777, so a wrapper command copies the
  key to `/run/studiofs-tls/server.key` (`0600`, owner `postgres`) and starts
  `docker-entrypoint.sh postgres` with `ssl=on`, `ssl_cert_file`,
  `ssl_key_file`, `ssl_ca_file` and `hba_file=/tls/pg_hba.conf`.
- `pg_hba.conf` trusts the unix socket (healthcheck, `docker compose exec psql`
  diagnostics) and accepts TCP only as `hostssl`, so a cleartext client is
  refused.
- Mounted clients and `studiofs` CLI calls use
  `postgres://...?sslmode=require` and get
  `STUDIOFS_TLS_CA_FILE=<sandbox>/postgres-tls/ca.pem`. With the StudioFS
  rustls connector, `require` validates the certificate chain and the host
  name; there is no skip-verify mode. Harness connections (large-history
  fixture, Snapshot v2, recoverable trash, scratch, Janitor benchmark) use the
  same connector with the run CA through `ClientControllerConfig::postgres_tls`.
- The CA only adds a trust root for S3 (`studiofs_data::http`): RustFS stays on
  `http://`, and the WebPKI roots are unchanged.
- Released binaries predate PostgreSQL `STUDIOFS_TLS_CA_FILE` support, so they
  cannot trust the run CA. `mounted-forward-compat-matrix` and
  `published-volume-fixture-capture` therefore use `sslmode=disable`, and a
  run that includes them adds a `hostnossl` line to `pg_hba.conf`. A
  `janitor-live-benchmark` baseline binary
  (`STUDIOFS_JANITOR_BENCH_BASELINE_BINARY`) needs a build with that support.

After `compose up --wait`, the preflight check `postgres TLS with the per-run
CA` connects to the published port. It fails the run unless the run-CA
connection succeeds with `pg_stat_ssl.ssl = true`, connections that trust only
the WebPKI roots or another fresh CA, and a `sslmode=prefer` connection without
the run CA, fail with a certificate error instead of falling back to
cleartext, and a `sslmode=disable` connection is refused by
`pg_hba.conf` (or, in a run with released binaries, connects without TLS). The
result is in `preflight.checks` of the run report; it never includes the DSN.

Teardown deletes `server.key` from both TLS directories after `compose down`,
and the Linux E2E workflow excludes the TLS directories and the clients'
local metadata databases (`client-root/meta/`) from the uploaded artifact, so
a run that died before teardown leaks no key or DSN either.

### Legacy Janitor deletion retries

Before Janitor backfill, publication must reject both mounted and CLI deletion
retries in `retry_wait` without promoting the upload. A remote proof retry
must still transition to `published`. The PostgreSQL test needs a disposable
local database via `STUDIOFS_TEST_PG_DSN`. The Redis test starts its own
Valkey 9.2.1 container through Docker.

The Redis adapter keeps the exact 0.2.7 Lua v1 library and checksum. Before
publication it reads only the distinct object IDs in the projected inode
replacements, one `HMGET` per 1,000 IDs and none for an empty set. On a
legacy CLI retry it also checks the client acknowledgement and, if needed,
the retained receipt so Lua can still deduplicate a committed request.
Both v1 deletion settlement paths keep retries in `delete_pending`, which Lua
checks atomically. No supported writer creates the legacy CLI row between
the read and publication. A future writer that introduces such a transition
would need an atomic server-side fence. Older unpatched clients do not
perform this additional check.

```bash
cargo test -p studiofs-meta --features redis --lib prepare_publish_
cargo test -p studiofs-meta --lib publication_rejects_deleted_payload_object -- --ignored
cargo test -p studiofs-meta --features redis --test redis_event_log_live publication_fences_legacy_janitor_retries -- --ignored
```

### Redis publication after an unresolved unknown outcome

A Redis publication whose reply is lost, and whose in-call reconciliation also
fails, stays pending in `RedisEventLogAdapter`. A later, different request does
not take its slot sequence: the adapter republishes the pending request itself.
If the server definitively refuses it, the rebuilt request takes the sequence
only after reconciliation proves the pending one did not commit. After a failed
publication the next flush replays to a fresh remote head before it publishes.
Coverage:

```bash
cargo test -p studiofs-meta --features redis --lib redis_engine::shared_adapter
cargo test -p studiofs-meta --features redis --lib failed_publication_replays_to_remote_head
cargo test -p studiofs-meta --features redis --test redis_event_log_live \
  unresolved_unknown_outcome -- --ignored   # disposable Valkey 9.2.1 via Docker
```

- `different_batch_after_unknown_outcome_republishes_the_pending_request_first`
- `different_batch_after_unknown_outcome_confirms_committed_pending_without_rewriting_it`
- `different_batch_keeps_pending_while_server_cannot_resolve_it`
- `definitely_refused_pending_gives_its_sequence_to_the_rebuilt_request_once_proven_absent`
- `delayed_copy_of_refused_pending_that_wins_the_sequence_is_confirmed`
- `receipt_confirmed_pending_keeps_the_unacknowledged_sequence`
- `failed_publication_replays_to_remote_head_before_next_publish`
- `unresolved_unknown_outcome_is_reconciled_before_different_batch_and_server_rejects_payload_mismatch`
  (live)

Mounted check on macOS/macFUSE with Compose Valkey 9.2.1:

```bash
target/debug/studiofs-e2e run mounted-metadata-chaos-multi-client \
  --meta-backend valkey --infra compose --studiofs-bin target/debug/studiofs
```

Results on macOS/macFUSE, Docker 29.8 (2026-12-08): 13 of 13 runs passed
(`sfs1172-valkey-chaos-1` to `-13`), with no `client_ack` CAS conflict in any
client log. In run 6, `client-a` left a publication unresolved
(`reconcile_unknown_outcome: I/O error`), the exact TLS trust trigger; its next
flush published and the run converged. Before the fix the scenario failed 1 of
3 runs. That build replaced the pending request after a reconciliation read.

After review, the adapter republishes the pending request instead, and the
coordinator replays before it publishes after a failed replay. The rebuilt
binary passed 8 of 8 runs (`sfs1172-valkey-chaos-14` to `-21`, 2026-12-09),
again with no `client_ack` CAS conflict. In run 14, `client-b` hit the same
trigger and converged. No client logged `IdempotentDuplicate`, so the mounted
runs did not reach the committed-pending branch; the unit and live tests above
cover it.

The second review found two more gaps. A definitively refused pending request
kept blocking every rebuilt request. A single bounded recovery page could miss
the committed batch. The final build fixes both and passed 8 of 8 Valkey runs
(`sfs1172-valkey-chaos-22` to `-29`) and 3 of 3 PostgreSQL runs
(`sfs1172-pg-chaos-1` to `-3`) on 2026-12-09, with no `client_ack` CAS
conflict. One Valkey run hit the unresolved-reconcile trigger and converged.

The replay gate is also set when the engine opens, because the flag is not
persisted while the local journal survives a restart. With that build,
`mounted-metadata-chaos-multi-client` passed 4 of 4 on Valkey
(`sfs1172-valkey-chaos-30` to `-33`) and 2 of 2 on PostgreSQL
(`sfs1172-pg-chaos-4`, `-5`). The scenario kills and remounts a client.
`basic-multi-client-smoke` passed on both backends.

### PostgreSQL no-regression gate (macOS)

The tested source was `f7b2e430955caeefcbc7cd597111cb97d934e48f`. The baseline
was `3911558b7a9269f80633d50c272e0f733c63ff3c`. These December 5–6 runs
used clean builds on arm64 macOS 27.2.1 with macFUSE, OrbStack Compose (PostgreSQL 18, RustFS
and Toxiproxy), and an external APFS volume for the client roots and mounts.
The runner provisioned disposable services and volumes.

```bash
export GITHUB_SHA="$(git rev-parse HEAD)"
cargo build --release --locked -p studiofs -p studiofs-e2e
git worktree add --detach target/sfs1039-main-final 3911558b
(cd target/sfs1039-main-final && GITHUB_SHA="$(git rev-parse HEAD)" CARGO_TARGET_DIR=.. cargo build --release --locked -p studiofs -p studiofs-e2e)
# Save each build's binaries before reusing target/release.
# The historical bench script expects studiofs-0.2.5 (main) and studiofs-0.2.6 (candidate).
# Record versions and SHA-256 hashes for both copies before running.
runner=target/sfs1039-final/bin/studiofs-e2e
bin=target/sfs1039-final/bin/studiofs-0.2.6
export STUDIOFS_E2E_MOUNT_ROOT="$PWD/target/sfs1039-final/mounts"
mkdir -p "$STUDIOFS_E2E_MOUNT_ROOT" "$PWD/target/sfs1039-final/encrypted-mounts"
"$runner" list
STUDIOFS_E2E_COMPOSE_FILE="$PWD/target/sfs1039-stmt-compose.e2e.yml" python3 tools/test_successor/run_compat_matrix.py --run-id sfs1039-forward-final --retain always --port-range 36200-36219
python3 -B tools/test_successor/check_publication_statements.py target/e2e-runs/sfs1039-forward-final/artifacts/docker/compose.log
python3 tools/test_successor/run_compat_matrix.py --mixed-baseline-workspace --run-id sfs1039-mixed-final --retain always --port-range 36300-36319
"$runner" run --scenario basic-multi-client-smoke,mounted-client-crash-restart-recovery,mounted-crash-before-write-acceptance,mounted-crash-after-partial-write-acceptance,mounted-crash-after-full-write-acceptance,mounted-stale-remount-cold-discover-catchup-convergence,mounted-cache-scrub,mounted-scratch-durability --studiofs-bin "$bin" --infra compose --retain always --run-id sfs1039-macos-e2e-final
"$runner" run --scenario postgres-outage-multi-client-recovery,rustfs-outage-multi-client-recovery,janitor-postgres-restart-recovery,snapshot-materializer-takeover --studiofs-bin "$bin" --infra compose --retain always --run-id sfs1039-outage-final
"$runner" run --scenario snapshot-manual-recovery --studiofs-bin "$bin" --infra compose --retain always --run-id sfs1039-snapshot-final
"$runner" run --scenario mounted-macos-mmap-exec --studiofs-bin "$bin" --infra compose --retain always --run-id sfs1039-macos-smoke-final
"$runner" run --scenario janitor-live-benchmark --studiofs-bin "$bin" --infra compose --retain always --run-id sfs1039-janitor-final
STUDIOFS_E2E_MOUNT_ROOT="$PWD/target/sfs1039-final/encrypted-mounts" "$runner" run --scenario mounted-compression --studiofs-bin "$bin" --infra compose --retain always --port-range 40539-40555 --run-id sfs1039-encrypted-mount-final
```

| Gate | Result | Run ID |
|---|---|---|
| Forward compatibility matrix | 8/8. Exactly 14 statements in each comparable publication batch, two in the 0.2.4 marker group and one in the 0.2.5 marker group | `sfs1039-forward-final` |
| mixed-release published 0.2.5 ↔ workspace 0.2.7 | 4/4 | `sfs1039-mixed-final` |
| Multi-client mount, crash recovery, cold discover, cache scrub and scratch durability | 8/8 | `sfs1039-macos-e2e-final` |
| PostgreSQL and RustFS outages, janitor restart recovery and snapshot materializer takeover | 4/4 | `sfs1039-outage-final` |
| Snapshot v2 create, list, mount and recover | 1/1 | `sfs1039-snapshot-final` |
| macFUSE mapping and execution | 1/1 | `sfs1039-macos-smoke-final` |
| Janitor CLI | 1/1. Deleted all 500 orphans. Zero referenced or foreground objects missing | `sfs1039-janitor-final` |
| SFEC mount | 1/1. Authenticated four remote objects and verified cold peer reads | `sfs1039-encrypted-mount-final` |
| Final encryption checks | 50 passed across 16 focused commands with local RustFS | `sfs1039-encryption-final` |

Mounted reports are under `target/e2e-runs/<run-id>/report.json`. The focused
[final encrypted-at-rest acceptance gate commands](local-first-validation-matrix.md#final-encrypted-at-rest-acceptance-gate)
and teardown logs are under `target/sfs1039-final/encryption/`. The fixture
generator, workspace-wide sweeps, Linux FUSE and Windows WinFSP were outside
this macOS gate.

#### Performance

The release comparison used four rounds of
`tools/release/mounted_bench.py` with three pairs per round. Rounds
`b` and `d` swapped the historical binary filenames to balance run order.
Each trial created a fresh volume with the same Compose settings and destroyed
it after unmounting. All 24 trials observed activity during upload and drained
to idle. All 48 residual-handle checks passed.

The first two columns report the median of the trial percentiles in
milliseconds. Within each cell, values are p50 / p95 / p99. The Δ column uses
the median of the 12 paired percentage changes and a pointwise 95% interval
from 20,000 bootstrap resamples stratified by run order.

| Phase | Main ms | Candidate ms | Paired median Δ (95% CI) |
|---|---:|---:|---:|
| Stat | 0.0549 / 0.0622 / 0.0689 | 0.0551 / 0.0631 / 0.071 | +0.5% [-0.2, +1.1] / +1.7% [-3.2, +3.9] / +6.0% [-2.2, +8.7] |
| Small-file write | 40.6 / 149 / 216 | 40.9 / 150 / 217 | +1.9% [-1.1, +3.4] / +1.1% [-0.8, +3.2] / +0.6% [-3.9, +3.2] |
| Medium-file write | 42 / 131 / 193 | 42 / 136 / 174 | -0.4% [-7.4, +4.6] / +9.2% [+2.1, +19.3] / -16.4% [-30.7, +6.8] |
| Large-file write | 3.75e+03 / 3.75e+03 / 3.75e+03 | 3.75e+03 / 3.75e+03 / 3.75e+03 | +0.3% [-1.7, +1.6] / +0.3% [-1.7, +1.6] / +0.3% [-1.7, +1.6] |
| Read during upload | 3.59 / 12.9 / 15.7 | 3.55 / 12.9 / 15.7 | -0.4% [-2.0, +1.0] / +0.8% [-4.1, +3.1] / +0.4% [-1.1, +2.0] |
| First read | 3 / 3.68 / 4.13 | 3.01 / 3.69 / 4.18 | +0.5% [-2.0, +1.1] / +1.5% [-3.7, +2.7] / +0.3% [-7.9, +4.7] |
| Hot read | 2.96 / 3.65 / 4.06 | 3.01 / 3.66 / 3.94 | +0.8% [-1.1, +2.7] / +1.0% [-3.0, +95.9] / -0.1% [-7.9, +90.7] |
| Pseudo-random read | 3.19 / 3.77 / 4.72 | 3.31 / 3.82 / 4.62 | +0.6% [-14.7, +18.8] / +1.9% [-39.9, +8.4] / +2.2% [-44.7, +112.4] |
| Sequential medium read | 3.55 / 3.81 / 4.05 | 3.58 / 3.87 / 4.09 | +0.4% [-0.7, +0.9] / +2.2% [-1.2, +4.3] / -0.2% [-1.6, +4.4] |
| Large-file hot read | 2.91e+03 / 2.91e+03 / 2.91e+03 | 3.25e+03 / 3.25e+03 / 3.25e+03 | -2.5% [-58.2, +971.9] / -2.5% [-58.1, +982.8] / -2.5% [-58.1, +982.8] |

No mounted percentile met the significance threshold for a regression above
+5% in the one-sided paired sign tests with Holm adjustment across 30
comparisons. The strict +5% ceiling remains unverified. Medium-file write p95
had a +9.2% paired median with a 95% interval of +2.1% to +19.3% and unadjusted
p = 0.194 against the +5% threshold. Its median was +16.6% when main ran first
and −13.5% when the candidate ran first. Medium-file write p99 and
pseudo-random read p99 both had intervals spanning +5%. These data leave
material uncertainty about the tail latencies.

The admin trials measured whole CLI processes and verified restored discovery
from a fresh client root. All 16 trials passed with fresh source and restore
schemas. The p95 and p99 values are descriptive at eight
observations per build. The last column is the paired median elapsed-time
change.

| Command | Main ms (p50 / p95 / p99) | Candidate ms (p50 / p95 / p99) | Paired median Δ |
|---|---:|---:|---:|
| init | 166 / 190 / 197 | 166 / 204 / 219 | -0.5% |
| discover | 51.3 / 58.9 / 60.9 | 49.8 / 54.2 / 54.4 | -3.9% |
| dump | 85.2 / 89.3 / 90.3 | 81.2 / 87.1 / 88.1 | -1.7% |
| load | 73.4 / 76.9 / 77.9 | 71.4 / 81.5 / 82.7 | -3.0% |
| destroy | 64.2 / 69 / 69.6 | 62.9 / 65.5 / 66 | -0.9% |

Mounted reports are under `target/sfs-1146/upgrade/sfs1039-bench-{a,b,c,d}-final/`,
and admin results are under `target/sfs-1146/upgrade/sfs1039-admin-final/`.
Launchers, binary hashes, paired data, and `cleanup.log` are in
`target/sfs1039-final/`. The final inventory found zero run-owned containers,
networks, volumes, mounts, and temporary worktrees.

### Snapshot Source Replay Regressions

These focused PostgreSQL tests require `STUDIOFS_TEST_PG_DSN` with a local
PostgreSQL instance:

```powershell
cargo test -p studiofs-meta capture_is_one_transaction_and_one_durable_job -- --ignored --nocapture
cargo test -p studiofs-meta reconstructs_exact_cut_and_excludes_later_events -- --ignored --nocapture
cargo test -p studiofs-meta captured_checkpoint_bytes_survive_serving_checkpoint_replacement -- --ignored --nocapture
cargo test -p studiofs-meta many_snapshots_do_not_grow_serving_checkpoint_or_event_payloads -- --ignored --nocapture
```

### Snapshot CLI contract

Run the parser and CLI-service checks for the canonical eight-form surface:

```powershell
cargo test -p studiofs --bin studiofs cli::snapshot::tests -- --nocapture
cargo test -p studiofs --test snapshot_cli_test snapshot_cli_scopes_catalog_and_policy_to_the_named_volume -- --ignored --exact --nocapture --test-threads=1
cargo check -p studiofs -p studiofs-meta -p studiofs-vfs
```

The ignored two-volume CLI regression requires only PostgreSQL configured via
`STUDIOFS_TEST_PG_DSN` (environment or workspace `.env`). It checks named-volume
resolution, catalog/policy isolation, and rejection of foreign snapshot IDs,
without using object storage. The Ready wait and artifact/materializer checks
require configured PostgreSQL and object storage;
run those through the focused Snapshot v2 integration/E2E commands rather than
claiming them from parser-only evidence. Do not replace these commands with a
filter that reports `running 0 tests`.

### Event-log retention

Run the portable floor/SQL/configuration checks and the explicitly ignored
PostgreSQL retention regressions:

```powershell
cargo test -p studiofs-meta event_log_pruning --lib -- --nocapture
cargo test -p studiofs-meta pg_event_log_prune_deletes_complete_batches_in_bounded_transactions --lib -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-meta pg_event_log_prune_preserves_retained_snapshot_source_events --lib -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-meta pg_event_log_prune_defers_when_its_lock_is_contended --lib -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-meta pg_foreign_event_page_rejects_a_pruned_replay_gap --lib -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-meta pg_foreign_event_page_rejects_an_empty_replay_window --lib -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-meta decoded_replay_batches_reject_an_intra_page_gap --lib -- --nocapture
cargo test -p studiofs-meta replay_gap_downgrades_live_client --lib -- --nocapture
cargo test -p studiofs-meta metadata_sync_replay_gap_records_degraded_lifecycle --lib -- --nocapture
```

The PostgreSQL tests require `STUDIOFS_TEST_PG_DSN` with a local
PostgreSQL instance. They verify bounded complete-batch deletion, persisted
floor/counter progress, retention of event rows required by a retained Snapshot
v2 source, non-blocking janitor contention, and replay-gap rejection,
including gaps between batches in one decoded page.

### Secret Redaction and Error Category Regressions

Run these focused checks when changing persisted-config diagnostics, PostgreSQL
startup timeout classification, or metadata error mappings:

```powershell
cargo test -p studiofs-meta studio_pg_dsns_debug_omits_credentials_and_full_dsns -- --nocapture
cargo test -p studiofs-meta invalid_dsn_errors_omit_the_original_dsn -- --nocapture
cargo test -p studiofs-meta credential_bearing_format_debug_omits_all_secret_values -- --nocapture
cargo test -p studiofs-meta postgres_startup_reachability_classification_keeps_timeout_typed -- --nocapture
cargo test -p studiofs-meta transport_unavailability_excludes_reachable_session_mismatch -- --nocapture
cargo test -p studiofs-vfs classify_vfs_error_preserves_repair_category -- --nocapture
cargo test -p studiofs-vfs classify_vfs_error_preserves_remote_unavailable_category -- --nocapture
cargo test -p studiofs-vfs classify_vfs_error_preserves_timeout_category -- --nocapture
cargo test -p studiofs-bridge explicit_metadata_categories_map_to_distinct_errno_codes -- --nocapture
```

### Disk-full Error Regressions

These tests simulate local capacity exhaustion and native disk-full error codes
without filling a real disk. They also check retained I/O sources and unchanged
memory-pressure/generic error mappings. Object/fetch categories retain their
precedence over nested disk-full causes; writer failures keep their operation
labels. The separate transient retry regression verifies wrapped generic I/O
failures and sticky-source cleanup. Disk-full regressions also cover shutdown
owner/waiter replay, last-handle writer-state retention, and a strict `fsync`
retry that reports exhaustion until capacity is freed, then persists the
original bytes and clears the sticky error:

```powershell
cargo test -p studiofs-vfs --lib storage_full -- --nocapture
cargo test -p studiofs-vfs --lib writer_stack_retries_transient_materialization_failure -- --nocapture
cargo test -p studiofs-vfs --lib writer_stack_prepare_finish_can_retry_after_reservation_failure -- --nocapture
cargo test -p studiofs-vfs --lib shutdown_replay -- --nocapture
cargo test -p studiofs-winfsp --lib storage_full -- --nocapture
```

On Linux or macOS, also run the POSIX adapter checks:

```sh
cargo test -p studiofs-bridge --lib posix::tests:: -- --nocapture
```

Windows cannot execute the POSIX module guarded by `cfg(unix)`. These focused
tests do not establish live mounted disk-full acceptance.

### Packed Random-Write Payloads

Finished writer fragments share block-sized payload objects across an inode's
chunks. Each overlay slice retains its own file range, object offset and write
sequence. Upload lengths describe physical payload bytes, including unreferenced
tails. Stale-epoch reattachment receives only a gapless file mapping with one
origin and maps exactly those referenced bytes; scattered references, as in a
packed object or a gapped spill batch, refuse it. Replay and truncate rebuild the
same geometry; the last surviving segment retains the shared object's upload pin
and only its removal schedules pending deletion. Scattered dirty writer state
older than the 1.2 s idle window drains through the existing background worker
even while writes continue; an appender's single growing slice waits for idle.

Focused checks (no remote services):

```sh
cargo test -p studiofs-vfs --lib -- packed_ writer_stack_retries_transient_materialization_failure vfs_upload_meta_reattaches buffered_write_spill_batches deferred_sparse_tail_rebases writer_stack_aged --nocapture
cargo test -p studiofs-cache --lib -- upload_queue:: cached_store::tests::upload_transition_ submit_uploads_batch --nocapture
cargo test -p studiofs-e2e --lib random_write_packing -- --nocapture
```

For live Linux acceptance, rebuild the product and use the registered runner:

```sh
cargo build -p studiofs -p studiofs-e2e
target/debug/studiofs-e2e run mounted-random-write-packing --studiofs-bin target/debug/studiofs --run-id random-packing --retain always --timeout 180s
```

The scenario performs 15 seconds of random 4 KiB writes over a 256 MiB file and
samples the upload queue every 100 ms. It fails unless a sample during the 15 s
of writes, or the snapshot taken after the last write and before fsync, shows
upload progress: an active upload with a pending backlog, or a
rise in the monotonic `upload_queue.completed` counter over its pre-write value
(a fast object store can finish every upload between samples). It also requires
that fsync completes within 60 s (the spanned metadata commit time stays in the
summary as a diagnostic), readback matches, physical payload objects stay within `vfs_write.accepted_bytes` divided by pack size plus partial
drains, accepted bytes cover every requested write, and the live runtime stats
text stays within half of its 64 KiB reported size. Accepted bytes can exceed the
requested bytes: on a 16 KiB-page Mac the created handle uses UBC, so each 4 KiB
write reaches the VFS as a 16 KiB page write.
`random-write-packing.json` retains these values, the upload samples and public
runtime snapshots before/after fsync. Unit tests alone do not establish mounted
latency acceptance.

### macOS Page-Ins for Unpublished Local State

A `direct_io` open makes macFUSE fail later page-ins on the vnode, which surfaces as
`SIGBUS` on `mmap` access or `exec`. `mounted-macos-mmap-exec` maps a just-closed
file, writes through a mapping of a created handle, and executes a just-copied
binary twice; each mapping runs in a forked child, and `macos-mmap-exec.json` records
how each step ended. Mapping a file reopened for write remains a known limitation
(`docs/platform-bridges.md`), so the scenario does not cover it. It needs macOS;
elsewhere the runner records a `platform` / `skipped` event and reports the
scenario as `skipped` with the reason in `error`. The skip runs no scenario
hooks and allows the run to succeed. The Linux full E2E target leaves this
scenario out. Platform-specific scenarios declare their requirement through
`Scenario::unsupported_platform`.

```sh
cargo build -p studiofs -p studiofs-e2e
target/debug/studiofs-e2e run mounted-macos-mmap-exec --studiofs-bin target/debug/studiofs --run-id macos-mmap-exec --retain always --timeout 300s
```

### Truncate, Attribute Updates and Payload Lifetime

A size change advances the inode's content epoch while an upload for the old
epoch may be in flight. The upload worker reads the attr and scans the overlay in
separate transactions, so before deleting a stale upload's local payload it asks
whether any overlay slice still references the object, independent of epoch. A
referenced payload is requeued at the current epoch instead of being deleted.

```sh
cargo test -p studiofs-vfs --lib process_upload_keeps_overlay_payload_when_epoch_advances_during_stale_checks -- --nocapture
```

A truncate tombstone drops the slices it covers, and a failed size change
restores them. Stale-upload cancellation therefore rechecks the reference and
removes the payload while holding the inode's upload session, which excludes the
truncate's flush session from tombstone through rollback:

```sh
cargo test -p studiofs-vfs --lib process_upload_rechecks_stale_payload_reference_under_inode_gate -- --nocapture
```

Upload reattachment holds the inode's upload session through its local metadata
read and write, including when the async caller is cancelled. A concurrent size
change therefore cannot be overwritten by a reattachment prepared from an older
slice graph. Truncate also clips persisted pending slices even when no mutable
payload buffer remains:

```sh
cargo test -p studiofs-vfs --lib reattach_waits_for_file_session_and_observes_truncate_tombstone -- --nocapture
cargo test -p studiofs-vfs --lib trim_local_payload_staging -- --nocapture
cargo test -p studiofs-vfs --lib deferred_budget_sweep_respects_other_inode_flush_gate -- --nocapture
cargo test -p studiofs-vfs --lib inline_budget_drain_waits_for_busy_inode_without_holding_writer_gate -- --nocapture
cargo test -p studiofs-vfs --lib writer_stack_global_dirty_cap_drains_older_inodes_after_limit_drop -- --nocapture
cargo test -p studiofs-vfs --lib file_session_cleanup_retires_unexecuted_and_cancelled_operations -- --nocapture
```

Pressure-triggered inline materialization retains the writing inode's session.
Cross-inode budget sweeps acquire each candidate's materialization permit without
waiting, so they skip an inode held by truncate and avoid nested inode waits.
If an inline opportunistic write still exceeds the dirty budget, it releases its
own write session before waiting for candidate materialization permits, keeping
the existing backpressure behavior without nested inode waits.

Truncate masks the suffix of every stored base/overlay chunk, including fragments
past the old visible EOF, before deleting removed payloads. Chunk enumeration
visits stored rows rather than scanning sparse logical holes. The regression
also checks that a failed size change restores those hidden fragments:

```sh
cargo test -p studiofs-meta --lib test_regular_file_chunk_ids_include_sparse_base_overlay_and_tombstones -- --nocapture
cargo test -p studiofs-vfs --lib truncate_masks_packed_fragments_beyond_old_eof_before_deleting_payload -- --nocapture
```

Attribute-only setattr holds the inode's write session through reading the
current attributes and committing or enqueueing its update. This preserves a
concurrent writer's size, including after its dirty attribute has been flushed.
Size requests compare the current size under the write session, so an apparent
no-op cannot miss a concurrent extension that actually requires truncation. A
request that still matches the current size takes the attribute-only path without
a strict flush or ctime update.

```sh
cargo test -p studiofs-vfs --lib setattr -- --nocapture
```

Before the mounted truncate handling gate, rebuild the executable with
`cargo build --release -p studiofs --bin studiofs`. Run the `small` profile in
`tools/posix-conformance/run-fsx.sh` ten consecutive times on a kernel-policy
mount, retaining separate output directories and the mount log. Every fsx summary
must contain `rc=0`; the runner logs failures without propagating their exit code.
The mount log must contain no retained-overlay relink or missing-payload warnings.

The opt-in fsx-shaped stress test drives random writes, truncates, flushes and
reads through a started VFS with the real upload worker and compares every read
with a reference buffer. It is timing-dependent and does not replace the mounted
fsx gate:

```sh
STUDIOFS_FSX_STRESS_SEED=11 cargo test -p studiofs-vfs --lib vfs::tests::fsx_like_write_truncate_stress_keeps_overlay_payloads -- --ignored --exact --nocapture
```

### Open inodes and local attributes during replay

These local metadata tests check open handles after a self-acknowledgement
or a child purge rebuilds the overlay. They also verify that a foreign rename
updates the parent of an open or locally edited directory while preserving its
local UID. A competing local directory rename keeps its sole binding and parent
through self-acknowledgement, including a rename within the original parent.
This also covers a published rename waiting for replay and a peer renaming
from a stale source path while a local UID change remains pending.
Replay also updates the link count of a clean hard-linked target. A pending chmod
alone cannot keep a displaced, closed directory alive. The replay-page checks
also cover a later self-acknowledgement, including removal of stale names while
an open handle still pins the displaced inode.

```sh
cargo test -p studiofs-meta --lib -- replay_preserves_open_inode_after_ foreign_rename_preserves_ replay_rename_page_
```

### Self-Publish Replay Preserves the Local Graph

The metadata regressions cover truncate tombstones, an older complete publish,
a later append in the same epoch, and a same-epoch/same-size local rewrite:
`stale_self_publish_does_not_fill_truncate_tombstone`,
`stale_complete_self_publish_does_not_rewind_newer_local_base`,
`stale_same_epoch_self_publish_does_not_rewind_later_append`,
`older_self_publish_preserves_later_local_same_epoch_same_size_graph`,
`superseded_self_publish_keeps_serving_attr_while_later_publish_is_unreplayed`,
`self_publish_without_journal_boundary_preserves_later_local_graph`,
`self_publish_without_journal_boundary_still_applies_its_own_graph`,
`self_publish_does_not_fill_chunk_removed_by_later_truncate`, and
`self_publish_does_not_fill_chunk_removed_by_later_truncate_to_zero`.
Run them with the foreign-ordering checks in the same module:

```sh
cargo test -p studiofs-meta --lib remote_apply
```

Mounted acceptance additionally requires all six parallel generic/127 fsx legs
with `STUDIOFS_FUSE_DIRECT_IO_MMAP=1`, adaptive policy, and
`-q -l 262144 -o 65536 -S 191110531 -N 100000`. Retain separate leg logs;
every leg must finish successfully. Compare buffered and direct reads, then
verify file contents after a clean remount. A timed-out leg is not a pass.
Interrupted-startup/redb-repair corruption is tracked separately as startup repair.

### Redb Repair Preserves Pending File Contents

A SIGKILL during startup followed by redb repair could change a pending file.
Reconciliation read only the serving inode table during repair catch-up, so an
inode served from base looked deleted and lost its recovery row. Own events from
before the repair also left serving at the checkpoint and merged sparse graphs
into the older base.

```powershell
cargo test -p studiofs-meta --lib reconcile_keeps_recovery_row -- --nocapture
cargo test -p studiofs-meta --lib redb_repair_restores_pending_overlay_over_ready_baseline
cargo test -p studiofs-meta --lib -- --ignored redb_repair --test-threads=1 --nocapture
```

The ignored tests need `STUDIOFS_TEST_PG_DSN`. They do not prove mounted bytes.
The mounted evidence is short fsx legs with a SIGKILL during startup or shortly
after it, compared before and after repair through buffered and O_DIRECT reads.

### Linux FUSE Small I/O Regressions

Linux registered no `readdirplus` callback, so `ls -l` and `find` sent one
`LOOKUP` per directory entry, and every write-capable 4 KiB write was copied
and handed to the Tokio runtime even though the kernel waits for the reply.
These tests pin the `readdirplus` entries and their lookup references, the
names-only fallback after a namespace change, and the inline small-write path:

```sh
cargo test -p studiofs-linux-fuse --lib readdirplus -- --nocapture
cargo test -p studiofs-linux-fuse --lib small_async_writes_run_inline_and_large_writes_keep_the_runtime_hand_off -- --nocapture
cargo test -p studiofs-linux-fuse --lib mounted_stat_after_readdir_needs_no_lookup -- --ignored --nocapture
```

The mounted test needs `/dev/fuse` and `fusermount3`; it uses the VFS contract
fixture, not a PostgreSQL/S3 mount. On that fixture (WSL2, release build),
`scandir` plus `lstat` over 2,000 entries fell from 42-73 to 6-12 µs per entry,
and single-job fio `psync` 4 KiB sequential writes rose from 12-15k to
19-21k IOPS (four jobs: 11k to 22-24k). Kernel page-cache reads of locally
dirty or newly changed files are unchanged by this work; dirty-read policy covers them.

### Writes After a Strict Flush Use the Current Epoch

After a strict flush clears the dirty attr, a pending-slice commit can rebase
local metadata to a newer epoch without refreshing the handle snapshot or the
pending incarnation. A deferred write that took its base from either one
landed on the older epoch, and the next commit clipped it to the metadata EOF,
so the size change was lost. The test sets up that state and checks the size
and bytes after `fsync`:

```sh
cargo test -p studiofs-vfs --lib deferred_write_after_epoch_rebase_ignores_stale_handle_attr -- --nocapture
```

On a PostgreSQL/S3 mount with `STUDIOFS_FUSE_DIRECT_IO_MMAP=1` (WSL2 6.6,
libfuse 3.14.0), fsx `small -R` passed 3 of 3 runs after this change, against
2 to 3 failures in 4 runs before it. fsx `small` with mmap still failed 2 of 10
runs until the writeback ordering fix described below.

### Stale Uploads Already in the Current Overlay Keep the Epoch

An upload that completes after later size changes still names its older
content epoch. When its object already backed the current overlay, the upload
reattach rewrote the same slices at the next epoch, ahead of the dirty attr,
the pending incarnation, and the open handles. The next commit then clipped an
accepted extension to the old EOF, which fsx reported as a size error or as
zeros after a later truncate-up. The reattach now records such an upload at the
current epoch without rewriting it. The test drives the reattach port between
two size changes and a pending extension, then checks the epoch, size, and
bytes after `fsync`:

```sh
cargo test -p studiofs-vfs --lib stale_upload_already_in_current_overlay_keeps_epoch_and_pending_extension -- --nocapture
```

On a PostgreSQL/S3 mount with the adaptive policy and
`STUDIOFS_FUSE_DIRECT_IO_MMAP=1` (WSL2 6.6, libfuse 3.14.0, release build),
fsx `small` (`-l 65536 -o 4096 -N 100000 -S 906003`) with mmap passed 10 of 10
runs and its `-R` variant 3 of 3, with no payload warnings in the mount log.

### Shared Writable mmap Under the Adaptive Policy

Adaptive and `direct` open write-capable handles with `direct_io`. By default,
shared `mmap(MAP_SHARED)` on these handles is refused with `ENODEV`. Set
`STUDIOFS_FUSE_DIRECT_IO_MMAP=1` to opt in to negotiating
`FUSE_DIRECT_IO_ALLOW_MMAP` (native with libfuse 3.17+, via an INIT reply patch
with libfuse 3.13-3.16). The size-loss failures this opt-in exposed under the
adaptive policy are fixed by the EOF and writeback fixes above. The unit tests pin that the 3.13-3.16
INIT reply patch only modifies a successful reply whose request offered the
flag. The mounted test maps a file shared-writable under `adaptive`, then
checks the bytes after `msync` and reopen, and after a write through a mapping
that outlived `close()`:

```sh
cargo test -p studiofs-linux-fuse --lib init_reply_patch -- --nocapture
STUDIOFS_FUSE_DIRECT_IO_MMAP=1 cargo test -p studiofs-linux-fuse --lib mounted_shared_writable_mmap_round_trips_under_adaptive_policy -- --ignored --nocapture
```

The mounted test uses the VFS contract fixture and needs `/dev/fuse` and
`fusermount3`. Its mmap client re-executes the test binary in a child process
while the parent serves FUSE and retains the unmount guard. Separate address
spaces avoid the in-process `mmap_lock` deadlock observed during mapping. The same
client and failure propagation can be checked on a local filesystem without FUSE:

```sh
cargo test -p studiofs-linux-fuse --lib shared_writable_mmap_client_runs_in_child_process
```

The mmap behavior became opt-in because on a PostgreSQL/S3 mount
with the adaptive policy (WSL2 6.6, libfuse 3.14.0, release build), `default`
passed 2 of 2 runs, and `large`, `nommap`, and `large-nommap` passed, but
`small` failed 1 of 2 full runs and 1 of 5 replays with a durable size error
after a `MAPWRITE`.
Its `-R` variant failed 1 of 2 runs; `-W` and `-R -W` passed 2 of 2 each.
The `kernel` policy passed `small` 2 of 2. That size loss was fixed by
[EOF clipping](https://linear.app/valandreev/issue/SFS-921) and
[writeback ordering](https://linear.app/valandreev/issue/SFS-922); the flag stays opt-in
until broader mounted validation.

### POSIX ACL Xattrs Rejected on Linux FUSE

POSIX ACLs are not offered, so the Linux bridge returns `EOPNOTSUPP` for
`system.posix_acl_access` and `system.posix_acl_default` on get, size and set,
and filters them from `listxattr` (including values stored before the boundary
existed). Remove deletes such a stored value so it can be cleaned up and returns
`EOPNOTSUPP` when none exists; read-only sessions return `EROFS` first. The unit
test drives `SessionState` directly; the mounted scenario sends a valid ACL blob
through the kernel (`setxattr`/`getxattr`/`removexattr`/`listxattr`) and records
each errno in `posix-acl-xattr.json`. With the boundary disabled the same run
reports `set_access_file: ok`, so it exercises the kernel forwarding path:

```sh
cargo test -p studiofs-linux-fuse --lib posix_acl_xattrs_are_rejected_not_silently_stored
cargo build -p studiofs -p studiofs-e2e
target/debug/studiofs-e2e run mounted-posix-acl-xattr-rejection --studiofs-bin target/debug/studiofs --run-id acl-rejection --retain always --timeout 300s
```

### Xattr Changes Against Pending Deferred Creates

`setxattr` and `removexattr` settle a pending deferred create before they touch
the inode row, so they no longer report `ENOENT` on a just-created file, and
report a failed create as that failure. They run in a `Write` file session, so a
flush cannot overwrite the new ctime, and a dirty attribute carries the same
ctime as the inode row. Mounted xfstests generic/037,
/093, /097, /337, /377, /403, /486, /611, /618, and /728 are a separate gate:

```sh
cargo test -p studiofs-vfs --lib xattr_
```

### Directory Removal Against Pending Deferred Creates

`rmdir` and a rename replacing a directory report `ENOTEMPTY` while an
acknowledged child create is pending, without waiting for it to commit. A trash
rename waits for those creates so it deletes the whole tree. A create whose
parent is already gone loses only the creates under that parent and their
dependents, and the mount stays healthy. Mounted xfstests generic/013 is a
separate gate:

```sh
cargo test -p studiofs-vfs --lib rmdir_reports_not_empty_for_pending_deferred_child
cargo test -p studiofs-vfs --lib rename_over_dir_reports_not_empty_for_pending_deferred_child
cargo test -p studiofs-vfs --lib trash_rename_deletes_pending_deferred_child_of_source_tree
cargo test -p studiofs-vfs --lib deferred_create_after_vfs_rmdir_reports_missing_parent
cargo test -p studiofs-vfs --lib deferred_create_under_removed_parent_abandons_only_that_create
```

### Setuid/Setgid Cleared on Direct Writes and O_TRUNC

The unit tests cover the conditional setgid rule, empty writes, a uid 0 caller,
and `open(O_TRUNC)`. The mounted tests run `truncate`, `ftruncate`,
`open(O_TRUNC)`, and the four generic/355 4 KiB `O_DIRECT` mode variants as an
unprivileged owner under `adaptive` and `kernel`; run them as a non-root user:

```sh
cargo test -p studiofs-linux-fuse --lib killed_privilege_mode_matches_linux_setgid_rule
cargo test -p studiofs-linux-fuse --lib direct_write_and_o_trunc_open_kill_privileges_except_for_root
cargo test -p studiofs-linux-fuse --lib mounted_owner_truncate_and_write_clear_privilege_bits -- --ignored
```

### File Capabilities Cleared on Data Writes

The kernel runs `file_remove_privs` only for writes on handles it opened
without `direct_io`; StudioFS clears `security.capability` itself on
`direct_io` handles. The unit test covers empty writes, invalid offsets,
read-only handles, an absent capability, delayed writeback, kernel-buffered
handles, and preservation of other xattrs. The mounted test runs under
`adaptive` (writers use `direct_io`, so it proves the server-side clear) and
under `kernel` (the kernel clears the capability itself):

```sh
cargo test -p studiofs-linux-fuse --lib append_clears_capability_and_preserves_other_xattrs -- --nocapture
cargo test -p studiofs-linux-fuse --lib mounted_regular_file_io -- --ignored --nocapture
```

The mounted tests use the VFS contract fixture and need `/dev/fuse` and
`fusermount3`.

### Linux Page-Cache Reads After Local Writes

Read-only opens of locally dirty files used direct I/O, so every 4 KiB
`read()` after a local write was one FUSE request. They now use the page cache
with `keep_cache=false`; first or changed generations stay direct. The race
analysis is in the ADR 0011 amendment. These tests pin the decision table, the
direct reader beside an open writer, and, on a mount, kernel readahead plus the
open-time purge seen by a handle that stays open across a rewrite:

```sh
cargo test -p studiofs-linux-fuse --lib cache_policy -- --nocapture
cargo test -p studiofs-linux-fuse --lib adaptive_local_dirty_reader_stays_direct_with_active_writer_and_caches_after_release -- --nocapture
cargo test -p studiofs-linux-fuse --lib mounted_local_dirty_reads_use_kernel_readahead_and_purge_on_reopen -- --ignored --nocapture
```

The mounted test uses the VFS contract fixture and needs `/dev/fuse` and
`fusermount3`. On that fixture (WSL2 6.6, release build), single-job fio
`psync` 4 KiB sequential reads right after a 256 MiB local write rose from
29-31k to 360-420k IOPS. The PostgreSQL/S3 mounted coherence scenarios are
the release gate for this change.

### Random-Write fsync and Upload Pipeline Regressions

After random 4 KiB overwrites, `fsync` materialized every superseded write as
its own payload object, the PostgreSQL pending-state tracker re-decoded the
whole unpublished event window on every mutation, upload completion batches
were split into one transaction per object, and upload statistics walked every
pending operation. These tests pin the writer-stack supersede, the
constant-cost hidden-window extension, the forwarded and coalesced overlay
batches, and the copy-free pending-upload summary:

```sh
cargo test -p studiofs-vfs --lib writer_stack_drops_fully_superseded_slices_before_materializing -- --nocapture
cargo test -p studiofs-meta --lib hidden_pending_window_grows_without_reprojecting_unpublished_overlay_history -- --nocapture
cargo test -p studiofs-meta --lib poisoned_hidden_window_cache_falls_back_without_failing_the_mutation -- --nocapture
cargo test -p studiofs-vfs --lib runtime_meta_handle_forwards_batched_overlay_upload_marks -- --nocapture
cargo test -p studiofs-vfs --lib process_upload_marks_fragmented_overlay_object_uploaded_before_local_cleanup -- --nocapture
cargo test -p studiofs-meta --lib overlay_objects_if_match_answers_a_batch_across_chunks_in_input_order -- --nocapture
cargo test -p studiofs-cache --lib pending_summary_aggregates_without_copying_operations -- --nocapture
```

These focused tests do not establish mounted acceptance. The mounted check is
`fio --rw=randwrite --bs=4k --size=256M --runtime=15 --time_based` on a Linux
mount without the tray, followed by `fsync` of the file and the upload pipeline
log line.

### Tray Health Polling Without Lifecycle Scans

Health polling must not enter the full ZeroIO collection path. The live-source
regression uses existing upload-queue snapshot counters to detect that path,
including a computed-but-discarded result, and checks that explicit runtime
snapshots retain inode details. Cache tests show storage stats and pending
upload summaries read incrementally maintained totals instead of probing the
cache index per pinned object or walking the queue. Tray tests cover idle backoff and conservative
synchronization status, including stale and legacy telemetry:

```sh
cargo test -p studiofs --bin studiofs diagnostics:: -- --nocapture
cargo test -p studiofs --bin studiofs tray:: -- --nocapture
cargo test -p studiofs-cache --lib -- storage_stats_track_pinned_bytes_without_index_lookups local_runtime_pins pending_summary
STUDIOFS_CLIENT_ROOT="$PWD/target/stats-client-root" cargo test -p studiofs --bin studiofs prepared_mount_launch_publishes_live_diagnostics_and_supports_attach -- --nocapture
```

These focused checks do not establish mounted performance acceptance. Rebuild
the product binary and use the registered `studiofs-e2e` scenario runner on a
host with FUSE, storage services, and a GUI tray session. Retain the mounted
write profile under `target/`; tray Health polling must no longer appear beneath
`StudioVfs::zeroio_runtime_snapshot` in the profile.

### Pending replication ranges

Run `cargo test -p studiofs-meta --lib delayed_visible_prefix_` locally.
Both tests record a later range before an earlier visible mutation. The
claimed flush must include the entire range and its projected operation
count whether the later mutation is visible to peers or local only.

### PostgreSQL Replication Flush Cost per Namespace Operation

The `pg-meta-poll` flush and self-acknowledgement path used to cost more CPU
per local rename than the rename itself, inside the redb writer transaction.
These tests pin the removed per-event work: intent derivation under suppressed
invalidations, per-rename reductions of the local journal, serving replay on
flush-only restores, and case-insensitive directory scans on exact-key misses:

```sh
cargo test -p studiofs-meta --lib suppressed_replica_base_mirror_skips_invalidation_derivation_reads -- --nocapture
cargo test -p studiofs-meta --lib serving_rename_reconcile_reduces_local_journal_once_per_replay_pass -- --nocapture
cargo test -p studiofs-meta --lib flush_path_pending_restore_recomputes_counters_without_serving_replay -- --nocapture
cargo test -p studiofs-meta --lib self_rename_mirror_reconcile_uses_exact_dentry_keys -- --nocapture
cargo test -p studiofs-meta --lib pending_rename_replay_reduces_alias_journal_once_and_uses_exact_keys -- --nocapture
cargo test -p studiofs-meta --lib serving_dentry_overlay_check_uses_exact_merged_keys -- --nocapture
```

These focused tests do not establish mounted acceptance. The mounted check is
a create/rename/unlink microbenchmark on a Linux mount with 1 and 8 processes
that attributes `pg-meta-poll` CPU per operation until the thread goes idle;
that CPU must stay below the operation's own foreground cost.

### Foreground Waits on Background Lingers

`open(O_CREAT|O_TRUNC)` and size changes right after a write used to wait out
background batching lingers: the deferred namespace batch linger (about 10 ms)
and the deferred materialization linger (1.2 s). Barriers must cut both short:

```sh
cargo test -p studiofs-vfs --lib deferred_namespace_barrier_drain_commits_without_batch_linger -- --nocapture
cargo test -p studiofs-vfs --lib deferred_namespace_barrier_cuts_background_batch_linger_short -- --nocapture
cargo test -p studiofs-vfs --lib truncate_after_deferred_write_interrupts_materialization_linger -- --nocapture
cargo test -p studiofs-vfs --lib handle_growth_after_deferred_write_interrupts_materialization_linger -- --nocapture
```

These tests do not establish mounted acceptance. The mounted measurement is
[`tools/perf/linux-metadata-profile.sh`](../tools/perf/linux-metadata-profile.sh);
see [the report](perf/sfs-905-linux-metadata-profile.md).

### Case-Insensitive Lookup Misses in Large Directories

A rename looks up its not-yet-existing target name twice (FUSE `lookup` and
`rename_atomic`). That miss used to scan every serving and base entry of the
parent. The case-folded dentry indexes must keep it to the folded candidates,
and opening an older database must rebuild them:

```sh
cargo test -p studiofs-meta --lib rename_in_large_directory_visits_no_unrelated_dentry_rows -- --nocapture
cargo test -p studiofs-meta --lib case_insensitive_lookup_visits_only_folded_candidates_in_large_directory -- --nocapture
cargo test -p studiofs-meta --lib single_table_case_insensitive_lookup_visits_only_folded_candidates -- --nocapture
cargo test -p studiofs-meta --lib read_only_artifact_without_folded_indexes_keeps_case_insensitive_lookup -- --nocapture
cargo test -p studiofs-meta --lib folded_dentry_names_match_case_insensitive_name_equality -- --nocapture
cargo test -p studiofs-meta --lib without_studiofs_format_migration -- --nocapture
```

These tests do not establish mounted acceptance: rename latency at 8,000 extra
entries must stay within about 20% of the empty-directory case on a Linux mount.

### Exact Base Dentry Reconciliation

Exact event keys must not trigger a case-insensitive directory scan while
reconciling base dentries into serving. This regression checks present and
missing keys, a differently cased base sibling, and a protected local binding:

```sh
cargo test -p studiofs-meta --lib serving_dentry_reconcile_uses_exact_base_keys_without_directory_scans -- --nocapture
```

Replica rename prior keys come from the exact base by-inode index. A stale
index key must not resolve to a differently cased base dentry and turn a single
prior binding into a preserved duplicate:

```sh
cargo test -p studiofs-meta --lib base_rename_prior_keys_use_exact_lookup_for_stale_index_entries -- --nocapture
```

This does not prove rename throughput scaling. Mounted acceptance still needs
1-process versus 8-process measurements in separate directories, including
writer-lock wait, self-ack writer hold time, and `pg-meta-poll` CPU per rename.
The existing metadata `begin_write` timing starts after the engine writer mutex
is acquired and therefore excludes its wait time.

### Synchronous Namespace Operations on the Mount Runtime

Platform dispatcher threads (libfuse, macFUSE, WinFSP) call `rename`,
`unlink`, `rmdir`, and `link` outside any Tokio context. These calls used to
build and drop a temporary multi-thread runtime per operation, which cost about
1.5 ms each and cancelled any task the operation spawned. `start()` now records
the mount runtime and synchronous entry points block on it:

```sh
cargo test -p studiofs-vfs --lib sync_namespace_ops_from_foreign_thread_run_on_mount_runtime -- --nocapture
```

This focused test does not establish mounted acceptance. The mounted check is
a per-op `rename`/`unlink` latency microbenchmark on a Linux mount, compared
with the audit baseline of about 1.5 ms per unlink and 4.2 ms per rename.

### Linux FUSE Exit Signals Off the Loop Thread

libfuse's exit handler only sets the session's exited flag. The multi-thread
loop sees it when the signal interrupts its own `sem_wait()`, and libfuse
workers block exit signals. When the tray still ran on the main thread of a mount, that
thread received a terminal Ctrl+C, so the loop never woke. The C shim
now wraps libfuse's SIGHUP/SIGINT/SIGTERM handler and re-sends the signal to the
loop thread:

```sh
cargo test -p studiofs-linux-fuse --lib exit_signal_on_another_thread_wakes_the_session_loop_thread -- --nocapture
```

This focused test does not establish mounted acceptance. The mounted check is
Ctrl+C (or `kill -INT <pid>`) on `studiofs mount` on Linux,
which must log `VFS shutdown: complete` and unmount.

### Linux Runtime Stats Surface

The Linux FUSE bridge used to send reads of `.studiofs-runtime-stats` to the
VFS data path, which returned `ENOENT`. Open now captures one stats snapshot
per handle, reads serve slices of it until EOF, and release drops it. Write or
truncating opens fail with `EACCES`:

```sh
cargo test -p studiofs-linux-fuse --lib runtime_stats_open_serves_captured_snapshot_until_release -- --nocapture
```

This focused test does not establish mounted acceptance. The mounted check is
`studiofs perf <mount> --json --count 1` on a Linux mount, which must succeed.

### VFS idle and permit waiters

The last foreground I/O permit must wake both idle waiters. The AIMD test
releases two permits after both admission checks fail, before either waiter
first polls its notification. Both must proceed without a third release.
Prefetch tests check zero wait, a fixed deadline, and a foreground request
queued behind prefetch. One release must wake the reader when only its
reserved slot is available.

```sh
cargo test -p studiofs-vfs --lib -- last_foreground_permit_wakes_all_idle_waiters two_neutral_releases_admit_both_waiting_acquires prefetch_permit_respects_zero_wait_and_original_deadline one_release_wakes_foreground_behind_reserved_prefetch
```

### Fragmented Overlay Mutation Regressions

Random small writes used to leave one overlay record per write, so the
per-inode overlay mutation outgrew the 4 MiB shared queue budget and every
drain and `fsync` failed. These tests cover superseding fully overwritten
records without orphaning their payload objects, admitting an oversized
mutation alone instead of rejecting it, the waiter's cancellation accounting,
and the indexed redb-engine checks that replaced per-chunk pairwise scans:

```sh
cargo test -p studiofs-vfs --lib build_overlay_slice_records_supersedes_fully_overwritten_slices -- --nocapture
cargo test -p studiofs-vfs --lib oversized_overlay -- --nocapture
cargo test -p studiofs-meta --lib overlay_index_tests -- --nocapture
```

These focused tests do not establish mounted acceptance. The mounted check
is `fio --rw=randwrite --bs=4k --size=256M --runtime=15 --time_based` on a
Linux mount followed by `fsync` of the file, which must succeed.

### Batch writes under cache pressure

Run `cargo test -p studiofs-cache --lib batch_budget_` with local storage only.
An oversized writer batch must fail without evicting cached data or waiting
for uploads. A batch that can fit after an upload completes must account for
all pending blocks on retry. The mixed batch test checks that eviction and
skipped downloads preserve the same accounting. With 16 protected bytes in a
32-byte cache, a 16-byte download preceding a 16-byte writer must be skipped
without waiting for uploads.

The overlap tests hold a publication gate after admission and submit a second
24-byte batch on different gates. With a 32-byte budget, the second writer must
report 8 bytes free while the first single put or batch is still in flight.
Other tests cover refreshing a batch snapshot after another put commits and
reusing reservations after failed single and batch index writes.

### Upload Queue Pin Ownership

These focused tests use the real local payload backend without S3 or PostgreSQL.
They check ignored and updated submissions, repeated batch object IDs, closed
worker channels, retry/rebase failures, and independent reader pins. The last upload
owner releases its pin exactly once; uploaded payloads then become evictable.
Bounded synchronization checks keep logical/backend pin transitions and queue
dispatch rollback serialized.
Writer-byte regressions cover ignored/updated submissions and both staging
paths with a closed worker channel. A bounded accounting hook overlaps staged
submission with completion/cancellation while checking the ownership lock scope.
Additional boundaries cover pin-before-stats protection, pin/unpin waits outside
accounting, known/legacy completion lengths, and batch submission overlapping
terminal cleanup while preserving submission counts and queue-depth peaks.
Zero-byte staged accounting is distinguished from an absent contribution, so
completion does not query backend stats for a known zero-length upload.
Accepted rebases refresh staged-byte attribution, including zero lengths; stale
and closed-channel rebases preserve it. Restaging replaces the byte counter in
one atomic update while retaining other objects' contributions.

```powershell
cargo test -p studiofs-cache --lib upload_transition_ -- --nocapture
cargo test -p studiofs-cache --lib upload_queue::tests -- --nocapture
cargo test -p studiofs-vfs --lib upload_disk_reread_falls_back_without_stage_link_after_foreground_idle -- --nocapture
cargo check -p studiofs-cache -p studiofs-vfs
cargo clippy -p studiofs-cache -p studiofs-vfs --all-targets -- -D warnings
```

This gate does not establish live mounted or remote-service acceptance.

### Single-put Crash Recovery

The cache regression stops the real single-put path after payload file commit
and before index commit, then reopens the backend in default Lightweight mode.
It checks three crash/restart cycles in both Durable and Fast modes, removes
the incomplete puts, and preserves indexed files and pending uploads. The
startup intent regression also preserves pending/in-flight upload-stage links.
Interrupted intent-marker creation is covered by temporary-marker cleanup.
These checks need no services or live mount:

```powershell
cargo test -p studiofs-cache --lib single_put_crash_recovery_is_lightweight_and_repeatable -- --nocapture
cargo test -p studiofs-cache --lib failed_index_put_clears_intent_after_payload_rollback -- --nocapture
cargo test -p studiofs-cache --lib failed_index_batch_clears_intent_after_payload_rollback -- --nocapture
cargo test -p studiofs-cache --lib failed_repeat_put_preserves_indexed_pending_payload -- --nocapture
cargo test -p studiofs-cache --lib failed_payload_removal_retains_intent_and_reports_error -- --nocapture
cargo test -p studiofs-cache --lib failed_intent_write_removes_uncommitted_staged_payloads -- --nocapture
cargo test -p studiofs-cache --lib directory_barrier_failure_retains_indexed_payload_and_intent -- --nocapture
cargo test -p studiofs-cache --lib concurrent_same_id_put_rollback_keeps_indexed_payload -- --nocapture
cargo test -p studiofs-cache --lib payload_mutation_batch_gates_are_unique_and_allow_other_stripes -- --nocapture
cargo test -p studiofs-cache --lib startup_reconcile_batch_intent_preserves_payloads_that_reached_index -- --nocapture
cargo test -p studiofs-cache --lib startup_reconcile_lightweight_removes_incomplete_intent_temp_files -- --nocapture
cargo test -p studiofs-cache --lib startup_reconcile_lightweight_resolves_incomplete_batch_payload_intent -- --nocapture
cargo test -p studiofs-cache --lib startup_reconcile_full_removes_orphan_payload_files -- --nocapture
cargo test -p studiofs-cache --lib materialize_inflight_completion_saturates_at_zero -- --nocapture
cargo test -p studiofs-cache --lib blocking_task_guards_retire_active_counts_on_drop -- --nocapture
cargo test -p studiofs-vfs --lib payload_store_io_conversion_preserves_bridge_error_kinds -- --nocapture
```

The crash regression selects Lightweight explicitly, so an externally configured
Full startup mode cannot turn its recovery assertions into a global sweep.
The rollback checks cover single and batch index errors, indexed pending
payload preservation, Durable deletion barriers, and retained intents when
payload removal fails. Additional checks cover staged-file cleanup when intent
creation fails, typed permission errors and retained indexed bytes after a
directory-barrier failure, and conflicting single/batch same-ID retries at the
rollback boundary. Recovery accounting includes intent orphans and historical
orphans once each, and repeat recovery is clean.
The VFS conversion check pins generic I/O, permission and disk-full categories
while retaining the underlying I/O source and its operation context.

Fast-mode coverage demonstrates process interruption recovery with surviving
OS-cached files; it does not establish power-loss durability.

### macFUSE Memory Sampling and Open Cache Policy

These regressions check the open path and the memory sampler. Opens do not
wait for the background sample, and the first sample is published before the
mount serves callbacks. Unknown attributes and unavailable memory select direct
I/O, while a fresh sample keeps kernel I/O. Memory-driven direct I/O is counted
and preserves the observed cache generation. The estimate ignores compressor
occupancy, lock-free snapshots expire correctly, and panicking measurements are
contained. Teardown stops and joins the worker:

- `concurrent_opens_finish_while_memory_sampling_is_blocked`
- `read_only_open_with_sampled_memory_keeps_kernel_io`
- `read_only_open_with_missing_attr_and_memory_uses_direct_io`
- `read_only_open_without_memory_sample_uses_direct_io`
- `read_only_open_policy_reuses_generation_attr_for_direct_io`
- `memory_direct_io_open_preserves_generation_for_next_fitting_open`
- `callback_state_stop_background_work_joins_memory_sampler`
- `snapshot_without_publication_is_unavailable`
- `snapshot_with_zero_measurement_is_unavailable`
- `snapshot_with_failed_measurement_is_unavailable`
- `snapshot_is_fresh_until_ttl`
- `snapshot_expires_at_ttl`
- `snapshot_remains_fresh_between_scheduled_samples`
- `reclaimable_bytes_ignore_compressor_occupancy`
- `reclaimable_bytes_saturate_instead_of_overflowing`
- `host_memory_reports_nonzero_reclaimable_bytes` (opt-in host smoke test;
  requires nonzero reclaimable memory)
- `sample_health_contains_panicking_measurement`
- `started_sampler_publishes_before_returning`
- `readers_finish_while_sample_is_blocked_and_shutdown_joins_worker`
- `dropping_sampler_joins_worker_and_drops_sampling_closure`
- `sample_wait_uses_only_the_remaining_interval`
- `fixed_sampler_returns_estimate_without_worker` (test fixtures use constant telemetry without expiry)

Run the focused macFUSE checks:

```bash
cargo test -p studiofs-macfuse --lib open_cache_snapshot_tests -- --nocapture
cargo test -p studiofs-macfuse --lib memory_sampler -- --nocapture
```

The live host-memory smoke test is ignored by default because reclaimable
memory depends on the host's current pressure. Run it separately on macOS:

```sh
cargo test -p studiofs-macfuse --lib host_memory_reports_nonzero_reclaimable_bytes -- --ignored --nocapture
```

## Contract/Core Harness

Fast contract-level checks that should not require Docker, PostgreSQL, RustFS,
FUSE, or WinFSP live in the Contract/Core harness:

- `studiofs_meta::contract_harness::ContractCoreFixture` creates isolated
  `RedbMetaEngine` fixtures, applies deterministic namespace-style operations,
  reopens the same local metadata path, and runs shared tree/metadata/object
  graph invariants with diagnostic snapshots.
- `studiofs_vfs::contract_harness::ContractVfsFixture` layers a `StudioVfs`
  fixture and local cache directory on top of the same metadata harness, then
  delegates invariant checks back to the shared runner.

Focused harness checks:

```powershell
cargo test -p studiofs-meta contract_core_harness_runs_ops_and_reopens_with_invariants -- --nocapture
cargo test -p studiofs-meta contract_core_harness -- --nocapture
cargo test -p studiofs-meta overlay_visibility_ -- --nocapture
cargo test -p studiofs-meta id_reservation_ -- --nocapture
cargo test -p studiofs-meta payload_lifetime_ -- --nocapture
cargo test -p studiofs-vfs contract_vfs_harness_reopens_fixture_and_runs_core_invariants -- --nocapture
cargo test -p studiofs-vfs local_boundary_ -- --nocapture
cargo test -p studiofs-vfs local_first_shutdown_reports_and_recovers_memory_only_writer_state -- --nocapture
```

## Prerequisites

- Rust toolchain
- RustFS or another S3-compatible backend (for data integration tests)
- PostgreSQL (for metadata PG integration tests)
- Optional `.env` in repo root

Example `.env` keys:
- `STUDIOFS_S3_ENDPOINT=http://127.0.0.1:9000`
- `STUDIOFS_S3_ACCESS_KEY=studiofs`
- `STUDIOFS_S3_SECRET_KEY=studiofs123`
- `STUDIOFS_S3_BUCKET=studiofs-test`
- `STUDIOFS_TEST_PG_DSN=host=... port=5432 user=... password=... sslmode=disable`

StudioFS will use PostgreSQL database `studiofs` automatically.
Local development and infra validation should target RustFS on the
S3-compatible side unless a test explicitly checks another provider.

### Local test backend

`tools/local-backend.py` (Python 3.9+, Docker with Compose; no `openssl` on the
host) runs every ignored-test service on the developer machine, on Windows,
Linux and macOS:

```text
python tools/local-backend.py        # wipe .backend/, pull, start, write .env
python tools/local-backend.py down   # stop the containers, keep all data
```

Each start (`up`, the default) stops the old stack and deletes the old data and
certificates under the gitignored `.backend/` directory. `down` deletes
nothing. It then pulls `postgres:18`,
`valkey/valkey:9.2.1` (pinned by digest) and `rustfs/rustfs:latest`, checks the
PostgreSQL major version and the exact Valkey version, and creates a local CA and a server certificate for
`localhost`/`127.0.0.1`. It starts the services on loopback ports only:

| Service | Port |
|---|---|
| PostgreSQL (plain and TLS on one port) | 15432 |
| Valkey plain / TLS | 16379 / 16380 |
| RustFS HTTP / HTTPS | 19000 / 19443 |

On Linux all data stays under `.backend/data/`. On Windows and macOS, Docker
Desktop shares host folders over 9p/virtiofs. That share is case-insensitive
(`A` and `a` collide as object keys), and RustFS multipart renames fail on it
(RustFS logs "Unsupported filesystem type"). There RustFS keeps its objects in
the Compose volumes `studiofs-local_rustfs-data` and
`studiofs-local_rustfs-tls-data` on the Docker VM disk. `up` deletes them,
`down` keeps them. The script creates `studiofs-test` on both RustFS
servers. In `.env` it
rewrites only its own block between the `# >>> local-backend` markers and
comments out other lines that set the same keys (prefix `# [local-backend]`).
When this changes `.env`, the previous file is saved to `.env.bak`, readable by
the owner only (`0600` on Linux and macOS);
if `.env` is already current, neither file is touched. The block sets the `STUDIOFS_S3_*`
keys, `STUDIOFS_S3_HTTPS_ENDPOINT`, `STUDIOFS_TEST_PG_DSN`,
`STUDIOFS_TEST_PG_TLS_DSN`, `STUDIOFS_TEST_REDIS_URL`,
`STUDIOFS_TEST_REDIS_TLS_URL` and `STUDIOFS_TLS_CA_FILE`, which makes the S3
and PostgreSQL clients trust the local CA. The mounted `studiofs-e2e` scenario
runner keeps its own `docker/compose.e2e.yml` stack.

### Transport TLS Fixtures

This section adds focused transport validation without replacing the loopback
RustFS/PostgreSQL fixtures. The optional external TLS fixtures skip cleanly when
unset and are intended for operator-provided services:

- `STUDIOFS_TEST_PG_TLS_DSN=host=... port=5432 user=... password=... sslmode=require`
- `STUDIOFS_S3_HTTPS_ENDPOINT=https://s3-compatible.example`

Loopback RustFS/PostgreSQL fixtures remain valid for local development and
CI-style ignored tests that intentionally use `http://127.0.0.1:9000` and
`sslmode=disable`.

Focused transport policy checks:

```powershell
cargo test -p studiofs-meta pg_dsn -- --nocapture
cargo test -p studiofs-meta pg_transport -- --nocapture
cargo test -p studiofs-data endpoint -- --nocapture
cargo test -p studiofs --test architecture_vocabulary_test tests_guide_covers_transport_tls_fixtures -- --nocapture
```

Optional TLS fixture probes:

```powershell
$env:STUDIOFS_TEST_PG_TLS_DSN='host=... port=5432 user=... password=... sslmode=require'
cargo test -p studiofs-meta tls_postgres_fixture_connects_when_configured -- --ignored --nocapture

$env:STUDIOFS_S3_HTTPS_ENDPOINT='https://s3-compatible.example'
cargo test -p studiofs-data --test integration_test https_endpoint_fixture_put_get_when_configured -- --ignored --nocapture
```

### Final Transport Acceptance Gate

This is the final docs and search gate for the transport track. Use focused
checks instead of the full workspace suite:

```powershell
cargo test -p studiofs --test architecture_vocabulary_test docs_cover_final_transport_acceptance_gate -- --nocapture
cargo check -p studiofs-meta -p studiofs-data -p studiofs
rg -n -F "tokio_postgres::connect(" crates docs
rg -n "tokio_postgres::NoTls|sslmode=disable|http://" crates docs -S
```

Expected search result shape:

- production PostgreSQL call sites use `connect_studiofs_postgres` instead of
  `tokio_postgres::NoTls`;
- remaining `tokio_postgres::NoTls` call sites are local fixture setup;
- S3-compatible endpoints honor the operator-selected `https://` or `http://`
  scheme;
- plain HTTP S3 is accepted for explicit `http://` endpoint URLs and for bare
  loopback host-port development/test endpoints;
- malformed, credential-bearing, `memory://`, unsupported-scheme, and bare
  non-loopback S3 endpoints are rejected before init, persisted mount, or
  endpoint override;
- `sslmode=disable` cleartext choices must be logged at info level for
  non-local hosts.

Local loopback examples remain available as development/test examples.

## Command Matrix

The isolated Windows metadata workload and its measured callback baseline are
documented in [cache coherency Windows metadata baseline](perf/sfs-675-windows-metadata-baseline.md).
Run that ignored test by its exact name; it installs a process-wide callback
subscriber and requires an explicitly selected unused WinFSP drive.

| Scope | Command |
|---|---|
| Workspace lint inheritance guard | `cargo test -p studiofs --test architecture_vocabulary_test workspace_members_inherit_workspace_lints` |
| Focused lint/check validation | `cargo clippy -p <crate> --all-targets -- -D warnings` and `cargo check -p <crate>` |
| Full fast suite | `cargo test --workspace --all-targets -- --nocapture` |
| Full ignored integration suite | `cargo test --workspace --all-targets -- --ignored --nocapture --test-threads=1` |
| PG metadata regressions (excluding Scalability benchmark) | `cargo test -p studiofs-meta pg_engine::tests:: --lib -- --ignored --test-threads=1 --nocapture --skip checkpoint_scalability` |
| PG CLI tests | `cargo test -p studiofs --bin studiofs cli:: -- --ignored --test-threads=1 --nocapture` |
| VFS ignored suite | `cargo test -p studiofs-vfs --test vfs_test -- --ignored --nocapture --test-threads=1` |
| Local-first VFS fast checks (no S3) | See [Local-first VFS fast checks](#local-first-vfs-fast-checks-no-s3). |
| CLI surface enforcement | `cargo test -p studiofs -- --nocapture` |
| Data integration suite | `cargo test -p studiofs-data --test integration_test -- --ignored --nocapture` |
| Destroy command integration suite | `cargo test -p studiofs --test destroy_test -- --ignored --nocapture --test-threads=1` |
| Dump/Load recovery integration suite | `cargo test -p studiofs --test dump_load_test -- --ignored --nocapture --test-threads=1` |
| Linux libfuse3 mount | `cargo test -p studiofs-linux-fuse mounted_ -- --ignored --nocapture --test-threads=1` |
| macFUSE read/cache report fields | `cargo test -p studiofs-macfuse repeated_read_report_records_callback_distribution_and_cache_interpretation -- --nocapture` |
| macFUSE FSKit native mount sanity | `STUDIOFS_FSKIT_MOUNT_ROOT=/Volumes/studiofs/target/fskit-validation cargo test -p studiofs-macfuse --features fskit-mount-sanity --test fskit_mount_sanity fskit_ -- --ignored --nocapture --test-threads=1` |
| WinFSP bridge unit + smoke | `cargo test -p studiofs-winfsp -- --nocapture` and `$env:STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS='1'; $env:STUDIOFS_WINFSP_TEST_MOUNT_POINT='Z:'; cargo test -p studiofs-winfsp --test mount_sanity -- --ignored --nocapture --test-threads=1` |

### Local-first VFS fast checks (no S3)

The old issue-specific prefix filter matched comments and helper names, not
test function names. Run these exact non-ignored local-first VFS checks instead:

```bash
cargo test -p studiofs-vfs --test vfs_test upload_backlog_progresses_via_persisted_local_payload_reads -- --exact --nocapture
cargo test -p studiofs-vfs --test vfs_test warm_cache_sequential_read_bounded_latency_after_write -- --exact --nocapture
cargo test -p studiofs-vfs --test vfs_test mixed_workload_concurrent_readers_during_pending_upload_no_errors -- --exact --nocapture
cargo test -p studiofs-vfs --test vfs_test handle_aware_read_policy_keeps_sequential_and_random_streams_separate -- --exact --nocapture
cargo test -p studiofs-vfs --test vfs_test file_session_flush_ordering_is_deterministic -- --exact --nocapture
```

### macFUSE Read Buffer and Release Regressions

Run these focused regressions when changing the macFUSE read-reply buffer pool,
the open cache policy, the prepared-read handoff to local overlays, or the
last-handle attribute refresh. They use the local VFS fixtures and do not need
PostgreSQL, S3, or a mounted filesystem.

Pool size classes and budget (`studiofs-macfuse`):

- `acquire_reuses_storage_across_a_power_of_two_size_class`
- `acquire_reuses_the_most_recently_recycled_buffer_among_equal_capacities`
- `acquire_allocates_class_sized_storage_and_keeps_other_classes_idle`
- `small_request_does_not_reuse_a_large_buffer`
- `recycle_evicts_oldest_buffers_to_stay_within_the_retained_budget`
- `recycle_under_count_pressure_keeps_the_newly_recycled_larger_buffer`
- `recycle_under_byte_pressure_keeps_the_newly_recycled_buffer`
- `recycle_caps_the_buffer_count`
- `read_only_adapter_reuses_queued_read_buffer_after_reply_completion`
- `read_only_adapter_allocates_a_new_size_class_for_a_larger_followup_read`

Open cache policy for unpublished local state (`studiofs-macfuse`):

- `unpublished_adapter_read_executes_exact_kernel_requested_range`
- `stable_empty_file_keeps_buffered_macfuse_reads`
- `read_only_open_policy_reuses_generation_attr_for_direct_io`
- `adapter_dirty_write_release_drops_cache_after_final_write_capable_handle`
- `adapter_locally_materialized_write_release_drops_unpublished_kernel_cache_observation`

Prepared-read handoff to local overlays (`studiofs-vfs`):

- `prepared_read_survives_local_overlay_publication_before_execution`
- `prepared_published_read_uses_new_local_write_after_overlay_commit`

Last-handle kernel attribute refresh, including cancelled release
(`studiofs-vfs`):

- `release_fh_invalidates_kernel_attrs_after_dirty_last_handle_close`
- `release_fh_invalidates_attrs_after_local_state_was_flushed_while_writer_open`
- `deferred_last_handle_release_invalidates_attrs_after_visible_size_is_current`
- `release_fh_cancelled_while_waiting_for_materialization_still_invalidates_attrs`

Runtime-stats schema for the pool metrics (`studiofs-vfs`; field names and
legacy defaults only, not publication ordering):

- `fuse_async_read_snapshot_serializes_buffer_pool_metrics`

```bash
cargo test -p studiofs-macfuse --lib read_buffer -- --nocapture
cargo test -p studiofs-macfuse --lib read_only_adapter -- --nocapture
cargo test -p studiofs-macfuse --lib unpublished_adapter_read_executes_exact_kernel_requested_range -- --nocapture
cargo test -p studiofs-macfuse --lib stable_empty_file_keeps_buffered_macfuse_reads -- --nocapture
cargo test -p studiofs-macfuse --lib read_only_open_policy_reuses_generation_attr_for_direct_io -- --nocapture
cargo test -p studiofs-macfuse --lib adapter_dirty_write_release_drops_cache_after_final_write_capable_handle -- --nocapture
cargo test -p studiofs-macfuse --lib adapter_locally_materialized_write_release_drops_unpublished_kernel_cache_observation -- --nocapture
cargo test -p studiofs-vfs --lib prepared_read_survives_local_overlay_publication_before_execution -- --nocapture
cargo test -p studiofs-vfs --lib prepared_published_read_uses_new_local_write_after_overlay_commit -- --nocapture
cargo test -p studiofs-vfs --lib release_fh_ -- --nocapture
cargo test -p studiofs-vfs --lib deferred_last_handle_release_invalidates_attrs_after_visible_size_is_current -- --nocapture
cargo test -p studiofs-vfs --lib fuse_async_read_snapshot_serializes_buffer_pool_metrics -- --nocapture
```

The `release_fh_` filter also runs the earlier release tests. These checks are
unit-level: they do not prove the mounted kernel invalidation or the mounted
read path.

### Unix unmount and mount record cleanup

On Unix, run the following CLI regressions without mounting a volume.
They use injected signal and detach functions to check PID validation,
lifecycle lock and owner checks before and after detach and before escalation, and the
different outcomes of `EPERM` and `ESRCH` during probes and forced shutdown.
A changed PID or instance ID must stop signaling. Legacy records without an
instance ID must still match the original PID. Cleanup requires lock release.

```sh
cargo test -p studiofs --bin studiofs -- unix_unmount_ unix_signals_reject_group_selectors unix_process_running
```

### Smoke test descriptions

The `mount_sanity` integration tests in each bridge crate contain two tiers:

| Test | Backend | Verifies |
|------|---------|----------|
| `winfsp_mount_unmount_smoke` | WinFSP | Mount startup and named-event shutdown (minimal lifecycle) |
| `winfsp_mount_write_read_unmount_smoke` | WinFSP | Full lifecycle: mount → write → read → readdir → delete → unmount |

The full-lifecycle tests exercise file I/O through the real OS filesystem
layer, not just session creation. Linux provides
`mounted_smoke_mounts_and_unmounts_cleanly`,
`mounted_regular_file_io_is_visible_across_reopen`, and
`mounted_namespace_mutations_are_visible_through_readdir`; they are ignored by
default because they require `/dev/fuse`, libfuse3, and `fusermount3`.

The WinFSP suite also contains post-upload/finalization cases. Those require a
reachable S3 backend and return early when the resolved test endpoint is not
available, which keeps the hosted Windows smoke job aligned with the documented
dummy-endpoint contract.

See [docs/smoke-test-strategy.md](smoke-test-strategy.md) for the
complete smoke-test strategy, CI integration, and self-hosted runner contract.

### macOS FSKit native mount sanity

The native FSKit scenarios live in
`crates/studiofs-macfuse/tests/fskit_mount_sanity.rs`. They are compiled only
when macOS, `MFMount.framework`, and the explicit `fskit-mount-sanity` Cargo
feature are available. They are marked `#[ignore]` because they require a real
host mount. Run them explicitly with a mount root on an internal volume:

```bash
STUDIOFS_FSKIT_MOUNT_ROOT=/Volumes/studiofs/target/fskit-validation \
cargo test -p studiofs-macfuse --features fskit-mount-sanity \
  --test fskit_mount_sanity fskit_ -- \
  --ignored --nocapture --test-threads=1
```

The feature is intentionally opt-in while the macFUSE/FSKit lifecycle issue
is being resolved, so the workspace-wide ignored test command does not start
these native scenarios.

The three scenarios cover FSKit read/unmount, pre-cancelled mount cleanup, and
local hardlink unlink semantics. Each test uses a PID-scoped mountpoint and
bounded worker cleanup; a worker that remains alive after the cleanup window
fails the isolated native test process instead of being detached. The live
channel invalidator check is a non-mounted library test and proves delivery of
inode, attribute, and entry notification frames separately from native mount
evidence.

Do not use a removable `/Volumes/Storage` root as native evidence: macOS TCC
can deny `fskitd` there even when the Rust process can access the checkout.
These checks validate the macOS bridge only; they do not validate Windows or
the remaining foreign create/update/rename/unlink parity matrix.

### Real mounted E2E runner contract

The real E2E runner lives in the `studiofs-e2e` workspace crate and must follow
[docs/e2e-runner-contract.md](e2e-runner-contract.md). That contract fixes the
runner crate boundary, CLI shape, `target/e2e-runs/<run-id>` sandbox layout,
required artifact names, report schema, preflight gates, cleanup safety rules,
and the smoke-first scenario rollout. Real E2E runs stay outside the default
fast suite.

On macOS, configure the host mount root in the repository `.env` before running
mounted scenarios:

```dotenv
STUDIOFS_E2E_MOUNT_ROOT=/Volumes/studiofs
```

The runner creates one child per logical client below that root, while logs,
metadata, and reports remain in `target/e2e-runs/<run-id>`. A process
environment value may override the `.env` value for one run. The configured
root must be an absolute path on an internal volume; do not use a removable
`/Volumes/Storage` path as native FSKit evidence because macOS TCC can deny
`fskitd` there.

Initial runner commands:

```powershell
cargo run -p studiofs-e2e -- list
cargo build -p studiofs
cargo run -p studiofs-e2e -- run basic-multi-client-smoke --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run --scenario 1-8 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run --scenario 2,5,10 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-chaos-convergence --seed 360 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-lww-reconnect-chaos-convergence --seed 360 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-sparse-file-range-convergence --seed 377 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-cold-observer-long-history-convergence --seed 378 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-stale-remount-cold-discover-catchup-convergence --seed 418 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-invalidation-dropout-fallback-convergence --seed 379 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-symlink-attribute-convergence --seed 380 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-large-history-cold-bootstrap-convergence --seed 716 --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run rustfs-outage-multi-client-recovery --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-client-crash-restart-recovery --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run collision-rename-vs-unlink --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-concurrent-mkdir-merge-convergence --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-scratch-demote-two-client --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- run mounted-scratch-auto-promote-two-client --studiofs-bin target\debug\studiofs.exe
cargo run -p studiofs-e2e -- local-first-baseline-gate --studiofs-bin target\debug\studiofs.exe --run-id-prefix mounted-baseline --iterations 3 --seed 405 --port-range 29700-29800
cargo run -p studiofs-e2e -- clean
```

Scenario 24 (`mounted-large-history-cold-bootstrap-convergence`) checks mounted
convergence after 90,000 initial and 10,000 moving-head metadata mutations,
plus a final marker. The cold client restarts during catch-up, and replay may
repeat earlier pages. Applied versions remain monotonic within each session;
the final mounted trees must match. Both clients use one batch per catch-up
page to bound individual metadata commands.
The scenario does not require elevated Windows privileges or a mounted fsync.

`mounted-concurrent-mkdir-merge-convergence` stops PostgreSQL, lets client-a
and client-b each `mkdir -p` the same directory and write their own file while
neither can see the other, restarts PostgreSQL, and requires all three clients
to converge and read both files. It restarts PostgreSQL even when the outage
phase fails. The summary artifact is `concurrent-mkdir-merge-summary.json`; see
ADR 0012 for the merge rule it checks.

`mounted-recoverable-trash-two-client` is a focused Linux GIO/FUSE acceptance
with real PostgreSQL/S3 and two independent local metadata/cache roots. It
checks shared retained file/directory listing, exact peer bytes after writer
shutdown and peer restart, peer restore and recursive Clear, then writer
remount convergence. It captures the original file's real inode before GIO,
creates an outside hardlink, and verifies both restored and alias names retain
that inode, `nlink=2` and exact bytes on the restoring peer and remounted writer.
The synthetic trash-view inode is not the identity oracle. The peer performs
only metadata checks before its first retained payload read, including for the
outside alias. It waits for peer receipt publication before shutdown;
GIO completion alone is a local commit, not a remote publication barrier.
`trash-summary.json` records the exact payload hashes and accepted phases.
It does not exercise desktop `trash:///`, crash recovery, remote-only restore
retry UX or actual janitor GC.

Example from the current checkout in WSL (build artifacts stay under `target/`,
while the runner's owned mounts/cache/client roots use ext4):

```bash
export CARGO_TARGET_DIR="$PWD/target/posix-linux"
cargo build -p studiofs -p studiofs-e2e
NO_PROXY=127.0.0.1,localhost no_proxy=127.0.0.1,localhost \
  "$CARGO_TARGET_DIR/debug/studiofs-e2e" run mounted-recoverable-trash-two-client \
  --studiofs-bin "$CARGO_TARGET_DIR/debug/studiofs" --platform linux-fuse \
  --root /tmp/studiofs-trash-e2e --retain always --infra compose
```

The registered Linux durability probes use the same runner and owned Compose
services. Run each name separately with the command above:

- `mounted-recoverable-trash-cold-bootstrap` publishes file/directory restores
  and a retained file, unmounts both warm clients, then discovers the volume in
  an entirely new metadata/cache directory. It checks exact bytes, names,
  receipt paths and attributes, and requires the new client's S3 GET counter
  to increase from zero. This is a cold bootstrap test, not a crash test.
- `mounted-recoverable-trash-durability` stops its owned PostgreSQL and S3
  before creating locally fsynced payloads and GIO receipts, proves pending
  journal state and peer absence, kills the writer, and reopens the same
  metadata/cache while both services are still down. The reopened mount must
  be writable: it restores a file and a directory from trash offline, then the
  services return and a peer and a cold client read the published result.
- `mounted-recoverable-trash-s3-crash-replay` keeps PostgreSQL available while
  its owned S3 remains stopped. It checks no receipt event reached shared
  authority before the kill, then exact retained bytes, receipts and the
  restore after reopening.

Both rely on the publication fence (ADR 0013): an unclean image written with
the fence keeps its own graph instead of the PostgreSQL graph repair, and an
established client restarted offline keeps write authority. None changes host
networking or host trash.

#### macFUSE two-client recoverable trash

`mounted-macos-recoverable-trash-two-client` uses two independent macFUSE
mounts of a volume with seven days of retention and runner-owned PostgreSQL
and RustFS. Client A uses Finder-style renames to move a binary file and a
directory into `.Trashes/<uid>`. Both mounts must list the retained entries
and lose the original paths. Client B verifies the exact file bytes on its
first payload read and an increase in its S3 GET counter. It restores the file
to the original path, restarts with the directory still retained, then clears
it using child unlink and directory removal. The writer and peer observe the
result. The scenario verifies A's `.DS_Store` write through the open file
and checks that B does not list the file. Finder can unlink it independently,
so the VFS tests cover name retention after close. AppleDouble creation in
the native trash container is unsupported. This scenario covers macFUSE
filesystem operations. Finder UI and FSKit need their own acceptance runs.

On macOS with macFUSE and Docker Compose, configure the internal mount root
as described above. The app launching the runner needs macOS privacy
permission to read volume trash folders. A macOS System Policy denial for
`.Trashes/<uid>` fails the scenario with the original OS error. Grant Full Disk
Access to the launching app in System Settings → Privacy & Security, then run:

```sh
cargo build -p studiofs -p studiofs-e2e
target/debug/studiofs-e2e run mounted-macos-recoverable-trash-two-client \
  --studiofs-bin target/debug/studiofs --platform macos-fuse --infra compose \
  --run-id macos-trash-1 --retain always
```

On success, `artifacts/scenarios/mounted-macos-recoverable-trash-two-client/trash-summary.json`
in the retained run records `passed`, the payload hashes, and the peer's S3
GET counts. The scenario reports a platform skip on other operating systems.

#### Focused publication-fence unit coverage

```sh
cargo test -p studiofs-meta --lib unclean_pg_image
cargo test -p studiofs-meta --lib publication_requires_a_durable_local_journal
cargo test -p studiofs-meta --lib reopened_offline
cargo test -p studiofs-meta --lib deferred_mount_reopen
```

mounted runner lifecycle smoke for local operator validation:

```powershell
cargo build -p studiofs
cargo run -p studiofs-e2e -- run basic-multi-client-smoke --studiofs-bin target\debug\studiofs.exe
```

Do not use the full mounted scenario sweep for this local operator check. The
focused smoke is enough to validate the runner lifecycle boundary before a
broader hosted or manual mounted pass.

Adversarial cleanup proof is a focused runner self-test layer, not a
new mounted scenario number. It validates partial setup failure cleanup, hung
supervised child timeout reporting, mounted contamination boundaries, and
primary-error preservation through infra-disabled tests and
the best-effort `artifacts/runner/adversarial-cleanup-proof.json` artifact:

```powershell
cargo test -p studiofs-e2e runner::tests::compose_partial_launch_failure_writes_adversarial_cleanup_proof -- --exact --nocapture
cargo test -p studiofs-e2e runner::tests::post_start_cleanup_report_errors_do_not_shadow_primary_error -- --exact --nocapture
cargo test -p studiofs-e2e runner::tests::mounted_child_failure_blocks_later_mounted_children -- --exact --nocapture
cargo test -p studiofs-e2e runner::tests::mounted_supervision_error_writes_report_without_post_scenario_cleanup_verifier -- --exact --nocapture
cargo test -p studiofs-e2e runner::tests::supervised_child_timeout_records_executor_cleanup_detail -- --exact --nocapture
```

`run` uses Docker Compose infrastructure by default. The stack is defined in
`docker/compose.e2e.yml` and includes PostgreSQL 18, RustFS, Toxiproxy, and
Valkey 9.2.1 behind the `valkey` profile (`--meta-backend valkey`; see the
backend matrix section). Use `--port-range <start-end>` to allocate deterministic
project-scoped ports for concurrent local runs, or `--infra disabled` only for
runner self-tests that must not touch Docker. The basic mounted smoke scenario
uses three isolated StudioFS clients, mounts each client separately, writes a
small file through the first mount, and validates convergence through the public
mounted trees. The RustFS/S3 outage scenario stops only the RustFS compose
service, keeps accepted writes locally readable, verifies a peer does not see
the new outage checksum before recovery, and reports upload recovery time plus
final checksum convergence. The mounted client crash/restart scenario kills and
remounts one mounted client with the same `STUDIOFS_CLIENT_ROOT`; when the
writer can read recovered bytes after restart, that recovered checksum becomes
the peer-convergence oracle for both `after_local_durability_boundary` and
`before_remote_publication_completes` modes. Unrecoverable local loss is
reported separately from publication failure, peer convergence failure, and a
corrupt advertised file. On Linux, crash-style remount attempts lazy stale FUSE
mount cleanup before starting the replacement process; publication readiness is
validated through mounted-tree convergence rather than private backend
inspection. The mounted namespace collision scenarios use three isolated
clients and barrier-start conflicting operations covering
rename/rename, rename/unlink, unlink/append, overwrite/read, mkdir/rmdir/create,
and readdir/stat while mutations are in flight. The overwrite/read scenario
records repeated read loops during the overwrite. Each collision run writes `operations.ndjson`,
`namespace-collision-summary.json`, and `validation.json`.

Mounted hotspot helpers reserve cancellation time within the operation timeout.
Only Windows also reserves child-exit waiting time; Linux and macOS terminate
timed-out helpers without that wait. The focused regression
`hotspot_helper_internal_timeout_leaves_parent_kill_reserve` checks this budget;
run `cargo test -p studiofs-e2e --lib hotspot_helper_` to also check timeout
enforcement and helper progress reporting.

On macOS, mounted readiness and stale-mount cleanup read the `/sbin/mount`
table through a bounded helper instead of calling `stat` on the candidate
FSKit mountpoint. A stale FSKit vnode can block filesystem metadata calls after
its worker exits; such a timeout remains a failed run and is not treated as a
clean mount. Graceful FSKit teardown uses the MFMount channel interrupt before
the normal unmount path. macFUSE 5.3.3 can still leave the handoff stuck after
an abrupt client kill; if `/sbin/mount`, `umount`, or `diskutil unmount` blocks,
reboot the host before another native run and retain the failed report.

On Linux and macOS, a write-capable mount is ready only after the native mount
is active and the client's mount record reports `live`. A fresh client serves
reads in `mounted` (`local_ready`) but rejects mutations with `EACCES` until
its startup sync grants write authority, so the runner must not write earlier.

`mounted-sparse-file-range-convergence` is a deliberate post-1-16 promotion
scenario. It uses a bounded sparse file, validates zero-filled holes,
shrink/extend truncation, chunk-boundary writes, range read probes, logical
size, and final checksums through mounted reads, and writes `operations.ndjson`,
`sparse-range-summary.json`, and `validation.json`.
`mounted-cold-observer-long-history-convergence` is the next post-1-16
promotion scenario. It lets warm mounted clients build a bounded mutation
history before a fresh `client-d` local root/cache discovers and mounts the
volume, then validates canonical paths, content checksums, tombstone behavior,
and absence of resurrected entries through mounted reads. It writes
`operations.ndjson`, `cold-observer-long-history-summary.json`,
`cold-observer-diagnostics.json`, and `validation.json`.
`mounted-stale-remount-cold-discover-catchup-convergence` is the next
post-1-16 promotion scenario. It starts `client-a`, `client-b`, and `client-c`,
unmounts `client-c` after a public baseline is visible, lets `client-a` and
`client-b` publish mixed namespace and payload history, then remounts stale
`client-c` and discovers fresh `client-d` after the history exists. Validation
uses only public mounted reads and tree convergence. It writes
`operations.ndjson`, `stale-remount-cold-discover-summary.json`,
`catchup-diagnostics.json`, and `validation.json`.
`mounted-invalidation-dropout-fallback-convergence` is the next post-1-16
promotion scenario. It suppresses metadata notify/background polling for
`client-c` through an explicit E2E-only mount environment switch, keeps
fallback sync enabled on a bounded interval, publishes create/overwrite/delete
activity from `client-a` and `client-b`, verifies the observer's stale window
for both payload updates and deleted-path visibility, and then validates final
convergence plus deleted-path absence through public mounted reads. It writes
`operations.ndjson`, `invalidation-dropout-summary.json`,
`invalidation-fallback-diagnostics.json`, and `validation.json`.

Linux and macOS mounted validation probes have a 15-second I/O budget. A cold
read includes local cache admission and its synchronous redb index commit; a
successful Linux read measured 5.22 seconds and exceeded
the former five-second budget. Check `fetch.local_cache_backend_io_max_ms`,
`fetch.s3_get_max_ms`, and `fuse_callbacks.read.max_ms` in the retained
`write_path_observability.json` before attributing a probe timeout to convergence
or a blocked kernel callback. A timed-out probe still poisons its limiter and
fails the scenario without spawning more probes.

Mounted tree snapshots use a 15-second budget on every OS, since slow storage
can delay cache commits on any test host. The cold observer in scenario 20
completed its tree snapshot about 9.2 seconds after starting while local `fdatasync` calls waited
for the ext4 journal; the former five-second snapshot limit falsely failed
that run. Snapshot timeouts still fail immediately without starting another
snapshot worker and retain `validation/snapshot-timeout.txt` diagnostics.
Run `cargo test -p studiofs-e2e --lib snapshot_` for the cold-commit budget and
blocked-snapshot containment regressions.

Linux mounted write/readback operations also have a 15-second I/O budget.
Cold creates include durable local inode-ID reservation: scenario 23 recorded
4.464 seconds in `namespace_create.inode_allocation.max_ms`, exceeding the
former helper's 4.25-second internal deadline (five seconds minus cancellation
grace). Check that metric and `vfs_write_path.mkdir.max_ms` in the retained
`write_path_observability.json`. A `completed` progress event after
`timeout_cancel_requested` still fails the operation; content verification,
helper exit checks, and timeout containment remain required.

`mounted-symlink-attribute-convergence` is the next post-1-16 promotion
scenario. It uses public mounted filesystem behavior for symlink
create/read-target/rename/unlink-recreate target replacement, writes near the
symlink namespace, and checks the read-only file attribute. Windows/WinFSP
capability skip reasons appear in `validation.json` under `symlink_attributes`
and in `symlink-attribute-summary.json`. WinFSP's `ERROR_GEN_FAILURE` can
qualify for a symlink creation skip after the bounded mount-readiness retry.
Linux FUSE and macOS macFUSE require both checks to pass. Supported behavior
must converge through mounted reads and the mounted-tree validator.

Hosted Linux real mounted E2E is operator-run once the target host has
`/dev/fuse`, `fusermount3`, libfuse3, Docker, PostgreSQL, and RustFS available.
`mounted-recoverable-trash-two-client` also needs `dbus-run-session` and the
`gvfs` package (`gvfsd-trash`); without it `gio list trash:///` fails with
`Operation not supported`.
The exception is `redis-multi-client-smoke` on Valkey: the "S3 and PostgreSQL
tests" job mounts it on every PR and fails when the scenario is skipped.
See the Linux Platform Release Gate in
[docs/local-first-validation-matrix.md](local-first-validation-matrix.md#linux-platform-release-gate).

The opt-in `mounted-worker-concurrency` scenario writes 128 distinct 256 KiB
files, waits for their published sizes on a separate observer using metadata
only, then checks every byte with 64 concurrent readers. It records isolated
cold and warm read times in `worker-measurement.json`; setup and cleanup time
are excluded. The observer mounts with `STUDIOFS_LINUX_FUSE_CACHE_POLICY=direct`
so the warm pass exercises FUSE callbacks rather than the kernel page cache.
The JSON also records `available_parallelism`, the requested worker override,
and the observer process's kernel peak RSS (`VmHWM`), current RSS, and retained
`fuse_worker` thread count after both passes. Each file read runs in a separate bounded I/O thread so a blocked
mounted syscall can time out; thread creation and joining are included in both
measured passes. A reader failure stops subsequent reads; in-flight reads retain
their per-call timeout. Use separate retained runs for each worker setting, keep
build and other workloads idle during measurement, use a release build, and
repeat each setting at least three times before comparing. For high-latency comparisons, route the isolated test S3
endpoint through a latency proxy and record the injected latency and observed
GET count. This scenario does not simulate latency itself or prove full mounted
scenario acceptance. Explicit worker overrides require libfuse 3.12+.

```bash
cargo build -p studiofs -p studiofs-e2e
STUDIOFS_LINUX_FUSE_WORKER_THREADS=16 target/debug/studiofs-e2e run --scenario mounted-worker-concurrency --studiofs-bin target/debug/studiofs --run-id worker-16 --seed 789 --retain always --timeout 180s
STUDIOFS_LINUX_FUSE_WORKER_THREADS=32 target/debug/studiofs-e2e run --scenario mounted-worker-concurrency --studiofs-bin target/debug/studiofs --run-id worker-32 --seed 789 --retain always --timeout 180s
```

```powershell
gh workflow run linux-e2e.yml -f target=smoke
gh workflow run linux-e2e.yml -f target=full
```

Focused runner skeleton check:

```powershell
cargo test -p studiofs-e2e --test runner_contract
cargo test -p studiofs-e2e --test compose_infra
cargo test -p studiofs-e2e --test mounted_tree_validator
cargo test -p studiofs-e2e namespace_collision_records_operations_and_validates_three_client_convergence -- --exact --nocapture
cargo test -p studiofs-e2e scenario::tests::crash_restart_recovery_runs_both_modes_reuses_client_root_and_converges -- --exact --nocapture
cargo test -p studiofs-e2e --test client_controller force_kill_then_remount_reuses_same_client_root_without_graceful_umount -- --exact --nocapture
```

## Platform-Gated Unit Tests

`studiofs-winfsp` contains unit tests that are only meaningful on Windows.
macOS bridge tests belong to `studiofs-macfuse`. Linux libfuse3 bridge tests
belong to `studiofs-linux-fuse`.

### Rules for writing platform-gated unit tests

1. **Use the narrowest `cfg` guard that reflects the real constraint.**
   - Tests that validate WinFSP behavior (drive letters, timeout parsing):
     no extra `cfg` needed — the crate root already has `#![cfg(windows)]`

2. **Do not use `#[ignore]` to skip platform unit tests.**
   Platform-gated tests that would be useless on other OSes must use `cfg`
   guards, not `#[ignore]`. CI command details per platform:

   - Windows: `cargo test -p studiofs-winfsp --lib` (unit tests only).

   Only the relevant runner runs each step; the other platforms skip it entirely
   via `cfg` guards in the test code.

3. **Non-mount platform tests may live in `tests/` or `src/`; mount-requiring
   tests belong in ignored integration tests.**
   Non-mount platform tests that are too heavy or too coupled to other crates
   for a `src/` unit-test module are allowed in `tests/` — CI picks them up via
   `--tests`. Tests that require `WinFSP` kernel interaction must be
   placed in dedicated smoke-test files (e.g. `mount_sanity.rs`) and marked
   `#[ignore]` to keep them out of the standard `cargo test -p <crate>` run.

4. **Environment-variable mutation in tests (WinFSP only).**
   Tests inside `studiofs-winfsp` that call `std::env::set_var`/`remove_var`
   must hold `ENV_LOCK` (defined in the `tests` module) for the duration of the
   env mutation. In CI the crate is run with `--test-threads=1`, which
   serialises the entire binary and makes isolation explicit. If you need to
   add new env-mutating tests, ensure they acquire `ENV_LOCK` and consider
   whether `temp_env` or `serial_test` would be cleaner than a manual mutex.

### Temporary test artifacts

Test-owned temporary files should live under `target/`. Prefer
`studiofs_test_support::workspace_target_tempdir(...)` because it returns a
RAII `TempDir` and removes artifacts when the test exits.

Use `workspace_target_temp_path(...)` only when the code under test must create
the artifact root itself. The test that receives that path is responsible for
explicit cleanup or for keeping a separate cleanup guard alive until the
artifact is no longer needed.

### CI coverage per platform

| Crate | CI step | Runner |
|-------|---------|--------|
| `studiofs-winfsp` | `cargo test (studiofs-winfsp)` | `windows-latest` |

Each step is separate from the workspace run so a failure directly identifies
the failing backend in the CI job log.

## Final Architecture Invariants

The final chunk/slice/payload-object model is directly covered by these focused
regressions:

- Read/write resolution
  - `test_contract_core_slice_graph_resolves_logical_byte_view_after_reopen`
  - `test_resolve_chunk_slice_spans_overlay_over_base_with_hole`
  - `test_lookup_regular_file_slices_boundary_spanning_write_is_split_per_chunk`
  - `offline_s3_does_not_break_local_read_after_write`
  - `local_boundary_write_is_visible_from_writer_state_before_local_durability_boundary`
  - `local_first_shutdown_reports_and_recovers_memory_only_writer_state`

- Publication and visibility
  - `overlay_visibility_publish_requires_all_overlay_payloads_uploaded`
  - `overlay_visibility_uploaded_payload_does_not_replace_peer_visible_base_before_publish`
  - `overlay_visibility_partial_publish_preserves_base_tail_and_committed_size`
  - `overlay_visibility_metadata_only_apply_keeps_attrs_and_file_graph_consistent`
  - `test_publish_regular_file_overlay_to_base_if_matches_promotes_base_rows`
  - `test_publish_regular_file_overlay_to_base_commits_sparse_tail_logical_size`
  - `background_epoch_finalizer_keeps_non_publish_ready_epoch_local_after_restart` *(requires S3 env)*
  - `local_boundary_flush_materializes_local_slice_boundary_without_remote_visibility`
  - `local_boundary_fsync_persists_local_state_without_remote_visibility`
  - `local_boundary_last_handle_release_drains_local_durability_boundary`
  - `strict_flush_interrupts_deferred_materialization_linger`
  - `strict_flush_interrupts_clean_deferred_materialization_linger`
  - `strict_flush_interrupts_materializer_before_file_session_gate`
  - `pending_sparse_slice_commit_preserves_tail_during_newer_inflight_metadata`
  - `pending_sparse_slice_commit_rebases_when_same_epoch_ready_publication_wins`
  - `pending_sparse_slice_commit_preserves_larger_same_epoch_ready_eof`
  - `vfs_upload_meta_reattaches_materialized_sparse_upload_over_uncovered_tail`
  - `pending_slice_commit_returns_retryable_error_after_metadata_retry_exhaustion`

- Recovery and replay
  - `capture_is_one_transaction_and_one_durable_job`
  - `reconstructs_exact_cut_and_excludes_later_events`
  - `captured_checkpoint_bytes_survive_serving_checkpoint_replacement`
  - `many_snapshots_do_not_grow_serving_checkpoint_or_event_payloads`
  - `test_pg_reopen_after_publish_before_local_persist_recovers_without_discover`
  - `test_pg_reopen_after_unpublished_local_create_flushes_without_discover`
  - `id_reservation_allocator_state_restarts_after_the_reserved_tail`
  - `payload_lifetime_reachability_reports_active_base_and_overlay`
  - `payload_lifetime_publish_queues_displaced_objects_and_reachability_scan_is_idempotent`
  - `payload_lifetime_delete_before_publish_tombstone_does_not_publish_deleted_content`
  - `startup_replay_cancels_ready_inode_stale_pending_upload`
  - `startup_replay_removes_stale_payloads_in_batches`
  - `startup_replay_retry_removes_objects_a_failed_batch_left_present`
  - `startup_replay_failed_batch_still_removes_and_counts_healthy_payloads`
  - `graceful_shutdown_remount_preserves_newer_local_epoch_over_published_base` *(requires S3 env)*
  - `test_truncate_shrink_then_extend_zero_fills_old_tail`
  - `test_write_at_exact_block_boundary_transition`

- Namespace and metadata stability
  - `namespace_resolver_full_path_matches_component_lookup_for_ignored_and_blocked_paths`
  - `path_shortcut_cache_is_bounded_and_supports_negative_entries`
  - `dentry_cache_rejects_stale_namespace_tokens_lazily`
  - `attr_read_cache_is_bounded_and_tracks_hotset_hits`
  - `regular_file_overlay_batch_commits_two_inodes_in_one_transaction`
  - `regular_file_overlay_batch_rolls_back_on_middle_failure`

- Metadata authority and headroom
  - `id_reservation_allocator_state_reserves_a_final_partial_batch`
  - `id_reservation_read_only_allocator_blocks_new_mutations_but_keeps_reads_open`

- Payload-object identifier layout
  - `composite_object_keys_use_low_bits_for_shards_and_preserve_ids`

Run a single focused regression:

Each command below is copy-paste ready and includes the full crate and test
binary prefix where applicable.

```bash
cargo test -p studiofs-meta test_contract_core_slice_graph_resolves_logical_byte_view_after_reopen -- --nocapture
cargo test -p studiofs-meta test_resolve_chunk_slice_spans_overlay_over_base_with_hole -- --nocapture
cargo test -p studiofs-meta overlay_visibility_partial_publish_preserves_base_tail_and_committed_size -- --nocapture
cargo test -p studiofs-vfs --test vfs_test offline_s3_does_not_break_local_read_after_write -- --nocapture
cargo test -p studiofs-vfs --test vfs_test background_epoch_finalizer_keeps_non_publish_ready_epoch_local_after_restart -- --ignored --nocapture --test-threads=1
cargo test -p studiofs-vfs pending_sparse_slice_commit_preserves_tail_during_newer_inflight_metadata -- --nocapture
cargo test -p studiofs-vfs pending_sparse_slice_commit_rebases_when_same_epoch_ready_publication_wins -- --nocapture
cargo test -p studiofs-vfs pending_sparse_slice_commit_preserves_larger_same_epoch_ready_eof -- --nocapture
cargo test -p studiofs-vfs strict_flush_interrupts_deferred_materialization_linger -- --nocapture
cargo test -p studiofs-vfs strict_flush_interrupts_clean_deferred_materialization_linger -- --nocapture
cargo test -p studiofs-vfs strict_flush_interrupts_materializer_before_file_session_gate -- --nocapture
cargo test -p studiofs-vfs vfs_upload_meta_reattaches_materialized_sparse_upload_over_uncovered_tail -- --nocapture
cargo test -p studiofs-vfs pending_slice_commit_returns_retryable_error_after_metadata_retry_exhaustion -- --nocapture
```

## Recommended Local Flow

```bash
cargo test --workspace --all-targets -- --nocapture
cargo test --workspace --all-targets -- --ignored --nocapture --test-threads=1
```

When a test owns an explicit Tokio runtime around `StudioVfs`, shut the VFS
down inside `block_on(...)` before calling `rt.shutdown_background()`. This
avoids teardown-only panics from background timer tasks trying to observe a
runtime that is already shutting down.

## Effective ACL cache invalidation

The focused tests interrupt a permission lookup with a rule change or a
directory move. They cover synchronous and asynchronous lookups, ignored
entries and directory listings. A separate check starts a lookup as soon as
the namespace ACL epoch advances after loss of coherence. In each case the
next access must respect the new restriction.

```sh
cargo test -p studiofs-vfs --lib -- effective_acl_cache_rejects_ coherence_degradation_retires_os_cache_generation
```

## Platform Bridge Smoke Tests

WinFSP focused Windows capability and independent VFS ACL regressions:

```powershell
cargo test -p studiofs-winfsp --lib parse_mount_options -- --nocapture
cargo test -p studiofs-winfsp --lib apply_volume_params_forces_persistent_acls_disabled -- --nocapture
cargo test -p studiofs-winfsp --lib parse_bool_env -- --nocapture
cargo test -p studiofs-vfs --test vfs_test acl_ -- --nocapture --test-threads=1
```

The option tests verify that persistent ACL advertisement stays disabled and
former opt-in values are rejected. They do not replace native WinFSP acceptance:
check the mounted volume capability and security callbacks on a Windows host.

The bridge mount/unmount smoke tests are intentionally `#[ignore]` because they
require host platform support (WinFSP driver/runtime). Enable them only when
validating platform bridge changes:

```powershell
$env:STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS='1'
$env:STUDIOFS_WINFSP_TEST_MOUNT_POINT='Z:'
cargo test -p studiofs-winfsp --test mount_sanity -- --ignored --nocapture --test-threads=1
```

### WinFSP Invalidation Queue Overflow

WinFSP has a separate local-only overflow regression. It retains an already-open
cached read handle, deterministically rejects its inode notification at capacity,
and verifies that reconciliation submits a purge and the same handle reloads the
updated bytes. Use an explicitly selected unused drive:

```powershell
$env:STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS='1'
$env:STUDIOFS_WINFSP_TEST_MOUNT_POINT='Z:'
cargo test -p studiofs-winfsp --lib winfsp_cached_handle_reloads_after_queue_overflow -- --ignored --nocapture --test-threads=1
```

The fixture uses local redb and a loopback object endpoint; PostgreSQL and remote
object storage are not required. This focused check does not replace the mounted
multi-client promotion gate.

### WinFSP Write-Through Slow-Cache Validation Plan

Windows bridge changes should be validated on a Windows host with WinFSP installed and
a deliberately slow cache directory, such as a USB SSD/HDD or a throttled local
volume. The validation workload is:

1. Mount StudioFS with the slow cache root and normal WinFSP file-cache policy.
2. Write a multi-GB file sequentially through a handle opened with
   `FILE_WRITE_THROUGH` or `FILE_NO_INTERMEDIATE_BUFFERING`.
3. In parallel, issue lightweight metadata/read probes against the mount.
4. Confirm write throughput degrades instead of hanging permanently, callback
   latency remains bounded by the local device, `write_through_calls` increases
   in `winfsp_write_path`, and ordinary read-only handles still benefit from
   read caching.
5. Repeat ordinary write/read and cold-read smoke checks after the run to verify
   the writeback and cold-read paths did not regress.

### Payload read regression gate

`.github/workflows/payload-read-regression.yml` automatically runs on PRs that
touch `crates/studiofs-cache/**`, `crates/studiofs-test-support/**`, `Cargo.toml`,
`Cargo.lock`, or the workflow itself. It also supports `workflow_dispatch`.
The hosted Windows job runs the read-advice regression and cache crate Clippy:

```powershell
cargo test -p studiofs-cache --lib runtime::file_payload_store::tests::windows_read_advice_does_not_read_large_payload_on_executor -- --exact --nocapture
cargo clippy -p studiofs-cache --all-targets -- -D warnings
```

The Windows regression calls advice on a current-thread Tokio runtime for a
64 MiB payload. It checks that advice neither reads through a cached handle nor
opens a new payload handle. It needs no WinFSP installation or live mount;
native mounted read validation remains a separate smoke check.

The hosted macOS job runs only these two focused checks:

```sh
cargo test -p studiofs-cache --lib runtime::file_payload_store::tests::unbuffered_reads_through_clones_overlap_at_platform_read -- --exact --nocapture
cargo test -p studiofs-cache --test payload_platform_api -- --nocapture
```

The overlap regression is macOS-only: it verifies two clone-backed reads enter
the platform read boundary before either returns. This is its only automatic
gate. The manually dispatched `rust.yml` macOS workspace tests also include it;
Windows and Linux do not execute this macOS-specific regression. The downstream
API test checks the public unbuffered-read interface and returned bytes.

### Retained Payload Handle Regressions

Run the whole cache crate when changing payload handle retention, because read
mode and cursor tests also observe the retained writer:

```powershell
cargo test -p studiofs-cache --lib
```

`staged_writer_handle_serves_single_and_batch_reads_without_cold_open` and
`staged_install_replaces_stale_handle_cached_by_racing_reader` cover handle reuse
and replacement on Windows. They do not exercise a live mount or Defender. The
mounted check is `mounted-worker-concurrency` with default Defender settings; see
the [cache limits](cache.md) for payloads that still need a cold open. Staging
file creation and renames are not covered by handle retention.

### CI smoke workflow

Smoke tests also run in the separate `.github/workflows/smoke.yml` workflow:

| Trigger | Behavior |
|---------|----------|
| `workflow_dispatch` | Manual run — all platforms |

The workflow runs independently of the main `rust.yml` pipeline and never
starts automatically.

See [docs/smoke-test-strategy.md](smoke-test-strategy.md) for the full
strategy document covering hosted vs self-hosted responsibilities.

## Doc/Test Name Sync Check

To ensure regression names in this document do not drift from code:

Windows:

```powershell
pwsh -File tools/check-doc-test-names.ps1
```

Linux / macOS:

```bash
sh tools/check-doc-test-names.sh
```

Both launchers call the same portable checker in
`tools/check-doc-test-names.py`; the PowerShell launcher delegates to the shell
launcher when it is run under PowerShell Core on Linux or macOS.

PowerShell one-liner with `.env` + proxy cleanup (recommended for infra tests):

```powershell
Get-Content .env | Where-Object { $_ -match '^\s*[^#].+=' } | ForEach-Object { $k,$v = $_.Split('=',2); Set-Item -Path "Env:$k" -Value $v }; Remove-Item Env:HTTP_PROXY,Env:HTTPS_PROXY,Env:ALL_PROXY -ErrorAction SilentlyContinue; $env:NO_PROXY='localhost,127.0.0.1,::1'; cargo test --workspace --all-targets -- --nocapture; if ($LASTEXITCODE -ne 0) { exit $LASTEXITCODE }; cargo test --workspace --all-targets -- --ignored --nocapture --test-threads=1
```

## Troubleshooting

### PG test failures
- Check `STUDIOFS_TEST_PG_DSN` correctness.
- Verify PostgreSQL is reachable and database `studiofs` can be created or already exists.
- Re-run single test with `--nocapture`.
- Prefer the documented `--test-threads=1` mode for ignored PG suite runs; the
  suite uses background poll/flush timing and is intentionally validated in
  single-threaded mode.

### S3 backend failures
- Validate endpoint/credentials/bucket.
- Ensure bucket permissions include create/read/write/delete.
- If process-level `HTTP_PROXY` / `HTTPS_PROXY` / `ALL_PROXY` is set, clear them for test runs.
- Keep `NO_PROXY` including `localhost,127.0.0.1,::1` (and your direct RustFS/S3 host if needed).

### Intermittent VFS crash-recovery failures
- `test_crash_recovery_replays_local_committed_block_before_metadata_flush` and
  `test_crash_recovery_replays_local_committed_block_before_remote_fetch` have shown
  non-deterministic failures during full-suite runs.
- Scope: platform support
- `--test-threads=1` can reduce noise for reproductions, but does not fully
  eliminate this flake pattern.

### Windows lock issues
- Close processes that hold files in `target/`.
- Re-run with `--test-threads=1`.
