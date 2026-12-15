# Preserve timestamp contracts while replacing chrono (SFS-1155)

Maintain this living ExecPlan according to `.agent/PLANS.md`.

## Purpose and context

A 0.3.0 client must share snapshots and policy slots with supported 0.2.x clients.
Remove the unmaintained chrono and chrono-tz dependencies without RustSec ignores.
The original baseline was 6af39a8bb. The final branch starts at acc45fe58. In `crates/studiofs-meta/src/snapshot.rs`, a cut
identifies a volume, version and UTC instant. The daily policy maps wall-clock
time and a calendar date to a slot. PostgreSQL owns shared server time and
Redis stores decimal milliseconds. Local filesystem metadata keeps its numeric
representation. Background publication and foreground serving stay separate.

## Progress

- [x] (2026-12-15 01:46Z) Verified the four crates, snapshot policy contract and driver.
- [x] (2026-12-15 01:57Z) Captured current bytes and fixed-clock behavior on chrono.
- [x] (2026-12-15 02:05Z) Migrated all four crates. Checked Windows and WSL
  behavior, PostgreSQL range errors and all-target Clippy on Rust 1.95.
- [x] (2026-12-15 02:08Z) Revalidated on acc45fe58 with the two local commits.
- [x] (2026-12-15 02:08Z) Verified the lockfile, inventory and notice bundle.

## Decision Log

On 2026-12-15 the approved design selected Jiff 0.2.46, already resolved via
OpenDAL. Rust 1.95 and postgres-types 0.2.14 support it through
`tokio-postgres/with-jiff-0_2`. Jiff 1 lacks this driver feature. The time 0.3
alternative needs additional named-zone support. Use `Timestamp`, civil
`Date`, `Time`, `DateTime`, `SignedDuration` and standard durations directly.

Pin `jiff-tzdb = "=0.1.4"` and use its TZif bytes with `TimeZone::tzif`.
The 2025b rules match chrono-tz 0.10.4 on 0.2.5–0.2.8. Newer rules can
shift Vancouver's November 2026 schedule by an hour. Require exact spelling,
exclude Factory, default to UTC, skip gaps, take the earlier fold instant and
preserve latest-slot catch-up. Keep host-local trash dates independent.

## Plan of Work and interfaces

First add timestamp_contract fixtures to metadata, Redis, VFS, CLI and E2E,
plus a live PostgreSQL parameter/result test. Commit before switching the
workspace and four crate manifests. In snapshot and snapshot_ports preserve
the old 0/3/6/9 fractional digits, Z for serde and +00:00 for RFC3339 display.
Keep IDs at milliseconds. Use checked conversions for Jiff range limits.
In pg_engine and shared_metadata preserve nullable timestamps, date/time and
server clocks, with fallible row reads. In redis_engine use floor division
of nanoseconds for signed milliseconds. Keep SQL, schema, units and keys.

Port snapshot_mount cache sidecars and mtime fallback, snapshot_worker clocks
and retries, retained_views trash dates, CLI log dates, policy parsing, SigV4,
report names and pprof nanos, and E2E timestamps/run IDs. Regenerate the
reviewed inventory and record provenance in docs/legal/dependency-refresh-030-jiff.md.
The existing numeric inode/event formats and serving checkpoint need no edits.
Use the existing release gates for mixed clients and data safety. They do not
cover snapshot-policy handoff between releases. That check is required before
0.3.0 ships and has not run yet; see the SFS-1155 section in docs/tests.md.

## Concrete Steps and validation

Run at the repository root with Cargo output under target. Set only the local
test DSN for ignored PG tests, without logging its value. In WSL add --locked
after cargo test, run the four non-service commands with an ext4 target, and
generate both the all-feature metadata and reviewed inventory on Linux.

    cargo test -p studiofs-meta --features redis --lib -- snapshot::tests:: snapshot_policy::tests:: timestamp_contract catalog_entry_maps_a_ready_snapshot exclusive_lease_takeover
    cargo test -p studiofs-vfs --lib -- timestamp_contract persisted_last_used missing_last_used linux_profile_draft_trashinfo evaluator_reclaims worker_records_retryable
    cargo test -p studiofs --bin studiofs -- timestamp_contract snapshot_parser parses_daily_daemon default_report_path
    cargo test -p studiofs-e2e --lib -- timestamp_contract scenario_lifecycle_skips_unsupported_platform
    cargo test -p studiofs-meta --lib -- --ignored snapshot_timestamp_pg_round_trip policy_slot_claim_and_job_insert_are_one_transaction pg_session_port_returns_persisted_lease_expiry
    cargo +1.95.0 check -p studiofs-meta --features redis --tests --locked
    cargo +1.95.0 clippy -p studiofs-meta -p studiofs-vfs -p studiofs -p studiofs-e2e --all-targets --locked -- -D warnings
    cargo fmt --all -- --check
    git diff --check
    cargo tree -i chrono
    cargo tree -i chrono-tz
    cargo audit
    cargo metadata --locked --all-features --format-version 1 > target/sfs-1155-metadata.json
    python docs/legal/generate-rust-dependency-inventory.py --self-test
    python3 docs/legal/generate-rust-dependency-inventory.py --metadata target/sfs-1155-metadata.json
    cargo deny --locked check licenses
    python docs/legal/check-license-policy.py
    python docs/legal/generate-third-party-notices.py --self-test
    python docs/legal/generate-third-party-notices.py --output-dir target/license-compliance

Expect nonzero passing tests before and after, including -1 ns, fixed-width
fractions, PG microseconds around 2000, and Vancouver 09:00 mapping to 17:00Z
on 2026-11-15. Both reverse cargo tree lookups should find no package.

## Idempotence and recovery

Rerun the focused checks and regeneration safely. Keep the fixture commit as
the baseline. If a contract cannot be preserved, isolate the failing example
and refer the choice to the owner before proceeding with that part.

## Surprises & Discoveries

The worktree has no local .env. The primary checkout provides the PG test setting.
The PostgreSQL driver already truncates sub-microsecond values towards the
2000 epoch. The focused test verifies both signs and midnight-relative TIME.
The shared read helper uses try_get because PostgreSQL can return year 10000
and 24:00:00, both outside the respective Jiff ranges.

The main branch advanced to acc45fe58 during testing. Removing the CLI fs2
edge changes the inventory input hash. The two local commits were rebased before
generating the final review bundle. The resulting tree matched the independent
Git merge-tree calculation. Windows Cargo omitted getrandom 0.3.4 from filtered
Linux metadata despite listing it in the target tree. Generating on Linux
resolved the mismatch without changes to the generator or policy.

## Outcomes & Retrospective

Chrono baseline passed on Windows (42 metadata, 5 VFS, 8 CLI, 3 E2E) and
in WSL (9 CLI including pprof).

The three ignored PostgreSQL tests (`snapshot_timestamp_pg_round_trip`,
`policy_slot_claim_and_job_insert_are_one_transaction`,
`pg_session_port_returns_persisted_lease_expiry`) passed against the
configured `.env` service (`STUDIOFS_TEST_PG_DSN`, PostgreSQL 18 from
`tools/local-backend.py`) with `--test-threads=1`. An earlier attempt failed
while the service was not running; that run is not counted as evidence.

After the rebase, Windows passed 43 metadata, 5 VFS, 8 CLI and 3 E2E runner
tests. Linux under WSL passed 43 metadata, 5 VFS,
9 CLI and 3 E2E runner tests. A Windows build overlapping the rebase saw
transient chrono imports. The clean post-rebase rerun passed. Rust 1.95
check and Clippy, formatting and diff checks passed. Both reverse tree
queries returned exit 101 with no matching package. The audit returned
eleven allowed warnings on unrelated dependencies. License checks passed
with 669 third-party packages and zero unresolved notice evidence entries.
The reviewed lock hash and every package checksum match the generated inventory.

The tests cover Redis encodings without a live Redis service. Native macOS,
mounted and mixed-release checks remain with the release gates. No contract
failure requiring an owner decision was observed.

Revision 2026-12-15. Recorded the approved scope and compatibility checks.
Updated after migration to record PostgreSQL evidence and the inventory base change.
Updated after the rebase to record Linux inventory regeneration.
