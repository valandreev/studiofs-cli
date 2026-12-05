# Finish PostgreSQL Adapter Separation And Pass The No-Regression Gate (SFS-1039)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds.

This document is maintained in accordance with `.agent/PLANS.md` from the repository root. It builds on the checked-in predecessor plans `.agent/execplans/sfs-1035-replication-coordinator.md`, `.agent/execplans/sfs-1036-checkpoints-bootstrap-pruning.md`, `.agent/execplans/sfs-1037-lock-lease-notification.md`, and `.agent/execplans/sfs-1038-snapshot-janitor-lifecycle-policies.md`, and on `docs/adr/0019-backend-neutral-shared-metadata-protocol.md` and `docs/architecture/pg-metadata-inventory.md`.

## Purpose / Big Picture

StudioFS keeps mounted filesystem metadata in a local `redb` database and uses a shared metadata backend for bootstrap, replication, and coordination. Today that backend is PostgreSQL. The `studiofs-meta` crate holds the PostgreSQL adapter in `crates/studiofs-meta/src/pg_engine/`. The predecessor issues SFS-1034 through SFS-1038 moved the replication coordinator, checkpoints, leases, notifications, and lifecycle policies into backend-neutral modules under `crates/studiofs-meta/src/shared_metadata/`.

The CLI admin commands still talked to PostgreSQL directly. `studiofs init`, `discover`, `destroy`, `dump`, `load`, `compatibility`, `upgrade`, and `status` opened `tokio_postgres` connections in `crates/studiofs/src/cli/`, ran SQL there, and called `pg_engine` functions that take a PostgreSQL client. A future backend, such as Redis/Kvrocks, could not implement these commands without editing the CLI.

After this change, the CLI reaches shared metadata only through a backend-neutral administration port, `SharedMetadataAdminBackend` in `crates/studiofs-meta/src/shared_metadata/admin.rs`. The PostgreSQL implementation lives in `crates/studiofs-meta/src/pg_engine/admin.rs` with the same SQL text as before. The `studiofs` crate no longer lists `tokio-postgres` as a production dependency. A source-scan test fails if CLI production code names `tokio_postgres` or `pg_engine` again. A second scan test fails if the shared or domain modules of `studiofs-meta` reference the PostgreSQL driver or adapter. `docs/architecture/backend-adapter-guide.md` lists the files a third backend must implement and shows the layering in a Mermaid diagram.

PostgreSQL remains the default and only production backend. Persisted formats, the dump format, and CLI flags stay the same. Admin errors use redacted diagnostics. Observable proof: the focused CLI and metadata tests pass, the live PostgreSQL tests for init, discover, dump/load, destroy, and upgrade pass when `.env` provides `STUDIOFS_TEST_PG_DSN`, and `tools/test_successor/check_publication_statements.py` still reports exactly 14 statements for one file-payload publication batch.

## Progress

- [x] (2026-12-05) Recorded repository root `/Volumes/Storage/dev/studiofs`, branch `feature/sfs-1039-finish-postgresql-adapter-separation-and` (from `3911558b`), clean `git status`.
- [x] (2026-12-05) Audited the CLI production modules. Remaining direct PostgreSQL use: `init.rs`, `discovery.rs`, `destroy.rs`, `dump_load.rs`, `compatibility.rs`, `upgrade.rs`, `status.rs`. `volume_settings.rs`, `umeta.rs`, and `snapshot.rs` were already decoupled by SFS-1038. All `tokio_postgres::connect` calls in `janitor.rs` sit inside its `#[cfg(test)] mod tests`.
- [x] (2026-12-05) Wrote this ExecPlan.
- [x] (2026-12-05) Milestone 1 and 3 (`b5577916`): added `shared_metadata/admin.rs` (`SharedMetadataAdminBackend`, typed records, `SharedAdminError`), `pg_engine/admin.rs` (`PgMetadataAdminBackend`, SQL moved verbatim), the `lib.rs` factories, `open_janitor_remote_backend`, switched `redb_engine` counter imports to `shared_metadata::replication::local_state`, and added `shared_and_domain_modules_have_no_postgres_dependencies`.
- [x] (2026-12-05) Milestone 2 (`33a4c964`): routed `init`, `discover`, `destroy`, `dump`/`load`, `compatibility`, `upgrade`, and `status` through the port; `tokio-postgres` is a dev-dependency of `crates/studiofs`; `with_postgres_client` moved to the test-only `pg_test_schema.rs`; SQL-text unit tests moved to `pg_engine/admin.rs`; added `cli_production_code_has_no_postgres_driver_or_adapter_dependency` and `studiofs_binary_keeps_postgres_driver_out_of_production_dependencies`. Both new guards were red-checked by injecting a forbidden reference.
- [x] (2026-12-05) Milestone 4: wrote `docs/architecture/backend-adapter-guide.md` (Mermaid diagram, trait-to-file table, gates, parity measurements, remaining PostgreSQL surface); updated ADR 0019 §8/§10 and added §11, `pg-metadata-inventory.md` §3.1, `shared-metadata-protocol.md` §5, `docs/architecture.md`, `docs/architecture/README.md`.
- [x] (2026-12-05) Milestone 5: local and live PostgreSQL gates (see Outcomes).
- [x] (2026-12-05) Review round 1 (`81595c15`, `3a2fc911`, `3b0826dd`, plus this docs commit): redacting `Debug` and borrowed restore views; pre-SFS-1039 `init`/`destroy` error wording through `cli::utils::shared_admin_error`/`shared_admin_detail`; `umeta` uses `resolve_shared_metadata_dsn`; removed the unused `DestroyError::Join`; hardened both boundary scans (red-checked again); corrected the guide's default-body claim and listed the traits with defaults.
- [x] (2026-12-05) SFS-1019 forward matrix with PostgreSQL statement logging: 8/8 cells passed; `check_publication_statements.py` measured 14 statements per batch in both the `0.2.4` and `0.2.5` SQL-marker categories.
- [x] (2026-12-05) PR #1123 review round 2: preserved typed CLI errors and DSN resolution context, redacted direct admin failures, restored graceful destroy shutdown, made row decoding fallible, moved dump binding to the PostgreSQL adapter, hardened the metadata source scan, and updated the architecture evidence and regression register.
- [x] (2026-12-05) Updated the SFS-1142 harness to compare the candidate's reported release with the workspace package version. Added regression coverage for the release check and both CLI flags.
- [x] (2026-12-05) SFS-1142 passed all four mounted cells on macOS with published 0.2.5 and the clean 0.2.7 workspace candidate.
- [x] (2026-12-05) Tested release build `14cf4ae2` on macOS. The mounted smoke and crash/restart group passed 8/8, outage and takeover passed 4/4, and snapshot recovery, macFUSE smoke, janitor CLI and mounted SFEC authentication each passed 1/1. The focused SFS-357 commands passed 50 tests.
- [x] (2026-12-05) Compared clean release builds `3911558b` and `14cf4ae2` in six paired mounted trials and eight paired admin CLI trials. Every trial completed and cleanup passed.
- [x] (2026-12-05) Verified the source scan regression and committed the parser-based fix (`97c7670a`). The adapter-facing restore view streams counters and events directly from the dump, including during retained authority replay (`ad50ab0e`).
- [x] (2026-12-05) Added the default `postgres` feature and a CI compile check for adapter-free builds. The local engine, snapshot, DSN, and janitor factories returned typed refusals in the focused feature-off test.
- [x] (2026-12-05) Rebuilt the clean post-review candidate `f7b2e430955caeefcbc7cd597111cb97d934e48f`. Both compatibility matrices, the six mounted groups, all 50 focused encryption checks, and the focused local and live CLI checks passed.
- [x] (2026-12-06) Completed 12 alternating mounted pairs and eight paired admin trials against main `3911558b`. The performance evidence leaves the strict +5% ceiling unresolved. Verified removal of all run-owned containers, networks, volumes, mounts, and the temporary main worktree.

## Surprises & Discoveries

- Observation: a closure helper with a higher-ranked `for<'a> FnOnce(&'a mut dyn SharedMetadataAdminBackend)` signature cannot capture caller borrows of a shorter lifetime, so each CLI step opens the session, runs the call, and explicitly stops the transport task.
  Evidence: design choice made before compiling; the explicit form compiled without lifetime gymnastics.
- Observation: rustdoc resolves a file module's combined outer `///` and inner `//!` docs in the parent scope, so short intra-doc links to the module's own items fail.
  Evidence: `RUSTDOCFLAGS="-D warnings" cargo doc -p studiofs-meta --no-deps` reported `unresolved link to SharedMetadataAdminBackend` until the link used a full path or plain code span.

- Observation: the local PostgreSQL replication counter names (`LOCAL_PG_VERSION_COUNTER` and friends) already live in the neutral `shared_metadata/replication/local_state.rs`; `redb_engine` only imports them through the `pg_engine` re-export.
  Evidence: `rg -n "LOCAL_PG_VERSION_COUNTER" crates/studiofs-meta/src/shared_metadata/replication/local_state.rs` matches line 18.

- Observation: The original `run_compat_matrix.py --mixed-025-026` failed before any cell because its provenance check hardcoded `0.2.6` while the workspace declares `0.2.7`. The same version is present on `main` (`3911558b`).
  Evidence: `target/e2e-runs/sfs1039-mixed/report.json` records "binary provenance checks failed: successor client_release is not 0.2.6". The focused Rust report test also failed after changing its candidate fixture to 0.2.7 on the original validator.

## Decision Log

- 2026-12-06 (PR #1123 re-review P1): a build without the `postgres` feature that opens an unclean PostgreSQL cache must still record the local graph-repair marker before returning `PostgresSupportDisabled`. The writable open already ran redb auto-repair, so a later PostgreSQL-enabled open would see a clean file and trust stale local state. `mark_unclean_pg_local_graph` now uses only the neutral `local_state` counters and runs in both builds; regression test `postgres_disabled_build_marks_unclean_postgres_cache_before_refusing` was red before the fix.

- Decision: Add one object-safe trait, `SharedMetadataAdminBackend`, with boxed futures and no default method bodies, instead of one trait per command.
  Rationale: matches the SFS-1038 `SharedVolumeAdminBackend` pattern and ADR 0019 §3–§4, keeps one connection per CLI step, and gives a third backend one file to implement.
  Date/Author: 2026-12-05 / Claude
- Decision: Keep orchestration (ordering, prompts, timeouts, operator messages) in the CLI and move only the shared-metadata primitives behind the port. `dump` export and `load` restore stay single coarse calls because the restore must be one atomic transaction.
  Rationale: smallest behavior-preserving change; operator-facing error text and the per-step connection lifetime in `init` stay the same.
  Date/Author: 2026-12-05 / Claude
- Decision: Move `tokio-postgres` from `[dependencies]` to `[dev-dependencies]` in `crates/studiofs/Cargo.toml`.
  Rationale: the compiler then rejects any new production use; tests and `#[cfg(test)]` modules keep their PostgreSQL fixtures.
  Date/Author: 2026-12-05 / Claude
- Decision: Leave `pg_dsn.rs` and `pg_transport.rs` at the crate root and document them as part of the PostgreSQL adapter.
  Rationale: they are public paths used by test-support, e2e, and vfs tests and by the legal provenance inventory; moving them adds churn without changing the boundary.
  Date/Author: 2026-12-05 / Claude

- Decision: Reuse the redaction policy for legacy PostgreSQL diagnostics and keep direct admin statement errors to their operation and SQLSTATE. Keep the discovery wording.
  Rationale: ADR 0019 §7 protects server data crossing the port. Replication regressions rely on sanitized legacy diagnostics that retain the server message and code.
  Date/Author: 2026-12-05 / Codex
- Decision: Restore the graceful wait after `destroy` deletes the row and retain abort-and-join for the other commands. Bound the wait at 30 seconds in the CLI, matching the budget used by other shared metadata commands.
  Rationale: `main` awaited the connection and surfaced its errors, and the destroy path had no existing deadline. The adapter aborts the task if the close future is dropped.
  Date/Author: 2026-12-05 / Codex

- Decision (2026-12-05, Codex). Keep the baseline pinned to published v0.2.5. Read the expected successor version from the root Cargo.toml and record it in the mixed-release provenance. Require the candidate to report that exact version in the 0.2.x line above 0.2.5. Use `--mixed-baseline-workspace` for new invocations and retain `--mixed-025-026` as an alias.

- Decision (2026-12-05, Codex). Parse Rust modules to isolate inline test blocks. Use a borrowed, repeatable row source for dump restore. Compile the neutral replication policy with the driver disabled, preserving its internal helpers for adapter builds.

## Outcomes & Retrospective

The CLI guard reports 0 PostgreSQL references, down from 48 hits in 8 files at `3911558b` using its exact terms and exclusions. See the reproduction command in the [adapter guide](../../docs/architecture/backend-adapter-guide.md#4-parity-measurements-sfs-1039). The inline SQL count fell from 26 to 0. Shared and domain modules have 0 production references to `pg_engine::`, down from 10 lines in 4 files. The default `postgres` feature selects the adapter and its driver and TLS dependencies. CI uses `cargo check -p studiofs-meta --no-default-features --all-targets --locked` to compile the local engine and shared policies without the adapter. PostgreSQL factories in that build return a typed refusal. Persisted formats, the dump format, and CLI flags are unchanged. No publication, replication, or schema SQL was edited. The prior SFS-1019 forward matrix passed 8/8 and the checker counted 14 statements per batch in both SQL-marker categories.

Direct PostgreSQL admin failures report the operation and SQLSTATE or a fixed connection diagnostic. Typed errors such as `MetaError::UpgradeRequired` remain available to callers. `destroy` drops the client and waits for the connection task after `DELETE`, surfacing transport errors through its existing error category.

Review round 2 verified the inline test-module regression fails on the old scanner and passes with the updated scanner. The focused suites passed for PostgreSQL admin (7), shared metadata (102), metadata layout (5), baseline fixtures (2), and CLI architecture (56). The CLI unit filter passed 487 tests outside the sandbox, with 21 ignored. The sandbox run could not open local sockets. Both crate Clippy checks passed with warnings denied. After rebuilding the CLI, the ignored init and dump/load unit cases passed (9), as did the destroy integration target (10) and dump/load integration target (5) with ignored cases included. The `umeta` CLI filter passed 5 unit tests. The DSN unit filter passed 7 tests. The isolated live publication rollback test passed and retained the legacy SQLSTATE diagnostic. The statement checker rerun against the existing forward-matrix log counted 14 statements in each of its three classified batches.

The SFS-1142 run `sfs1039-mixed-r2` passed 4/4 on macOS with macFUSE and isolated PostgreSQL and RustFS. Its `forward-compat-matrix.json` records published 0.2.5, candidate 0.2.7, expected workspace release 0.2.7, and clean source commit `c40231a6`. It lists passing results for `existing_volume_preflight`, `two_way_read_write`, `checkpoint_and_warm_replay`, and `dirty_restart_and_convergence`.

The focused `cargo test -p studiofs-e2e --locked forward_compat_matrix` filter passed 11 tests. It checks the workspace release, rejects mismatched or unsupported releases, and retains dirty and synthetic build rejection. `python3 -m unittest tools.test_successor.test_run_compat_matrix tools.test_successor.test_build` passed 21 tests, including provenance from Cargo.toml and both spellings of the mixed flag. Cargo fmt, the diff check, and `cargo clippy -p studiofs-e2e --locked --all-targets -- -D warnings` passed.

The remaining macOS functional evidence is in the [SFS-1039 PostgreSQL no-regression gate](../../docs/tests.md#sfs-1039-postgresql-no-regression-gate-macos). PostgreSQL and RustFS came from disposable Compose stacks. Snapshot v2 recovered data from its captured cut and a new materializer took over an expired claim. The standalone janitor completed after PostgreSQL restart, and its live benchmark deleted 500 orphan objects across two runs while preserving all 500 referenced objects and all foreground objects. The focused encryption checks included live ciphertext and plaintext-cache validation. A mounted SFEC preflight detected ports occupied by the outage run, and the scenario passed on a separate port range.

All 16 admin cycles, including fresh-root discovery after restoration, passed. The five admin commands stayed within +5% at p50, p95 and p99. The 12 mounted benchmark trials passed, with no mount or handle leaks. Medium-file write median p95 and p99 were +11.0% and +31.7%, with the candidate slower in 4/6 pairs at both percentiles. Pooled write p99 moved in the opposite direction. Pseudo-random read median p99 was +23.3%, with both builds seeing intermittent slow samples and only +1.4% on the median paired comparison. The evidence leaves the strict mounted write-tail ceiling open.

Moving the dump format and `PgMetaEngine` wrapper behind neutral types is deferred until a second backend exists (see `docs/architecture/backend-adapter-guide.md` §5).

Lesson: per-step explicit open, operation, and shutdown keeps connection lifetimes identical to the old `with_postgres_client` helper and avoids higher-ranked closure lifetimes.

Final candidate `f7b2e430955caeefcbc7cd597111cb97d934e48f` passed SFS-1019
(8/8 with 14 publication statements per batch), SFS-1142 (4/4), the mounted
groups (8/8, 4/4 and four 1/1 runs), and 50 encryption checks. Formatting,
diff validation, Clippy for both crates, the adapter-free check and runtime
test, the default CLI and VFS check, and the requested focused tests passed.
The PostgreSQL CLI groups passed 9 unit tests, 10 destroy tests, and 5 dump/load
integration tests. The first isolated destroy run needed a pre-created RustFS
bucket. The retry passed after provisioning that fixture.

All 24 mounted benchmark trials completed. No percentile supported a >5%
regression after the Holm-adjusted paired tests, and several intervals extend
above +5%. The medium-file write p95 paired median was +9.2% with a 95%
interval of +2.1% to +19.3%. Its median was +16.6% when main ran first and
−13.5% when the candidate ran first. The corresponding p99 was −16.4%
(−30.7% to +6.8%). Pseudo-random read p99 was +2.2% (−44.7% to +112.4%).
The strict performance ceiling remains unverified. See
[final candidate runs](../../docs/tests.md#sfs-1039-postgresql-no-regression-gate-macos)
for command logs, run IDs, and the full table.

## Context and Orientation

The repository is a Rust 2024 workspace. The crates involved are:

`crates/studiofs-meta` holds metadata engines. `src/pg_engine.rs` plus `src/pg_engine/*.rs` is the PostgreSQL adapter: SQL text, `tokio_postgres` connections, advisory locks (`pg_advisory_xact_lock`), `LISTEN`/`NOTIFY`, schema DDL, and migrations. `src/pg_dsn.rs` resolves and creates the `studiofs` database; `src/pg_transport.rs` opens TLS-aware connections (`connect_studiofs_postgres`). `src/shared_metadata/` holds backend-neutral ports and policies; tests in `src/shared_metadata/tests.rs` already scan the `coordination/` and `lifecycle/` submodules for SQL. `src/lib.rs` is the composition root: factories such as `open_remote_snapshot_backend` and `open_shared_volume_admin_backend` decide which adapter to open.

`crates/studiofs` is the CLI binary. `src/cli/*.rs` implements subcommands. Before this change, `src/cli/init.rs` exported `with_postgres_client`, a helper that opened a `tokio_postgres::Client` for a closure; other modules used it.

A "port" is a Rust trait in `studiofs-meta` that names a shared-metadata operation without saying how it is stored. An "adapter" implements the port for one backend. The "composition root" is the code that picks the adapter, here `crates/studiofs-meta/src/lib.rs`.

Gates that must stay green: `tools/test_successor/check_publication_statements.py` (exactly 14 statements per file-payload publication batch), `crates/studiofs-meta/tests/pg_engine_test_layout.rs`, `crates/studiofs/tests/architecture_vocabulary_test.rs`, `crates/studiofs-meta/tests/baseline_fixture_manifest.rs`.

## Plan of Work

Milestone 1 creates `crates/studiofs-meta/src/shared_metadata/admin.rs` with the trait and typed records for dump/restore. `SharedAdminError::Operation` keeps an operation label and backend error code (SQLSTATE for PostgreSQL). The PostgreSQL adapter in `crates/studiofs-meta/src/pg_engine/admin.rs` owns `rebind_shared_volume_id` and the SQL moved verbatim from the CLI. The milestone adds factories `prepare_shared_metadata_dsn`, `connect_shared_metadata_admin`, `open_shared_metadata_admin`, and `validate_restore_schema_revisions` to `lib.rs`.

Milestone 2 rewrites the PostgreSQL sections of the seven CLI modules to call the port, keeps the CLI's public error types and messages, moves `with_postgres_client` into the test-only `pg_test_schema.rs`, moves SQL-text unit tests next to the moved SQL, demotes `tokio-postgres` to a dev-dependency, and adds `cli_production_code_has_no_postgres_driver_or_adapter_dependency` to `architecture_vocabulary_test.rs`.

Milestone 3 moves the PostgreSQL branch of `JanitorMetadataSession::open` into a `lib.rs` factory, switches `redb_engine` counter imports to `shared_metadata::replication::local_state`, and adds `shared_and_domain_modules_have_no_postgres_dependencies` to `pg_engine_test_layout.rs`.

Milestone 4 writes `docs/architecture/backend-adapter-guide.md` and updates ADR 0019, the inventory, and `docs/architecture.md`.

## Concrete Steps

From `/Volumes/Storage/dev/studiofs`:

    cargo fmt --all
    cargo check -p studiofs-meta --all-targets
    cargo check -p studiofs --all-targets
    cargo clippy -p studiofs-meta --all-targets -- -D warnings
    cargo clippy -p studiofs --all-targets -- -D warnings
    cargo test -p studiofs-meta --lib shared_metadata
    cargo test -p studiofs-meta --lib pg_engine::admin
    cargo test -p studiofs-meta --test pg_engine_test_layout
    cargo test -p studiofs-meta --test baseline_fixture_manifest
    cargo test -p studiofs --test architecture_vocabulary_test
    cargo test -p studiofs --bin studiofs cli::
    git diff --check

Live PostgreSQL (needs `STUDIOFS_TEST_PG_DSN` from `.env`, loaded without printing it):

    cargo build -p studiofs
    cargo test -p studiofs --bin studiofs -- --ignored --test-threads=1 cli::dump_load cli::init
    cargo test -p studiofs --test destroy_test --test dump_load_test -- --include-ignored --test-threads=1
    cargo test -p studiofs --bin studiofs cli::umeta -- --include-ignored
    python3 tools/test_successor/check_publication_statements.py ...

## Validation and Acceptance

The CLI guard finds zero production references to `tokio_postgres` or `pg_engine`. The CLI builds with `tokio-postgres` only in dev-dependencies. The shared and domain source scan finds no driver or adapter references. The PostgreSQL adapter builds by default. The no-default-features check compiles the shared modules with the PostgreSQL dependencies disabled. All listed gates pass where their required services are reachable.

## Idempotence and Recovery

All steps are source edits and tests. Live tests create and drop their own schemas. Re-running any command is safe.

## Artifacts and Notes

Commands run from `/Volumes/Storage/dev/studiofs` on this branch, all passing:

    cargo fmt --all -- --check; git diff --check
    cargo clippy -p studiofs-meta --all-targets -- -D warnings
    cargo clippy -p studiofs --all-targets -- -D warnings
    RUSTDOCFLAGS="-D warnings" cargo doc -p studiofs-meta --no-deps
    cargo test -p studiofs-meta --lib shared_metadata            -> 101 passed
    cargo test -p studiofs-meta --lib pg_engine::admin           -> 6 passed
    cargo test -p studiofs-meta --lib janitor                    -> 7 passed, 13 ignored
    cargo test -p studiofs-meta --test pg_engine_test_layout     -> 4 passed
    cargo test -p studiofs-meta --test baseline_fixture_manifest -> 2 passed
    cargo test -p studiofs --test architecture_vocabulary_test   -> 55 passed
    cargo test -p studiofs --bin studiofs cli::                  -> 486 passed, 21 ignored

Live PostgreSQL and S3 (`.env` loaded without printing it, `cargo build -p studiofs` first):

    cargo test -p studiofs --bin studiofs cli:: -- --ignored --test-threads=1   -> 21 passed
    cargo test -p studiofs --test destroy_test --test dump_load_test -- --include-ignored --test-threads=1   -> 10 + 5 passed
    cargo test -p studiofs --test snapshot_cli_test -- --include-ignored --test-threads=1   -> 5 passed
    cargo test -p studiofs-meta --lib janitor -- --ignored --test-threads=1   -> 13 passed

Review round 1 reruns (after `3b0826dd`):

    cargo clippy -p studiofs-meta / -p studiofs --all-targets -- -D warnings; RUSTDOCFLAGS="-D warnings" cargo doc -p studiofs-meta --no-deps
    cargo test -p studiofs-meta --lib shared_metadata            -> 102 passed
    cargo test -p studiofs-meta --test pg_engine_test_layout     -> 5 passed
    cargo test -p studiofs --test architecture_vocabulary_test   -> 56 passed
    cargo test -p studiofs --bin studiofs cli::                  -> 488 passed, 21 ignored
    cargo test -p studiofs --bin studiofs -- --ignored --test-threads=1 cli::dump_load cli::init   -> 9 passed
    cargo test -p studiofs --test destroy_test --test dump_load_test -- --include-ignored --test-threads=1   -> 10 + 5 passed
    STUDIOFS_E2E_COMPOSE_FILE="$PWD/target/sfs1039-stmt-compose.e2e.yml" python3 tools/test_successor/run_compat_matrix.py --run-id sfs1039-forward --retain always --port-range 36200-36219   -> Passed, 8/8 cells, source_dirty=false
    python3 -B tools/test_successor/check_publication_statements.py target/e2e-runs/sfs1039-forward/artifacts/docker/compose.log   -> exit 0, {"0.2.4": {"14": 2}, "0.2.5": {"14": 1}}
    python3 tools/test_successor/run_compat_matrix.py --mixed-025-026 --run-id sfs1039-mixed --retain always --port-range 36300-36319   -> Failed: provenance check "successor client_release is not 0.2.6" (pre-existing)

`target/sfs1039-stmt-compose.e2e.yml` is `docker/compose.e2e.yml` with `command: ["postgres", "-c", "log_statement=all", "-c", "log_parameter_max_length=0", "-c", "log_parameter_max_length_on_error=0"]` under `services.postgres`.

Mixed release rerun and final-HEAD forward commands after the PostgreSQL transport change.

    python3 tools/test_successor/run_compat_matrix.py --mixed-025-026 --run-id sfs1039-mixed-r2 --retain always --port-range 36300-36319    # Passed 4/4
    STUDIOFS_E2E_COMPOSE_FILE="$PWD/target/sfs1039-stmt-compose.e2e.yml" python3 tools/test_successor/run_compat_matrix.py --run-id sfs1039-forward-r2 --retain always --port-range 36200-36219
    python3 -B tools/test_successor/check_publication_statements.py target/e2e-runs/sfs1039-forward-r2/artifacts/docker/compose.log

The forward result is in `target/e2e-runs/sfs1039-forward-r2/artifacts/scenarios/mounted-forward-compat-matrix/forward-compat-matrix.json`. The checker must report exactly 14 statements per comparable batch in both SQL-marker categories.

## Interfaces and Dependencies

`crates/studiofs-meta/src/shared_metadata/admin.rs` defines `SharedMetadataAdminBackend` (see the file for the method list), `AdminFuture<'a, T>`, `SharedAdminError`, `SharedAdminOperationFailure`, `SharedVolumeExport`, `SharedVolumeRestore`, `SharedVolumeHead`, `SchemaComponentRecord`, and `rebind_shared_volume_id`. `crates/studiofs-meta/src/lib.rs` adds `prepare_shared_metadata_dsn`, `connect_shared_metadata_admin`, `open_shared_metadata_admin`, and `validate_restore_schema_revisions`. No new workspace dependency is added.
