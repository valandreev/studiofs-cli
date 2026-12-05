# Finish PostgreSQL Adapter Separation And Pass The No-Regression Gate (SFS-1039)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds.

This document is maintained in accordance with `.agent/PLANS.md` from the repository root. It builds on the checked-in predecessor plans `.agent/execplans/sfs-1035-replication-coordinator.md`, `.agent/execplans/sfs-1036-checkpoints-bootstrap-pruning.md`, `.agent/execplans/sfs-1037-lock-lease-notification.md`, and `.agent/execplans/sfs-1038-snapshot-janitor-lifecycle-policies.md`, and on `docs/adr/0019-backend-neutral-shared-metadata-protocol.md` and `docs/architecture/pg-metadata-inventory.md`.

## Purpose / Big Picture

StudioFS keeps mounted filesystem metadata in a local `redb` database and uses a shared metadata backend for bootstrap, replication, and coordination. Today that backend is PostgreSQL. The `studiofs-meta` crate holds the PostgreSQL adapter in `crates/studiofs-meta/src/pg_engine/`. The predecessor issues SFS-1034 through SFS-1038 moved the replication coordinator, checkpoints, leases, notifications, and lifecycle policies into backend-neutral modules under `crates/studiofs-meta/src/shared_metadata/`.

The CLI admin commands still talked to PostgreSQL directly. `studiofs init`, `discover`, `destroy`, `dump`, `load`, `compatibility`, `upgrade`, and `status` opened `tokio_postgres` connections in `crates/studiofs/src/cli/`, ran SQL there, and called `pg_engine` functions that take a PostgreSQL client. A future backend, such as Redis/Kvrocks, could not implement these commands without editing the CLI.

After this change, the CLI reaches shared metadata only through a backend-neutral administration port, `SharedMetadataAdminBackend` in `crates/studiofs-meta/src/shared_metadata/admin.rs`. The PostgreSQL implementation lives in `crates/studiofs-meta/src/pg_engine/admin.rs` with the same SQL text as before. The `studiofs` crate no longer lists `tokio-postgres` as a production dependency. A source-scan test fails if CLI production code names `tokio_postgres` or `pg_engine` again. A second scan test fails if the shared or domain modules of `studiofs-meta` reference the PostgreSQL driver or adapter. `docs/architecture/backend-adapter-guide.md` lists the files a third backend must implement and shows the layering in a Mermaid diagram.

Nothing user-visible changes: PostgreSQL stays the default and only production backend, the persisted format and dump format are unchanged, and the CLI flags and output stay the same. Observable proof: the focused CLI and metadata tests pass, the live PostgreSQL tests for init, discover, dump/load, destroy, and upgrade pass when `.env` provides `STUDIOFS_TEST_PG_DSN`, and `tools/test_successor/check_publication_statements.py` still reports exactly 14 statements for one file-payload publication batch.

## Progress

- [x] (2026-12-05) Recorded repository root `/Volumes/Storage/dev/studiofs`, branch `feature/sfs-1039-finish-postgresql-adapter-separation-and` (from `3911558b`), clean `git status`.
- [x] (2026-12-05) Audited the CLI production modules. Remaining direct PostgreSQL use: `init.rs`, `discovery.rs`, `destroy.rs`, `dump_load.rs`, `compatibility.rs`, `upgrade.rs`, `status.rs`. `volume_settings.rs`, `umeta.rs`, and `snapshot.rs` were already decoupled by SFS-1038. All `tokio_postgres::connect` calls in `janitor.rs` sit inside its `#[cfg(test)] mod tests`.
- [x] (2026-12-05) Wrote this ExecPlan.
- [x] (2026-12-05) Milestone 1 and 3 (`b5577916`): added `shared_metadata/admin.rs` (`SharedMetadataAdminBackend`, typed records, `SharedAdminError`), `pg_engine/admin.rs` (`PgMetadataAdminBackend`, SQL moved verbatim), the `lib.rs` factories, `open_janitor_remote_backend`, switched `redb_engine` counter imports to `shared_metadata::replication::local_state`, and added `shared_and_domain_modules_have_no_postgres_dependencies`.
- [x] (2026-12-05) Milestone 2 (`33a4c964`): routed `init`, `discover`, `destroy`, `dump`/`load`, `compatibility`, `upgrade`, and `status` through the port; `tokio-postgres` is a dev-dependency of `crates/studiofs`; `with_postgres_client` moved to the test-only `pg_test_schema.rs`; SQL-text unit tests moved to `pg_engine/admin.rs`; added `cli_production_code_has_no_postgres_driver_or_adapter_dependency` and `studiofs_binary_keeps_postgres_driver_out_of_production_dependencies`. Both new guards were red-checked by injecting a forbidden reference.
- [x] (2026-12-05) Milestone 4: wrote `docs/architecture/backend-adapter-guide.md` (Mermaid diagram, trait-to-file table, gates, parity measurements, remaining PostgreSQL surface); updated ADR 0019 §8/§10 and added §11, `pg-metadata-inventory.md` §3.1, `shared-metadata-protocol.md` §5, `docs/architecture.md`, `docs/architecture/README.md`.
- [x] (2026-12-05) Milestone 5: local and live PostgreSQL gates (see Outcomes).
- [x] (2026-12-05) Review round 1 (`81595c15`, `3a2fc911`, `3b0826dd`, plus this docs commit): redacting `Debug` and borrowed restore views; pre-SFS-1039 `init`/`destroy` error wording through `cli::utils::shared_admin_error`/`shared_admin_detail`; `umeta` uses `resolve_shared_metadata_dsn`; removed the unused `DestroyError::Join`; hardened both boundary scans (red-checked again); corrected the guide's default-body claim and listed the traits with defaults.
- [x] (2026-12-05) SFS-1019 forward matrix with PostgreSQL statement logging: 8/8 cells passed; `check_publication_statements.py` measured 14 statements per batch for v0.2.4 and 0.2.5.
- [ ] SFS-1142 `--mixed-025-026` cannot pass on this workspace: the runner's provenance check requires the successor `client_release` to be `0.2.6`, but the workspace version is `0.2.7` on `main` too. Not caused by this branch.

## Surprises & Discoveries

- Observation: a closure helper with a higher-ranked `for<'a> FnOnce(&'a mut dyn SharedMetadataAdminBackend)` signature cannot capture caller borrows of a shorter lifetime, so each CLI step opens the session, runs the call, and awaits `close()` explicitly.
  Evidence: design choice made before compiling; the explicit form compiled without lifetime gymnastics.
- Observation: rustdoc resolves a file module's combined outer `///` and inner `//!` docs in the parent scope, so short intra-doc links to the module's own items fail.
  Evidence: `RUSTDOCFLAGS="-D warnings" cargo doc -p studiofs-meta --no-deps` reported `unresolved link to SharedMetadataAdminBackend` until the link used a full path or plain code span.

- Observation: the local PostgreSQL replication counter names (`LOCAL_PG_VERSION_COUNTER` and friends) already live in the neutral `shared_metadata/replication/local_state.rs`; `redb_engine` only imports them through the `pg_engine` re-export.
  Evidence: `rg -n "LOCAL_PG_VERSION_COUNTER" crates/studiofs-meta/src/shared_metadata/replication/local_state.rs` matches line 18.

- Observation: `run_compat_matrix.py --mixed-025-026` fails before any cell runs because `crates/studiofs-e2e/src/scenario/workloads/forward_compat_matrix/mixed_release.rs:247` requires `client_release == "0.2.6"`, and the workspace `Cargo.toml` is `0.2.7` on `main` (`3911558b`) as well.
  Evidence: `target/e2e-runs/sfs1039-mixed/report.json`: "binary provenance checks failed: successor client_release is not 0.2.6". This branch changes no e2e, tools, or version files.

## Decision Log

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

## Outcomes & Retrospective

The CLI admin commands reach shared metadata only through `SharedMetadataAdminBackend`. CLI production code has 0 PostgreSQL references and 0 inline SQL statements, down from 46 references and 26 statements in 7 files. Shared and domain modules have 0 `pg_engine::` production references, down from 10 lines in 4 files. `lib.rs` is the only shared code that names the adapter. Persisted formats, the dump format, CLI flags, and operator messages are unchanged. No publication, replication, or schema SQL was edited, so the 14-statement publication batch is structurally unchanged. The SFS-1019 forward matrix passed 8/8 and the live statement count is 14 for both releases.

Small observable differences: `init` and `destroy` render `<operation> failed: <backend detail>` with one label, as before SFS-1039. The detail now uses the adapter's redacted form (`<message> (sqlstate=<code>)` for statements PostgreSQL rejected) instead of the raw driver text. `destroy` aborts the connection task after a successful `DELETE` instead of awaiting a graceful close; the delete is already committed by then.

Remaining work: the SFS-1142 mixed matrix needs its harness updated for the 0.2.7 workspace (pre-existing on `main`); move the dump format and `PgMetaEngine` wrapper behind neutral types when a second backend exists (see `docs/architecture/backend-adapter-guide.md` §5).

Lesson: per-step explicit open/run/close keeps connection lifetimes identical to the old `with_postgres_client` helper and avoids higher-ranked closure lifetimes.

## Context and Orientation

The repository is a Rust 2024 workspace. The crates involved are:

`crates/studiofs-meta` holds metadata engines. `src/pg_engine.rs` plus `src/pg_engine/*.rs` is the PostgreSQL adapter: SQL text, `tokio_postgres` connections, advisory locks (`pg_advisory_xact_lock`), `LISTEN`/`NOTIFY`, schema DDL, and migrations. `src/pg_dsn.rs` resolves and creates the `studiofs` database; `src/pg_transport.rs` opens TLS-aware connections (`connect_studiofs_postgres`). `src/shared_metadata/` holds backend-neutral ports and policies; tests in `src/shared_metadata/tests.rs` already scan the `coordination/` and `lifecycle/` submodules for SQL. `src/lib.rs` is the composition root: factories such as `open_remote_snapshot_backend` and `open_shared_volume_admin_backend` decide which adapter to open.

`crates/studiofs` is the CLI binary. `src/cli/*.rs` implements subcommands. Before this change, `src/cli/init.rs` exported `with_postgres_client`, a helper that opened a `tokio_postgres::Client` for a closure; other modules used it.

A "port" is a Rust trait in `studiofs-meta` that names a shared-metadata operation without saying how it is stored. An "adapter" implements the port for one backend. The "composition root" is the code that picks the adapter, here `crates/studiofs-meta/src/lib.rs`.

Gates that must stay green: `tools/test_successor/check_publication_statements.py` (exactly 14 statements per file-payload publication batch), `crates/studiofs-meta/tests/pg_engine_test_layout.rs`, `crates/studiofs/tests/architecture_vocabulary_test.rs`, `crates/studiofs-meta/tests/baseline_fixture_manifest.rs`.

## Plan of Work

Milestone 1 creates `crates/studiofs-meta/src/shared_metadata/admin.rs` with the trait, typed records for dump/restore, a typed `SharedAdminError` that keeps an operation label and the backend error code (SQLSTATE for PostgreSQL) but no backend text, and `rebind_shared_volume_id`. It creates `crates/studiofs-meta/src/pg_engine/admin.rs` with `PgMetadataAdminBackend`, moving the SQL from the CLI verbatim, and adds factories `prepare_shared_metadata_dsn`, `connect_shared_metadata_admin`, `open_shared_metadata_admin`, and `validate_restore_schema_revisions` to `lib.rs`.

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

    cargo test -p studiofs --bin studiofs cli:: -- --ignored --test-threads=1
    python3 tools/test_successor/check_publication_statements.py ...

## Validation and Acceptance

Acceptance: CLI production code has no `tokio_postgres` or `pg_engine` reference (guard test passes, and `cargo check -p studiofs` passes with `tokio-postgres` only in dev-dependencies); shared/domain modules have no PostgreSQL references (boundary test passes); all listed gates pass; live PostgreSQL CLI tests pass where the service is reachable.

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

## Interfaces and Dependencies

`crates/studiofs-meta/src/shared_metadata/admin.rs` defines `SharedMetadataAdminBackend` (see the file for the method list), `AdminFuture<'a, T>`, `SharedAdminError`, `SharedAdminOperationFailure`, `SharedVolumeExport`, `SharedVolumeRestore`, `SharedVolumeHead`, `SchemaComponentRecord`, and `rebind_shared_volume_id`. `crates/studiofs-meta/src/lib.rs` adds `prepare_shared_metadata_dsn`, `connect_shared_metadata_admin`, `open_shared_metadata_admin`, and `validate_restore_schema_revisions`. No new workspace dependency is added.
