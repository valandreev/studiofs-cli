# SFS-1140 redb ownership and read-only inspection

This living ExecPlan follows `.agent/PLANS.md`. Keep Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective current.

## Purpose / Big Picture

Operators can inspect a stopped cache with status, compatibility and upgrade dry-run without rewriting either redb file. A mount keeps exclusive ownership of its local databases. Contention, an incompatible lock protocol, repair-required storage and invalid data have distinct diagnostics.

## Progress

- [x] (2026-11-30) Recorded the clean checkout at `0a078148`, created the task branch, and checked the redb 5.0.0 documentation and installed source.
- [x] (2026-11-30) Reproduced the lost protocol mismatch with a real byte-range lock and made both metadata and payload-index opens fail closed.
- [x] (2026-11-30) Switched stopped status to read-only metadata and payload inspection. Added mixed-version, interrupted-close, CLI and shutdown checks.
- [x] (2026-11-30) Added the native release gate and verified the focused tests and warning gates on macOS.
- [ ] Observe the native Windows and Linux release jobs and mounted acceptance on a host with the required services.

## Surprises & Discoveries

The 0.2.5 audit found that status rewrote stopped metadata. Its payload usage and pending-upload paths also open the live cache runtime, which performs startup reconciliation. A verbose metadata failure can currently report a lock even when redb reports damaged storage. Metadata and cache opens both discarded read-only open errors before trying a writer. The protocol-lock regression failed before the fix with ordinary contention on the writable path. redb 4.4.0 read-only handles hold the range that redb 5.0.0 reserves for protocol generations. An exclusive writer in either version already prevents both readers and writers from opening the file. Redb reports a distinct mismatch when the new reader encounters the older read-only layout.

## Decision Log

Use the default redb exclusive writer. Separate a missing path and an actual redb repair request from all other probe errors. An existing database uses a writable open only when a writer was explicitly requested. Use the file backend to hold a real protocol generation range in regression tests. Pin redb 4.4.0 as a metadata test dependency to cover the two actual lock implementations and include its archive license files in release notices. Status reads PostgreSQL size through a bounded SELECT and shows live replication diagnostics from the mounted process when available.

## Outcomes & Retrospective

The local macOS run passed 40 focused tests. Process-level tests left stopped metadata and index bytes unchanged and reported contention and invalid data separately. The VFS shutdown check inspected both locks immediately while the runtime was still alive. The native Windows and Linux runs and service-backed mounted acceptance remain open. The local Docker daemon was unavailable.

## Context and Orientation

`crates/studiofs-meta/src/redb_engine.rs` owns metadata and its durability worker. Its `format.rs` module reads the format and upgrade facts. `crates/studiofs-cache/src/payload_index.rs` owns the local payload counters and dirty ordering. `crates/studiofs/src/cli/status.rs` reads these counters and mounted process diagnostics. Byte-range locks are operating-system locks over portions of a file that redb uses for cross-handle exclusion. Generation bytes let a reader detect a peer speaking an incompatible locking protocol.

## Plan of Work

Make metadata and payload-index writer preflights preserve lock and format errors. Use read-only redb transactions for status metadata and payload counts. Exercise second writers, older redb handles, snapshots, crash recovery and immediate reopen. Add the focused checks to the native release matrix.

## Concrete Steps

From the repository root, run the native ownership checks. The macOS run used the same commands with `--offline`.

    cargo test --locked -p studiofs-meta --lib sfs1140_
    cargo test --locked -p studiofs-cache --lib sfs1140_
    cargo test --locked -p studiofs --test redb_ownership sfs1140_
    cargo test --locked -p studiofs-vfs --lib shutdown_owns_epoch_retry_before_reopening_local_stores

These passed five, two, two and one tests respectively. The status unit filter passed 26 tests. Each of the metadata and payload compaction fixtures, read-only snapshot bootstrap and PostgreSQL worker shutdown regression passed one test. Warning-deny cargo check, Clippy with all targets of the four touched crates, formatting, workflow lint and strict release notice generation also passed.

## Validation and Acceptance

The probes must leave on-disk bytes unchanged. A live exclusive writer prevents an independent writer or reader. A repair-required file starts successfully only through an explicit writable recovery path. A retained worker releases its database references before shutdown returns to its caller.

## Idempotence and Recovery

Tests use fresh disposable databases under `target/`. They leave sealed fixture bytes unchanged. Re-run the focused tests on the native platform under test.

## Artifacts and Notes

The release and operator-facing evidence will be recorded in `docs/local-first-validation-matrix.md` and `docs/persisted-format-compatibility.md`.

## Interfaces and Dependencies

Use redb 5.0.0 `DatabaseError`, `Database`, `ReadOnlyDatabase` and `StorageBackend`. The old-version exclusion test uses redb 4.4.0 as a test-only dependency.

2026-11-30 update. The failing lock test established the cause of the unsafe
fallback. The implementation and macOS results are recorded above for native
release verification.
