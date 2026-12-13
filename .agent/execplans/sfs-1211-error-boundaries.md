# Preserve diagnostics and handle extreme IO inputs safely

Maintain this living plan under .agent/PLANS.md.

## Purpose and context

SFS-1211 covers PostgreSQL checkpoint reads in studiofs-meta/src/pg_engine/metadata_io.rs and safe Redis messages in shared_metadata/error.rs. Under crates/, studiofs-vfs/src/vfs/{io_ops,misc_ops}.rs handle read bounds and synchronous operations. studiofs-cache/src/cached_store.rs owns upload memory and writer capacity. studiofs-data/src/store.rs builds keys.

## Progress

- [x] 2026-12-13 UTC. Confirmed affected paths and contracts.
- [x] 2026-12-13 UTC. All nine regressions failed as expected, then passed with twelve neighboring tests.
- [x] 2026-12-13 UTC. Reproduced the Unicode compatibility failure with the initial ASCII guard, preserved valid keys and reran final checks.

## Milestones and concrete steps

From the repository root in PowerShell set $env:CARGO_TARGET_DIR = Join-Path (Get-Location) 'target/sfs1211'. Run cargo test -j 3 -p studiofs-meta -p studiofs-vfs -p studiofs-cache -p studiofs-data --lib --no-fail-fast sfs1211 before and after the edits. First prove the metadata boundary with a disconnected client and redacted operator messages. Then exercise maximal offsets, runtime admission, cache capacity and UTF-8 keys. Run cargo check and cargo clippy with the same packages and jobs, adding --all-targets -- -D warnings to Clippy. Run cargo fmt --all -- --check and git diff --check.

## Validation and acceptance

Expect unavailable transport errors, preserved row semantics and only the exact public library name exempt from token detection. Overflow must yield EOF or a typed writer error. A current-thread runtime must return an error without blocking. An oversized entry must leave unrelated bytes intact. Non-ASCII keys must be safe.

## Surprises & Discoveries

The writer already exposes OffsetTooLarge. A replacement too large to cache can leave stale bytes if simply skipped.

## Decision Log

Keep the public identifier exception local to redaction and preserve every other marker. Avoid nested runtimes and additional worker threads. Return OperationNotSupported in a current-thread runtime. Use checked UTF-8 slices to preserve every previously valid key, including objects whose IDs have a non-ASCII suffix.

## Interfaces, dependencies and recovery

Use the existing PostgreSQL classifier, VfsResult and writer errors. No schema or external service changes are needed. Tests can be rerun in the isolated target directory after interruption.

## Outcomes & Retrospective

All 21 focused tests passed on Windows (7 cache, 2 data, 4 metadata, 8 VFS). The closed PostgreSQL client uses an in-memory protocol handshake. The Redis diagnostic is checked directly. No live services, mounted IO or full suites were exercised. Formatting, check, all-target Clippy with warnings denied and diff whitespace checks passed.

Repeat the final focused run with

    cargo test -j 3 -p studiofs-meta -p studiofs-cache -p studiofs-data -p studiofs-vfs --lib --no-fail-fast sfs1211 -- redacted_backend_message_strips_dsns_and_secrets bootstrap_checkpoint_descriptor_rejects_invalid_invariants hot_upload_buffer_ writer_slice_rejects_write_when_rounded_capacity_exceeds_buffer_limit generic_object_lifecycle_uses_configured_data_prefix sync_namespace_ops_from_foreign_thread_run_on_mount_runtime ignored_entry_writes_preserve_synthetic_attr_size

Final revision records compatibility evidence and the focused validation boundary.
