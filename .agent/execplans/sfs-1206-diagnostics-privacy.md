# Protect diagnostics publication and Debug output (SFS-1206)

## Purpose / Big Picture

Keep credentials out of Debug output and allow readers to open a complete mount record while diagnostics and lifecycle state change.

## Progress

- [x] Trace foreground startup and add synthetic regression cases.
- [x] Redact Debug and serialize both publishers.
- [x] Run focused Windows checks and record limits.

## Surprises & Discoveries

The atomic JSON helper already sets mode 0600 before writing and handles Windows long paths. The typed status reader discards unknown fields on rewrite.

## Decision Log

Keep the monitor as the lock owner. Pass a synchronous publication callback to host startup. Keep extra fields in a private update representation.

## Context and Orientation

In crates/studiofs/src, cli/mount/session.rs starts the monitor before diagnostics/host.rs launches its server. Both update one instance-specific JSON record via cli/utils.rs. Redis request formatting lives in studiofs-meta/src/redis_engine/lua_library.rs.

## Plan of Work

Use allowlisted Debug fields, then share identity validation and atomic replacement between writers. Preserve best-effort attach startup.

## Concrete Steps

From the checkout root set CARGO_TARGET_DIR to its absolute target directory. Run cargo test -j 4 -p studiofs-meta --features redis --lib sfs1206 and cargo test -j 4 -p studiofs --bin studiofs sfs1206. Check both packages with Redis enabled and run Clippy on all targets with warnings denied.

## Validation and Acceptance

Synthetic plaintext and byte markers must disappear from ordinary and pretty Debug. Both updates must survive, stale writers must fail, and readers must see complete JSON.

## Idempotence and Recovery

Tests use disposable records. Repeat the filters after corrections. Failed replacement leaves the previous record intact.

## Interfaces and Dependencies

Use the existing publication mutex and atomic writer. Keep serde formats and released Lua bytes unchanged.

## Artifacts and Notes

Local build logs stay under target. The Windows CLI filter also includes
mount_record_status_update, write_json_file_atomically_replaces_file_beyond_windows_max_path,
prepared_mount_launch_publishes_live_diagnostics_and_supports_attach and
prepared_mount_launch_fails_open_when_diagnostics_start_fails with one test thread.
The Redis filter includes cas_and_s3_commands_order_arguments_for_their_scripts
and checksum_is_deterministic_sixteen_hex_digits.

## Outcomes & Retrospective

All four synthetic Debug regressions failed before redaction. The Windows
CLI passed nine focused cases and Redis passed three. The Unix-only
ProfileEndpoint definition and test were extracted verbatim and run separately
with rustc --edition 2024 --test on Windows, failing before and passing after
redaction. Formatting, cargo check and all-target Clippy with warnings denied passed for both packages with Redis enabled. Unix permissions and native mounted I/O remain untested.
