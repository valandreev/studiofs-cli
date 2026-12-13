# SFS-1213 Independent foreground progress

## Purpose and context

Cache admission, upload pins, CLI futures and FUSE open replies must make progress while unrelated work waits for I/O. Run from the repository root on branch t3/sfs-1213-io-contention.

## Progress

- [x] (2026-12-13 11:16 UTC) Verified issue and the four lock sites.
- [x] (2026-12-13 11:21 UTC) Reproduced all six failures on the original implementations.
- [x] (2026-12-13 11:22 UTC) Changed maintenance publication, first/final pin transitions, shared runtime access and FUSE queues.
- [x] (2026-12-13 11:28 UTC) Completed focused tests, formatting, all-target checks, Clippy and whitespace review.
- [x] (2026-12-13 11:36 UTC) Reproduced the diagnostics runtime mismatch, separated blocking-pool dispatch, and corrected the VFS pin lock order documentation.
- [x] (2026-12-13 11:40 UTC) Verified seven focused tests and both packages' formatting, all-target checks and Clippy.

## Surprises and Discoveries

Eight locally uploaded rows caused eight extra lookup transactions. The first sampler could not acquire the diagnostics mutex. Unrelated pin and inode operations timed out. A second runtime caller could not release the first, and LocalSet rejected block_in_place even on a multi-thread runtime.

## Decision Log

2026-12-13, Codex. Use the existing scoped thread for nested calls because runtime flavor cannot distinguish LocalSet. This costs a thread per nested call when the caller context is unknown.

2026-12-13, Codex review follow-up. The diagnostics transport already dispatches synchronous requests through spawn_blocking. Scratch promotion and cleaning use Handle::current().block_on there so the mount owns spawned tasks and the calling pool thread drives the borrowing future. Keep the general bridge for async workers and LocalSet where blocking in place can deadlock or panic.

2026-12-13, Codex. Use 32 map shards and allocate a condition variable only when an inode has a waiting ticket. The cache runtime already revalidates origin and pins under mutation gates. Keep that check and the access-order index unchanged. Process one logical pin stripe at a time, always before backend gates. Keep the eviction owner while publishing a complete diagnostics snapshot. Preserve FIFO ticket order with inode-local wakeups.

## Plan of work and interfaces

In crates/studiofs-cache/src/disk_pressure.rs and payload_index.rs carry decoded origin and work on a private maintenance snapshot. In cached_store.rs preserve first/last pin semantics. In crates/studiofs/src/runtime_bridge.rs share Runtime directly. In crates/studiofs-bridge/src/fuse_open_reply.rs separate map shards and condition variables. No storage format or service changes.

## Concrete steps and acceptance

Set $env:CARGO_TARGET_DIR=Join-Path $PWD 'target/sfs1213'. Run cargo test -j 3 -p studiofs --bin studiofs runtime_bridge and cargo test -j 3 -p studiofs-cache -p studiofs-bridge --lib sfs1213. Expect bounded progress under paused operations and correct release. Repeat focused checks after changes.

## Validation and Acceptance

Run these commands from the root with the isolated target above. The cache checks cover snapshot availability, bounded scans, pin counts and independent transitions. Bridge checks cover FIFO, rollback, poison recovery and separate wakeups. CLI checks cover concurrent access, a current-thread runtime, LocalSet, a single worker and blocking-pool thread and child runtime identity.

    cargo test -j 3 -p studiofs-cache --lib -- disk_pressure sfs752 sfs1213 double_pin pressure_maintenance_does_not_evict sfs891_storage_stats
    cargo test -j 3 -p studiofs-bridge --lib fuse_open_reply
    cargo test -j 3 -p studiofs --bin studiofs -- runtime_bridge scratch_promote_ipc_enforces_auth_read_only_and_promotes_scratch_path mounted_scratch_commands_work_over_control_api
    cargo fmt --check -p studiofs -p studiofs-vfs
    cargo check -j 3 -p studiofs -p studiofs-vfs --all-targets
    cargo clippy -j 3 -p studiofs -p studiofs-vfs --all-targets -- -D warnings
    cargo fmt --check -p studiofs-cache -p studiofs-bridge -p studiofs
    cargo check -j 3 -p studiofs-cache -p studiofs-bridge -p studiofs --all-targets
    cargo clippy -j 3 -p studiofs-cache -p studiofs-bridge -p studiofs --all-targets -- -D warnings
    git diff --check

## Idempotence and Recovery

Rerun with the same isolated target. Logs stay under target/sfs1213. Revert this task commit to restore the original synchronization.

## Outcomes and retrospective

Review follow-up for PR #1185. With a healthy previous sample and eviction blocked on the payload mutation gate, scratch admission accepted a write below the reserve. Publish the new pressure sample before scanning, then publish the final outcome after reclamation. The regression checks rejection during the blocked pass and admission after confirmed recovery.

All 46 cache, 9 bridge and 3 CLI tests passed. Formatting, check and Clippy for all three packages passed. No mounted, remote-service, benchmark or full-suite validation was run.

## Artifacts and Notes

The isolated target contains cli-red.log and cache-red.log for the six original failures, green.log for CLI, green-final.log for cache and bridge, and check.log and clippy.log for static checks.

Revision 2026-12-13. Recorded the LocalSet failure, the nested-call decision and final validation after expanding cross-stripe and same-shard coverage.

Revision 2026-12-13, review follow-up. In review-red.log the spawned task ran on runtime Id(5) instead of the mount's Id(2). After switching both live scratch callbacks to the blocking-pool helper, all five bridge tests and both IPC/control API tests passed (review-green.log). The studiofs and studiofs-vfs all-target checks and Clippy passed (review-check.log and review-clippy.log). These fixture tests do not exercise a native filesystem mount.
