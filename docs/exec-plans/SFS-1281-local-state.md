# Keep new StudioFS client state private and preserve shared access

Maintain this living ExecPlan under `.agent/PLANS.md` for SFS-1281 and SFS-1282.

## Purpose / Big Picture

New Unix client state should be private on creation. Shared files on Windows should remain accessible according to the StudioFS principal and inode access rules regardless of creator. The local Dashboard stays passwordless and read-only.

## Progress

- [x] (2026-12-25 13:37Z) Traced metadata creation, client directories, locks, settings, WinFSP descriptors and Dashboard routing from the local main revision.
- [x] (2026-12-25 13:41Z) Reproduced six Unix creation-mode differences using isolated fixtures.
- [x] (2026-12-25 13:45Z) Corrected the creation defaults and ran focused metadata, VFS, CLI and Dashboard tests.
- [x] (2026-12-25 13:47Z) Reviewed the diff. Package checks, all-target Clippy with warnings denied, formatting and whitespace checks passed.

## Surprises & Discoveries

The Windows adapter already uses a single descriptor for the mount. The VFS (virtual filesystem) resolves access rules by principal and ancestor. Dashboard requests already use a loopback listener with GET and HEAD. Discovery installs its staged database by hard link, so the original file mode follows it.

## Decision Log

On 2026-12-25 creation modes were limited to private state. This preserves existing directory permissions and avoids changing cache policy, access rules, IPC (local process communication), or the database format. The Unix redb path passes an open file to the library's standard FileBackend so redb keeps control of locking and initialization.

## Outcomes & Retrospective

Linux unit tests passed for the new creation modes, database reopen and locking, custom paths, read-only status collection, and ACL decisions. The VFS fixture uses different creator IDs and one reviewer principal. It verifies read-only and read-write opens. Windows is offline. A separate native check would require two identities with visibility of the same mount, a file created by one and read by the permitted collaborator, and confirmation that a StudioFS read-only grant remains effective. This remains unverified.

## Context and Orientation

The CLI in `crates/studiofs/src` creates the client directory tree and settings. The metadata engine in `crates/studiofs-meta/src/redb_engine.rs` opens a redb database, a local file containing metadata. The Windows bridge in `crates/studiofs-winfsp/src/context.rs` relies on the VFS for access decisions.

## Plan of Work

First exercise normal file creation in temporary directories, and characterize principal-based access in `crates/studiofs-vfs/src/vfs/acl.rs` with its unstarted fixture. Then use Unix creation modes in CLI helpers in `crates/studiofs/src/cli/utils.rs` and in the redb creation path. Apply helpers only to StudioFS state. Preserve ordinary opens and the existing read-only control surface.

## Concrete Steps

From the repository root, use an offline dependency cache and temporary files under target. Run the first three test commands to check creation defaults. The following commands include the regression controls.

    export CARGO_NET_OFFLINE=true CARGO_BUILD_JOBS=2 CARGO_PROFILE_TEST_DEBUG=0 CARGO_PROFILE_DEV_DEBUG=0
    export CARGO_TARGET_DIR="$PWD/target" TMPDIR="$PWD/target/tmp" STUDIOFS_CLIENT_ROOT="$PWD/target/synthetic-client" XDG_CONFIG_HOME="$PWD/target/synthetic-config"
    mkdir -p "$TMPDIR"
    cargo test --locked --offline -j 2 -p studiofs --bin studiofs private_state_
    cargo test --locked --offline -j 2 -p studiofs-meta --lib private_state_
    cargo test --locked --offline -j 2 -p studiofs --bin studiofs -- discover_installs_checkpoint_without_opening_runtime_engine client_root_scopes_default_investigation_store_dir
    cargo test --locked --offline -j 2 -p studiofs-meta --lib -- private_state_ test_open_meta_engine_missing_file_creates_redb redb_access_writable_open_initializes_a_zero_byte_file_left_by_an_interrupted_create redb_access_writer_excludes_other_handles_then_snapshot_reopens
    cargo test --locked --offline -j 2 -p studiofs-vfs --lib -- shared_file_access_follows_principal readdir_batch_inherits_parent_and_prefers_principal_over_wildcard
    cargo test --locked --offline -j 2 -p studiofs --bin studiofs -- private_state_ discover_installs_checkpoint_without_opening_runtime_engine client_root_scopes_default_investigation_store_dir client_root_env_scopes_metadata_mounts_and_logs settings_persists_payload_limits_in_toml mount_plan_default_cache_tracks_client_root_metadata_dir mount_plan_allow_other_prefers_cli_over_saved_default store_restricts_permissions_for_directories_and_files try_acquire_mount_lock_file_reports_contention pid_file_write_read_remove pid_file_overwrite mutating_requests_require_current_controller_lease
    cargo test --locked --offline -j 2 -p studiofs --bin studiofs dashboard_lists_known_volumes_without_any_mount
    cargo check --locked --offline -j 2 -p studiofs -p studiofs-meta -p studiofs-vfs
    cargo clippy --locked --offline -j 2 -p studiofs -p studiofs-meta -p studiofs-vfs --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --check

## Validation and Acceptance

The creation tests should demonstrate the difference under a standard Unix umask. New private directories request 0700 and files request 0600. Existing paths keep their modes. Equal rules give equal access to files from different creators. Check the affected packages and run Clippy, formatting and git diff --check. Use only synthetic current-format tests.

## Idempotence and Recovery

Each test owns a disposable directory. Rerun the focused command after a correction. No existing client state needs migration.

## Artifacts and Notes

With umask 0022, the three initial commands reported 3, 1 and 2 failed assertions respectively. New directories had mode 0755 and files had mode 0644. After the change, 4 metadata tests, 2 VFS tests, 14 CLI tests and 1 Dashboard test passed. The sandbox initially denied binding loopback, so the Dashboard test was rerun alone with loopback permission using the compiled test binary and `--exact dashboard::tests::dashboard_lists_known_volumes_without_any_mount`. No native mount or external service was used.

## Interfaces and Dependencies

Use Rust standard filesystem builders with Unix extensions where applicable and the existing redb library. Preserve the public API.

Updated on 2026-12-25 to capture the creation-mode evidence and the boundary of the Windows verification.
