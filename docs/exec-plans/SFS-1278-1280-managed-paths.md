# Keep namespace and maintenance identities consistent

Maintain this plan according to `.agent/PLANS.md`.

## Purpose and context

SFS-1278 and SFS-1280 cover portable component handling and volume ownership.
The entry rules in `docs/platform-bridges.md` apply to both ends of a rename.
The CLI uses the volume name as a directory component and the volume ID as
a cache component. A bucket marker records ownership by name and UUID across
metadata backends. Confirmation must still describe the volume owned at cleanup.

## Progress

- [x] 2026-12-25 14:11 UTC. Traced namespace, local format and marker checks.
- [x] 2026-12-25 14:17 UTC. Observed three failed CLI assertions in an
  interim Windows build. The current locked build stopped before compilation.
- [x] 2026-12-25 14:19 UTC. Added local ownership and payload prefix checks.
- [x] 2026-12-25 14:29 UTC. Observed the component and marker failures in the
  interim build and applied both checks. Formatting and diff checks passed.
- [x] 2026-12-25 17:51 UTC. Verified the current locked Linux run on the
  reviewed tree (48 distinct tests, check, strict Clippy and formatting).
- [x] 2026-12-25 17:59 UTC. Confirmed three failing assertions for admin
  deadlines, lost deletion replies and Redis client ID limits. All three
  passed after the fixes, followed by 57 distinct focused Linux tests.

## Plan of work and interfaces

In `crates/studiofs-vfs/src/vfs/namespace_ops.rs` use the existing component
validator consistently. In `crates/studiofs-data/src/store.rs` match marker
names to their keys and reuse the marker ID predicate for managed components.
In `crates/studiofs/src/cli/` validate the local identity before using it and
recheck the confirmed identity under the exclusive database handle in
`destroy.rs`. Keep local recovery independent of remote services.

## Concrete steps and validation

For the review follow-up, use pending and completed futures in the CLI and
in-memory restore rows in the Redis adapter. Run from the repository root.

    cargo test --locked --offline -j 2 -p studiofs-meta -p studiofs --lib --bin studiofs --no-fail-fast -- destroy_postgres_admin_steps_stop_at_their_deadline destroy_postgres_delete_reports_an_unconfirmed_commit restore_pages_check_client_id_bytes_only_for_replayed_events --test-threads=1

From the repository root run the following focused checks with the current
lock. Use only in-memory stores and test directories under `target/`. Check that empty
components, inconsistent names and changed identities are refused and matching
identities, Unicode names and cross-backend markers remain usable.

    cargo test --locked -j 2 -p studiofs-data -p studiofs-vfs -p studiofs --lib --bin studiofs --no-fail-fast -- namespace_operations_require_a_nonempty_component volume_marker_name_matches_its_bucket_entry read_live_mount_format_info_ destroy_rechecks_confirmed_local_identity_under_exclusive_ownership destroy_checks_payload_ownership_before_claiming_a_marker metadata_path_preserves_valid_volume_names prepare_volume_cache_runtime_scopes_layout_by_volume_uuid janitor_marker_guard_handles_live_and_dry_run_modes namespace_operations_reject_over_long_components_as_name_too_long --test-threads=1
    cargo check --locked -j 2 -p studiofs-data -p studiofs-vfs -p studiofs --lib --bin studiofs
    cargo clippy --locked -j 2 -p studiofs-data -p studiofs-vfs -p studiofs --lib --bin studiofs --no-deps -- -D warnings
    cargo fmt --check -p studiofs-data -p studiofs-vfs -p studiofs
    git diff --check

## Surprises and discoveries

The original Windows cache lacked ruzstd required by the Unix profiler lock.
The Linux cache resolved the unchanged lockfile offline.

## Decision log

2026-12-25. Keep the command deadline separate from payload cleanup and
report an unconfirmed PostgreSQL deletion without retrying it. Validate the
Redis wire limit in `restore_pages` before any Redis writes. PostgreSQL
stores text and does not impose that protocol limit on a local export.

2026-12-25. Only the current lock qualifies for acceptance. The initial
disposable Windows build under `target/native` used the previous profiler
lock from 73eba84e901ab0cbc910096f2b14c6debb37e58f. Its results are interim
diagnostics only. Project manifests and the actual lock remain untouched.

## Idempotence and recovery

Tests can be repeated with fresh disposable directories. No real mount,
maintenance command, shared service or user configuration is needed.

## Outcomes and retrospective

Windows interim diagnostics before fixes produced five distinct failed
assertions for an empty component, marker name, local mount header, confirmed
owner and payload ownership. The valid volume name control passed once.
The current lock could not resolve ruzstd for pyroscope 2.2.0 with the
environment's offline setting. Tests, check and Clippy stopped before
compilation. No post-change runtime result is available. No live mount or
service-backed scenario was run.

2026-12-25 review follow-up to 73fb6f4. Separate structural component checks
from destination portability rules. Preserve offline local recovery under
exclusive redb ownership. Recheck the confirmed directory and volume binding
and retain the PostgreSQL row locks or Redis fence through managed cleanup.
Check CLI volume identity before deriving paths or selecting a storage target.
Added ordinary fixture assertions for POSIX probes and unformatted recovery.
At that revision only formatting and diff checks ran on Windows.

2026-12-25 review follow-up to 0544226. Bound PostgreSQL destroy calls
individually so a slow lookup cannot prevent session shutdown. Validate
client IDs only for Redis events after the checkpoint. The Linux run passed
21 CLI, 15 metadata, 20 VFS and one data test, plus locked check, strict
all-target Clippy for those packages, formatting and diff checks. No live
service or native Windows qualification was attempted.
