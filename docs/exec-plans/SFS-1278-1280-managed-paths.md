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
- [ ] Run the current locked tests, check and Clippy in CI.

## Plan of work and interfaces

In `crates/studiofs-vfs/src/vfs/namespace_ops.rs` use the existing component
validator consistently. In `crates/studiofs-data/src/store.rs` match marker
names to their keys and reuse the marker ID predicate for managed components.
In `crates/studiofs/src/cli/` validate the local identity before using it and
recheck the confirmed identity under the exclusive database handle in
`destroy.rs`. Keep local recovery independent of remote services.

## Concrete steps and validation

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

The local registry lacks ruzstd required by the current Unix profiler lock.

## Decision log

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
Compilation, tests and Clippy remain UNVERIFIED. Only formatting and diff
checks are in scope for this revision.
