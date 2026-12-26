# Observe a queued upload during mounted publication waits

## Purpose / Big Picture

While RustFS is stopped, a caller should see a queued upload until timeout
or a sticky failure. A sticky error is one the mount records against an inode
after the upload scheduler returns an error. ADR 0016 requires exit 4 then.

## Progress

- [x] (2026-12-26 19:49Z) Reproduced scenario 64 on Linux FUSE with PostgreSQL.
- [x] (2026-12-26 19:55Z) Verified the reason regression and adjusted the writer. The rebuilt scenario now passes outage-timeout.
- [x] (2026-12-26 19:59Z) Verified the same wait reaches zero gap and then a new gap of seven.
- [x] (2026-12-26 20:04Z) Reproduced missing parent timestamps in a metadata test and verified the first publication fix.
- [x] (2026-12-26 20:07Z) Passed scenario 64 and cleanup with the rebuilt debug binaries, plus all focused controls.

## Surprises & Discoveries

Four attempts with 200, 400 and 800 ms delays exhausted before the nine
second timeout. With a larger retry budget the original binary timed out
but reported publishing_metadata while both payloads were still queued.
The VFS test barrier_requires_later_finalize_even_if_initial_cursor_passed
failed with PublishingMetadata instead of Uploading, then passed with queue
evidence. The rebuilt mounted timeout showed exit 2 and both files pending.

An unpublished suffix stays replayable. The initial gap held at 11 even
after pending metadata operations reached zero. An empty directory outside
the tree provided a visible last operation. After acknowledgement of that
prefix, the file names were published but both parent directories remained
local. Only mtime and ctime differed between local and base directory rows.

## Decision Log

On 2026-12-26 keep sticky failure precedence and all success conditions.
Use the mounted queue as phase evidence for the captured content epoch
(the recorded file version). Give only the test writer time to observe retries.

Use a visible directory before each upload-only capture to exercise an actual
zero gap. Keep all recursive checks. Include a hidden parent timestamp update
when publishing the first name, only for newer paired times with all other
fields equal to the base. Never clear an overlay to force a synced result.

## Context and Orientation

In crates/studiofs-vfs/src/vfs/path_status/barrier.rs, Snapshot::evaluate
checks shared acknowledgement and file finalization. A local lifecycle row
can still read LocalOnly during a queued upload. In
crates/studiofs-e2e/src/scenario/workloads/path_sync.rs, publication stops
RustFS and requires a timeout and a separate live capture before recovery.
In crates/studiofs-meta/src/shared_metadata/replication/remote_apply.rs the
projection hides a parent SetAttr immediately before a hidden file AddEntry.
The journal can acknowledge both when a later directory is published.

## Plan of Work

Extend tests/subtree_barrier.rs beside the barrier to check progress before
and after upload. Correct the reason with local evidence. Configure the
scenario writer before mount and leave the existing CLI checks intact.
Exercise that projected prefix in crates/studiofs-meta/src/pg_engine/tests/remote_apply.rs.
In crates/studiofs-meta/src/redb_engine/payload_objects.rs journal eligible
parent times with the first visible AddEntry in the finalization transaction.

## Concrete Steps

From the repository root use offline Cargo and the disposable Compose fixture.

    cargo test --offline -p studiofs-vfs --lib barrier_requires_later_finalize_even_if_initial_cursor_passed
    cargo test --offline -p studiofs-vfs --lib path_status
    cargo test --offline -p studiofs-e2e --lib path_sync
    cargo test --offline -p studiofs-e2e --test runner_contract path_sync
    cargo test --offline -p studiofs-meta --features redis --lib first_publication_carries_parent_times_after_hidden_draft_ack
    cargo test --offline -p studiofs-meta --features redis --lib -- first_publication_ self_batch_ project_local_batch_ publish_regular_file_overlay_to_base_ path_snapshot_
    cargo check --offline -j3 -p studiofs-meta -p studiofs-vfs -p studiofs-e2e
    cargo clippy --offline -j3 -p studiofs-meta -p studiofs-vfs -p studiofs-e2e --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --check
    cargo build --offline -p studiofs -p studiofs-e2e
    target/debug/studiofs-e2e run mounted-path-sync --studiofs-bin target/debug/studiofs --infra compose --meta-backend postgres --retain always

## Validation and Acceptance

Require uploading during timeout, a zero gap at capture, a new positive
finalization gap, acknowledged publication, exact peer bytes, rename snapshot
isolation, mount loss and clean teardown. Check all three crates and strict Clippy.

## Idempotence and Recovery

Use a fresh run ID, local images with pulling disabled and an empty environment
file in an isolated working directory. Preserve failed runs and cleanup results.

## Artifacts and Notes

See target/e2e-runs/q033-path-red3 and q033-path-budget for the two failures.
q033-path-phase failed at capture and q033-path-marker at synced-tree.

## Interfaces and Dependencies

Use the existing upload queue, mount environment, SetAttr event and CLI schema.
Storage formats, protocol and ordinary retry policy stay unchanged.

## Outcomes & Retrospective

The original release CLI and debug runner reproduced exit 4. The isolated
writer retry override alone produced exit 2 with the wrong reason. Both
focused regressions failed once before their respective fixes and passed
afterward. Final runs passed 49 metadata, 63 VFS, six scenario unit and two
runner contract tests. Check, strict Clippy, formatting and diff checks passed.

The retained Linux FUSE PostgreSQL run q033-path-parent passed in 124.405 s
with successful cleanup. The gap went from 0 to 8 to 0. The rename gap
stayed at 2 across the later write. All three peer reads matched, including
the renamed file after exit 3. This covers one debug build and one backend.
Release qualification and other platform and backend runs remain separate.

Revision at 19:55Z records the VFS regression and the first mounted timeout.
Revision at 20:05Z adds the observed journal prefix and directory cases.
Revision at 20:07Z records final focused controls and the mounted pass.
