# Filter mounted Find results by outbound sync state (SFS-1116)

Maintain this plan under [PLANS.md](../PLANS.md). It builds on the
[Find transport and CLI](sfs-1111-find-ipc-cli.md).

## Purpose / Big Picture

Allow a user to select paths by the mount's current ADR 0016 state. A plain
search must keep its wire shape and avoid classification. The feature is local
to the running mount and has no cache residency or peer visibility semantics.
For example, `studiofs find shots --sync-state local --sync-state error --jsonl`
lists paths whose work is pending or failed on this mount.

## Progress

- [x] (2026-12-27 11:23Z) Verified clean base 98f620bc, read SFS-1116, ADRs
  0016 and 0021 and traced the walker, state-only classifier and output paths.
- [x] (2026-12-27 11:26Z) Proved missing filter, socket and process behavior with focused tests.
- [x] (2026-12-27 11:27Z) Wired state selection through v7 and documented opt-in.
- [x] (2026-12-27 11:28Z) Checked dirty, scratch and deferred inodes under
  payload, cache and prefetch assertions.
- [x] (2026-12-27 11:30Z) Passed focused and adjacent regressions and package gates.

## Surprises & Discoveries

The ticket's earlier ADR number now refers to ADR 0021 for mounted search.
The v7 result member was already reserved. A missing or empty selector preserves
old plain requests and omits sync fields from replies.

The deferred creation fixture initially expected metadata_sync_pending.
Admission also inserts a dirty attribute in namespace_ops.rs, so the existing
classifier correctly prioritizes pending_writes. The test now checks that
priority. The two status enums gained deserialization for the Find wire.
The classifier and barrier logic did not change.

## Decision Log

- Use repeated --sync-state for the union of requested states. All four values
  explicitly request annotations for all matches. JSON alone stays cheap.
- Observe each candidate in the walk sink after snapshot release, before frame
  splitting. Keep visit accounting and truncation independent of filtering.

## Outcomes & Retrospective

Find uses the existing state-only classifier once per selected candidate.
A plain query omits the selector and observations. Nonmatches still consume
the walk budget and no empty frames are emitted. Tests cover the four states,
live lifecycle changes, sticky errors, scratch paths and hardlink aliases.
Mounted E2E belongs to SFS-1114 on a native stand.

## Context and Orientation

`crates/studiofs-vfs/src/find.rs` owns shared filters. The walker delivers owned paths
and attributes to `crates/studiofs/src/diagnostics/find.rs`. `StudioVfs::inode_sync_status`
samples local runtime and metadata evidence without computing byte counts.
`crates/studiofs/src/cli/find.rs` and `find/output.rs` parse flags and render results.

## Plan of Work

Test strict state selection and omission, terminal counts, live changes and
format behavior. Extend the shared filters and v7 entry. Reuse the state-only
classifier on demand and serialize the same sample. Update ADR and help.

## Concrete Steps

From the checkout root, run the following focused checks. Keep logs under
`target/find-logs`. The synthetic shared generation exists only in a unit
test. The socket and CLI fixtures use temporary directories under target.

    cargo test -p studiofs-vfs --lib sync_state
    cargo test -p studiofs --bin studiofs --test find_cli --no-fail-fast sync_state
    cargo test -p studiofs-vfs --lib find::
    cargo test -p studiofs-vfs --lib path_status::
    cargo test -p studiofs --bin studiofs diagnostics
    cargo test -p studiofs --test find_cli --test path_sync_cli --test production_lint_policy_test
    cargo check -p studiofs-vfs -p studiofs
    cargo clippy -p studiofs-vfs -p studiofs --all-targets -- -D warnings
    cargo fmt -p studiofs-vfs -p studiofs -- --check
    git diff --check

## Validation and Acceptance

Require zero samples for plain searches and one per metadata match on opt-in,
even when frames split. Test local, synced, unknown and sticky errors, mixed
selectors, omission of detail, nonmatches, node budgets and raw output.

## Idempotence and Recovery

Use disposable local fixtures. Rerun focused commands independently. Retain
the two reviewed commits unchanged. No external services or mounted volumes.

## Artifacts and Notes

The initial shared filter test rejected the new field, the server sent an
error frame and the two CLI processes rejected the new option before discovery.
The same checks now pass. The focused runs covered three VFS cases, two
diagnostics cases and two process cases. See local `sync-red-model.log`,
`sync-red.log`, `sync-green-model.log` and `sync-green.log` under
`target/find-logs`.

## Interfaces and Dependencies

Keep diagnostics v7 and CLI schema 1. Use existing ADR 0016 state and detail
types, with no new service, dependency, cache query or barrier operation.

The local `sync-tests.log` records 38 Find and 64 path-status VFS tests,
131 diagnostics tests, 12 Find processes, 6 path-sync processes and 7 lint
policy checks. The CLI filters find, tests, status, path_sync and mounted_runtime
passed 5, 16, 33, 15 and 4 cases. The serving-view test also passed separately.
Two manual benchmarks and the already qualified older binary were skipped.
See `sync-checks.log` for both packages' compilation and strict Clippy gates.
Formatting and whitespace checks passed.

Revision 2 records the observed classifier priority, wire contract and local
verification after implementation.
