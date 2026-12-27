# Search the namespace seen by a running StudioFS mount

Maintain this living ExecPlan under [.agent/PLANS.md](../PLANS.md).

## Purpose / Big Picture

A tool should be able to find a newly written frame before upload, including
a file that has no committed directory row yet. This batch defines the
command and implements its filters and traversal. Focused Rust tests exercise
both in a disposable local filesystem. The public command and transport are
later work.

## Progress

- [x] 2026-12-27 09:27 UTC. Verified a clean sfs/034-find-foundation at d88a95e, read Linear SFS-1070, SFS-1108, SFS-1110 and SFS-1109 and traced the serving paths.
- [x] 2026-12-27 09:29 UTC. Verified 12 package and lock entries and local links. Recorded ADR 0021, matrix and workspace version 0.3.4.
- [x] 2026-12-27 09:34 UTC. Exercised and implemented the shared matcher.
- [x] 2026-12-27 09:39 UTC. Reproduced missing ordered enumeration and VFS traversal, then passed the two cursor and five walker tests.
- [x] 2026-12-27 09:46 UTC. Verified budget, matching, roots and framing against the contract review.
- [x] 2026-12-27 09:46 UTC. Checked adjacent diagnostics, formatting, compilation and lints.
- [x] 2026-12-27 09:56 UTC. Reproduced SFS-1110 review cases on d331cd93, corrected glob translation and offset validation and passed 21 focused tests.
- [x] 2026-12-27 10:09 UTC. Reproduced SFS-1109 findings on 680929cd. Verified read-only root resolution and exact path checks at transaction renewal.

## Surprises & Discoveries

The issue notes predate ADRs 0017 through 0020 and the release of status.
The current diagnostics discovery version is 5 and the session maximum is 6.
The status walk holds one read transaction and uses a queue. It counts inode
aliases once for byte totals and excludes scratch from descent. Ordinary
readdir also teaches the prefetcher which files are adjacent.

A second observation came from the parity test. The metadata engine can
represent both precomposed and decomposed spellings of Café.mov. One normalized
filter must see both even when there is a new read transaction for each
name. The emitted byte strings and inode numbers must remain distinct.

The original ADR specified a byte for `?`. The old matcher followed that
rule but also let `[éè]` match a lone 0xC3. Folding the raw pattern first
turned `[Z-a]` into a descending range. The backslash cases passed on
Linux. The locked globset 0.4.22 source uses the host separator predicate
in parse_star even with escaping enabled. No Windows execution is claimed.

Root lookup formerly checked the requested bytes before case fallback.
A request for .TRASH reached the stored .Trash. An explicitly readable
descendant also survived a move of its ancestor into a hidden subtree.
Ordinary lookup populated all three foreground metadata caches and retired
a drained dirty attribute. The parity fixture had inserted two names
directly through redb after caching the parent, leaving getattr with an old
timestamp. Invalidate that parent once during fixture setup and retain the
full attribute comparison.

## Decision Log

On 2026-12-27 the author chose ADR 0021, a separate live depth-first loop and
a shared filter module in studiofs-vfs. This preserves status and wait while
letting the CLI and mount compile the same wire model. No callback, persisted
format or IPC version change belongs here.

On 2026-12-27 the author chose a primary ordered map for pending creates.
Admission already caps it at 4,096 operations. Capturing the bounded names
before opening redb avoids a gap during settlement. Three ordered redb ranges
plus those names can then be merged without sorting a wide directory. Match
callbacks run on a caller-owned synchronous worker and output runs after
the read transaction is released. A blocking worker can be joined before
teardown. The IPC layer is responsible for spawning, cancelling and joining it.

On 2026-12-27 the author adopted the v6 budget ceiling and Janitor's
JSONL event field. Bare arguments select a volume and explicit relative
paths use the working directory. This avoids probing a possibly unmounted
volume as a path. The new filter assertions verify invalid-byte handling
against the implementation. The Unix NUL round trip belongs in the future
registered Find scenario.

On 2026-12-27 the author aligned wildcard and class semantics on Unicode
scalars. The Find-only translator in crates/studiofs-vfs/src/find/glob.rs
compiles to the existing regex engine. Only path patterns have recursive
stars. Parse ranges before folding, bound explicit folded membership and
reject negated classes containing multi-scalar folds. Give each invalid
byte one wildcard position in a temporary copy. Keep regex input and raw
identity intact. The locked regex engine already limits its lazy DFA cache
to 2 MiB separately from the 1 MiB compiled pattern limit. No cache tuning
or dependency change was needed.

On 2026-12-27 the author reused merged redb lookup and scratch lookup in
the walk transaction. Preserve the raw spelling selected on case fallback.
Validate all components before lookup. Capture deferred names before opening
the transaction. At renewal, repeat exact name and inode checks for the
selected scope and the live directory stack. A failed binding or hidden
ancestor prunes that branch. Resume strictly after its old raw name. A
moved directory can appear later at its new public name. Check the mount
fence and lifecycle separately so their errors cannot turn into a skipped
branch. Shutdown interrupts the worker even before IPC cancellation.

## Outcomes & Retrospective

The local fixture demonstrates ordered, filtered results before settlement.
The initial proof is local. SFS-1112 measures performance, SFS-1111 owns
transport and admission, SFS-1113 adds the CLI and SFS-1114 verifies mounts.

## Context and Orientation

In crates/studiofs-meta/src/redb_engine/path_snapshot.rs a read transaction
pins a local database generation. Base rows hold replicated names, overlay
rows replace them and tombstones hide deleted names. Scratch has its own
local tables. In crates/studiofs-vfs/src/vfs/namespace_ops.rs readdir merges
these with admitted creates still in memory and applies StudioFS access
rules. In crates/studiofs-vfs/src/vfs/read_path.rs getattr_unchecked combines
local writes and pending parent changes. The released status implementation
is in crates/studiofs-vfs/src/vfs/path_status/subtree.rs.

## Plan of Work

First change the workspace version in Cargo.toml and Cargo.lock, write the
accepted contract in docs/adr/0021-mounted-metadata-search.md and add planned
checks to docs/local-first-validation-matrix.md. Inspect version counts and
links. Next implement serializable filters and bounded pattern compilation in
crates/studiofs-vfs/src/find.rs. Invalid patterns and unknown versions must
fail before traversal. Finally add resumable ordered enumeration to the
metadata read capability in crates/studiofs-meta/src/engine.rs and implement
StudioVfs::walk_serving_view in crates/studiofs-vfs/src/vfs/find.rs.
Remember one last raw name per directory, descend immediately and renew the
read transaction on the entry or elapsed-time limit. Drop the read before
blocking on output. Reuse serving attributes and avoid the readdir hint path.

## Concrete Steps

From the repository root use the default target directory. Run each focused
test first against the prior implementation, then against the change.

    export CARGO_PROFILE_DEV_DEBUG=0 CARGO_BUILD_JOBS=5 CARGO_NET_OFFLINE=true
    cargo test -p studiofs-vfs --lib find::
    cargo test -p studiofs-meta --lib ordered_children
    cargo test -p studiofs-vfs --lib path_status
    cargo test -p studiofs --bin studiofs ipc_v6
    cargo fmt --all -- --check
    cargo check -p studiofs-meta -p studiofs-vfs -p studiofs
    cargo clippy -p studiofs-meta -p studiofs-vfs -p studiofs --all-targets -- -D warnings
    git diff --check

## Validation and Acceptance

Compare the same fixture through readdir and getattr and through the live
walker. Require early nested scratch results, both aliases of a hardlink,
no trashed names, correct pending sizes and no payload or prefetch activity.
Force cancellation and rename at observable batch boundaries. Check exact
budget versus overflow and pruning at the depth limit. All test selections
must run at least one test. Native platform and service gates remain separate.

## Idempotence and Recovery

Repeat tests with new disposable directories under target. No credentials,
live mounts, services or shared database changes are needed. Keep each
milestone in a separate local commit. On failure inspect the focused output,
correct that milestone and rerun without resetting unrelated files.

## Artifacts and Notes

Local build and test transcripts go under target/find-proof. The final
handoff records the commit ranges, trees and observed counts.

## Interfaces and Dependencies

Use serde for the versioned FindFilters, a compiled FindMatcher and the
existing studiofs_meta::fold_dentry_name for insensitive matching. Use
PathReadSnapshot for the local generation and CancellationToken for stopping
the caller-owned walk. Feed a predicate and a fallible sink, returning visited
and matched counts and an explicit truncation flag.

Revision 2026-12-27. Recorded the released implementation and the three
milestones before editing the contract.

Revision 2026-12-27 09:29 UTC. The version and contract milestone is complete.
The pre-change control `cargo test --locked -p studiofs-vfs --lib path_status::tests::subtree_barrier`
passed 25 tests.

Revision 2026-12-27 09:34 UTC. Eight filter tests failed on the empty matcher
and parsers, then passed. A ninth test reproduced an invalid UTF-8 parent
preventing normalization of a valid child. Normalize each valid span, keeping
invalid bytes intact. All nine passed with the final model. The VFS check,
all-target Clippy and formatting passed. The regex and unicode-normalization
packages were already locked, so adding direct dependencies changed only
studiofs-vfs's dependency list in Cargo.lock.

Revision 2026-12-27 09:43 UTC. Initial cursor tests failed twice with
ordered scans unavailable. All five VFS tests failed against a walk
returning no entries, after fixing a test-only trait import. The added
normalization assertion also failed against the empty result. They passed
after implementing the merge and walk. The focused regression run passed
six metadata, 122 VFS and 26 CLI tests. The first combined Clippy run flagged
the ACL lookup return type. Named its result and reran the gate. Keep the
latest counts below as the final acceptance evidence.

Revision 2026-12-27 09:45 UTC. The budget boundary test reproduced a request
raising the mount limit and the raw root test reproduced an empty root being
accepted. Match the existing v6 ceiling of one million and accept the single
dot as the volume root. The six traversal tests pass, including a parity
walk joined while a writer session is held. The following controls passed
on the updated sources.

    cargo test --locked -p studiofs-vfs --lib find::                            15 passed
    cargo test --locked -p studiofs-meta --lib -- ordered_children path_snapshot_preserves redb_engine::acl::tests
        6 passed
    cargo test --locked -p studiofs-vfs --lib -- path_status:: deferred_namespace getattr_unchecked
        108 passed

Cargo check and all-target Clippy with warnings denied passed for studiofs,
studiofs-vfs and studiofs-meta together. The broader VFS and last diagnostics
rerun are still in progress at this milestone.

Revision 2026-12-27 09:46 UTC. Closed the four contract ambiguities, checked
the ADR links and matrix anchor and verified that every third-party lock
entry is unchanged. Final combined cargo check and Clippy used the commands
above with --locked. Formatting and diff checks passed. The diagnostics
rerun included both the transport and path CLI tests.

    cargo test --locked -p studiofs --bin studiofs -- ipc_v6 cli::path_sync::
        26 passed

The non-ignored package suite ran with a clean process environment, the
installed Rust toolchain, the same workspace target and a synthetic loopback
endpoint on port zero. The first clean environment omitted RUSTUP_HOME and
could not select Cargo. Restoring the installed toolchain path fixed setup.

    cargo test --locked -p studiofs-vfs -- --test-threads=4
        1,805 passed, 0 failed, 141 ignored across unit, integration and doc tests

Revision 2026-12-27 09:48 UTC. Local validation is complete. Native mounts,
live controllers, object storage, v7 transport and the million-inode
benchmark remain separate gates. No service or mounted acceptance is claimed.

Revision 2026-12-27 09:56 UTC. The matcher source on d331cd93 had the same
Git blob as the reviewed be5abb153. The focused command
`cargo test --locked -p studiofs-vfs --lib find::tests::` first failed
four tests, then six with the isolated basename and rejection controls
(15 passed). The old time parser accepted +24:00, +25:00, -24:00 and -25:59.
The first fix passed 21 tests. Named ASCII class controls then caught three
regressions. Restoring the classes brought all 21 back to green. Final
commands use the same local environment and target as above.

    cargo test --locked -p studiofs-vfs --lib find::                        21 passed
    cargo fmt --all -- --check                                             passed
    cargo check --locked -p studiofs-vfs -p studiofs                       passed
    cargo clippy --locked -p studiofs-vfs -p studiofs --all-targets -- -D warnings
        passed
    cargo test --locked -p studiofs --bin studiofs -- ipc_v6 cli::path_sync::
        26 passed
    cargo test --locked -p studiofs-vfs -- --test-threads=4
        1,811 passed, 0 failed, 141 ignored across unit, integration and doc tests

Revision 2026-12-27 09:58 UTC. Verified eight local ADR links, the staged
diff and the package suite. No native mounts or remote services were used.

Revision 2026-12-27 10:09 UTC. Verified the walker and snapshot sources on
680929cd matched 8cd530e1. The following tests used synthetic local state.

    cargo test --locked -p studiofs-vfs --lib vfs::find::tests::
        10 failed, 8 passed on the old implementation after fixing the
        test trait import and using the deferred helper's root parent
    cargo test --locked -p studiofs-meta --lib ordered_children_skip
        1 failed on an orphan scratch name
    cargo test --locked -p studiofs-vfs --lib fatal_lifecycle_and_closed_mount
        1 failed when a closed lease coincided with an ACL change

The first walker fix passed 17 of 18. After the fixture invalidation all
18 passed. The additional lease regression passed after checking the fence
before reading the root. The focused commands below include these tests.

    cargo test --locked -p studiofs-vfs --lib find::
        34 passed
    cargo test --locked -p studiofs-meta --lib -- merged_dentry case_insensitive ordered_children path_snapshot_preserves redb_engine::acl::tests
        18 passed before the change and 19 passed after it
    cargo test --locked -p studiofs-vfs --lib -- path_status:: deferred_namespace getattr_unchecked ready_remote_attr_supersedes acl::tests
        120 passed
    cargo test --locked -p studiofs --bin studiofs -- ipc_v6 cli::path_sync::
        26 passed
    cargo test --locked -p studiofs-meta --lib -- redb_engine::tests::test_lookup redb_engine::tests::lookup redb_engine::tests::read_only_artifact redb_engine::scratch::tests::scratch_namespace_ops redb_engine::tests::entry_bindings redb_engine::tests::merged_dentry redb_engine::tests::case_insensitive_lookup ordered_children path_snapshot_preserves redb_engine::acl::tests
        23 passed including both exact and folded snapshot probes
    cargo fmt --all -- --check
    git diff --check
    cargo check --locked -p studiofs-meta -p studiofs-vfs -p studiofs
    cargo clippy --locked -p studiofs-meta -p studiofs-vfs -p studiofs --all-targets -- -D warnings
        all passed
    cargo test --locked -p studiofs-vfs -- --test-threads=4
        1,824 passed, 0 failed, 141 ignored in the same isolated environment

Revision 2026-12-27 10:11 UTC. The local SFS-1109 correction is complete.
The one-row tests verify progress after each change without sleeps. The
controller owns independent review. IPC disconnect and worker joins, the
million-inode benchmark and native mounts remain separate gates.
