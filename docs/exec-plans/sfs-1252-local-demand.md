# SFS-1252 local foreground observation

## Purpose and context

Qualify a narrow opt-in observation boundary without authorizing a tier action.
ADR 0023, SFS-1251 and the mounted read and write contracts apply.

## Progress

- [x] Inspect handle reads, cached returns, speculative and maintenance paths, writer acceptance and peer contracts.
- [x] Establish Linux local characterization and record a focused failing demand test.
- [x] Exercise identity, limits, repeat evidence and overhead, then review.

## Plan of work and interfaces

Use explicit in-process opt-in and bounded local counters. Require caller and immutable payload provenance or a local writer epoch. Prefer a gap over attributing a cached return to a newer generation. No shared schema changes. No atime, IO, backup, cache admission or provider changes.

## Decision log

Use actual served base payloads rather than a prepared inode epoch. Preparation can cross overlay publication. Preserve unknowns for unidentifiable reads. Hold peer summaries until a replaceable expiring channel exists.

## Validation and acceptance

Use local synthetic unstarted VFS fixtures. Verify successful handle calls separately from background work and record p95 and p99 with two build jobs. No remote services.

## Idempotence and recovery

Every run uses new temp directories. No observation survives a mount restart. Logs in target/heat.

## Surprises and discoveries

Before wiring the recorder, the focused handle test failed once at the missing writer sample. It passed after hooking successful admission and resolved base reads. The first runtime-only prototype showed higher median p95 even with collection disabled. Default builds now omit the observer using the optional `local-demand` feature. See [the boundary and measurements](../sfs-1252-local-demand.md).

A mounted file handle is the only positive read-origin signal. The headless reader on newer main bypasses the VFS and is absent from this pinned checkout. No shared protocol currently carries bounded ephemeral telemetry with duplicate suppression and backend-clock expiry.

## Outcomes and retrospective

The initial fixture and disconnected-observer result are in `target/heat/before.log` and `target/heat/red.log`. The runtime-only prototype measurements are in `target/heat/v1/timing.log`. The final feature and default runs use `target/heat/final.log` and `target/heat/measurements.log`. No native mount, backup run, PG or Valkey summaries, provider mutation, or release-build performance claim.

## Commands

```sh
cargo test -p studiofs-vfs --features local-demand --lib -- demand_ prepared_published_read_uses_new_local_write_after_overlay_commit ram_readahead_serves_sequential_reads_from_loaded_chunks read_into_fh_reused_read_windows_overwrite_dense_holes_and_eof kernel_switch_after_oversized_window_prepare_uses_caller_buffer opportunistic_write_fh_foreground_boundary_stays_local_first_until_flush read_only_handle_write_does_not_change_live_writer_streak write_fh_empty_payload_is_a_noop_for_writer_stack_state cache_scrub runtime_stats_owner_transition_never_queues_eager_prefetch retained_restore_preserves_copied_node_times --test-threads=1
cargo test -p studiofs-vfs --lib -- demand_callback_latency --ignored --nocapture
cargo test -p studiofs-vfs --features local-demand --lib -- demand_callback_latency --ignored --nocapture
STUDIOFS_TEST_LOCAL_DEMAND=1 cargo test -p studiofs-vfs --features local-demand --lib -- demand_callback_latency --ignored --nocapture
cargo fmt -p studiofs-vfs --check
cargo check -p studiofs-vfs --features local-demand
cargo clippy -p studiofs-vfs --features local-demand --all-targets -- -D warnings
cargo clippy -p studiofs-vfs --all-targets -- -D warnings
cargo test -p studiofs-vfs --test tier
cargo test -p studiofs --test architecture_vocabulary_test
git diff --check
```

The timing comparison invoked the built unit binaries directly, rotating the order each round. The environment variable is only consulted by the ignored timing test. The historical control uses parent code with the same timed loops added before instrumentation.

Final verification passed 78 distinct tests including 18 feature-enabled controls, the separately run timing test, 3 tier regressions and 56 architecture tests. The 32 timing invocations count as one test. Formatting, feature-enabled check, default and feature-enabled Clippy with warnings denied, link checks and whitespace checks passed. The VFS-only patch applied cleanly in an isolated index against main at `04a99dd26132b241438b4eb7109c1f3e0a243ab7`. Main has the older control-address sentence, so preserve the corrected text during integration.

Review follow-up added a characterization test of the read-only snapshot role and documented why accepted writer epochs can differ from later dirty inode epochs. The same feature filter passed 19 tests in `target/heat/review.log`, bringing distinct coverage to 79 including the separately run timing test. Formatting and feature-enabled Clippy passed again. Runtime code was unchanged.
