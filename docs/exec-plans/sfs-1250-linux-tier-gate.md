# SFS-1250 Linux Stage A qualification

## Purpose and context

Test the reviewed manual tier surface on Linux and decide whether existing GC and publication evidence permits movement. ADR 0023 and the SFS-1242 residency stop apply. All data and controllers are disposable and loopback-only.

## Progress

- [x] Trace PostgreSQL and Valkey reference, snapshot, Janitor and tier validation paths.
- [x] Test independent VFS clients, fresh and cached reads, stale policy and a snapshot cut.
- [x] Exercise provider and retention controls, capture limits and verify the scoped change.

## Decision log

Use existing read-only protection queries and real snapshot registration. No deletion claim, lifecycle change, global runtime scan or new backend.

## Plan of work and interfaces

Extend the existing ignored tier integration fixture with independent metadata and cache directories. Compare scope-limited policy evidence with the actual shared pins. Exercise provider transitions only on an independent synthetic adapter object under the dedicated rule.

## Validation and acceptance

A state change that can add protection without invalidating the plan blocks movement. No synthetic clock changes or extrapolated expiry. Keep local logs under target/stagea. Run focused tests, format, check and Clippy with two jobs.

## Idempotence and recovery

Each invocation provisions random volume identities. Discard only the two dedicated Compose projects after collecting evidence. Never reconnect these tests to user services.

## Surprises and discoveries

A new snapshot pinned a previously eligible-looking object without invalidating the publication token. Initial Valkey setup required the populated checkpoint restore path and a valid allocator namespace for subsequent unlink. A synthetic low object ID passed reads but Valkey correctly rejected its publication. The final fixture uses a normal allocator pair.

The first shared unlink failed with an inconsistent logical usage index. A focused assertion reproduced 131,072 bytes becoming zero immediately after tier replay. Both supported release sources use index key zero for the total. The new writer must avoid that key. Three address tests failed before changing the optional event carrier. The new local regression replays the actual writer event and then unlinks, without a controller.

## Outcomes and retrospective

See [the Linux gate report](../sfs-1250-linux-tier-gate.md). No object movement, automation or exposure of unknown hot bytes. A policy revision or current reference count alone cannot authorize a transition.

## Focused verification

The initial snapshot invalidation assumption failed once. Both backends later demonstrated the still-valid token with the new pin. The first quota assertion failed once. The address contract had six passes and three failures before the fix. The final commands used two build jobs and dedicated loopback fixtures. Never set fixture variables to operational endpoints.

```sh
cargo test -p studiofs --test tier_live -- --ignored --nocapture
cargo test -p studiofs-meta --features redis --test tier_policy --test pg_engine_test_layout
cargo test -p studiofs-meta --features redis --test tier_policy_live -- --ignored
cargo test -p studiofs-vfs --test tier
cargo test -p studiofs --bin studiofs -- tier_ipc tier_cli negotiates_highest_common_version released_offers_can_still_collect
cargo test -p studiofs --test architecture_vocabulary_test
cargo test -p studiofs-data --lib -- store::tier:: --include-ignored
cargo test -p studiofs-data --test tier_provider -- --include-ignored --nocapture
cargo fmt -p studiofs-meta -p studiofs --check
cargo check -p studiofs-meta --features redis -p studiofs
cargo clippy -p studiofs-meta -p studiofs --all-targets -- -D warnings
```

Additional filtered controls ran with disposable controller settings from the fixture directory for the live binaries. No global ignored suite was used.

```sh
cargo test -p studiofs-meta --features redis --lib -- scratch_explicit_promote scratch_auto_promote_emits scratch_promote_paths logical_usage_migrates_existing_rows read_current_reference_object_ids_and_global_snapshot_pins_match_lua_intervals
cargo test -p studiofs-vfs --lib -- trash_rename_is_destructive_when_disabled_and_retained_when_enabled no_replace_preserves_source_for_retained_trash_view trash_view_unlink_requests_purge_and_hides_the_name
"$pg_test_binary" --ignored --test-threads=1 published_batch_derives_exact_before_and_after_references retry_and_final_reference_are_idempotent final_reference_close_queues_published_payload_and_reopen_removes_stale_candidate snapshot_cut_and_mount_lease_control_object_protection
"$valkey_test_binary" --ignored --test-threads=1 redis_mounted_deletion_claim_requires_the_live_janitor_lease redis_deferred_janitor_refuses_a_mismatched_layout
```

105 focused cases passed. The groups above contributed 1 two-controller VFS test, 16 policy and layout, 2 transfer, 2 VFS policy, 4 CLI and IPC, 56 architecture, 10 provider, 5 metadata, 3 trash, 4 PostgreSQL and 2 Valkey cases. Formatting, check, Clippy and diff whitespace checks passed. Logs in `target/stagea` include `livefinal.log`, `finalchecks.log`, `regression.log`, `controls2.log`, `pg2.log`, `vk2.log` and `headers-final.log`. The two Compose projects were torn down after verification.
