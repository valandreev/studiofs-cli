# Prove per-volume BYOS admission without opening connect

## Purpose and Context

Ordinary volumes keep rolling upgrades. A selected volume needs an explicit
irreversible cutover before any external binding can exist. In
crates/studiofs-meta/src/volume_protocol.rs a policy lists the capabilities
needed to read, publish and maintain. Its epoch identifies a revision and
its write floor is the minimum writer level checked at publication.

## Progress

- [x] 2026-12-29 01:38 UTC verified clean 09eef7e7 and compared both published tags.
- [x] 2026-12-29 01:42 UTC reproduced floor rejection on both backends and proved explicit activation.
- [x] 2026-12-29 01:45 UTC exercised disposable services and checked local documentation links.

## Surprises and Decision Log

Published 0.3.0 and 0.3.5 mupdate can remove a single unknown feature.
Require namespace and retirement history together. Each retains a write
requirement the published single-feature rollback cannot lower to level 1.
Keep capability advertisement and activation out of shipping builds.

## Plan of Work and Interfaces

Use evaluate_cutover_readiness and VolumeProtocol::validate for paired
activation and structural checks. Keep generic check_update from authorizing
direct activation. Use the existing PostgreSQL locked transaction and Valkey
cutover script, which persist the epoch, history and floor together. Add
no remote dependency to foreground IO. Record the exception in ADRs 18 and 24
and persisted-format-compatibility.md.

## Concrete Steps and Validation

From the root run CARGO_PROFILE_DEV_DEBUG=0 cargo test -p studiofs-meta
--features redis --lib byos_policy. Require a failing assertion before edits,
then both profiles passing. Use only disposable loopback services for ignored
tests. Verify floor 1 on ordinary volumes and old admission refusal at floor 2.

## Idempotence and Recovery

Retry against the observed policy epoch. Never remove requirements after
activation or reset a cache. Preserve pending journals and payloads for
reconciliation by a capable client.

## Outcomes and Artifacts

Run these from the root with CARGO_PROFILE_DEV_DEBUG=0 and disposable
STUDIOFS_TEST_PG_DSN and STUDIOFS_TEST_REDIS_URL set. Valkey requires AOF.
All test commands start with `cargo test -p studiofs-meta --features redis`.

    --lib byos_policy -- --include-ignored
    --test byos_policy
    --lib -- volume_protocol:: compat::tests redis_engine::cutover::tests redis_engine::keyspace::tests
    --lib -- --ignored volume_protocol_policy_and_write_requirement_on_live_postgres cutover_activate_and_publication_race_fences_stale_writer pending_events_stay_unpublished_while_the_policy_cannot_represent_them mount_policy_change_freezes_local_writer pg_maintenance_stale_claim_is_rejected
    --test redis_admin_live redis_feature_cutover_matches_the_postgres_workflow -- --ignored

The first group failed three times at the level-1 ceiling, then all three
passed. Combined admission separately failed one recovery-guidance assertion.
Expect 3, 1, 62, 5 and 1 passes respectively, with one repeated unit case.
Use cargo check and cargo clippy for the same package and features, adding
--all-targets -- -D warnings to clippy. Keep logs under target. No public
activation, published binary runs, staged-byte reconciliation or native
qualification. The disposable servers own all test state.

Updated after live proof to record the commands and remaining safety gates.

Initial plan records the legacy rollback constraint before implementation.
