# Reconcile internal attachment peers at a verified local cut

## Purpose and context

A peer may miss both attachment and retirement while the ordinary metadata version stays fixed. ADR 0024 pairs that version with a separate attachment revision. Only the internal disposable adapters can exercise this path. Ordinary mount behavior and activation stay unchanged.

## Progress

- [x] Verified base 5f0e9e09 and traced the shared reader, checkpoint replay and redb tables.
- [x] Demonstrate the missing pairing guard and reconnect behavior.
- [x] Integrate and verify both readers.

## Discoveries and decisions

On 2026-12-29 Codex selected the existing shared Backend read command because both adapters already sample both heads. The historically named LOCAL_PG_VERSION_COUNTER is the shared applied batch position. Read the local format UUID and position under the engine writer lock after remote work. Reopen the accepted projection before advancing it.

## Plan of work and interfaces

Add the local pairing check in crates/studiofs-meta/src/redb_engine/byos.rs and discover the installed cut in shared_metadata/byos/local.rs. Feed the verified stream into the existing Image install and reopen methods. Exercise this through shared_metadata/byos/tests.rs in both adapter contracts.

## Concrete steps and acceptance

Run cargo test -p studiofs-meta --features redis --lib byos_peer from the checkout. Mismatched heads and volumes must leave the projection untouched. Run the postgres_contract and valkey_contract ignored tests individually against fresh loopback containers. After reconnect at unchanged head the retired identity must survive. Check formatting, package check, all-target Clippy and the diff.

## Idempotence and recovery

Use temporary databases and disposable containers only. Remove the containers after each run. Retry failed reads by resampling the full stream at a matching local position. Never infer retirement from a failed read.

## Outcomes and artifacts

The baseline composition of Stream::current and Image::install accepted both a mismatched UUID and a lagging ordinary position. Both tests failed, then passed with the guard. A third test reopened retired state, rejected rollback and advanced the generation only at the next matching ordinary version.

The final offline byos filter passed 20 tests with eight ignored. The two adapter contracts below passed individually on disposable PostgreSQL 18 and Valkey. Both exercised replay_peer with a locally created ordinary file surviving reconnect. The other six ignored tests were outside this gate.

    cargo test -p studiofs-meta --features redis --lib byos
    cargo test -p studiofs-meta --features redis --lib byos::tests::postgres_contract -- --ignored
    cargo test -p studiofs-meta --features redis --lib byos::tests::valkey_contract -- --ignored
    cargo fmt -p studiofs-meta -- --check
    cargo check -p studiofs-meta --features redis
    cargo clippy -p studiofs-meta --features redis --all-targets -- -D warnings
    git diff --check

For the two ignored tests use SFS1179_PORT and SFS1180_PORT respectively, each mapped only to a fresh loopback fixture. The caller remains responsible for ordinary replay to the matching version. No runtime scheduling, mount qualification or public activation is included.

Updated 2026-12-29 after the red and green runs to record the observed pairing failures and the verified scope.
