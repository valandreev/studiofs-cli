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

## Internal scheduling follow-up (2026-12-29)

- [x] Verified decea2fb and traced the shared engine poll, startup replay,
  notification reconnect and registry cancellation paths.
- [x] Characterize missing scheduling with disposable redb peers and a scripted reader.
- [x] Bind one bounded refresh to the existing ordinary replay paths and verify.

ADR 0024 provides no production read permit. Keep the scheduled entry internal,
require separate protection and leave live workers unconfigured. At each wake
run ordinary catchup before sampling, including unchanged heads. On a pairing
miss allow one further catchup and fresh sample within the same deadline.
Use the existing worker cancellation token and own no task. Run the byos
filter above offline plus focused lifecycle controls, formatting and lint.

The five byos::tests::scheduling cases first ran against a pass-through to
replay_peer. All five failed, including a read without a permit and acceptance
of a cancelled reply. All five then passed after adding refresh_peer. The
PgMetaEngine entry uses the worker registry token and selects bounded startup
replay for CatchingUp or Degraded, otherwise the existing source-specific sync.
The ordinary sync keeps its own page and operation limits. A shared deadline
bounds attachment samples and prevents starting another step after expiry.
No live caller can construct Protection. A future verified activation path
must supply a volume-bound reader at each wake on a worker that can run
synchronous ordinary replay. No public scheduler registration is included.

Offline follow-up results were 26 passed and eight ignored for byos, including
the pending read shutdown test, plus three lifecycle controls passed. No
external service, credentials or mount was needed. All checks below passed.

    cargo test --offline -p studiofs-meta --features redis --lib byos::tests::scheduling
    cargo test --offline -p studiofs-meta --features redis --lib byos
    cargo test --offline -p studiofs-meta --features redis --lib -- startup_catch_up_session_honors_shutdown_signal prepare_for_close_cancels_poll_metadata_sync replay_cancellation_includes_worker_and_caller_shutdown
    cargo check --offline -p studiofs-meta --features redis
    cargo clippy --offline -p studiofs-meta --features redis --all-targets -- -D warnings
    cargo fmt -p studiofs-meta -- --check
    git diff --check
