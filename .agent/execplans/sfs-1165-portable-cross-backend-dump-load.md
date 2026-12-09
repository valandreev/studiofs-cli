# SFS-1165: portable cross-backend dump/load (PostgreSQL ↔ Redis-compatible)

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds. It follows `.agent/PLANS.md`.

## Purpose / Big Picture

An operator can move a StudioFS volume's shared metadata from PostgreSQL to a Redis-compatible server (Valkey) and back, without copying S3 payload. They stop every client, run `studiofs dump <vol> --path-to-dump d.json`, then `studiofs load --path-to-dump d.json --meta redis://host/0` (or `postgres://...`). `load` detects the target backend from the URL scheme and rewrites the volume's stored metadata binding automatically; nothing else is needed before `studiofs destroy --local` and `studiofs discover --meta <url>` on each client. Before this change `dump` refused Redis volumes and `load` refused Redis URLs.

## Progress

- [x] (2026-12-09) Read issue SFS-1165 and the approved narrowed-scope comment; traced dump/load, the admin port, the PostgreSQL and Redis admin backends, and the Redis Lua library.
- [x] (2026-12-09) Dump v6 format in `crates/studiofs/src/cli/dump_load.rs` (v5 read path, base64 bytes, `source_backend`).
- [x] (2026-12-09) Backend-aware schema revision validation in `studiofs-meta` (`validate_restore_schema_revisions`) and backend-aware capability check (`check_operations_with_client`).
- [x] (2026-12-09) Generalized `rebind_shared_volume_id` and CLI-level backend rebind.
- [x] (2026-12-09) Redis `export_volume` and `restore_volume`, plus the `sfs_restore_volume_begin` / `sfs_restore_event_page` Lua functions and the relaxed reclaim fence.
- [x] (2026-12-09) `dump` gates: live sessions, Snapshot v2 entries (`--allow-snapshots`).
- [x] (2026-12-09) Unit tests, ignored live tests (PG→Redis→PG, v5 fixture→Redis), docs, validation.
- [x] (2026-12-09) PR #1149 opened.
- [x] (2026-12-09) Review fixes: Redis load seeds current references (`sfs_restore_reachability`) and holds a renewed admin session; Redis export re-reads the policy and counts non-deleted catalog entries; `dump` re-checks live sessions after the export; PostgreSQL load writes the crypto key row and active key; negative counters are refused.

## Surprises & Discoveries

- Redis volume IDs are never reused, so a Redis restore always allocates a new volume; the per-volume key families (snapshot, accounting, trash authority) of a new ID are empty by construction. The only conflict a Redis target can have is an existing volume with the same name or UUID.
- No existing Lua function can raise a fresh volume's head from 0 to the checkpoint version N without a publication session and client slot (`sfs_publish_event_batch` re-applies reachability, trash and ACL side effects and renumbers nothing). A minimal restore-only function is required.
- `ReplayedEventRow` dropped the stream's `cts` field, so a Redis export could not carry `client_timestamp`. The row gains an optional `client_timestamp`.
- The Lua library's main chunk was already at Lua 5.1's 200-local limit; three new top-level locals made `FUNCTION LOAD` fail ("main function has more than 200 local variables"). The restore functions are registered as inline callbacks.
- `VolumeProtocol::check_operations` evaluates with PostgreSQL client capabilities, so a Redis-source manifest failed on the PostgreSQL `payload_gc` component. Load now checks with `ClientCapabilities::for_backend(source)`.
- The live test `redis_reclaim_never_adopts_a_destroy_fence` fails before and after this change: its foreign lease expiry `i64::MAX / 2` exceeds the Lua `uint` range (16 digits, < 2^53), so the lease reads as expired. Not in scope.
- The Redis reclaim fence (`sfs_begin_destroy` in reclaim mode) treated any head above 0 as seeded. A restore that stops before its checkpoint publish leaves head N > 0 with an unpublished checkpoint; such a volume never served a mount, so the fence now keys only on the unpublished checkpoint.

## Decision Log

- Decision: add two restore-only Lua functions, `sfs_restore_volume_begin` and `sfs_restore_event_page`, both refusing unless the volume's checkpoint is still `pending`. Rationale: the task allows minimal Lua when no existing function can install a restored head, tail and counters atomically; a pending checkpoint means the volume was never discoverable, so these functions cannot touch a served volume. Date: 2026-12-09.
- Decision: the CLI rebinds `FormatInfo.metadata` to the target backend (`rebind_metadata_backend`, keeping `remote`), and each backend's `restore_volume` sets the allocated volume ID (and, on Redis, its own key prefix) through the generalized `rebind_shared_volume_id`. Rationale: only the CLI knows the target URL; only the backend knows the target ID and prefix. Date: 2026-12-09.
- Decision: the Redis checkpoint is published last, after the tail, counters, policy and trash authority. Rationale: discovery requires a published checkpoint, so an interrupted restore is never mountable and is reclaimable by the relaxed fence. Date: 2026-12-09.
- Decision: Redis export reads the published baseline checkpoint through `read_compatible_checkpoint`, pages the tail with `read_event_page`, then re-reads the head and fails if it moved. Rationale: Redis has no multi-key read snapshot; the dump gate already requires no live sessions, and the head re-check turns a concurrent writer into a refusal instead of a torn dump. Date: 2026-12-09.
- Decision: the Redis ACL projection (`acl`) is not rebuilt on load, as on PostgreSQL load today; ACLs live in the checkpoint and events. Old-backend snapshots are blocked by the dump gate. Date: 2026-12-09.
- Decision (review, supersedes the reachability half of the previous entry): a Redis load seeds `snap:iref`, `snap:refcnt` and `snap:reach:open` for the dumped head with `sfs_restore_reachability`. Rationale: the Redis Janitor protects only objects in `snap:refcnt` or the Janitor's local reference set, which may lag the head, and grants claims for untracked objects; a loaded volume has no upload records, so without the seed a live migrated object referenced after the Janitor's local version is deletable. PostgreSQL needs no change: its Janitor refuses until a caught-up client writes `snapshot_reachability_bootstrap`, which a load leaves empty. Date: 2026-12-09.
- Decision (review): the Redis load opens its admin session right after `sfs_restore_volume_begin` (which needs an empty session table and sets the epoch the session registers at) and renews it every `lease_renew_interval`, so the reclaim fence of a concurrent rerun sees a live session. Date: 2026-12-09.

## Outcomes & Retrospective

`dump` and `load` move a volume between PostgreSQL and Redis/Valkey in both directions. Evidence: `cargo test -p studiofs --bin studiofs` 629 passed; `cargo test -p studiofs-meta --features redis --lib` 1722 passed; ignored `dump_load` live tests 10 passed against the local `.env` PostgreSQL and Valkey, including PG→Redis→PG and v5 fixture→Redis; `redis_event_log_live` 71 passed; `redis_admin_live` 4 of 5 (the pre-existing lease-expiry test above). Clippy clean for both crates with and without the `redis` feature.

## Context and Orientation

`crates/studiofs/src/cli/dump_load.rs` implements `studiofs dump` and `studiofs load`. A dump is one JSON file (`MetadataDump`) holding the published baseline serving checkpoint (bytes), the shared head version, the event tail after the checkpoint, shared counters, the volume policy (`VolumeProtocol`) and a manifest of component versions. The CLI reaches shared metadata only through the trait `SharedMetadataAdminBackend` in `crates/studiofs-meta/src/shared_metadata/admin.rs` (`export_volume`, `restore_volume`, `read_client_sessions`, ...). PostgreSQL implements it in `crates/studiofs-meta/src/pg_engine/admin.rs`; Redis in `crates/studiofs-meta/src/redis_engine/metadata_admin.rs`. Redis server-side writes are Redis Functions in `crates/studiofs-meta/src/redis_engine/lua/studiofs_meta_v1.lua`, wired from Rust in `lua_library.rs` (command builders, reply decoders) and `keyspace.rs` (`VolumeKeys::*_keys` arrays). The keyspace protocol is documented in `docs/architecture/redis-metadata-keyspace-protocol.md`.

A "serving checkpoint" is a full snapshot of the namespace at version C. The "event tail" is every event batch C+1..N; N is the "head". `FormatInfo` is the serialized volume format (S3 binding, encryption key, metadata binding) stored with the shared state.

## Plan of Work

Dump v6 keeps v5's shape, adds `manifest.source_backend` and stores byte fields as base64 strings (`base64` is already a workspace dependency). v5 files parse with integer arrays and `source_backend = postgres`. `validate_manifest` checks `schema_revisions` against the PostgreSQL migration registry or the Redis layout registry, by source backend.

`load --meta <url>` (aliases `--postgresql-address`, `--postgresql-adress`) rebinds the format to the URL's backend, then calls `restore_volume` on the admin session for that URL. Redis `restore_volume`: reclaim an abandoned registration of the name, refuse an existing name or UUID, allocate an ID, `initialize_volume` with the crypto key from `FormatInfo.encryption` and the settings derived from checkpoint + tail, `sfs_restore_volume_begin` (policy, counters as max, head = floor = C), `sfs_restore_event_page` pages (CAS on head), `seed_retained_authority`, then publish the checkpoint at C under an admin session and checkpoint lease.

`dump` opens the admin through the stored binding (`open_redis_volume_admin` for Redis), refuses live client sessions, and refuses Snapshot v2 entries unless `--allow-snapshots`.

## Concrete Steps

Run from the repository root:

    cargo test -p studiofs-meta --features redis --lib -- dump restore rebind redis_engine::metadata_admin
    cargo test -p studiofs --bin studiofs -- dump_load
    cargo clippy -p studiofs-meta --all-targets --features redis -- -D warnings
    cargo clippy -p studiofs --all-targets -- -D warnings
    cargo fmt --all && git diff --check

Ignored live tests (need `.env` with `STUDIOFS_TEST_PG_DSN` and `STUDIOFS_TEST_REDIS_URL`):

    cargo test -p studiofs --bin studiofs -- dump_load --ignored

## Validation and Acceptance

Unit tests prove v5/v6 parsing, the base64 round trip, rebind in both directions, and each refusal (v4, newer version, live sessions, snapshots, non-empty Redis target). The live test dumps a PostgreSQL volume, loads it into Redis under an isolated prefix, dumps it from Redis, loads it back into PostgreSQL, and compares checkpoint bytes, head, tail payloads and counters; a second live test loads the v5 fixture into Redis and reads its discovery checkpoint.

## Idempotence and Recovery

A failed Redis load leaves an unpublished, undiscoverable volume. Re-running `load` after five minutes reclaims it (the same reclaim `studiofs init` uses) and starts over. PostgreSQL load stays one transaction.

## Artifacts and Notes

None yet.

## Interfaces and Dependencies

`studiofs_meta::validate_restore_schema_revisions(backend, revisions)`, `studiofs_meta::schema::rebind_metadata_backend(&mut MetadataConfig, url)`, `shared_metadata::admin::rebind_shared_volume_id(bytes, volume_id, redis_key_prefix)`, `SharedVolumeExport::snapshot_entries: u64` (non-deleted Snapshot v2 catalog entries), `ReplayedEventRow::client_timestamp: Option<i64>`.
