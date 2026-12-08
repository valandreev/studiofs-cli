# SFS-1050: Shared PostgreSQL/Valkey backend matrix and multi-client chaos E2E

This ExecPlan is a living document. Keep `Progress`, `Surprises & Discoveries`,
`Decision Log`, and `Outcomes & Retrospective` current. It follows
`.agent/PLANS.md`.

## Purpose / Big Picture

StudioFS volumes can keep shared metadata in PostgreSQL or in a Redis-compatible
server; the certified server is Valkey 9.2.1. Before this change the mounted
end-to-end runner (`crates/studiofs-e2e`, binary `studiofs-e2e`) always mounted
against PostgreSQL, except one smoke scenario that read a Valkey URL from `.env`.
Nothing proved that real mounted clients keep filesystem correctness on Valkey,
or that they survive server crashes and connection stalls.

After this change one command runs the same mounted scenario selection on both
backends and fails unless both pass:

    cargo build -p studiofs -p studiofs-e2e
    target/debug/studiofs-e2e backend-matrix --studiofs-bin target/debug/studiofs \
      --run-id-prefix demo --infra compose --retain always

It writes `target/e2e-runs/demo-backend-matrix.json` and two run sandboxes,
`demo-postgres` and `demo-valkey`. A new scenario,
`mounted-metadata-chaos-multi-client`, runs three writers plus a cold observer
while the harness `SIGKILL`s the metadata server before, during and after
operations, stalls every metadata connection through Toxiproxy, and kills a
mounted client.

## Progress

- [x] (2026-12-08 19:40Z) Infra: `MetaBackend` (`postgres`, `valkey`) in
  `crates/studiofs-e2e/src/infra.rs`; pinned Valkey service under the `valkey`
  Compose profile in `docker/compose.e2e.yml`; `COMPOSE_PROFILES` set for every
  compose command of a Valkey run; Valkey persistence diagnostics; the
  PostgreSQL post-scenario state query runs only on PostgreSQL runs.
- [x] (2026-12-08 19:43Z) Run plumbing: `run --meta-backend`, `meta_backend` in
  `run.json` (`#[serde(default)]` keeps older manifests readable), backend-aware
  `ClientControllerConfig` constructors, and the
  `Scenario::supported_meta_backends` skip (`unsupported_meta_backend`).
- [x] (2026-12-08 19:46Z) Live check: `basic-multi-client-smoke` on Valkey
  passed; PostgreSQL held no StudioFS tables, Valkey held 67 keys with AOF on.
- [x] (2026-12-08 19:50Z) Outage scenarios stop the run's metadata service.
  Backend-neutral scenarios opted in; `backend-matrix` command and selector.
- [x] (2026-12-08 19:55Z) `mounted-metadata-chaos-multi-client` with
  `docker compose kill --signal SIGKILL`, a minimal Toxiproxy HTTP client, and
  a deterministic namespace model.
- [x] (2026-12-08 20:01Z) Stall evidence: each writer must report a metadata
  publication wait and no peer may see a stalled file before the toxic is
  removed.
- [x] (2026-12-08 20:10Z) Product fix: Redis `sfs_frag_upload_begin` accepts an
  exact replay of an `uploaded`/`published` object (red live test first).
- [x] (2026-12-08 20:21Z) Filed SFS-1172 for the unknown-outcome publication
  wedge on Valkey.
- [x] (2026-12-08 20:22Z) CI: `linux-e2e.yml` target `backend-matrix`; chaos
  scenario added to the full PostgreSQL target.
- [x] (2026-12-08 20:25Z) `backend-matrix` over six shared scenarios passed 6/6
  on PostgreSQL and on Valkey (macOS/macFUSE).
- [ ] Windows 11 WinFSP and Linux FUSE runs of the matrix (needs those hosts).
- [ ] Cross-backend Dump v6 migration cases (blocked by SFS-1165).
- [ ] Mixed-release `(0.2.5, 0.2.7)` and `(0.2.6, 0.2.7)` on Valkey volumes.

## Surprises & Discoveries

- Observation: the shared bounded mounted-I/O pool allows one worker outside
  tests, so parallel writers failed with "worker limit reached".
  Evidence: run `sfs1050-valkey-chaos-1`. The chaos scenario owns a pool with
  one worker per writer, as `worker_concurrency` does.
- Observation: a short stall proved nothing; writers finished locally before
  publication was attempted. Waiting for `sync_safety` to report
  `publishing_metadata`/`metadata_sync_pending` made the stall bite and
  exposed both Valkey defects.
- Observation (product): after a client is killed post-PUT and remounted, its
  replay re-begins fragments of an object Valkey already holds as `uploaded`;
  Lua threw `UPLOAD_STATE_CONFLICT` on every flush forever. PostgreSQL inserts
  the object row with `ON CONFLICT DO NOTHING`. Failed 2 of 3 Valkey runs.
- Observation (product, SFS-1172): when a publication times out during a server
  kill and the reconcile also fails, the coordinator's next request has a new
  fingerprint and the adapter refuses it with `CasConflict` on `client_ack`
  forever. Failed 1 of 3 Valkey runs after the first fix.
- Observation: `studiofs discover` still prints "Mounting Redis-backed volumes
  is not supported yet." and mount prints "Invalidation: PostgreSQL sync" for
  Valkey volumes. Cosmetic; not changed here.

## Decision Log

- Decision: Valkey is a Compose profile, not an always-on service.
  Rationale: PostgreSQL runs keep their baseline images and start nothing new;
  the PostgreSQL baseline contract check is unchanged. The pinned Valkey image
  is required only for `--meta-backend valkey`.
- Decision: backend support is opt-in per scenario (default PostgreSQL only).
  Rationale: many scenarios query or stop PostgreSQL directly; an opt-in list
  cannot silently certify a scenario that never ran on Valkey.
- Decision: the run's backend is derived from the controller DSN scheme
  (`redis://`/`rediss://`) instead of a new `ScenarioContext` field.
  Rationale: avoids touching about seventy test literals; the DSN is the single
  source of truth for what the clients mount against.
- Decision: connection stalls use the existing Toxiproxy service with a
  `timeout` toxic (timeout 0) on a new mapped listener.
  Rationale: the issue asks to reuse Toxiproxy, and the toxic holds sockets
  open without forwarding, which is a real partition.
- Decision: fix the upload-ledger replay here, file SFS-1172 separately.
  Rationale: the ledger fix is a few Lua lines with a direct live test; the
  publication wedge changes the unknown-outcome protocol between adapter and
  coordinator and needs its own design and tests. Because Redis/Valkey support
  is unreleased in `0.2.7` (absent in `v0.2.6` and earlier shipped releases),
  there are no shipped Valkey volumes to migrate; existing `0.2.7-dev` Valkey
  test stands initialized with an older Lua revision will fail closed with
  `RepairRequired`. Start a fresh isolated Valkey container/volume for the new
  development build without modifying or flushing an existing shared instance;
  Compose E2E creates fresh disposable volumes per run.

## Outcomes & Retrospective

The matrix command, Valkey fixture, backend-aware skipping, metadata-outage
generalization and the chaos scenario work on macOS/macFUSE. PostgreSQL passes
the chaos scenario 3 of 3 runs. Valkey passes it 2 of 3 runs after the ledger
fix; the remaining failure is SFS-1172. The matrix therefore correctly fails on
Valkey until SFS-1172 lands, which blocks SFS-1052 certification.

## Context and Orientation

`crates/studiofs-e2e` is the mounted E2E runner. `src/infra.rs` owns Docker
Compose (`DockerComposeStack`, `ComposeServiceControl`) and now `MetaBackend`
and `ToxiproxyApi`. `src/client.rs` builds `ClientControllerConfig`, whose
`meta_dsn` is what every `studiofs init/discover/mount` call uses. `src/runner.rs`
runs scenarios (supervised children re-read `run.json`). `src/scenario/` holds
the registry and workloads; `workloads/metadata_chaos.rs` is the new scenario.
`src/backend_matrix.rs` runs one selection per backend and writes the summary.
The Redis upload ledger lives in
`crates/studiofs-meta/src/redis_engine/lua/studiofs_meta_v1.lua`
(`sfs_frag_upload_begin`).

## Validation and Acceptance

    cargo test -p studiofs-e2e
    cargo test -p studiofs-meta --features redis --lib redis_engine
    cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored
    target/debug/studiofs-e2e run mounted-metadata-chaos-multi-client \
      --meta-backend postgres --studiofs-bin target/debug/studiofs --infra compose
    target/debug/studiofs-e2e run mounted-metadata-chaos-multi-client \
      --meta-backend valkey --studiofs-bin target/debug/studiofs --infra compose

Mounted runs need Docker and a native mount driver; `running 0 tests` or a run
where every scenario skipped is not evidence.
