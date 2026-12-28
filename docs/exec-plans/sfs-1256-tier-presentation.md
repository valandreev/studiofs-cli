# Present local tier evidence independently of sync

Maintain this plan per .agent/PLANS.md.

## Purpose / Big Picture

A person checking a mounted volume or a path can distinguish the requested
tier from the most recent observation without mistaking placement for sync.

## Progress

- [x] 2026-12-28 verified clean pin 32110cd6c and preserved the heat branch.
- [x] 2026-12-28 11:39 UTC validated synthetic IPC, JSON and dashboard cases.
- [x] 2026-12-28 11:40 UTC Cargo check, all-targets Clippy with warnings denied and fmt passed. Independent review follows the local commit.

## Surprises & Discoveries

The pinned worker exposes no mounted status snapshot. Manual tier requests
can probe storage and are unsuitable for a read-only status view.

## Decision Log

Define an optional tier field on existing local Health and path entry
responses. Use typed, bounded fields only. Preserve legacy responses when
absent. Leave production collection to the runtime owner.

## Context and Orientation

Under crates/studiofs/src, dashboard/status.rs receives raw authenticated
health, cli/status/summary.rs receives typed health and cli/path_sync/status.rs
decodes individual rows. None needs a second request.

## Plan of Work

Exercise each consumer with fixtures, implement one time-aware projection
in tier_status.rs and show its values in dashboard/web/dashboard.mjs.
Validate omission, expired evidence, exact zero and cold synced paths.

## Concrete Steps

Use two Cargo jobs. Run cargo test -p studiofs --bin studiofs tier_presentation,
then the dashboard, cli::status and cli::path_sync filters. Run node --test
crates/studiofs/src/dashboard/web/dashboard.test.mjs and crate checks.

## Validation and Acceptance

Old messages must retain sync semantics. A fresh observation can show a
hot count above the configured target. An expired observation cannot.

## Idempotence and Recovery

Rerun the fixtures locally with no production mount or remote service.
Ignore absent or incompatible optional fields.

## Interfaces and Dependencies

Serde JSON transports optional scalar measurements and closed reason codes.
The producer must provide evidence timestamps and an explicit validity end.

## Artifacts and Notes

Keep build logs under target. No activation or scheduler changes.

## Outcomes & Retrospective

Initial plan recorded before presentation work.

Revision at 11:39 UTC. The initial dashboard::status filter selected no
tests, so three explicit legacy controls were run and passed. Four new
tier_presentation tests failed because the old responses omitted tier
evidence, then all four passed. The dashboard test initially found no tier
row and then passed with all 28 existing tests. The final Rust command was

    cargo test -p studiofs --bin studiofs -- dashboard::tests:: cli::status:: cli::path_sync:: tier_presentation diagnostics::tests::diagnostics_runtime_snapshot --skip cli::dashboard:: --test-threads=2

All 68 passed including future timestamps, stale restoration, disconnected
volumes and wait-synced controls. The dashboard suite passed 29 tests.
The independently supplied worker API remains unavailable on this pin.
See docs/local-status-api.md for the handoff contract. No live placement
readings are produced by this leaf.

## Integration with the mounted worker

The integrated candidate combines the presentation leaf with runtime
`203fee627`. A focused test first failed at the missing observed sample.
Project the local worker snapshot into Health and reuse the existing
runtime and dashboard adapters. Preserve the worker's deadlines, reject
overflow and keep path estimates absent without generation evidence.
Recheck the presentation filters above, UI tests, both controller fixtures,
two-client FUSE service, fallback and takeover. Confirm a disabled or
disconnected mount cannot reuse another mount's totals. Keep concurrent
backup and automatic movement qualification separate.
