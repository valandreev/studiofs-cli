# Serve per-path diagnostics on the mounted process

Maintain this living ExecPlan according to .agent/PLANS.md.

## Purpose / Big Picture

An authenticated local caller can inspect a mounted path and wait for publication of a fixed set of files. The mount owns the observation. Existing health clients keep polling without path scans. Exercise both features with synthetic local mounts and JSON frames in the studiofs binary tests.

## Progress

- [x] 2026-12-26 15:24Z Read SFS-1101, accepted ADR 0016, the local-first contract, the validation matrix and the IPC and VFS interfaces at d6a8fcacd.
- [x] 2026-12-26 15:30Z Establish failing wire and compatibility examples, then implement negotiation.
- [x] 2026-12-26 15:36Z Exercise local status pages, waits, errors and shutdown through the transport.
- [x] 2026-12-26 15:38Z Verify 104 diagnostics tests, package check, strict all-target Clippy, formatting and diff checks.
- [ ] Independent Gemini Full Access review of the local commit before integration.

## Surprises & Discoveries

The collector checks exact v5 discovery and session versions. The VFS serializes observations but keeps BarrierToken opaque. The server currently detaches connection handlers on stop.

## Decision Log

On 2026-12-26 use an optional version offer on the existing authenticated session request. A v5 server ignores unknown fields. Keep discovery and unextended session replies at 5 so deployed collectors still accept this mount. Use only local disposable fixtures.

## Outcomes & Retrospective

The first three tests failed on unknown tags and a v5 reply. Two wire tests passed after negotiation and the live fixture then passed after dispatch. With local sockets enabled, five tests passed and three failed on a v6 tag sent to the legacy peer, mismatched identity and an active wait surviving shutdown. All eight passed after the transport changes. Two more tests passed for locked discovery and golden replies. This work excludes CLI changes, shared metadata, mounted platform qualification and release actions.

## Context and Orientation

In crates/studiofs/src/diagnostics, protocol.rs defines newline-delimited JSON. discovery_transport.rs accepts Unix sockets and Windows pipes. session_service.rs checks authentication. live_source.rs holds the live StudioVfs. Its subtree_status returns names as bytes and global parent indices. A barrier captures publication requirements once and wait_sync_barrier checks them against a deadline. Only the VFS decides success.

## Plan of Work and Milestones

First negotiate version 6 on one authenticated connection and verify session identity before sending PathStatus or WaitSynced. Test exact legacy replies and unsupported on an older server. Then add mount-scoped path processing to diagnostics and call it from the existing worker. Check bounded relative paths before NamespaceResolver, retain a single walk for paging, and pass absolute wait deadlines to the VFS. Observe typed failures on shutdown. Finally run focused regression tests and lint checks.

## Concrete Steps

From the checkout root use CARGO_BUILD_JOBS=4 with an isolated copy of the active 0.3.3 Cargo target. Run the following offline.

    cargo test --offline -p studiofs --bin studiofs ipc_v6
    cargo test --offline -p studiofs --bin studiofs diagnostics::
    cargo check --offline -p studiofs
    cargo clippy --offline -p studiofs --all-targets -- -D warnings
    cargo fmt --all -- --check
    git diff --check

## Validation and Acceptance

The new wire tests should initially reject unrecognized tags or return version 5 on a v6 offer. After implementation require nonzero passing tests for both generations, bounded frames, preserved progress, invalid inputs, expiration and mount loss. No remote services are required.

## Idempotence and Recovery

Rerun filters against fresh temporary fixtures after each change. Keep logs under target and avoid changing the source build cache or other branches.

## Artifacts and Notes

The request limit is 64 KiB and the response limit is 4 MiB including the newline.

## Interfaces and Dependencies

Use Tokio tasks, existing owner-only discovery and authentication, studiofs_vfs namespace resolution, subtree_status, capture_sync_barrier and wait_sync_barrier. Expose typed client methods on LocalDiagnosticsClient for the next ticket.

Initial revision records the compatibility constraint and verification steps.

Revision at 15:36Z records the red and green evidence after the transport work.

Revision at 15:38Z records validation on Linux. The diagnostics filter passed 104 tests including all ten ipc_v6 cases. The sandbox initially refused local socket creation. Run these socket tests with permission to bind temporary local sockets. No remote fixture is involved. This host lacks the Windows target and no live platform mounts were used.

PathTarget::Start takes a mount-relative path and an optional node budget. Use a dot for the root. PathTarget::Resume accepts the returned cursor for status or the token for waits. PathPage offsets and parent indices are global. Cursor lifetime is sixty seconds between pages and two walks may be held per mount. The wire step_timeout is in milliseconds. A capture that times out before the VFS supplies a token returns step_timeout. Reuse the VFS reason codes as supplied. The provisional VFS has no separate backend outage reasons. Keep the commit local pending the corrected integrated base and independent review.
