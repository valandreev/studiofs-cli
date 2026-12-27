# Stream mounted metadata searches to studiofs find

Maintain this living ExecPlan according to [.agent/PLANS.md](../PLANS.md).
It builds on [the serving view](sfs-1108-find-foundation.md).

## Purpose / Big Picture

An artist can run `studiofs find shots seq01 --iname '*.exr' --print0`
against a running mount and receive local names before upload. A script can
request JSON lines and distinguish complete, truncated and interrupted output.

## Progress

- [x] 2026-12-27 11:02 UTC. Verified clean base 6906de76, read both tickets and ADR 0021 and traced session shutdown, authentication and the VFS sink.
- [x] 2026-12-27 11:07 UTC. Verified version selection, streaming, admission and cancellation over local sockets.
- [x] 2026-12-27 11:11 UTC. Verified the tagged binary, diagnostics regressions, formatting, compilation and strict Clippy for SFS-1111.
- [x] 2026-12-27 11:13 UTC. Ran the CLI process tests before and after registering Find in read-only startup.
- [x] 2026-12-27 11:16 UTC. Verified all formats, deadlines on test peers, target selection, request caps, interruption and loss of mount ownership.
- [x] 2026-12-27 11:31 UTC. Verified shutdown during admission and an oversized single-entry reply on a Unix socket.

## Surprises & Discoveries

A test that cancelled before sending the Find frame reached a broken pipe
because the outer read loop already checks cancellation. Test the narrower
race after authentication by dispatching a decoded request to Find while
the mount holds both permits for shutdown.

The server stops client handlers after a deadline. Dropping a blocking task
handle lets work continue, so a Find must remain owned through shutdown.
The existing walker already checks every component before resolving the root
and releases the read snapshot before passing matches to a sink.

The published v0.3.3 client compares SessionInfo to exactly 6. The original
server returned 5 for any offer below the maximum, which would break the
released client after a simple version bump. The first simultaneous fixtures
also exposed the short Unix endpoint fallback, which hashes only the mount
name and process ID. Use a distinct name for each independent server.

An extended Windows prefix can hide a drive-relative path. Check the drive
after removing the prefix, before computing an absolute path. Also reject
bad reply components before appending them to the local mount point. The
server remains responsible for validating every root component before
lookup. Tests exercise both boundaries.

## Decision Log

On 2026-12-27 the author chose the accepted ADR 0021 over the earlier ticket
numbering. Preserve v5 discovery and the released v6 path operations. Use
the mount's own worker limits and cancellation independently of the v6
continuation slots. Leave filters and traversal unchanged.

On 2026-12-27 the author limited each encoded frame to 128 entries and
4 MiB including the newline. Serialize into reusable fixed storage, bisect a
chunk on overflow and stop if one entry cannot fit. A one-frame channel
applies backpressure. The handler monitors the peer while draining, drops
the receiver to unblock a stalled send and joins before returning its slot.
Shutdown cancels the mount and drains both slots before retiring handlers.

On 2026-12-27 the author reused the bounded status mount-record scan and
the owner and identity checks. Compare prefixes by component to retain Unix
bytes and Windows spelling. Check the owner again before reporting stats.
FindQuery validates both time bounds against one clock sample before any
discovery. Native interrupt handling closes the connection even if stdout
blocks. A broken stdout pipe is distinct from a broken diagnostics pipe.

## Outcomes & Retrospective

Linux socket tests exercise the real serving view and v5/v6 compatibility.
Separate executable tests use a scripted peer to send exact byte paths,
interrupt the stream or report a mounted error. No live volume was used.
Native Windows and macOS acceptance require their respective test hosts.

## Context and Orientation

All paths here start at crates/studiofs/src unless stated otherwise. The
diagnostics service carries newline-delimited JSON over an owner-only local
socket or named pipe. SessionInfo verifies the process and mount identity.
cli/mount/session.rs stops that service before shutting down the virtual
filesystem (VFS). The VFS owns the current directory and writer state.

## Plan of Work

First extend diagnostics/protocol.rs and session_service.rs for version 7.
In discovery_transport.rs route authenticated Find to a dedicated worker,
using the mount's PathDiagnostics for lifetime, and in client.rs share the
verified connection. Encode bounded batches and require a terminal reply.
Second add cli/find.rs and register it with clap and the binary. Validate
filters and paths, discover the deepest matching mount without following
links and render each batch, retaining entries only for one JSON document.

## Concrete Steps

Run from the repository root, using disposable fixtures under target.
Start with failing protocol and CLI tests. Rerun after each implementation.

    cargo test -p studiofs --bin studiofs ipc_v7
    cargo test -p studiofs --bin studiofs cli::find
    cargo test -p studiofs --test find_cli
    cargo test -p studiofs --bin studiofs cli::tests
    cargo test -p studiofs --bin studiofs cli::status
    cargo test -p studiofs --bin studiofs cli::mounted_runtime
    cargo test -p studiofs --bin studiofs diagnostics
    cargo test -p studiofs --bin studiofs path_sync
    cargo check -p studiofs
    cargo clippy -p studiofs --all-targets -- -D warnings
    cargo fmt -p studiofs -- --check
    git diff --check

## Validation and Acceptance

A verified v7 socket must return raw path bytes once in traversal order and
finish with visited, matched and truncated. Two stalled readers must leave
health available and a third search busy. Disconnect and stop must release
workers. Legacy offers must keep working. CLI tests must cover invalid and
missing targets, partial streams, native path and NUL output, JSON and JSON
lines. Only a terminal success confirms completeness.

## Idempotence and Recovery

Repeat focused tests in this checkout. Each fixture has its own temporary
metadata and endpoint. No mounted volume, service credentials or publication
are needed. Keep logs in target/find-logs and commit only each milestone.

## Artifacts and Notes

The isolated first run failed seven tests, including a v7 offer answered
with 6 and acceptance of an unterminated frame. Two more client tests failed
with the one-reply exchange. The streaming implementation passed all ten.
All fifteen path_sync fixtures initially rejected the new offer. Changing
only their expectation of the offer to 7 retained the v6 server reply and
all fifteen passed. Logs are in target/find-logs.

## Interfaces and Dependencies

Use studiofs_vfs::find::FindFilters::compile and StudioVfs::walk_serving_view.
Send owned frames through bounded Tokio channels. CancellationToken signals
the walker. Use clap for arguments and serde_json for both wire and output.

Created 2026-12-27 to record the two independently reviewable milestones.

Revision 2026-12-27. Added a separate executable compatibility check so that
the negotiation tests also exercise the actual v0.3.3 parser. In a fresh
checkout with the tag available run the following from the repository root.

    mkdir -p target/v033-source target/find-logs
    git archive v0.3.3 | tar -x -C target/v033-source
    cargo build --locked --offline --manifest-path target/v033-source/Cargo.toml --target-dir target -p studiofs --bin studiofs
    cp target/debug/studiofs target/find-logs/studiofs-v033
    STUDIOFS_V033_BIN="$PWD/target/find-logs/studiofs-v033" cargo test -p studiofs --bin studiofs released_binary_status_and_wait_against_v7 -- --ignored
    cargo test -p studiofs --test path_sync_cli --test production_lint_policy_test

The build script reads the outer Git identity for the version suffix. All
1,536 extracted files matched the tag by content. The executable returned
0 for recursive status and 5 for the bounded wait, one compatibility test
passed. The diagnostics filter passed 129 with this one opt-in case skipped,
the CLI regression passed six and the lint policy passed seven. A redundant
clone in the frame test was removed before the successful strict lint run.

Revision 2026-12-27. Recorded SFS-1113 process coverage and the checks
added after observing the extended drive prefix and malformed reply failures.
Initially seven tests failed with no Find command. Then three of four unit
tests and nine of ten process tests passed. The new path checks fixed both
failures. A focused long_root assertion then exposed the generic error for
oversized encoded requests. Report the 64 KiB limit without request content.
Keep Unix fixtures inside the test module so the production panic check can
exclude them. All five Find unit tests and ten process tests now pass.

The final Linux run also passed 129 diagnostics checks and the separate
v0.3.3 binary case, 16 CLI parser checks, 33 status checks, 15 path-sync
checks, four mounted-runtime checks, six path command integration tests and
seven production policy checks. One status test also matches diagnostics.
This gives 225 distinct passing tests. Package check, strict all-target
Clippy, formatting and diff checks passed. See target/find-logs/final-linux.log.

Revision 2026-12-27 after SFS-1111 review. Reproduce with the command below.

    cargo test -p studiofs --bin studiofs diagnostics::tests::ipc_v7:: -- --skip released_binary_status_and_wait_against_v7

Before the change the dispatched request returned busy with both permits
held during shutdown. Eleven tests passed and one failed. Check cancellation
before and immediately after the permit attempt, including a failed attempt.
All twelve tests now pass. The Unix socket test also rejects a single entry
whose encoded octets exceed the response limit. ADR 0021 documents why
clients keep both halves of the connection open. Local logs are under
`target/find-logs/shutdown-*.log`.
