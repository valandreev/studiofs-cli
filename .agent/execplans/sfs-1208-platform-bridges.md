# SFS-1208 platform bridge callback safety

## Purpose and context
Protect native request lifetimes during panic and shutdown, preserve WinFSP timestamp and create semantics, and keep FSKit dispatch responsive. The adapters under crates/studiofs-{linux-fuse,winfsp,macfuse} own these boundaries.

## Progress
- [x] 2026-12-13 Read issue, bridge contract and request paths.
- [x] 2026-12-13 Reproduce boundary failures and implement fixes.
- [x] 2026-12-13 Validate available hosts and record gaps.

## Plan of work and interfaces
In linux-fuse/src/low_level.rs track reply ownership through native replies and async write admission. Catch panics at each export. In csrc/low_level_ops.c atomically publish the loop TID and signal handler. In winfsp/src/context.rs omit unrepresentable FILETIME and recover request options. In macfuse/src/fskit.rs queue owned notification bytes, stop admission and close the channel before joining the worker and roll back rejected synthetic opens in adapter.rs.

## Concrete steps and validation
From the checkout root run cargo test -j 3 -p studiofs-winfsp --lib filetime and on Linux cargo test -j 3 -p studiofs-linux-fuse --lib callback_panic and exit_signal separately. Expect one fallback only before reply transfer. On macOS run cargo test -j 3 -p studiofs-macfuse --lib fskit_invalid with MFMount enabled. Expect a terminated name with namelen excluding NUL and bounded admission.

## Discoveries and decisions
The Linux bridge has 28 request callbacks plus seven lifecycle and configuration exports. FORGET needs reply_none. The async task guard already owns cancellation replies.

## Idempotence and recovery
Tests use isolated target directories and can be repeated. No mount or shared service changes are required. Revert the task commit to undo.

## Outcomes and artifacts

The FILETIME regression initially overflowed in debug. With checked conversion, four Windows tests passed using cargo test -j 3 -p studiofs-winfsp --lib -- filetime_omits winfsp_runtime_stats_create build_basic_info_setattr_args winfsp_create_disposition. The create test exercises fallback options outside the WinFSP dispatcher.

The injected panic escaped the initial unguarded callback. With ownership tracking, 11 WSL tests passed using cargo test -j 3 -p studiofs-linux-fuse --lib -- callback_panic exit_signal forget_request inline_write small_async_writes async_write_shutdown_aborts completed_async_write init_callback. Four more passed with filters rejected_open_transaction open_liveness_is_installed rejected_directory_reply reply_entry_commits_only readdirplus_rejected_reply. The signal test now requires both deliveries. Atomic forwarding drains before TID retirement.

For each native crate, cargo check -j 3 -p <crate> and cargo clippy -j 3 -p <crate> --all-targets -- -D warnings passed. Formatting passed for all three crates. No mounted E2E was run.

The OSXFUSE implementation (https://github.com/osxfuse/fuse/blob/master/lib/fuse_lowlevel.c#L2149-L2154) sets namelen to the byte count and sends namelen + 1 bytes. The extracted serializer test initially observed [195, 169] instead of [195, 169, 0]. After correction, two isolated Rust tests passed for serialization and worker backpressure/drain. That initial version drained the queue before close and serialized sends with close. The review follow-up below supersedes that behavior.

The WSL aarch64-apple-darwin check with studiofs_fskit enabled stopped in ring because the Apple SDK header TargetConditionals.h is unavailable. Native macOS validation still requires the FSKit tests above and cargo test -j 3 -p studiofs-macfuse --lib rejected_runtime_stats_open_releases_snapshot.

Revision 2026-12-13 records focused results and separates portable checks from native platform coverage.

## FSKit review follow-up, 2026-12-13

- [x] Verified the macFUSE 5.3.3 Mount submodule at 313b9c68d04cd779bffc9f8bd9f32a4e1f5baf70. [MFMount](https://github.com/macfuse/mount/blob/313b9c68d04cd779bffc9f8bd9f32a4e1f5baf70/Mount/Bridge/MFMount.swift#L87-L99) opens XPC. [Channel](https://github.com/macfuse/mount/blob/313b9c68d04cd779bffc9f8bd9f32a4e1f5baf70/Mount/Channel/Channel.swift#L134-L145) resolves the pending transport on close. [XPCTransport](https://github.com/macfuse/mount/blob/313b9c68d04cd779bffc9f8bd9f32a4e1f5baf70/Mount/Channel/XPC/XPCTransport.swift#L255-L280) explicitly supports multiple sending threads, each with its own message. Its [listener cancellation](https://github.com/macfuse/mount/blob/313b9c68d04cd779bffc9f8bd9f32a4e1f5baf70/Mount/Channel/XPC/XPCTransport.swift#L63-L109) releases connection waiters. Interrupt only wakes receivers. Device-backed test sockets do not model XPC cancellation.
- [x] Removed the shared send lock. Retain each native operation under the channel mutex and take the owner once on close. Worker drop disconnects admission, closes before joining on normal return and unwind, and discards backlog. Both adapter wrappers expose the monotonic failure count for rejected frames and failed sends. Semantic batch coverage stays Unsupported.
- [x] The extracted original worker delivered a second frame after shutdown began. Reintroducing the shared lock in a disposable harness blocked both reply and teardown tests. Four focused tests passed in WSL with extracted Rust code, stand-in MFMount and fixture, and real Unix sockets. Windows cargo check and clippy --all-targets -- -D warnings passed for studiofs-macfuse with -j 3 and isolated target/sfs1208-macfuse. Windows excludes the macOS implementation. Formatting and git diff --check passed.
- [ ] Run cargo test -j 3 -p studiofs-macfuse --lib fskit_invalid on macOS with MFMount detected and verify four tests execute. Both rust.yml and smoke.yml are manual workflows that install macFUSE and run the library tests. Neither requires MFMount detection or exercises the opt-in FSKit mount sanity test. Actual framework cancellation, mounted XPC and DESTROY ordering remain unverified here.
