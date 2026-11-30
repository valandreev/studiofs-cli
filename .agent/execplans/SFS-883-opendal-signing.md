# Migrate OpenDAL and S3 signing for StudioFS 0.2.6

This living ExecPlan follows `.agent/PLANS.md`. Keep Progress, Surprises & Discoveries, Decision Log, and Outcomes & Retrospective current.

## Purpose / Big Picture

StudioFS 0.2.6 must use patched XML parsers when communicating with an S3 endpoint. Existing mounts must continue to read encrypted and compressed objects byte for byte and pick up a replaced S3 key pair on the next request. Janitor must continue to list lazily, bound concurrent S3 work, and confirm uncertain deletion results before advancing claims.

## Progress

- [x] (2026-11-30) Read SFS-883 and create its branch from main at `f44e042c`.
- [x] (2026-11-30) Port the OpenDAL operators, TLS clients, credential provider, and tests.
- [x] (2026-11-30) Review the lockfile, remove the two RustSec exceptions, and regenerate the reviewed license inventory. Strict notice generation found zero unresolved entries.
- [x] (2026-11-30) Complete focused checks, run the native WinFSP smoke, and record the outstanding release gates.
- [x] (2026-11-30) Address PR #1090 review findings for credential rotation, DeleteObjects acknowledgements, HTTP 409 retries, redirect policy, and release notes.
- [x] (2026-11-30) Validate the review fixes with targeted package checks, loopback regressions, and live RustFS tests.
- [x] (2026-11-30) Address the second review of PR #1090 with strict and bounded DeleteObjects acknowledgement parsing, bounded HTTP 409 inspection, an explicit S3 Express volume configuration error, and a signature-verifying rotation test.
- [x] (2026-11-30) Complete second-round focused validation, including the five selected live S3 tests.

## Surprises & Discoveries

OpenDAL 0.59 splits S3, HTTP transport, and middleware into separate crates. Setting an operation context explicitly allows each mounted I/O profile to keep its own HTTP connection pool.

Reqsign 3.3 validates newly loaded header-signing credentials against a ten-second operation deadline. Its cache accepts credentials with more than 120 seconds left. The original 30-second expiry let a backward clock step of more than 90 seconds make an old pair cacheable again. The S3 builder does not expose a way to disable the reqsign cache, but it can delegate signing to the HTTP transport. StudioFS does not use presigned URLs for mounted payload requests.

OpenDAL 0.59 requests quiet DeleteObjects responses and interprets the absence of a matching error as success. Its XML deserializer accepts a top-level `Error` as an empty delete result, and unmatched error entries are ignored. The HTTP transport validates the XML root and the error key/version pairs before OpenDAL sees an HTTP 200 batch result. A malformed acknowledgement leaves the Janitor claims retryable. Valid partial failures still use bounded single-key confirmation. Range tests observe the raw reader's asynchronous open operation, where OpenDAL performs streamed range I/O.

OpenDAL 0.59.5 writes per-object conditional ETags into the DeleteObjects XML, so a batch can be conditional without an HTTP `If-Match` header. It also recognizes S3 Express directory buckets and builds a zonal endpoint and a session credential provider for the `s3express` signing scope. StudioFS 0.2.5 used path-style addressing with OpenDAL 0.55.0, whose S3 builder signs with the `s3` scope. StudioFS's reqsign 0.16.5 custom loader supplied a static pair at request time without a session token. That mounted path could not authenticate directory-bucket object requests.

## Decision Log

Keep this migration independent of the redb upgrade. Use the existing ring provider and WebPKI roots through an explicit rustls configuration for the HTTP clients. When the mount has a rotating credential holder, disable OpenDAL's signing and call reqsign's SigV4 request signer directly in the transport with an atomic snapshot of the current pair. Static operators keep the OpenDAL signer. Both paths retain the same HTTP transport and independent connection pools per profile.

Restore temporary status for unclassified HTTP 409 responses to unconditional requests other than DeleteObjects. Keep recognized S3 codes and conditional requests under OpenDAL's existing classification. Inspect at most 64 KiB for the fallback and hand oversized conflicts to OpenDAL with their original status and an empty body so its HTTP-status classification applies. Reject HTTPS-to-HTTP redirects and keep reqwest's default redirect limits for other scheme transitions.

Read DeleteObjects acknowledgements into a buffer capped at 8 MiB. Require a single `DeleteResult` with the standard S3 namespace or no namespace, and accept only `Deleted` and `Error` as direct children in the root namespace. XML declarations and comments such as a trailing provider comment are valid in their document positions. Oversized or invalid acknowledgements leave claims retryable. Reject directory buckets when building a DataStore profile, including profiles with a static credential pair. The mount's transport-level signer is for general-purpose S3 buckets.

Keep environment proxy matching enabled through reqwest's default client builder. The OS system-proxy feature stays disabled, matching the previous direct client features. The explicit rustls configuration avoids a process-wide provider install and preserves the trust store even though reqwest compiles its platform verifier.

## Plan of Work

Update the workspace dependencies in `Cargo.toml`, removing the reqsign 0.16 pin. In `crates/studiofs-data/src/store.rs`, port DataStore and its raw test services, preserving range and multipart behavior, deadline ordering, retry limits, and per-profile pools. Audit the S3 signer cache against the credential holder contract and extend the rotation regression to all profiles. Port the HTTP request gate and batched deletion in `crates/studiofs-data/src/janitor.rs`; the CLI continues to own claim and safety decisions. Update the direct operator constructions and HTTP callers in the CLI, VFS tests, and E2E harness.

Apply `cargo update -p wayland-scanner --precise 0.31.11`. Use `cargo tree -i quick-xml --target all` and version-specific inverse trees, then remove the obsolete ignores in `.cargo/audit.toml`. Review changed package evidence per `docs/legal/license-compliance.md`, renew the baseline, and run the strict release notice generator. Update current 0.2.6 release documentation alongside the audit rationale.

## Validation and Acceptance

From the repository root, run `cargo fmt --all -- --check`, `git diff --check`, `cargo audit`, and package-scoped `cargo check --all-targets` and `cargo clippy --all-targets -- -D warnings` for studiofs-data, studiofs-vfs, studiofs, and studiofs-e2e. Select nonzero tests for credential rotation, range/multipart I/O, scheduler behavior, bounded Janitor listing/deletion and E2E runner coverage. Use isolated RustFS objects and the configured service settings for existing live tests. Rebuild StudioFS and use a registered scenario if native Windows mounting is available. Record sealed 0.2.5 fixture interoperability, other native platforms, and comparative performance separately.

## Outcomes & Retrospective

The target-wide graph resolves `quick-xml 0.42.0` for OpenDAL and reqsign, and `quick-xml 0.41.0` for the Wayland scanner proc macro. Reqwest resolves solely to 0.13.5. Unignored Cargo audit reports zero vulnerabilities and 28 allowed warnings. The reviewed inventory covers 684 packages and strict notice generation succeeds.

The first RustFS run found a fixture using the default OpenDAL transport. Switching it to the explicit transport restored the HTTPS tests. The first subprocess-based CLI dry-run lacked a built executable. All three selected CLI live tests passed after building the binaries.

The final focused commands and results follow. In the PowerShell commands, use
`$packages = @('-p','studiofs-data','-p','studiofs-vfs','-p','studiofs','-p','studiofs-e2e','--all-targets')`.

| Command | Result |
| --- | --- |
| `cargo fmt --all -- --check` and `git diff --check` | Passed |
| `cargo check --locked @packages` | Passed |
| `cargo +1.95.0 check --locked @packages --target-dir target/sfs-883/msrv-check` | Passed |
| `cargo clippy --locked @packages -- -D warnings` | Passed |
| `cargo test --locked -p studiofs-data --lib -- store::tests janitor::tests` | 58 passed |
| `cargo test --locked -p studiofs-vfs --lib -- fetch::tests upload::tests` | 41 passed |
| `cargo test --locked -p studiofs --bin studiofs cli::janitor::tests` | 58 passed, 12 ignored |
| `cargo test --locked -p studiofs-e2e --lib scenario::workloads::compression::tests` | 4 passed |
| `cargo test --locked -p studiofs-data --test integration_test -- --ignored put_and_get_object large_multi_object_write https_endpoint_fixture_put_get_when_configured janitor_listing_is_byte_ordered_with_last_modified_across_pages` | 4 passed on HTTPS RustFS |
| `cargo test --locked -p studiofs-data --test integration_test -- --ignored https_endpoint_fixture_put_get_when_configured` | 1 passed with a loopback HTTPS CONNECT proxy, which observed 2 tunnels |
| `cargo test --locked -p studiofs-data --test janitor_live -- --ignored janitor_live_s3_uses_multi_delete_and_cleans_exact_versions` | 1 passed |
| `cargo test --locked -p studiofs --bin studiofs -- --ignored live_cli_dry_run_keeps_eligible_candidate_and_object sfs973_live_s3_resumable_listing_covers_every_object cancellation_drains_live_postgres_claim_and_rustfs_delete_before_unlock` | 3 passed on RustFS and PostgreSQL |
| `cargo build --locked -p studiofs -p studiofs-e2e` | Passed |
| `target/debug/studiofs-e2e.exe run basic-multi-client-smoke --platform windows-winfsp --infra env --studiofs-bin target/debug/studiofs.exe --run-id sfs-883-winfsp-smoke --retain always --timeout 4m` | Preflight passed. The shared PostgreSQL schema rejected the older client before mounting. |
| `target/debug/studiofs-e2e.exe run basic-multi-client-smoke --platform windows-winfsp --infra env --studiofs-bin target/debug/studiofs.exe --run-id sfs-883-winfsp-isolated --retain always --timeout 4m` | 1 passed on a fresh, temporary PostgreSQL schema and the configured RustFS. Runner and schema cleanup succeeded. |
| `cargo tree -i quick-xml --target all` | Cargo reported ambiguity and named both patched versions |
| `cargo tree -i quick-xml@0.41.0 --target all` and `cargo tree -i quick-xml@0.42.0 --target all` | Passed |
| `cargo tree -i reqwest@0.12.28 --target all` | Cargo found no matching package |
| `cargo audit` and `cargo audit --json` | Passed, zero vulnerabilities or ignored advisories |
| `cargo deny --locked check licenses` | Passed |
| `python docs/legal/generate-third-party-notices.py --self-test` and `python docs/legal/generate-third-party-notices.py --release --output-dir target/sfs-883/release-notices` | Passed, zero unresolved entries |

The WinFSP runner used the freshly built StudioFS executable with SHA-256
`5dd2950288af809b4c31dc61146cd0d72e2668d69b1f38334af490ae2ad93d97`.
Native Linux and macOS, interoperability with sealed 0.2.5 fixtures (SFS-1137), and comparative performance remain release validation gates.

### PR #1090 review follow-up

The rollback regression initially reproduced a request signed with the previous key after a simulated ten-minute rollback. The bare HTTP 409 regression failed before the default profile retried. With DeleteObjects validation disabled, a fake provider that returned HTTP 200 and a top-level `Error` caused two claims to settle as deleted. The corrected test verifies both that response and a `DeleteResult` containing an unmatched error key. The transport tests also cover a mismatched version, an empty quiet result with a namespace, and the redirect scheme combinations.

| Command | Review follow-up result |
| --- | --- |
| `cargo fmt --all -- --check` and `git diff --check` | Passed |
| `cargo check --locked -p studiofs-data -p studiofs --all-targets` | Passed |
| `cargo clippy --locked -p studiofs-data -p studiofs --all-targets -- -D warnings` | Passed |
| `cargo test --locked -p studiofs-data --lib -- store::tests janitor::tests http::tests` | 60 passed |
| `cargo test --locked -p studiofs --bin studiofs -- cli::janitor::tests cli::janitor::pipeline` | 59 passed, 12 ignored |
| `cargo test --locked -p studiofs-data --test integration_test -- --ignored put_and_get_object large_multi_object_write https_endpoint_fixture_put_get_when_configured janitor_listing_is_byte_ordered_with_last_modified_across_pages` | 4 passed on configured HTTPS RustFS, including key rotation, encrypted range reads, multipart I/O, and Janitor listing |
| `cargo test --locked -p studiofs-data --test janitor_live -- --ignored --exact janitor_live_s3_uses_multi_delete_and_cleans_exact_versions` | 1 passed on configured RustFS |

The first RustFS attempt failed at the test bucket probe in the sandbox. The rerun used native Windows networking and a process-local proxy bypass for the configured endpoint.

### PR #1090 second review follow-up

Before the fixes, five focused regressions failed. The guard accepted a foreign namespace and an oversized acknowledgement, treated a conditional DeleteObjects 409 and an oversized 409 as temporary, and built a DataStore for a directory bucket. The CLI fixture now checks that a nested error leaves both claims retryable and that a valid trailing comment permits both claims to settle. The rotation fixture keeps the same access-key ID and recalculates the signature over each captured HTTP request with the expected secret on all three profiles. It also checks the request that was already in flight when the holder changed.

The rotation regression failed at the signature assertion when the fixture kept the old secret, then passed after restoring the replacement. The five live tests used the configured HTTPS S3 endpoint with a process-local proxy bypass. The dedicated HTTPS fixture endpoint reused that endpoint, and the scratch tests used `us-east-1` because the environment did not specify a region.

| Command | Second review result |
| --- | --- |
| `cargo fmt --all -- --check` and `git diff --check` | Passed |
| `cargo clippy --locked -p studiofs-data -p studiofs --all-targets -- -D warnings` | Passed |
| `cargo test --locked -p studiofs-data --lib -- store::tests janitor::tests http::tests` | 65 passed |
| `cargo test --locked -p studiofs --bin studiofs -- cli::janitor` | 59 passed, 12 ignored |
| `cargo test --locked -p studiofs-data --test integration_test -- --ignored put_and_get_object large_multi_object_write https_endpoint_fixture_put_get_when_configured janitor_listing_is_byte_ordered_with_last_modified_across_pages` | 4 passed on configured HTTPS S3 |
| `cargo test --locked -p studiofs-data --test janitor_live -- --ignored --exact janitor_live_s3_uses_multi_delete_and_cleans_exact_versions` | 1 passed on configured HTTPS S3 |
