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
- [x] (2026-11-30) Merge `origin/main` (`f177f70b`, with the SFS-1137 0.2.5 baseline and the 0.2.6 version bump) into the PR branch without conflicts as `978eb975`. The dependency outcome, focused gates and audit are unchanged.
- [x] (2026-11-30) Run the sealed 0.2.x payload fixtures through the 0.2.6 build, 0.2.5 <-> 0.2.6 WinFSP interoperability with the published v0.2.5 binary, and a three-run `studiofs bench` comparison on the configured RustFS and an isolated PostgreSQL schema.

## Surprises & Discoveries

OpenDAL 0.59 splits S3, HTTP transport, and middleware into separate crates. Setting an operation context explicitly allows each mounted I/O profile to keep its own HTTP connection pool.

Reqsign 3.3 validates newly loaded header-signing credentials against a ten-second operation deadline. Its cache accepts credentials with more than 120 seconds left. The original 30-second expiry let a backward clock step of more than 90 seconds make an old pair cacheable again. The S3 builder does not expose a way to disable the reqsign cache, but it can delegate signing to the HTTP transport. StudioFS does not use presigned URLs for mounted payload requests.

OpenDAL 0.59 requests quiet DeleteObjects responses and interprets the absence of a matching error as success. Its XML deserializer accepts a top-level `Error` as an empty delete result, and unmatched error entries are ignored. The HTTP transport validates the XML root and the error key/version pairs before OpenDAL sees an HTTP 200 batch result. A malformed acknowledgement leaves the Janitor claims retryable. Valid partial failures still use bounded single-key confirmation. Range tests observe the raw reader's asynchronous open operation, where OpenDAL performs streamed range I/O.

No registered `studiofs-e2e` scenario mixes 0.2.5 and 0.2.6 clients on `--infra env`. `mounted-forward-compat-matrix` uses per-client binaries, but it pairs 0.2.5 with the compiled test successor and requires Compose PostgreSQL and RustFS. `janitor-live-benchmark` also requires Compose. On WinFSP, a freshly discovered client denies mutations until its mount lifecycle reaches `live` (1 to 9 seconds here). It shows published files only after event replay, about 1.1 seconds after the drive appeared. Both 0.2.5 and 0.2.6 reject `studiofs bench Z:\` at the drive root with "Access is denied" for `.studiofs-benchmark`. A subdirectory target works.

OpenDAL 0.59.5 writes per-object conditional ETags into the DeleteObjects XML, so a batch can be conditional without an HTTP `If-Match` header. It also recognizes S3 Express directory buckets and builds a zonal endpoint and a session credential provider for the `s3express` signing scope. StudioFS 0.2.5 used path-style addressing with OpenDAL 0.55.0, whose S3 builder signs with the `s3` scope. StudioFS's reqsign 0.16.5 custom loader supplied a static pair at request time without a session token. That mounted path could not authenticate directory-bucket object requests.

## Decision Log

Keep this migration independent of the redb upgrade. Use the existing ring provider and WebPKI roots through an explicit rustls configuration for the HTTP clients. When the mount has a rotating credential holder, disable OpenDAL's signing and call reqsign's SigV4 request signer directly in the transport with an atomic snapshot of the current pair. Static operators keep the OpenDAL signer. Both paths retain the same HTTP transport and independent connection pools per profile.

Restore temporary status for unclassified HTTP 409 responses to unconditional requests other than DeleteObjects. Keep recognized S3 codes and conditional requests under OpenDAL's existing classification. Inspect at most 64 KiB for the fallback and hand oversized conflicts to OpenDAL with their original status and an empty body so its HTTP-status classification applies. Reject HTTPS-to-HTTP redirects and keep reqwest's default redirect limits for other scheme transitions.

Read DeleteObjects acknowledgements into a buffer capped at 8 MiB. Require a single `DeleteResult` with the standard S3 namespace or no namespace, and accept only `Deleted` and `Error` as direct children in the root namespace. XML declarations and comments such as a trailing provider comment are valid in their document positions. Oversized or invalid acknowledgements leave claims retryable. Reject directory buckets when building a DataStore profile, including profiles with a static credential pair. The mount's transport-level signer is for general-purpose S3 buckets.

Run the 0.2.5 <-> 0.2.6 interoperability and benchmark comparison by hand with the CLI on WinFSP. Do not add a new runner scenario in this dependency PR. The procedure follows the runner's env-infra client setup: a separate client root and cache per client, one fresh volume, and an isolated `search_path` schema. It uses bounded polling on observable file state. The commands are in "0.2.5 / 0.2.6 interoperability and benchmark" below.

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
The SFS-1137 fixture, interoperability and benchmark results for Windows are in the last section. Native Linux FUSE and macOS macFUSE runs remain release validation gates.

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

### Merge of main and SFS-1137 release validation (2026-11-30)

`origin/main` at `f177f70b` merged into the PR branch without conflicts. Git auto-merged `Cargo.lock` and `Cargo.toml`, and `cargo metadata --locked` accepted the merged lock without regeneration. The new head is `978eb975`, and the workspace version is 0.2.6.

| Command | Result |
| --- | --- |
| `cargo tree --locked -i opendal --target all --depth 0` | opendal 0.59.5 |
| `cargo tree --locked -i reqwest --target all --depth 0` | reqwest 0.13.5 only |
| `cargo tree --locked -i quick-xml --target all` | Ambiguous between quick-xml 0.41.0 and 0.42.0. No version below 0.41 is present. |
| `cargo audit` (no `.cargo/audit.toml`) | 684 crates, zero vulnerabilities, 28 allowed warnings (unmaintained or unsound) |
| `cargo fmt --all -- --check` | Passed |
| `cargo clippy --locked -p studiofs-data -p studiofs --all-targets -- -D warnings` | Passed |
| `cargo test --locked -p studiofs-data --lib -- store::tests janitor::tests http::tests` | 65 passed |
| `cargo test --locked -p studiofs --bin studiofs -- cli::janitor` | 59 passed, 12 ignored |

#### Sealed payload fixtures through the 0.2.6 build

The payload formats are SFEC v1 frames from 0.2.0 onward, STFS v2 inside SFEC with 1 MiB frames, and STFS v3 zstd chunks inside SFEC with 64 KiB frames. These tests decode the sealed bytes and compare them byte for byte. The v3 store test reads through the ported OpenDAL test operator. Logs are in `target/sfs-883/interop/*.log`.

| Command | Result |
| --- | --- |
| `cargo test --locked -p studiofs-meta --test baseline_fixture_manifest` (before and after all runs) | 2 passed both times; all 40 manifest entries match |
| `cargo test --locked -p studiofs-data --lib -- crypto::tests::stfs_v2_baseline_fixture_decodes_with_current_binary crypto::tests::sfec_frame_size_decrypts_legacy_fixture object::tests::test_v3_baseline_fixture compression::tests::decode_object_handles_v2_v3_fixture_generated_and_typed_errors store::tests::full_payload_reads_v3_with_64k_and_1m_sfec_frames_and_enforces_bound` | 5 passed |
| `cargo test --locked -p studiofs-data --test sfec_envelope` | 11 passed |
| `cargo test --locked -p studiofs-vfs --lib -- fetch::tests::foreground_singleflight_and_prefetch_decode_v3_and_cache_plaintext fetch::tests::v3_forged_checksum_and_typed_decode_errors_are_distinct_from_transport` | 2 passed |

#### 0.2.5 / 0.2.6 interoperability and benchmark

Binaries:

- 0.2.5 is the published release. `gh release download v0.2.5 -R valandreev/studiofs-cli -D target/sfs-883/release-v0.2.5 -p 'studiofs-0.2.5-x86_64-pc-windows*'` downloads it. The zip SHA-256 is `F3053B55…D99D1579`, and the extracted `studiofs.exe` SHA-256 is `3209db3985bf0a83ea3c87920e9a873bf3419aa3d3da3d7c75dbcaf6146eb74c`. Both match the SFS-1137 ExecPlan.
- 0.2.6 is built with `cargo build --release --locked -p studiofs` at `978eb975`. `target/release/studiofs.exe` reports `studiofs 0.2.6-dev.0 (978eb975)` and has SHA-256 `05e60577a4f9ec8b3416f8801dbd1190b5fba329c95f534144c660df37dbbd59`.

Procedure: the local script `target/sfs-883/interop/interop.ps1` is not committed. It loads `.env` without printing it and creates the schema `sfs883_<run>` in database `studiofs`. The CLI gets `options=-csearch_path%3D<schema>`, as `IsolatedPgSchema` does. The script then:

1. Initializes a fresh volume `sfs883-interop-<run>` on the configured RustFS bucket with 0.2.5, sets `compression <volume> zstd` (zstd:3), and discovers it with 0.2.6.
2. Mounts 0.2.5 on `S:` and 0.2.6 on `T:`, each with its own `STUDIOFS_CLIENT_ROOT` and cache directory.
3. Runs both directions. The writer copies six files: small text, 8 MiB of compressible text, 3 MiB random, 80 MiB random, a file to modify, and a file to delete. The peer waits up to 90 seconds until each SHA-256 matches. The peer then overwrites one file, deletes one, and writes a new one. The writer waits for each change.
4. Unmounts both. It then mounts a fresh client and cache with each binary in turn. Each client waits for namespace replay and reads all 12 surviving files (191,529,626 bytes), comparing SHA-256 values. The deleted files must be absent.
5. With `-Bench`, it runs `studiofs bench <drive>\bench-<tag>-<n> --report <json>` on a fresh client per run, alternating 0.2.5 and 0.2.6. It waits until the mount accepts a mkdir first.
6. Destroys the volume with 0.2.6 and drops the schema.

```powershell
pwsh -NoProfile -File target/sfs-883/interop/interop.ps1 -Old target/sfs-883/release-v0.2.5/extracted/studiofs-0.2.5-x86_64-pc-windows/studiofs.exe -New target/release/studiofs.exe -RunId r6 -Bench -BenchRuns 3
pwsh -NoProfile -File target/sfs-883/interop/summarize-bench.ps1 -Glob 'target/sfs-883/interop/r6/bench-*.json'
```

Results. Each run's artifacts are in `target/sfs-883/interop/r<N>/` (`interop.log`, `results.json`, client logs, bench JSON and text, `destroy.log`).

- Run r1 passed both live directions (18 checks). The cold step then failed because the script read before namespace replay finished. After the script waited for the namespace, runs r2 through r6 each passed all 20 checks. In both directions the peer saw the writer's files, the writer saw the peer's overwrite, new file and deletion, and both fresh-cache cold reads were bit for bit. All six runs destroyed their volume and dropped their schema (exit 0).
- Live cross-client propagation, 0.2.5 to 0.2.6 and back, took 2.1 s for the first small file. The 80 MiB file took about 1.5 s more. An overwrite was visible after about 3.2 s.
- Fresh-cache sequential cold read of the 12 files from RustFS, as wall time including SHA-256, over five runs: 0.2.5 median 3,205 ms (57.0 MiB/s, range 2,964–3,602 ms); 0.2.6 median 3,503 ms (52.1 MiB/s, range 2,999–3,659 ms). The ranges overlap.
- In runs r3 and r4 `bench` did not run. r3 targeted the drive root, which both versions deny. In r4 the fresh mount was not yet writable. Those runs count only as interoperability evidence.

`studiofs bench` (fixed public workload: 1,000 small files, 80 medium files and one 3.9 GiB file; reads are served by the local cache, while the upload drain and during-upload reads exercise S3 PUT and GET) produced these values. Each is the median of three alternating r6 runs, with min–max in brackets.

| Metric | 0.2.5 | 0.2.6 |
| --- | --- | --- |
| Large-file write MiB/s | 1952.1 [1636.9–1977.1] | 1760.6 [1718.6–1815.0] |
| Small-file write p95 / p99 ms | 13.70 / 22.96 [12.92–20.67 / 21.98–43.70] | 19.48 / 38.40 [18.17–20.10 / 33.67–39.23] |
| During-upload read MiB/s | 100.7 [89.3–116.9] | 105.6 [88.2–108.5] |
| First read MiB/s, p95 / p99 ms | 487.2, 11.13 / 16.08 | 484.3, 10.66 / 18.91 |
| Hot read MiB/s | 503.0 [422.4–603.9] | 460.7 [443.5–622.3] |
| Pseudo-random read MiB/s, p95 / p99 ms | 114.2, 9.72 / 13.75 | 106.4, 10.08 / 13.65 |
| Sequential medium read MiB/s | 552.4 [510.0–663.0] | 536.4 [522.8–732.6] |
| Upload drain to idle, ms (pending uploads at start) | 13,095 (705, 708, 615) | 13,003 (660, 635, 532) |

The host was the SFS-1137 reference desktop, used interactively. RustFS and PostgreSQL ran on a remote host on the network. Read and drain values overlap between versions. Small-file write p95 was higher in all four 0.2.6 bench runs (r5 and r6: 18.2–20.1 ms) than in three of four 0.2.5 runs (12.9–13.7 ms; the fourth was 20.7 ms). Small writes complete locally while uploads drain concurrently, so the upload HTTP path is a plausible cause. Three samples do not establish a regression. Repeat the comparison on a quiet host before release if this matters.

Not run on this host: native Linux FUSE and macOS macFUSE interoperability and benchmarks, the Compose-based `mounted-forward-compat-matrix` and `janitor-live-benchmark` (Docker), and an S3 object-format inspection confirming that the zstd policy produced STFS v3 objects. The unit fixtures above cover v3 decoding.
