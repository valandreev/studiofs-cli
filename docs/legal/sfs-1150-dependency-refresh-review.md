# SFS-1150 compatible dependency refresh

Review date: 2026-12-02.

This review records the 0.2.6 dependency evidence for SFS-1147. The parent
lockfile is from `39006b64789dc106b6f0daa866227470666ebc5e`. The only Cargo
input changed is `Cargo.lock`. The workspace still requires Rust 1.95.

## Resolution and provenance

The table records every changed package identity. Resolve the targeted updates
with `cargo +1.95.0 update -p <package> --precise <version>`. For names with
multiple versions, qualify the old package ID with `@<version>`. Update
`syn@3.0.4` before `clap` and `libflate` before `libflate_lz77`. An initial
`clap` update failed while locked `syn` was too old, then resolved after that
targeted update. The resolved graph, archive SHA-256 checksums, package
repositories, SPDX terms and notice evidence are recorded in the
[reviewed inventory](rust-dependency-inventory.json). Version selection used
the public crates.io sparse index and the Rust-version and dependency
declarations in the corresponding locked Cargo metadata.

Direct means a workspace manifest declares the dependency. The remaining
entries are transitive unless otherwise noted. Rust versions shown are from the
published manifests. A dash indicates that the crate omits `rust-version`.
No package in the full lockfile declares a minimum above Rust 1.95.

| Crate | Previous | Resolved | Workspace edge | Rust |
| --- | --- | --- | --- | --- |
| `anstream` | `0.6.21` | `1.0.0` | Transitive | 1.66.0 |
| `anstyle` | `1.0.13` | `1.0.14` | Transitive | 1.66.0 |
| `anstyle-parse` | `0.2.7` | `1.0.0` | Transitive | 1.66.0 |
| `anyhow` | `1.0.101` | `1.0.105` | Direct normal | 1.68 |
| `async-executor` | `1.14.0` | `1.14.1` | Transitive | 1.63 |
| `async-trait` | `0.1.89` | `0.1.92` | Transitive | 1.71 |
| `bitflags` | `2.11.0` | `2.13.2` | Direct normal | 1.56.0 |
| `bytes` | `1.11.1` | `1.12.2` | Direct dev/normal | 1.57 |
| `chrono` | `0.4.43` | `0.4.45` | Direct normal | 1.62.0 |
| `clap` | `4.5.58` | `4.6.10` | Direct normal | 1.85 |
| `clap_builder` | `4.5.58` | `4.6.10` | Transitive | 1.85 |
| `clap_derive` | `4.5.55` | `4.6.9` | Transitive | 1.85 |
| `core2` | `0.4.0` | Removed | Transitive | — |
| `dashmap` | `6.1.0` | `6.2.1` | Direct normal | 1.65 |
| `futures` | `0.3.32` | `0.3.34` | Direct normal | 1.71 |
| `futures-channel` | `0.3.32` | `0.3.34` | Transitive | 1.71 |
| `futures-core` | `0.3.32` | `0.3.34` | Transitive | 1.36 |
| `futures-executor` | `0.3.32` | `0.3.34` | Transitive | 1.71 |
| `futures-io` | `0.3.32` | `0.3.34` | Transitive | 1.36 |
| `futures-macro` | `0.3.32` | `0.3.34` | Transitive | 1.71 |
| `futures-sink` | `0.3.32` | `0.3.34` | Transitive | 1.36 |
| `futures-task` | `0.3.32` | `0.3.34` | Transitive | 1.71 |
| `futures-util` | `0.3.32` | `0.3.34` | Transitive | 1.71 |
| `globset` | `0.4.19` | `0.4.22` | Direct normal | 1.88 |
| `h2` | `0.4.20` | `0.4.21` | Transitive | 1.63 |
| `hyper` | `1.8.1` | `1.13.0` | Transitive | 1.63 |
| `hyper-util` | `0.1.20` | `0.1.21` | Transitive | 1.85 |
| `libflate` | `2.2.1` | `2.2.2` | Transitive | — |
| `libflate_lz77` | `2.2.0` | `2.2.1` | Transitive | — |
| `libmimalloc-sys` | `0.1.46` | `0.1.49` | Transitive | — |
| `linux-raw-sys` | `0.11.0` | `0.12.1` | Transitive | 1.63 |
| `memmap2` | `0.9.10` | `0.9.12` | Transitive | 1.65 |
| `mimalloc` | `0.1.49` | `0.1.52` | Direct normal | — |
| `mio` | `1.2.2` | `1.2.5` | Transitive | 1.71 |
| `no_std_io2` | — | `0.9.4` | Transitive | 1.81 |
| `once_cell` | `1.21.3` | `1.21.4` | Transitive | 1.65 |
| `pin-utils` | `0.1.0` | Removed | Transitive | — |
| `proc-macro2` | `1.0.106` | `1.0.107` | Direct dev | 1.71 |
| `quote` | `1.0.44` | `1.0.47` | Transitive | 1.71 |
| `regex-automata` | `0.4.14` | `0.4.19` | Direct normal | 1.65 |
| `regex-syntax` | `0.8.9` | `0.8.12` | Transitive | 1.65 |
| `rustix` | `1.1.3` | `1.1.6` | Transitive | 1.65 |
| `rustls` | `0.23.46` | `0.23.47` | Direct normal | 1.71 |
| `rustls-webpki` | `0.103.16` | `0.103.17` | Transitive | 1.71 |
| `serde_json` | `1.0.149` | `1.0.154` | Direct normal | 1.71 |
| `serde_spanned` | `1.0.4` | `1.1.3` | Transitive | 1.85 |
| `smallvec` | `1.15.1` | `1.16.6` | Direct normal | — |
| `spin` | `0.10.0` | `0.10.1` | Transitive | 1.60 |
| `symlink` | — | `0.1.0` | Transitive | — |
| `syn` | `3.0.4` | `3.0.10` | Direct dev | 1.71 |
| `tempfile` | `3.25.0` | `3.27.0` | Direct dev/normal | 1.63 |
| `thiserror` | `2.0.18` | `2.0.21` | Direct normal | 1.77 |
| `thiserror-impl` | `2.0.18` | `2.0.21` | Transitive | 1.77 |
| `tokio-rustls` | `0.26.4` | `0.26.6` | Direct normal | 1.71 |
| `tokio-util` | `0.7.18` | `0.7.20` | Direct normal | 1.85 |
| `toml` | `1.0.7+spec-1.1.0` | `1.2.3+spec-1.1.0` | Direct build/normal | 1.85 |
| `toml_datetime` | `1.0.1+spec-1.1.0` | `1.1.3+spec-1.1.0` | Transitive | 1.85 |
| `toml_parser` | `1.0.10+spec-1.1.0` | `1.1.7+spec-1.1.0` | Transitive | 1.85 |
| `toml_writer` | `1.0.7+spec-1.1.0` | `1.2.0+spec-1.1.0` | Transitive | 1.85 |
| `tracing-appender` | `0.2.4` | `0.2.5` | Direct normal | 1.63.0 |
| `tracing-subscriber` | `0.3.22` | `0.3.23` | Direct dev/normal | 1.65.0 |
| `uuid` | `1.21.0` | `1.29.3` | Direct dev/normal | 1.89.0 |
| `want` | `0.3.1` | `0.3.2` | Transitive | — |
| `webpki-roots` | `1.0.11` | `1.0.12` | Direct normal | 1.71 |
| `xxhash-rust` | `0.8.16` | `0.8.21` | Direct normal | — |
| `zeroize` | `1.8.2` | `1.9.2` | Direct normal | 1.85 |
| `zeroize_derive` | `1.4.3` | `1.5.0` | Transitive | 1.85 |
| `zstd` | `0.14.4` | `0.14.5` | Direct normal | 1.64 |
| `zstd-safe` | `8.3.0` | `8.4.0` | Transitive | 1.64 |
| `zstd-sys` | `2.1.3+zstd.1.5.7` | `2.2.0+zstd.1.6.0` | Transitive | 1.64 |

`tracing-appender` adds `symlink` for its opt-in latest-log link. StudioFS
uses the daily rolling appender, whose default has no link configured.
`no_std_io2` replaces the withdrawn `core2` in the `libflate` and
`libflate_lz77` patch releases used by the Linux/macOS profiling graph.
Both additions have verified MIT and Apache-2.0 texts in the crate archives.
Select MIT for both. `symlink` also carries its upstream `COPYRIGHT` file.
The full lockfile has no other new crate names.

### Held versions and security floors

- Tokio 1.54.1, tokio-postgres 0.7.18, serde 1.0.229 and libc 0.2.191 were
  already at the reviewed versions. Rustls 0.23.47 was selected because it
  extends the previous TLS 1.3 record-alignment fix and tightens QUIC early
  data validation. StudioFS constructs client configurations and does not
  expose the affected Rustls server role.
  [Rustls 0.23.47 release](https://github.com/rustls/rustls/releases/tag/v%2F0.23.47)
- The S3 SDK is only a development dependency of `studiofs-data` and
  `studiofs-vfs`. Keep AWS SDK S3 1.163.0 and the resolved Smithy graph.
  S3, Smithy runtime 1.16.4 and Smithy types 1.9.5 require Rust 1.94.1.
  Smithy HTTP client 1.1.11 also requires 1.94.1. The newer client 1.5.3
  is compatible with that Rust floor, but the locked client has no RustSec
  finding and its update is outside this bounded refresh. SDK 1.163.0
  requires `lru ^0.18.2`, so its dev-only 0.18.5 cannot merge with the
  shipping 0.19.2. Both clear the security floor.
- `url 2.5.9` retains the reviewed floor. `quinn-proto` and `quinn-udp`
  are no longer resolved in `Cargo.lock` on `main` or this branch, so the
  0.11.19 and 0.5.16 floors cannot regress. `zstd 0.14.5`, `zstd-safe 8.4.0` and
  `zstd-sys 2.2.0+zstd.1.6.0` advance the 0.14.4, 8.3.0 and
  2.1.3+zstd.1.5.7 floors. OpenDAL's `quick-xml 0.42.0` and the
  Wayland scanner's 0.41.0 remain resolved with neither prior advisory.
- The prerequisite redb, OpenDAL, HTTP transport, postcard, WinFsp,
  sysinfo, rand and serde-saphyr versions were retained. The remaining
  direct, build and test crates had no new audit finding requiring a
  separate update. RustCrypto stays pinned to the existing versions.

## RustSec evidence

`cargo audit --json --file <lockfile>` compared the baseline and candidate
using 1,596 advisories at RustSec commit
[`9f3c50ad6a9b0dd1c74c5a15e16df52c7e29604c`](https://github.com/RustSec/advisory-db/commit/9f3c50ad6a9b0dd1c74c5a15e16df52c7e29604c).
Both had zero vulnerability-class findings. The baseline had 16 information and
yank warnings. The candidate has 8. No advisory exception was added.

| Finding cleared | Affected baseline | Path and reachability |
| --- | --- | --- |
| [RUSTSEC-2026-0486](https://rustsec.org/advisories/RUSTSEC-2026-0486.html) | `rustix 1.1.3` | Linux/macOS runtime and test paths through `tempfile`, plus Unix tray/event-loop dependencies, including `polling`, `async-io` and `wayland-backend`. StudioFS xattrs route through VFS metadata and platform callbacks. No direct call to the affected Rustix size-query APIs was found in workspace source. All linked 1.x paths now resolve to 1.1.6. Rustix 0.38.44 is outside the affected range. |
| [RUSTSEC-2026-0190](https://rustsec.org/advisories/RUSTSEC-2026-0190.html) | `anyhow 1.0.101` | Reachable CLI and runner dependency. No workspace call to the affected `Error::downcast_mut` was found. 1.0.105 is above the 1.0.103 fix. |
| [RUSTSEC-2026-0186](https://rustsec.org/advisories/RUSTSEC-2026-0186.html), 0.9 line | `memmap2 0.9.10` | Linux/macOS profiling via `symbolic-common` and lockfile desktop-platform paths via `winit` and Wayland. No direct workspace call to the affected range APIs was found. 0.9.12 is above the 0.9.11 fix. The separate 0.5 dependency remains below. |
| [RUSTSEC-2026-0441](https://rustsec.org/advisories/RUSTSEC-2026-0441.html) | `pin-utils 0.1.0` | Hyper 1.8.1's transitive runtime maintenance warning. Hyper 1.13.0 drops the dependency across the full lockfile. |
| [RUSTSEC-2026-0105](https://rustsec.org/advisories/RUSTSEC-2026-0105.html) and yank | `core2 0.4.0` | Linux/macOS profiling compression runtime through `libflate`. Updated wrappers resolve to the maintained `no_std_io2` fork. |
| Yank | `async-executor 1.14.0`, `spin 0.10.0` | Linux tray executor and the CRC/profiling synchronization dependency, respectively. Resolved to non-yanked 1.14.1 and 0.10.1. |

| Finding retained | Resolved version | Classification and disposition |
| --- | --- | --- |
| [RUSTSEC-2026-0543](https://rustsec.org/advisories/RUSTSEC-2026-0543.html), [RUSTSEC-2026-0555](https://rustsec.org/advisories/RUSTSEC-2026-0555.html) | `chrono 0.4.45`, `chrono-tz 0.10.4` | Shipping runtime on all three platforms via PostgreSQL/date and metadata time-zone handling. All versions remain subject to the maintenance warnings. Track migration and persisted/date behavior separately from this patch refresh. |
| [RUSTSEC-2024-0436](https://rustsec.org/advisories/RUSTSEC-2024-0436.html) | `paste 1.0.15` | Build-time proc macro via WinFsp on Windows and profiling dependencies on Linux/macOS. It executes at build time and emits code for these paths. Track downstream macro replacements. |
| [RUSTSEC-2026-0192](https://rustsec.org/advisories/RUSTSEC-2026-0192.html) | `ttf-parser 0.25.1` | Runtime dependency of the lockfile's Wayland client-side decoration path through `winit`. Absent from the representative Windows, Linux and macOS product graphs. Track the desktop dependency's migration. |
| [RUSTSEC-2026-0370](https://rustsec.org/advisories/RUSTSEC-2026-0370.html) through [RUSTSEC-2026-0372](https://rustsec.org/advisories/RUSTSEC-2026-0372.html) | `zvariant 5.15.1`, `zbus_names 4.3.5`, `zvariant_derive 5.15.1` | Linux tray D-Bus runtime via `ksni`/`zbus 5.19.0`, including host-side macro dependencies. `zvariant_derive` is build-time only. The upstream consolidation in zbus 6 needs a separate downstream migration. |
| [RUSTSEC-2026-0186](https://rustsec.org/advisories/RUSTSEC-2026-0186.html), 0.5 line | `memmap2 0.5.10` | Linux/macOS optional profiling runtime via `pyroscope` and `pprof-pyroscope-fork`. Its mapped library reader calls `Mmap::map`. A source search found no advisory-listed range call in that consumer. Even the newer 0.1500.4 fork release uses `memmap2 ^0.5.5`. A downstream dependency change is required to clear the remaining warning. |

`cargo deny --locked check advisories` exited 1 on its default unmaintained
policy, reporting the seven retained unmaintained entries. Cargo Audit also
reports the remaining `memmap2 0.5.10` unsoundness warning.
`cargo tree --locked --offline --target all -e normal,build,dev -i <crate>`
and the three product graphs in the reviewed inventory were used to classify
the reverse edges. The RustSec warnings remain visible to the existing CI
audit step.

## License and distribution evidence

Linux inventory reproduction used Cargo 1.95.0 in the local
`rust:1.95-bookworm` container. The documented generator and self-test ran
against a local copy of the checkout's tracked files with the candidate
lockfile overlaid. Use these commands from the repository root on Linux/WSL.

```sh
mkdir -p target/sfs-1150
cargo metadata --locked --format-version 1 > target/sfs-1150/metadata.json
python3 docs/legal/generate-rust-dependency-inventory.py --self-test
python3 docs/legal/generate-rust-dependency-inventory.py --metadata target/sfs-1150/metadata.json
cargo deny --locked check licenses
python3 docs/legal/check-license-policy.py
python3 docs/legal/generate-third-party-notices.py --self-test
python3 docs/legal/generate-third-party-notices.py --release --output-dir target/sfs-1150/notices
```

All 662 third-party archives in the 674-entry inventory were verified against
Cargo.lock. The 68 changed or new package identities have primary notice
evidence and use already reviewed terms. Unchanged packages retained their
checksums, manifest expressions and archived notice material. Use the existing
[distribution profiles](rust-dependency-audit.md#distribution-profiles) for
dual-license choices, including MIT for the dual MIT alternatives and globset
and BSD-3-Clause for the bundled libzstd C code. The `zstd-sys` wrapper
declares BSD-3-Clause AND BSD-2-Clause and carries both terms. The
`libmimalloc-sys` crate archive contains MIT notices at the root and in both
bundled mimalloc source trees. The default build selects native mimalloc
3.3.2. See the [platform notices table](platform-distribution.md#statically-linked-third-party-native-code).

The locked license check passed with the existing exact-version WinFsp
SPDX deprecation warnings. The policy probe accepted MIT and rejected AGPL
and missing terms. Strict generation passed with zero unresolved evidence.
The LF-normalized lockfile SHA-256 is
`0cf2e3f33f3bc11415ccfcfcdc4ebfb94e3c293afbb39426fd79714193782db2`.

## Focused validation

The macOS commands below use `cargo +1.95.0 test --locked --offline` followed
by the listed arguments. Counts represent the final run of each command.

| Arguments | Passed | Ignored |
| --- | ---: | ---: |
| `-p studiofs-data --lib compression::tests` | 11 | 0 |
| `-p studiofs-data --lib stfs_v2_baseline_fixture_decodes_with_current_binary` | 1 | 0 |
| `-p studiofs-data --lib http::tests` | 6 | 0 |
| `-p studiofs-data --lib datastore_accepts_https_and_http_endpoints` | 1 | 0 |
| `-p studiofs-data --lib payload_range_reads_distant_target_concurrently_with_head` | 1 | 0 |
| `-p studiofs-meta --lib baseline_fixtures::` | 15 | 2 |
| `-p studiofs-meta --features test-successor --lib successor_user_xattr_golden_fixture` | 1 | 0 |
| `-p studiofs-meta --features test-successor --lib successor_serving_checkpoint_matches_pinned_format_5_fixture` | 1 | 0 |
| `-p studiofs-meta --test baseline_fixture_manifest` | 2 | 0 |
| `-p studiofs-meta --lib pg_transport::tests` | 10 | 1 |
| `-p studiofs-meta --lib allocator_state::tests` | 16 | 0 |
| `-p studiofs-cache --lib concurrent` | 4 | 0 |
| `-p studiofs-cache --lib checksum` | 2 | 0 |
| `-p studiofs-vfs --test scratch_rules` | 8 | 0 |
| `-p studiofs --bin studiofs cli::settings::tests` | 14 | 0 |
| `-p studiofs --bin studiofs compression_cli_accepts_show_off_zstd_and_levels` | 1 | 0 |
| `-p studiofs --bin studiofs sample_mounted_profile_during_tracks_phase_and_allocator_peaks` | 1 | 0 |
| `-p studiofs --bin studiofs allocator_telemetry::tests` | 1 | 0 |

The S3 HTTP group initially had 3 passes and 3 failures when the sandbox
blocked loopback TCP. The retry with local socket access passed all 6.
The TLS tests cover S3 client setup and downgrade policy and PostgreSQL
transport configuration. A one-off Rust 1.95 smoke client linked against the
locked `studiofs_data` and Rustls artifacts. It used `client_tls_config()` to
authenticate the public `index.crates.io:443` endpoint over TLS 1.3. The
ignored PostgreSQL TLS fixture requires a dedicated service configuration.
The allocator sampler test uses synthetic telemetry. The
`allocator_telemetry::tests` case drives the production `TrackingMiMalloc`
global allocator over mimalloc 0.1.52 through zeroed allocation, growth
reallocation and release, and checks the recorded counters.

The pinned STFS v3 fixture decodes a pre-existing zstd frame and validates
its stored XXH64 checksum. The encrypted STFS v2 fixture also decodes.
The baseline metadata tests verify 0.2.5 event, checkpoint and redb value
round-trips and the fixture-manifest tests verify the committed file bytes.
The test-successor event and checkpoint goldens reproduce the expected bytes.
The refresh does not change a fixture, payload envelope or metadata format.

On macOS, these commands passed with Rust 1.95.

```sh
cargo +1.95.0 check --locked --offline -p studiofs -p studiofs-data -p studiofs-meta -p studiofs-cache -p studiofs-vfs -p studiofs-macfuse -p studiofs-e2e -p studiofs-scenario --all-targets
cargo +1.95.0 clippy --locked --offline -p studiofs -p studiofs-data -p studiofs-meta -p studiofs-cache -p studiofs-vfs -p studiofs-macfuse -p studiofs-e2e -p studiofs-scenario --all-targets -- -D warnings
cargo +1.95.0 fmt --all -- --check
git diff --check
```

The Rust 1.95 Linux container with `libfuse3-dev` passed the following commands.
The xattr test filter ran four tests with zero failures and zero ignored.

```sh
cargo check --locked -p studiofs -p studiofs-linux-fuse --all-targets
cargo test --locked -p studiofs-linux-fuse --lib xattr
cargo clippy --locked -p studiofs -p studiofs-linux-fuse --all-targets -- -D warnings
```

Windows/MSVC build and WinFsp checks require a Windows environment. Mounted
macFUSE, Linux FUSE and WinFsp release acceptance, mixed-version mounted
scenarios, external S3 and PostgreSQL service tests, and full or full ignored
suites were outside this run.
