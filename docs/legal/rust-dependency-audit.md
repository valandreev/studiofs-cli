# Rust dependency license audit for v0.2.0

## Pyroscope 2.2.0 profiling refresh (SFS-1237), 2026-12-23

`pyroscope 2.2.0` replaces `2.0.0` in the Linux and macOS `studiofs` graphs.
Upstream now carries the CPU sampler itself, so `pprof-pyroscope-fork 0.1500.3`
and its `memmap2 0.5.10` leave the lockfile. The profiler uses the already
locked `memmap2 0.9.12`, and `cargo audit` no longer reports RUSTSEC-2026-0186.
The enabled features stay `backend-jemalloc` and `backend-pprof-rs`; the
experimental mimalloc backend is not enabled or locked. Windows has no
Pyroscope dependency.

The update removes 30 package versions and adds 18, all in the profiler's
dependency tree. `ruzstd 0.9.1` and `twox-hash 2.1.5` are the only new crate
names; both are MIT and ship their license files. The other new versions keep
the terms already reviewed for their crates. The highest declared Rust version
among the additions is 1.88, below the workspace minimum of 1.95.

`tikv-jemalloc-sys 0.7.1` bundles jemalloc 5.3.1. Its `COPYING` is byte-identical
to the reviewed 0.6.1 copy, and BSD-2-Clause still applies beside the wrapper
terms. `symbolic-common 13.9.0` and `symbolic-demangle 13.9.0` publish no root
license, so their supplemental texts were renewed from upstream tag `13.9.0`.
`symbolic-demangle` now enables only `rust`: its C++ and Swift demanglers are not
compiled, but a source bundle still needs the packaged Swift and MSVC
demangler notices.

The inventory covers 669 lock entries, with 657 registry and 12 workspace
packages. The release notice check reports zero unresolved entries, and the
license policy probes and cargo-deny 0.20.2 pass.

## redb patch update (SFS-1236), 2026-12-22

`redb 5.0.1` replaces `redb 5.0.0` for `studiofs-meta`, `studiofs-cache`,
`studiofs` and the test support crate. The development-only `redb 4.4.0`
stays. The new version declares the same MIT OR Apache-2.0 terms and ships both
license files, which the inventory verifies against the published archive. No
other package changed. Regenerating the inventory also records the current
`studiofs` manifest and its Windows feature list, which had changed without a
refresh. It covers 681 lock entries, with 669 registry and 12 workspace
packages.

## Local status API HTTP server (SFS-994), 2026-12-22

The loopback status API enables the `server` feature of the already locked
`hyper 1.13.0`, which adds `httpdate 1.0.4` to format the HTTP `Date` header.
`http-body-util` and `hyper-util` become direct dependencies at their locked
versions. No package was removed or updated.

The `httpdate` manifest declares `MIT OR Apache-2.0`; select MIT. The archive
matches the Cargo.lock checksum and ships `LICENSE-MIT` (Copyright (c) 2016
Pyfisch) and `LICENSE-APACHE`. It has no NOTICE file, build script, native code
or normal dependencies, and its sources carry no third-party attribution. No
policy exception or supplemental text is needed.

The inventory covers 681 lock entries: 669 registry and 12 workspace packages.
The product dependency scopes contain 352 Windows, 389 Linux and 391 macOS
packages. The LF-normalized lockfile SHA-256 is
`643aa287bb70f6b03a7b971288204f24bd2e3c7101693a066fa07d57ef66e314`.
Regenerate from locked `--all-features` metadata with
`generate-rust-dependency-inventory.py --metadata <file>`.

## Daily snapshot timezone data (SFS-1227), 2026-12-18

The direct metadata dependency moves to the already locked `jiff-tzdb 1.0.0`
(IANA 2026f). The older platform adapter still depends on 0.1.4. Both
archives carry `Unlicense OR MIT` with COPYING, LICENSE-MIT and UNLICENSE.
No exception or supplemental text is needed. Regenerating from locked
all-feature metadata also refreshes workspace versions from 0.3.0 to 0.3.1.
The release notice check covers 668 third-party packages with zero unresolved
entries. The license policy probes and cargo-deny 0.20.2 passed.

## Redis transport dependency (SFS-1042), 2026-12-06

The opt-in `redis` feature of `studiofs-meta` adds `redis` 1.8.4
(BSD-3-Clause) and `arcstr` 1.2.0 (`Apache-2.0 OR MIT OR Zlib`). It also moves
`combine` from 4.6.7 to 4.6.9 (MIT) and several crates from `windows-sys` 0.59
to 0.61. The feature is off by default, so release binaries do not contain
these crates yet. Each package ships its license files in the crate archive,
so no supplemental license text is needed.

The inventory was regenerated on Linux (a `rust:1.95` container). It covers
676 lock entries: 664 registry and 12 workspace packages. Metadata now uses
`--all-features`, matching `deny.toml`, so the opt-in crates are covered. The
notice generator does the same and reports zero unresolved entries. The
LF-normalized lockfile SHA-256 is
`97305b1a340129ab4905d14594c3462063850d9c07249c76b3945b6598590aec`.

## rcgen 0.14.12 for the E2E Valkey TLS fixture (SFS-1167), 2026-12-09

`studiofs-e2e` (test harness, not shipped) adds `rcgen 0.14.12` to create a
per-run CA and server certificate for the Compose Valkey TLS listener. It also
enables the existing `redis` feature of `studiofs-meta` and adds direct
`redis` and `tokio-util` edges. Both were already locked and reviewed. New
lock entries: `rcgen`, `pem 4.0.0`, `yasna 0.6.0`, `bit-vec 0.9.1`,
`data-encoding 2.11.1`, and, through the optional `x509-parser` feature (not
compiled), `x509-parser 0.18.1`, `der-parser 10.0.0`, `asn1-rs 0.7.2`,
`asn1-rs-derive 0.6.0`, `asn1-rs-impl 0.2.0`, `oid-registry 0.8.1`, and
`rusticata-macros 4.1.0`. `pem` and `data-encoding` are `MIT`; the others
are `MIT OR Apache-2.0` (or the `/` form). Both are allowed by `deny.toml`, and
`cargo deny check licenses bans` passes.

The published `asn1-rs-impl 0.2.0` crate has no license file. The verbatim
upstream `LICENSE-MIT` and `LICENSE-APACHE` come from commit `a20e5f73`, the
one named in its `.cargo_vcs_info.json`, and are stored in
`supplemental-licenses/asn1-rs-impl-0.2.0/`. The inventory was regenerated from
a clean LF clone in a `rust:1.95.0` container
(`cargo metadata --locked --all-features --format-version 1`, then
`generate-rust-dependency-inventory.py --metadata <file>`). It covers 688
lock entries, 676 registry and 12 workspace packages. The regeneration also
refreshes stale workspace manifest hashes. The strict notice generator
(`--release`) reports zero unresolved entries.

## serde_json 1.0.157 security refresh (SFS-1047), 2026-12-07

`cargo audit` reports RUSTSEC-2026-0649 and RUSTSEC-2026-0650 against
`serde_json 1.0.154`. The lockfile moves to `1.0.157` with
`cargo +1.95.0 update -p serde_json --precise 1.0.157`; no other package
identity changes. The manifest expression stays `MIT OR Apache-2.0`, the
license and notice evidence is unchanged in kind, and `rust-version` stays
1.71. The same change records the new direct `base64 0.22.1` edge from
`studiofs-meta` (feature `redis`); `base64` was already locked and reviewed.
The Linux-generated inventory (`rust:1.95.0` container,
`cargo metadata --locked --all-features --format-version 1`, then
`generate-rust-dependency-inventory.py --metadata <file>`) covers 676 lock
entries, 664 registry and 12 workspace packages, and the strict notice
generator reports zero unresolved entries.

## Serde and Tokio patch updates, 2026-12-15

The [0.3.0 dependency review](dependency-refresh-030-serde-tokio.md) records
the four updated packages and verifies unchanged license and notice evidence.

## Compatible dependency refresh (SFS-1150), 2026-12-02

The 0.2.6 refresh updates the locked async, TLS, CLI, allocator, compression,
hashing and other workspace dependencies on Rust 1.95. The Linux-generated
inventory covers 674 lock entries, with 662 registry and 12 workspace
packages. The review selects MIT for the new `symlink` and `no_std_io2`
dependencies and retains BSD-3-Clause for the bundled libzstd C sources.
The strict notice generator reports zero unresolved entries. The
LF-normalized lockfile SHA-256 is
`0cf2e3f33f3bc11415ccfcfcdc4ebfb94e3c293afbb39426fd79714193782db2`. The
[SFS-1150 review](sfs-1150-dependency-refresh-review.md) records every version
change, archive evidence, the remaining advisory dispositions and validation.

## serde-saphyr 2.2.0 renewal (SFS-1153), 2026-12-02

`studiofs-e2e` updates `serde-saphyr` from 0.0.27 to 2.2.0 and enables
only `deserialize`. Ordinary YAML comments still parse. The runner does not
capture them or serialize YAML. The existing `granit-parser` dependency
moves from 0.0.3 to 2.2.0 with `std` and `error_messages` enabled.
`nohash-hasher 0.2.0` drops out of the lockfile. Neither parser appears
in the Windows, Linux, or macOS product graphs.

Both crates declare MIT OR Apache-2.0, with minimum Rust versions 1.89
for `serde-saphyr` and 1.81 for `granit-parser`. The parser is an actively
maintained fork of `saphyr-parser`. Its 2.2.0 changelog records compatibility
fixes for quoted and block scalars. The published archive includes a root
`LICENSE` that credits Chen Yuheng, Ethiraric, and Bourumir Wyngs, plus
four inherited license texts under `.licenses/`. The inventory verifies
those files against the crate archive and the notices reproduce them.
See the [serde-saphyr release](https://docs.rs/crate/serde-saphyr/2.2.0)
and the [granit-parser changelog](https://github.com/bourumir-wyngs/granit-parser/blob/f8b7313935f9d29ee1fca0df4de16ae48bb8576c/CHANGELOG.md).

The inventory was regenerated on Linux/WSL. It covers 674 lock entries,
with 662 registry and 12 workspace packages. The LF-normalized lockfile
SHA-256 is `fed7bf09fa621d13c6f479777519c35a29432e0f70044e3e649d08508437359d`.

## rand 0.10.4 renewal (SFS-1152), 2026-12-02

StudioFS 0.2.6 moves `studiofs-meta` to `rand 0.10.4`. The compatible
`postgres-protocol 0.6.12` and `tokio-postgres 0.7.18` edges converge on the same
version. The lockfile drops `rand 0.9.3`, `rand_chacha 0.9.0`, and
`rand_core 0.9.5`. `rand 0.8.6` remains through `pyroscope` and `names` on
non-Windows targets. All `getrandom` versions and RustCrypto versions remain
the same.

`rand 0.10.4` declares MIT OR Apache-2.0. The inventory verifies `COPYRIGHT`,
`LICENSE-APACHE`, and `LICENSE-MIT` against the published archive. The license,
ban, and source checks pass. The full `cargo deny` check reports the same
advisories as the pre-change lockfile. `cargo audit` reports zero vulnerabilities
and the same warnings before and after the update. No audit exception was added.

The inventory was regenerated on Linux/WSL (matching the Ubuntu license
compliance CI host) and covers 675 lock entries, with 663 registry and 12
workspace packages. The LF-normalized lockfile SHA-256 is
`8f35052273c068ae5fa3044518c22590530fc74b02d4d45ab2f5a98daa54fbb9`.

## winfsp 0.13.2 renewal (SFS-1151), 2026-12-02

StudioFS 0.2.6 replaces `winfsp 0.12.4+winfsp-2.1` with
`winfsp 0.13.2+winfsp-2.1` for `studiofs-winfsp`. `winfsp-sys` stays at
`0.12.1+winfsp-2.1`, the latest release, so the vendored WinFsp 2.1 headers,
import libraries and DLLs are unchanged. `winfsp 0.13.2` still declares
`GPL-3.0` (GPLv3 only) and ships no license file. Its supplemental
`LICENSE.md`, taken from upstream commit `0cdd86a6` (the crate's `vcs_info`),
is byte-identical to the reviewed 0.12.4 text. The `deny.toml` exception moves
to the exact new version. Its dependencies are unchanged, but upstream now
declares them under `cfg(windows)`. Cargo.lock changes only `winfsp`.

`cargo deny check licenses` passes, and the notices report 0 unresolved
third-party evidence. The inventory covers 678 lock entries, with 666 registry
and 12 workspace packages. The LF-normalized lockfile SHA-256 is
`86ea1e8e418b5fafb7b29356d406d0e19c7eacce6f7327123fc38d02b707bbcf`.

## sysinfo 0.40.5 renewal (SFS-1154), 2026-12-02

StudioFS 0.2.6 replaces `sysinfo 0.37.2` with `sysinfo 0.40.5` for
`studiofs`, `studiofs-meta`, `studiofs-e2e` and `studiofs-linux-fuse`. The
workspace dependency now sets `default-features = false` and enables only
`system`. StudioFS uses only `System`, `Process`, `Pid`, `ProcessRefreshKind`,
`ProcessesToUpdate` and `get_current_pid`. Release 0.40 adds a default `gpu`
feature, and its `user` feature would add `objc2-open-directory` on macOS.
This change enables neither. `sysinfo 0.40.5` still declares MIT and requires
Rust 1.95, the workspace minimum. It needs `libc 0.2.191`, which still
declares MIT OR Apache-2.0.

Cargo.lock changes only `sysinfo` and `libc`. Some existing edges now resolve
to `windows-sys 0.61.2`, `windows 0.62.2` and `getrandom 0.4.1`. These
versions were already locked. Memory and process values are still in bytes.
The Linux `/proc/meminfo` parsing and the process refresh logic are unchanged.
Linux FUSE cache policy still reads `MemAvailable`, and StudioFS does not use
sysinfo for macOS memory policy. One Linux side effect is gone: 0.37 raised the
soft `RLIMIT_NOFILE` to the hard limit on its first process refresh. StudioFS
reached that refresh only through a diagnostics snapshot request. Payload
descriptor cache sizing never relied on it.

`cargo deny check licenses bans` passes. `cargo deny check advisories` reports
the same findings as main, and none involves sysinfo or libc. No audit
exception was added. The inventory verifies the packaged license files of
`sysinfo 0.40.5` and `libc 0.2.191` against the published crate archives. It
covers 678 lock entries, with 666 registry and 12 workspace packages. Product
dependency scopes contain 350 Windows, 393 Linux, and 389 macOS packages. The
LF-normalized lockfile SHA-256 is
`41dbb293afe406eb0d8d30a14b9874b671da4ec5e2c993a51cd108f36709a4da`.

## postcard 1.2.0 renewal without heapless 0.7 (SFS-1149), 2026-12-01

StudioFS 0.2.6 replaces `postcard 1.1.3` with `postcard 1.2.0` for
`studiofs-meta`, `studiofs-vfs` and `studiofs-e2e`. The workspace dependency
now sets `default-features = false` and enables only `use-std`, which turns
on `alloc` and `serde/std`. postcard's default feature `heapless-cas` was the
only path to `heapless 0.7.17` and its RUSTSEC-2026-0574 through
RUSTSEC-2026-0582 unsoundness notices. Upgrading alone would keep it.
StudioFS calls only `to_stdvec`, `to_allocvec`, `to_io`, `from_bytes` and
`take_from_bytes`, plus `postcard::Error`. No code uses a heapless API or
`postcard::to_vec`, and no `heapless-v0_8` or `heapless-v0_9` feature was
added. `postcard 1.2.0` declares MIT OR Apache-2.0 and requires Rust 1.88,
below the workspace's 1.95.

The update removes `heapless 0.7.17`, `hash32 0.2.1`, `atomic-polyfill 1.0.3`,
`critical-section 1.2.0` and `spin 0.9.8` from Cargo.lock. All other
dependency edges retain their previous versions. `rustc_version 0.4.1` and
`semver 1.0.27` remain locked outside the three product scopes below.

Both of these all-target reverse lookups report that no package matches
`heapless`:

```sh
cargo tree --locked --target all -e normal -i heapless
cargo tree --locked --target all -e normal,build,dev -i heapless
```

`cargo audit --no-fetch` (cargo-audit 0.22.1, 1,594 advisories) reports zero
vulnerabilities and 13 existing allowed warnings. Compared with main using
the same advisory snapshot, it drops the nine heapless notices and
RUSTSEC-2023-0089 (`atomic-polyfill`) and adds no warnings. The removed
`spin 0.9.8` package was yanked. No audit exception was added.

| Surface | Encoding |
| --- | --- |
| Shared `MetaEvent` and the local event journal | Stable wire envelope with postcard event payloads. The decoder also accepts legacy postcard event bytes. |
| Serving checkpoints and snapshot sources | Postcard serving state. A snapshot source carries the serving checkpoint and its format identity. |
| Allocator and pending self-replay | `AllocatorStateV1` uses fixed-width versioned bytes. The pending self-replay row uses postcard for its cursor and batches of encoded events. |
| Local redb values | Postcard encodes inode attributes, including scratch inodes, dentries, regular-file chunk state, lifecycle and recovery records, pending creates, deferred deletes, undo records, scratch conflicts and cleanup records, and the local upload ledger. |
| Ignore-rules cache | Postcard `RuleSources` map. |
| E2E large-history fixture | Postcard-encoded inode attributes and dentries embedded in a serving checkpoint. |

The immutable 0.2.5 fixtures match the current event and checkpoint exports
byte for byte. Both checkpoint exports are tested against the pinned format
4 fixture, and the published decoder rejects a truncated format 4 input.
The clean and dirty fixture checks cover 18 inode attributes, 14 dentries,
two chunk states, one lifecycle record and nine journal events, with
byte-for-byte round trips and rejection of each value truncated by one byte.
Inline goldens cover the pending self-replay row and the ignore-rules cache.
No persisted format versions changed. Native mixed-client replay and
supported cache reopen with a candidate containing this update remain
release acceptance checks.

The inventory verifies the packaged license files of `postcard 1.2.0` against
the published crate archive. It covers 678 lock entries, with 666 registry
and 12 workspace packages. Product dependency scopes contain 350 Windows,
393 Linux, and 389 macOS packages. The LF-normalized lockfile SHA-256 is
`d9e0c682f737dee5cab7144443ae9c4dd0594822f2c18d178ef9d3622d6105e7`.

## RUSTSEC-2026-0253 lru renewal (SFS-1148), 2026-12-01

StudioFS 0.2.6 replaces `lru 0.16.3` with `lru 0.19.2` for `studiofs-cache`,
`studiofs-vfs` and the macOS-only `studiofs-macfuse` tests. The fix for the
`LruCache::pop` panic-safety advisory first shipped in 0.18.2. `lru 0.19.2`
declares MIT and brings in `hashbrown 0.17.2`, which declares MIT OR
Apache-2.0. No StudioFS source change was needed. The upgrade does not change
cache capacities or LRU semantics.

The development dependency `aws-sdk-s3` moves from 1.124.0 to 1.163.0, the
latest release. Every release before 1.144.0 requires `lru ^0.16.3`, and no
release accepts `lru 0.19`. The remaining second instance, `lru 0.18.5`, is
patched and reachable only through the development edges
`studiofs-data -> aws-sdk-s3 -> lru 0.18.5` and
`studiofs-vfs -> aws-sdk-s3 -> lru 0.18.5`.
`cargo tree --locked -e normal,build --target all -i lru@0.18.5` prints
nothing, so no Windows, Linux or macOS product build includes it. Seventeen AWS SDK packages, including `aws-sdk-s3`,
change versions and still declare Apache-2.0. The update also removes
`http 0.2.12`, `http-body 0.4.6`, `md-5 0.10.6` and `sha1 0.10.6`. Only the S3
tests use these packages. The new `aws-smithy-types` requires
`serde 1.0.229`, and Cargo resolves one lockfile for all targets, so the
product build now uses `serde`, `serde_core` and `serde_derive` 1.0.230.
These patch releases still declare MIT OR Apache-2.0.

The inventory verifies the packaged license files of `lru 0.18.5`,
`lru 0.19.2`, `hashbrown 0.17.2` and the updated AWS SDK packages against the
published crate archives. The only `lru` in any product scope is 0.19.2. On
Windows, `hashbrown 0.16.1`, `allocator-api2` and `equivalent` leave the
product scope. `cargo audit` no longer reports RUSTSEC-2026-0253, and no audit
exception was added. The inventory covers 683 lock entries, with 671 registry
and 12 workspace packages. Product dependency scopes contain 355 Windows,
398 Linux, and 393 macOS packages. The LF-normalized lockfile SHA-256 is
`4d47fa6345779d67c464b2267df4fce38252bd2fb9ef2292169331910118a649`.

## SFS-1140 redb 4.4 lock coverage, 2026-11-30

The metadata test target uses redb 4.4.0 alongside 5.0.0 to exercise the
0.2.5 and 0.2.6 lock protocols on the same files. The older package is a
development dependency and adds no product package. The published crate
declares MIT OR Apache-2.0 and includes both primary license files. The
archive checksum matches Cargo.lock and the inventory records both texts.
The lock inventory now covers 685 packages, including 673 registry packages.
The LF-normalized lockfile SHA-256 is
`ad0eb4973cf60fb9d906e5720c18a9c2ef344a72c88827183a0570969506268b`.

## SFS-1138 redb 5 renewal, 2026-11-30

StudioFS 0.2.6 replaces `redb 4.4.0` with `redb 5.0.0` for `studiofs-meta`
and `studiofs-cache`. The new version still declares MIT OR Apache-2.0 and
ships its license files; the inventory verifies them against the published
crate archive. No other package changed, and the regenerated inventory also
records the 0.2.6 workspace versions.

The inventory covers 684 lock entries, with 672 registry and 12 workspace
packages. Product dependency scopes contain 357 Windows, 397 Linux, and
392 macOS packages. The LF-normalized lockfile SHA-256 is
`e752902944f935f1fae8c1ccbea1b30ab14ef12a92df8e7fad96ece437e11e34`.

## SFS-883 OpenDAL and signing stack renewal, 2026-11-30

StudioFS 0.2.6 adopts the OpenDAL 0.59.5 facade, core, S3 service, reqwest
transport, and concurrency, retry and timeout layers. These crates and the
reqsign family declare Apache-2.0. The inventory verifies the packaged
licenses and notices against the published crate archives. The migration
removes reqsign 0.16.5 and both earlier reqwest versions.

Reqwest 0.13.5 and the Rustls platform verifier declare MIT OR Apache-2.0.
StudioFS supplies its own ring and WebPKI configuration for direct HTTP
clients. The verifier's certificate data dependency `webpki-root-certs`
declares CDLA-Permissive-2.0, already allowed for the corresponding WebPKI
data. The MIT terms cover both patched `quick-xml` versions and Wayland
scanner 0.31.11. The Wayland scanner is a host proc macro in the all-target
resolution. The native Linux KSNI tray path continues to avoid winit.

The new versions of Jiff and its support crates offer MIT as an alternative
to the Unlicense. The changed timer, encoding, logging, and WebAssembly
support packages use existing Apache-2.0 or MIT choices. The published
`gloo-timers 0.4.1` and `rustls-platform-verifier-android 0.2.0` archives
omit their license texts. The matching upstream commits supply both texts
in [supplemental-licenses](supplemental-licenses/README.md).

The inventory covers 684 lock entries, with 672 registry and 12 workspace
packages. Product dependency scopes contain 357 Windows, 397 Linux, and
392 macOS packages. The LF-normalized lockfile SHA-256 is
`284fa358903b0917ce5dccc2b283df9d57873c0100c5e1cfc4ef3671a7a798d5`.
Regenerate using `cargo metadata --locked --format-version 1` and
`generate-rust-dependency-inventory.py --metadata <metadata-file>`.

## SFS-1089 zstd chunk compressor renewal, 2026-11-23

The chunk compressor adds `zstd 0.14.4`, `zstd-safe 8.3.0` and
`zstd-sys 2.1.3+zstd.1.5.7` as normal dependencies of `studiofs-data`.
The crate manifests declare `BSD-3-Clause` (wrappers) and
`BSD-3-Clause AND BSD-2-Clause` (`zstd-sys`); all three archives ship their
`LICENSE` files. `zstd-sys` statically links the bundled libzstd 1.5.7 C
sources, which upstream dual-licenses as BSD-3-Clause or GPL-2.0-only
(`zstd/LICENSE`, `zstd/COPYING`); select BSD-3-Clause. The native component
is listed in the [platform policy](platform-distribution.md).

The compression benchmark adds the development-only `criterion 0.8.2` graph:
`criterion-plot 0.8.2`, `tinytemplate 1.2.1`, `cast 0.3.0`, `half 2.7.1`,
`page_size 0.6.0`, `anes 0.1.6` (select MIT for these `MIT OR Apache-2.0`
crates), `alloca 0.4.0`, `oorandom 11.1.5` (MIT), and `ciborium`,
`ciborium-io`, `ciborium-ll 0.2.2` (Apache-2.0). None of them are in the
product dependency scopes. The `anes 0.1.6` archive ships no license file;
`supplemental-licenses/anes-0.1.6/` holds the verbatim upstream texts from
the crate's `.cargo_vcs_info.json` commit.

The refreshed inventory covers 668 lock entries (656 registry packages and
12 workspace packages). The product dependency scopes contain 339 Windows,
380 Linux, and 373 macOS packages. The LF-normalized lockfile SHA-256 is
`3bcb15088d93847411d82e227b3bb56b1ff8c233e9eef95ce48ffd7803a18692`.
Strict (`--release`) notice generation reports zero unresolved entries.

## RUSTSEC-2026-0592 url renewal, 2026-11-22

The reviewed inventory is renewed for `url 2.5.8 -> 2.5.9` and its
companion `form_urlencoded 1.2.2 -> 1.2.3`. Both manifests still declare
`MIT OR Apache-2.0`, and their `LICENSE-APACHE` and `LICENSE-MIT` are
byte-identical to the previous versions. No policy exception or notice
supplement is needed. The regeneration also records a workspace-only
`studiofs-cache` dev-edge scope hint. Counts are unchanged: 653 lock entries
(641 registry and 12 workspace packages). The LF-normalized lockfile SHA-256
is `c5440699a6ad6ea64b03fa99c3c4a941e3b44a6e566718c8780cea98b1eef8b8`.

## SFS-1074 scratch rule matcher renewal, 2026-11-20

The rule matcher adds `globset 0.4.19` and its dependency `bstr 1.14.0`.
Select MIT for both under the existing policy. The original manifest
expressions are `Unlicense OR MIT` and `MIT OR Apache-2.0`, respectively.
Both pinned crate archives match the lockfile checksums and include
`COPYING` and `LICENSE-MIT`. The inventory verifies these files against
their archive members.

The refreshed inventory covers 653 lock entries (641 registry packages and
12 workspace packages). The product dependency scopes contain 334 Windows,
375 Linux, and 368 macOS packages. The LF-normalized lockfile SHA-256 is
`2e08e1140b19866e30b6c9b84d05dddf8a8b16bd6ed7e46e027bca88d7a2bcb8`.

## RUSTSEC-2026-0538 quinn-udp renewal, 2026-11-16

The reviewed inventory is renewed for `quinn-udp 0.5.14 -> 0.5.16`. The new
archive SHA-256 is
`af66907df18639dcf4db56ca65490cabc4b27a97dbadd96f2926cca73298f016`; its
manifest still declares `MIT OR Apache-2.0`, and its `LICENSE-APACHE` and
`LICENSE-MIT` are byte-identical to 0.5.14. No policy exception or notice
supplement is needed. The update drops the now-unused `windows-sys 0.60.2`,
`windows-targets 0.53.5` and eight `windows_* 0.53.1` identities, and the
inventory records the reassigned dependency edges and the current 0.2.3
workspace versions. Counts are now 651 lock entries: 639 registry and 12
workspace packages; product scopes are Windows 333, Linux 372, macOS 365.
The LF-normalized lockfile SHA-256 is
`c093264bdfc51835f763806f207e4363364d3f857bd2f93e7d3c88745c35c90a`;
the renewed inventory SHA-256 is
`4bdcdf545e3d7fb62ed0c99cb90ec8fce74eb19150b2ece918caf7f0768b1a9a`.
Reproduction used `cargo metadata --locked --format-version 1` saved as
`target/quinn-udp/metadata.json`, then the inventory generator with that
explicit `--metadata` path.

## SFS-884 Linux event-loop scope renewal, 2026-10-27

After isolating the Linux KSNI tray, `winit` is needed only by Windows/macOS.
The reviewed inventory was renewed for that target declaration: Linux product
scope drops from 417 to 373 packages; Windows remains at 333 and macOS at 365.
All 649 registry identities, archive checksums, license expressions and packaged
notice evidence are unchanged, as is Cargo.lock. The full-lockfile notices still
include `winit` and its dependencies for the remaining platform declarations.
The Linux normal/build/feature graph contains no `winit`, X11 or Wayland client
path; existing independent consumers of `polling`/`rustix` remain through KSNI.
Strict release notice generation passes with zero unresolved evidence.
Reproduction used `cargo metadata --locked --offline --format-version 1` saved
as `target/sfs-884/review3/metadata.json`, then the inventory generator with that
explicit `--metadata` path. The historical snapshot label in the JSON is unchanged.

## SFS-884 KSNI renewal for 0.2.1, 2026-10-27

The committed inventory now contains 649 registry packages and 12 workspace
packages. The [KSNI review](sfs-884-ksni-license-review.md) records all 36 added
or updated archives, their checksums and packaged notices. Forty-four old
identities were removed, including the entire GTK3/GLib/AppIndicator stack.
Linux selects only the upstream KSNI backend; Windows/macOS retain native
backends. `ksni 0.3.7`'s packaged public-domain dedication/disclaimer is reviewed
under `Unlicense`, with an exact-version allowance in `deny.toml`. Earlier
counts and GTK scope statements below are historical.

## Security updates, 2026-10-24

The v0.2.1 lockfile intentionally adds and updates eight registry package
identities for the approved security dependency updates. The renewed inventory
contains 657 third-party packages and 12 workspace packages; the LF-normalized
lockfile SHA-256 is
`037ddc054286eab15a43c6732db4f6aaa19a2de9e3400a3479caba0521eae0d5`.
The LF-normalized reviewed inventory SHA-256 is
`8cd008549c29eb7158a32b3321ebde1c754f23c571a3a738be324b9362d365f9`.
The [package archive review](security-update-license-review-2026-10-24.md)
records the exact checksums and license evidence. All changed/new declarations
remain `Apache-2.0` or `MIT OR Apache-2.0`; no license-policy exception or
notice supplement was added. Strict release notice generation passed with zero
unresolved third-party evidence; the existing AWS-LC and Fiat texts and CCADB
attribution were present in its output. This review does not establish a binary
link set.

## PR #851 renewed baseline, 2026-10-24

The committed inventory is renewed for `xxhash-rust 0.8.15 -> 0.8.16` after
reviewing both published crate archives. The new archive SHA-256 is
`4d93c89cdc2d3a63c3ec48ffe926931bdc069eafa8e4402fe6d8f790c9d1e576`.
Both manifests declare `BSL-1.0`; their `LICENSE` files are byte-identical
(SHA-256 `c9bff75738922193e67fa726fa225535870d2aa1059f91452c411736284ad566`).
No changed copyright or additional embedded-component license terms were found.
Retain the existing Boost license text; no policy exception is needed.

Reproduction used `cargo metadata --locked --format-version 1` saved as
`target/pr851/metadata.json`, then
`python docs/legal/generate-rust-dependency-inventory.py --metadata target/pr851/metadata.json --output target/pr851/inventory-candidate.json`.
The lockfile also reassigns incoming dependency
edges among already reviewed `windows-core` and `windows-sys` versions; the
inventory records those edges and target features without changing their
archive evidence. Counts remain 667 lock entries, including 655 registry and
12 workspace packages, with unchanged package counts for all three target scopes.
The LF-normalized lockfile SHA-256 is
`54b0005c383f4f84d2ed8084444a29c9cb826c1b6cc3c37243ef808a6a2fe55c`;
the renewed inventory SHA-256 is
`c5530f695a3a965d119613e20a811c547de0a53fb2986dfe61af4cced929477a`.
Earlier audit and release-artifact hashes below remain historical evidence.

## SFS-882 renewed baseline, 2026-10-24

The committed inventory is intentionally renewed for the compatible security
updates in SFS-882 after reviewing all **26 added or updated crate archives**.
The [per-package review](sfs-882-dependency-license-review.md) records their
exact archive checksums, license expressions, copyright/notice decisions and
the expanded AWS-LC native notices. Eleven old versions were replaced and
15 additional versions were introduced; unchanged external identities retain
their prior checksums and license expressions. No license-policy exception or
baseline-validation relaxation was added.

The current ledger contains **667 lock entries: 655 registry packages and
12 workspace packages**, all workspace packages at 0.2.0. Its LF-normalized
lockfile SHA-256 is
`dded12951cd1c32fce190f9410fdc5db0176fc7d2118eb6c7a4af1f4a08b4017`.
Reviewed inventory SHA-256 is
`be36ad31ec34e4ed38d2958f684c71e975858db66266705def33310e84bddcb0`.
The inventory, expression counts and scope tables below describe the original
SFS-849 snapshot; use the current JSON ledger and SFS-882 review for this delta.
The existing distribution-profile decisions still apply: select MIT for the
new dual MIT/Apache RustCrypto packages, and preserve every mandatory term
of AWS-LC's compound expression, including ISC, Apache-2.0, MIT and BSD-3-Clause.

Reproduction used `cargo metadata --locked --format-version 1` saved as
`target/sfs-882/metadata.json`, then
`python3 docs/legal/generate-rust-dependency-inventory.py --metadata target/sfs-882/metadata.json --output target/sfs-882/inventory-candidate.json`.
The candidate was promoted to the committed inventory only after archive review.
The generator retains its historical `metadata_snapshot.path` label; the actual
input for this renewal is the explicit metadata path above. Target scope graphs
were regenerated on macOS ARM64 and remain dependency candidates, not native
build/link evidence.

Pinned cargo-deny 0.20.2 license checks, policy probes, inventory/notice self-tests,
and strict release notice generation passed. The generated notices reproduce
the full AWS-LC and Fiat texts and retain the CCADB attribution. Current hashes
and publication limits are in the [publication gate](v0.2.0-publication-gate.md).
No actual release archive or native linkage approval is implied.

## Original SFS-849 audit (historical)

Engineering audit for SFS-849,
checked 2026-10-23. **Inventory complete; public release remains conditional on
the blockers below.** The selected manifest-level licenses have no identified
GPL-3.0-only conflict; missing notice evidence and embedded components are
explicit exceptions, not blanket approvals. This is not a legal opinion or a
claim that future binaries are cleared for distribution.

## Pinned inputs and deliverables

The baseline is commit `778070e39253d3744f027799d9aed9cbde6d4cfe`, on
`feature/sfs-849-audit-rust-dependency-licenses-for-v020`. `Cargo.lock` SHA-256 is
`5e4aeef99a7b65931c365dba7a7eb07d8017a14bad330ff08ccd0fe61cb36946`
(LF-normalized committed bytes; workspace manifests are hashed the same way, so
the value does not depend on a checkout's `core.autocrlf`).
The workspace version at this baseline is **0.1.1**; this audit prepares 0.2.0
and must be regenerated for the actual release lockfile.

SFS-852 update, 2026-10-23: the current workspace declares `GPL-3.0-only`
and includes [LICENSE](../../LICENSE). The pinned inventory below retains its
original manifest values and evidence gaps; it is not regenerated by this update.

[rust-dependency-inventory.json](rust-dependency-inventory.json) is the per-package
ledger. It accounts for **652 lock entries: 640 third-party registry packages
and 12 first-party workspace packages**. All third-party sources are crates.io
registry entries; there are no Git or third-party path packages in this lockfile.
Every registry package supplies a manifest `license` value; none supplies a
Cargo `license-file` value. These observations do not prove that every source
file or embedded asset has the same license as its package manifest.

Each ledger row records name/version/source/checksum, original license expression,
repository, hashed manifest and discovered license/notice files, and the target
roles/features described below. Rows reference the distribution profile table by
expression ID. Original expressions, including deprecated slash syntax, remain
unchanged. License files are evidence, rather than generated third-party notices.

## Scope and reproduction

The full lockfile includes transitive, normal, build, dev, workspace-tool, and
platform-specific dependencies. Product scope is `cargo build -p studiofs
--release --locked` with default features. Root `cargo build --release` can also
build the other workspace members, including E2E/scenario tools; do not label
their entire dependency closure as the product binary.

The generator records representative graphs for `x86_64-pc-windows-msvc`,
`x86_64-unknown-linux-gnu`, and `aarch64-apple-darwin`. For the current
snapshot, these are **Cargo dependency graph candidates observed from Linux/WSL
(matching CI)**, not native builds, link maps, an SBOM of executable bytes, or
evidence for every architecture/feature combination. Because `cargo tree -e
normal,build` evaluates host-build dependencies for the current host OS while
target-filtered metadata evaluates the selected target, running the generator on
a Windows host fails the `linux-x86_64` check when a crate (such as
`getrandom 0.3.4` via `cc` -> `jobserver`) is a Windows-host-only build
dependency. The exact Cargo commands and role definitions are in the generator
script; the inventory records each target's selection source.
Cargo itself describes `tree -e normal,build` as an approximation of a build,
rather than a guarantee of exact compiled contents.
([Cargo tree](https://doc.rust-lang.org/cargo/commands/cargo-tree.html),
[metadata](https://doc.rust-lang.org/cargo/commands/cargo-metadata.html))

A runtime role means reachable normal dependencies after excluding proc-macro
tools. A host-build role means build dependencies or proc-macro implementation
dependencies, and can coexist with runtime use. **Build does not mean absent
from distribution**: native C/assembly produced by build scripts and tokens/data
generated by procedural macros can enter the executable. Packages outside the
three product graphs remain in the ledger; they are workspace/dev/other-target
scope, not omitted or proven irrelevant to a source/vendor bundle. Vendoring or
shipping test tools changes the distribution set and requires their notices too.

From the repository root on Linux/WSL, reproduce using installed Python 3.11+
and Cargo:

```bash
mkdir -p target/sfs-849
cargo metadata --locked --all-features --format-version 1 > target/sfs-849/metadata.json
python3 docs/legal/generate-rust-dependency-inventory.py --self-test
python3 docs/legal/generate-rust-dependency-inventory.py
```

The final generator command and validation results are recorded below. No
credentials, `.env`, database, S3 access, build, or full Rust test suite is needed.
The first metadata command can fetch missing sources; graph regeneration uses
the pinned local cache. Metadata contains machine-specific paths, so its raw hash
is specific to the captured input, while the lock checksum pins the dependency
universe. Recheck any mismatch instead of silently refreshing the accepted report.

## Distribution profiles

The table below chooses licenses for this snapshot, not new licenses for upstream
code. `OR` permits a choice; `AND` retains every required component; `WITH` retains
its specified exception. For legacy `/` values, use the upstream dual-license
grant and retain the original expression in the inventory. Do not apply a generic
slash-to-OR transformation to unknown future licenses.
([Cargo manifest](https://doc.rust-lang.org/cargo/reference/manifest.html#the-license-and-license-file-fields))

Profile obligations apply to each package selecting that profile, with additional
per-file/component notices preserved. The selected terms permit GPLv3 combination
subject to their conditions; they do not erase upstream licenses. The FSF confirms
Apache-2.0 compatibility with GPLv3 and explains the MPL larger-work path.
([FSF license list](https://www.gnu.org/licenses/license-list.html))

| Profile | Required distribution treatment |
| --- | --- |
| MIT | Preserve each copyright and permission notice; include its license text in notices/source. |
| Apache | Include Apache-2.0 text, retain applicable copyright/patent/trademark/attribution notices, mark changed files, and reproduce applicable upstream NOTICE content when supplied. Patent-termination terms remain. |
| ISC | Preserve copyright and permission notices. |
| BSD2 / BSD3 | Preserve copyright, conditions, and disclaimer in source; reproduce them in binary documentation/materials. BSD3 also forbids endorsement using contributor names without permission. |
| Zlib | Do not misrepresent origin, mark altered source, and retain the notice in source distributions. Keep attribution in the release notice set as well. |
| Boost | BSL-1.0 is the **Boost Software License**, not Business Source License. Retain its notices/text for source and derivatives; it expressly excepts copies solely in executable object-code form. |
| CC0 | Preserve provenance and the CC0 dedication/fallback text in the notice archive; CC0 itself does not impose attribution. No patent/trademark grant is inferred. |
| Unlicense | SFS-884: `ksni 0.3.7` dedicates its code to the public domain. Preserve its exact packaged dedication/disclaimer and provenance in notices; no broader license-policy allowance is implied. |
| Unicode | Preserve the Unicode copyright and permission notice with redistributed software/data. This is Unicode-3.0, not an assumed license for every Unicode publication. |
| MPL | Retain MPL-2.0, make the covered source (including unmodified covered files) available to executable recipients, and tell them how to obtain it. Modifications to covered files remain under MPL; GPL larger-work distribution follows MPL §3.3. |
| CDLA | Include the CDLA-Permissive-2.0 agreement with shared data, including the embedded root dataset. Record the CCADB provenance/attribution noted below. |
| LLVM | Retain Apache-2.0 **and** LLVM exception text; apply the actual exception conditions to embedded portions. Do not treat WITH as a second optional license. |
| GPL | GPL-3.0's deprecated SPDX identifier means GPL-3.0-only here. Preserve GPLv3 text/notices and provide corresponding source and necessary build material by a compliant distribution method. See the WinFsp evidence exception below. |

The Apache profile follows [Apache §4](https://www.apache.org/licenses/LICENSE-2.0).
Other obligation sources are the exact packaged texts indexed in the ledger and
the primary references in the exception reviews below. Combined profiles retain
all named obligations. The complete expression decisions appear at the end of
this report.

## Explicit dependency reviews

| Pinned dependency | Decision and additional evidence |
| --- | --- |
| `winfsp 0.12.4+winfsp-2.1`; `winfsp-sys 0.12.1+winfsp-2.1` | Both manifest expressions are GPL-3.0. Compatible with intended GPL-3.0-only StudioFS without relying on WinFsp's custom FLOSS exception. Neither cached crate includes a standalone license file. **Notice/provenance blocker:** verify the exact binding/native terms and retain the full GPL text, copyright and any applicable notices. The sys crate contains WinFsp headers, import libraries and DLLs; its build script copies DLLs only when `WINFSP_DLL_OUTPUT_PATH` is set. Separate user-installed WinFsp remains the packaging decision. Do not infer future archive contents from that script. |
| `opendal 0.55.0` | Apache-2.0. Preserve packaged LICENSE and source headers. The packaged crate has no NOTICE file; do not invent one or omit notices from its transitive dependencies. S3/memory features are from the workspace declaration; full enabled feature sets are in the ledger. |
| `ring 0.17.14` | Apache-2.0 **AND** ISC; retain both. Packaged LICENSE, LICENSE-BoringSSL, LICENSE-other-bits, `third_party/fiat/LICENSE` and polyfill license files cover Rust/C/assembly components. File-level notices remain required; selecting one license for the whole package is incorrect. |
| `mimalloc 0.1.49`; `libmimalloc-sys 0.1.46` | MIT wrapper plus separately copyrighted MIT native allocator. Retain wrapper LICENSE.txt and the bundled `c_src/mimalloc/v2/LICENSE` and `v3/LICENSE` for a source/vendor bundle; actual compiled version must be determined from the selected build. |
| `tikv-jemalloc-sys 0.6.1+5.3.0-1-ge13ca993e8ccb9ba9847cc330696e02839f328f7` | Select MIT for the wrapper, **plus BSD-2-Clause for vendored jemalloc**. Packaged `jemalloc/COPYING` SHA-256 is `94aa2caa98c25d942f58b956c71dba6a99ff98fc3a31cbc669fe2a4cd0268b53`. It requires source/binary notice retention and allows file-specific exceptions. The wrapper manifest alone is incomplete; SFS-853 must retain the C allocator's notice too. |
| `symbolic-demangle 12.17.2`; `pprof_util 0.8.2` | Unix profiling dependencies. Symbolic includes Swift C++ source with Apache and LLVM/NCSA license files; current Linux/macOS product graphs enable `cpp,rust` and their Rust dependencies, **not swift**. A source/vendor bundle still needs the packaged Swift notices. Enabling Swift requires a new compiled-component review. `pprof_util` is Apache-2.0 Rust code; its missing standalone text stays in the evidence-gap list. |
| `aws-lc-rs 1.16.2` | `ISC AND (Apache-2.0 OR ISC)`; choose ISC for the disjunction, retaining all ISC notices. |
| `aws-lc-sys 0.39.1` | Keep mandatory ISC, Apache-2.0, MIT, BSD-3-Clause. Choose ISC for all three OR subexpressions. Retain wrapper LICENSE, vendored `aws-lc/LICENSE`, Fiat LICENSE, and applicable per-file notices. The compound expression is not a license menu for the entire crate. |
| GTK family | `gtk 0.18.2`, `gtk-sys 0.18.2`, `gtk3-macros 0.18.2` and the ATK/GLib/GDK/GIO/Pango/Cairo Rust wrappers declare MIT. Linux production selects these through tray/menu dependencies. Their separate native libraries have their own LGPL/permissive terms; wrapper MIT declarations do not license native GTK. |

AWS-LC is activated by `aws-sdk-s3` and the explicit `rustls-aws-lc` feature of
`aws-smithy-http-client` in the **dev-dependencies** of `studiofs-data` and
`studiofs-vfs`. Product metadata uses Rustls with `default-features = false` and
`ring`. Its broad workspace presence is not evidence that the default product
ships AWS-LC. The per-target product graphs provide the narrower reachability
evidence, while AWS-LC stays in the full lock inventory.

Native-platform packaging decisions and previous platform linkage evidence are
in [platform-distribution.md](platform-distribution.md). Those observations were
not rerun here. In particular, macFUSE/WinFsp remain separate installs, Linux
libraries remain system dependencies, and MFMount/FSKit is excluded from 0.2.0
artifacts. This report neither changes nor clears those native distribution gates.

Primary evidence: exact registry package contents and hashes in the inventory;
[WinFsp license](https://github.com/winfsp/winfsp/blob/master/License.txt),
[winfsp-rs](https://github.com/SnowflakePowered/winfsp-rs),
[ring 0.17.14 LICENSE](https://docs.rs/crate/ring/0.17.14/source/LICENSE),
[aws-lc-sys 0.39.1 LICENSE](https://docs.rs/crate/aws-lc-sys/0.39.1/source/LICENSE),
[libmimalloc-sys 0.1.46](https://docs.rs/crate/libmimalloc-sys/0.1.46/source/),
[OpenDAL 0.55.0 LICENSE](https://docs.rs/crate/opendal/0.55.0/source/LICENSE).
Mutable upstream URLs explain terms; the hashed package snapshot is the version
evidence and does not silently follow upstream changes.

The WinFsp sys crate's `winfsp/.gitrev` pins native revision
`5251dcbce93a334cc2b69565eb43de42eeaa2a64`; the missing upstream text can be
sourced from that revision's
[License.txt](https://github.com/winfsp/winfsp/blob/5251dcbce93a334cc2b69565eb43de42eeaa2a64/License.txt).
Its content was not successfully fetched in this pass, so this is a precise
follow-up pointer, not a verified license-text hash. The binding `.cargo_vcs_info`
revisions are `b26647554eebbaa38897c4c50689807127ee3224` (`winfsp`) and
`5ae65f6ae65837bf368887672c5baca7542c3cc7` (`winfsp-sys`).
The jemalloc wrapper's revision is
`df5934f67d7b462b431f7fe9658952178c2bf2f4`; its actual packaged COPYING is hashed
in the ledger regardless of mutable upstream labels.

## Other exceptions and less common terms

`option-ext 0.2.0` is MPL-2.0, used through the directory helpers. Its source and
license need to remain available to binary recipients under MPL terms; simply
shipping the GPL text is insufficient. GPL combination uses the MPL §3.3 route.
The inspected package has no attached Exhibit B / incompatible-secondary-license
notice outside the license template. Its generic Exhibit B template does not
itself mark the package incompatible. ([MPL text](https://www.mozilla.org/en-US/MPL/2.0/),
[Mozilla FAQ](https://www.mozilla.org/en-US/MPL/2.0/FAQ/))

`webpki-roots 1.0.6` carries **CDLA-Permissive-2.0** for root-certificate data.
Its LICENSE is the agreement and its README identifies CCADB provenance. Include
the agreement and preserve CCADB attribution in the release notices, with no
implied endorsement. Treat this as a data-terms review, not an MIT Rust wrapper.
The extra CCADB terms/provenance must be reviewed in SFS-853's actual notice set
before final distribution approval.
([CDLA](https://cdla.dev/permissive-2-0/),
[CCADB terms](https://www.ccadb.org/rootstores/usage))

The 18 Unicode-3.0-only packages are ICU4X and supporting collections/provider
crates (all names/versions are in the ledger). `unicode-ident 1.0.23` additionally
requires Unicode-3.0 **and** the selected MIT branch. Preserve both; OR MIT does
not remove the final AND Unicode component.
([Unicode licensing](https://unicode.org/faq/unicode_license.html))

`encoding_rs 0.8.35` similarly selects **MIT AND BSD-3-Clause**.
`dpi 0.1.2` requires **Apache-2.0 AND MIT**. The package-level choices never
override separately licensed embedded source/data.

`target-lexicon 0.12.16` has only Apache-2.0 WITH LLVM-exception; retain the
exception. The 17 packages offering that license OR Apache-2.0 OR MIT select MIT.
`r-efi 5.3.0` selects MIT instead of its LGPL alternative. `dunce 1.0.5` selects
Apache-2.0 instead of CC0/MIT-0. `ryu 1.0.23` selects Apache-2.0 instead of Boost.
`xxhash-rust 0.8.15` has Boost-only terms. `tiny-keccak 2.0.2` has CC0-only terms.
The packaged `dunce` LICENSE is CC0 text even though its manifest also grants
Apache-2.0: supply the selected Apache text and applicable notice rather than
treating a discovered filename as proof that the selected text is already there.
([LLVM policy](https://www.llvm.org/docs/DeveloperPolicy.html#new-llvm-project-license-framework),
[Boost](https://www.boost.org/LICENSE_1_0.txt),
[CC0](https://creativecommons.org/publicdomain/zero/1.0/legalcode.en))

The ledger preserves the legacy expressions `MIT/Apache-2.0`, `Apache-2.0/MIT`,
`Apache-2.0 / MIT`, and `Unlicense/MIT`. They represent this ecosystem's historical
dual-license convention; choose MIT, retain both original evidence and the selected
notice, and use modern OR syntax in SFS-853 tooling. `same-file` and `walkdir`
COPYING files explicitly grant either Unlicense or MIT. `fnv` includes both license
texts. Do not rewrite third-party manifests or the lockfile to normalize labels.

## Release blockers and ownership

| Gate | Resolution required before public distribution | Owner |
| --- | --- | --- |
| Missing packaged license/notice evidence | Resolve each package listed in the final evidence-gap section against its exact source revision, or exclude it from the distributed set. A manifest label is not a replacement for the copyright/permission notice. Verify vendored/native per-file supplements. | SFS-853; SFS-854 validates artifacts |
| StudioFS license text and spelling | Resolved by SFS-852: root LICENSE contains the GPLv3 text and workspace metadata declares GPL-3.0-only. The pinned inventory preserves the pre-correction evidence. | SFS-852 |
| Complete corresponding source and notices | Provide GPL-compliant corresponding source/build material, MPL source access, selected permissive texts/attributions and native supplements. Verify WinFsp pinned evidence and CDLA/CCADB notice treatment. Generated JSON alone satisfies none of these packaging obligations. | SFS-853 / SFS-854 |
| Exact target, architecture and feature set | Reproduce on native release builders, inspect actual executable links/generated content and archive contents, and account for any target/features different from these three graphs. Host build tools are not automatic binary inclusions or exclusions. | SFS-854 |
| Native platform conditions | Follow SFS-850's documented external-driver/system-library policy and MFMount exclusion; check actual artifacts. No native licensing exception is newly granted by this report. | SFS-850 decisions; SFS-854 enforcement |
| Dependency drift | Regenerate at the exact 0.2.0 tag/lockfile; review changed expressions and source evidence. Unknown/custom/new licenses must fail review rather than inherit a blanket allowance. | SFS-853 / SFS-854 |

There is **no identified manifest-selected incompatible license** in the current
lockfile. Evidence gaps above remain unresolved release conditions. The conclusion
is conditional on the recorded selections, valid upstream grants, correct
provenance, and fulfillment of the obligations; it is not approval to publish.

## Validation and evidence gaps

The captured registry archives match **all 640 Cargo.lock checksums**. The
generator compares discovered manifest/license evidence with the corresponding
archive members; **1,703 registry evidence files match**. Thus the report is tied
to the pinned package contents, rather than merely trusting an unpacked cache or
current upstream README. This verifies the inspected evidence bytes, not every
source file's legal grant.

| Representative target | All product-graph packages, including workspace | Third-party runtime candidates | Third-party host-build candidates |
| --- | ---: | ---: | ---: |
| Windows x86_64 MSVC | 322 | 270 | 86 |
| Linux x86_64 GNU | 409 | 344 | 72 |
| macOS aarch64 | 353 | 309 | 42 |

Runtime/build columns overlap. There are **161 registry packages outside all
three product scopes**, plus three first-party workspace tools. The ledger keeps
incoming resolved dependency edges with their normal/dev/build kinds and target
predicates, so these packages can be traced without pretending all are dev-only.
Feature names come from the product's Cargo tree; candidate roles propagate
through target-filtered metadata restricted to that tree's membership. Cargo
metadata can unify workspace features, so these roles are a conservative graph
description, not an exact Cargo compilation-unit model.

The filename-based evidence scan finds a primary LICENSE/COPYING/NOTICE/COPYRIGHT/
UNLICENSE file for **575 rows**. Primary means a non-source file at the package
root or in a root `LICENSES/` directory; nested vendor notices (for example
`symbolic-demangle`'s `vendor/swift/LICENSE.txt`) and source files such as
`objc2-foundation`'s `src/copying.rs` are listed as evidence rows but do not
satisfy the status. **65 registry packages** lack such a named file;
the other **12** are first-party workspace packages whose root LICENSE was
missing at the audited baseline (added by SFS-852). This is a notice-evidence
gap in that snapshot, not a claim that the crates have no license grant. Some have notices in README or source headers: for example,
`wasite 1.0.2` README names “The Wasite Contributors” and its license alternatives.
The exact source text still needs to enter the selected-license notice artifact.

Every registry gap is listed below. W/L/M identify membership in the three
representative product graphs; an empty scope requires review if redistributed
as source/vendor/test tools or selected on another target. For each listed
package, SFS-853 must retrieve the exact revision's selected license/copyright
notice (or verified README/header grant), record provenance, and include it when
distributed; SFS-854 must reject any shipped unresolved entry. The ledger's
`license_evidence_status` and package checksum identify each item mechanically.

| Product graph scope | Packages missing a named primary license/notice file |
| --- | --- |
| L | `libappindicator-sys 0.9.0` |
| L,M | `mappings 0.7.2`; `pprof_util 0.8.2`; `symbolic-common 12.17.2`; `symbolic-demangle 12.17.2` |
| M | `block2 0.5.1`; `block2 0.6.2`; `dispatch 0.2.0`; `objc-sys 0.3.5`; `objc2 0.5.2`; `objc2 0.6.4`; `objc2-app-kit 0.2.2`; `objc2-app-kit 0.3.2`; `objc2-cloud-kit 0.3.2`; `objc2-core-data 0.3.2`; `objc2-core-foundation 0.3.2`; `objc2-core-graphics 0.3.2`; `objc2-core-image 0.3.2`; `objc2-core-text 0.3.2`; `objc2-core-video 0.3.2`; `objc2-encode 4.1.0`; `objc2-foundation 0.2.2`; `objc2-foundation 0.3.2`; `objc2-io-kit 0.3.2`; `objc2-quartz-core 0.3.2`; `objc2-system-configuration 0.3.2` |
| Outside W/L/M | `base64-simd 0.8.0`; `crc-catalog 2.4.0`; `dispatch2 0.3.1`; `gloo-timers 0.3.0`; `jni 0.22.4`; `jni-macros 0.22.4`; `jni-sys-macros 0.4.1`; `ndk 0.9.0`; `ndk-context 0.1.1`; `ndk-sys 0.6.0+11769913`; `objc2-cloud-kit 0.2.2`; `objc2-contacts 0.2.2`; `objc2-core-data 0.2.2`; `objc2-core-image 0.2.2`; `objc2-core-location 0.2.2`; `objc2-io-surface 0.3.2`; `objc2-link-presentation 0.2.2`; `objc2-metal 0.2.2`; `objc2-quartz-core 0.2.2`; `objc2-symbols 0.2.2`; `objc2-ui-kit 0.2.2`; `objc2-uniform-type-identifiers 0.2.2`; `objc2-user-notifications 0.2.2`; `r-efi 5.3.0`; `valuable 0.1.1`; `vsimd 0.8.0`; `wasip2 1.0.2+wasi-0.2.9`; `wasip3 0.4.0+wasi-0.3.0-rc-2026-01-06`; `wasite 1.0.2`; `wasm-encoder 0.244.0`; `wasm-metadata 0.244.0`; `wasmparser 0.244.0`; `winapi-i686-pc-windows-gnu 0.4.0`; `winapi-x86_64-pc-windows-gnu 0.4.0`; `wit-component 0.244.0`; `wit-parser 0.244.0` |
| W | `winfsp 0.12.4+winfsp-2.1`; `winfsp-sys 0.12.1+winfsp-2.1` |
| W,L,M | `crc32c 0.6.8` |

The generator self-test covers tree parsing, normal/build/proc-macro propagation,
shared roles, development-edge exclusion, cycle termination, rejection of unknown
tree lines, tampered checksum maps, and missing archive members. On 2026-10-23,
the self-test passed and a fresh generator run to
`target/sfs-849/verified-inventory.json` was **byte-identical** to the committed
snapshot. Independent assertions verified the 652 lock identities, all 640
archive checksums and all 1,703 evidence members. Inventory SHA-256:
`b396e84001ef1fd5d7cc71b19c1050445984d339cf052ef8695b59f762ef9e49`.
Tools: Python 3.13.7, Cargo 1.99.0 (`5f94df478`), rustc 1.99.0 (`b940084d7`).
Checksum-file-only fallback is explicitly unresolved until archive verification;
the current snapshot uses actual archives for all registry packages. Review
dispositions and final whitespace validation are recorded in the execution plan.
Rust builds/full tests, native release links, archive assembly,
and a complete per-source-file copyright analysis were not run. Final packaging
must resolve generated code/data and additional per-file grants; the scanner
finds named evidence files rather than proving all embedded notices were found.

## Complete manifest expression decisions

The per-package ledger's expression ID is `spdx:` plus the first 16 hexadecimal
SHA-256 characters of the exact original license string. Counts below concern
the 640 third-party packages; first-party workspace rows stay separately marked.

| Original expression / decision ID | Packages | Selected terms | Profiles |
| --- | ---: | --- | --- |
| `(Apache-2.0 OR MIT) AND BSD-3-Clause`<br>`spdx:cbfb06ff0df16a04` | 1 | `MIT AND BSD-3-Clause` | MIT + BSD3 |
| `(MIT OR Apache-2.0) AND Unicode-3.0`<br>`spdx:cc107737a812052a` | 1 | `MIT AND Unicode-3.0` | MIT + Unicode |
| `0BSD OR MIT OR Apache-2.0`<br>`spdx:30ca2a9fb1bc534a` | 1 | `MIT` | MIT |
| `Apache-2.0`<br>`spdx:2af71558e438db0b` | 34 | `Apache-2.0` | Apache |
| `Apache-2.0 / MIT`<br>`spdx:7dcb5226ace66964` | 1 | `MIT` | MIT |
| `Apache-2.0 AND ISC`<br>`spdx:2057641fc66432f3` | 1 | `Apache-2.0 AND ISC` | Apache + ISC |
| `Apache-2.0 AND MIT`<br>`spdx:38e0d1ca69c066e1` | 1 | `Apache-2.0 AND MIT` | Apache + MIT |
| `Apache-2.0 OR BSL-1.0`<br>`spdx:46aa28e6a83c89ca` | 1 | `Apache-2.0` | Apache |
| `Apache-2.0 OR BSL-1.0 OR MIT`<br>`spdx:152ff209273c124a` | 2 | `MIT` | MIT |
| `Apache-2.0 OR ISC OR MIT`<br>`spdx:4f3687dfffe45524` | 3 | `MIT` | MIT |
| `Apache-2.0 OR MIT`<br>`spdx:12c4662dfa8e784a` | 33 | `MIT` | MIT |
| `Apache-2.0 WITH LLVM-exception`<br>`spdx:3d495bd9cc536aeb` | 1 | `Apache-2.0 WITH LLVM-exception` | LLVM |
| `Apache-2.0 WITH LLVM-exception OR Apache-2.0 OR MIT`<br>`spdx:0ba40231f7ee15be` | 17 | `MIT` | MIT |
| `Apache-2.0/MIT`<br>`spdx:a7af1b0aa267b3f1` | 3 | `MIT` | MIT |
| `BSD-2-Clause`<br>`spdx:248dd895a2f89e28` | 1 | `BSD-2-Clause` | BSD2 |
| `BSD-2-Clause OR Apache-2.0 OR MIT`<br>`spdx:4c74218e368f4fc9` | 2 | `MIT` | MIT |
| `BSD-3-Clause`<br>`spdx:118dbcd2d5c9f9b2` | 5 | `BSD-3-Clause` | BSD3 |
| `BSD-3-Clause OR Apache-2.0`<br>`spdx:85d778b95d9ab3dd` | 2 | `Apache-2.0` | Apache |
| `BSD-3-Clause OR MIT OR Apache-2.0`<br>`spdx:7577f3745d732c4d` | 2 | `MIT` | MIT |
| `BSL-1.0`<br>`spdx:955a202342b3b672` | 1 | `BSL-1.0` | Boost |
| `CC0-1.0`<br>`spdx:6e237c55b0583cb7` | 1 | `CC0-1.0` | CC0 |
| `CC0-1.0 OR MIT-0 OR Apache-2.0`<br>`spdx:590c808905767d61` | 1 | `Apache-2.0` | Apache |
| `CDLA-Permissive-2.0`<br>`spdx:cb277f172e98a156` | 1 | `CDLA-Permissive-2.0` | CDLA |
| `GPL-3.0`<br>`spdx:3207cff3bf6b01bb` | 2 | `GPL-3.0-only` | GPL |
| `ISC`<br>`spdx:d8d62d58d661d5dd` | 4 | `ISC` | ISC |
| `ISC AND (Apache-2.0 OR ISC)`<br>`spdx:f152bfd226674693` | 1 | `ISC` | ISC |
| `ISC AND (Apache-2.0 OR ISC) AND Apache-2.0 AND MIT AND BSD-3-Clause AND (Apache-2.0 OR ISC OR MIT) AND (Apache-2.0 OR ISC OR MIT-0)`<br>`spdx:3d3f4adc8c1e1c4c` | 1 | `ISC AND Apache-2.0 AND MIT AND BSD-3-Clause` | ISC + Apache + MIT + BSD3 |
| `MIT`<br>`spdx:e5dcffe836b6ec8a` | 141 | `MIT` | MIT |
| `MIT OR Apache-2.0`<br>`spdx:db11fec9946737df` | 291 | `MIT` | MIT |
| `MIT OR Apache-2.0 OR LGPL-2.1-or-later`<br>`spdx:feaf9d5ed80fd081` | 1 | `MIT` | MIT |
| `MIT OR Apache-2.0 OR Zlib`<br>`spdx:c0fb98161c4fbc6e` | 5 | `MIT` | MIT |
| `MIT OR Zlib OR Apache-2.0`<br>`spdx:7604adf7326d513a` | 1 | `MIT` | MIT |
| `MIT/Apache-2.0`<br>`spdx:ec5c82d846feaa2a` | 29 | `MIT` | MIT |
| `MPL-2.0`<br>`spdx:09962c1dc23fac80` | 1 | `MPL-2.0` | MPL |
| `Unicode-3.0`<br>`spdx:2163353ae6271625` | 18 | `Unicode-3.0` | Unicode |
| `Unlicense OR MIT`<br>`spdx:2f9f1b1a9e44ec2d` | 9 | `MIT` | MIT |
| `Unlicense/MIT`<br>`spdx:30d4520d7b2a847c` | 2 | `MIT` | MIT |
| `Zlib`<br>`spdx:dc65a73a784e2954` | 3 | `Zlib` | Zlib |
| `Zlib OR Apache-2.0 OR MIT`<br>`spdx:1deaa5a03ae93f5b` | 15 | `MIT` | MIT |
