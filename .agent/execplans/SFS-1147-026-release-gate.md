# SFS-1147: Finalize the StudioFS 0.2.6 maintenance release

This ExecPlan is a living document. The sections `Progress`, `Surprises & Discoveries`, `Decision Log`, and `Outcomes & Retrospective` must be kept up to date as work proceeds. It is maintained in accordance with `.agent/PLANS.md` at the repository root.

## Purpose / Big Picture

StudioFS 0.2.6 is a maintenance release. It moves the local metadata and payload-index database from redb 4.4.0 to redb 5.0.0, moves the S3 adapter to OpenDAL 0.59.5 with the reqsign 3.x signing stack and reqwest 0.13.5, and clears every RustSec vulnerability and several unsoundness notices from the Cargo graph. No persisted identity changes: shared format 7, local layout revision 6, payload index format 2 with entry encoding 3, event wire `SFS-EVT` 1 and checkpoint format 4 are the 0.2.5 values.

This plan collects the evidence of the 0.2.6 work in one place so a release manager can see, per issue, what merged, where its evidence lives and what remains open. It also defines the combined release gate on the final candidate. After this plan is complete, an operator can read `docs/release-notes/v0.2.6.md` to upgrade from 0.2.5, roll back to 0.2.5 on the same cache, and run 0.2.5 and 0.2.6 clients side by side, and each of those statements traces back to a run recorded below.

Terms used here. A "client root" is the per-computer directory holding a volume's local metadata database `<volume>.db` (redb). A "cache directory" holds cached payloads and the payload index `index/cache.redb` (redb); `studiofs mount --cache-dir` and `upgrade --cache-dir` select it. "Local cache" in the release notes means both. "Dirty" or "unpublished" local work means local events not yet published to PostgreSQL and payloads not yet uploaded to S3. A "clean stop" is `studiofs umount` (or the platform equivalent) with process exit 0, which leaves dirty work on disk for the next mount. The "release E2E gate" is `tools/release/e2e_gate.py`, which builds the release binary and runs the `scenarios`, `forward` and `crash` steps (see `docs/tests.md`, section "Mounted release gate").

## Progress

- [x] (2026-12-02) Recorded the checkout: `/Volumes/Storage/dev/studiofs`, branch `feature/sfs-1147-11-finalize-026-maintenance-release` at `bf0bce5e` (main, merge of PR #1111), clean tree. `git log --oneline v0.2.5..HEAD` lists 126 commits.
- [x] (2026-12-02) Consolidated the per-issue evidence index and the dependency provenance table from the source documents and `Cargo.lock` (old values from `git show v0.2.5:Cargo.lock`).
- [x] (2026-12-02) Updated `docs/release-notes/v0.2.6.md` (P2 dependency entries, fixes, upgrade and rollback guidance, performance statement, gate row) and the stale 0.2.6 section of `docs/roadmap.md`. `docs/releases.md` and `docs/persisted-format-compatibility.md` were checked and left unchanged (see Decision Log).
- [x] (2026-12-02) Recorded macOS/macFUSE results on `bf0bce5e`, including the mounted Compose gate, mixed matrix and live S3 tests.
- [x] (2026-12-03) Release lead accepted the remaining non-blocking gaps (macOS local package compiler provenance and live-S3 mounted smoke, Windows/WSL2 unrun HTTPS key-rotation fixtures, and WSL2 instead of bare-metal Linux) and approved the 0.2.6 go decision on `bf0bce5e`.
- [x] (2026-12-03) Recorded Windows/WinFSP results on `bf0bce5e` (SFS-1163): all gate rows pass; HTTPS key-rotation fixture not exercised (no endpoint configured).
- [x] (2026-12-03) Recorded Linux/FUSE (WSL2) results on `bf0bce5e` (SFS-1164): all gate rows pass; accepted gaps recorded (WSL2 rather than bare-metal Linux; HTTPS key-rotation fixture not exercised because `STUDIOFS_S3_HTTPS_ENDPOINT` is unset on this host).
- [ ] Commit, PR, tag and publication (outside this plan's documentation step).

## Surprises & Discoveries

- Observation: the 0.2.5 Wayland build-time exception no longer exists. In 0.2.5, `.cargo/audit.toml` ignored RUSTSEC-2026-0194 and RUSTSEC-2026-0195, partly for `quick-xml 0.39` used by `wayland-scanner` at build time. SFS-883 deleted the file; `wayland-scanner 0.31.11` resolves to the patched `quick-xml 0.41.0`.
  Evidence: `git diff v0.2.5 HEAD -- .cargo/audit.toml` shows the file deleted; `Cargo.lock` lists `wayland-scanner 0.31.11` depending on `quick-xml 0.41.0`.
- Observation: redb 4.4.0 is still in `Cargo.lock`, but only as the `redb_44` development dependency of `studiofs-meta` that exercises cross-version locking (SFS-1140, SFS-1145). Product crates resolve redb 5.0.0 only.
  Evidence: `crates/studiofs-meta/Cargo.toml` `[dev-dependencies] redb_44 = { package = "redb", version = "=4.4.0" }`; `docs/legal/rust-dependency-audit.md`, "SFS-1140 redb 4.4 lock coverage".
- Observation: two user-visible fixes merged in the 0.2.6 range were not in the release notes: SFS-1162 (Linux FUSE auto-unmount fallback for `fusermount3` older than 3.15, PR #1102) and the SFS-1140 change that makes 0.2.6 `status` read-only on a stopped cache. Both are now in the notes.
  Evidence: commits `ea0c570b`, `f40d6fd8`; `docs/platform-bridges.md` lines on `auto_unmount`; `docs/persisted-format-compatibility.md`, "redb 5 storage engine (0.2.6)".
- Observation: `cargo deny --locked check advisories` exits 1 under its default unmaintained policy on the final dependency graph, reporting the retained unmaintained entries. CI runs only `cargo deny --locked check licenses` and uses `cargo audit` as the security gate.
  Evidence: `docs/legal/sfs-1150-dependency-refresh-review.md`, "RustSec evidence"; `.github/workflows/license-compliance.yml` line 51, `.github/workflows/linux.yml` line 82.
- Observation: after a bench run on Windows, both 0.2.5-line (`winfsp 0.12.4`) and 0.2.6 (`winfsp 0.13.2`) binaries exceeded the 15 s `studiofs umount` exit timeout; about 12 s pass in VFS shutdown between the local dirty drain and metadata persistence. It is not a WinFSP binding regression.
  Evidence: `docs/tests.md`, "SFS-1151 winfsp 0.13.2 bindings verification".
- Observation: the pre-existing 0.2.6 notes broke the public release-notes rule in `docs/releases.md`, section "Release notes content" (no tracker identifiers, no relative links): the verification table named SFS-1144, SFS-1145, SFS-1146 and SFS-1161 and used relative links.
  Evidence: `grep -nE 'SFS-[0-9]|linear\.app|exec-?plans|target/|\]\(\.' docs/release-notes/v0.2.6.md` printed those rows before the edit and prints nothing after it.
- Observation: `docs/tests.md` has an empty `### Release E2E Gate` heading immediately followed by `### Local redb ownership` (line 317). Cosmetic, left as is.

- Observation: `cargo audit` on `bf0bce5e` reports `pin-project-lite 0.2.16` as yanked (a warning, not an advisory). It is a widely used runtime dependency. Left unchanged for 0.2.6: a lockfile refresh would invalidate the gate evidence.
  Evidence: `target/sfs-1147-gate/cargo-audit.log` (local).
- Observation: memmap2 0.5.10 is linked into the unix `studiofs` binary through the normal `cfg(unix)` pyroscope/pprof dependency, so it is a runtime-linked crate used only by optional profiling, not a dev-only dependency.
  Evidence: `target/sfs-1147-gate/cargo-tree-runtime.log` (local).

## Decision Log

- Decision: Use redb 5.0.0 as the reviewed redb version for 0.2.6.
  Rationale: `Cargo.lock` resolves `redb 5.0.0` for product crates; SFS-1137 recorded that no 5.x patch release existed on 2026-11-30, and SFS-1143/1144/1145/1146/1161 all ran with 5.0.0.
  Date/Author: 2026-12-02, documentation agent.
- Decision: Include all optional P2 dependency issues (SFS-1151 winfsp 0.13.2, SFS-1152 rand 0.10.4, SFS-1153 serde-saphyr 2.2.0, SFS-1154 sysinfo 0.40.5) in 0.2.6.
  Rationale: All four merged to main before the combined candidate (`7b188adc`, `7b351e7e`, `39006b64`, `38a8a010`) with their own focused evidence and no audit exception. serde-saphyr is E2E infrastructure only and appears in no product graph, so it is omitted from user-facing notes.
  Date/Author: 2026-12-02, release lead (recorded by documentation agent).
- Decision: Defer the chrono 0.4.45 and chrono-tz 0.10.4 unmaintained warnings (RUSTSEC-2026-0543, RUSTSEC-2026-0555) to SFS-1155 for 0.3.0.
  Rationale: All chrono versions remain subject to these maintenance warnings, and migrating changes date and time-zone behavior that needs its own persisted-format review (`docs/legal/sfs-1150-dependency-refresh-review.md`, retained findings). `docs/roadmap.md` lists SFS-1155 under 0.3.0.
  Date/Author: 2026-12-02, release lead (recorded by documentation agent).
- Decision: Make no performance claim for 0.2.6.
  Rationale: `docs/perf/sfs-1143-redb5-performance.md` states the upgrade "is for long-term maintenance, not for speed" and "does not claim a speedup". Each platform ends with "No unexplained regression above the declared limits"; the only mounted row slower in every trial is Windows `stat` p95, about +0.05 ms at the median. The macOS hot-read difference is explicitly "not an improvement claim".
  Date/Author: 2026-12-02, documentation agent.
- Decision: Keep the existing verification table in `docs/release-notes/v0.2.6.md` but drop tracker identifiers from it and link documents with absolute URLs pinned to `v0.2.6`; label the new row "Combined final-candidate gate" without the issue number.
  Rationale: The notes become the public GitHub Release body. `docs/releases.md` ("Release notes content") and `docs/agents/issue-tracker.md` forbid tracker identifiers and relative links there; this repository rule outranks the request to name the row "(SFS-1147)". The issue mapping stays in this plan.
  Date/Author: 2026-12-02, documentation agent.
- Decision: Leave `docs/releases.md` unchanged.
  Rationale: It lists published releases up to v0.2.5, which is still true; 0.2.6 is not published. The file has no "upcoming release" pattern, the platform table and Rust 1.95 build instructions still hold for 0.2.6 (`Cargo.toml` `rust-version = "1.95"`), and the WinFsp prerequisite is unchanged because `winfsp-sys` stays at `0.12.1+winfsp-2.1`.
  Date/Author: 2026-12-02, documentation agent.
- Decision: Leave `docs/persisted-format-compatibility.md` unchanged.
  Rationale: Its "redb 5 storage engine (0.2.6)", "SFS-1139 rollback evidence", "SFS-1161 rollback after compaction evidence" and "Mixed release rollout" sections already match the code and evidence: unchanged identities, `ExclusiveWriter` ownership, read-only status, sequential same-cache rollback after a clean stop, and separate caches for concurrent mounts. The release notes link to those sections instead of repeating them.
  Date/Author: 2026-12-02, documentation agent.
- Decision: Approve the 0.2.6 combined release gate as **go** on candidate `bf0bce5e`, accepting the remaining environment and local-packaging gaps.
  Rationale: All three platforms passed `cargo audit`, `cargo deny --locked check licenses`, third-party notices, focused tests, the full mounted E2E gate (`scenarios`, `forward`, `crash`) and the mixed 0.2.5/0.2.6 matrix on `bf0bce5e`. The accepted gaps are: Linux ran on WSL2 rather than bare-metal Linux; the HTTPS key-rotation fixture did not run on Windows or WSL2 (`STUDIOFS_S3_HTTPS_ENDPOINT` unset on those hosts, while the shared `studiofs-data` path passed on `bf0bce5e` on macOS); macOS local packaging recorded default `rustc 1.100.1` instead of `1.95.0` (published archives are built on Rust 1.95.0 by `.github/workflows/release.yml`); and macOS live-S3 mounted smoke was omitted (macOS passed the live data-layer S3 tests and the Compose mounted gate).
  Date/Author: 2026-12-03, release lead (recorded by SFS-1164 agent).

## Outcomes & Retrospective

Documentation step (2026-12-02): every 0.2.6 migration and validation issue is indexed with its merge commit and evidence. The release notes now cover all merged dependency changes and the two user-visible fixes, give operators an upgrade and rollback procedure grounded in SFS-1139, SFS-1140, SFS-1142, SFS-1144/1145/1146 and SFS-1161, and carry a gate row for the final candidate. The combined gate itself is open; its results will be recorded below and in the release notes.

## Context and Orientation

The evidence lives in these files, all relative to the repository root:

- `.agent/execplans/SFS-1137-redb-025-baseline.md`: frozen 0.2.5 redb baseline (tables, fixtures, Windows reference timings).
- `.agent/execplans/SFS-883-opendal-signing.md`: OpenDAL, signing and HTTP migration, audit result, 0.2.5/0.2.6 interop on WinFSP.
- `.agent/execplans/SFS-1140-redb-locking.md`, `SFS-1141-redb-crash-recovery.md`, `SFS-1142-mixed-client-interop.md`: locking/CLI probes, crash recovery, mixed-release matrix.
- `docs/persisted-format-compatibility.md`: the redb 5 format audit (SFS-1139), the SFS-1139 and SFS-1161 rollback runs and the mixed-release rollout rule.
- `docs/perf/sfs-1143-redb5-performance.md`: redb 4.4 versus 5 A/B probes and mounted latency on macOS, Windows and Linux.
- `docs/tests.md`: sections "SFS-1142 Released 0.2.5 and Workspace 0.2.6 Matrix", "SFS-1144 Windows/WinFSP ...", "SFS-1145 Linux/FUSE ...", "SFS-1146 macOS/macFUSE ...", "SFS-1151 winfsp 0.13.2 bindings verification", "SFS-1149 Postcard compatibility regressions", "Mounted release gate".
- `docs/legal/rust-dependency-audit.md` and `docs/legal/sfs-1150-dependency-refresh-review.md`: per-dependency license and advisory renewals.
- `docs/release-notes/v0.2.6.md`: the user-facing notes this plan finalizes.

### 0.2.6 issue index

Merge commits are on `main`; PR numbers are from the merge subjects in `git log --merges v0.2.5..HEAD`. The workspace version bump to 0.2.6 is `874fa9ac`.

| Issue | Scope | Merge (PR) | Evidence | Outcome |
| --- | --- | --- | --- | --- |
| SFS-1137 | Freeze the 0.2.5 redb baseline | `f177f70b` (#1091) | `.agent/execplans/SFS-1137-redb-025-baseline.md` | Pass. 40 fixture manifest entries match; 27 focused baseline tests pass; Windows reference timings captured |
| SFS-883 | OpenDAL 0.55.0 → 0.59.5, reqsign 0.16.5 → 3.x, reqwest → 0.13.5, wayland-scanner 0.31.11 | `1e7ea041` (#1090), results `d5c0660f` (#1092) | `.agent/execplans/SFS-883-opendal-signing.md`; `docs/legal/rust-dependency-audit.md` "SFS-883 ..." | Pass. Audit exceptions removed; `cargo audit` zero vulnerabilities; RustFS/HTTPS live tests, sealed payload fixtures and WinFSP 0.2.5/0.2.6 interop pass |
| SFS-1138 | Upgrade to redb 5.0 and adapt consumers | `6864c527` (#1093) | `docs/legal/rust-dependency-audit.md` "SFS-1138 redb 5 renewal" | Pass |
| SFS-1139 | Local format audit and 0.2.5 ↔ 0.2.6 same-cache round trips | `0a078148` (#1094) | `docs/persisted-format-compatibility.md` "redb 5 storage engine (0.2.6)", "SFS-1139 rollback evidence" | Pass. No identity change; 173 functional checks on WinFSP in both directions |
| SFS-1140 | redb ownership, read-only CLI probes | `8d1edca1` (#1095) | `.agent/execplans/SFS-1140-redb-locking.md`; `docs/tests.md` "Local redb ownership" | Pass on macOS (40 focused tests); native Windows/Linux covered by SFS-1144/1145 |
| SFS-1141 | Crash recovery and local durability on redb 5 | `5fcdb18f` (#1096) | `.agent/execplans/SFS-1141-redb-crash-recovery.md` | Pass on macFUSE. Interruption during physical compaction, inside redb repair, and power loss not covered |
| SFS-1142 | Mixed 0.2.5 / 0.2.6 mounted matrix | `9731d103` (#1097) | `.agent/execplans/SFS-1142-mixed-client-interop.md`; `docs/tests.md` "SFS-1142 ..." | Pass on macFUSE (4 cells); rerun 4/4 on WinFSP, FUSE and macFUSE in SFS-1144/1145/1146 |
| SFS-1143 | redb 4.4 vs 5 performance and compaction | `4d36a1e1` (#1098), `ff70a01b` (#1099, quiesced compaction tests) | `docs/perf/sfs-1143-redb5-performance.md` | No unexplained regression above declared limits on macOS, Windows, Linux; no speedup claimed; Balanced compaction kept |
| SFS-1144 | Windows/WinFSP release verification | `5c6bdd04` (#1100) | `docs/tests.md` "SFS-1144 ..." | Pass, including packaged archive and full `scenarios`/`forward`/`crash` gate |
| SFS-1145 | Linux/FUSE release verification | `df7b3f75` (#1101) | `docs/tests.md` "SFS-1145 ..." | Pass on WSL2 Ubuntu 24.04. Gaps: bare metal, `.env` services, full `scenarios` step, packaged archive |
| SFS-1162 | Linux FUSE auto-unmount of killed mounts on `fusermount3` < 3.15 | `ddc0f40a` (#1102) | commits `ea0c570b`, `f40d6fd8`; `docs/platform-bridges.md` (`auto_unmount`) | Merged; covered by `cargo test -p studiofs-linux-fuse --test auto_unmount -- --ignored` |
| SFS-1146 | macOS/macFUSE release verification | `890cf52f` (#1103) | `docs/tests.md` "SFS-1146 ..." | Pass, including `forward` 8/8 and `crash` 9/9. Gaps: `.env` services, full `scenarios` step, signed archive, internal disk, FSKit |
| SFS-1161 | 0.2.5 rollback after 0.2.6 local compaction | `9f76d6f4` (#1104) | `docs/persisted-format-compatibility.md` "SFS-1161 rollback after compaction evidence"; `tools/release/sfs1161_compaction_rollback.py` | Pass, 93/94 checks; the single non-fatal check is the known 0.2.5 `status` rewrite |
| SFS-1148 | lru 0.16.3 → 0.19.2 | `fb60db34` (#1105) | `docs/legal/rust-dependency-audit.md` "RUSTSEC-2026-0253 lru renewal" | Pass; RUSTSEC-2026-0253 cleared without exception |
| SFS-1149 | postcard 1.1.3 → 1.2.0, heapless 0.7 removed | `066315b1` (#1106) | `docs/legal/rust-dependency-audit.md` "postcard 1.2.0 renewal ..."; `docs/tests.md` "SFS-1149 ..." | Pass; 0.2.5 fixtures reproduce the same bytes |
| SFS-1154 | sysinfo 0.37.2 → 0.40.5 (`system` feature only) | `38a8a010` (#1107) | `docs/legal/rust-dependency-audit.md` "sysinfo 0.40.5 renewal" | Pass; no audit exception |
| SFS-1151 | winfsp 0.12.4 → 0.13.2 | `7b188adc` (#1108) | `docs/tests.md` "SFS-1151 ..."; `docs/legal/rust-dependency-audit.md` "winfsp 0.13.2 renewal" | Pass; 15 mounted scenarios, callback drain before dispatcher stop, bench A/B within trial ranges |
| SFS-1152 | Direct rand use → 0.10.4 | `7b351e7e` (#1109) | `docs/legal/rust-dependency-audit.md` "rand 0.10.4 renewal" | Pass; rand 0.9.3 removed from lockfile |
| SFS-1153 | serde-saphyr 0.0.27 → 2.2.0 (E2E only) | `39006b64` (#1110) | `docs/legal/rust-dependency-audit.md` "serde-saphyr 2.2.0 renewal" | Pass; absent from product graphs |
| SFS-1150 | Compatible refresh (rustix, anyhow, memmap2 0.9, others) | `bf0bce5e` (#1111) | `docs/legal/sfs-1150-dependency-refresh-review.md` | Pass; RUSTSEC-2026-0486, -0190, -0186 (0.9 line) cleared; audit warnings 16 → 8 |
| SFS-1155 | chrono/chrono-tz unmaintained warnings | not in 0.2.6 | Linear SFS-1155 | Deferred to 0.3.0 |

### Dependency provenance

Old values are from `git show v0.2.5:Cargo.lock`; new values from `Cargo.lock` at `bf0bce5e`.

| Crate | 0.2.5 | 0.2.6 resolved | Reason / advisory | Issue |
| --- | --- | --- | --- | --- |
| `redb` | 4.4.0 | 5.0.0 (product); 4.4.0 only as `redb_44` dev-dependency | Upstream maintenance line; no persisted identity change | SFS-1138, SFS-1140 |
| `opendal` (+ `-core`, `-service-s3`, `-http-transport-reqwest`, layers) | 0.55.0 | 0.59.5 | Removes the quick-xml 0.37/0.38 paths; RUSTSEC-2026-0194, -0195 | SFS-883 |
| `reqsign` | 0.16.5 | removed | Replaced by the reqsign 3.x crates | SFS-883 |
| `reqsign-core` / `reqsign-aws-v4` / `reqsign-aws-core` / `reqsign-file-read-tokio` | absent | 3.3.4 / 3.3.1 / 3.4.0 / 3.0.9 | SigV4 signing for rotating credentials | SFS-883 |
| `reqwest` | 0.12.28 and 0.13.2 | 0.13.5 only | Single HTTP stack with explicit rustls configuration | SFS-883 |
| `wayland-scanner` | 0.31.10 | 0.31.11 | Moves the build-time scanner to patched quick-xml | SFS-883 |
| `quick-xml` | 0.37.5, 0.38.4, 0.39.2 | 0.41.0 (wayland-scanner), 0.42.0 (OpenDAL, reqsign) | RUSTSEC-2026-0194, -0195 cleared; `.cargo/audit.toml` deleted | SFS-883 |
| `lru` | 0.16.3 | 0.19.2 (product); 0.18.5 dev-only via `aws-sdk-s3` | RUSTSEC-2026-0253 | SFS-1148 |
| `postcard` | 1.1.3 | 1.2.0, default features off | Drops the `heapless-cas` path | SFS-1149 |
| `heapless` | 0.7.17 | removed | RUSTSEC-2026-0574 through -0582 (and `atomic-polyfill` RUSTSEC-2023-0089) | SFS-1149 |
| `rustix` | 1.1.3 (and 0.38.44) | 1.1.6 (0.38.44 unchanged, outside the affected range) | RUSTSEC-2026-0486 | SFS-1150 |
| `anyhow` | 1.0.101 | 1.0.105 | RUSTSEC-2026-0190 | SFS-1150 |
| `memmap2` | 0.9.10 and 0.5.10 | 0.9.12; 0.5.10 retained | RUSTSEC-2026-0186 cleared for the 0.9 line; 0.5 line retained (see limitations) | SFS-1150 |
| `winfsp` | 0.12.4+winfsp-2.1 | 0.13.2+winfsp-2.1 (`winfsp-sys` unchanged 0.12.1+winfsp-2.1) | Binding maintenance; WinFsp 2.1 ABI unchanged | SFS-1151 |
| `rand` | 0.8.6, 0.9.3, 0.10.3 | 0.8.6 (non-Windows profiling/`names`), 0.10.4 | Direct use converged on 0.10; 0.9 removed | SFS-1152 |
| `sysinfo` | 0.37.2 | 0.40.5, `system` feature only | Maintenance; `gpu` and `user` features not enabled | SFS-1154 |
| `serde-saphyr` | 0.0.27 | 2.2.0 | E2E Compose parsing only | SFS-1153 |
| `chrono` / `chrono-tz` | 0.4.43 / 0.10.4 | 0.4.45 / 0.10.4 | Unmaintained warnings RUSTSEC-2026-0543, -0555 retained | SFS-1150, deferred SFS-1155 |
| `tokio` | 1.54.1 | 1.54.1 (unchanged) | Already at the reviewed version | SFS-1150 |

### Known limitations carried into 0.2.6

Each item was checked against the cited source.

The `memmap2 0.5.10` unsoundness warning (RUSTSEC-2026-0186, 0.5 line) remains in the optional Linux/macOS profiling runtime through `pyroscope` and `pprof-pyroscope-fork`; no advisory-listed call was found in that consumer, and clearing it needs a downstream change (`docs/legal/sfs-1150-dependency-refresh-review.md`). The other retained warnings are chrono/chrono-tz (deferred to SFS-1155), the build-time `paste` proc macro, `ttf-parser` on the lockfile-only Wayland client-side decoration path (absent from the three product graphs) and the Linux tray `zvariant`/`zbus_names` family. No Wayland-specific audit exception remains: the 0.2.5 exception was deleted by SFS-883.

0.2.6 compacts only the local metadata redb in production; `index/cache.redb` has no production compaction path (`db.compact` is under `#[cfg(test)]` in `crates/studiofs-cache/src/payload_index.rs`). The SFS-1161 rollback ran after the startup compaction path; the idle background worker did not compact on macOS within 30 minutes, and a rollback after a payload-index compaction is not applicable (`docs/persisted-format-compatibility.md`, "SFS-1161 rollback after compaction evidence"). redb 5 reports more fragmented bytes for the same data, so mounted local compaction may trigger somewhat sooner (`docs/perf/sfs-1143-redb5-performance.md`, Windows churn).

The published 0.2.5 `status` command rewrites a stopped cache. 0.2.6 `status` reads stopped metadata and payload counters read-only (SFS-1140). After rolling back to 0.2.5, prefer `compatibility` and `upgrade --dry-run` for stopped-cache inspection; the rewrite was the only non-fatal check in SFS-1144/1145/1146 and SFS-1161.

Concurrent ownership of one local cache by two processes is unsupported and rejected: the second mount fails within 0.1 s with `local redb database is already open; unmount the volume or close the process using this cache` (0.2.6) or `Database already open. Cannot acquire lock.` (0.2.5); a 5.0.0 reader can instead report a locking protocol mismatch against a 4.4.0 read-only holder (`docs/tests.md`, SFS-1145/1146 busy rows; `docs/persisted-format-compatibility.md`). Mixed 0.2.5/0.2.6 clients are supported only with a separate cache each (SFS-1142).

SFS-1141 does not cover an interruption during physical redb compaction, inside redb's own repair routine, or power loss. SFS-1145 ran on WSL2, not bare-metal Linux; SFS-1146 ran on an external USB APFS volume and did not cover FSKit. On Windows, `studiofs umount` can exceed its 15 s exit timeout after a large bench workload on both binding versions (SFS-1151).

## Plan of Work

Milestone 1 (documentation, done) consolidates the evidence above and updates `docs/release-notes/v0.2.6.md` and `docs/roadmap.md`. Acceptance: every claim in the notes cites a section listed in "Context and Orientation", `git diff --check` is clean, and the notes keep the existing verification table with a new combined-gate row.

Milestone 2 (combined release gate, release lead) runs the gate on the final candidate commit from a clean tree on all three platforms and fills every `GATE-RESULT` marker. It should close the gaps that SFS-1145 and SFS-1146 recorded as release-blocking: the full `scenarios` step and the packaged release archives on Linux and macOS. Acceptance: each row of the gate table below has a pass result and an artifact path, or an explicit, recorded acceptance of the gap.

## Concrete Steps

From the repository root on each release host, with a clean checkout of the candidate:

    git status --short          # must print nothing
    git rev-parse HEAD          # record as the candidate commit
    cargo audit
    cargo deny --locked check licenses
    cargo tree --locked -p studiofs -e normal --target <target>
    cargo tree --locked --target all -i quick-xml@0.41.0
    cargo tree --locked --target all -i quick-xml@0.42.0
    git diff --exit-code v0.2.5 HEAD -- crates/studiofs-meta/tests/fixtures/baseline-0.2.5/manifest.json
    cargo test --locked -p studiofs-meta --test baseline_fixture_manifest
    cargo test --locked -p studiofs-meta --lib -- sfs1140_ sfs1141_
    cargo test --locked -p studiofs-cache --lib -- sfs1140_ sfs1141_ baseline_payload_index_fixture
    cargo test --locked -p studiofs --test redb_ownership
    cargo test --locked -p studiofs --bin studiofs -- sfs1140_ cli::janitor
    cargo test --locked -p studiofs-vfs --lib -- compaction shutdown_owns_epoch_retry_before_reopening_local_stores fetch::tests upload::tests
    cargo test --locked -p studiofs-data --lib -- store::tests janitor::tests http::tests
    cargo test --locked -p studiofs-data --test sfec_envelope
    cargo test --locked -p studiofs-meta --lib -- baseline_fixtures:: pending_self_replay_row_keeps_0_2_5_postcard_bytes
    cargo test --locked -p studiofs-vfs --lib persisted_rule_sources_keep_0_2_5_postcard_bytes
    cargo test --locked -p studiofs-e2e --lib large_history_fixture::

Use the native Rust target triple from `docs/releases.md` for `<target>`. The
fixture test checks the SHA-256 of every entry in the sealed manifest. Record
the resolved dependency paths and verify that only the reviewed quick-xml
versions remain.

Run the license and mounted gates with Python 3.11 or later. On Windows, replace `python3`
with `py -3`; the two mounted invocations are shown explicitly below.

    python3 docs/legal/check-license-policy.py
    python3 docs/legal/generate-third-party-notices.py --self-test
    python3 docs/legal/generate-third-party-notices.py --release --output-dir target/license-compliance
    python3 tools/release/test_package.py
    python3 tools/release/e2e_gate.py --retain always --run-id-prefix sfs1147-gate
    python3 tools/test_successor/run_compat_matrix.py --mixed-025-026 --run-id sfs-1147-mixed --retain always

Windows (PowerShell):

    py -3 tools/release/e2e_gate.py --retain always --run-id-prefix sfs1147-gate
    py -3 tools/test_successor/run_compat_matrix.py --mixed-025-026 --run-id sfs-1147-mixed --retain always

With dedicated S3 and PostgreSQL test services configured as in `docs/tests.md`,
set `STUDIOFS_S3_HTTPS_ENDPOINT` for the credential rotation fixture. Run the
live tests and a mounted smoke using the binaries built by the gate. On
Windows, append `.exe` to both binary paths.

    cargo test --locked -p studiofs-data --test integration_test -- --ignored --nocapture put_and_get_object large_multi_object_write https_endpoint_fixture_put_get_when_configured janitor_listing_is_byte_ordered_with_last_modified_across_pages
    cargo test --locked -p studiofs-data --test janitor_live -- --ignored --exact janitor_live_s3_uses_multi_delete_and_cleans_exact_versions
    target/debug/studiofs-e2e run --scenario basic-multi-client-smoke --studiofs-bin target/release/studiofs --infra env --retain always --run-id sfs1147-live-s3

Confirm from the logs that the HTTPS rotation fixture ran. For packaging,
install Rust 1.95.0 and the native target as in `docs/releases.md`. On macOS,
also set `STUDIOFS_MFMOUNT_FRAMEWORK_DIR` to the empty directory described
there. Use the same rustup toolchain for the build and the packaging subprocess.

    export RUSTUP_TOOLCHAIN=1.95.0
    cargo build -p studiofs --release --locked --target <target>
    python3 tools/release/package.py --target <target>

Windows (PowerShell, with the same target substitution):

    $env:RUSTUP_TOOLCHAIN = '1.95.0'
    cargo build -p studiofs --release --locked --target <target>
    py -3 tools/release/package.py --target <target>

Verify the archive against its `.sha256` sidecar. Extract it and verify
`BUILD-INFO.json` against the build log, candidate commit, target, and
executable hash. Record the extracted executable's version and check native
linkage as in `.github/workflows/release.yml`.

Expected: `cargo audit` reports zero vulnerabilities and only the retained warnings listed above; the gate summary `target/e2e-runs/<prefix>-summary.json` has `passed: true` and `complete: true`; the mixed matrix passes four of four cells. `cargo deny --locked check advisories` is expected to exit 1 on the default unmaintained policy (see Surprises); it is informational, not the release gate.

## Validation and Acceptance

The release is accepted when the combined gate table is filled with passing results for Windows/WinFSP, Linux/FUSE and macOS/macFUSE on one candidate commit, the release notes row "Combined final-candidate gate" carries that result, and no `GATE-RESULT` marker remains in the repository (`rg -n GATE-RESULT` prints nothing).

## Combined release gate

Candidate commit: `bf0bce5ea9942a448932ce7dd921e2407e09a595` (main after PR #1111). macOS gate binary: `studiofs 0.2.6-dev.21 (bf0bce5e)`, SHA-256 `f92e0683b72d6d11dc606afc4236389c4ab051a2b21e4ed02ced3c4880d5d915`. macOS host: macOS 27.2 arm64, macFUSE 5.5.0 legacy backend, run on 2026-12-02 from a clean detached worktree. Raw logs are local under `target/sfs-1147-gate/` and are not committed.

Windows/WinFSP (SFS-1163): run on 2026-12-03 from a clean detached worktree `target/sfs-1163-win` at `bf0bce5e` on Windows 11 Pro 10.0.26300 x64 with WinFSP 2026 Beta5. Static checks, focused tests and the mounted steps used the default rustc 1.100.0; the package was built with Rust 1.95.0. The mounted gate used runner-owned Compose RustFS/PostgreSQL; the live data-layer tests and the mounted smoke used the configured `.env` services. Raw logs stay local under `target/sfs-1163-win/target/sfs-1163-gate/` and `target/sfs-1163-win/target/e2e-runs/sfs1163-win-*`, and are not committed.

Linux/FUSE (SFS-1164): run on 2026-12-03 from a clean detached worktree `target/sfs-1147-linux` at `bf0bce5e` on WSL2 (`Linux 6.6.114.1-microsoft-standard-WSL2 x86_64`, Ubuntu 24.04.5 LTS, `fusermount3 3.14.0` using the SFS-1162 auto-unmount fallback for `< 3.15`, `/usr/bin/gio` present). Static checks, focused tests and the mounted steps used the default rustc 1.97.1; the package was built and packaged with `RUSTUP_TOOLCHAIN=1.95.0`. The mounted gate used runner-owned Compose RustFS/PostgreSQL; the live data-layer tests and the mounted smoke used the configured `.env` services. Accepted gap: WSL2, not bare-metal Linux. Raw logs stay local under `target/sfs-1147-linux-gate/` and `target/sfs-1147-linux/target/e2e-runs/sfs1147-linux-*`, and are not committed.

| Check | Windows/WinFSP | Linux/FUSE | macOS/macFUSE | Evidence |
| --- | --- | --- | --- | --- |
| `cargo audit` (zero vulnerabilities, retained warnings only) | Pass: 0 vulnerabilities in 674 crates; the same 9 warnings as macOS (chrono, chrono-tz, paste, ttf-parser, zbus_names, zvariant, zvariant_derive unmaintained; memmap2 0.5.10 unsound; pin-project-lite 0.2.16 yanked); no ignores. Of these, only chrono, chrono-tz, paste and pin-project-lite are in the Windows normal `studiofs` tree | Pass: 0 vulnerabilities in 674 crates (`cargo-audit 0.23.0`); the same 9 allowed warnings as macOS (7 unmaintained, memmap2 0.5.10 unsound, pin-project-lite 0.2.16 yanked); no ignores | Pass: 0 vulnerabilities; 9 allowed warnings (7 unmaintained, memmap2 0.5 unsound, pin-project-lite 0.2.16 yanked); no ignores | Windows: `target/sfs-1163-win/target/sfs-1163-gate/02-cargo-audit.log`, `cargo-audit.json`; Linux: `target/sfs-1147-linux-gate/cargo-audit.{log,json}`, `cargo-tree-*.log`; macOS: `target/sfs-1147-gate/cargo-audit.{log,json}`, `cargo-tree-*.log` |
| `cargo deny --locked check licenses` (and informational `advisories`) | Pass: licenses ok; `check-license-policy.py`, notices `--self-test` and `--release` pass (674 lock rows, 0 unresolved third-party evidence), `test_package.py` 7 OK; default `advisories` exits 1 on the 7 unmaintained crates (informational). quick-xml 0.41.0 only via build-time `wayland-scanner`, 0.42.0 only via OpenDAL/reqsign/`studiofs-data` | Pass: licenses ok (`cargo-deny 0.20.2`); `check-license-policy.py`, notices `--self-test` and `--release` pass (674 lock rows, 0 unresolved third-party evidence), `test_package.py` 7 OK; default `advisories` exits 1 on the 7 unmaintained crates (informational). quick-xml 0.41.0 only via build-time `wayland-scanner`, 0.42.0 only via OpenDAL/reqsign/`studiofs-data` | Pass: licenses ok; `check-license-policy.py`, notices `--self-test` and `--release` pass (674 lock rows, 0 unresolved, committed inventory lockfile hash matches); default `advisories` exits 1 on the 7 unmaintained crates (informational) | Windows: `03-deny-*.log`, `04-cargo-tree-*.log`, `07a`–`07d-*.log`; Linux: `deny-*.log`, `license-policy.log`, `notices-*.log`, `test-package.log`; macOS: `deny-licenses.log`, `deny-advisories-bans.log`, `license-policy.log`, `notices-*.log` |
| Focused tests (redb ownership, crash recovery, fixtures, postcard) | Pass: no fixture manifest diff since v0.2.5, manifest test 2; meta sfs1140/1141 7, cache 10, redb_ownership 2, CLI sfs1140/janitor 60, vfs compaction/shutdown/fetch/upload 59, data lib 65, sfec_envelope 11, meta baseline/postcard 16, vfs postcard 1, e2e large-history fixture 6; live S3 integration 4 + janitor live 1. Gap: the HTTPS key-rotation fixture skipped (`STUDIOFS_S3_HTTPS_ENDPOINT` not configured on the Windows host); owner: release lead (Valentine Andreev) | Pass: no fixture manifest diff since v0.2.5, manifest test 2; meta sfs1140/1141 7, cache 10, redb_ownership 2, CLI sfs1140/janitor 60, vfs compaction/shutdown/fetch/upload 59, data lib 65, sfec_envelope 11, meta baseline/postcard 16, vfs postcard 1, e2e large-history fixture 6 (239 passed, 0 failed); live S3 integration 3 + janitor live 1. Gap: the HTTPS key-rotation fixture skipped (`STUDIOFS_S3_HTTPS_ENDPOINT` not configured on the WSL2 host); owner: release lead (Valentine Andreev) | Pass: fixture manifest 40/40 SHA-256, no fixture diff since v0.2.5; meta lib 1181, cache lib 292, data lib 161, vfs compaction 17, fetch/upload 41, CLI janitor 59, redb_ownership 2, baseline fixtures 15+2, postcard byte checks 2; live S3 incl. HTTPS key-rotation fixture 4 + janitor live 1 | Windows: `tests/01`–`11-*.log`, `08a`/`08b-live-*.log`; Linux: `target/sfs-1147-linux-gate/tests/01`–`14_*.log`; macOS: `tests/*.log` |
| `e2e_gate.py` step `scenarios` | Pass: 50 total, 42 passed, 8 skipped (6 Linux-only, 2 macOS-only), 0 failed. Live-S3 mounted smoke `basic-multi-client-smoke --infra env` passed 1/1 | Pass: 50 total, 48 passed, 2 skipped (macOS-only: `mounted-macos-mmap-exec`, `mounted-macos-recoverable-trash-two-client`), 0 failed; includes all 6 Linux-only scenarios (`mounted-posix-acl-xattr-rejection` and all 5 `mounted-recoverable-trash-*`). Live-S3 mounted smoke `basic-multi-client-smoke --infra env` passed 1/1 | Pass: 50 total, 44 passed, 6 skipped (Linux-only), 0 failed | Windows: `target/e2e-runs/sfs1163-win-summary.json`, `sfs1163-win-scenarios/report.json`, `sfs1163-win-live-s3/report.json`; Linux: `target/sfs-1147-linux/target/e2e-runs/sfs1147-linux-summary.json`, `sfs1147-linux-scenarios/report.json`, `sfs1147-linux-live-s3/report.json`; macOS: `sfs1147-gate-summary.json`, `gate-scenarios-report.json` |
| `e2e_gate.py` steps `forward` and `crash` | Pass: forward 8/8, crash 9/9; `passed: true`, `complete: true`, `source_dirty: false`. Gate binary `studiofs 0.2.6-dev.21 (bf0bce5e)`, SHA-256 `1a8ab598…0a21` (default rustc 1.100.0; the gate does not pin the toolchain) | Pass: forward 8/8, crash 9/9; `passed: true`, `complete: true`, `source_dirty: false`. Gate binary `studiofs 0.2.6-dev.21 (bf0bce5e)`, SHA-256 `b42881a5…e54b` (default rustc 1.97.1; the gate does not pin the toolchain) | Pass: forward 8/8, crash 9/9; `passed: true`, `complete: true`, `source_dirty: false` | Windows: `sfs1163-win-forward/report.json`, `sfs1163-win-crash/report.json`; Linux: `sfs1147-linux-forward/report.json`, `sfs1147-linux-crash/report.json`; macOS: `gate-forward-report.json`, `gate-crash-report.json` |
| SFS-1142 mixed 0.2.5/0.2.6 matrix | Pass: 4/4 cells vs published v0.2.5 Windows binary (archive SHA-256 `f3053b55…1579`, redb 4.4.0); candidate redb 5.0.0, `candidate_dirty: false` | Pass: 4/4 cells vs published v0.2.5 Linux x86-64 binary (archive SHA-256 `1bbb6027…a91e`, redb 4.4.0); candidate redb 5.0.0, `candidate_dirty: false` | Pass: 4/4 cells vs published v0.2.5 binary (redb 4.4.0); candidate redb 5.0.0, not dirty | Windows: `sfs1163-win-mixed/.../forward-compat-matrix.json`, `mounted/mixed-matrix.log`; Linux: `sfs1147-linux-mixed/.../forward-compat-matrix.json`, `target/sfs-1147-linux-gate/mixed-matrix.log`; macOS: `mixed-matrix.log`, `mixed-matrix-forward-compat-matrix.json` |
| Packaged release archive (`tools/release/package.py`, `BUILD-INFO.json`) | Pass: `studiofs-0.2.6-x86_64-pc-windows.zip`, SHA-256 `77d4c60c…60c3`, matches its `.sha256` sidecar. `BUILD-INFO.json`: commit `bf0bce5e`, target `x86_64-pc-windows-msvc`, rustc 1.95.0 (`RUSTUP_TOOLCHAIN=1.95.0` for build and packager), binary SHA-256 `9848c4a1…a225` matches the extracted exe, lockfile hash matches. Linkage: x64, `winfsp-x64.dll` delay-loaded, MSVC CRT only | Pass: `studiofs-0.2.6-x86_64-linux-gnu.tar.gz`, SHA-256 `510300a7…3820`, matches its `.sha256` sidecar. `BUILD-INFO.json`: commit `bf0bce5e`, target `x86_64-unknown-linux-gnu`, rustc 1.95.0 (`RUSTUP_TOOLCHAIN=1.95.0` for build and packager), binary SHA-256 `0b269e2c…7cef` matches extracted `studiofs` (`studiofs 0.2.6-dev.21 (bf0bce5e)`), lockfile hash matches. Linkage: X86-64 ELF, `libfuse3.so.3` needed, GTK/AppIndicator/libxdo absent | Pass with accepted gap (compiler provenance): the unsigned local archive checksum verified and MFMount was absent. Binary SHA-256 `b562b74d…6137`. The build used `cargo +1.95.0`; the local packager recorded the default rustc 1.100.1 from `rustc -Vv`. Accepted by release lead on 2026-12-03 (published archives are built on Rust 1.95.0 by `.github/workflows/release.yml`) | Windows: `target/release-assets/`, `09a`–`09f-*` logs, `package-extract/`; Linux: `target/sfs-1147-linux/target/release-assets/`, `target/sfs-1147-linux-gate/packaging/`; macOS: `packaging.log`, `package/` |

Windows `studiofs umount` after the heavy SFS-1144 mounted bench (1000 small, 80 medium and one 3.9 GiB file, three trials per version, binaries `9848c4a1…a225` for 0.2.6 and `3209db39…b74c` for v0.2.5): clean stop in 2.6–3.1 s for 0.2.6 and 2.7–4.7 s for 0.2.5, VFS shutdown 2.1–3.4 s, host drop at most 7 ms, no force-kill, all destroys exited 0. The 15 s exit timeout that SFS-1151 exceeded was not reached; about 2 s of every stop is the local dirty drain. 0.2.6 throughput matched or beat 0.2.5 except large hot read (about 6% lower) and first and pseudo-random read (4–5% lower), from three-trial medians on one host. The run used an untracked wrapper that loads `.env` and times the stop (`target/sfs-1163-gate/bench_wrap.py`); reports are under `target/sfs-1144/upgrade/sfs1163-win-bench/`.

Accepted gaps (approved by the release lead on 2026-12-03): Linux ran on WSL2 (`6.6.114.1-microsoft-standard-WSL2`, Ubuntu 24.04.5 LTS) rather than bare-metal Linux; the HTTPS key-rotation fixture was not exercised on Windows or WSL2 (`STUDIOFS_S3_HTTPS_ENDPOINT` is unset on those hosts, and the shared `studiofs-data` path passed on `bf0bce5e` on macOS); macOS local packaging recorded default `rustc 1.100.1` instead of `1.95.0` (published archives are built on Rust 1.95.0 by `.github/workflows/release.yml`); and macOS mounted smoke on the configured live S3 test service was not run (macOS passed the live data-layer S3 tests and the Compose mounted gate). The local macOS archive is unsigned and unnotarized, consistent with the release workflow, and excludes the FSKit backend. Release decision: **go for 0.2.6 on candidate `bf0bce5e`** (completed checks across macOS/macFUSE, Windows/WinFSP and Linux/FUSE are sufficient; no `GATE-RESULT: TODO` markers remain).

## Idempotence and Recovery

The documentation edits are plain text and can be reapplied. The gate writes only under `target/`; rerun one failed step with `python3 tools/release/e2e_gate.py --skip-build --step <step> --run-id-prefix <new-prefix>`. Do not reuse a run directory, and keep failed sandboxes for diagnosis.

## Artifacts and Notes

Version check performed for this plan (read-only):

    git show v0.2.5:Cargo.lock | awk '...'   # old versions
    awk '...' Cargo.lock                      # new versions
    redb 4.4.0 -> 5.0.0 (+ 4.4.0 dev-only), opendal 0.55.0 -> 0.59.5, reqwest 0.12.28/0.13.2 -> 0.13.5,
    lru 0.16.3 -> 0.19.2 (+ 0.18.5 dev-only), postcard 1.1.3 -> 1.2.0, heapless 0.7.17 -> removed,
    winfsp 0.12.4 -> 0.13.2, sysinfo 0.37.2 -> 0.40.5, tokio 1.54.1 -> 1.54.1

## Interfaces and Dependencies

The operator commands cited in the release notes exist in the CLI source: `studiofs compatibility <name>` (`crates/studiofs/src/cli/compatibility.rs`, `CompatibilityArgs`; it opens `<name>.db` in the volume's default metadata directory under the client root, read-only, and takes no `--cache-dir`) and `studiofs upgrade <name> --dry-run [--cache-dir <dir>]` (`crates/studiofs/src/cli/upgrade.rs`, `UpgradeArgs`; refuses with `Unmount this volume before running upgrade.` while mounted). The busy-cache error text is defined in `crates/studiofs-meta/src/engine.rs` and `crates/studiofs-cache/src/payload_index.rs`.
