# SFS-1155 timestamp dependency review for 0.3.0

Reviewed 2026-12-15 against the lockfile rebased onto 3679ed582. StudioFS now uses
Jiff 0.2.46 directly in the CLI, metadata, VFS and E2E crates. This version
was already locked. The PostgreSQL driver supports this line with
`with-jiff-0_2`. Metadata pins jiff-tzdb 0.1.4 (previously 0.1.5 transitively)
to retain IANA 2025b snapshot rules while 0.2.x clients share policy slots.
Both direct dependencies declare Rust 1.70 and support the workspace's 1.95.

## Source and licensing

The crates.io archives for [Jiff](https://github.com/BurntSushi/jiff) and
jiff-tzdb declare `Unlicense OR MIT`. The [reviewed inventory](rust-dependency-inventory.json)
verifies each archive checksum against Cargo.lock and records the packaged
COPYING, LICENSE-MIT and UNLICENSE texts. The pinned jiff-tzdb archive SHA-256
is `c1283705eb0a21404d2bfd6eef2a7593d240bc42a0bdb39db0ad6fa2ec026524`.
The existing notice process covers both. No new license exception is needed.

The lockfile drops chrono 0.4.45, chrono-tz 0.10.4, android_system_properties
0.1.5, iana-time-zone 0.1.65, iana-time-zone-haiku 0.1.2, phf 0.12.1 and
phf_shared 0.12.1. No transitive chrono path remains. The regenerated inventory
also reflects the workspace version change from its previous 0.2.7 baseline.

## Verification

Generated the inventory on Linux from locked all-feature metadata following
[license compliance](license-compliance.md). Both generator self-tests, the
policy probes, cargo-deny license checks and notice generation passed. The
review bundle covers 674 third-party packages with zero unresolved evidence
entries. Cargo-deny still warns about deprecated WinFsp SPDX identifiers.
Cargo audit returned success with eleven allowed warnings on other packages.
No RustSec ignores were added. Distribution still requires the release checks
in the compliance guide.
