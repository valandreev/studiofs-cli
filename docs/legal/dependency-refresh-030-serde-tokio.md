# StudioFS 0.3.0 Serde and Tokio dependency refresh

Review date: 2026-12-15.

Only `Cargo.lock` changed among the Cargo inputs. The published manifests
declare the following minimum Rust versions.

| Crate | Previous | Resolved | Workspace edge | Rust |
| --- | --- | --- | --- | --- |
| `serde` | 1.0.229 | 1.0.230 | Direct normal | 1.71 |
| `serde_core` | 1.0.229 | 1.0.230 | Transitive | 1.71 |
| `serde_derive` | 1.0.229 | 1.0.230 | Transitive | 1.71 |
| `tokio` | 1.54.1 | 1.54.2 | Direct dev/normal | 1.85 |

The SPDX terms remain `MIT OR Apache-2.0` for all three Serde crates and
`MIT` for Tokio. Comparing the previous and resolved crate archives confirmed
identical SHA-256 hashes for Serde’s `LICENSE-APACHE` and `LICENSE-MIT` and
Tokio’s `LICENSE`. Notice evidence is unchanged. The
[reviewed inventory](rust-dependency-inventory.json) records the new archive
checksums.

After #1195, only `studiofs-e2e` depends directly on `fs2`, which is outside all selected product targets.
