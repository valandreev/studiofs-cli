# SFS-1157 RustCrypto dependency review for 0.3.0

## Resolution and compatibility

The direct versions changed together from chacha20poly1305 0.10.1, hkdf
0.12.4, sha2 0.10.9 and hmac 0.12.1 to 0.11.0, 0.13.0, 0.11.3 and
0.13.0 respectively. The sha2 0.11.3 changelog identifies 0.11.2 as
yanked. All five consumers share the workspace sha2 requirement. The graph
already contained hmac 0.13.0. Cargo resolved a single version of each
direct library. The older digest 0.10.7 and crypto-common 0.1.7 remain
through crc-fast alongside digest 0.11.3 and crypto-common 0.2.2.

The AEAD defaults provide allocation and OS randomness. Explicit zeroize
enables key erasure in chacha20poly1305 and chacha20. The single OS fill
still targets the zeroizing buffer. Detached tags remain after each frame.
The [compatibility vectors](../../.agent/execplans/sfs-1157.md) cover
historical SFEC bytes, volume key derivation, SigV4 and persisted digests.
No new format, key rotation or data rewrite is required.

## License and audit evidence

The [reviewed inventory](rust-dependency-inventory.json) covers 680 lock
entries, including 668 verified registry archives. The eight new package
identities are aead 0.6.1, chacha20poly1305 0.11.0, cipher 0.5.2, hkdf
0.13.0, inout 0.2.6, poly1305 0.9.1, sha2 0.11.3 and universal-hash 0.6.1.
Each offers MIT or Apache-2.0 and includes both license texts. Apply the
existing [MIT choice](rust-dependency-audit.md#distribution-profiles).
Retained registry identities have unchanged checksums, expressions and
license evidence. The LF-normalized lockfile SHA-256 is
`dc90fd792026972e54929c50071c7a5b239e791d58611f4c3915fde54df7516c`.

On 2026-12-15, `cargo audit` reported the same eight allowed warnings on
the prior and candidate lockfiles (five unmaintained, one unsound and
two yanked). None concern these eight identities. Both notice modes
reported zero unresolved third-party evidence. The policy probes passed
and cargo-deny 0.20.2 retained the two WinFsp SPDX deprecation warnings.

Reproduce from the repository root on Linux with Rust 1.95.0.

```sh
mkdir -p target/sfs-849
cargo metadata --locked --all-features --format-version 1 > target/sfs-849/linux.json
python3 docs/legal/generate-rust-dependency-inventory.py --self-test
python3 docs/legal/generate-rust-dependency-inventory.py --metadata target/sfs-849/linux.json --output docs/legal/rust-dependency-inventory.json
python3 docs/legal/generate-third-party-notices.py --self-test
python3 docs/legal/check-license-policy.py
python3 docs/legal/generate-third-party-notices.py --output-dir target/license-compliance
cargo deny --locked check licenses
python3 docs/legal/generate-third-party-notices.py --release --output-dir target/license-compliance
```
