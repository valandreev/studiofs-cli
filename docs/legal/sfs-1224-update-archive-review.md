# StudioFS self-update archive dependencies

The release workflow produces ZIP on Windows and gzip-compressed tar on Unix.
The existing flate2 decoder handles compression but cannot identify archive
members. The CLI uses zip 9.9.0 (MIT, only deflate-flate2 enabled) and tar
0.4.47 (MIT OR Apache-2.0, default features disabled) to read selected members
in process without invoking an external extractor or unpacking paths to disk.
Their new transitive dependencies are typed-path 0.13.0 (MIT OR Apache-2.0),
constant_time_eq 0.6.2 (CC0-1.0 OR MIT-0 OR Apache-2.0) and filetime 0.2.30
(MIT/Apache-2.0). semver, rustls, webpki-roots, reqwest,
sha2, flate2 and same-file already appear in the locked graph. The updater
uses same-file to confirm the locked executable still names the installation.
The minimum zip version is 9.0.5 to cover the eight advisories affecting 8.6.0.

Each new archive contains license evidence. Retain the packaged notices and
license texts in the generated distribution notices. Existing policy permits
these terms and no exception is required. The generator reported 681 third-party
packages and zero unresolved entries.

Regenerate from the repository root on Linux or WSL with Rust 1.95.0.

    mkdir -p target/sfs-849
    cargo metadata --locked --all-features --format-version 1 > target/sfs-849/linux.json
    python3 docs/legal/generate-rust-dependency-inventory.py --metadata target/sfs-849/linux.json --output docs/legal/rust-dependency-inventory.json
    cargo deny --locked check licenses
    python3 docs/legal/check-license-policy.py
    python3 docs/legal/generate-third-party-notices.py --output-dir target/license-compliance
