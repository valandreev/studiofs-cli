# StudioFS self-update archive dependencies

The release workflow produces ZIP on Windows and gzip-compressed tar on Unix.
The existing flate2 decoder handles compression but cannot identify archive
members. The CLI uses zip 8.6.0 (MIT, only deflate-flate2 enabled) and tar
0.4.47 (MIT OR Apache-2.0, default features disabled) to read selected members
in process without invoking an external extractor or unpacking paths to disk.
Their new transitive dependencies are typed-path 0.12.4 (MIT OR Apache-2.0)
and filetime 0.2.30 (MIT/Apache-2.0). semver, rustls, webpki-roots, reqwest,
sha2 and flate2 already appear in the locked graph.

Each new archive contains license evidence. Retain the packaged notices and
license texts in the generated distribution notices. Existing policy permits
these terms and no exception is required. The generator reported 680 third-party
packages and zero unresolved entries.

Regenerate from the repository root on Linux or WSL with Rust 1.95.0.

    cargo metadata --locked --all-features --format-version 1 > target/wsl-metadata.json
    python3 docs/legal/generate-rust-dependency-inventory.py --metadata target/wsl-metadata.json
    cargo deny --locked check licenses
    python3 docs/legal/check-license-policy.py
    python3 docs/legal/generate-third-party-notices.py --output-dir target/license-compliance
