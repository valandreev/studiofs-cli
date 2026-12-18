#!/bin/bash
set -euo pipefail
export PATH="/toolchain/bin:$PATH"
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0=/src
target=$1
export CARGO_TARGET_DIR=/tmp/studiofs-build
cargo test --locked --target "$target" -p studiofs-linux-fuse --lib worker_limit | tee /tmp/worker-test
grep -F "linked_worker_limit_matches_build_headers_and_explicit_override ... ok" /tmp/worker-test
cargo build -p studiofs --release --locked --target "$target"
mkdir -p "target/$target/release"
cp "$CARGO_TARGET_DIR/$target/release/studiofs" "target/$target/release/"
