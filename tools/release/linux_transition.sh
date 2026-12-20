#!/bin/bash
# Only in a disposable Ubuntu build container with both release artifacts.
set -euo pipefail
export PATH="/toolchain/bin:$PATH"
export CARGO_TARGET_DIR=/tmp/transition-build CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export TRANSITION_ABI=$1 TRANSITION_VERSION=$2 TRANSITION_ASSETS=/assets
export TRANSITION_ORIGINAL=/tmp/original TRANSITION_CANDIDATE=/tmp/manual
# Git before 2.46 (Ubuntu 24.04 ships 2.43) ignores safe.directory from
# GIT_CONFIG_* variables, so write it to the container's global config.
git config --global --add safe.directory /src
git config --global --add safe.directory /src/.git
git clone --quiet --shared --branch v0.3.0 /src /tmp/tag
git clone --quiet --shared /src /tmp/current
git -C /tmp/current checkout --quiet "$3"
cd /tmp/tag
test "$(git rev-parse HEAD)" = 8e3519ba37f77c5f1f14ded9413e674c16f75e3a
cargo build --locked -p studiofs --bin studiofs
cp "$CARGO_TARGET_DIR/debug/studiofs" "$TRANSITION_ORIGINAL"
sha256sum "$TRANSITION_ORIGINAL"
readelf -d "$TRANSITION_ORIGINAL" | grep NEEDED
readelf -V "$TRANSITION_ORIGINAL" | grep 'Name:'
"$TRANSITION_ORIGINAL" --version
if [[ "$TRANSITION_ABI" == 4 ]]; then
    if ldconfig -p | grep 'libfuse3.so.3 '; then exit 1; fi
fi
# Manual installation starts from a separate copy, never the old updater's output.
cp "$TRANSITION_ORIGINAL" "$TRANSITION_CANDIDATE"
export TRANSITION_NEGATIVE=/tmp/wrong-abi
python3 /src/tools/release/linux_transition.py "$3"
exercise_transition() {
    cat /src/tools/release/linux_transition.rs >> "$tests"
    cargo test --locked -p studiofs --bin studiofs linux_release_transition -- --ignored --nocapture | tee /tmp/result
    grep -F 'test result: ok. 1 passed' /tmp/result
}
tests=crates/studiofs/src/cli/upgrade/tests.rs
cat >> "$tests" <<'RS'
fn transition_target(_: &Path) -> Result<String> {
    Ok(package::target("linux", std::env::consts::ARCH)?.to_owned())
}
RS
exercise_transition
cd /tmp/current
cat >> "$tests" <<'RS'
fn transition_target(exe: &Path) -> Result<String> {
    package::native_target(exe)
}
RS
export TRANSITION_ORIGINAL=$TRANSITION_CANDIDATE
exercise_transition
