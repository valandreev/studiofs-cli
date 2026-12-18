#!/bin/bash
# Only in a disposable Ubuntu build container with both release artifacts.
set -euo pipefail
export PATH="/toolchain/bin:$PATH"
export CARGO_TARGET_DIR=/tmp/transition-build CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
export TRANSITION_ABI=$1 TRANSITION_VERSION=$2 TRANSITION_ASSETS=/assets
export TRANSITION_ORIGINAL=/tmp/original TRANSITION_CANDIDATE=/tmp/manual
export GIT_CONFIG_COUNT=1 GIT_CONFIG_KEY_0=safe.directory GIT_CONFIG_VALUE_0=/src
export GIT_CONFIG_COUNT=2 GIT_CONFIG_KEY_1=safe.directory GIT_CONFIG_VALUE_1=/src/.git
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
PYTHONPATH=/src/tools/release python3 - "$3" <<'PY'
import json, os, platform, sys
from pathlib import Path
import linux_runtime as runtime

variant = json.loads(Path(runtime.__file__).with_name("linux-packages.json").read_text())[os.environ["TRANSITION_ABI"]]
version = os.environ["TRANSITION_VERSION"]
installed = Path(os.environ["TRANSITION_CANDIDATE"])
stage = installed.with_suffix(".new")
data = runtime.extract(Path("/assets"), platform.machine(), variant, version, sys.argv[1])
stage.write_bytes(data)
stage.chmod(0o755)
runtime.require(runtime.run(stage, "--version") == "studiofs " + version, "bad staged version")
runtime.run(stage, "--help")
stage.replace(installed)
runtime.require(installed.read_bytes() == data, "wrong installed hash")
runtime.run("sha256sum", installed)
runtime.require(runtime.run(installed, "--version") == "studiofs " + version, "bad installed version")
PY
exercise_transition() {
    cargo test --locked -p studiofs --bin studiofs linux_release_transition -- --ignored --nocapture | tee /tmp/result
    grep -F 'test result: ok. 1 passed' /tmp/result
}
tests=crates/studiofs/src/cli/upgrade/tests.rs
cat >> "$tests" <<'RS'
fn transition_target(_: &Path) -> Result<String> {
    Ok(package::target("linux", std::env::consts::ARCH)?.to_owned())
}
RS
cat /src/tools/release/linux_transition.rs >> "$tests"
exercise_transition
cd /tmp/current
export TRANSITION_ORIGINAL=$TRANSITION_CANDIDATE
exercise_transition
