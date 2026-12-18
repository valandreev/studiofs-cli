# Linux package and installer contract

Use [linux-packages.json](linux-packages.json) for both the installer fixtures
and release verification. Each entry describes one build baseline. The package
root is `studiofs-{version}-{arch}-linux-gnu{suffix}`, where `arch` is
`x86_64` or `aarch64`. Add `.tar.gz` and `.tar.gz.sha256` for the two assets.
The target in BUILD-INFO remains `{arch}-unknown-linux-gnu` for both.
The complete `linux` object must match the selected entry.

1. For a working installation, select the ABI from the ELF NEEDED entry of
   that executable, even when both libraries are present. For a fresh install
   use the distribution's stock ABI (3 for Rocky 9.4+ and Ubuntu 24.04, 4 for
   Ubuntu 26.04). Fail if the selected variant is missing. Never alias libraries.
2. Verify the exact filename and SHA-256 from the official release sidecar.
   Read only regular, unique `{root}/BUILD-INFO.json` and `{root}/studiofs`
   entries. Verify the version, target, Linux object and binary SHA-256.
3. Check the ELF machine, libfuse3 SONAME, GLIBC and FUSE version requirements.
   See [linux_runtime.py](linux_runtime.py) for a verifier and
   [test_linux_runtime.py](test_linux_runtime.py) for negative fixtures.
   A matching SONAME alone is insufficient. Run the staged executable with
   `LD_BIND_NOW=1` and verify its exact `--version` before atomic replacement.
   Preserve the working executable on every failure.
4. On Ubuntu 26.04 start the installer test from a fresh copy of the source-built
   tagged binary, separate from the tagged updater and manual test copies in
   [linux_transition.sh](linux_transition.sh). Check the installed hash and
   version after install and rerun. Repeat with the wrong ABI, insufficient
   symbol versions, wrong machine, missing library and corrupted archive.
   Check the original hash and launch after each rejection.

The release workflow records startup and upgrade logs separately. For mounted
acceptance, use the extracted binary and record the same SHA-256 with a native
runner from the same commit. Run the registered `basic-multi-client-smoke`
scenario with `--studiofs-bin`, `--infra compose` and `--retain always`.
Compare ABI 3 on Ubuntu 24.04 with a native 24.04 build under the same load.
Record elapsed time, peak RSS and the mount's `hard_worker_limit` diagnostic.
Repeat with `STUDIOFS_LINUX_FUSE_WORKER_THREADS=7`. Expect rejection on the
shared ABI 3 package and a hard limit of seven on the capable builds.
