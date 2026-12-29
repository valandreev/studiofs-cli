# Native qualification and short handoffs

## Pre-sprint checklist

- Assign one implementation owner per coherent batch. Agree on acceptance criteria, base, affected invariants and test budget. Start fresh threads at implementation, independent review and native qualification boundaries. Transfer the manifest below.
- Use normal speed. Use low effort for mechanical tasks, medium for routine work and high or xhigh when evidence warrants it. Read the relevant contract, changed hunks, focused test results and at most 24 diagnostic lines at a time. Expand around a specific unresolved question.
- Request one independent Gemini Medium full-access review of the integrated commit at a meaningful boundary. Require evidence for findings and a verdict. Review changed concerns by delta. Renew independent safety review for changed integrity, replication or crash behavior. A missing reviewer or unresolved finding stays open.
- Notify on start, material checkpoint, failure and completion. Let a process supervisor signal exit. No model polling or unchanged updates while jobs sleep.
- Measure raw tokens once per provider run ID. Record input, output and cache separately, flag cache already included in input and never weight Fast at 2x. If unavailable, mark unavailable and compare proxy counts of items, runs and unchanged status turns to the previous comparable gate. Target at least 50% fewer unchanged turns, at most 60 native gate items and zero fixture-induced full reruns. Preserve 100% of required tests and review even when a budget is exceeded.

## Handoff template

Use ten lines or fewer and stay within 500 words. Keep approved exceptions with their scope and decision reference across retries. No exception changes a failed result into a pass.

```text
Phase, owner, platform
Base / head / tree
Changed paths
Acceptance criteria and outstanding concerns
Commands and red / green counts
Evidence directory, summary SHA-256 and gate counts
Expected skips, prior failures and approved exceptions
Review link, verdict and required follow-up
Provider run IDs and raw input / output / cache or proxy counts
Next action and prerequisites
```

## Prepare an isolated host

Use Python 3.11+ and a clean, isolated linked worktree. For heavy builds place the worktree itself on the intended volume, preferably /Volumes/Storage on Mac or E: on Windows. Keep the ordinary target directory inside that checkout. Use a new --logs directory beneath target, including for preflight. Do not symlink target or logs to external storage. On Linux select a short, unused local --tmp path. Verify the intended volume is mounted before creating paths. Do not fall back to system storage. Confirm the temporary allocation is capped at 400 GB and leave at least 200 GB free on flashnas if applicable. The tool checks a 200 GB free-space floor at checkpoints. It cannot enforce a quota or verify remote reserves.

Select the Linux CI and release Rust pin 1.95.0 with Clippy and rustfmt. Use native Cargo defaults with no target override outside the repository target. Check local tags for [the required forward releases](persisted-format-compatibility.md#forward-verification-for-03-patches), matching public archives and checksums. No extra historical migration. The existing gate builds the synthetic successor and runs crash controls.

Use a local Docker context with Compose v2 and no inherited Compose overrides. Reserve a fresh 12–24 character lowercase alphanumeric identifier and an unused absolute temp path under an existing owned directory. Leave the worktree free of .backend, .env and .env.bak. The backend helper resets data. The wrapper claims a fresh directory and uses only project sfsqa-IDENTIFIER for setup. It never retries over a leftover fixture. Reserve loopback ports 15432, 16379, 16380, 19000 and 19443 plus 101 E2E ports starting at --port (default 29000). Check exclusions, local proxy bypass and exclusive use. A bind probe cannot reserve ports across stages.

Live checks remain mandatory before --qualified. Confirm disposable PostgreSQL storage can grow through the ignored suite without a 256 MiB quota. Qualify case-sensitive RustFS volumes on the Docker VM on macOS, including the tier fixture. Follow the [tier reproduction](exec-plans/sfs-1246-1247-provider.md#reproduction-and-results) with source1242 and the day-zero AND rule for vol/objects/, tier=move and positive size, with 128K bucket minimum. Supply only disposable STUDIOFS_TEST_TIER_ADDRESS (127.0.0.1 and port), STUDIOFS_TEST_TIER_ACCESS and STUDIOFS_TEST_TIER_SECRET in the process environment. The wrapper does not provision or inspect tier policy.

- Linux needs accessible /dev/fuse, system libfuse3, pkg-config and fusermount3. The diagnostics [socket selector](../crates/studiofs/src/diagnostics/discovery_transport.rs) shortens long mount endpoints under TMPDIR/studiofs-diagnostics-UID. Preflight budgets 100 encoded bytes for the entire fallback including a ten-digit PID. The run creates that private subdirectory for tests that bind directly. The paired and final gates inherit TMPDIR and keep artifacts under the requested logs directory.
- macOS needs approved macFUSE, an empty absolute STUDIOFS_E2E_MOUNT_ROOT in the process environment and a running local engine.
- Both Unix hosts need an executable absolute STUDIOFS_V033_BIN for the ignored IPC test alone. Independently verify the official v0.3.3 host archive checksum and pass the SHA-256 of its extracted executable to --ipc-sha256. A digest match alone cannot prove origin.
- Windows needs a running WinFsp.Launcher, fio.exe and a free STUDIOFS_WINFSP_TEST_MOUNT_POINT such as Z:. Omit --ipc-sha256. The ignored stage enables STUDIOFS_RUN_PLATFORM_BRIDGE_MOUNT_TESTS. Keep workload and throughput defaults.

## Run and recover

From the worktree root, inspect the plan first. Replace the example identity and paths. On Windows use py -3 and equivalent PowerShell arguments. Preflight stops at the first blocker. It creates no containers, directories or reports and reports live readiness as unknown.

For the Unix example, first verify the official v0.3.3 archive for this host against the independently obtained release checksum. Extract it into an owned directory and replace the example IPC_DIR below with the directory containing both studiofs and BUILD-INFO.json. The manifest supplies the expected executable digest. Never derive the expected value by hashing an unverified binary.

```sh
python3 -B tools/release/qa.py plan
IPC_DIR=/absolute/path/to/verified-v0.3.3
export STUDIOFS_V033_BIN="$IPC_DIR/studiofs"
IPC_SHA256=$(python3 -B -c '
import json, sys
with open(sys.argv[1], encoding="utf-8") as f:
    info = json.load(f)
if info["version"] != "0.3.3":
    sys.exit("Expected v0.3.3")
print(info["binary_sha256"])
' "$IPC_DIR/BUILD-INFO.json") || exit 1
# Linux example only if /tmp is an explicitly qualified local volume.
# On macOS select an unused path such as /Volumes/Storage/qa1234567890.
set -- --logs target/q1 --fixture qa1234567890 --tmp /tmp/qa1234567890 --ipc-sha256 "$IPC_SHA256"
python3 -B tools/release/qa.py preflight "$@"
# Only on the scheduled, operator-qualified host
python3 -B tools/release/qa.py run "$@" --qualified
python3 -B tools/release/qa.py status --logs target/q1
# Only after diagnosing an interruption or failure and rechecking isolation
python3 -B tools/release/qa.py resume "$@" --qualified
```

Run executes cargo build --release, the format check, Clippy with -W missing-docs (warnings expected), a separate strict Clippy pass with -D warnings, cargo check --workspace, ordinary all-target tests, isolated backend setup, serial ignored suite, four paired repeats and the [full mounted gate](tests.md#mounted-release-gate). Keep the private logs local. Only share sanitized counts and hashes. The wrapper prints JSON events and atomically replaces summary.json. Exit 0 means the requested operation completed, 1 a stage failed and 2 a blocker. Status reads recorded attempts only. It never requalifies a run.

Resume uses the same arguments, machine, checkout, toolchain, environment and owned fixture. It rechecks the receipt checksum, stage order, evidence and source.

The gate saves each verified intermediate pair to `<prefix>-progress.json` before cleanup. The newest pair has `cleaned: false` at capture. The next checkpoint or final summary records successful deletion. If cleanup stops, inspect retained runs for live mounts and preserve diagnostics before resolving leftovers. Resume checks that both recorded directories are gone before counting the pair toward four. It never deletes them.

An actual pair failure restarts the sequence of four. Invalid or unfinished checkpoints block resume. On macOS only empty client and volume directories may remain under the original mount root. Active mounts, links and files block reuse. A single remaining pair runs without cleanup as the gate requires. The final gate always runs in full unless already verified. Preserve attempts, failed sandboxes and exceptions. Hashes detect accidental changes within a trusted directory. They are not signatures.

After an abrupt kill, uncertain active child, failed setup, changed inputs or invalid receipt, inspect retained evidence and mounts. Use a fresh isolated run when ownership or completion is uncertain. Never force an unlock, prune Docker or edit receipts. After evidence collection the operator can stop only the owned project with COMPOSE_PROJECT_NAME set to its recorded name and python3 tools/local-backend.py down. Keep the fixture alive until resume is no longer needed.

Before 0.3.6, use the next planned qualification on each native host to check preflight, actual mount and tier semantics, free space and default throughput. Compare all recorded counts, platform skips, both official backend matrices and synthetic results against the retained gate summaries. Reconcile discrepancies before accepting the run.
