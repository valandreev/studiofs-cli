#!/usr/bin/env bash
# SFS-1033 reproducible PostgreSQL baseline gate runner (macOS / Linux + Docker).
#
# Starts a disposable postgres:18-alpine container, exports STUDIOFS_TEST_PG_DSN
# to child cargo test processes only (never printed), runs the explicit list of
# PostgreSQL baseline test groups and representative benchmarks, writes logs and
# summary.md under target/pg-baseline/<timestamp>/, and tears down the container.

# Keep the test DSN out of logs even when invoked with bash -x.
{ set +x; } 2>/dev/null
set -euo pipefail

PG_IMAGE="postgres:18-alpine"
REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
TIMESTAMP="$(date -u +%Y%m%dT%H%M%SZ)"
OUT_DIR="${REPO_ROOT}/target/pg-baseline/${TIMESTAMP}"
CONTAINER_NAME="studiofs-pg-baseline-${TIMESTAMP}-$$"
CONTAINER_ID=""

mkdir -p "${OUT_DIR}"

cleanup() {
    if [[ -n "${CONTAINER_ID}" ]]; then
        docker rm --force --volumes "${CONTAINER_ID}" >/dev/null 2>&1 || true
    fi
}
trap cleanup EXIT

if ! command -v docker >/dev/null 2>&1; then
    echo "ERROR: docker is not on PATH." >&2
    exit 1
fi
if ! docker info >/dev/null 2>&1; then
    echo "ERROR: Docker daemon is not reachable (on macOS, start OrbStack or Docker Desktop)." >&2
    exit 1
fi
if ! command -v cargo >/dev/null 2>&1; then
    echo "ERROR: cargo is not on PATH." >&2
    exit 1
fi

echo "Starting disposable PostgreSQL container (${PG_IMAGE})..."
CONTAINER_ID="$(docker run --detach \
    --name "${CONTAINER_NAME}" \
    --publish 127.0.0.1::5432 \
    --env POSTGRES_HOST_AUTH_METHOD=trust \
    --env POSTGRES_USER=postgres \
    --env POSTGRES_DB=postgres \
    "${PG_IMAGE}")"

echo "Waiting for PostgreSQL readiness..."
READY=0
for _ in $(seq 1 60); do
    if docker exec "${CONTAINER_ID}" pg_isready -h 127.0.0.1 -U postgres -d postgres >/dev/null 2>&1; then
        READY=1
        break
    fi
    sleep 1
done
if [[ "${READY}" -ne 1 ]]; then
    echo "ERROR: PostgreSQL container did not become ready within 60s." >&2
    docker logs "${CONTAINER_ID}" > "${OUT_DIR}/postgres-container.log" 2>&1 || true
    exit 1
fi

PG_PORT="$(docker port "${CONTAINER_ID}" 5432/tcp | awk -F: 'NR == 1 { print $NF }')"
if [[ ! "${PG_PORT}" =~ ^[0-9]+$ ]]; then
    echo "ERROR: PostgreSQL container did not publish a valid host port." >&2
    exit 1
fi

# Never echo or log this variable.
PG_DSN="host=127.0.0.1 port=${PG_PORT} user=postgres dbname=postgres sslmode=disable"

SUMMARY_FILE="${OUT_DIR}/summary.md"
GIT_COMMIT="$(git -C "${REPO_ROOT}" rev-parse --short HEAD 2>/dev/null || echo unknown)"
GIT_BRANCH="$(git -C "${REPO_ROOT}" rev-parse --abbrev-ref HEAD 2>/dev/null || echo unknown)"
HOST_OS="$(uname -srm)"

cat > "${SUMMARY_FILE}" <<EOF
# PostgreSQL Baseline Gate Summary

- **Timestamp (UTC):** ${TIMESTAMP}
- **Host OS:** ${HOST_OS}
- **Git branch / commit:** \`${GIT_BRANCH}\` / \`${GIT_COMMIT}\`
- **PostgreSQL image:** \`${PG_IMAGE}\`
- **Build profiles:** test profile for functional checks, release for benchmarks
- **Artifacts directory:** \`target/pg-baseline/${TIMESTAMP}/\`

## Test Results

| Step | Category | Package / Target | Filter | Status | Passed | Duration (s) | Log |
| --- | --- | --- | --- | --- | ---: | ---: | --- |
EOF

TOTAL_PASSED=0
FAILED_STEPS=0
BENCH_MISSING_JSON='{"error": "not captured"}'
BENCH_PUBLISH_JSON=""
BENCH_SFS720_JSON=""

run_step() {
    local step_id="$1"
    local category="$2"
    local pkg="$3"
    local target_flag="$4"
    local target_arg="$5"
    local filter="$6"
    local exact_flag="$7"
    local extra_env="${8:-}"

    local log_file="${OUT_DIR}/${step_id}.log"
    local -a cargo_base=(cargo test --manifest-path "${REPO_ROOT}/Cargo.toml" -p "${pkg}")
    if [[ "${step_id}" == bench_* ]]; then
        cargo_base+=(--release)
    fi
    if [[ -n "${target_flag}" ]]; then
        cargo_base+=("${target_flag}")
        if [[ -n "${target_arg}" ]]; then
            cargo_base+=("${target_arg}")
        fi
    fi

    local -a list_cmd=("${cargo_base[@]}" "${filter}" -- --ignored --list)
    local -a run_cmd=("${cargo_base[@]}" "${filter}" -- --ignored --test-threads=1 --nocapture)
    if [[ "${exact_flag}" == "true" ]]; then
        list_cmd+=(--exact)
        run_cmd+=(--exact)
    fi

    local start_ts
    start_ts="$(date +%s)"

    echo "==> [${step_id}] ${category}: ${filter}"

    local list_out=""
    if ! list_out="$(STUDIOFS_TEST_PG_DSN="${PG_DSN}" "${list_cmd[@]}" 2>&1)"; then
        printf '%s\n' "${list_out}" > "${log_file}"
        local end_ts elapsed
        end_ts="$(date +%s)"
        elapsed="$((end_ts - start_ts))"
        echo "    FAIL (preflight --list failed)"
        echo "| \`${step_id}\` | ${category} | \`${pkg}\` | \`${filter}\` | FAIL (list) | 0 | ${elapsed} | \`${step_id}.log\` |" >> "${SUMMARY_FILE}"
        FAILED_STEPS="$((FAILED_STEPS + 1))"
        return
    fi

    local listed_count
    listed_count="$(printf '%s\n' "${list_out}" | grep -c ': test$' || true)"
    if [[ "${listed_count}" -eq 0 ]]; then
        printf '%s\n' "${list_out}" > "${log_file}"
        local end_ts elapsed
        end_ts="$(date +%s)"
        elapsed="$((end_ts - start_ts))"
        echo "    FAIL (matched 0 ignored tests)"
        echo "| \`${step_id}\` | ${category} | \`${pkg}\` | \`${filter}\` | FAIL (0 tests) | 0 | ${elapsed} | \`${step_id}.log\` |" >> "${SUMMARY_FILE}"
        FAILED_STEPS="$((FAILED_STEPS + 1))"
        return
    fi

    local run_rc=0
    if [[ -n "${extra_env}" ]]; then
        # extra_env is space-separated KEY=VAL pairs controlled by this script
        # shellcheck disable=SC2086
        env STUDIOFS_TEST_PG_DSN="${PG_DSN}" ${extra_env} "${run_cmd[@]}" > "${log_file}" 2>&1 || run_rc=$?
    else
        STUDIOFS_TEST_PG_DSN="${PG_DSN}" "${run_cmd[@]}" > "${log_file}" 2>&1 || run_rc=$?
    fi

    local end_ts elapsed
    end_ts="$(date +%s)"
    elapsed="$((end_ts - start_ts))"

    local ran_zero=0
    if grep -q "running 0 tests" "${log_file}"; then
        ran_zero=1
    fi

    local passed_count
    passed_count="$(awk '/^test result:/ { sum += $4 } END { print sum + 0 }' "${log_file}")"

    local metric_json="" metric_error=0
    if [[ "${step_id}" == "bench_publish_replay_checkpoint" ]]; then
        metric_json="$(sed -n 's/.*PG_BASELINE_BENCH_JSON://p' "${log_file}" | sed -n '1p')"
    elif [[ "${step_id}" == "bench_sfs720_checkpoint_scalability" ]]; then
        metric_json="$(awk '
            /^\{.*"issue":"SFS-720"/ {
                records = records (count++ ? ",\n" : "") $0
            }
            END { if (count == 2) print "[\n" records "\n]" }
        ' "${log_file}")"
    fi
    if [[ "${step_id}" == bench_* ]]; then
        if [[ -z "${metric_json//[[:space:]]/}" ]] ||
            { command -v python3 >/dev/null 2>&1 &&
                ! python3 -c 'import json,sys; json.loads(sys.stdin.read())' <<< "${metric_json}" >> "${log_file}" 2>&1; }; then
            metric_error=1
            echo "    Missing or invalid benchmark JSON"
        elif [[ "${step_id}" == "bench_publish_replay_checkpoint" ]]; then
            BENCH_PUBLISH_JSON="${metric_json}"
        else
            BENCH_SFS720_JSON="${metric_json}"
        fi
    fi

    local status="PASS"
    if [[ "${run_rc}" -ne 0 || "${ran_zero}" -ne 0 || "${passed_count}" -eq 0 || "${metric_error}" -ne 0 ]]; then
        status="FAIL"
        FAILED_STEPS="$((FAILED_STEPS + 1))"
    else
        TOTAL_PASSED="$((TOTAL_PASSED + passed_count))"
    fi

    echo "    ${status} (${passed_count} passed, ${elapsed}s)"
    echo "| \`${step_id}\` | ${category} | \`${pkg}\` | \`${filter}\` | ${status} | ${passed_count} | ${elapsed} | \`${step_id}.log\` |" >> "${SUMMARY_FILE}"
}

# Explicit PostgreSQL-only baseline test groups (covering all 10 required categories)
run_step "01_runtime"                    "Runtime reachability"             "studiofs-meta" "--lib" "" "pg_engine::tests::runtime::"               "false"
run_step "02_startup_schema"             "Startup / degraded mode"          "studiofs-meta" "--lib" "" "pg_engine::tests::startup_schema::"        "false"
run_step "03_migrations"                 "Compatibility fences / schema"    "studiofs-meta" "--lib" "" "pg_engine::tests::migrations::"            "false"
run_step "04_notify_poll_fallback"       "Notify / poll fallback"           "studiofs-meta" "--lib" "" "pg_engine::tests::metadata_notify::"       "false"
run_step "05_locks_leases"               "Locks (leases)"                   "studiofs-meta" "--lib" "" "pg_engine::tests::lock_leases::"           "false"
run_step "06_locks_workers"              "Locks (workers)"                  "studiofs-meta" "--lib" "" "pg_engine::tests::lock_workers::"          "false"
run_step "07_allocator_watermarks"       "Allocator watermarks"             "studiofs-meta" "--lib" "" "pg_engine::tests::inode_allocator::"       "false"
run_step "08_compat_session_leases"      "Compatibility fences (sessions)"  "studiofs-meta" "--lib" "" "pg_engine::tests::client_session_leases::" "false"
run_step "09_compat_volume_protocol"     "Compatibility fences (protocol)"  "studiofs-meta" "--lib" "" "pg_engine::tests::volume_protocol::"       "false"
run_step "10_publish_replay_paging"      "Publish / replay (paging)"        "studiofs-meta" "--lib" "" "pg_engine::tests::metadata_paging::"       "false"
run_step "11_publish_replay_backlog"     "Publish / replay (backlog)"       "studiofs-meta" "--lib" "" "pg_engine::tests::replication_backlog::"   "false"
run_step "12_publish_replay_remote"      "Publish / replay (remote apply)"  "studiofs-meta" "--lib" "" "pg_engine::tests::remote_apply::"          "false"
run_step "13_lifecycle_trash_settings"   "Lifecycle / trash / settings"     "studiofs-meta" "--lib" "" "pg_engine::tests::lifecycle::"             "false"
run_step "14_snapshot_control"           "Snapshot maintenance (control)"   "studiofs-meta" "--lib" "" "pg_engine::tests::snapshot_control::"      "false"
run_step "15_snapshot_policy"            "Snapshot maintenance (policy)"    "studiofs-meta" "--lib" "" "pg_engine::tests::snapshot_policy::"       "false"
run_step "16_snapshot_reachability"      "Snapshot maintenance (reach.)"    "studiofs-meta" "--lib" "" "pg_engine::tests::snapshot_reachability::" "false"
run_step "17_snapshot_replay"            "Snapshot maintenance (replay)"    "studiofs-meta" "--lib" "" "pg_engine::tests::snapshot_replay::"       "false"
run_step "18_event_log_pruning"          "Snapshot maintenance (pruning)"   "studiofs-meta" "--lib" "" "pg_engine::tests::event_log_pruning::"     "false"
run_step "19_janitor_advisory_locks"     "Locks (advisory) / janitor"       "studiofs-meta" "--lib" "" "pg_engine::tests::janitor::"               "false"
run_step "20_chaos_failure_injection"    "Failure injection / chaos"        "studiofs-meta" "--lib" "" "pg_engine::tests::baseline_chaos::"        "false"
run_step "21_cli_dump_load"              "CLI dump/load (PG-only)"          "studiofs"      "--bin" "studiofs" "cli::dump_load::tests::"            "false"
run_step "22_cli_init_repair"            "CLI init schema repair (PG-only)" "studiofs"      "--bin" "studiofs" "cli::init::tests::init_repairs_existing_schema_before_volume_guard" "true"

# Representative PostgreSQL benchmarks
run_step "bench_publish_replay_checkpoint"   "Benchmark (publish/replay/ckpt)" "studiofs-meta" "--lib" "" "pg_engine::tests::baseline_benchmark::pg_baseline_publish_replay_and_checkpoint_timing" "true"
run_step "bench_sfs720_checkpoint_scalability" "Benchmark (SFS-720 checkpoint)" "studiofs-meta" "--lib" "" "pg_engine::tests::checkpoint_scalability::sfs720_checkpoint_scalability" "true" "SFS720_NAMESPACE_SIZES=1000,10000 SFS720_SAMPLES=2"

cat >> "${SUMMARY_FILE}" <<EOF

## Representative Benchmark Output

### Publish / Replay / Checkpoint Timing
\`\`\`json
${BENCH_PUBLISH_JSON:-${BENCH_MISSING_JSON}}
\`\`\`

### SFS-720 Checkpoint Scalability (1,000 and 10,000 entries, 2 samples per size)
\`\`\`json
${BENCH_SFS720_JSON:-${BENCH_MISSING_JSON}}
\`\`\`

## Verdict

- **Total tests passed:** ${TOTAL_PASSED}
- **Failed steps:** ${FAILED_STEPS}
EOF

echo ""
echo "Summary written to ${SUMMARY_FILE}"
echo "Total passed: ${TOTAL_PASSED}, failed steps: ${FAILED_STEPS}"

if [[ "${FAILED_STEPS}" -ne 0 ]]; then
    exit 1
fi
