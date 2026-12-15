<#
.SYNOPSIS
    Reproducible PostgreSQL baseline gate runner (Windows + Docker Desktop).

.DESCRIPTION
    Starts a disposable postgres:18-alpine container, exports STUDIOFS_TEST_PG_DSN
    to child cargo test processes only (never printed), runs the explicit list of
    PostgreSQL baseline test groups and representative benchmarks, writes logs and
    summary.md under target/pg-baseline/<timestamp>/, and tears down the container.
#>
[CmdletBinding()]
param(
    [string]$PostgresImage = "postgres:18-alpine"
)

Set-StrictMode -Version Latest
$ErrorActionPreference = "Stop"
$PSNativeCommandUseErrorActionPreference = $false

$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "..\..")).Path
$Timestamp = (Get-Date).ToUniversalTime().ToString("yyyyMMddTHHmmssZ")
$OutDir = Join-Path $RepoRoot "target\pg-baseline\$Timestamp"
$ContainerName = "studiofs-pg-baseline-$Timestamp-$PID"
$ContainerId = $null

New-Item -ItemType Directory -Force -Path $OutDir | Out-Null

function Require-Tool {
    param([string]$Name)
    if (-not (Get-Command $Name -ErrorAction SilentlyContinue)) {
        throw "Required tool '$Name' is not on PATH."
    }
}

Require-Tool "docker"
Require-Tool "cargo"

& docker info *> $null
if ($LASTEXITCODE -ne 0) {
    throw "Docker daemon is not reachable. Start Docker Desktop before running this script."
}

$SummaryFile = Join-Path $OutDir "summary.md"
$GitCommit = (& git -C $RepoRoot rev-parse --short HEAD 2>$null)
if (-not $GitCommit) { $GitCommit = "unknown" }
$GitBranch = (& git -C $RepoRoot rev-parse --abbrev-ref HEAD 2>$null)
if (-not $GitBranch) { $GitBranch = "unknown" }
$HostOs = [System.Runtime.InteropServices.RuntimeInformation]::OSDescription

$TotalPassed = 0
$FailedSteps = 0
$BenchPublishJson = ""
$CheckpointBenchJson = ""

function Invoke-BaselineStep {
    param(
        [string]$StepId,
        [string]$Category,
        [string]$Package,
        [string]$TargetFlag,
        [string]$TargetArg,
        [string]$Filter,
        [bool]$Exact,
        [hashtable]$ExtraEnv = @{},
        [string]$PgDsn
    )

    $LogFile = Join-Path $OutDir "$StepId.log"
    $CargoBase = @("test", "--manifest-path", (Join-Path $RepoRoot "Cargo.toml"), "-p", $Package)
    $IsBenchmark = $StepId -like "bench_*"
    if ($IsBenchmark) { $CargoBase += "--release" }
    if ($TargetFlag) {
        $CargoBase += $TargetFlag
        if ($TargetArg) {
            $CargoBase += $TargetArg
        }
    }

    $ListArgs = @($CargoBase + @($Filter, "--", "--ignored", "--list"))
    $RunArgs = @($CargoBase + @($Filter, "--", "--ignored", "--test-threads=1", "--nocapture"))
    if ($Exact) {
        $ListArgs += "--exact"
        $RunArgs += "--exact"
    }

    Write-Host "==> [$StepId] ${Category}: $Filter"
    $Sw = [System.Diagnostics.Stopwatch]::StartNew()

    # Pass STUDIOFS_TEST_PG_DSN and proxy overrides strictly to the child process.
    $SavedEnv = @{}
    $KeysToManage = @("STUDIOFS_TEST_PG_DSN", "NO_PROXY", "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY") + @($ExtraEnv.Keys)
    foreach ($k in $KeysToManage) {
        $SavedEnv[$k] = [System.Environment]::GetEnvironmentVariable($k, "Process")
    }

    try {
        [System.Environment]::SetEnvironmentVariable("STUDIOFS_TEST_PG_DSN", $PgDsn, "Process")
        [System.Environment]::SetEnvironmentVariable("NO_PROXY", "localhost,127.0.0.1,::1", "Process")
        [System.Environment]::SetEnvironmentVariable("HTTP_PROXY", $null, "Process")
        [System.Environment]::SetEnvironmentVariable("HTTPS_PROXY", $null, "Process")
        [System.Environment]::SetEnvironmentVariable("ALL_PROXY", $null, "Process")
        foreach ($k in $ExtraEnv.Keys) {
            [System.Environment]::SetEnvironmentVariable($k, $ExtraEnv[$k], "Process")
        }

        # Windows PowerShell can wrap native stderr records as errors.
        # Preserve stderr text (including benchmark JSON) and check the native exit code.
        $ErrorActionPreference = "Continue"
        $ListOutput = & cargo @ListArgs 2>&1 | ForEach-Object { $_.ToString() } | Out-String
        $ListRc = $LASTEXITCODE
        $ErrorActionPreference = "Stop"
        if ($ListRc -ne 0) {
            $ListOutput | Set-Content -Path $LogFile -Encoding utf8
            $Sw.Stop()
            $Elapsed = [int][Math]::Round($Sw.Elapsed.TotalSeconds)
            Write-Host "    FAIL (preflight --list failed)"
            Add-Content -Path $SummaryFile -Value "| ``$StepId`` | $Category | ``$Package`` | ``$Filter`` | FAIL (list) | 0 | $Elapsed | ``$StepId.log`` |"
            $script:FailedSteps += 1
            return
        }

        $ListedCount = ([regex]::Matches($ListOutput, "(?m): test\r?$")).Count
        if ($ListedCount -eq 0) {
            $ListOutput | Set-Content -Path $LogFile -Encoding utf8
            $Sw.Stop()
            $Elapsed = [int][Math]::Round($Sw.Elapsed.TotalSeconds)
            Write-Host "    FAIL (matched 0 ignored tests)"
            Add-Content -Path $SummaryFile -Value "| ``$StepId`` | $Category | ``$Package`` | ``$Filter`` | FAIL (0 tests) | 0 | $Elapsed | ``$StepId.log`` |"
            $script:FailedSteps += 1
            return
        }

        $ErrorActionPreference = "Continue"
        & cargo @RunArgs 2>&1 | ForEach-Object { $_.ToString() } |
            Set-Content -Path $LogFile -Encoding utf8 -ErrorAction Stop
        $RunRc = $LASTEXITCODE
        $ErrorActionPreference = "Stop"
    }
    finally {
        foreach ($k in $SavedEnv.Keys) {
            [System.Environment]::SetEnvironmentVariable($k, $SavedEnv[$k], "Process")
        }
    }

    $Sw.Stop()
    $Elapsed = [int][Math]::Round($Sw.Elapsed.TotalSeconds)
    $LogText = Get-Content -Path $LogFile -Raw -ErrorAction SilentlyContinue
    if (-not $LogText) { $LogText = "" }

    $RanZero = $LogText -match "running 0 tests"
    $PassedCount = 0
    foreach ($m in [regex]::Matches($LogText, "(?m)^test result: \w+\. (\d+) passed;")) {
        $PassedCount += [int]$m.Groups[1].Value
    }

    $MetricJson = ""
    if ($StepId -eq "bench_publish_replay_checkpoint") {
        $MetricJson = [regex]::Match($LogText, '(?m)PG_BASELINE_BENCH_JSON:([^\r\n]*)\r?$').Groups[1].Value.Trim()
    }
    elseif ($StepId -eq "bench_sfs720_checkpoint_scalability") {
        $Records = [regex]::Matches($LogText, '(?m)^(\{[^\r\n]*"issue":"SFS-720"[^\r\n]*\})\r?$')
        if ($Records.Count -eq 2) {
            $MetricJson = "[`n" + (($Records | ForEach-Object { $_.Groups[1].Value }) -join ",`n") + "`n]"
        }
    }

    $MetricError = $false
    if ($IsBenchmark) {
        try {
            if ([string]::IsNullOrWhiteSpace($MetricJson)) { throw "missing benchmark JSON" }
            ConvertFrom-Json -InputObject $MetricJson -ErrorAction Stop | Out-Null
            if ($StepId -eq "bench_publish_replay_checkpoint") {
                $script:BenchPublishJson = $MetricJson
            }
            else {
                $script:CheckpointBenchJson = $MetricJson
            }
        }
        catch {
            $MetricError = $true
            Write-Host "    Missing or invalid benchmark JSON"
        }
    }

    $Status = "PASS"
    if ($RunRc -ne 0 -or $RanZero -or $PassedCount -eq 0 -or $MetricError) {
        $Status = "FAIL"
        $script:FailedSteps += 1
    }
    else {
        $script:TotalPassed += $PassedCount
    }

    Write-Host "    $Status ($PassedCount passed, ${Elapsed}s)"
    Add-Content -Path $SummaryFile -Value "| ``$StepId`` | $Category | ``$Package`` | ``$Filter`` | $Status | $PassedCount | $Elapsed | ``$StepId.log`` |"
}

try {
    Write-Host "Starting disposable PostgreSQL container ($PostgresImage)..."
    $ContainerId = (& docker run --detach `
        --name $ContainerName `
        --publish 127.0.0.1::5432 `
        --env POSTGRES_HOST_AUTH_METHOD=trust `
        --env POSTGRES_USER=postgres `
        --env POSTGRES_DB=postgres `
        $PostgresImage).Trim()
    if ($LASTEXITCODE -ne 0 -or -not $ContainerId) {
        throw "Failed to start PostgreSQL container."
    }

    Write-Host "Waiting for PostgreSQL readiness..."
    $Ready = $false
    for ($i = 0; $i -lt 60; $i++) {
        & docker exec $ContainerId pg_isready -h 127.0.0.1 -U postgres -d postgres *> $null
        if ($LASTEXITCODE -eq 0) {
            $Ready = $true
            break
        }
        Start-Sleep -Seconds 1
    }
    if (-not $Ready) {
        & docker logs $ContainerId *> (Join-Path $OutDir "postgres-container.log")
        throw "PostgreSQL container did not become ready within 60s."
    }

    $PortLine = (& docker port $ContainerId 5432/tcp | Select-Object -First 1).Trim()
    if ($PortLine -notmatch ":(\d+)$") {
        throw "PostgreSQL container did not publish a valid host port."
    }
    $PgPort = $Matches[1]

    # Never echo or log this variable.
    $PgDsn = "host=127.0.0.1 port=$PgPort user=postgres dbname=postgres sslmode=disable"

    @"
# PostgreSQL Baseline Gate Summary

- **Timestamp (UTC):** $Timestamp
- **Host OS:** $HostOs
- **Git branch / commit:** ``$GitBranch`` / ``$GitCommit``
- **PostgreSQL image:** ``$PostgresImage``
- **Build profiles:** test profile for functional checks, release for benchmarks
- **Artifacts directory:** ``target/pg-baseline/$Timestamp/``

## Test Results

| Step | Category | Package / Target | Filter | Status | Passed | Duration (s) | Log |
| --- | --- | --- | --- | --- | ---: | ---: | --- |
"@ | Set-Content -Path $SummaryFile -Encoding utf8

    # Explicit PostgreSQL-only baseline test groups (covering all 10 required categories)
    Invoke-BaselineStep "01_runtime"                    "Runtime reachability"             "studiofs-meta" "--lib" ""         "pg_engine::tests::runtime::"               $false @{} $PgDsn
    Invoke-BaselineStep "02_startup_schema"             "Startup / degraded mode"          "studiofs-meta" "--lib" ""         "pg_engine::tests::startup_schema::"        $false @{} $PgDsn
    Invoke-BaselineStep "03_migrations"                 "Compatibility fences / schema"    "studiofs-meta" "--lib" ""         "pg_engine::tests::migrations::"            $false @{} $PgDsn
    Invoke-BaselineStep "04_notify_poll_fallback"       "Notify / poll fallback"           "studiofs-meta" "--lib" ""         "pg_engine::tests::metadata_notify::"       $false @{} $PgDsn
    Invoke-BaselineStep "05_locks_leases"               "Locks (leases)"                   "studiofs-meta" "--lib" ""         "pg_engine::tests::lock_leases::"           $false @{} $PgDsn
    Invoke-BaselineStep "06_locks_workers"              "Locks (workers)"                  "studiofs-meta" "--lib" ""         "pg_engine::tests::lock_workers::"          $false @{} $PgDsn
    Invoke-BaselineStep "07_allocator_watermarks"       "Allocator watermarks"             "studiofs-meta" "--lib" ""         "pg_engine::tests::inode_allocator::"       $false @{} $PgDsn
    Invoke-BaselineStep "08_compat_session_leases"      "Compatibility fences (sessions)"  "studiofs-meta" "--lib" ""         "pg_engine::tests::client_session_leases::" $false @{} $PgDsn
    Invoke-BaselineStep "09_compat_volume_protocol"     "Compatibility fences (protocol)"  "studiofs-meta" "--lib" ""         "pg_engine::tests::volume_protocol::"       $false @{} $PgDsn
    Invoke-BaselineStep "10_publish_replay_paging"      "Publish / replay (paging)"        "studiofs-meta" "--lib" ""         "pg_engine::tests::metadata_paging::"       $false @{} $PgDsn
    Invoke-BaselineStep "11_publish_replay_backlog"     "Publish / replay (backlog)"       "studiofs-meta" "--lib" ""         "pg_engine::tests::replication_backlog::"   $false @{} $PgDsn
    Invoke-BaselineStep "12_publish_replay_remote"      "Publish / replay (remote apply)"  "studiofs-meta" "--lib" ""         "pg_engine::tests::remote_apply::"          $false @{} $PgDsn
    Invoke-BaselineStep "13_lifecycle_trash_settings"   "Lifecycle / trash / settings"     "studiofs-meta" "--lib" ""         "pg_engine::tests::lifecycle::"             $false @{} $PgDsn
    Invoke-BaselineStep "14_snapshot_control"           "Snapshot maintenance (control)"   "studiofs-meta" "--lib" ""         "pg_engine::tests::snapshot_control::"      $false @{} $PgDsn
    Invoke-BaselineStep "15_snapshot_policy"            "Snapshot maintenance (policy)"    "studiofs-meta" "--lib" ""         "pg_engine::tests::snapshot_policy::"       $false @{} $PgDsn
    Invoke-BaselineStep "16_snapshot_reachability"      "Snapshot maintenance (reach.)"    "studiofs-meta" "--lib" ""         "pg_engine::tests::snapshot_reachability::" $false @{} $PgDsn
    Invoke-BaselineStep "17_snapshot_replay"            "Snapshot maintenance (replay)"    "studiofs-meta" "--lib" ""         "pg_engine::tests::snapshot_replay::"       $false @{} $PgDsn
    Invoke-BaselineStep "18_event_log_pruning"          "Snapshot maintenance (pruning)"   "studiofs-meta" "--lib" ""         "pg_engine::tests::event_log_pruning::"     $false @{} $PgDsn
    Invoke-BaselineStep "19_janitor_advisory_locks"     "Locks (advisory) / janitor"       "studiofs-meta" "--lib" ""         "pg_engine::tests::janitor::"               $false @{} $PgDsn
    Invoke-BaselineStep "20_chaos_failure_injection"    "Failure injection / chaos"        "studiofs-meta" "--lib" ""         "pg_engine::tests::baseline_chaos::"        $false @{} $PgDsn
    Invoke-BaselineStep "21_cli_dump_load"              "CLI dump/load (PG-only)"          "studiofs"      "--bin" "studiofs" "cli::dump_load::tests::"                   $false @{} $PgDsn
    Invoke-BaselineStep "22_cli_init_repair"            "CLI init schema repair (PG-only)" "studiofs"      "--bin" "studiofs" "cli::init::tests::init_repairs_existing_schema_before_volume_guard" $true @{} $PgDsn

    # Representative PostgreSQL benchmarks
    Invoke-BaselineStep "bench_publish_replay_checkpoint"     "Benchmark (publish/replay/ckpt)" "studiofs-meta" "--lib" "" "pg_engine::tests::baseline_benchmark::pg_baseline_publish_replay_and_checkpoint_timing" $true @{} $PgDsn
    Invoke-BaselineStep "bench_sfs720_checkpoint_scalability" "Benchmark (checkpoint scalability)"  "studiofs-meta" "--lib" "" "pg_engine::tests::checkpoint_scalability::checkpoint_scalability" $true @{ SFS720_NAMESPACE_SIZES = "1000,10000"; SFS720_SAMPLES = "2" } $PgDsn

    $BenchPublishOut = if ($BenchPublishJson) { $BenchPublishJson } else { '{"error": "not captured"}' }
    $CheckpointBenchOut = if ($CheckpointBenchJson) { $CheckpointBenchJson } else { '{"error": "not captured"}' }

    @"

## Representative Benchmark Output

### Publish / Replay / Checkpoint Timing
``````json
$BenchPublishOut
``````

### Checkpoint Scalability (1,000 and 10,000 entries, 2 samples per size)
``````json
$CheckpointBenchOut
``````

## Verdict

- **Total tests passed:** $TotalPassed
- **Failed steps:** $FailedSteps
"@ | Add-Content -Path $SummaryFile -Encoding utf8

    Write-Host ""
    Write-Host "Summary written to $SummaryFile"
    Write-Host "Total passed: $TotalPassed, failed steps: $FailedSteps"

    if ($FailedSteps -ne 0) {
        exit 1
    }
}
finally {
    if ($ContainerId) {
        & docker rm --force --volumes $ContainerId *> $null
    }
}
