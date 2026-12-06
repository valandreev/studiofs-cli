<#
.SYNOPSIS
Starts a local Redis test server (plain + TLS) for the SFS-1042 live tests.

.DESCRIPTION
Generates a private test CA, a server certificate for localhost/127.0.0.1, a
random ACL password and a redis.conf under target/redis-test/, then (re)starts
the Docker container and writes STUDIOFS_TEST_REDIS_URL and
STUDIOFS_TEST_REDIS_TLS_URL into the repository .env. The password is never
printed. The server is dedicated to tests: the live tests run FLUSHDB and
change maxmemory-policy temporarily.

.EXAMPLE
pwsh tools/redis-test/start-redis-test-server.ps1
pwsh tools/redis-test/start-redis-test-server.ps1 -Stop
#>
param(
    [int]$PlainPort = 6379,
    [int]$TlsPort = 6380,
    [string]$ContainerName = "studiofs-test-redis",
    [switch]$Stop
)

$ErrorActionPreference = "Stop"

# Same pinned image as the SFS-1040 harness (tools/redis-compat/servers.py).
$Image = "redis:8.0.3@sha256:be0a135f1955140436b9114da96dd22fbedb874469400b6ef458cc0d42155de0"
$User = "studiofs"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
$OutDir = Join-Path $RepoRoot "target/redis-test"
$EnvFile = Join-Path $RepoRoot ".env"
$ConfDir = "/usr/local/etc/redis"

function Invoke-Checked {
    param([string]$Exe, [string[]]$Arguments)
    & $Exe @Arguments
    if ($LASTEXITCODE -ne 0) {
        throw "$([IO.Path]::GetFileName($Exe)) $($Arguments[0]) failed with exit code $LASTEXITCODE"
    }
}

function Remove-TestContainer {
    $existing = docker ps -a --filter "name=^/$ContainerName$" --quiet
    if ($existing) {
        Invoke-Checked docker @("rm", "--force", $ContainerName) | Out-Null
    }
}

function Find-OpenSsl {
    $onPath = Get-Command openssl -ErrorAction SilentlyContinue
    if ($onPath) { return $onPath.Source }
    $gitOpenSsl = Join-Path $env:ProgramFiles "Git\usr\bin\openssl.exe"
    if ($env:ProgramFiles -and (Test-Path -LiteralPath $gitOpenSsl)) { return $gitOpenSsl }
    throw "openssl not found: install it or Git for Windows (which ships usr\bin\openssl.exe)"
}

function Set-EnvValue {
    param([string]$Path, [string]$Name, [string]$Value)
    $lines = @()
    if (Test-Path -LiteralPath $Path) { $lines = @(Get-Content -LiteralPath $Path) }
    $pattern = "^\s*$([regex]::Escape($Name))\s*="
    $found = $false
    $updated = @(foreach ($line in $lines) {
            if ($line -match $pattern) { $found = $true; "$Name=$Value" } else { $line }
        })
    if (-not $found) { $updated += "$Name=$Value" }
    Set-Content -LiteralPath $Path -Value $updated
}

function Wait-RedisPing {
    param([string]$Password, [string[]]$CliArgs, [string]$Label)
    $deadline = [DateTime]::UtcNow.AddSeconds(30)
    while ([DateTime]::UtcNow -lt $deadline) {
        # REDISCLI_AUTH keeps the password off the command line.
        $reply = docker exec -e "REDISCLI_AUTH=$Password" $ContainerName redis-cli --user $User @CliArgs ping 2>$null
        if ($LASTEXITCODE -eq 0 -and "$reply".Trim() -eq "PONG") { return }
        Start-Sleep -Milliseconds 500
    }
    docker logs --tail 30 $ContainerName
    throw "Redis $Label endpoint did not answer PING within 30 s"
}

if ($Stop) {
    Remove-TestContainer
    Write-Host "Removed container $ContainerName (the .env entries are left in place)."
    exit 0
}

$OpenSsl = Find-OpenSsl
New-Item -ItemType Directory -Force -Path $OutDir | Out-Null
Push-Location $OutDir
try {
    # Private test CA plus a localhost server certificate. The SAN must match the
    # host in the URL because StudioFS always validates certificates.
    Invoke-Checked $OpenSsl @("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "3650",
        "-keyout", "ca.key", "-out", "ca.crt", "-subj", "/CN=studiofs-test-ca")
    Invoke-Checked $OpenSsl @("req", "-newkey", "rsa:2048", "-nodes",
        "-keyout", "redis.key", "-out", "redis.csr", "-subj", "/CN=localhost")
    Set-Content -LiteralPath "san.ext" -Value "subjectAltName=DNS:localhost,IP:127.0.0.1"
    Invoke-Checked $OpenSsl @("x509", "-req", "-in", "redis.csr", "-CA", "ca.crt", "-CAkey", "ca.key",
        "-CAcreateserial", "-days", "3650", "-out", "redis.crt", "-extfile", "san.ext")
}
finally {
    Pop-Location
}

$Password = -join (1..32 | ForEach-Object {
        '{0:x2}' -f [System.Security.Cryptography.RandomNumberGenerator]::GetInt32(256)
    })

# Satisfies the SFS-1042 admission rules: AOF always, no rewrite fsync skip, noeviction.
Set-Content -LiteralPath (Join-Path $OutDir "redis.conf") -Value @(
    "bind 0.0.0.0"
    "protected-mode no"
    "port 6379"
    "tls-port 6380"
    "tls-cert-file $ConfDir/redis.crt"
    "tls-key-file $ConfDir/redis.key"
    "tls-ca-cert-file $ConfDir/ca.crt"
    "tls-auth-clients no"
    "appendonly yes"
    "appendfsync always"
    "no-appendfsync-on-rewrite no"
    "maxmemory-policy noeviction"
    "user default off"
    "user $User on >$Password ~* &* +@all"
)

Remove-TestContainer
# Host ports bind to 127.0.0.1 only, so protected-mode off does not expose the server.
Invoke-Checked docker @("run", "--detach", "--name", $ContainerName,
    "--publish", "127.0.0.1:${PlainPort}:6379",
    "--publish", "127.0.0.1:${TlsPort}:6380",
    "--volume", "${OutDir}:${ConfDir}:ro",
    $Image, "redis-server", "$ConfDir/redis.conf") | Out-Null

Wait-RedisPing -Password $Password -CliArgs @("-p", "6379") -Label "plain"
Wait-RedisPing -Password $Password -Label "TLS" -CliArgs @(
    "--tls", "--cacert", "$ConfDir/ca.crt", "-h", "localhost", "-p", "6380")

$CaPath = (Join-Path $OutDir "ca.crt") -replace '\\', '/' -replace ' ', '%20'
Set-EnvValue $EnvFile "STUDIOFS_TEST_REDIS_URL" "redis://${User}:${Password}@127.0.0.1:${PlainPort}/0"
Set-EnvValue $EnvFile "STUDIOFS_TEST_REDIS_TLS_URL" "rediss://${User}:${Password}@localhost:${TlsPort}/0?tls_ca_file=$CaPath"

Write-Host "Redis test server $ContainerName is up (plain 127.0.0.1:$PlainPort, TLS localhost:$TlsPort)."
Write-Host "Wrote STUDIOFS_TEST_REDIS_URL and STUDIOFS_TEST_REDIS_TLS_URL to .env."
Write-Host "Run: cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored"
