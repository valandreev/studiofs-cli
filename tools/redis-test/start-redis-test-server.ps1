<#
.SYNOPSIS
Starts a local Redis test server (plain + TLS) for the SFS-1042 live tests.

.DESCRIPTION
Generates a private test CA, a server certificate for localhost/127.0.0.1, a
random ACL password and a redis.conf under target/redis-test/stands/<name>/,
then (re)starts the Docker container and writes STUDIOFS_TEST_REDIS_URL and
STUDIOFS_TEST_REDIS_TLS_URL into the env file (the repository .env by default).
Each container name gets its own files, so a second stand (other name, ports
and -EnvFile) does not touch the first. The password is never printed.

.EXAMPLE
pwsh tools/redis-test/start-redis-test-server.ps1
pwsh tools/redis-test/start-redis-test-server.ps1 -ContainerName sfs-redis-b -PlainPort 6381 -TlsPort 6382 -EnvFile target/redis-b.env
pwsh tools/redis-test/start-redis-test-server.ps1 -Stop
#>
param(
    [int]$PlainPort = 6379,
    [int]$TlsPort = 6380,
    [string]$ContainerName = "studiofs-test-redis",
    [string]$EnvFile = "",
    [switch]$Stop
)

$ErrorActionPreference = "Stop"

# Lowercase letters, digits, '_' and '-' only: a subset of Docker's rule that maps
# each name to exactly one directory on case-insensitive filesystems and has no
# trailing dot that Windows would strip. Windows device names are refused too.
if ($ContainerName -cnotmatch '^[a-z0-9][a-z0-9_-]*$' -or
    $ContainerName -match '^(con|prn|aux|nul|com[0-9]|lpt[0-9])$') {
    throw "invalid container name: use lowercase letters, digits, '_' and '-', starting with a letter or digit"
}

# Same pinned Valkey 9.2.1 image as redis_event_log_live.rs and tools/local-backend.py.
$Image = "valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70"
$User = "studiofs"
$RepoRoot = (Resolve-Path (Join-Path $PSScriptRoot "../..")).Path
$BaseDir = Join-Path $RepoRoot "target/redis-test"
$OutDir = Join-Path $BaseDir "stands/$ContainerName"
if (-not $EnvFile) { $EnvFile = Join-Path $RepoRoot ".env" }
$EnvFile = [IO.Path]::GetFullPath($EnvFile, (Get-Location).Path)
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
    if (-not $existing) { return }
    # Only remove containers this script created (see the studiofs.test-server label in docker run).
    $owner = docker inspect --format '{{ index .Config.Labels "studiofs.test-server" }}' $ContainerName
    if ($LASTEXITCODE -ne 0 -or "$owner".Trim() -ne "redis-sfs1042") {
        throw "container $ContainerName exists but was not created by this script; remove it yourself or pass -ContainerName/--name"
    }
    Invoke-Checked docker @("rm", "--force", $ContainerName) | Out-Null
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
    # REDISCLI_AUTH keeps the password off the command line: docker exec copies it from this process env.
    $env:REDISCLI_AUTH = $Password
    try {
        while ([DateTime]::UtcNow -lt $deadline) {
            $reply = docker exec -e REDISCLI_AUTH $ContainerName valkey-cli --user $User @CliArgs ping 2>$null
            if ($LASTEXITCODE -eq 0 -and "$reply".Trim() -eq "PONG") { return }
            Start-Sleep -Milliseconds 500
        }
    }
    finally {
        Remove-Item Env:REDISCLI_AUTH -ErrorAction SilentlyContinue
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
# The CA key stays in ca/ and is never mounted; only server/ goes into the container.
$CaDir = Join-Path $OutDir "ca"
$ServerDir = Join-Path $OutDir "server"
# Creating or deleting below would follow a symlinked or junction component out of
# the repository, so every component below the repository root is checked.
foreach ($dir in @((Join-Path $RepoRoot "target"), $BaseDir, (Join-Path $BaseDir "stands"), $OutDir)) {
    $item = Get-Item -LiteralPath $dir -Force -ErrorAction SilentlyContinue
    if ($item -and $item.LinkType) { throw "$dir is a $($item.LinkType); refusing to write or delete through it" }
}
# Drop this stand's previous files and the shared layout of older script versions.
foreach ($stale in @($CaDir, $ServerDir, "ca", "server", "ca.key", "ca.crt", "ca.srl", "redis.key",
        "redis.crt", "redis.csr", "san.ext", "redis.conf")) {
    $path = if ([IO.Path]::IsPathRooted($stale)) { $stale } else { Join-Path $BaseDir $stale }
    if (Test-Path -LiteralPath $path) { Remove-Item -LiteralPath $path -Recurse -Force }
}
New-Item -ItemType Directory -Force -Path $CaDir, $ServerDir | Out-Null
Push-Location $OutDir
try {
    # Private test CA plus a localhost server certificate. The SAN must match the
    # host in the URL because StudioFS always validates certificates.
    Invoke-Checked $OpenSsl @("req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "3650",
        "-keyout", "ca/ca.key", "-out", "server/ca.crt", "-subj", "/CN=studiofs-test-ca")
    Invoke-Checked $OpenSsl @("req", "-newkey", "rsa:2048", "-nodes",
        "-keyout", "server/redis.key", "-out", "ca/redis.csr", "-subj", "/CN=localhost")
    Set-Content -LiteralPath "ca/san.ext" -Value "subjectAltName=DNS:localhost,IP:127.0.0.1"
    Invoke-Checked $OpenSsl @("x509", "-req", "-in", "ca/redis.csr", "-CA", "server/ca.crt",
        "-CAkey", "ca/ca.key", "-CAserial", "ca/ca.srl", "-CAcreateserial", "-days", "3650",
        "-out", "server/redis.crt", "-extfile", "ca/san.ext")
}
finally {
    Pop-Location
}

$Password = -join (1..32 | ForEach-Object {
        '{0:x2}' -f [System.Security.Cryptography.RandomNumberGenerator]::GetInt32(256)
    })

# Satisfies the SFS-1042 admission rules: AOF always, no rewrite fsync skip, noeviction.
Set-Content -LiteralPath (Join-Path $ServerDir "redis.conf") -Value @(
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
    "--label", "studiofs.test-server=redis-sfs1042",
    "--volume", "${ServerDir}:${ConfDir}:ro",
    $Image, "valkey-server", "$ConfDir/redis.conf") | Out-Null

Wait-RedisPing -Password $Password -CliArgs @("-p", "6379") -Label "plain"
Wait-RedisPing -Password $Password -Label "TLS" -CliArgs @(
    "--tls", "--cacert", "$ConfDir/ca.crt", "-h", "localhost", "-p", "6380")

$CaPath = [uri]::EscapeDataString(((Join-Path $ServerDir "ca.crt") -replace '\\', '/'))
Set-EnvValue $EnvFile "STUDIOFS_TEST_REDIS_URL" "redis://${User}:${Password}@127.0.0.1:${PlainPort}/0"
Set-EnvValue $EnvFile "STUDIOFS_TEST_REDIS_TLS_URL" "rediss://${User}:${Password}@localhost:${TlsPort}/0?tls_ca_file=$CaPath"

Write-Host "Redis test server $ContainerName is up (plain 127.0.0.1:$PlainPort, TLS localhost:$TlsPort)."
Write-Host "Wrote STUDIOFS_TEST_REDIS_URL and STUDIOFS_TEST_REDIS_TLS_URL to $EnvFile."
Write-Host "Run: cargo test -p studiofs-meta --features redis --test redis_transport_live -- --ignored"
