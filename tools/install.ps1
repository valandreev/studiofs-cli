# Run locally from a trusted StudioFS source checkout, with ordinary user rights.
[CmdletBinding()]
param(
    [string]$InstallDir = (Join-Path $env:LOCALAPPDATA 'Programs\StudioFS'),
    [string]$ReplaceSha256,
    [string]$Assets,
    [string]$Version
)
$ErrorActionPreference = 'Stop'
if ($env:OS -ne 'Windows_NT') { throw 'Use tools/install.sh on macOS or Linux.' }
if ($Assets -and -not $PSBoundParameters.ContainsKey('InstallDir')) {
    throw 'For local candidates specify a disposable -InstallDir.'
}
$installer = Join-Path $PSScriptRoot 'release\install_cli.py'
$options = @('-I', '-B', $installer, '--dir', $InstallDir)
if ($ReplaceSha256) { $options += @('--replace-sha256', $ReplaceSha256) }
if ($Assets) { $options += @('--assets', $Assets) }
if ($Version) { $options += @('--version', $Version) }
if (Get-Command py.exe -ErrorAction SilentlyContinue) {
    & py.exe -3 @options
} elseif (Get-Command python.exe -ErrorAction SilentlyContinue) {
    & python.exe @options
} else {
    throw 'Install native Python 3.9 or later from python.org, then reopen PowerShell.'
}
if ($LASTEXITCODE -ne 0) { throw 'StudioFS installation failed. Check Python 3.9+ and the error above.' }
