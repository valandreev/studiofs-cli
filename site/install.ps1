# StudioFS installer for Windows.
#
#   irm https://studiofs.app/install.ps1 | iex
#
# Installs the latest stable StudioFS release into %LOCALAPPDATA%\Programs\StudioFS,
# adds that folder to the user PATH and lists missing system components. If StudioFS
# is already installed, it does not replace it and points to `studiofs upgrade`.
#
# Works in Windows PowerShell 5.1 and PowerShell 7. Errors use throw, never exit,
# so running through iex never closes the PowerShell window. Everything runs inside
# Install-StudioFS, so a partially downloaded script does nothing.

function Install-StudioFS {
    $ErrorActionPreference = 'Stop'
    $ProgressPreference = 'SilentlyContinue'
    if ($env:OS -ne 'Windows_NT') { throw 'StudioFS installer: use install.sh on macOS and Linux.' }
    $releases = 'https://github.com/valandreev/studiofs-cli/releases'
    if ($env:STUDIOFS_INSTALL_RELEASES) { $releases = $env:STUDIOFS_INSTALL_RELEASES }
    $dir = Join-Path $env:LOCALAPPDATA 'Programs\StudioFS'
    $exe = Join-Path $dir 'studiofs.exe'

    # 1. Already installed: never replace it here.
    $existing = $null
    if (Test-Path -LiteralPath $exe) {
        $existing = $exe
    } else {
        $found = Get-Command 'studiofs.exe' -CommandType Application -ErrorAction SilentlyContinue |
            Select-Object -First 1
        if ($found) { $existing = $found.Path }
    }
    if ($existing) {
        # Finish an earlier install that stopped before PATH was updated.
        if ($existing -eq $exe) { Add-StudioFSToPath $dir }
        Write-Host "StudioFS is already installed: $existing"
        Write-Host 'To update it, run: studiofs upgrade'
        return
    }

    # 2. Which package fits this computer. The machine-wide value stays native
    #    even when this PowerShell runs under x64 emulation on ARM64.
    $environmentKey = 'HKLM:\SYSTEM\CurrentControlSet\Control\Session Manager\Environment'
    $arch = (Get-ItemProperty -LiteralPath $environmentKey).PROCESSOR_ARCHITECTURE
    if ($arch -eq 'AMD64') {
        $target = 'x86_64-pc-windows'; $winfspDll = 'winfsp-x64.dll'; $vcArch = 'x64'
    } elseif ($arch -eq 'ARM64') {
        $target = 'aarch64-pc-windows'; $winfspDll = 'winfsp-a64.dll'; $vcArch = 'arm64'
    } else {
        throw "StudioFS installer: unsupported processor '$arch'. StudioFS supports x64 and ARM64 Windows."
    }

    $missing = @()
    # Read the native (64-bit) registry and System32, even from a 32-bit PowerShell.
    $vcInstalled = $false
    $machine = [Microsoft.Win32.RegistryKey]::OpenBaseKey(
        [Microsoft.Win32.RegistryHive]::LocalMachine, [Microsoft.Win32.RegistryView]::Registry64)
    try {
        $vcKey = $machine.OpenSubKey("SOFTWARE\Microsoft\VisualStudio\14.0\VC\Runtimes\$vcArch")
        if ($vcKey) {
            try { $vcInstalled = $vcKey.GetValue('Installed', 0) -eq 1 } finally { $vcKey.Close() }
        }
    } finally {
        $machine.Close()
    }
    $system = Join-Path $env:SystemRoot 'Sysnative'
    if (-not (Test-Path -LiteralPath $system)) { $system = Join-Path $env:SystemRoot 'System32' }
    if ($vcArch -eq 'x64' -and (Test-Path -LiteralPath (Join-Path $system 'vcruntime140.dll'))) {
        $vcInstalled = $true
    }
    if (-not $vcInstalled) {
        $missing += "Microsoft Visual C++ Redistributable ($vcArch): https://aka.ms/vs/17/release/vc_redist.$vcArch.exe"
    }
    # The same minimum as `studiofs doctor` (tools/release/platform-requirements.json), and the
    # same search order as StudioFS: a DLL beside the program wins over the installed package.
    $winfspMajor = 2; $winfspMinor = 2
    $winfsp = $null
    $candidates = @(Join-Path $dir $winfspDll)
    foreach ($root in @(${env:ProgramFiles(x86)}, $env:ProgramFiles)) {
        if ($root) { $candidates += Join-Path $root "WinFsp\bin\$winfspDll" }
    }
    foreach ($candidate in $candidates) {
        if (-not $winfsp -and (Test-Path -LiteralPath $candidate -PathType Leaf)) { $winfsp = $candidate }
    }
    $winfspFound = ''
    $winfspOk = $false
    if ($winfsp) {
        $info = (Get-Item -LiteralPath $winfsp).VersionInfo
        $winfspFound = " (found $($info.FileMajorPart).$($info.FileMinorPart))"
        $winfspOk = $info.FileMajorPart -eq $winfspMajor -and $info.FileMinorPart -ge $winfspMinor
    }
    if (-not $winfspOk) {
        $missing += "WinFsp 2026 (DLL version $winfspMajor.$winfspMinor) or a later $winfspMajor.x release$winfspFound from https://winfsp.dev/rel/ (needs administrator rights; restart if asked)"
    }

    # 3. Latest stable release: GitHub redirects /latest to /tag/vX.Y.Z.
    [Net.ServicePointManager]::SecurityProtocol =
        [Net.ServicePointManager]::SecurityProtocol -bor [Net.SecurityProtocolType]::Tls12
    try {
        $response = Invoke-WebRequest -UseBasicParsing -Uri "$releases/latest"
    } catch {
        throw "StudioFS installer: cannot reach GitHub Releases. Check the network connection and try again. $_"
    }
    $base = $response.BaseResponse
    if ($base.PSObject.Properties['ResponseUri']) {
        $final = $base.ResponseUri.AbsoluteUri                  # Windows PowerShell 5.1
    } else {
        $final = $base.RequestMessage.RequestUri.AbsoluteUri    # PowerShell 7
    }
    $tag = ($final.TrimEnd('/') -split '/')[-1]
    if ($tag -notmatch '^v[0-9]+\.[0-9]+\.[0-9]+$') {
        throw "StudioFS installer: cannot find the latest stable StudioFS release (got '$tag')."
    }
    $version = $tag.Substring(1)
    $name = "studiofs-$version-$target"
    Write-Host "Installing StudioFS $version ($target)..."

    # 4. Download, verify and put the program in place.
    $tmp = Join-Path ([IO.Path]::GetTempPath()) ('studiofs-install-' + [Guid]::NewGuid().ToString('N'))
    New-Item -ItemType Directory -Path $tmp | Out-Null
    $staged = $null
    $installedByOtherRun = $false
    try {
        $zip = Join-Path $tmp "$name.zip"
        foreach ($file in @("$name.zip", "$name.zip.sha256")) {
            try {
                Invoke-WebRequest -UseBasicParsing -Uri "$releases/download/$tag/$file" -OutFile (Join-Path $tmp $file)
            } catch {
                throw "StudioFS installer: download failed: $releases/download/$tag/$file. $_"
            }
        }
        # Use .NET, not Get-FileHash or Expand-Archive: Windows PowerShell 5.1 started from
        # PowerShell 7 inherits its module path and cannot load those script-module commands.
        $expected = [IO.File]::ReadAllText("$zip.sha256").TrimEnd()
        $stream = [IO.File]::OpenRead($zip)
        try {
            $sha256 = [Security.Cryptography.SHA256]::Create()
            $actual = ([BitConverter]::ToString($sha256.ComputeHash($stream)) -replace '-', '').ToLowerInvariant()
        } finally {
            $stream.Dispose()
        }
        if ($expected -cne "$actual  $name.zip") {
            throw 'StudioFS installer: the downloaded package failed the checksum test. Try again later.'
        }
        Add-Type -AssemblyName System.IO.Compression.FileSystem
        New-Item -ItemType Directory -Force -Path $dir | Out-Null
        $staged = Join-Path $dir ('.studiofs-install-' + [Guid]::NewGuid().ToString('N') + '.exe')
        $archive = [IO.Compression.ZipFile]::OpenRead($zip)
        try {
            # Extract only the program, never other archive paths.
            $entry = $archive.GetEntry("$name/studiofs.exe")
            if (-not $entry) { throw 'StudioFS installer: the downloaded package is damaged.' }
            [IO.Compression.ZipFileExtensions]::ExtractToFile($entry, $staged, $false)
        } finally {
            $archive.Dispose()
        }
        # File.Move never replaces an existing file, so a concurrent install keeps its copy.
        try {
            [IO.File]::Move($staged, $exe)
        } catch {
            if (-not (Test-Path -LiteralPath $exe)) { throw }
            $installedByOtherRun = $true
        }
    } finally {
        if ($staged) { Remove-Item -LiteralPath $staged -Force -ErrorAction SilentlyContinue }
        Remove-Item -LiteralPath $tmp -Recurse -Force -ErrorAction SilentlyContinue
    }
    if ($installedByOtherRun) {
        Add-StudioFSToPath $dir # The winning run may have stopped before PATH.
        Write-Host "StudioFS is already installed: $exe (installed by another run)"
        Write-Host 'To update it, run: studiofs upgrade'
        return
    }
    Write-Host "Installed $exe"

    # 5. PATH for new terminals.
    Add-StudioFSToPath $dir

    # 6. What is still needed before mounting. Starting studiofs.exe without its DLLs
    #    would show a Windows error dialog, so only run it when nothing is missing.
    if ($missing.Count -gt 0) {
        Write-Host ''
        Write-Host 'Missing components. Install them before using StudioFS:'
        foreach ($item in $missing) { Write-Host "  - $item" }
        Write-Host ''
        Write-Host 'Then open a new terminal and run: studiofs --help'
        return
    }
    $started = ''
    try { $started = (& $exe --version 2>$null | Select-Object -First 1) } catch { $started = '' }
    Write-Host ''
    if ($started) {
        Write-Host "$started is ready. Open a new terminal and run: studiofs --help"
    } else {
        Write-Host 'StudioFS was installed but did not start. Check the Visual C++ Redistributable and WinFsp, then run: studiofs --help'
    }
}

# Add a folder to the user Path, keeping it expandable (REG_EXPAND_SZ), and tell Windows.
function Add-StudioFSToPath([string]$dir) {
    $environment = [Microsoft.Win32.Registry]::CurrentUser.CreateSubKey('Environment')
    $present = $false
    try {
        $raw = [string]$environment.GetValue('Path', '',
            [Microsoft.Win32.RegistryValueOptions]::DoNotExpandEnvironmentNames)
        $entries = @($raw -split ';' | Where-Object { $_ })
        foreach ($entry in $entries) {
            if ([Environment]::ExpandEnvironmentVariables($entry).TrimEnd('\') -ieq $dir.TrimEnd('\')) {
                $present = $true
            }
        }
        if (-not $present) {
            $environment.SetValue('Path', ((@($entries) + $dir) -join ';'),
                [Microsoft.Win32.RegistryValueKind]::ExpandString)
        }
    } finally {
        $environment.Close()
    }
    if (-not $present) {
        # Setting a user variable broadcasts WM_SETTINGCHANGE, so new terminals see the new Path.
        # The variable name is unique, so no existing user variable is touched.
        $signal = 'STUDIOFS_INSTALLER_' + [Guid]::NewGuid().ToString('N')
        [Environment]::SetEnvironmentVariable($signal, '1', 'User')
        # [NullString]::Value deletes it; PowerShell 7 would turn $null into an empty value.
        [Environment]::SetEnvironmentVariable($signal, [NullString]::Value, 'User')
        Write-Host "Added $dir to your user PATH. Open a new terminal to use it."
    }
    if (-not (($env:Path -split ';') -contains $dir)) { $env:Path = "$env:Path;$dir" }
}

Install-StudioFS
