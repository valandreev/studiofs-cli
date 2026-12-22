# 10. Install StudioFS on Windows
> **Work in progress**

On an editing workstation, StudioFS consists of two parts: the `studiofs.exe` application and WinFSP—a Windows component that lets it present a volume as a drive. First, we will install both parts and check that the application starts. We will connect S3 and create a volume later: a blank drive will not appear just because we downloaded the application.

The steps below use **PowerShell on Windows itself**, not inside WSL. The examples target Windows x64. Support for other architectures in the code does not by itself confirm that a specific build is ready for your computer.

## Install with PowerShell

Open a regular PowerShell window (not "Run as administrator") and run:

```powershell
irm https://studiofs.app/install.ps1 | iex
```

The installer downloads the latest stable StudioFS release for your processor (x64 or ARM64),
checks its SHA-256 checksum and puts `studiofs.exe` into `%LOCALAPPDATA%\Programs\StudioFS`.
It adds that folder to your user Path, so a new PowerShell window finds `studiofs`. It needs
neither Python nor administrator rights.

At the end it lists anything that is still missing, such as WinFsp or the
Microsoft Visual C++ Redistributable, with download links. Install those components (WinFsp is
described below), then open a new PowerShell window and check:

```powershell
Get-Command studiofs
studiofs --version
```

If StudioFS is already installed, the installer does not replace it. It only adds a missing PATH entry and tells you to run
`studiofs upgrade`. Unmount volumes before updating. To uninstall, unmount,
[stop the dashboard](#before-you-replace-or-delete-studiofsexe), delete
`studiofs.exe` from `%LOCALAPPDATA%\Programs\StudioFS` and remove that folder from your user
Path. WinFsp, volumes, settings and cache stay in place.

The release files are not signed: the checksum protects only against a damaged download. If your
studio does not allow running scripts from the internet, use the manual download below.

## Install WinFSP first

Download and install **WinFSP 2026 (DLL version 2.2) or a later 2.x release** from the [official WinFSP repository’s releases page](https://github.com/winfsp/winfsp/releases). Earlier versions are not supported: WinFSP 2026 fixes deadlocks during cached writes and change notifications, and several security vulnerabilities. Install the final release, not a beta. Windows may ask for administrator privileges because this installs a file system driver. If the installer asks you to restart, do so before checking StudioFS. On a workstation with restricted permissions, ask an administrator to handle this step.

## Download StudioFS

Open the [StudioFS releases page](https://github.com/valandreev/studiofs-cli/releases) and download the **Windows x64** build. If it comes in an archive, extract it to a separate folder. Copy all release files to a StudioFS folder in your user profile:

```powershell
$studiofsBin = Join-Path $env:LOCALAPPDATA 'Programs\StudioFS'
New-Item -ItemType Directory -Force -Path $studiofsBin | Out-Null
Copy-Item 'C:\path\to\extracted\release\*' -Destination $studiofsBin -Recurse
& (Join-Path $studiofsBin 'studiofs.exe') --version
& (Join-Path $studiofsBin 'studiofs.exe') --help
```

In the `Copy-Item` command, replace `C:\path\to\extracted\release` with the path to the extracted release folder. If the release includes separate instructions, follow them. If you are replacing an older copy, [stop the dashboard](#before-you-replace-or-delete-studiofsexe) before you copy.

## Before you replace or delete studiofs.exe

Windows does not let you overwrite or delete `studiofs.exe` while it runs. From StudioFS 0.3.2 the [dashboard](22-settings-status-and-activity.md#the-dashboard-every-volume-on-one-page) keeps running after you unmount the last volume. Unmount all volumes first, then ask the dashboard to stop:

```powershell
$clientRoot = if ($env:STUDIOFS_CLIENT_ROOT) { $env:STUDIOFS_CLIENT_ROOT } else { Join-Path $env:USERPROFILE '.studiofs' }
Remove-Item -LiteralPath (Join-Path $clientRoot 'dashboard\service.json') -ErrorAction SilentlyContinue
Start-Sleep -Seconds 3
Get-Process studiofs -ErrorAction SilentlyContinue
```

This removes only the small file that names the running dashboard. The dashboard notices and closes by itself. Do not delete anything else in the `.studiofs` folder: it holds your volumes' local state. If the last command shows nothing, you can replace or delete the program. If it still shows a process, check for a volume that is still mounted. The dashboard starts again with the next mount or `studiofs dashboard`.

## Avoid typing the full path every time

In Windows Settings, search for **“Edit environment variables for your account”**, open the user **Path** variable, and add the folder returned by the `$studiofsBin` command. Add the folder itself, without `studiofs.exe`, and keep the existing entries. Changing the user Path does not require installing the application for all users.

Close PowerShell and open a new window. If a new tab in Windows Terminal still has the old environment, restart the entire Terminal. Now check:

```powershell
Get-Command studiofs
studiofs --version
studiofs --help
```

`Get-Command` shows which file will run. This helps when an older copy is still on the workstation. PowerShell also requires `.\` before the name of an application in the current folder: use `.\studiofs.exe --help` or the full path. For a path in quotes, use the call operator `&`, as in the example above.

## Permissions and first launch

After installing the driver, start working from a regular PowerShell session under the account used by your editing application. Do not automatically switch to “Run as administrator” whenever something fails: elevated and regular sessions may see mounted drives differently.

The account needs write access to StudioFS’s local state and cache folders. The cache also needs free space on a local drive. A protected system folder or network share is a poor choice for the first check. Access to S3 and PostgreSQL is controlled by separate credentials; Windows administrator privileges do not replace them.

If startup reports that a WinFSP DLL is missing, check its installation, the standard path, and the architecture match. If Windows blocks the downloaded file, verify its source and contact your administrator according to your studio’s rules. You do not need to change the PowerShell Execution Policy to run `studiofs.exe`—that setting is for scripts, not for installing a driver.

**If help opens, the client is ready to configure.**

---

[Contents](README.md) · [Українська](../uk/10-install-studiofs-on-windows.md) · [← Previous](09-check-your-infrastructure.md) · [Next →](11-install-studiofs-on-macos.md)
