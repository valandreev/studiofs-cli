# 12. Install StudioFS on Linux
> **Work in progress**

On Linux, StudioFS mounts storage through **FUSE3**. This component lets the program present files from S3 as an ordinary folder: your editing application sees a path to the media, while StudioFS takes care of retrieving and saving it.

In this chapter, we will prepare the system, download StudioFS, and check that it starts. Creating a volume and actually mounting the storage come in the next chapters. The folder for our future drive will be empty for now—that is normal; the media has not arrived yet.

## Install from the terminal

Install the distribution's FUSE3 and binutils packages first (see below). The tray and
its desktop integration are optional. **Before replacing a working copy, read both
Linux warnings below**, including the Ubuntu 24.04 worker limit change.

From the [official repository](https://github.com/valandreev/studiofs-cli), download and unpack
the source for a stable release containing the installer. Open its root folder in a terminal.
Keep the entire `tools` folder together. Use native Python 3.9+ and your regular account.
The installer downloads the newest stable GitHub package and checks both hashes and
the executable version. The files are unsigned. Stop if system policy blocks execution.

```sh
sh tools/install.sh
export PATH="$HOME/.local/bin:$PATH"
"$HOME/.local/bin/studiofs" --version
```

Add the export line to your shell profile to keep the PATH change. Rerunning checks the latest stable release.
If a newer release is available, the installer refuses to overwrite a different executable by default.
If PATH selects another copy, use the full path above or put the intended folder first in PATH.
Install any missing prerequisites listed above before retrying. Unmount before updating or uninstalling. To uninstall, delete only `~/.local/bin/studiofs`. Keep shared PATH entries,
drivers, configuration and caches. Manual download is an alternative.

On macOS and Linux the installer keeps an empty `.studiofs-install.lock` file beside
the executable to coordinate updates. You can delete it after uninstalling if no
installer is running.

**One-time Ubuntu 26.04 transition.** For a trusted source build of 0.3.0 only, skip
`studiofs upgrade` this time. Unmount first. Set `bin` to the actual installation folder,
confirm version 0.3.0 and `libfuse3.so.4`, then authorize replacement by hash. Wait for a
stable release with a matching ABI 4 package. Compare the final hash with the installer output.

The old updater selects ABI 3 even on ABI 4-only systems. This includes 0.3.0-dev builds.
Replace the placeholder with the SHA-256 previously verified for your trusted build.
Compare it with the current hash before running the executable. If it differs, stop.
If the build cannot run or its ABI is incompatible, keep it and use a separate empty
folder with `--dir` for a fresh install. Never switch a working installation’s ABI.

```sh
bin="$HOME/.local/bin"
verified_sha256=PREVIOUSLY_VERIFIED_SHA256
sha256sum "$bin/studiofs"
"$bin/studiofs" --version
readelf -dW "$bin/studiofs" | grep libfuse
sh tools/install.sh --dir "$bin" --replace-sha256 "$verified_sha256"
sha256sum "$bin/studiofs"
"$bin/studiofs" --version
```

## Which Linux distribution should I use?

**Ubuntu 24.04 breaking change — before upgrading.** A previous binary may
mount with `STUDIOFS_LINUX_FUSE_WORKER_THREADS` set. The Rocky-built ABI 3
package rejects that override at mount time even if `--version` succeeds.
Unset it in the launch environment only if limiting idle workers alone is
acceptable. Peak memory use can rise. If you need a hard worker cap, keep
the working binary or build locally with libfuse headers ≥ 3.12.

For ordinary updates use
`studiofs upgrade`.

Check `uname -m` (x86_64 or aarch64), `getconf GNU_LIBC_VERSION` and
`ldconfig -p | grep libfuse3`. Use the distribution default only for a
fresh installation.

For upgrades, run `readelf -dW /path/to/studiofs` (from `binutils`) with
the actual path of the working executable. Match its ELF `NEEDED` entry
(`libfuse3.so.3` or `libfuse3.so.4`) even if both libraries are installed.
Stop if the dependency is missing or ambiguous.

| System | Suffix | System requirements |
| --- | --- | --- |
| Rocky Linux 9.4+ (9.x), Ubuntu 24.04 | `-linux-gnu.tar.gz` | `libfuse3.so.3`, FUSE ≥ 3.10.2, glibc ≥ 2.34 |
| Ubuntu 26.04 | `-linux-gnu-fuse4.tar.gz` | `libfuse3.so.4`, FUSE ≥ 3.18.2, glibc ≥ 2.43 |

If the loader reports missing
`FUSE_*`, `GLIBC_*` or library errors, check the archive and install the
distribution's FUSE packages. Never symlink between ABIs. If verification
fails, keep the existing binary and download the matching files again.

Before replacing a working copy, verify the official archive with
`sha256sum -c <archive>.sha256`. Extract to an empty directory. Compare
`BUILD-INFO.json` (version, target and Linux requirements) with the selected
release and `sha256sum ./studiofs` with `binary_sha256`. Run
`LD_BIND_NOW=1 ./studiofs --version` and `./studiofs --help` there first.
Stop on any error. Install binutils for the updater's `readelf` checks.

You need administrator privileges to install system packages. Run StudioFS as your regular user.

## Installing system dependencies

### Ubuntu 24.04 / 26.04

Open a terminal and run:

```bash
sudo apt-get update
sudo apt-get install -y fuse3 binutils
```

These are system libraries and tools needed to run the program and mount FUSE3.

### Rocky Linux 9.4

The required packages come from the standard Rocky Linux repositories; EPEL and CRB are not needed.

```bash
sudo dnf install -y fuse3 fuse3-libs binutils
```

If a package cannot be found, first check repository availability and your system version. Do not replace FUSE3 with the older FUSE2: StudioFS uses version 3.

## System tray icon (version 0.2.1)

Starting with version 0.2.1, the StudioFS icon in the Linux tray uses the KSNI/StatusNotifierItem standard over your session D-Bus. GTK3, GLib, libxdo and AppIndicator libraries are no longer required for it.

* **Where the icon appears.** In compatible desktop environments, such as KDE Plasma. On GNOME, enable an AppIndicator/KStatusNotifierItem extension; tooltips may not be displayed there.
* If the tray service starts later or restarts, StudioFS registers the icon again.
* Without a compatible desktop environment or session bus, the volume mounts and works without a tray icon.
* If the tray helper gets stuck in D-Bus, it is forcibly stopped after two seconds; the mounted volume keeps working.
* An absent icon does not mean that synchronization has finished. Older 0.2.0 builds still require GTK and AppIndicator.

## Checking FUSE3

The checks are the same on both systems:

```bash
fusermount3 --version
ls -l /dev/fuse
```

The first command checks that the `fusermount3` utility is available. The second shows the kernel device used for mounting.

If `/dev/fuse` is missing on a regular Linux system, an administrator can try loading the module:

```bash
sudo modprobe fuse
```

Then check for the device again. In a container or restricted environment, installing packages alone is not enough: the host must provide access to `/dev/fuse` and allow FUSE mounts. On a managed server, its administrator needs to make that change.

## Downloading StudioFS

Open the [StudioFS releases page](https://github.com/valandreev/studiofs-cli/releases) and download the build for your system and architecture. Extract it if it is packaged in an archive. In the `install` command, replace `/path/to/studiofs` with the path to the downloaded executable:

```bash
mkdir -p "$HOME/.local/bin"
install -m 755 "/path/to/studiofs" "$HOME/.local/bin/studiofs"
export PATH="$HOME/.local/bin:$PATH"
studiofs --version
studiofs --help
```

The `export` command applies to the current terminal. To keep the path after closing it, add this line to your shell's configuration file if it is not already there. For Bash, this is usually `~/.bashrc`. Then open a new terminal and run `studiofs --version` again.

If you have installed StudioFS before, check which file is being launched:

```bash
command -v studiofs
```

In this example, we expect the path to `studiofs` in your `.local/bin` folder. A different path may mean that the terminal finds an older copy before the new one.

## Preparing a mount folder

Create `/mnt/StudioFS` and give it to your user so StudioFS can create mount points inside it:

```bash
sudo mkdir -p /mnt/StudioFS
sudo chown "$(id -un):$(id -gn)" /mnt/StudioFS
ls -ld /mnt/StudioFS
```

For a volume named `studio`, the actual mount point will be `/mnt/StudioFS/studio`: StudioFS appends the volume name to the directory you provide. Do not put media in it before mounting: ordinary local files will not automatically become volume files, and once the file system is mounted, it will hide the folder's existing contents.

Run StudioFS as the same user who will work with the media. There is no need to make the folder accessible to everyone with `chmod 777` or run the program through `sudo` to get past an unexplained access error. First check the folder's owner and access to `/dev/fuse`. These examples prepare a mount for your user; access from other accounts requires a separate permissions check.

## If something will not start

* **A system library is missing.** Make sure you installed the system packages listed above.
* **`studiofs: command not found`.** Run the file by its full path, `"$HOME/.local/bin/studiofs" --version`, and check your `PATH` settings.
* **A FUSE access error.** Check that `/dev/fuse` exists, its permissions, and any restrictions imposed by the environment. In a container, this is often a host configuration issue.

Successful `--version` and `--help` commands mean that the command-line program starts. They do not yet test a file system mount, PostgreSQL, or S3. We will check those when creating and mounting the first volume.

## What is next?

We now have the program, FUSE3, and a place for our future drive. In the next chapter, we will create the first volume with `studiofs init` and bring the PostgreSQL and S3 services prepared earlier together into one working storage system.

---

[Contents](README.md) · [Українська](../uk/12-install-studiofs-on-linux.md) · [← Previous](11-install-studiofs-on-macos.md) · [Next →](13-create-your-first-volume-studiofs-init.md)
