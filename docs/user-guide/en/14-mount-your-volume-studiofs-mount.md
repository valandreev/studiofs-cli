# 14. Mount Your Volume — studiofs mount
> **Work in progress**

The volume is ready, but your editing application does not yet know where to find the media. Let us mount it in your computer's file system: in Windows it will appear as a drive with a letter, and on macOS or Linux as a folder. That is what `studiofs mount` does.

## Access to a shared volume

Each time you mount, PostgreSQL or Valkey must be reachable and allow your
account to read the volume metadata. If the controller is unavailable, restore
connectivity and try again. A saved mount or local cache cannot bypass this check.

A temporary outage leaves an already mounted drive available. StudioFS checks
access every 15 seconds. It unmounts the drive only if the controller rejects
your sign-in during this check or denies access to the volume's identifier.
If the controller blocks notifications, StudioFS keeps polling for changes.
A denied command or failed publication also leaves the drive mounted.

Keep the local metadata and cache. After the administrator restores access,
mount again on the same computer with the same client root to resume
publishing pending changes.

## Windows: choosing an available drive letter

Open PowerShell and run:

```powershell
studiofs mount myvolume Z:
```

`myvolume` is the volume name, and `Z:` is where applications will see it. Choose a letter that another drive or network connection is not already using. If `Z:` is taken, you could use `S:`, for example.

**On Windows, you must supply the drive letter explicitly.** For this command, a path such as `C:\Projects` cannot replace a drive letter. The volume name is not appended to `Z:`: the root of the mounted file space will be `Z:\`.

Open File Explorer and go to `Z:\`. A new volume may be empty—that is normal. It is not supposed to come with someone else's finished commercial, tempting as that might be as a starting point.

## macOS and Linux: choosing a folder

On macOS, use the `/Volumes/Studiofs` directory prepared in the previous chapter:

```bash
studiofs mount myvolume /Volumes/Studiofs
```

StudioFS appends the volume name to the supplied path unless its last component already matches that name. The actual mount point will be **`/Volumes/Studiofs/myvolume`**. On Linux, use the `/mnt/StudioFS` directory prepared in [Chapter 12](12-install-studiofs-on-linux.md):

```bash
studiofs mount myvolume /mnt/StudioFS
```

Both commands create a mount point using the volume name. Run the command for your system.

StudioFS tries to create the required directories itself. Choose a dedicated mount folder without your working files in it. On macOS, make sure you have write access to `/Volumes/Studiofs`; chapter 11 explains how to set it up. On Linux, use a folder your user can access.

On Linux, only the user who started the mount can open it by default; even `root` and services running under another account are refused. If another local account must reach the files (for example, a render daemon or a Samba share), add `--allow-other`. Ordinary file permissions still apply to those users. Unless you mount as `root`, the line `user_allow_other` must be present in `/etc/fuse.conf`; otherwise StudioFS stops with an error naming that line. To make it the default, run `studiofs settings --allow-other`; `--allow-other=false` turns it off again.

On macOS, open Finder, press **⌘⇧G**, and enter `/Volumes/Studiofs/myvolume`. On Linux, open `/mnt/StudioFS/myvolume` in your file manager. The systems use different software: macOS uses macFUSE, and Linux uses libfuse3.

## Why has the terminal not returned to the prompt?

Because it is keeping the mount running. By default, `mount` runs **in the foreground**: the process stays active and keeps the terminal occupied. While it is running, open another terminal window or a file manager to check the drive.

You can also request this mode explicitly:

```powershell
studiofs mount myvolume Z: --foreground
```

On macOS or Linux, supply your path instead of `Z:`. This mode is useful for the first launch because you can see any problems immediately. Do not close the window expecting the drive to stay mounted.

For everyday work, there is **background mode**:

```powershell
studiofs mount myvolume Z: -d
```

On macOS:

```bash
studiofs mount myvolume /Volumes/Studiofs -d
```

On Linux:

```bash
studiofs mount myvolume /mnt/StudioFS -d
```

`-d` is short for `--detach`. StudioFS starts a separate process, leaving you free to use the terminal again. You cannot pass `--foreground` and `--detach` together.

The command returns once the volume accepts writes, usually within a second or two. If synchronization with the server takes longer than 10 seconds, the command returns anyway and says that write access is pending. Until then you can read files, but creating or changing them fails with "Permission denied".

Background mode does not install a system service or configure automatic mounting after a reboot. Background process logs are stored in the `logs` directory under the client root, which defaults to `~/.studiofs/logs/`.

## Checking that you are looking at the volume

After launch, open the drive or folder and look at its contents. In a second terminal, you can run:

```powershell
Get-ChildItem Z:\
```

On macOS:

```bash
ls -la /Volumes/Studiofs/myvolume
```

On Linux:

```bash
ls -la /mnt/StudioFS/myvolume
```

To check writing, use File Explorer or your file manager to create a folder called `mount-check`, confirm that it appears, and delete it. An empty volume will be empty again afterward. If you deliberately mounted it with `--read-only`, creating the folder should be denied—that is the expected behavior.

On macOS and Linux, **the existence of a directory alone does not prove that the volume is mounted**: the directory may remain after unmounting. Make sure startup completed without an error and the mount process is still running. If the terminal reported a failed launch, do not start copying media into that folder: it could end up in an ordinary local directory.

## Saving a file and sharing it with the team happen separately

When an application saves a file to the mounted volume, StudioFS first accepts the changes locally. They are available immediately on that same mount. The contents are uploaded to S3 and shared metadata is published in the background; other computers see the result after synchronization.

So closing a file, saving successfully, or seeing the `mount-check` folder **does not confirm that publication for your colleagues is complete**. Do not turn off the computer straight after a large export just because your editing application has closed its progress window.

When a graphical environment is available, StudioFS automatically tries to show one indicator for all mounted volumes in the system tray or menu bar. The current implementation provides this for Windows, macOS, and Linux; whether it is actually visible depends on the graphical environment. You do not need a separate `--tray` option for `mount`. If the graphical indicator is unavailable, the mount can work through the command line.

A red pulse means local changes on at least one volume still need synchronization. An animated blue-and-yellow flag appears after confirmation that accepted changes and metadata of all mounted volumes have finished transferring. A missing indicator or stale status confirms no such thing. Even after confirmation, an application can write something else.

`--detach` alone does not guarantee that an indicator will appear. A background mount does not require one to work. The indicator stays until you unmount the last volume.

## Finishing your first session

Close applications that are using the volume. For a foreground mount, press **Ctrl+C** in its terminal and wait for the process to finish.

A background mount is stopped with a separate command. On Windows:

```powershell
studiofs umount Z:
```

On macOS, pass **the actual path, including the volume name**:

```bash
studiofs umount /Volumes/Studiofs/myvolume
```

On Linux:

```bash
studiofs umount /mnt/StudioFS/myvolume
```

Wait for the command to finish. We will cover unmounting and shutdown in more detail in a separate chapter; forcibly terminating the process should not become your usual way of removing the drive.

You now have a path to the shared file space that your applications can use. In the next chapter, we will put our first files there and check their journey from a local save to the cloud.

---

[Contents](README.md) · [Українська](../uk/14-mount-your-volume-studiofs-mount.md) · [← Previous](13-create-your-first-volume-studiofs-init.md) · [Next →](15-your-first-files-in-the-cloud.md)
