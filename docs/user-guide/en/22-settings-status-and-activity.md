# 22. Settings, Status and Activity
> **Work in progress**

StudioFS usually works alongside your editing software: you open files while it reads data, maintains a cache, and sends changes in the background. But sometimes you want to know: what is happening now, is there enough space, and why did the same clip open faster yesterday?

Three commands help with that: `settings` shows saved settings, `status` shows the state of a particular volume, and `perf` shows a mounted drive's activity over time. An icon in the system tray or menu bar lets you watch synchronization without keeping a terminal open. Let us see which questions each one can answer.

## Settings: what is saved for the next mount

Start with:

```bash
studiofs settings
```

This shows the default mount point, cache directory and size, and read settings. `<unset>` means that no value has been saved for that setting. Unless configured otherwise, the disk cache budget is `100GB`; StudioFS chooses how to manage that budget automatically.

`settings` shows **saved values for future `mount` commands**, rather than the complete configuration of an already mounted drive. For example, you may have explicitly chosen a different cache size when mounting it.

Suppose you decide to give the cache 200 GB on a local SSD. On Windows, that might look like this:

```powershell
studiofs settings --cache-dir "D:\StudioFS-cache" --cache-size 200GB
```

On macOS or Linux, choose a local directory of your own, for example:

```bash
studiofs settings --cache-dir "$HOME/StudioFS-cache" --cache-size 200GB
```

The command saves the settings in `config.toml` and prints its path. The usual locations are:

| System | Settings file |
|---|---|
| Windows | `%APPDATA%\studiofs\config.toml` |
| macOS | `~/Library/Application Support/studiofs/config.toml` |
| Linux | `~/.config/studiofs/config.toml` |

Changing these values does not reconfigure an existing mount or move the old cache to the new directory. To apply them, finish working with the files and remount the volume.

For the cache directory and size, explicit `mount` options take priority over saved values, which take priority over defaults. If no directory is specified, StudioFS uses `<meta-dir>/cache`, usually at `~/.studiofs/meta/<volume-name>/cache`. Within the base directory, each volume's cache lives separately under its UUID.

On macOS and Linux, you can also save a default mount point:

```bash
studiofs settings --mount-point /mnt/StudioFS
```

## Disk cache and memory are different resources

A larger cache helps reopen previously read media without downloading it from S3 again. It also participates in handling written data locally. However, `--cache-size` does not increase the volume's capacity or reserve the entire specified amount of disk space in advance. Leave free space for the operating system, applications, and their temporary files. A completely full SSD rarely gets faster just because we remain optimistic.

## Volume status: read the snapshot and its warnings together

In these examples, `projectfs` is your volume's name:

```bash
studiofs status projectfs
studiofs status projectfs --verbose
```

For example, after a local sync while metadata publication is still pending, the first lines can look like this.

```text
Local durability: observed (accepted writes: observed)
Shared publication (Valkey / Redis-compatible): pending
Next: keep the mount running and refresh status
Sample: live, age 250 ms, fresh
```

An accepted write can still be in memory. `observed` records activity and gives no guarantee for a particular file. Even after an S3 upload finishes, PostgreSQL or Valkey may still need to publish the change. Only `synchronized at sample time` confirms this mount’s outbound work at that instant. Catch-up describes incoming changes on this mount. Other computers may still be behind.

When the mounted process holds the local database open, `status` reports `busy (mounted)` and reads diagnostics from that process. This is normal for an active mount. Use `--verbose` for detailed write metrics when available.

If metadata is busy and mount diagnostics are unavailable, StudioFS cannot verify the volume UUID. Even with `--verbose`, it skips cached details to avoid showing another volume’s data.

If you use a custom cache directory, pass **the same base directory** you used when mounting:

```powershell
studiofs status projectfs --cache-dir "D:\StudioFS-cache" --verbose
```

Without `--cache-dir`, the current `status` command looks for the cache in `<meta-dir>/cache`, even if a different path is saved in `settings`. Do not append the UUID to the option: the command finds the volume's directory itself.

In the `Local Cache` section, distinguish these fields:

* `Usage bytes` — the accounted size of local cache data.
* `Dirty bytes` — the amount of data still marked as unfinished local changes.
* `Evictable bytes` — the amount of data the cache can evict.
* `Pending uploads` — the number of local objects awaiting upload, rather than the number of files in your project.

`Runtime readiness: ready` in this section refers to the local cache layout. It **does not confirm** that all changes have reached S3, that another computer has received them, or that you can power off. Likewise, `Reconcile needed: no` is not a general certificate of synchronization.

If the volume is stopped, diagnostics are unreachable, or the sample is stale, keep the cache and check the mount and clock before refreshing status. Cached write metrics show their own age under `--verbose`. Neither those metrics nor a zero queue prove publication. An unavailable cache index gives unknown counts. Use `--verbose` for detailed sync and cache information. For PostgreSQL this also requests the remote metadata size with a timeout.

## Check a file or folder

When your CLI and mounted process support path diagnostics, you can check a single clip even while the volume is busy with other uploads. Use a path relative to the named volume's root, or give the full path inside the mount.

```bash
studiofs status projectfs --path SH010/review/v03/SH010_v03.mp4
studiofs status --path /mnt/StudioFS/projectfs/SH010/review/v03 --recursive --json
```

Both `status --path` and `wait-synced` need a live mount. Neither can answer from an offline cache. Without `--path`, `status` still reports on the volume.

| State | What this mount knows |
|---|---|
| `local` | Writes, uploads or metadata changes still need publication. The special detail `local-only` marks an excluded path. |
| `synced` | At the time of the check, this mount confirmed publication of the data and shared metadata. Other computers may still be catching up. |
| `error` | An upload failure persists for this file. Check the reported error before handing it off. |
| `unknown` | The mount lacks enough reliable information to confirm publication. Check the mount and try again. |

Read the state even when the command exits successfully. `logical_bytes` is the size you see here. `pending_bytes` counts dirty and queued payload data. **Zero pending bytes can still mean metadata is waiting.** Unavailable counts appear as `unknown` in text and `null` in JSON. `cached_bytes` counts whole cached objects, including objects shared with other files. Adding these values can overstate disk use.

A folder alone reports its own metadata. Add `--recursive` for totals and up to 20 entries whose state is other than `synced`. Add `--all` to list every visited entry, including published files. The walk counts hard-linked names separately but counts their data and state once. It does not follow symlinks. Scratch, ignored and trash subtrees are skipped.

In JSON, `omitted` counts additional entries hidden by the display limit. A different limit applies to the walk itself. If `truncated` is true, the totals are partial and the overall state is `unknown`. Try a smaller folder. Check `skipped` for exclusions even when the walk completes.

## Wait for publication

```powershell
studiofs wait-synced "Z:\SH010\review\v03" --timeout 2m --json
```

The wait captures the file versions and metadata work at the start. Folders include their tracked contents automatically. Earlier metadata work elsewhere on the volume can delay the result. New files and later independent writes do not extend the wait. The wait follows a file through a rename. If the file is deleted before publication, it may have no remaining work. Always verify the expected files separately.

Use `--timeout` to bound the whole wait. Active waits can run longer than five minutes. The mount discards a snapshot after five minutes of inactivity. If that happens, the command stops without starting over. With `--json`, standard output contains one final result. Progress and warnings go to standard error.

The command leaves unflushed data in open handles out of the snapshot and warns about those handles on standard error. It never flushes them. Close writers first. A successful wait cannot tell you that a colleague has caught up or replace an [orderly unmount](17-unplug-safely-studiofs-umount.md).

| Wait exit code | What to do |
|---|---|
| 0 | The mount confirmed completion of the captured publication work. Check exclusions and warnings before handing it off. |
| 1 | Read the error, for example an unsupported mount or expired snapshot. A new invocation captures a new snapshot. |
| 2 | The wait or snapshot capture timed out. Check progress and service availability. |
| 3 | The volume is unmounted or the mount went away. Check the mount before retrying. |
| 4 | A captured file has a persistent upload error. Investigate the failure. |
| 5 | The snapshot exceeded the entry budget. Check a smaller subtree or raise a budget you lowered. |

See [how to hand off a review export](19-sync-bad-wi-fi-and-other-surprises.md#hand-off-a-review-export) for a two-file example.

## Read status by attribute name

On Linux FUSE and macFUSE, request `user.studiofs.sync_state` for the same four states. Read `user.studiofs.logical_bytes`, `user.studiofs.pending_bytes` and `user.studiofs.cached_bytes` for decimal counts or `unknown`. These read-only names are hidden from attribute listings. See the [Linux and macOS commands](../../platform-bridges.md#per-inode-status-on-linux-fuse-and-macfuse) for examples.

Directory attributes describe the directory itself. Use `studiofs status --path <absolute-folder-path> --recursive` for a subtree. On Windows, use the CLI for both files and folders.

## When status cannot explain a warning

Use `studiofs status projectfs` to check the age of the sample, local durability and shared publication. For a broader check, run `studiofs doctor projectfs`. Doctor checks the driver, local storage, free space and synchronization evidence. It also checks the configured metadata service and S3 when it can read the configuration.

Use `studiofs doctor projectfs --local-only` to skip service probes and DNS. Read the suggested action for each check. A skipped check gives no evidence, and an unknown result leaves a question open. Neither command repairs the volume. Doctor saves a file only with `--report`. See [how to review a support report](29-logs-diagnostics-and-asking-for-help.md).

## The dashboard: every volume on one page

Starting with StudioFS 0.3.2, mounting a volume also starts the dashboard. It does not open your browser. If the dashboard cannot start, the volume works as usual. Open the page with one command, which needs no volume name:

```bash
studiofs dashboard
```

The command starts the dashboard, or finds the one that is already running, prints its local address and tries to open it in your browser. If no browser opens, copy the address into a browser on the same computer. The address is normally `http://127.0.0.1:11515/`. If another program uses that port, the command shows a different one.

You can also choose **Open Dashboard** in the menu of the StudioFS icon, if your desktop shows that icon. On Windows, right-click the icon for the menu, or double-click it to open the dashboard at once. It is the same page for all volumes.

There is one dashboard for all volumes. It stays available while at least one of them is mounted. After you unmount the last one, it stops by itself after eight hours without use. You can also start it with no volume mounted. If the page says that it cannot reach the dashboard service, run `studiofs dashboard` again and use the address it prints.

The dashboard is a page in your browser that shows every volume known to this computer, including those that are not mounted. It is served by StudioFS on this computer and cannot be opened from another one. There is no login. Other people signed in to the same computer can also open it and see volume names and mount points.

The page only shows status. It cannot mount, unmount or repair anything. It updates about every two seconds while its tab is visible.

Each volume has one of these states:

| Status | Meaning |
|---|---|
| Mounted | The mount answered the last check. Its work may still be waiting for publication. |
| Starting | The mount process is running, but the drive is not ready yet. |
| Degraded | The mount works, but the check found a problem. Follow “Next action”. |
| Mount failed | The mount process reported a failure. |
| Disconnected | The volume is known here but not mounted. The page cannot tell whether all its work is published. |
| Unknown | There is no current, consistent answer. This is not a sign that everything is fine. |

Read these two lines separately:

* **Local data** describes writes accepted on this computer and their sync to the local disk. An accepted write can still be in memory.
* **Published** describes the work of this mount in shared storage. Only `Synchronized at last check` confirms that everything was published, and only at that moment. Other computers can still be behind.

Below them are the time of the last successful check and the next action. For a mounted volume you also see recent errors, cache use, metadata synchronization, and uploads and downloads. If the cache is in its default location, the page warns when less than 10% of that disk is free. For a custom cache directory, free space is `Unknown` and there is no warning, so check that disk yourself. `Unknown` means that the mount did not report a value. It never means zero.

* **Cache** shows how much space the cache uses, how much is not uploaded yet and how much can be evicted. Pinned data cannot be evicted now because it is not uploaded, is in use or is local scratch. If the disk is low on space, free space outside the StudioFS cache. Do not delete the cache; it may hold unpublished writes.
* **Activity in the last minute** shows upload and download speed while the page is open. An object counts when it is complete, so a large file can appear as a single peak. Reloading the page starts the history again.
* **Metadata sync** shows how far this computer is behind the shared volume and when it last synchronized. It works the same way for PostgreSQL and for Valkey or Redis.

`(last known)` marks older evidence. If the page loses contact with StudioFS, every volume becomes `Unknown` until a new report arrives. The current speed returns with the second new report. Do not delete the local cache because of an unknown status.

## Activity: what is changing right now

`perf` takes a **mount point**, rather than a volume name. On Windows:

```powershell
studiofs perf Z: --interval 1000 --count 10
```

On macOS or Linux, pass the actual path of the mounted volume:

```bash
studiofs perf /mnt/StudioFS/projectfs --interval 1000 --count 10
```

The interval is in milliseconds; this produces ten interval samples roughly one second apart. Without `--count`, the view continues until you interrupt it with `Ctrl+C`; that stops observation, rather than unmounting the drive.

The table includes metrics for resource usage, filesystem operations, metadata, cache, and object storage. Watch it first while idle, then open a large clip and open it again. The first read may access S3, while the next may use data already fetched. The operating system's cache also affects the result, so one fast attempt does not prove you have found the perfect settings.

For more detail, use `--verbosity verbose`; notice that this is different from the `--verbose` flag used by `status`. To record a short report for investigating a problem:

```powershell
studiofs perf Z: --interval 1000 --count 10 --json-lines > studiofs-perf.jsonl
```

`--json-lines` writes a separate JSON line for each sample. The `--json` alternative produces one array and requires `--count`. If statistics are unavailable, check that you specified the actual mounted StudioFS drive; a message about unavailable metrics does not mean there is no activity.

## The synchronization icon: handy, but read the tooltip

StudioFS automatically tries to show an indicator in the Windows or Linux system tray or the macOS menu bar. Starting with version 0.3.2, there is one icon for all mounted volumes. It appears after you mount the first one and disappears after you unmount the last. Whether it is visible depends on the graphical environment; no separate option is needed to enable it. If the indicator is missing, use the available command-line metrics.

A red pulse means that changes accepted by at least one volume still need synchronization. This may involve writer data, staged or retrying uploads, file-version publication, or metadata acknowledgement. Finishing the upload of one object does not finish all of that work.

An animated blue-and-yellow flag appears when a fresh check confirms remote completion of the data and metadata accepted by every mounted volume. Ordinary reads and prefetching do not themselves mean that you have outgoing changes. During startup, or when diagnostics are lost or become stale, the indicator cannot confirm completion and is white; hover over it and read the tooltip.

The tooltip starts with the state of all volumes. Below it is a line for each mounted volume with its name, its state and, when it is known, how much is left to upload. Volumes that need attention come first. Volumes that are not mounted are shown only in the dashboard.

The tooltip also names the reason when there is one. `offline` means the metadata service is unreachable: check the network or VPN. `retrying uploads` means uploads are being repeated: check the network and S3 access. `catching up` means this computer is still applying other people's changes, so just wait. For `sync blocked`, `sync failed`, or `sync error`, keep the cache and run `studiofs status`. For `status stale` or `status unavailable`, check that the drive responds and the computer's clock is correct.

Even `safe to shut down` describes the moment of the check. An open application may immediately write something else. Before powering off, close applications that use the volume and perform a normal [unmount](17-unplug-safely-studiofs-umount.md). The flag does not replace that procedure or prove that another computer has already applied the changes to its local state.

## When to intervene

While copying large media files, a growing queue and a red pulse are expected. After writing finishes, and with the network available, work should gradually progress. Look at several observations: a single number does not show which way things are moving.

If the queue does not shrink for a long time after writing stops, errors keep recurring, or space runs short, check free space on the cache disk, network and VPN access, and the availability of S3 and your metadata service (PostgreSQL or Valkey). Record when the problem occurred and the action that triggered it, and save an available `status --verbose` report or a short `perf` recording. Before sharing reports, check them for private addresses and paths.

Do not try to cure an unexplained state by deleting the cache or recreating the volume. First determine what has stalled: reading, uploading data, or synchronizing metadata. That is much more useful than immediately increasing every number in the settings.

---

[Contents](README.md) · [Українська](../uk/22-settings-status-and-activity.md) · [← Previous](21-two-people-one-file-collaboration-and-conflicts.md) · [Next →](23-deleting-files-there-is-no-magic-trash-can.md)
