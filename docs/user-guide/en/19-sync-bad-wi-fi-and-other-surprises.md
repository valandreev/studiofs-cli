# 19. Sync, Bad Wi-Fi, and Other Surprises
> **Work in progress**

Synchronization in StudioFS runs automatically in the background. For ordinary work, you do not need to run a separate command, select files to transfer, or configure synchronization manually. StudioFS sends file contents to S3 and publishes metadata changes through PostgreSQL when those services are available.

## When will a colleague see the changes?

Usually, changes appear for your colleague almost immediately: StudioFS synchronizes them automatically in the background. A large amount of data or an unstable connection may add a delay, but you still do not need to start synchronization manually.

## Hand off a review export

Suppose you are sending shot SH010 for review. In this fictional example, you have mounted `projectfs` at `/mnt/StudioFS/projectfs`. The steps below require a CLI and mount that support [path status and publication waits](22-settings-status-and-activity.md#check-a-file-or-folder).

1. Let the exporter finish successfully. Close the programs writing the movie and its metadata. Waiting for publication cannot finish an export or flush an open writer's buffers.
2. Check that `SH010/review/v03/` contains the finished `SH010_v03.mp4` and its matching `SH010_v03.meta.json`. Open the clip and check the sidecar's shot and version. Make sure both files are tracked. Keep this folder unchanged during the handoff.
3. On the exporting computer, check both names in the listing. Stop if the walk is truncated or either file is missing or marked `local-only`.

```bash
folder=/mnt/StudioFS/projectfs/SH010/review/v03
studiofs status --path "$folder" --recursive --all
```

Then run this Bash script on the same computer. It checks that both files still exist and gives publication two minutes.

```bash
folder=/mnt/StudioFS/projectfs/SH010/review/v03
set -e
test -f "$folder/SH010_v03.mp4"
test -f "$folder/SH010_v03.meta.json"
studiofs wait-synced "$folder" --timeout 2m
echo "Check warnings and skipped entries before notifying the reviewer."
```

**Only exit 0 from `wait-synced` lets the publisher advance.** Stop if either file is missing or excluded, or if the wait warns about unflushed data. Resolve the problem, check the files and run a new wait. In this script, `set -e` stops execution if a file check or the wait fails.

Publication of a folder is not atomic. The reviewer may see one file first. Even after a successful wait, have them check **their own mount** for both exact filenames in `SH010/review/v03/` and verify the clip and matching metadata before starting review. Put a later export in `v04/` so the reviewer can still identify the version you handed off.

## If the connection goes down

Files already downloaded to the cache may remain available, but parts that are not local cannot be fetched without access to storage. Changes that have not been sent will wait for the connection to return, after which StudioFS will resume synchronization automatically. This is not a guarantee of full offline operation; if too many changes accumulate or there is not enough space, new writes may slow down.

Do not delete the cache or local metadata database to “fix” synchronization, and do not initialize the volume again. They may contain changes that have not yet reached shared storage.

## If changes take a long time to appear

Check access to the network, S3, and PostgreSQL. For diagnostics, you can view the volume status with `studiofs status myvolume`. It reports status, but does not start or speed up synchronization. Before handing work over, check the required version on the recipient's computer.

In the next chapter, we will take a closer look at the StudioFS local cache.

---

[Contents](README.md) · [Українська](../uk/19-sync-bad-wi-fi-and-other-surprises.md) · [← Previous](18-studiofs-workloads.md) · [Next →](20-cache-why-is-the-cloud-using-my-ssd.md)
