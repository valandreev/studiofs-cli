# Keep active projects hot with RustFS

This workflow was tested on two writable Linux mounts with PostgreSQL and
Valkey, separately, using two local RustFS 1.1.0 endpoints. Windows and
macOS validation is pending. Unconfigured volumes keep ordinary reads and
writes. No extra tier requests run on each read.

## Prepare RustFS first

1. On the **unversioned source** in RustFS 1.1.0, configure a native remote
   S3 tier named `ARCH1242`. Give destination credentials only to RustFS.
   Choose storage that supports immediate reads through the original key.
2. Reserve `tier=move` for StudioFS. No other process may replace object
   tags on these keys. Enable one transition-only lifecycle rule with an
   **AND** filter for the exact volume payload prefix (for example
   `media/objects/`), that tag and object size greater than zero. Set
   transition days to **0** and storage class to `ARCH1242`. Check for
   overlapping rules. StudioFS checks the rule and never edits it.
3. Keep a separate backup. Never expire remote objects or delete their
   versions yourself. In a local probe, deleting the source also removed
   the exact destination version, leaving no versions or delete markers.
   A versioned destination is still managed by RustFS. Real B2 was not tested.

## Set policy on the mounted volume

Use the volume name and a relative path to avoid differences between
`/mnt/media`, `/Volumes/media` and `M:\`. The flag confirms the server version
and exclusive tag ownership. A mapping name alone cannot activate placement.
Check `hot_quota_bytes` first. A saved target activates automation as soon
as you enable the qualified mapping.

```sh
studiofs tier show media
studiofs tier configure media ARCH1242 --rustfs-1-1-0-tag tier=move
studiofs tier set media hot shoots/current --recursive
studiofs tier set media cold shoots/finished --recursive --dry-run
studiofs tier set media cold shoots/finished --recursive
studiofs tier show media shoots/finished/clip.mov --observe
```

A directory passes its policy to new children. Use `--recursive` for existing
entries. It preserves explicit choices below the selected root. Review
skipped and failed entries. Split a truncated walk into smaller directories.
`--observe` issues remote HEAD and GET requests for up to 16 published objects.

## Set a soft target

On a 7.6 TB system, a **6 TB** target gives a 5.4–6.6 TB operating band
(±10%). Use decimal bytes below. The CLI parses `6TB` as binary units.
The worker counts each distinct encoded payload once. This neither limits
writes nor guarantees physical free space. Above 6.6 TB it aims toward
5.7 TB when enough objects qualify. Below target it need not fill spare space.

```sh
studiofs tier configure media --hot-quota 6000000000000
studiofs tier reset media shoots/older --recursive
studiofs tier show media
```

The example resets a separate folder, `shoots/older`, to default eligibility. Use it only where
automatic selection is wanted, including older unclassified files. It does
not reverse a transition. Protected references or incomplete coverage may
prevent convergence.

**RustFS moves the bytes.** StudioFS tags eligible published objects.
Cold reads use the same paths and RustFS keys without waiting for restore.
They may cost more, take longer or fail during a provider outage. One scan
does not trigger recall. Repeated foreground reads can trigger native
`RestoreObject` for eligible chunks within budget. Explicit cold suppresses
demand recall. Hot intent protects future selection, but an accepted
transition can finish first. Hot policy or continuing demand can renew a
temporary restore. Permanent hot placement and actual expiry cleanup have
not been verified.

## Check progress or stop

In `tier show`, compare requested policy with `worker.phase`, `blocked` and
`valid_until_unix`. Use fresh `worker.hot_bytes` and `worker.remote_bytes`.
Pending and unknown bytes reserve room. Neither a queued transition nor an
elapsed restore deadline proves savings. A standby may show null counts.
Lost controller authority pauses dispatch. If only demand reporting fails,
manual hot recovery can continue. Recheck after service returns.

Dashboard shows desired and observed placement for the volume when the
local worker has fresh evidence. It also shows the sample time and, when
available, the restore deadline and reason for a pause. A standby or
disconnected mount has no current estimate. Volume totals cannot tell you
where an individual file is served. A synced file can be cold.

```sh
studiofs tier configure media --hot-quota off
studiofs tier configure media --disable
```

Use the first command to stop automatic selection and keep manual placement
active. The second disables the mapping and reconciliation while preserving
the target. StudioFS refuses to disable or change the mapping or its tag
while pending work or retained receipts depend on them. Neither command
cancels provider work already accepted.

[Contents](README.md) · [Українська](/docs/uk/rustfs-tiering/)
