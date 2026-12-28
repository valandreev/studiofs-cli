# Mounted manual policy preview

Use an authenticated running mount with the tier request extension to diagnostics v7.
A bare target selects a volume and accepts a relative subpath. Use an absolute
path or a path starting with `./` to select a path inside a mount, as with
`find`. Older mounts can reject the extension. The CLI never opens metadata
or falls back to an offline edit.

```sh
studiofs tier configure media archive --dry-run
studiofs tier configure media archive
studiofs tier set media hot shoots/keep
studiofs tier set media cold shoots --recursive --dry-run
studiofs tier set media cold shoots --recursive
studiofs tier show media shoots --recursive --observe
studiofs tier reset media shoots
studiofs tier configure media --disable
```

The volume mapping is an operator label. Configuring it grants no storage
capabilities. Cold selects that label. Changing or disabling the mapping
leaves prior selections in place. A mismatched selection protects the object.
Hot protects a reference and does not recall data. Reset returns to the volume
default. New tracked entries capture directory policy at creation or first
scratch promotion. Existing children only change with explicit recursion.
Hard links share policy. Recursion preserves explicit descendants and does
not follow symbolic links. A directly targeted selection replaces the prior one.

Each request returns JSON so plans and observations preserve null values and
can be compared across runs. Check the requested operation, current choice,
revision, planned and committed changes, protected selections, skipped entries
and failures. The live walk includes the root and counts aliases. It defaults
to 128 names with a maximum of 512 via `--node-budget`. A truncated walk makes
no policy changes and exits 5. Split large scopes by directory. A batch commits
one inode at a time. Ctrl+C closes the connection and stops new work when
the mount observes disconnect. An in-flight commit can finish. Inspect with
`show`, then repeat the same command to revalidate and skip matching selections.
Concurrent edits may change scope. A failed commit stops the batch and exits 1.

Only `show --observe` issues object requests. It can incur remote costs.
It checks up to 16 distinct published objects within 30 seconds using
original-key HEAD and authenticated, checksum-verified GET. It rejects
ambiguous key layouts. Encoded bytes count distinct verified objects in the
visible selection, including protected references. They do not measure disk
use. Missing class evidence stays unknown. Restore headers and class counts
are separate. Incomplete observation leaves encoded bytes null and exits 1.

**Movement remains unsupported.** A visible selection cannot prove the absence
of protective references elsewhere, including retained snapshots. No tag,
class, lifecycle rule, restore request, or payload is changed. Exact local
residency, expiry reclamation and hot bytes remain unknown. Automatic placement
is disabled. See [ADR 0023](adr/0023-manual-tier-policy.md).

## Save a planning target

```sh
studiofs tier configure media --hot-quota 6000000000000 --dry-run
studiofs tier configure media --hot-quota 6000000000000
studiofs tier show media
studiofs tier configure media --hot-quota off
```

This optional shared setting records intent only. The example is exactly 6 TB
decimal. As with logical quota, suffixes such as `6T` and `6TB` use powers of
1024. Use a positive byte count or `off` to clear it. Apply one volume change
at a time. `--disable` affects the mapping alone. Mapping changes preserve
the target and target changes preserve the mapping. Either invalidates an
earlier coordination claim. Dry runs return the current value and planned
change count. Other clients see updates after metadata sync.

`hot_quota_bytes` is the saved target or null. `hot_bytes` remains null because
complete, fresh residency is unavailable. `automatic_placement` is false.
The target does not limit writes, change logical quota, collect heat, reserve
disk space or start movement. A future automation feature would need separate
explicit activation. See the [controller and provider evidence](sfs-1251-protection.md).
