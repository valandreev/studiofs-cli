# Mounted tier policy

Operator walkthroughs in [English](user-guide/en/rustfs-tiering.md) and [Українська](user-guide/uk/rustfs-tiering.md).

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
Hot protects a reference. A qualified worker can request temporary recall. Reset returns to the volume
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

Among foreground tier commands only `show --observe` issues object requests. It can incur remote costs.
It checks up to 16 distinct published objects within 30 seconds using
original-key HEAD and authenticated, checksum-verified GET. It rejects
ambiguous key layouts. Encoded bytes count distinct verified objects in the
visible selection, including protected references. They do not measure disk
use. Missing class evidence stays unknown. Restore headers and class counts
are separate. Incomplete observation leaves encoded bytes null and exits 1.

## Opt into RustFS placement on writable shared mounts

The default CLI build includes `shared-demand` on Linux, macOS and Windows.
Automatic placement was tested on writable mounts on all three platforms
with PostgreSQL and Valkey.

On a writable shared mount, first provision an unversioned RustFS 1.1.0
source with a native tier named ARCH1242. Reserve one tag exclusively for
StudioFS. The enabled lifecycle rule must match the exact canonical object
prefix (for example `media/objects/`), this tag and size greater than zero,
with a day-zero transition to that tier. Do not allow competing writers of
the tag set or overlapping rules. The worker checks versioning and the rule.
The operator attests the server version and exclusive access to the tag.

```sh
studiofs tier configure media ARCH1242 --rustfs-1-1-0-tag tier=move
studiofs tier set media cold shoots/finished --recursive
studiofs tier set media hot shoots/current --recursive
```

This enables manual placement, including matching prior selections. Only
RustFS moves object bytes. StudioFS changes the reserved tag and requests
native temporary restores on the original key. It never edits lifecycle.
The provider-managed destination is not an independent archive. Deleting
a source can remove its remote version. Do not configure automatic expiry or remove remote versions manually. See the [versioned destination probe](sfs-1242-provider-qualification.md#versioned-destination-probe).
A late hot request can race a dispatched transition. Removing the tag does
not cancel it or return bytes. Reads continue through RustFS. The worker
reconciles and can restore or renew when observed state and budget permit.
StudioFS refuses to disable or replace an attested mapping or its tag while
a pending operation or a retained receipt depends on it. Repeating the exact
mapping and tag is safe. Use `--hot-quota off` to stop automatic selection
while keeping reconciliation available. A successful `--disable` stops
reconciliation and preserves the target.

## Enable a soft logical target

```sh
studiofs tier configure media --hot-quota 6000000000000 --dry-run
studiofs tier configure media --hot-quota 6000000000000
studiofs tier show media
studiofs tier configure media --hot-quota off
```

With the qualified mapping, this enables background placement and shared foreground demand. The example is exactly 6 TB
decimal. As with logical quota, suffixes such as `6T` and `6TB` use powers of
1024. Use a positive byte count or `off` to clear it. Apply one volume change
at a time. `--disable` affects the mapping alone. Mapping changes preserve
the target and target changes preserve the mapping. Either invalidates an
earlier coordination claim. Dry runs return the current value and planned
change count. Other clients see updates after metadata sync.

`automatic_placement` indicates configured intent. Inspect `worker` in
`tier show` for the local phase, blocked reason, controller cut, oldest
observation, validity deadline, requested counts and confirmed logical
encoded bytes. A standby mount can have no estimate. Null means unknown.
The top-level `hot_bytes` stays null for physical residency.

The soft band is ±10%. Pending and unknown bytes reserve room. The target
never caps writes or guarantees capacity. Existing unclassified files
require explicit classification, for example `tier reset media shoots
--recursive`. Protected or incomplete references can prevent convergence.
Repeated foreground use of an eligible range can request temporary recall
within headroom. A single scan does not. A demand outage pauses discretionary
selection. Explicit hot protection remains active. Expired restore evidence
cannot prove that space was freed. See the [mounted checks](exec-plans/sfs-1255-mounted.md).
