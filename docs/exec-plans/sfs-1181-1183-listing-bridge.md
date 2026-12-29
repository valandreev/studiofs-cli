# Preserve valid siblings and typed read-only errors

## Purpose / Big Picture

Keep valid objects visible when a listing contains unusable names. Return the native read-only error for refused writes. Leave public activation disabled.

## Progress

- [x] 2026-12-29 09:56 UTC verified the base commit and traced both paths.
- [x] 2026-12-29 09:58 UTC reproduced two parser failures and one POSIX failure. Passed the native Unix mapping tests.
- [x] 2026-12-29 09:59 UTC reproduced two inventory failures and passed parser and inventory controls.
- [x] 2026-12-29 10:00 UTC passed Linux checks and reviewed both diffs.

## Context and Orientation

In crates/studiofs-data/src/store/byos.rs, Cursor::parse turns S3 XML into provider pages. In crates/studiofs-vfs/src/vfs/byos/inventory.rs, scan groups all pages before returning visible names. In crates/studiofs-vfs/src/bridge.rs, classify_io_error feeds crates/studiofs-bridge/src/posix.rs and crates/studiofs-winfsp/src/context.rs.

## Surprises & Discoveries

The inventory already counts conflicting candidates but the parser aborts first. The bridge collapses read-only errors into generic failures.

## Decision Log

On 2026-12-29 retain both kinds for grouping across pages. Count invalid scoped names without constructing replacement names. Keep malformed wire data and foreign prefixes fatal.

## Plan of Work

Test parser and adapters first. Deduplicate by name and kind, pass invalid counts into the bounded inventory, and map the typed error in both adapters.

## Concrete Steps

Run these commands at the checkout root. The red runs used just the first two data filters, first two VFS filters and read_only_filesystem_maps_to_native_error for the bridge.

    export CARGO_PROFILE_DEV_DEBUG=0 CARGO_NET_OFFLINE=true CARGO_BUILD_JOBS=3
    cargo test --offline --lib -p studiofs-data -- scoped_invalid_names_keep_siblings both_kinds_reach_inventory_once scoped_listing_preserves_pagination
    cargo test --offline --lib -p studiofs-vfs -- collisions_cross_pages bounded_scan_never_exposes_partial_inventory repeated_scans_share_one_inventory root_and_nested_lookup refresh_reveals_upload_and_hides_previously_unambiguous_subtree bridge::tests:: --test-threads=1
    cargo test --offline --lib -p studiofs-bridge posix
    cargo check --offline -p studiofs-data -p studiofs-vfs -p studiofs-bridge -p studiofs-winfsp
    cargo clippy --offline -p studiofs-data -p studiofs-vfs -p studiofs-bridge -p studiofs-winfsp --all-targets -- -D warnings
    cargo fmt --check -p studiofs-bridge -p studiofs-data -p studiofs-vfs -p studiofs-winfsp
    git diff --check 02ebd88173f43a5a157c5620814326ac9bbbf6cb

## Validation and Acceptance

Check valid siblings survive, both conflicting candidates are counted and neither is visible. Verify EROFS on Unix and STATUS_MEDIA_WRITE_PROTECTED on Windows.

## Idempotence and Recovery

Repeat focused tests in the existing target directory and preserve the artifacts.

## Interfaces and Dependencies

Keep Provider::list_page and existing dependencies. Extend page accounting and BridgeVfsErrorKind only.

## Artifacts and Notes

Use target for local test logs. No remote fixtures or mounted tests.

## Outcomes & Retrospective

Before the changes, two XML fixtures returned Protocol, two inventory checks missed omitted entries in the count and scan limit, and POSIX returned EIO. Afterwards 3 parser, 26 VFS and 11 POSIX tests passed. The parser reports Page::omitted_invalid, so providers constructing pages must supply the new count. The inventory counts both conflicting entries and withholds their name. No socket fixtures or mounts were run. The Windows adapter and its new test require a Windows host.

Created 2026-12-29 to track the two independent corrections.

Updated 2026-12-29 with observed failures, commands, results and Windows coverage limits for independent review.
