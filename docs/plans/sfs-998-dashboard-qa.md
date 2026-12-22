# SFS-998: dashboard and tray checks

Proportional checks of the local dashboard and tray for 0.3.2. This is issue QA,
not a release check. The contract is [local-status-api.md](../local-status-api.md).

| | |
| --- | --- |
| Base | `55cfbb5cba3d9fadf5abbf897527203533a225b0` (main with #1253) |
| Tested product commit | `c6e5777a48254b30aa4f5831073dc72cf8a0dd90`, debug build `0.3.1-dev.33` |
| Linux host | Ubuntu 26.04.1 container, x86-64, kernel 6.18.15, libfuse3 3.18.2 |
| Date | 2026-12-22 |

## Correction

A speed could span a request that failed, returned an error or an unsupported
report. The page now drops the last baseline of every volume after such a
request. Earlier intervals stay. The first new sample claims no current speed
and the next one does.

The new test covers all three failures. Before the change it failed with
`224.0 KiB/s now` for the first sample after the gap. All 28 UI tests now pass.

## Linux: observed with the real binary

Each run used PostgreSQL 18 and RustFS from `docker/compose.e2e.yml` under a
separate Compose project, FUSE mounts, and the actual `studiofs` commands. Every
mount had an explicit `--cache-dir`. Client roots, caches and mount points were
under `target/`, and the test script checked the reported cache path before it wrote
data. A small Node.js script ran the page code served by the dashboard with a
stand-in DOM and its normal two-second refresh. No browser was used.

| Check | Result |
| --- | --- |
| `studiofs dashboard` without a desktop | Printed the address and the reason that no browser opened |
| No volumes | HTTP 200, empty list, discovery complete |
| Three known volumes | One mounted and fresh, two disconnected with null metrics |
| Requests | GET and HEAD 200; POST, PUT and DELETE 405; other path 404; foreign host or origin 403 |
| Listener | Only `127.0.0.1:17997`; the LAN address of the host refused the connection |
| Private values | No storage key, DSN, bucket, endpoint, client root, cache path or diagnostics token in any reply |
| Second mount of a mounted volume | Refused with exit 1; the first mount kept working |
| Unmount with the dashboard running | Exit 0. The next report still said mounted, within the documented one-second reuse. It said disconnected 203 ms later. |
| Dashboard stopped and launched again | Two failed requests, then `Unknown now` with earlier intervals kept, then a current speed |

### Outages

Each service was stopped for 12 s while eight 1 MiB files were written, synced
and read back.

| Outage | Dashboard | Slowest write | Slowest read | Recovery | Shown by the dashboard |
| --- | --- | --- | --- | --- | --- |
| PostgreSQL | off | 34.8 ms | 4.6 ms | 5.7 s | |
| PostgreSQL | on | 36.0 ms | 4.3 ms | 5.7 s | Degraded, service disconnected, not fully published, then synchronized |
| RustFS | off | 32.4 ms | 4.2 ms | 5.8 s | |
| RustFS | on | 31.8 ms | 4.2 ms | 5.8 s | Pending, then degraded with publication failed, then synchronized |

### Load

Twelve phases alternated without and with one open dashboard. Each phase wrote
and synced 80 files of 2 MiB during continuous checked reads, then waited for
publication. Values are the median and range of six phases.

| Measure | Dashboard off | Dashboard on |
| --- | --- | --- |
| Write phase | 10.2 s (6.5–13.3) | 8.6 s (6.7–14.2) |
| Until published | 11.1 s (7.3–14.3) | 9.5 s (7.4–15.1) |
| Median synced write | 71 ms (62–74) | 72 ms (69–77) |
| Median read | 3.8 ms (2.0–6.4) | 3.9 ms (1.5–6.0) |
| Phases with a write above 200 ms | 4 of 6 | 3 of 6 |

An earlier four-phase run had such writes in one phase, with the dashboard open.
The longer run was made for that reason. They appear with and without the
dashboard, together with I/O pressure on this shared host. This sample shows no
material effect of the dashboard. It is too noisy to exclude a small one and is
not a benchmark.

The page never had more than one request in progress. The slowest reply took
178 ms. The service used at most 81 MiB, 18 threads and 12 descriptors.

All 969 files matched their SHA-256 after a remount and again on a new client
with an empty cache, which could read only published data. The earlier run
matched all 201 files in the same way. There were no I/O errors.

## Linux: automated checks

```bash
node --test crates/studiofs/src/dashboard/web/dashboard.test.mjs
cargo test -p studiofs --bin studiofs dashboard::
cargo test -p studiofs --bin studiofs tray::
```

- 28 UI, 23 dashboard and 37 tray tests passed. Two ignored tray backend tests
  passed on a private D-Bus session.
- `tools/test-linux-tray.py` passed 6 of 6. In this checkout three of them first
  failed with `AF_UNIX path too long`, before any product code. The passing run
  changed only the temporary directory to a shorter path.
- Low disk space, a stale sample, an unresponsive mount, incomplete discovery and
  a degraded Valkey connection were simulated by these tests, not produced live.

## Windows and macOS

The QA driver supplied these results for the base commit
`55cfbb5cba3d9fadf5abbf897527203533a225b0`, before the correction above. They
were not repeated on Linux.
Launcher and tray sources are identical to `3da4f6b`, so the native SFS-997
results for launching and the tray still apply.

| Platform | Automated | Mounted |
| --- | --- | --- |
| Windows, WinFsp | 217 focused Rust, 75 cache and VFS, 27 UI | One separately isolated run with disposable PostgreSQL and RustFS and an explicit cache for each client: 20 million bytes read back exactly on both clients; 16,777,216 pending bytes resumed after a remount and synchronized; disconnected after unmount |
| macOS 27.3 arm64, macFUSE | 23 dashboard, 34 tray, 94 diagnostics, 13 lock and record, 27 UI, 222 cache, 238 adapter, 2 mount | Adapter fixture, not a full remote backend, with the dashboard open and no object storage: three files exact after a remount; publication reported as failed, as expected; disconnected after unmount |

The corrected page has not run on Windows or macOS. The correction changes only
the page script, which is the same on every platform.

## Not verified

- The tray icon and menu on a graphical Linux desktop. The owner does not require
  this check; revisit it if a real report arrives.
- A visual click on the tray action on macOS. No graphical tray result is claimed
  here for any platform.
- Layout in a browser on Linux.
- Mounted publication to real object storage on macOS.
- A live mount with Valkey or with low disk space.

## Observation

While object storage was unavailable, the card said “Publication failed” but the
“Publication” row under recent errors said “None in recent activity”. That row
counts `publish_failed` events, which report failed finalization and not failed
upload attempts. The attempts appeared as retries under “Waiting to upload”. The
state and next action were correct. This was not changed here.
