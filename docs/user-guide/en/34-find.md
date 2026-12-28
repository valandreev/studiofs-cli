# 34. Find frames and files on a mount

`studiofs find` has been available since v0.3.4. Both the CLI and the running
mount must support Find. To list the EXRs modified in the last week
under `seq01` on volume `projectfs`, run

```sh
studiofs find projectfs seq01 --iname '*.exr' --type f --newer-than 7d
```

This searches the mount’s local metadata, including accepted writes and
new files still waiting for a local commit. It avoids a kernel lookup per
entry and reads no image data. Use it to locate a take in a large shot
tree, check frame sizes or see which exports still need publication.
Use ordinary `find`, `fd` or Python’s `os.walk` for other filesystems,
custom traversal or tests that require opening files.

## Choose the starting point

Run as the OS user who owns the mount. The owner-only local diagnostics
connection requires a live, compatible mount. StudioFS access rules still
apply. There is no offline search of the cache or a remote bucket.

```text
studiofs find <path-in-mount> [OPTIONS]
studiofs find <volume> [subpath] [OPTIONS]
```

- `studiofs find projectfs` searches a volume. A bare name always selects
  a volume. The optional second argument is a path from the volume root.
- `studiofs find ./seq01` starts at a folder in the current directory.
  Use `.` for the current directory. An absolute path such as
  `/mnt/StudioFS/projectfs/seq01` selects the deepest containing mount.
- On Windows, try `studiofs find P:\seq01` or `studiofs find .\seq01`.
  Both `/` and `\` work in Windows input paths. Drive-relative paths
  like `P:seq01` are invalid. Avoid parent components (`..`) on every OS.

The starting point is `.` at depth zero. Find visits it first and walks
each directory before the next sibling in byte order. A symlink appears
as a link and is never followed. Each hard link has its own path.
[Local scratch files](31-scratch-layer-and-studiofsignore.md) appear.
Trash and private StudioFS entries stay hidden.

**This is a live search.** A frame renamed during the walk can appear
under its new name or be missed. Even a complete result gives no
point-in-time snapshot. Check again before acting on a changing sequence.

## Narrow the results

Quote patterns so the shell passes them to StudioFS. Filters combine with
AND. Repeating `--type` or `--sync-state` accepts any listed value within
that filter.

```sh
studiofs find projectfs seq01 --path '**/plates/*.exr' --min-size 8MiB --maxdepth 4
studiofs find projectfs seq01 --regex '(^|/)comp\.[0-9]{4}\.exr$' --relative
studiofs find projectfs seq01 --type f --sync-state local --sync-state error --jsonl
```

| Option | What it selects |
|---|---|
| `--name GLOB`, `--iname GLOB` | Whole basename. `--iname` uses StudioFS case folding. |
| `--path GLOB` | Whole path relative to the starting point, with `/` even on Windows. `*` stays inside a component. A whole `**` component crosses directories. |
| `--regex RE` | Rust regular expression anywhere in that slash path. Use `^` and `$` to anchor it. Each glob or regex is limited to 16 KiB. |
| `--type f`, `--type d`, `--type l` | Regular files, directories and symlinks, respectively. |
| `--min-size N`, `--max-size N` | Inclusive bounds in whole bytes. K/M/G are decimal, KiB/MiB/GiB are binary. |
| `--newer-than T`, `--older-than T` | Modification time strictly after or before an RFC 3339 time such as `2026-01-01T00:00:00Z`, or a duration ago. Use whole numbers with s, m, h, d or w. |
| `--mindepth N`, `--maxdepth N` | Inclusive depths. The minimum hides shallower matches. The maximum stops descent. |
| `--sync-state STATE` | `local`, `synced`, `error` or `unknown` on this mount. |
| `--node-budget N` | Maximum visible paths visited, including the root, aliases and nonmatches. Default and cap are 1,000,000. Zero validates the root and truncates immediately. |

A small result can still hit the budget. Exactly filling it is fine if
there are no more visible paths to visit. On exit 5, split the search
by shot or reduce `--maxdepth`. A stricter name pattern only cuts output.

### Which frames have reached shared storage?

Only `--sync-state` adds `sync_state` and an optional `detail` to structured
output. Repeat it with all four values to annotate every match.
`local` includes pending work and excluded scratch entries (`local-only`).
`error` flags a persistent upload failure (`sync_failed`). Missing evidence
can give `unknown`, which never matches `synced`.

Find samples each entry on this mount. A synced directory says nothing
about its children or other computers. For a handoff, **close the writer
first** and use [`wait-synced`](22-settings-status-and-activity.md#check-a-file-or-folder)
to wait for publication of the tracked changes captured at the start.
It excludes unflushed handle buffers. Peers may still be catching up.

## Pass results to a pipeline

The default is one absolute native path per line. `--relative` starts paths
at the search root. Choose at most one of `--print0`, `--json` and `--jsonl`.
Text and NUL output always contain paths only.

On Linux with Bash and GNU xargs, NUL separates paths even when names
contain spaces or newlines. `-r` avoids calling `stat` on an empty result.

```bash
set -o pipefail
studiofs find projectfs seq01 --type f --iname '*.exr' --print0 | xargs -0 -r stat
```

The consumer can start before a later failure. For a complete inventory,
check the final counts and exit code before using the result.
`--json` collects one document with `schema_version`, `entries` and `stats`.
`--jsonl` streams one event per line. This Python example totals the
logical bytes of matching paths, counting aliases separately.

```python
import json
import subprocess

cmd = ["studiofs", "find", "projectfs", "seq01", "--type", "f",
       "--iname", "*.exr", "--jsonl"]
count = total = 0
stats = None
with subprocess.Popen(cmd, stdout=subprocess.PIPE) as search:
    for line in search.stdout:
        row = json.loads(line)
        if row["schema_version"] != 1 or stats is not None:
            raise ValueError("Unexpected Find stream")
        if row["event"] == "entry":
            count += 1
            total += row["size"]
        elif row["event"] == "stats":
            stats = row
        else:
            raise ValueError("Unknown Find event")

if (search.returncode != 0 or stats is None or stats["truncated"]
        or stats["matched"] != count):
    raise SystemExit(f"Incomplete Find result (exit {search.returncode})")
print(f"{count} paths, {total} bytes")
```

Each entry has `path` (native), `rel_path` (slash-separated), `inode`, `type`,
`size` in bytes and `mtime` with `rfc3339` and Unix nanoseconds (`ns`).
On Unix, text and NUL output preserve original bytes. When JSON needs
replacement characters, use `bytes(row["path_bytes"])` or
`bytes(row["rel_path_bytes"])` if that field is present. The byte array
is authoritative. Stats report `visited`, `matched` and `truncated`.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | Complete, including zero matches. A closed output pipe also exits quietly. For JSONL require final stats with `truncated: false` as well. |
| 1 | Invalid arguments, incompatible mount protocol or other error. |
| 2 | Reserved for timeout. |
| 3 | No running mount, or the mount went away. |
| 5 | Budget exceeded. Results are partial. Check stderr and structured stats. |
| 6 | Two searches are already active on this mount. Wait for a slot. |

Use `studiofs find --help` for the installed options. The global
`--log-level` option controls logging.

[Contents](README.md) · [Українська](../uk/34-find.md)
