//! Independent names and payloads, in pre-order. Never derive expectations from Find.
use super::*;

const SHOW: &str = "show";
const SHOT: &str = "seq01/sh010";
const SCRATCH: &str = "seq01/sh010/._preview";
const ALIAS: &str = "seq01/sh010/hero frame.exr";
const LINK: &str = "seq01/sh010/latest";
const PLATES: &str = "seq01/sh010/plates";
const FIRST: &str = "seq01/sh010/plates/comp.1001.exr";
const SECOND: &str = "seq01/sh010/plates/comp.1002.EXR";
const THIRD: &str = "seq01/sh010/plates/comp.1003.exr";
const FIRST_FRAME: &[u8] = b"1001";
const TREE: &[&str] = &[
    ".", "seq01", SHOT, SCRATCH, ALIAS, LINK, PLATES, FIRST, SECOND, THIRD,
];
const FILES: &[(&str, &[u8])] = &[
    (SCRATCH, b"preview"),
    (FIRST, FIRST_FRAME),
    (SECOND, b"1002\0exr"),
    (THIRD, b"1003\0composite"),
];

fn retain_deleted_take(mount: &Path) -> io::Result<()> {
    let src = mount.join("reject.exr");
    let bytes = b"discarded take";
    write_parented(src.clone(), bytes)?;
    #[cfg(unix)]
    let trash = {
        use std::os::unix::fs::MetadataExt;
        let uid = fs::metadata(&src)?.uid();
        if cfg!(target_os = "macos") {
            mount.join(".Trashes").join(uid.to_string())
        } else {
            mount.join(format!(".Trash-{uid}/files"))
        }
    };
    #[cfg(windows)]
    let trash = mount.join("$RECYCLE.BIN");
    #[cfg(windows)]
    fs::rename(&src, trash.join("$RABCDEF.exr"))?;
    #[cfg(unix)]
    let retained = {
        let path = trash.join("reject.exr");
        fs::rename(&src, &path)?;
        path
    };
    #[cfg(windows)]
    let retained = fs::read_dir(trash)?
        .filter_map(Result::ok)
        .find(|e| e.file_name().to_string_lossy().starts_with("$R"))
        .ok_or_else(|| io::Error::other("missing recycled take"))?
        .path();
    if src.try_exists()? || fs::read(retained)? != bytes {
        return Err(io::Error::other("trash did not retain the removed take"));
    }
    Ok(())
}

// A successful native create always requires the real link checks. Only
// WinFSP can report a capability gap, recorded separately from Find output.
#[cfg_attr(windows, derive(Serialize, Deserialize))]
struct Links {
    distinct_file_os_error: Option<i32>,
    missing_symlink_os_error: Option<i32>,
}

impl Links {
    fn symlinks(&self) -> &'static [&'static str] {
        if self.missing_symlink_os_error.is_some() {
            &[]
        } else {
            &[LINK]
        }
    }

    fn tree(&self) -> Vec<&'static str> {
        TREE.iter()
            .copied()
            .filter(|&name| name != LINK || self.missing_symlink_os_error.is_none())
            .collect()
    }
}

#[cfg(windows)]
pub(super) const LINK_EVIDENCE: &str = "windows-links.json";

#[cfg(windows)]
const ERROR_NOT_SUPPORTED: i32 = 50;
#[cfg(windows)]
const ERROR_GEN_FAILURE: i32 = 31;
#[cfg(windows)]
const SYMLINK_ERRORS: [i32; 3] = [
    ERROR_GEN_FAILURE,
    ERROR_NOT_SUPPORTED,
    1314, /* privilege not held */
];

#[cfg(windows)]
pub(super) fn validate_links(dir: &Path, result: &Value) -> Check {
    let links: Links = serde_json::from_slice(&fs::read(dir.join(LINK_EVIDENCE))?)?;
    if links
        .distinct_file_os_error
        .is_some_and(|e| e != ERROR_NOT_SUPPORTED)
        || links
            .missing_symlink_os_error
            .is_some_and(|e| !SYMLINK_ERRORS.contains(&e))
    {
        return Err(fail("unexpected WinFSP link error"));
    }
    check_rows(result, links.symlinks(), links.tree().len(), false)
}

#[cfg(windows)]
fn directory_symlink(show: &Path) -> io::Result<()> {
    let create = || std::os::windows::fs::symlink_dir("plates", show.join(LINK));
    match create() {
        // ERROR_GEN_FAILURE can also signal a mount that is not ready.
        // Confirm the target is still readable before one bounded retry.
        Err(e) if e.raw_os_error() == Some(ERROR_GEN_FAILURE) => {
            if fs::read(show.join(FIRST))? != FIRST_FRAME {
                return Err(io::Error::other("unreadable symlink target tree"));
            }
            create()
        }
        result => result,
    }
}

fn seed(mount: &Path) -> io::Result<Links> {
    let show = mount.join(SHOW);
    fs::create_dir_all(show.join(PLATES))?;
    for &(name, bytes) in FILES {
        write_parented(show.join(name), bytes)?;
        if fs::read(show.join(name))? != bytes {
            return Err(io::Error::other(format!("wrong payload or EOF for {name}")));
        }
    }
    // Give the middle frame an unambiguously old mtime on every host.
    let file = OpenOptions::new().write(true).open(show.join(SECOND))?;
    file.set_modified(UNIX_EPOCH + Duration::from_secs(946_684_800))?;
    file.sync_all()?;
    drop(file);
    let distinct_file_os_error = match fs::hard_link(show.join(FIRST), show.join(ALIAS)) {
        Ok(()) => None,
        // WinFSP does not implement hard links (ERROR_NOT_SUPPORTED).
        #[cfg(windows)]
        Err(e) if e.raw_os_error() == Some(ERROR_NOT_SUPPORTED) => {
            let mut file = fs::File::create_new(show.join(ALIAS))?;
            file.write_all(FIRST_FRAME)?;
            file.sync_all()?;
            e.raw_os_error()
        }
        Err(e) => return Err(e),
    };
    if fs::read(show.join(ALIAS))? != FIRST_FRAME {
        return Err(io::Error::other("wrong hero frame payload"));
    }
    #[cfg(unix)]
    let symlink = std::os::unix::fs::symlink("plates", show.join(LINK));
    #[cfg(windows)]
    let symlink = directory_symlink(&show);
    let missing_symlink_os_error = match symlink {
        Ok(()) => None,
        #[cfg(windows)]
        Err(e)
            if e.raw_os_error()
                .is_some_and(|code| SYMLINK_ERRORS.contains(&code)) =>
        {
            e.raw_os_error()
        }
        Err(e) => return Err(e),
    };
    if missing_symlink_os_error.is_none() && !fs::symlink_metadata(show.join(LINK))?.is_symlink() {
        return Err(io::Error::other("missing directory symlink"));
    }
    retain_deleted_take(mount)?;
    Ok(Links {
        distinct_file_os_error,
        missing_symlink_os_error,
    })
}

pub(super) fn exercise(p: &Probe) -> Check {
    let mount = p.mount.clone();
    let links = run_bounded_mounted_io("build Find tree and verify bytes", LIMIT, move || {
        seed(&mount)
    })?;
    #[cfg(windows)]
    fs::write(
        p.dir.join(LINK_EVIDENCE),
        serde_json::to_vec_pretty(&links)?,
    )?;
    let tree = links.tree();
    // Search the whole volume so that the retained payload and private trash
    // container would both be counted if the traversal leaked either one.
    let mut volume = vec![".".to_owned(), SHOW.to_owned()];
    volume.extend(tree[1..].iter().map(|path| format!("{SHOW}/{path}")));
    p.query(
        "volume",
        ".",
        &[],
        &volume.iter().map(String::as_str).collect::<Vec<_>>(),
        volume.len(),
    )?;
    let rows = p.query("tree", SHOW, &[], &tree, tree.len())?;
    let entry = |name: &str| {
        rows.iter()
            .find(|r| r["rel_path"] == name)
            .ok_or_else(|| fail(name))
    };
    let alias = entry(ALIAS)?;
    let first = entry(FIRST)?;
    if alias["type"] != "f"
        || !alias["inode"].is_u64()
        || !first["inode"].is_u64()
        || (alias["inode"] == first["inode"]) != links.distinct_file_os_error.is_none()
    {
        return Err(fail("wrong hero frame inode identity"));
    }
    for &(name, bytes) in FILES {
        let attr = bounded_mounted_metadata(
            p.mount.join(SHOW).join(name),
            name,
            MOUNTED_WRITE_READBACK_TIMEOUT,
        )?;
        check_file(entry(name)?, &attr, bytes.len())?;
    }
    let cases: &[(&str, &[&str], &[&str])] = &[
        ("name", &["--name", "comp.*.exr"], &[FIRST, THIRD]),
        ("iname", &["--iname", "COMP.*.exr"], &[FIRST, SECOND, THIRD]),
        (
            "regex",
            &["--regex", r"^seq01/sh010/plates/comp\.100[12]\."],
            &[FIRST, SECOND],
        ),
        ("link", &["--type", "l"], links.symlinks()),
        ("dirs", &["--type", "d"], &[".", "seq01", SHOT, PLATES]),
        (
            "size",
            &["--type", "f", "--min-size", "7", "--max-size", "8"],
            &[SCRATCH, SECOND],
        ),
        (
            "newer",
            &[
                "--path",
                "**/plates/*",
                "--newer-than",
                "2020-01-01T00:00:00Z",
            ],
            &[FIRST, THIRD],
        ),
        (
            "older",
            &[
                "--path",
                "**/plates/*",
                "--older-than",
                "2020-01-01T00:00:00Z",
            ],
            &[SECOND],
        ),
    ];
    for &(label, flags, expected) in cases {
        p.query(label, SHOW, flags, expected, tree.len())?;
    }
    p.query(
        "depth",
        SHOW,
        &["--mindepth", "1", "--maxdepth", "2"],
        &["seq01", SHOT],
        3,
    )?;
    let scratch = p.query(
        "scratch",
        SHOW,
        &["--name", "._preview", "--sync-state", "local"],
        &[SCRATCH],
        tree.len(),
    )?;
    if scratch[0]["sync_state"] != "local" || scratch[0]["detail"] != "local-only" {
        return Err(fail("scratch was not excluded from publication"));
    }
    let cap = p.find("budget", SHOW, &["--node-budget", "4", "--type", "f"], 5)?;
    check_rows(&cap, &[SCRATCH], 4, true)?;
    pipes::print0(p, SHOW, &[SCRATCH, ALIAS, FIRST, SECOND, THIRD])
}
