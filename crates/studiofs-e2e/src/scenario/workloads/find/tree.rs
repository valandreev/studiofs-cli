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

fn seed(mount: &Path) -> io::Result<()> {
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
    fs::hard_link(show.join(FIRST), show.join(ALIAS))?;
    if fs::read(show.join(ALIAS))? != FIRST_FRAME {
        return Err(io::Error::other("wrong hard link payload"));
    }
    #[cfg(unix)]
    std::os::unix::fs::symlink("plates", show.join(LINK))?;
    #[cfg(windows)]
    std::os::windows::fs::symlink_dir("plates", show.join(LINK))?;
    if !fs::symlink_metadata(show.join(LINK))?.is_symlink() {
        return Err(io::Error::other("missing directory symlink"));
    }
    retain_deleted_take(mount)
}

pub(super) fn exercise(p: &Probe) -> Check {
    let mount = p.mount.clone();
    run_bounded_mounted_io("build Find tree and verify bytes", LIMIT, move || {
        seed(&mount)
    })?;
    // Search the whole volume so that the retained payload and private trash
    // container would both be counted if the traversal leaked either one.
    let mut volume = vec![".".to_owned(), SHOW.to_owned()];
    volume.extend(TREE[1..].iter().map(|path| format!("{SHOW}/{path}")));
    p.query(
        "volume",
        ".",
        &[],
        &volume.iter().map(String::as_str).collect::<Vec<_>>(),
        volume.len(),
    )?;
    let rows = p.query("tree", SHOW, &[], TREE, TREE.len())?;
    let entry = |name: &str| {
        rows.iter()
            .find(|r| r["rel_path"] == name)
            .ok_or_else(|| fail(name))
    };
    let alias = &entry(ALIAS)?["inode"];
    if !alias.is_u64() || alias != &entry(FIRST)?["inode"] {
        return Err(fail("hard links did not share an inode"));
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
        ("link", &["--type", "l"], &[LINK]),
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
        p.query(label, SHOW, flags, expected, TREE.len())?;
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
        TREE.len(),
    )?;
    if scratch[0]["sync_state"] != "local" || scratch[0]["detail"] != "local-only" {
        return Err(fail("scratch was not excluded from publication"));
    }
    let cap = p.find("budget", SHOW, &["--node-budget", "4", "--type", "f"], 5)?;
    check_rows(&cap, &[SCRATCH], 4, true)?;
    pipes::print0(p, SHOW, &[SCRATCH, ALIAS, FIRST, SECOND, THIRD])
}
