//! Exercise the two worker-installed projections before disconnect.
use super::*;
use std::fs;
use std::io::Read;
use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};

fn names(path: &str) -> std::io::Result<Vec<String>> {
    let mut names = fs::read_dir(path)?
        .map(|entry| Ok(entry?.file_name().into_string().unwrap()))
        .collect::<std::io::Result<Vec<_>>>()?;
    names.sort();
    Ok(names)
}

fn denied(operation: &str, result: std::io::Result<()>) {
    let error = result.expect_err(operation);
    assert!(
        matches!(error.raw_os_error(), Some(libc::EROFS | libc::EACCES)),
        "{operation}: {error}"
    );
}

fn file_denied(operation: &str, result: std::io::Result<()>) {
    assert_eq!(
        result.expect_err(operation).raw_os_error(),
        Some(libc::EROFS),
        "{operation}"
    );
}

fn xattr(path: &str, remove: bool) -> std::io::Result<()> {
    let path = std::ffi::CString::new(path).unwrap();
    let name = c"user.fixture";
    // SAFETY: both strings are NUL terminated and the value has one readable byte.
    let result = unsafe {
        if remove {
            libc::removexattr(path.as_ptr(), name.as_ptr())
        } else {
            libc::setxattr(path.as_ptr(), name.as_ptr(), b"x".as_ptr().cast(), 1, 0)
        }
    };
    if result == 0 {
        Ok(())
    } else {
        Err(std::io::Error::last_os_error())
    }
}

fn mutations(client: &Client) {
    let file = client.path("footage/clip.mov");
    let local = client.path("neighbour/kept.txt");
    let outside = client.path("outside");
    let inside = client.path("footage/inside");
    denied("mkdir", fs::create_dir(&inside));
    denied("symlink", symlink("local", &inside));
    file_denied("link out", fs::hard_link(&file, &outside));
    denied("link in", fs::hard_link(&local, &inside));
    denied("rename in", fs::rename(&local, &inside));
    denied("replace", fs::rename(&local, &file));
    file_denied("truncate", fs::File::create(&file).map(drop));
    for path in [client.path("footage"), file.clone()] {
        // Only directories have non-writable mode bits on Linux.
        let denied = if path == file { file_denied } else { denied };
        denied(
            "chmod",
            fs::set_permissions(&path, fs::Permissions::from_mode(0o777)),
        );
        denied("setxattr", xattr(&path, false));
        denied("removexattr", xattr(&path, true));
    }
    fs::File::open(file).unwrap().sync_all().unwrap();
    assert!(!Path::new(&outside).exists());
    assert_eq!(fs::read(local).unwrap(), b"kept");
}

fn stalled_listing(client: &Client, link: &Link) {
    // The proxy holds the next connection without answering. Wait for actual
    // request bytes before exercising ordinary work on the same mount.
    let (tx, rx) = std::sync::mpsc::channel();
    *link.stalled.lock().unwrap() = Some(tx);
    link.cut();
    let path = client.path("footage");
    let (listed, result) = std::sync::mpsc::channel();
    let listing = std::thread::spawn(move || {
        let _ = listed.send(names(&path));
    });
    let mut request = rx
        .recv_timeout(Duration::from_secs(4))
        .expect("cold request");
    request
        .set_read_timeout(Some(Duration::from_secs(2)))
        .unwrap();
    let mut method = [0; 4];
    request.read_exact(&mut method).unwrap();
    assert_eq!(&method, b"GET ");
    let started = Instant::now();
    let dirs = ["", "neighbour"].map(|dir| PathBuf::from(client.path(dir)));
    let (done, completed) = std::sync::mpsc::channel();
    let worker = std::thread::spawn(move || {
        for dir in dirs {
            let path = dir.join("new");
            let renamed = dir.join("renamed");
            let mut file = fs::File::create(&path).unwrap();
            file.write_all(b"ordinary").unwrap();
            file.sync_all().unwrap();
            drop(file);
            fs::rename(&path, &renamed).unwrap();
            assert_eq!(fs::metadata(&renamed).unwrap().len(), 8);
            assert!(
                names(dir.to_str().unwrap())
                    .unwrap()
                    .iter()
                    .any(|n| n == "renamed")
            );
            fs::remove_file(renamed).unwrap();
        }
        let _ = done.send(());
    });
    completed
        .recv_timeout(Duration::from_secs(4))
        .expect("ordinary IO blocked behind a stalled provider");
    worker.join().unwrap();
    assert!(matches!(
        result.try_recv(),
        Err(std::sync::mpsc::TryRecvError::Empty)
    ));
    let error = result
        .recv_timeout(Duration::from_secs(8).saturating_sub(started.elapsed()))
        .expect("listing deadline")
        .unwrap_err();
    listing.join().unwrap();
    assert_eq!(error.raw_os_error(), Some(libc::ETIMEDOUT));
    assert!(started.elapsed() < Duration::from_secs(8));
    link.stalled.lock().unwrap().take();
}

pub(super) fn exercise(
    a: &Client,
    b: &Client,
    rt: &tokio::runtime::Runtime,
    objects: &opendal::Operator,
    link: &Link,
) {
    mutations(a);
    let path = a.path("footage");
    let inode = fs::metadata(&path).unwrap().ino();
    for client in [a, b] {
        assert_eq!(
            names(&client.path("footage")).unwrap(),
            ["clip.mov", "day1"]
        );
        assert_eq!(
            fs::metadata(client.path("footage/new.mov"))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
    }
    rt.block_on(async {
        for name in ["new.mov", "bad?", "Same", "same", "é", "e\u{301}"] {
            objects.write(name, "new").await.unwrap();
        }
    });
    a.expect(&["byos-refresh", &path]);
    assert_eq!(names(&path).unwrap(), ["clip.mov", "day1", "new.mov"]);
    assert_eq!(fs::read(a.path("footage/new.mov")).unwrap(), b"new");
    for key in ["Same", "same", "é", "e\u{301}"] {
        assert_eq!(
            fs::metadata(a.path(&format!("footage/{key}")))
                .unwrap_err()
                .kind(),
            std::io::ErrorKind::NotFound
        );
    }
    let status = a.status();
    for part in [
        "skipped incompatible names=5",
        "invalid name: bad%3F",
        "case/Unicode collision: Same",
    ] {
        assert!(status.contains(part), "missing {part}");
    }
    // No refresh on the second mount. Both an earlier negative lookup and a
    // complete enumeration must stop hiding a new upload after the TTL.
    eventually("peer lookup and listing see the upload", || {
        fs::metadata(b.path("footage/new.mov")).is_ok_and(|a| a.len() == 3)
            && names(&b.path("footage")).is_ok_and(|n| n == ["clip.mov", "day1", "new.mov"])
    });
    assert_eq!(fs::metadata(&path).unwrap().ino(), inode);
    a.expect(&["byos-refresh", &path]);
    stalled_listing(a, link);
}

pub(super) fn ancestors(a: &Client, source: &Source, secret: &str) {
    let attached = a.connect("tree/media", source, secret);
    assert!(attached.status.success(), "{}", text(&attached));
    let inode = fs::metadata(a.path("tree/media")).unwrap().ino();
    let parent = a.path("tree");
    denied("recursive deletion", fs::remove_dir_all(&parent));
    assert_eq!(fs::metadata(a.path("tree/media")).unwrap().ino(), inode);
    let moved = a.path("moved");
    fs::rename(&parent, &moved).unwrap();
    assert_eq!(fs::metadata(a.path("moved/media")).unwrap().ino(), inode);
    assert_eq!(
        fs::read(a.path("moved/media/day1/note.txt")).unwrap(),
        b"take 4"
    );
    assert!(a.status().contains("moved/media"));
    fs::rename(&moved, &parent).unwrap();
    a.expect(&["byos-disconnect", &a.path("tree/media")]);
}
