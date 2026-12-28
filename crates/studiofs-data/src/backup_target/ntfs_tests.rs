use super::{publication_tests::install, tests::fixture, *};

#[test]
fn backup_target_ntfs_policy() {
    for n in [
        "NUL.txt",
        "a:stream",
        "lpt²",
        "CONIN$",
        "COM1 .log",
        "x\\y",
        "a.",
        "x ",
        ".STUDIOFS-BACKUP",
        ".SFS-TMP-X",
        "bad?",
    ] {
        assert!(component(0, n.as_bytes()).is_err(), "{n}");
    }
    let (d, s, t) = fixture();
    let lax = d.path().join("inherited");
    std::fs::create_dir(&lax).unwrap();
    assert!(Target::open(&s, &lax, "vol", "a").is_err());
    let a = Target::open(&s, &t, "vol", "a").unwrap();
    assert!(std::fs::rename(&t, d.path().join("moved")).is_err());
    assert!(platform::open_marker(&a.dir).is_err());
    assert!(platform::open(&a.dir, MARK).is_err());
    assert!(Target::open(&s, &t, "vol", "a").is_err());
    install(&a, generation(b"Good", 1), b"good").unwrap();
    assert!(install(&a, generation(b"good", 2), b"next").is_err());
    let f = t.join("Good");
    let reader = File::open(&f).unwrap();
    assert!(install(&a, generation(b"Good", 2), b"next").is_err());
    assert_eq!(std::fs::read(&f).unwrap(), b"good");
    drop(reader);
    a.recover().unwrap();
    let g = generation(b"Good", 2);
    let mut stage = a.stage(&names(&g.binding), false).unwrap();
    stage.write_all(b"next").unwrap();
    let attrs = FileAttrs {
        nanos: 1_734_567_890_123_456_789,
        mode: 0o700,
    };
    let loss = attrs.apply(&stage.file).unwrap().unwrap();
    assert_eq!(loss.observed.mode, 0o700);
    assert_eq!(loss.observed.nanos, attrs.nanos - 89);
    let record = Record {
        id: id(&stage.file).unwrap(),
        binding: g.binding.clone(),
        file: Some((g, stage.hash.clone().finalize().into())),
    };
    a.replace(&stage.parent, &stage.name, &record, None, Some(loss))
        .unwrap();
    drop(stage);
    drop(a);
    let a = Target::open(&s, &t, "vol", "a").unwrap();
    let file = a.verified(&record).unwrap().unwrap();
    assert!(a.attrs_match(&record, attrs, &file).unwrap());
    assert_eq!(std::fs::read(f).unwrap(), b"next");
    drop(file);
    drop(a);
    let saved = d.path().join("saved");
    std::fs::rename(&t, &saved).unwrap();
    platform::private_child(d.path(), "output").unwrap();
    assert!(Target::open(&s, &t, "vol", "a").is_err());
    assert_eq!(std::fs::read_dir(t).unwrap().count(), 0);
}

#[test]
fn backup_target_ntfs_unproven_stage() {
    let (_d, s, t) = fixture();
    let a = Target::open(&s, &t, "vol", "a").unwrap();
    let path = vec![b"f".to_vec()];
    let name = b".sfs-tmp-unknown".to_vec();
    a.persist(b"creating", &(&path, &name)).unwrap();
    let mut f = platform::create_stage(&a.dir, &name, false).unwrap();
    f.write_all(b"unknown").unwrap();
    drop(f);
    assert!(a.stage(&[b"other".to_vec()], false).is_err());
    drop(a);
    assert!(Target::open(&s, &t, "vol", "a").is_err());
    assert_eq!(
        std::fs::read(t.join(".sfs-tmp-unknown")).unwrap(),
        b"unknown"
    );
}

#[test]
fn backup_target_ntfs_private_state_and_aliases() {
    let (d, client, t) = fixture();
    let state = prepare(&client, &t, "test").unwrap();
    assert!(std::fs::rename(&state.source, client.join("moved")).is_err());
    let a = Target::open_for_client(&client, &state.inventory, &t, "vol", "a").unwrap();
    install(&a, generation(b"LongFilename", 1), b"good").unwrap();
    assert!(platform::open(&a.dir, b"longfilename").is_err());
    let f = t.join("LongFilename");
    let alias = d.path().join("alias");
    std::fs::hard_link(&f, &alias).unwrap();
    assert!(platform::open(&a.dir, b"LongFilename").is_err());
    assert_eq!(std::fs::read(&alias).unwrap(), b"good");
    let link = d.path().join("junction");
    let status = std::process::Command::new("cmd.exe")
        .args(["/d", "/c", "mklink", "/J"])
        .arg(&link)
        .arg(&t)
        .output()
        .unwrap();
    assert!(status.status.success());
    let invalid = root(&link).is_err();
    std::fs::remove_dir(link).unwrap();
    assert!(invalid);
}

#[test]
fn backup_target_ntfs_directory_publish_and_retire() {
    let (_d, s, t) = fixture();
    let a = Target::open(&s, &t, "vol", "a").unwrap();
    let mut binding = generation(b"folder", 1).binding;
    binding.kind = FileType::Directory;
    let stage = a.stage(&names(&binding), true).unwrap();
    stage.file.sync_all().unwrap();
    let record = Record {
        binding,
        id: id(&stage.file).unwrap(),
        file: None,
    };
    a.replace(&stage.parent, &stage.name, &record, None, None)
        .unwrap();
    drop(stage);
    let f = a.verified(&record).unwrap().unwrap();
    assert!(t.join("folder").is_dir());
    platform::unlink(&f).unwrap();
    drop(f);
    assert!(!t.join("folder").exists());
}

#[test]
fn backup_target_ntfs_rejects_root_alias_before_normalization() {
    let (d, s, t) = fixture();
    let alias = d.path().join("output.");
    assert!(Target::open(&s, &alias, "vol", "a").is_err());
    assert_eq!(std::fs::read_dir(t).unwrap().count(), 0);
}

#[test]
fn backup_target_ntfs_rejects_subdirectory_as_drive_anchor() {
    let (_d, _s, t) = fixture();
    assert!(platform::validate_drive(&root(&t).unwrap()).is_err());
}

#[test]
fn backup_target_ntfs_retire_pending_reader() {
    let (_d, s, t) = fixture();
    let a = Target::open(&s, &t, "vol", "a").unwrap();
    install(&a, generation(b"held", 1), b"good").unwrap();
    let reader = File::open(t.join("held")).unwrap();
    let verified = platform::open(&a.dir, b"held").unwrap();
    let result = platform::retire(verified, &a.dir, b"held");
    let listed = || {
        std::fs::read_dir(&t)
            .unwrap()
            .any(|item| item.unwrap().file_name() == "held")
    };
    assert!(listed());
    assert!(
        result.is_err(),
        "retirement acknowledged before the last reader closed"
    );
    drop(reader);
    assert!(!listed());
    assert!(existing(&a.dir, b"held").unwrap().is_none());
}
