use super::*;
use studiofs_meta::engine::MetaEngineCore;

const STATE: &[u8] = b"user.studiofs.sync_state";
const LOGICAL: &[u8] = b"user.studiofs.logical_bytes";
const CACHED: &[u8] = b"user.studiofs.cached_bytes";
const PENDING: &[u8] = b"user.studiofs.pending_bytes";
const LEGACY: &[u8] = b"user.studiofs.foo";

fn check(vfs: &StudioVfs, ino: Ino, name: &[u8], expected: Option<&[u8]>) {
    assert_eq!(
        vfs.get_xattr_size(ino, name).unwrap(),
        expected.map(<[u8]>::len)
    );
    assert_eq!(vfs.get_xattr(ino, name).unwrap().as_deref(), expected);
}

#[test]
fn writer_bytes_and_fresh_state_without_a_session_or_metadata_write() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 100, b"abcd")).unwrap();
    let before = meta.get_counter(NEXT_EVENT_SEQ).unwrap();
    rt.block_on(async {
        let _session = vfs
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Write)
            .await;
        let reader = vfs.clone();
        tokio::time::timeout(
            Duration::from_secs(3),
            tokio::task::spawn_blocking(move || {
                check(&reader, ino, STATE, Some(b"local"));
                check(&reader, ino, LOGICAL, Some(b"104"));
                check(&reader, ino, PENDING, Some(b"4"));
                check(&reader, ino, CACHED, Some(b"0"));
            }),
        )
        .await
        .unwrap()
        .unwrap();
    });
    vfs.state
        .upload
        .upload_sticky_errors
        .lock()
        .insert(ino, "failed".into());
    check(&vfs, ino, STATE, Some(b"error"));
    assert!(vfs.list_xattrs(ino).unwrap().is_empty());
    assert_eq!(meta.get_counter(NEXT_EVENT_SEQ).unwrap(), before);
}

#[test]
fn unavailable_pending_is_unknown_and_writes_invalidate_the_memo() {
    let (_tmp, rt, vfs, meta) = fixture();
    let ino = published(&meta);
    check(&vfs, ino, STATE, Some(b"unknown"));
    check(&vfs, ino, PENDING, Some(b"unknown"));
    check(&vfs, ino, LOGICAL, Some(b"0"));
    let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
    rt.block_on(vfs.write_fh(fh, ino, 0, b"1234567890"))
        .unwrap();
    check(&vfs, ino, LOGICAL, Some(b"10"));
    check(&vfs, ino, PENDING, Some(b"10"));
    rt.block_on(vfs.fsync(ino, false)).unwrap();
    check(&vfs, ino, CACHED, Some(b"10"));
}

#[test]
fn directory_is_not_recursive_and_symlink_is_not_followed() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let child = published(&meta);
    let link = meta
        .create_symlink(ROOT_INO, b"link", b"file", 0, 0)
        .unwrap();
    mirror(&meta);
    vfs.state
        .upload
        .upload_sticky_errors
        .lock()
        .insert(child, "failed".into());
    for ino in [ROOT_INO, link.ino] {
        check(&vfs, ino, STATE, Some(b"unknown"));
        for name in [LOGICAL, CACHED, PENDING] {
            check(&vfs, ino, name, Some(b"0"));
        }
    }
}

#[test]
fn stored_reserved_names_are_shadowed_on_tracked_and_scratch_inodes() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let tracked = published(&meta);
    let scratch = vfs
        .store_scratch_entry(b"scratch", InodeAttr::new_file(0, ROOT_INO, 0, 0, 0o600))
        .unwrap()
        .ino;
    for name in [LEGACY, STATE, SCRATCH_XATTR_NAME] {
        meta.set_xattr(tracked, name, b"stored", 0).unwrap();
        meta.set_scratch_xattr(scratch, name, b"stored").unwrap();
    }
    for ino in [tracked, scratch] {
        check(&vfs, ino, LEGACY, None);
        check(&vfs, ino, STATE, Some(b"local"));
        check(
            &vfs,
            ino,
            SCRATCH_XATTR_NAME,
            (ino == scratch).then_some(&b"1"[..]),
        );
        let ordinary = b"user.studiofs2.note";
        vfs.set_xattr(ino, ordinary, b"\0bytes", 0).unwrap();
        check(&vfs, ino, ordinary, Some(b"\0bytes"));
        assert_eq!(vfs.list_xattrs(ino).unwrap(), vec![ordinary.to_vec()]);
        vfs.remove_xattr(ino, ordinary).unwrap();
        assert!(vfs.list_xattrs(ino).unwrap().is_empty());
        for name in [
            LEGACY,
            STATE,
            LOGICAL,
            CACHED,
            PENDING,
            SCRATCH_XATTR_NAME,
            b"user.studiofs.",
        ] {
            assert!(matches!(
                vfs.set_xattr(ino, name, b"replace", 0),
                Err(VfsError::ReservedXattr)
            ));
            assert!(matches!(
                vfs.remove_xattr(ino, name),
                Err(VfsError::ReservedXattr)
            ));
        }
    }
    assert_eq!(meta.get_xattr(tracked, LEGACY).unwrap().unwrap(), b"stored");
    assert_eq!(
        meta.get_scratch_xattr(scratch, LEGACY).unwrap().unwrap(),
        b"stored"
    );
}

#[test]
fn size_probe_holds_byte_snapshot_until_invalidation_but_state_is_live() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    check(&vfs, ino, STATE, Some(b"unknown"));
    assert_eq!(vfs.get_xattr_size(ino, PENDING).unwrap(), Some(7));
    vfs.cached_store()
        .submit_upload_with_payload(ino, 0, None, 905, 1, 123);
    assert_eq!(vfs.inode_byte_counts(ino).pending_bytes, Some(123));
    vfs.invalidate_attr_read_cache([ROOT_INO]);
    check(&vfs, ino, STATE, Some(b"local"));
    assert_eq!(vfs.get_xattr(ino, PENDING).unwrap().unwrap(), b"unknown");
    vfs.retire_all_attr_read_observations();
    check(&vfs, ino, PENDING, Some(b"123"));
}

#[test]
fn ignored_file_reports_local_size_after_writes() {
    let (_tmp, rt, vfs, _meta) = fixture();
    let dir = vfs
        .mkdir(ROOT_INO, b".Spotlight-V100", 0, 0, 0o755)
        .unwrap();
    let ino = vfs.create(dir.ino, b"tmp", 0, 0, 0o600).unwrap().ino;
    assert!(vfs.is_synthesized_ignored_ino(ino));
    check(&vfs, ino, STATE, Some(b"local"));
    check(&vfs, ino, LOGICAL, Some(b"0"));
    rt.block_on(vfs.write(ino, 0, b"bytes")).unwrap();
    check(&vfs, ino, LOGICAL, Some(b"5"));
}

#[test]
fn read_access_is_checked_even_on_a_memo_hit() {
    let (_tmp, _rt, vfs, meta) = fixture();
    let ino = published(&meta);
    check(&vfs, ino, LOGICAL, Some(b"0"));
    vfs.set_acl_rule(ino, &vfs.acl_principal, AccessLevel::NoAccess)
        .unwrap();
    check(&vfs, ino, LOGICAL, None);
    check(&vfs, ino, STATE, None);
}
