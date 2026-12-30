//! Two mounted peers over disposable loopback controllers. No object service
//! is required: this port never contacts a provider.
#![cfg(all(feature = "postgres", feature = "redis", feature = "test-byos"))]

use std::sync::Arc;
use studiofs_data::crypto::{
    VolumeMasterKey,
    byos::{Binding, Credentials, Sealed},
};
use studiofs_meta::attachments::*;
use studiofs_meta::contract_harness::attachments::{
    activate_attachments, provision_attachment_volume,
};
use studiofs_meta::engine::MetaFormat;
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::schema::{AccessLevel, FormatInfo, ROOT_INO};
use studiofs_meta::{MetaEngine, MetaError, MetaOpenOptions, open_meta_engine_with_options};

const SECRET: &[u8] = b"provider-secret-value";

fn client(path: &std::path::Path, format: &FormatInfo, checkpoint: &[u8]) -> Arc<dyn MetaEngine> {
    if !path.exists() {
        let m = RedbMetaEngine::open(path).unwrap();
        m.set_format_info(format).unwrap();
        m.import_serving_checkpoint_bytes(checkpoint).unwrap();
    }
    open_meta_engine_with_options(
        path,
        MetaOpenOptions {
            background_poll: false,
            fresh_client: true,
            ..Default::default()
        },
    )
    .unwrap()
}

fn binding(key: CredentialBinding) -> Binding {
    Binding {
        volume_uuid: key.volume,
        attachment_id: key.attachment,
        generation: key.generation.try_into().unwrap(),
        cred_ref: key.reference,
    }
}

fn sealer() -> CredentialSealer {
    Arc::new(|key| {
        let row = binding(key)
            .seal_for_install(
                &VolumeMasterKey::from_bytes([7; 32]),
                Credentials::new(b"access", SECRET).unwrap(),
            )
            .map_err(|_| AttachmentError::Denied)?;
        Ok(SealedCredential {
            nonce: row.nonce,
            body: row.body,
            tag: row.tag,
        })
    })
}

fn free() -> AttachmentResult<SlotEvidence> {
    Ok(SlotEvidence {
        writable: true,
        parent_access: AccessLevel::ReadWrite,
        occupied: false,
        excluded: false,
    })
}

fn request(parent: u64, name: &[u8]) -> AttachRequest {
    AttachRequest {
        parent,
        name: name.to_vec(),
        source: AttachmentSource {
            endpoint: "https://s3.example.test".into(),
            region: "eu-1".into(),
            bucket: "media".into(),
            prefix: "camera".into(),
        },
    }
}

// The prefix-wide layout installer refuses concurrent schema installs.
static FIXTURE: std::sync::Mutex<()> = std::sync::Mutex::new(());

fn contract(server: &str) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dsn = std::env::var(server).expect("disposable test server required");
    let tmp = studiofs_test_support::workspace_target_tempdir("attachments-");
    let fixture = FIXTURE.lock().unwrap();
    let (fmt, checkpoint) = rt
        .block_on(provision_attachment_volume(&dsn, &tmp.path().join("seed")))
        .unwrap();

    drop(fixture);
    // Before activation both operations refuse without creating any state.
    let early = client(&tmp.path().join("early"), &fmt, &checkpoint);
    let store = early.attachment_store().unwrap();
    assert!(!store.activated());
    assert_eq!(store.refresh(), Ok(None));
    assert_eq!(
        store.attach(&request(ROOT_INO, b"media"), &free, sealer()),
        Err(AttachmentError::NotEnabled)
    );
    early.prepare_for_close().unwrap();
    drop(early);

    rt.block_on(activate_attachments(&dsn, &fmt)).unwrap();

    let a = client(&tmp.path().join("a"), &fmt, &checkpoint);
    let b = client(&tmp.path().join("b"), &fmt, &checkpoint);
    a.sync_metadata().unwrap();
    b.sync_metadata().unwrap();
    let (sa, sb) = (a.attachment_store().unwrap(), b.attachment_store().unwrap());
    assert!(sa.activated() && sb.activated());
    assert_eq!(sa.refresh().unwrap().unwrap().active, []);

    assert_eq!(
        sa.attach(&request(ROOT_INO, b".TrAsH-42"), &free, sealer()),
        Err(AttachmentError::Denied)
    );
    let trash = a
        .create_dir(ROOT_INO, b".Trashes", 0, 0, 0o755)
        .unwrap()
        .ino;
    assert_eq!(
        sa.attach(&request(trash, b"not-tracked"), &free, sealer()),
        Err(AttachmentError::Denied)
    );

    // The parent is local-only until connect publishes pending work.
    let parent = a.create_dir(ROOT_INO, b"shared", 0, 0, 0o755).unwrap().ino;
    let denied = || {
        Ok(SlotEvidence {
            parent_access: AccessLevel::ReadOnly,
            ..free()?
        })
    };
    assert_eq!(
        sa.attach(&request(parent, b"media"), &denied, sealer()),
        Err(AttachmentError::Denied)
    );
    assert_eq!(sa.refresh().unwrap().unwrap().revision, 0);
    let first = sa
        .attach(&request(parent, b"media"), &free, sealer())
        .unwrap();

    // The peer converges through replay, including the new parent.
    let view = sb.refresh().unwrap().unwrap();
    assert_eq!(view.active.as_slice(), std::slice::from_ref(&first));
    assert_eq!(b.lookup(ROOT_INO, b"shared").unwrap().ino, parent);
    let read_only = || Ok(AccessLevel::ReadOnly);
    let no_access = || Ok(AccessLevel::NoAccess);
    assert_eq!(
        sb.credential(&first, &no_access).err(),
        Some(AttachmentError::Denied)
    );
    let row = sb.credential(&first, &read_only).unwrap();
    let opened = binding(CredentialBinding {
        volume: view.volume,
        attachment: first.id,
        generation: first.generation,
        reference: first.credential,
    })
    .open_fetched(
        &VolumeMasterKey::from_bytes([7; 32]),
        Sealed {
            nonce: row.nonce,
            body: row.body,
            tag: row.tag,
        },
    )
    .unwrap();
    assert!(opened.parts() == (&b"access"[..], SECRET));

    // Equal names lose, whether the claim is an attachment or an entry that
    // only the other peer has published.
    assert_eq!(
        sb.attach(&request(parent, b"media"), &free, sealer()),
        Err(AttachmentError::Occupied)
    );
    assert_eq!(
        sb.attach(&request(parent, b"MEDIA"), &free, sealer()),
        Err(AttachmentError::Occupied)
    );
    // Commit the ordinary create after the other peer has read H, so
    // even a stale "free" callback cannot overwrite the winning entry.
    let first_attempt = std::sync::atomic::AtomicBool::new(true);
    let create_wins = || {
        if first_attempt.swap(false, std::sync::atomic::Ordering::SeqCst) {
            a.create_dir(parent, b"Taken", 0, 0, 0o755).unwrap();
            a.flush_metadata().unwrap();
        }
        free()
    };
    assert_eq!(
        sb.attach(&request(parent, b"tAKEN"), &create_wins, sealer()),
        Err(AttachmentError::Occupied)
    );
    assert!(b.lookup(parent, b"Taken").is_ok());

    // An ACL change submitted during evidence collection changes H. The
    // second authorization must observe the revocation before any mutation.
    let first_check = std::sync::atomic::AtomicBool::new(true);
    let revoke = || {
        let level = a
            .get_acl_rule(parent, "*")
            .unwrap()
            .unwrap_or(AccessLevel::ReadWrite);
        if first_check.swap(false, std::sync::atomic::Ordering::SeqCst) {
            b.set_acl_rule(parent, "*", AccessLevel::ReadOnly).unwrap();
            b.flush_metadata().unwrap();
        }
        Ok(SlotEvidence {
            parent_access: level,
            ..free()?
        })
    };
    assert_eq!(
        sa.attach(&request(parent, b"revoked"), &revoke, sealer()),
        Err(AttachmentError::Denied)
    );
    assert_eq!(
        a.get_acl_rule(parent, "*").unwrap(),
        Some(AccessLevel::ReadOnly)
    );
    b.remove_acl_rule(parent, "*").unwrap();
    b.flush_metadata().unwrap();
    a.sync_metadata().unwrap();

    // Racing connects of one name leave exactly one owner.
    let (x, y) = std::thread::scope(|scope| {
        let x = scope.spawn(|| {
            a.attachment_store()
                .unwrap()
                .attach(&request(parent, b"race"), &free, sealer())
        });
        let y = scope.spawn(|| {
            b.attachment_store()
                .unwrap()
                .attach(&request(parent, b"race"), &free, sealer())
        });
        (x.join().unwrap(), y.join().unwrap())
    });
    let winner = match (x, y) {
        (Ok(won), Err(AttachmentError::Occupied)) | (Err(AttachmentError::Occupied), Ok(won)) => {
            won
        }
        other => panic!("{other:?}"),
    };
    assert_eq!(sb.refresh().unwrap().unwrap().active.len(), 2);

    // Retirement needs no credential, no provider, and tolerates a local
    // collision. It removes exactly one binding.
    let collided = || {
        Ok(SlotEvidence {
            occupied: true,
            excluded: true,
            ..free()?
        })
    };
    sb.retire(&first, &collided).unwrap();
    assert_eq!(
        sa.refresh().unwrap().unwrap().active.as_slice(),
        std::slice::from_ref(&winner)
    );
    assert!(matches!(
        sa.credential(&first, &read_only),
        Err(AttachmentError::Stale)
    ));
    assert_eq!(sa.retire(&first, &free), Err(AttachmentError::Stale));

    // A reconnect is a new identity. The replaced one cannot retire it.
    let again = sa
        .attach(&request(parent, b"media"), &free, sealer())
        .unwrap();
    assert!(again.generation > first.generation && again.id != first.id);
    assert_eq!(sb.retire(&first, &free), Err(AttachmentError::Stale));
    sb.retire(&again, &free).unwrap();
    sb.retire(&winner, &free).unwrap();
    let end = sa.refresh().unwrap().unwrap();
    assert_eq!((end.revision, end.active.len()), (6, 0));

    // Ordinary work is untouched by the attachment history.
    a.create_dir(parent, b"after", 0, 0, 0o755).unwrap();
    a.flush_metadata().unwrap();
    b.sync_metadata().unwrap();
    assert!(b.lookup(parent, b"after").is_ok());
    assert!(matches!(
        b.lookup(parent, b"media"),
        Err(MetaError::EntryNotFound { .. })
    ));
    for peer in [a, b] {
        peer.prepare_for_close().unwrap();
    }
}

#[test]
#[ignore = "requires a disposable loopback server in ATTACHMENTS_PG_URL"]
fn attachments_converge_on_postgresql() {
    contract("ATTACHMENTS_PG_URL");
}

#[test]
#[ignore = "requires a disposable loopback server in ATTACHMENTS_VALKEY_URL"]
fn attachments_converge_on_valkey() {
    contract("ATTACHMENTS_VALKEY_URL");
}

fn publication_contract(server: &str) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dsn = std::env::var(server).unwrap();
    let tmp = studiofs_test_support::workspace_target_tempdir("attachment-publish-");
    let fixture = FIXTURE.lock().unwrap();
    let (fmt, checkpoint) = rt
        .block_on(provision_attachment_volume(&dsn, &tmp.path().join("seed")))
        .unwrap();
    drop(fixture);
    rt.block_on(activate_attachments(&dsn, &fmt)).unwrap();
    let a = client(&tmp.path().join("a"), &fmt, &checkpoint);
    let path = tmp.path().join("b");
    let b = client(&path, &fmt, &checkpoint);
    a.sync_metadata().unwrap();
    b.sync_metadata().unwrap();
    let store = a.attachment_store().unwrap();
    let parent = a.create_dir(ROOT_INO, b"photos", 0, 0, 0o755).unwrap().ino;
    a.flush_metadata().unwrap();
    b.sync_metadata().unwrap();
    let local = b.create_dir(parent, b"MEDIA", 0, 0, 0o755).unwrap().ino;
    b.create_dir(local, b"child", 0, 0, 0o755).unwrap();
    b.create_dir(parent, b"independent", 0, 0, 0o755).unwrap();
    let before = a.pg_sync_diagnostics().local_applied_version;
    let peer = Arc::clone(&a);
    studiofs_meta::contract_harness::attachments::before_publication(move || {
        peer.attachment_store()
            .unwrap()
            .attach(&request(parent, b"media"), &free, sealer())
            .unwrap();
    });
    b.flush_metadata().unwrap();
    let root = store.refresh().unwrap().unwrap().active.remove(0);
    a.sync_metadata().unwrap();
    assert_eq!(
        before.map(|v| v + 1),
        a.pg_sync_diagnostics().local_applied_version
    );
    assert!(a.lookup(parent, b"independent").is_ok());
    assert!(
        matches!(
            a.lookup(parent, b"MEDIA"),
            Err(MetaError::EntryNotFound { .. })
        ),
        "attachment must win"
    );
    assert!(a.get_attr(local).is_err(), "no orphaned inode");
    assert!(b.lookup(local, b"child").is_ok());
    let held = b.pg_sync_diagnostics().byos_quarantined_events;
    assert!(held > 0);
    let ack = b.local_outbound_ack_snapshot().unwrap();
    assert!(!ack.is_acknowledged());
    store.retire(&root, &free).unwrap();
    b.prepare_for_close().unwrap();
    drop(b);
    let b = client(&path, &fmt, &checkpoint);
    b.sync_metadata().unwrap();
    assert!(b.lookup(local, b"child").is_ok());
    assert_eq!(b.pg_sync_diagnostics().byos_quarantined_events, held);
    assert_eq!(
        b.local_outbound_ack_snapshot().unwrap().durable_cursor,
        ack.durable_cursor
    );
    b.create_dir(local, b"later", 0, 0, 0o755).unwrap();
    b.create_dir(parent, b"later-ok", 0, 0, 0o755).unwrap();
    b.flush_metadata().unwrap();
    a.sync_metadata().unwrap();
    assert!(a.lookup(parent, b"later-ok").is_ok());
    assert!(a.lookup(parent, b"MEDIA").is_err());
    assert!(a.lookup(local, b"later").is_err());
    assert!(b.lookup(local, b"later").is_ok());
    // A writer that saw neither transition must also hold pre-retirement work.
    let c = client(&tmp.path().join("c"), &fmt, &checkpoint);
    c.sync_metadata().unwrap();
    c.create_dir(parent, b"stale", 0, 0, 0o755).unwrap();
    let d = client(&tmp.path().join("d"), &fmt, &checkpoint);
    d.sync_metadata().unwrap();
    let stale = d.create_dir(parent, b"stale", 0, 0, 0o755).unwrap().ino;
    d.create_dir(stale, b"private", 0, 0, 0o755).unwrap();
    let transient = store
        .attach(&request(parent, b"stale"), &free, sealer())
        .unwrap();
    store.retire(&transient, &free).unwrap();
    let before = a.pg_sync_diagnostics().local_applied_version;
    c.flush_metadata().unwrap();
    assert!(c.pg_sync_diagnostics().byos_quarantined_events > 0);
    a.sync_metadata().unwrap();
    assert_eq!(
        before,
        a.pg_sync_diagnostics().local_applied_version,
        "a quarantined create must not publish parent attributes"
    );
    assert!(a.lookup(parent, b"stale").is_err());
    store.refresh().unwrap();
    a.create_dir(parent, b"stale", 0, 0, 0o755).unwrap();
    a.flush_metadata().unwrap();
    b.sync_metadata().unwrap();
    let fresh = b.lookup(parent, b"stale").unwrap().ino;
    // Reservations follow a directory through an ordinary rename, but
    // replacing it, removing it or moving it into Trash must not publish.
    for (i, action) in [
        "rename",
        "remove",
        "replace",
        "trash",
        "link",
        "alias",
        "claim",
        "recursive",
    ]
    .iter()
    .enumerate()
    {
        let name = format!("branch-{i}");
        let name = name.as_bytes();
        let writer = client(&tmp.path().join(format!("writer-{i}")), &fmt, &checkpoint);
        writer.sync_metadata().unwrap();
        let anchor = a.create_dir(ROOT_INO, name, 0, 0, 0o755).unwrap().ino;
        let leaf = (*action == "recursive")
            .then(|| a.create_dir(anchor, b"leaf", 0, 0, 0o755).unwrap().ino);
        let source = format!("source-{i}");
        a.create_dir(ROOT_INO, source.as_bytes(), 0, 0, 0o755)
            .unwrap();
        a.flush_metadata().unwrap();
        if *action != "alias" {
            writer.sync_metadata().unwrap();
        }
        let attached = store
            .attach(&request(anchor, b"images"), &free, sealer())
            .unwrap();
        let moved = format!("valid-{i}");
        match *action {
            "rename" => writer
                .rename(ROOT_INO, name, ROOT_INO, moved.as_bytes())
                .unwrap(),
            "claim" => writer
                .rename(ROOT_INO, source.as_bytes(), anchor, b"IMAGES")
                .unwrap(),
            "recursive" => {
                writer.rmdir(anchor, b"leaf").unwrap();
                writer.rmdir(ROOT_INO, name).unwrap();
            }
            "remove" => writer.rmdir(ROOT_INO, name).unwrap(),
            "replace" => writer
                .rename(ROOT_INO, source.as_bytes(), ROOT_INO, name)
                .unwrap(),
            "trash" => {
                let trash = writer
                    .create_dir(ROOT_INO, b".TrAsH-1000", 0, 0, 0o755)
                    .unwrap()
                    .ino;
                writer.rename(ROOT_INO, name, trash, b"lost").unwrap();
            }
            "link" => {
                let file = writer
                    .create_symlink(anchor, b"src", b"dest", 0, 0)
                    .unwrap()
                    .ino;
                writer.link_atomic(file, anchor, b"IMAGES").unwrap();
            }
            "alias" => {
                let alias = writer.create_dir(ROOT_INO, name, 0, 0, 0o755).unwrap().ino;
                writer.create_dir(alias, b"images", 0, 0, 0o755).unwrap();
            }
            _ => unreachable!(),
        }
        let sibling = format!("ok-{i}");
        writer
            .create_dir(ROOT_INO, sibling.as_bytes(), 0, 0, 0o755)
            .unwrap();
        writer.flush_metadata().unwrap();
        a.sync_metadata().unwrap();
        assert!(a.lookup(ROOT_INO, sibling.as_bytes()).is_ok(), "{action}");
        assert_eq!(
            a.lookup(
                ROOT_INO,
                if *action == "rename" {
                    moved.as_bytes()
                } else {
                    name
                }
            )
            .unwrap()
            .ino,
            anchor,
            "{action}"
        );
        assert!(a.lookup(anchor, b"images").is_err(), "{action}");
        assert_eq!(
            writer.pg_sync_diagnostics().byos_quarantined_events == 0,
            *action == "rename",
            "{action}"
        );
        if let Some(leaf) = leaf {
            assert_eq!(a.lookup(anchor, b"leaf").unwrap().ino, leaf);
            assert!(
                a.get_attr(leaf).is_ok(),
                "recursive delete split the dentry from its inode"
            );
        }
        store.retire(&attached, &free).unwrap();
        writer.prepare_for_close().unwrap();
    }
    // History outlives the ordinary directory. An old claim on that
    // directory must not poison independent operations on reconnect.
    let gone = a.create_dir(ROOT_INO, b"gone", 0, 0, 0o755).unwrap().ino;
    a.flush_metadata().unwrap();
    c.sync_metadata().unwrap();
    c.create_dir(gone, b"reserved", 0, 0, 0o755).unwrap();
    c.create_dir(ROOT_INO, b"unrelated", 0, 0, 0o755).unwrap();
    let old = store
        .attach(&request(gone, b"reserved"), &free, sealer())
        .unwrap();
    store.retire(&old, &free).unwrap();
    // The disconnecting client has already observed retirement on success.
    a.rmdir(ROOT_INO, b"gone").unwrap();
    a.flush_metadata().unwrap();
    b.sync_metadata().unwrap();
    assert!(b.lookup(ROOT_INO, b"gone").is_err());
    c.flush_metadata().unwrap();
    a.sync_metadata().unwrap();
    assert!(a.lookup(ROOT_INO, b"unrelated").is_ok());
    assert!(a.lookup(gone, b"reserved").is_err());
    // A stale create must not merge private descendants into a new
    // ordinary directory which reused the name after retirement.
    d.flush_metadata().unwrap();
    a.sync_metadata().unwrap();
    assert!(
        a.lookup(fresh, b"private").is_err(),
        "stale descendants escaped through directory merge"
    );
    assert!(d.pg_sync_diagnostics().byos_quarantined_events > 0);
    assert!(d.lookup(stale, b"private").is_ok());
    d.prepare_for_close().unwrap();
    for peer in [a, b, c] {
        peer.prepare_for_close().unwrap();
    }
}

#[test]
#[ignore = "disposable loopback PostgreSQL"]
fn protected_publication_on_postgresql() {
    publication_contract("ATTACHMENTS_PG_URL");
}
#[test]
#[ignore = "disposable loopback Valkey"]
fn protected_publication_on_valkey() {
    publication_contract("ATTACHMENTS_VALKEY_URL");
}

#[derive(Clone, Copy)]
enum PublicationCase {
    Crash,
    Lost,
    Unlink,
    Tier,
    Retry,
    HeadRace,
    Scratch,
    Ancestor,
    Links,
    Split,
    SplitParent,
    HeldRename,
    QueuedXattr,
    ReplaceSinglePage,
    ReplacePages,
    CanonicalEdit,
    CanonicalCreate,
    CanonicalEditSplit,
    CanonicalCreateSplit,
    StaleRmdir,
    StaleRename,
    AliasMove,
    AliasSplit,
    FoldCreate,
    FoldDelete,
    FoldRename,
    FoldMove,
    FoldRemove,
    FoldExact,
    HeldEdit,
    QueuedSibling,
    LateHold,
    HeldParent,
    HeldRoot,
    HeldLinks,
    PendingParent,
    ParentControl,
    AttachRace,
    Retained,
}

fn publication_case(server: &str, case: PublicationCase) {
    use studiofs_meta::contract_harness::attachments::{before_publication, interrupt_publication};
    use studiofs_meta::tier::{TierChange, TierError, TierTarget};
    if matches!(
        case,
        PublicationCase::Split
            | PublicationCase::SplitParent
            | PublicationCase::ReplaceSinglePage
            | PublicationCase::ReplacePages
            | PublicationCase::CanonicalEdit
            | PublicationCase::CanonicalCreate
            | PublicationCase::CanonicalEditSplit
            | PublicationCase::CanonicalCreateSplit
            | PublicationCase::StaleRmdir
            | PublicationCase::StaleRename
            | PublicationCase::AliasMove
            | PublicationCase::AliasSplit
            | PublicationCase::FoldCreate
            | PublicationCase::FoldDelete
            | PublicationCase::FoldRename
            | PublicationCase::FoldMove
            | PublicationCase::FoldRemove
            | PublicationCase::FoldExact
    ) && std::env::var_os("SFS_SPLIT_TEST").is_none()
    {
        // The child has its own static mutex. Serialize it here with all
        // in-process provisioning against the same disposable controller.
        let fixture = FIXTURE.lock().unwrap();
        let (batches, bytes) = if matches!(case, PublicationCase::ReplaceSinglePage) {
            ("64", "8388608")
        } else {
            ("1", "60000")
        };
        let status = std::process::Command::new(std::env::current_exe().unwrap())
            .env("SFS_SPLIT_TEST", "1")
            .env("STUDIOFS_PG_SYNC_MAX_BATCHES_PER_PAGE", batches)
            .env("STUDIOFS_PG_SYNC_MAX_RESPONSE_BYTES_PER_PAGE", bytes)
            .args([
                "--exact",
                std::thread::current().name().unwrap(),
                "--ignored",
            ])
            .status()
            .unwrap();
        drop(fixture);
        assert!(status.success());
        return;
    }
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dsn = std::env::var(server).unwrap();
    let tmp = studiofs_test_support::workspace_target_tempdir("attachment-publish-");
    let fixture = FIXTURE.lock().unwrap();
    let (fmt, checkpoint) = rt
        .block_on(provision_attachment_volume(&dsn, &tmp.path().join("seed")))
        .unwrap();
    drop(fixture);
    rt.block_on(activate_attachments(&dsn, &fmt)).unwrap();
    let a = client(&tmp.path().join("a"), &fmt, &checkpoint);
    let path = tmp.path().join("b");
    if matches!(case, PublicationCase::Retained) && server == "ATTACHMENTS_VALKEY_URL" {
        // Mounted volume-settings CAS is PostgreSQL-only. Import a writer
        // with retention already enabled to exercise the stale journal.
        let local = RedbMetaEngine::open(&path).unwrap();
        local.set_format_info(&fmt).unwrap();
        local.import_serving_checkpoint_bytes(&checkpoint).unwrap();
        let mut settings = studiofs_meta::trash::VolumeSettings {
            revision: 1,
            ..Default::default()
        };
        settings.trash.set_days(7);
        local
            .apply_replica_serving_state(&[studiofs_meta::MetaEvent::SetVolumeSettings {
                settings,
            }])
            .unwrap();
    }
    let b = client(&path, &fmt, &checkpoint);
    a.sync_metadata().unwrap();
    b.sync_metadata().unwrap();
    let store = a.attachment_store().unwrap();
    let parent = a.create_dir(ROOT_INO, b"photos", 0, 0, 0o755).unwrap().ino;
    a.flush_metadata().unwrap();
    b.sync_metadata().unwrap();

    match case {
        PublicationCase::Retained => {
            let trash = a
                .create_dir(ROOT_INO, b".studiofs-retained", 0, 0, 0o700)
                .unwrap()
                .ino;
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            let retained = b.retained_store().unwrap();
            if server == "ATTACHMENTS_PG_URL" {
                retained.compare_and_set_trash_days(0, 7).unwrap().unwrap();
            }
            b.sync_metadata().unwrap();
            a.sync_metadata().unwrap();
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            let receipt = b.next_inode().unwrap();
            retained
                .retain_namespace_entry(ROOT_INO, b"photos", trash, receipt)
                .unwrap();
            b.create_dir(ROOT_INO, b"before", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            assert_eq!(a.lookup(ROOT_INO, b"photos").unwrap().ino, parent);
            assert!(a.get_attr(receipt).is_err());
            assert!(a.lookup(ROOT_INO, b"before").is_ok());
            let attr = b.get_attr(parent).unwrap();
            b.create_dir(receipt, b"stage", 0, 0, 0o755).unwrap();
            retained
                .restore_retained_entry(
                    receipt,
                    ROOT_INO,
                    b"restored",
                    b"stage",
                    &[studiofs_meta::trash::RetainedSourceFence {
                        ino: parent,
                        ctime: attr.ctime,
                        size: attr.size,
                        content_epoch: attr.content_epoch,
                    }],
                )
                .unwrap();
            b.create_dir(ROOT_INO, b"after", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            assert_eq!(a.lookup(ROOT_INO, b"photos").unwrap().ino, parent);
            assert!(a.get_attr(receipt).is_err());
            assert!(a.lookup(ROOT_INO, b"restored").is_err());
            assert!(a.lookup(ROOT_INO, b"after").is_ok());
        }
        PublicationCase::Scratch => {
            use studiofs_meta::{engine::ScratchDemotion, schema::InodeAttr};
            let inner = a.create_dir(parent, b"inside", 0, 0, 0o755).unwrap().ino;
            let x = a.create_symlink(inner, b"x", b"target", 0, 0).unwrap().ino;
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            let local = b
                .create_symlink(inner, b"local", b"private", 0, 0)
                .unwrap()
                .ino;
            let sink = InodeAttr::new_dir(1 << 40, ROOT_INO, 0, 0, 0o755);
            b.create_scratch_entry(ROOT_INO, b"sink.tmp", &sink)
                .unwrap();
            b.demote_scratch_entry(
                (ROOT_INO, b"photos"),
                (sink.ino, b"photos"),
                &ScratchDemotion {
                    source: parent,
                    displaced: None,
                    frozen: [parent, inner, x, local].into_iter().collect(),
                    files: Default::default(),
                    objects: Default::default(),
                },
            )
            .unwrap();
            b.create_dir(ROOT_INO, b"sibling", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            assert!(a.lookup(ROOT_INO, b"sibling").is_ok());
            assert_eq!(a.lookup(parent, b"inside").unwrap().ino, inner);
            assert_eq!(a.lookup(inner, b"x").unwrap().ino, x);
            assert!(a.get_attr(x).is_ok());
            assert!(a.lookup(inner, b"local").is_err());
        }
        PublicationCase::Ancestor => {
            use studiofs_meta::engine::PathPublication;
            let src = a.create_dir(ROOT_INO, b"src", 0, 0, 0o755).unwrap().ino;
            let f = a.create_symlink(src, b"f", b"target", 0, 0).unwrap().ino;
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            b.rename(ROOT_INO, b"src", parent, b"reserved").unwrap();
            b.flush_metadata().unwrap();
            let end = b.local_outbound_ack_snapshot().unwrap().local_event_end;
            for ino in [f, src, parent] {
                assert_eq!(
                    b.path_publication(&[ino].into_iter().collect(), end)
                        .unwrap(),
                    PathPublication::Quarantined
                );
            }
        }
        PublicationCase::HeldEdit => {
            store
                .attach(&request(ROOT_INO, b"occupied"), &free, sealer())
                .unwrap();
            b.rename(ROOT_INO, b"photos", ROOT_INO, b"occupied")
                .unwrap();
            b.create_dir(parent, b"private", 0, 0, 0o755).unwrap();
            let mut mine = b.get_attr(parent).unwrap();
            mine.mode = 0o710;
            b.set_attr(&mine).unwrap();
            b.flush_metadata().unwrap();
            let mut peer = a.get_attr(parent).unwrap();
            peer.mode = 0o700;
            a.set_attr(&peer).unwrap();
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            assert_eq!(b.get_attr(parent).unwrap().mode, 0o710);
            assert_eq!(a.get_attr(parent).unwrap().mode, 0o700);
            assert!(a.lookup(parent, b"private").is_err());
        }
        PublicationCase::LateHold | PublicationCase::QueuedSibling => {
            store
                .attach(&request(parent, b"occupied"), &free, sealer())
                .unwrap();
            b.create_dir(parent, b"occupied", 0, 0, 0o755).unwrap();
            if matches!(case, PublicationCase::QueuedSibling) {
                b.flush_metadata().unwrap();
            }
            let mut peer = a.get_attr(parent).unwrap();
            peer.mode = 0o700;
            peer.uid = 37;
            a.set_attr(&peer).unwrap();
            a.flush_metadata().unwrap();
            if matches!(case, PublicationCase::LateHold) {
                b.flush_metadata().unwrap();
                assert_eq!(b.get_attr(parent).unwrap().mode, 0o700);
            }
            // The ancestor rename and sibling can be queued before catch-up.
            b.rename(ROOT_INO, b"photos", ROOT_INO, b"moved").unwrap();
            b.create_dir(parent, b"queued", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            for (who, peer) in [("A", &a), ("B", &b)] {
                assert_eq!(peer.lookup(ROOT_INO, b"moved").unwrap().ino, parent);
                let current = peer.get_attr(parent).unwrap();
                assert_eq!((current.mode, current.uid), (0o700, 37), "{who}");
            }
        }
        PublicationCase::HeldParent
        | PublicationCase::HeldRename
        | PublicationCase::QueuedXattr
        | PublicationCase::HeldRoot
        | PublicationCase::HeldLinks
        | PublicationCase::PendingParent
        | PublicationCase::ParentControl => {
            let p = if matches!(case, PublicationCase::HeldRoot) {
                ROOT_INO
            } else {
                parent
            };
            let hold = !matches!(case, PublicationCase::ParentControl);
            let initial = a.get_attr(p).unwrap().nlink;
            for i in 0..5 {
                a.create_dir(p, format!("dir{i}").as_bytes(), 0, 0, 0o755)
                    .unwrap();
            }
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            if matches!(case, PublicationCase::HeldRename) {
                a.create_dir(ROOT_INO, b"source", 0, 0, 0o755).unwrap();
                a.flush_metadata().unwrap();
                b.sync_metadata().unwrap();
                store
                    .attach(&request(p, b"reserved"), &free, sealer())
                    .unwrap();
                b.rename(ROOT_INO, b"source", p, b"reserved").unwrap();
                b.flush_metadata().unwrap();
            } else if hold {
                for name in [b"reserved".as_slice(), b"second"] {
                    store.attach(&request(p, name), &free, sealer()).unwrap();
                    b.create_dir(p, name, 0, 0, 0o755).unwrap();
                }
                b.flush_metadata().unwrap();
                assert!(b.pg_sync_diagnostics().byos_quarantined_events > 0);
                b.rmdir(p, b"second").unwrap();
                b.flush_metadata().unwrap();
            }
            let private = u32::from(hold);
            let pending = matches!(case, PublicationCase::PendingParent);
            for i in 0..5 {
                a.rmdir(p, format!("dir{i}").as_bytes()).unwrap();
            }
            let mut update = a.get_attr(p).unwrap();
            update.mode = 0o700;
            update.uid = 77;
            update.gid = 88;
            update.atime += 900;
            update.ctime = 1_700_000_000_000_000_001;
            a.set_attr(&update).unwrap();
            if pending {
                let mut local = b.get_attr(p).unwrap();
                local.mode = 0o750;
                local.uid = 99;
                local.gid = 44;
                local.atime += 5000;
                local.ctime = 1_700_000_000_000_000_002;
                b.set_attr(&local).unwrap();
            }
            let expected_ctime = if matches!(case, PublicationCase::QueuedXattr) {
                b.set_xattr(p, b"user.changed", b"value", 0).unwrap();
                b.get_attr(p).unwrap().ctime
            } else if pending {
                1_700_000_000_000_000_002
            } else {
                update.ctime
            };
            let snapshot = |peer: &dyn MetaEngine| {
                let attr = peer.get_attr(p).unwrap();
                (attr.mode, attr.uid, attr.gid, attr.atime)
            };
            let expected = if pending {
                snapshot(&*b)
            } else {
                snapshot(&*a)
            };
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            assert_eq!(snapshot(&*b), expected);
            assert_eq!(b.get_attr(p).unwrap().ctime, expected_ctime);
            assert_eq!(b.get_attr(p).unwrap().nlink, initial + private);
            if pending {
                b.flush_metadata().unwrap();
                a.sync_metadata().unwrap();
                assert_eq!(snapshot(&*a), expected);
                assert_eq!(a.get_attr(p).unwrap().ctime, expected_ctime);
                assert_eq!(a.get_attr(p).unwrap().nlink, initial);
            }
            b.prepare_for_close().unwrap();
            drop(b);
            let b = client(&path, &fmt, &checkpoint);
            b.sync_metadata().unwrap();
            assert_eq!(snapshot(&*b), expected);
            assert_eq!(b.get_attr(p).unwrap().ctime, expected_ctime);
            assert_eq!(b.get_attr(p).unwrap().nlink, initial + private);
            if matches!(case, PublicationCase::HeldLinks) {
                b.rename(ROOT_INO, b"photos", ROOT_INO, b"renamed").unwrap();
                b.flush_metadata().unwrap();
                a.sync_metadata().unwrap();
                assert_eq!(a.lookup(ROOT_INO, b"renamed").unwrap().ino, p);
                assert_eq!(a.get_attr(p).unwrap().nlink, initial);
            }
            b.create_dir(p, b"sibling", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            let c = client(&tmp.path().join("c"), &fmt, &checkpoint);
            c.sync_metadata().unwrap();
            for peer in [&a, &c] {
                if matches!(case, PublicationCase::QueuedXattr) {
                    assert_eq!(
                        peer.get_xattr(p, b"user.changed").unwrap().as_deref(),
                        Some(b"value".as_slice())
                    );
                }
                assert_eq!(snapshot(&**peer), expected);
                assert!(peer.get_attr(p).unwrap().ctime >= expected_ctime);
                assert_eq!(peer.get_attr(p).unwrap().nlink, initial + 1);
                assert!(peer.lookup(p, b"reserved").is_err());
            }
            assert_eq!(b.get_attr(p).unwrap().nlink, initial + private + 1);
            if hold {
                assert!(b.lookup(p, b"reserved").is_ok());
            }
            b.prepare_for_close().unwrap();
            a.prepare_for_close().unwrap();
            c.prepare_for_close().unwrap();
            return;
        }
        PublicationCase::Links => {
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            b.create_dir(parent, b"reserved", 0, 0, 0o755).unwrap();
            b.create_dir(parent, b"sibling", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            assert_eq!(a.get_attr(parent).unwrap().nlink, 3);
            assert_eq!(b.get_attr(parent).unwrap().nlink, 4);
        }
        PublicationCase::CanonicalEdit
        | PublicationCase::CanonicalCreate
        | PublicationCase::CanonicalEditSplit
        | PublicationCase::CanonicalCreateSplit => {
            let create = matches!(
                case,
                PublicationCase::CanonicalCreate | PublicationCase::CanonicalCreateSplit
            );
            let split = matches!(
                case,
                PublicationCase::CanonicalEditSplit | PublicationCase::CanonicalCreateSplit
            );
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            b.create_dir(parent, b"reserved", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            assert!(b.pg_sync_diagnostics().byos_quarantined_events > 0);
            let alias = b.create_dir(parent, b"box", 0, 0, 0o755).unwrap().ino;
            let owner = a.create_dir(parent, b"Box", 0, 0, 0o755).unwrap().ino;
            let existing =
                (!create).then(|| a.create_dir(owner, b"item", 11, 12, 0o711).unwrap().ino);
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            assert_eq!(b.lookup(parent, b"Box").unwrap().ino, owner);
            assert_eq!(b.lookup(parent, b"box").unwrap().ino, alias);
            let canonical = existing
                .unwrap_or_else(|| b.create_dir(owner, b"item", 21, 22, 0o720).unwrap().ino);
            let child = b.create_dir(canonical, b"child", 0, 0, 0o755).unwrap().ino;
            let mut edited = b.get_attr(canonical).unwrap();
            edited.mode = 0o750;
            edited.uid = 51;
            edited.gid = 52;
            edited.mtime = 1_830_000_000_000_000_000;
            edited.ctime = 1_930_000_000_000_000_000;
            b.set_attr(&edited).unwrap();
            let pad = |i| {
                for j in 0..2 {
                    b.set_xattr(
                        ROOT_INO,
                        format!("user.pad{i}{j}").as_bytes(),
                        &vec![42; 36000],
                        0,
                    )
                    .unwrap();
                }
            };
            if split {
                pad(0);
            }
            let other = b.create_dir(alias, b"item", 31, 32, 0o731).unwrap().ino;
            assert_ne!(canonical, other);
            // Replay drops edits to the losing identity.
            let mut discarded = b.get_attr(other).unwrap();
            discarded.uid = 91;
            discarded.ctime = 1_940_000_000_000_000_000;
            b.set_attr(&discarded).unwrap();
            b.rename(alias, b"item", ROOT_INO, b"moved").unwrap();
            pad(1);
            // This edit must reach only the second move.
            let mut later = edited.clone();
            if split {
                later.uid = 61;
                later.mtime += 7;
                later.ctime += 7;
                b.set_attr(&later).unwrap();
            }
            b.rename(ROOT_INO, b"moved", parent, b"again").unwrap();
            interrupt_publication(false);
            assert!(
                b.flush_metadata()
                    .unwrap_err()
                    .to_string()
                    .contains("fixture stopped")
            );
            let check = |peer: &dyn MetaEngine, dst, name: &[u8]| {
                assert_eq!(peer.lookup(dst, name).unwrap().ino, canonical);
                let at = peer.get_attr(canonical).unwrap();
                assert_eq!(at.parent, dst);
                let edited = if name == b"again" { &later } else { &edited };
                assert_eq!(
                    (at.uid, at.gid, at.mode, at.mtime, at.ctime),
                    (
                        edited.uid,
                        edited.gid,
                        edited.mode,
                        edited.mtime,
                        edited.ctime
                    )
                );
                assert_eq!(at.nlink, 3);
                assert_eq!(peer.lookup(canonical, b"child").unwrap().ino, child);
            };
            let head = || a.pg_sync_diagnostics().local_applied_version.unwrap();
            let mut phases = vec![];
            for _ in 0..8 {
                let prev = head();
                a.sync_metadata_for_invalidation_poll().unwrap();
                if head() == prev {
                    break;
                }
                assert_eq!(head(), prev + 1);
                if a.lookup(parent, b"again").is_ok() {
                    check(&*a, parent, b"again");
                    phases.push(2);
                } else if a.lookup(ROOT_INO, b"moved").is_ok() {
                    check(&*a, ROOT_INO, b"moved");
                    phases.push(1);
                } else {
                    check(&*a, owner, b"item");
                    phases.push(0);
                }
            }
            phases.dedup();
            assert_eq!(phases, if split { vec![0, 1, 2] } else { vec![1, 2] });
            b.sync_metadata().unwrap();
            b.flush_metadata().unwrap();
            check(&*b, parent, b"again");
            b.prepare_for_close().unwrap();
            drop(b);
            let b = client(&path, &fmt, &checkpoint);
            b.sync_metadata().unwrap();
            check(&*b, parent, b"again");
            let c = client(&tmp.path().join("c"), &fmt, &checkpoint);
            c.sync_metadata().unwrap();
            check(&*c, parent, b"again");
            b.prepare_for_close().unwrap();
            c.prepare_for_close().unwrap();
            a.prepare_for_close().unwrap();
            return;
        }
        PublicationCase::StaleRmdir
        | PublicationCase::StaleRename
        | PublicationCase::AliasMove
        | PublicationCase::AliasSplit => {
            let alias = matches!(
                case,
                PublicationCase::AliasMove | PublicationCase::AliasSplit
            );
            let remove = matches!(case, PublicationCase::StaleRmdir);
            let split = matches!(case, PublicationCase::AliasSplit);
            let old = if alias {
                None
            } else {
                let ino = a.create_dir(parent, b"Foo", 0, 0, 0o755).unwrap().ino;
                a.flush_metadata().unwrap();
                b.sync_metadata().unwrap();
                Some(ino)
            };
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            let reserved = b.create_dir(parent, b"reserved", 0, 0, 0o755).unwrap().ino;
            b.flush_metadata().unwrap();
            assert!(b.pg_sync_diagnostics().byos_quarantined_events > 0);

            // B still sees the old inode or an empty slot while A
            // publishes the new owner of Foo.
            let root_links = a.get_attr(ROOT_INO).unwrap().nlink;
            if !alias {
                a.rmdir(parent, b"Foo").unwrap();
            }
            let canonical = a.create_dir(parent, b"Foo", 41, 42, 0o710).unwrap().ino;
            let child = alias.then(|| a.create_dir(canonical, b"child", 0, 0, 0o755).unwrap().ino);
            a.flush_metadata().unwrap();
            assert_ne!(Some(canonical), old);

            let pad = |i| {
                for j in 0..2 {
                    b.set_xattr(
                        ROOT_INO,
                        format!("user.pad{i}{j}").as_bytes(),
                        &vec![42; 36000],
                        0,
                    )
                    .unwrap();
                }
            };
            if alias {
                let spelling: &[u8] = if split { b"Foo" } else { b"foo" };
                b.create_dir(parent, spelling, 0, 0, 0o755).unwrap();
                if split {
                    pad(0);
                }
                b.rename(parent, spelling, ROOT_INO, b"moved").unwrap();
            } else if remove {
                b.rmdir(parent, b"Foo").unwrap();
            } else {
                b.rename(parent, b"Foo", ROOT_INO, b"moved").unwrap();
            }
            pad(1);
            let sibling = b.create_dir(parent, b"later", 0, 0, 0o755).unwrap().ino;
            interrupt_publication(false);
            assert!(
                b.flush_metadata()
                    .unwrap_err()
                    .to_string()
                    .contains("fixture stopped")
            );

            let check = |peer: &dyn MetaEngine, moved: bool, later: bool, private: bool| {
                let mut names = peer
                    .readdir(parent)
                    .unwrap()
                    .into_iter()
                    .map(|d| (d.name, d.ino))
                    .collect::<Vec<_>>();
                names.sort();
                let mut expected = Vec::new();
                if !moved || (!alias && !remove) {
                    expected.push((b"Foo".to_vec(), canonical));
                }
                if later {
                    expected.push((b"later".to_vec(), sibling));
                }
                if private {
                    expected.push((b"reserved".to_vec(), reserved));
                }
                assert_eq!(names, expected);
                assert_eq!(
                    peer.get_attr(parent).unwrap().nlink,
                    2 + u32::try_from(names.len()).unwrap()
                );
                assert_eq!(
                    peer.get_attr(ROOT_INO).unwrap().nlink,
                    root_links + u32::from(moved && !remove)
                );
                if moved && !remove {
                    assert_eq!(
                        peer.lookup(ROOT_INO, b"moved").unwrap().ino,
                        old.unwrap_or(canonical)
                    );
                }
                if let Some(child) = child {
                    assert_eq!(peer.lookup(canonical, b"child").unwrap().ino, child);
                    let attr = peer.get_attr(canonical).unwrap();
                    assert_eq!(attr.parent, if moved { ROOT_INO } else { parent });
                    assert_eq!(
                        (attr.uid, attr.gid, attr.mode, attr.nlink),
                        (41, 42, 0o710, 3)
                    );
                }
            };
            let head = || a.pg_sync_diagnostics().local_applied_version.unwrap();
            let initial = head();
            let mut pages = 0;
            let mut observed = Vec::new();
            for _ in 0..8 {
                a.sync_metadata_for_invalidation_poll().unwrap();
                if head() == initial + pages {
                    break;
                }
                pages += 1;
                assert_eq!(head(), initial + pages);
                let later = a.lookup(parent, b"later").is_ok();
                let moved = remove || a.lookup(ROOT_INO, b"moved").is_ok();
                check(&*a, moved, later, false);
                observed.push((moved, later));
            }
            observed.dedup();
            let mut expected = vec![(true, false), (true, true)];
            if split {
                expected.insert(0, (false, false));
            }
            assert_eq!(observed, expected);
            b.sync_metadata().unwrap();
            b.flush_metadata().unwrap();
            check(&*b, true, true, true);
            b.prepare_for_close().unwrap();
            drop(b);
            let b = client(&path, &fmt, &checkpoint);
            b.sync_metadata().unwrap();
            check(&*b, true, true, true);
            let c = client(&tmp.path().join("c"), &fmt, &checkpoint);
            c.sync_metadata().unwrap();
            check(&*c, true, true, false);
            b.prepare_for_close().unwrap();
            c.prepare_for_close().unwrap();
            a.prepare_for_close().unwrap();
            return;
        }
        PublicationCase::FoldCreate
        | PublicationCase::FoldDelete
        | PublicationCase::FoldRename
        | PublicationCase::FoldMove
        | PublicationCase::FoldRemove
        | PublicationCase::FoldExact => {
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            b.create_dir(parent, b"reserved", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            let canonical = a.create_dir(parent, b"Foo", 0, 0, 0o755).unwrap().ino;
            let accent = a
                .create_dir(parent, "É".as_bytes(), 0, 0, 0o755)
                .unwrap()
                .ino;
            a.flush_metadata().unwrap();
            let mut additional = None;
            if matches!(
                case,
                PublicationCase::FoldMove | PublicationCase::FoldRemove
            ) {
                b.sync_metadata().unwrap();
                assert_eq!(b.lookup(parent, b"foo").unwrap().ino, canonical);
                b.rename(parent, b"Foo", parent, b"foo").unwrap();
                assert!(b.readdir(parent).unwrap().iter().any(|d| d.name == b"Foo"));
                if matches!(case, PublicationCase::FoldMove) {
                    b.rename(parent, b"foo", parent, b"moved").unwrap();
                } else {
                    b.rmdir(parent, b"foo").unwrap();
                }
            } else if matches!(case, PublicationCase::FoldExact) {
                let stage = b.create_dir(parent, b"stage", 0, 0, 0o755).unwrap();
                additional = Some(("foo".to_owned(), stage.ino));
                b.rename(parent, b"stage", parent, b"foo").unwrap();
            } else {
                b.create_dir(parent, b"foo", 0, 0, 0o755).unwrap();
                if matches!(case, PublicationCase::FoldDelete) {
                    b.rmdir(parent, b"foo").unwrap();
                }
                if matches!(case, PublicationCase::FoldRename) {
                    b.rename(parent, b"foo", parent, b"moved").unwrap();
                }
                if matches!(case, PublicationCase::FoldCreate) {
                    b.create_dir(parent, "é".as_bytes(), 0, 0, 0o755).unwrap();
                    let decomposed = "e\u{301}";
                    let child = b
                        .create_dir(parent, decomposed.as_bytes(), 0, 0, 0o755)
                        .unwrap();
                    additional = Some((decomposed.to_owned(), child.ino));
                }
            }
            for i in 0..2 {
                b.set_xattr(
                    parent,
                    format!("user.pad{i}").as_bytes(),
                    &vec![42; 36 * 1024],
                    0,
                )
                .unwrap();
            }
            // After merging and moving the peer directory, the next
            // replay batch can use its original spelling again.
            let later = if matches!(case, PublicationCase::FoldRename) {
                "Foo"
            } else {
                "sibling"
            };
            let sibling = b.create_dir(parent, later.as_bytes(), 0, 0, 0o755).unwrap();
            interrupt_publication(false);
            assert!(
                b.flush_metadata()
                    .unwrap_err()
                    .to_string()
                    .contains("fixture stopped")
            );
            let head = || a.pg_sync_diagnostics().local_applied_version.unwrap();
            let mut last = head();
            let mut pages = Vec::new();
            for _ in 0..6 {
                a.sync_metadata_for_invalidation_poll().unwrap();
                if head() == last {
                    break;
                }
                assert_eq!(head(), last + 1);
                last = head();
                let mut names = a
                    .readdir(parent)
                    .unwrap()
                    .into_iter()
                    .map(|e| (String::from_utf8(e.name).unwrap(), e.ino))
                    .collect::<Vec<_>>();
                names.sort();
                pages.push((names, a.get_attr(parent).unwrap().nlink));
            }
            assert_eq!(pages.len(), 2);
            for (page, (names, links)) in pages.iter().enumerate() {
                let mut expected = vec![("É".to_owned(), accent)];
                match case {
                    PublicationCase::FoldMove | PublicationCase::FoldRename => {
                        expected.push(("moved".to_owned(), canonical))
                    }
                    PublicationCase::FoldRemove => {}
                    _ => expected.push(("Foo".to_owned(), canonical)),
                }
                expected.extend(additional.iter().cloned());
                if page == 1 {
                    expected.push((later.to_owned(), sibling.ino));
                }
                expected.sort();
                assert_eq!(names, &expected);
                assert_eq!(*links, u32::try_from(names.len()).unwrap() + 2);
            }
        }
        PublicationCase::ReplacePages | PublicationCase::ReplaceSinglePage => {
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            let q = a.create_dir(ROOT_INO, b"other", 0, 0, 0o755).unwrap().ino;
            a.create_dir(parent, b"one", 0, 0, 0o755).unwrap();
            a.create_dir(q, b"old", 0, 0, 0o755).unwrap();
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            b.create_dir(parent, b"reserved", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            let pad = |i| {
                for j in 0..2 {
                    b.set_xattr(
                        ROOT_INO,
                        format!("user.pad{i}{j}").as_bytes(),
                        &vec![42; 36000],
                        0,
                    )
                    .unwrap();
                }
            };
            b.create_dir(parent, b"two", 0, 0, 0o755).unwrap();
            pad(1);
            b.rename(parent, b"two", q, b"old").unwrap();
            pad(2);
            b.rmdir(parent, b"one").unwrap();
            pad(3);
            b.rename(q, b"old", parent, b"back").unwrap();
            pad(4);
            b.rmdir(parent, b"back").unwrap();
            interrupt_publication(true);
            assert!(
                b.flush_metadata()
                    .unwrap_err()
                    .to_string()
                    .contains("fixture stopped")
            );
            b.prepare_for_close().unwrap();
            drop(b);
            let b = client(&path, &fmt, &checkpoint);
            b.sync_metadata().unwrap();
            b.flush_metadata().unwrap();
            let c = client(&tmp.path().join("c"), &fmt, &checkpoint);
            c.sync_metadata().unwrap();
            let target = c.pg_sync_diagnostics().local_applied_version;
            let max_pages = if matches!(case, PublicationCase::ReplaceSinglePage) {
                1
            } else {
                16
            };
            for _ in 0..max_pages {
                a.sync_metadata_for_invalidation_poll().unwrap();
                if a.pg_sync_diagnostics().local_applied_version == target {
                    break;
                }
            }
            assert_eq!(a.pg_sync_diagnostics().local_applied_version, target);
            for peer in [&a, &b, &c] {
                assert!(peer.readdir(q).unwrap().is_empty());
            }
            assert_eq!(
                [&a, &b, &c].map(|peer| peer.get_attr(q).unwrap().nlink),
                [2, 2, 2]
            );
            assert_eq!(b.get_attr(parent).unwrap().nlink, 3);
            assert_eq!(c.get_attr(parent).unwrap().nlink, 2);
            b.prepare_for_close().unwrap();
            c.prepare_for_close().unwrap();
            a.prepare_for_close().unwrap();
            return;
        }
        PublicationCase::SplitParent => {
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            b.create_dir(parent, b"reserved", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            a.create_dir(parent, b"seed", 0, 0, 0o755).unwrap();
            let mut peer = a.get_attr(parent).unwrap();
            peer.mode = 0o710;
            peer.uid = 39;
            peer.ctime = 1_700_000_000_000_000_001;
            a.set_attr(&peer).unwrap();
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            let head = || a.pg_sync_diagnostics().local_applied_version.unwrap();
            let mut previous = head();
            let root_links = a.get_attr(ROOT_INO).unwrap().nlink;
            // Two 36 KiB rows cannot share a 60,000-byte batch. Leave
            // room for the Valkey page framing around each individual row.
            let pad = |i| {
                for n in 0..2 {
                    b.set_xattr(
                        parent,
                        format!("user.pad{i}-{n}").as_bytes(),
                        &vec![42; 36 * 1024],
                        0,
                    )
                    .unwrap();
                }
            };
            let child = b.create_dir(parent, b"stage", 0, 0, 0o755).unwrap().ino;
            pad(0);
            b.rename(parent, b"stage", ROOT_INO, b"moved").unwrap();
            pad(1);
            b.rmdir(parent, b"seed").unwrap();
            interrupt_publication(false);
            assert!(
                b.flush_metadata()
                    .unwrap_err()
                    .to_string()
                    .contains("fixture stopped")
            );
            let mut states = Vec::new();
            for _ in 0..16 {
                a.sync_metadata_for_invalidation_poll().unwrap();
                if head() == previous {
                    break;
                }
                assert_eq!(head(), previous + 1);
                previous = head();
                let seed = a.lookup(parent, b"seed").is_ok();
                let stage = a.lookup(parent, b"stage").is_ok();
                let moved = a.lookup(ROOT_INO, b"moved").is_ok();
                let attr = a.get_attr(parent).unwrap();
                assert_eq!((attr.mode, attr.uid), (0o710, 39));
                assert_eq!(
                    attr.nlink,
                    2 + u32::from(seed) + u32::from(stage),
                    "page {previous}, seed={seed}, stage={stage}, moved={moved}"
                );
                assert_eq!(
                    a.get_attr(ROOT_INO).unwrap().nlink,
                    root_links + u32::from(moved)
                );
                assert!(a.lookup(parent, b"reserved").is_err());
                if stage || moved {
                    assert_eq!(
                        a.get_attr(child).unwrap().parent,
                        if moved { ROOT_INO } else { parent }
                    );
                }
                states.push((seed, stage, moved));
            }
            states.dedup();
            assert_eq!(
                states,
                [
                    (true, true, false),
                    (true, false, true),
                    (false, false, true)
                ]
            );
            let mut pending = b.get_attr(parent).unwrap();
            pending.mode = 0o750;
            b.set_attr(&pending).unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            assert_eq!(a.get_attr(parent).unwrap().mode, 0o750);
            assert_eq!(a.get_attr(parent).unwrap().nlink, 2);
            assert!(b.lookup(parent, b"reserved").is_ok());
            assert_eq!(b.get_attr(parent).unwrap().nlink, 3);
        }
        PublicationCase::Split => {
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            b.create_dir(parent, b"reserved", 0, 0, 0o755).unwrap();
            let d = b
                .create_dir(ROOT_INO, b"independent", 0, 0, 0o755)
                .unwrap()
                .ino;
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            let head = || a.pg_sync_diagnostics().local_applied_version.unwrap();
            let initial = head();
            let set = |peer: &dyn MetaEngine, level| {
                for i in 0..16 {
                    peer.set_acl_rule(d, &format!("guest-{i:060}"), level)
                        .unwrap()
                }
            };
            set(&*b, AccessLevel::ReadOnly);
            b.set_xattr(d, b"user.pad", &vec![42; 59000], 0).unwrap();
            interrupt_publication(false);
            assert!(
                b.flush_metadata()
                    .unwrap_err()
                    .to_string()
                    .contains("fixture stopped")
            );
            a.sync_metadata().unwrap();
            a.sync_metadata().unwrap();
            assert!(head() >= initial + 2, "must split the original request");
            set(&*a, AccessLevel::ReadWrite);
            a.flush_metadata().unwrap();
            set(&*b, AccessLevel::ReadOnly);
            for _ in 0..4 {
                b.sync_metadata().unwrap();
            }
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            for peer in [&a, &b] {
                assert_eq!(
                    peer.get_acl_rule(d, &format!("guest-{:060}", 3)).unwrap(),
                    Some(AccessLevel::ReadOnly)
                );
            }
        }
        PublicationCase::AttachRace => {
            b.create_dir(parent, b"first", 0, 0, 0o755).unwrap();
            let peer = a.clone();
            before_publication(move || {
                peer.create_dir(parent, b"winner", 0, 0, 0o755).unwrap();
                peer.flush_metadata().unwrap();
            });
            b.attachment_store()
                .unwrap()
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            a.sync_metadata().unwrap();
            assert!(a.lookup(parent, b"first").is_ok());
        }
        PublicationCase::Tier | PublicationCase::Retry | PublicationCase::HeadRace => {
            let peer = Arc::clone(&a);
            before_publication(move || {
                if matches!(case, PublicationCase::HeadRace) {
                    peer.create_dir(parent, b"concurrent", 0, 0, 0o755).unwrap();
                    peer.flush_metadata().unwrap();
                    return;
                }
                peer.attachment_store()
                    .unwrap()
                    .attach(&request(parent, b"reserved"), &free, sealer())
                    .unwrap();
            });
            if matches!(case, PublicationCase::Tier) {
                let tiers = b.tier_policy_store().unwrap();
                let sample = tiers.sample(TierTarget::Volume).unwrap();
                let outcome =
                    tiers.compare_and_set(&sample, TierChange::Configure(Some("archive".into())));
                assert!(
                    matches!(outcome, Err(TierError::Stale)),
                    "expected stale, got {:?}",
                    outcome.err()
                );
            } else {
                b.create_dir(parent, b"ok", 0, 0, 0o755).unwrap();
                b.flush_metadata().unwrap();
                a.sync_metadata().unwrap();
                assert!(a.lookup(parent, b"ok").is_ok());
                if matches!(case, PublicationCase::HeadRace) {
                    assert!(b.lookup(parent, b"concurrent").is_ok());
                }
            }
            assert!(b.pg_sync_diagnostics().last_sync_error.is_none());
        }
        PublicationCase::Unlink => {
            let x = a.create_symlink(parent, b"x", b"target", 0, 0).unwrap().ino;
            a.link_atomic(x, ROOT_INO, b"other").unwrap();
            a.flush_metadata().unwrap();
            b.sync_metadata().unwrap();
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            b.unlink(parent, b"x").unwrap();
            b.rmdir(ROOT_INO, b"photos").unwrap();
            b.create_dir(ROOT_INO, b"sibling", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            assert_eq!(a.lookup(parent, b"x").unwrap().ino, x);
            assert_eq!(a.get_attr(x).unwrap().nlink, 2, "partial unlink");
            assert!(a.lookup(ROOT_INO, b"sibling").is_ok());
            a.unlink(ROOT_INO, b"other").unwrap();
            assert!(a.get_attr(x).is_ok());
        }
        PublicationCase::Lost | PublicationCase::Crash => {
            store
                .attach(&request(parent, b"reserved"), &free, sealer())
                .unwrap();
            b.create_dir(parent, b"reserved", 0, 0, 0o755).unwrap();
            b.flush_metadata().unwrap();
            assert!(b.pg_sync_diagnostics().byos_quarantined_events > 0);
            b.create_dir(parent, b"ephemeral", 0, 0, 0o755).unwrap();
            b.create_dir(parent, b"before", 0, 0, 0o755).unwrap();
            interrupt_publication(matches!(case, PublicationCase::Lost));
            assert!(
                b.flush_metadata()
                    .unwrap_err()
                    .to_string()
                    .contains("fixture stopped")
            );
            b.prepare_for_close().unwrap();
            drop(b);
            a.sync_metadata().unwrap();
            a.rmdir(parent, b"ephemeral").unwrap();
            a.rename(parent, b"before", parent, b"after").unwrap();
            a.flush_metadata().unwrap();
            let head = a.pg_sync_diagnostics().local_applied_version;
            let b = client(&path, &fmt, &checkpoint);
            b.sync_metadata().unwrap();
            b.flush_metadata().unwrap();
            a.sync_metadata().unwrap();
            assert_eq!(
                a.pg_sync_diagnostics().local_applied_version,
                head,
                "repeated a committed publication"
            );
            assert!(a.lookup(parent, b"ephemeral").is_err());
            assert!(a.lookup(parent, b"before").is_err());
            assert!(a.lookup(parent, b"after").is_ok());
            b.prepare_for_close().unwrap();
            a.prepare_for_close().unwrap();
            return;
        }
    }
    b.prepare_for_close().unwrap();
    a.prepare_for_close().unwrap();
}
macro_rules! publication {
    ($test:ident,$server:literal,$case:ident) => {
        #[test]
        #[ignore = "requires disposable loopback metadata"]
        fn $test() {
            publication_case($server, PublicationCase::$case);
        }
    };
}
publication!(publication_pg_lost, "ATTACHMENTS_PG_URL", Lost);
publication!(publication_pg_crash, "ATTACHMENTS_PG_URL", Crash);
publication!(publication_pg_unlink, "ATTACHMENTS_PG_URL", Unlink);
publication!(publication_pg_tier, "ATTACHMENTS_PG_URL", Tier);
publication!(publication_pg_retry, "ATTACHMENTS_PG_URL", Retry);
publication!(publication_valkey_lost, "ATTACHMENTS_VALKEY_URL", Lost);
publication!(publication_valkey_crash, "ATTACHMENTS_VALKEY_URL", Crash);
publication!(publication_valkey_unlink, "ATTACHMENTS_VALKEY_URL", Unlink);
publication!(publication_valkey_tier, "ATTACHMENTS_VALKEY_URL", Tier);
publication!(publication_valkey_retry, "ATTACHMENTS_VALKEY_URL", Retry);
publication!(publication_pg_head_race, "ATTACHMENTS_PG_URL", HeadRace);
publication!(
    publication_valkey_head_race,
    "ATTACHMENTS_VALKEY_URL",
    HeadRace
);
publication!(publication_pg_review_scratch, "ATTACHMENTS_PG_URL", Scratch);
publication!(
    publication_pg_review_ancestor,
    "ATTACHMENTS_PG_URL",
    Ancestor
);
publication!(publication_pg_review_links, "ATTACHMENTS_PG_URL", Links);
publication!(
    publication_pg_parent_split_pages,
    "ATTACHMENTS_PG_URL",
    SplitParent
);
publication!(
    publication_valkey_parent_split_pages,
    "ATTACHMENTS_VALKEY_URL",
    SplitParent
);
publication!(
    publication_pg_binding_stale_rmdir,
    "ATTACHMENTS_PG_URL",
    StaleRmdir
);
publication!(
    publication_pg_binding_stale_rename,
    "ATTACHMENTS_PG_URL",
    StaleRename
);
publication!(
    publication_pg_binding_alias_move,
    "ATTACHMENTS_PG_URL",
    AliasMove
);
publication!(
    publication_pg_binding_alias_split,
    "ATTACHMENTS_PG_URL",
    AliasSplit
);
publication!(
    publication_valkey_binding_stale_rmdir,
    "ATTACHMENTS_VALKEY_URL",
    StaleRmdir
);
publication!(
    publication_valkey_binding_stale_rename,
    "ATTACHMENTS_VALKEY_URL",
    StaleRename
);
publication!(
    publication_valkey_binding_alias_move,
    "ATTACHMENTS_VALKEY_URL",
    AliasMove
);
publication!(
    publication_valkey_binding_alias_split,
    "ATTACHMENTS_VALKEY_URL",
    AliasSplit
);
publication!(
    publication_pg_replace_single_page,
    "ATTACHMENTS_PG_URL",
    ReplaceSinglePage
);
publication!(
    publication_valkey_replace_single_page,
    "ATTACHMENTS_VALKEY_URL",
    ReplaceSinglePage
);
publication!(
    publication_pg_canonical_edit,
    "ATTACHMENTS_PG_URL",
    CanonicalEdit
);
publication!(
    publication_pg_canonical_create,
    "ATTACHMENTS_PG_URL",
    CanonicalCreate
);
publication!(
    publication_pg_canonical_edit_split,
    "ATTACHMENTS_PG_URL",
    CanonicalEditSplit
);
publication!(
    publication_pg_canonical_create_split,
    "ATTACHMENTS_PG_URL",
    CanonicalCreateSplit
);
publication!(
    publication_valkey_canonical_edit,
    "ATTACHMENTS_VALKEY_URL",
    CanonicalEdit
);
publication!(
    publication_valkey_canonical_create,
    "ATTACHMENTS_VALKEY_URL",
    CanonicalCreate
);
publication!(
    publication_valkey_canonical_edit_split,
    "ATTACHMENTS_VALKEY_URL",
    CanonicalEditSplit
);
publication!(
    publication_valkey_canonical_create_split,
    "ATTACHMENTS_VALKEY_URL",
    CanonicalCreateSplit
);
publication!(publication_pg_fold_create, "ATTACHMENTS_PG_URL", FoldCreate);
publication!(publication_pg_fold_delete, "ATTACHMENTS_PG_URL", FoldDelete);
publication!(publication_pg_fold_rename, "ATTACHMENTS_PG_URL", FoldRename);
publication!(publication_pg_fold_move, "ATTACHMENTS_PG_URL", FoldMove);
publication!(publication_pg_fold_remove, "ATTACHMENTS_PG_URL", FoldRemove);
publication!(publication_pg_fold_exact, "ATTACHMENTS_PG_URL", FoldExact);
publication!(
    publication_valkey_fold_create,
    "ATTACHMENTS_VALKEY_URL",
    FoldCreate
);
publication!(
    publication_valkey_fold_delete,
    "ATTACHMENTS_VALKEY_URL",
    FoldDelete
);
publication!(
    publication_valkey_fold_rename,
    "ATTACHMENTS_VALKEY_URL",
    FoldRename
);
publication!(
    publication_valkey_fold_move,
    "ATTACHMENTS_VALKEY_URL",
    FoldMove
);
publication!(
    publication_valkey_fold_remove,
    "ATTACHMENTS_VALKEY_URL",
    FoldRemove
);
publication!(
    publication_valkey_fold_exact,
    "ATTACHMENTS_VALKEY_URL",
    FoldExact
);
publication!(
    publication_pg_review_held_rename,
    "ATTACHMENTS_PG_URL",
    HeldRename
);
publication!(
    publication_pg_review_queued_xattr,
    "ATTACHMENTS_PG_URL",
    QueuedXattr
);
publication!(
    publication_pg_review_replace_pages,
    "ATTACHMENTS_PG_URL",
    ReplacePages
);
publication!(
    publication_valkey_review_held_rename,
    "ATTACHMENTS_VALKEY_URL",
    HeldRename
);
publication!(
    publication_valkey_review_queued_xattr,
    "ATTACHMENTS_VALKEY_URL",
    QueuedXattr
);
publication!(
    publication_valkey_review_replace_pages,
    "ATTACHMENTS_VALKEY_URL",
    ReplacePages
);
publication!(publication_pg_review_split, "ATTACHMENTS_PG_URL", Split);
publication!(
    publication_pg_review_attachrace,
    "ATTACHMENTS_PG_URL",
    AttachRace
);
publication!(
    publication_valkey_review_scratch,
    "ATTACHMENTS_VALKEY_URL",
    Scratch
);
publication!(
    publication_valkey_review_ancestor,
    "ATTACHMENTS_VALKEY_URL",
    Ancestor
);
publication!(
    publication_valkey_review_links,
    "ATTACHMENTS_VALKEY_URL",
    Links
);
publication!(
    publication_valkey_review_split,
    "ATTACHMENTS_VALKEY_URL",
    Split
);
publication!(
    publication_valkey_review_attachrace,
    "ATTACHMENTS_VALKEY_URL",
    AttachRace
);

publication!(
    publication_pg_review_retained,
    "ATTACHMENTS_PG_URL",
    Retained
);
publication!(
    publication_valkey_review_retained,
    "ATTACHMENTS_VALKEY_URL",
    Retained
);
publication!(
    publication_pg_parent_peer_attributes,
    "ATTACHMENTS_PG_URL",
    HeldParent
);
publication!(publication_pg_parent_root, "ATTACHMENTS_PG_URL", HeldRoot);
publication!(
    publication_pg_parent_peer_removals,
    "ATTACHMENTS_PG_URL",
    HeldLinks
);
publication!(
    publication_pg_parent_pending_edit,
    "ATTACHMENTS_PG_URL",
    PendingParent
);
publication!(
    publication_pg_parent_control,
    "ATTACHMENTS_PG_URL",
    ParentControl
);
publication!(
    publication_valkey_parent_peer_attributes,
    "ATTACHMENTS_VALKEY_URL",
    HeldParent
);
publication!(
    publication_valkey_parent_root,
    "ATTACHMENTS_VALKEY_URL",
    HeldRoot
);
publication!(
    publication_valkey_parent_peer_removals,
    "ATTACHMENTS_VALKEY_URL",
    HeldLinks
);
publication!(
    publication_valkey_parent_pending_edit,
    "ATTACHMENTS_VALKEY_URL",
    PendingParent
);
publication!(
    publication_valkey_parent_control,
    "ATTACHMENTS_VALKEY_URL",
    ParentControl
);
publication!(
    publication_pg_parent_held_edit,
    "ATTACHMENTS_PG_URL",
    HeldEdit
);
publication!(
    publication_pg_parent_queued_sibling,
    "ATTACHMENTS_PG_URL",
    QueuedSibling
);
publication!(
    publication_pg_parent_late_hold,
    "ATTACHMENTS_PG_URL",
    LateHold
);
publication!(
    publication_valkey_parent_held_edit,
    "ATTACHMENTS_VALKEY_URL",
    HeldEdit
);
publication!(
    publication_valkey_parent_queued_sibling,
    "ATTACHMENTS_VALKEY_URL",
    QueuedSibling
);
publication!(
    publication_valkey_parent_late_hold,
    "ATTACHMENTS_VALKEY_URL",
    LateHold
);
