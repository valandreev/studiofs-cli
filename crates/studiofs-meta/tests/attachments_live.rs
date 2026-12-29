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

fn contract(server: &str) {
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dsn = std::env::var(server).expect("disposable test server required");
    let tmp = studiofs_test_support::workspace_target_tempdir("attachments-");
    let (fmt, checkpoint) = rt
        .block_on(provision_attachment_volume(&dsn, &tmp.path().join("seed")))
        .unwrap();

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
    a.create_dir(parent, b"Taken", 0, 0, 0o755).unwrap();
    a.sync_metadata().unwrap();
    a.flush_metadata().unwrap();
    assert_eq!(
        sb.attach(&request(parent, b"tAKEN"), &free, sealer()),
        Err(AttachmentError::Occupied)
    );
    assert!(b.lookup(parent, b"Taken").is_ok());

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
