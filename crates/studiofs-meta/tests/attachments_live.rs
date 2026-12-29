//! Two mounted peers over disposable loopback controllers. No object service
//! is required: this port never contacts a provider.
#![cfg(all(feature = "postgres", feature = "redis", feature = "test-byos"))]

use std::{sync::Arc, time::Duration};
use studiofs_data::crypto::{
    VolumeMasterKey,
    byos::{Binding, Credentials, Sealed},
};
use studiofs_meta::attachments::*;
use studiofs_meta::compat::ClientCapabilities;
use studiofs_meta::engine::MetaFormat;
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::schema::{AccessLevel, FormatInfo, ROOT_INO, shared_metadata_config};
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
use studiofs_meta::volume_protocol::{
    CapabilityRole, CutoverLocalState, CutoverPhase, CutoverRequest, OfflineClientPolicy,
};
use studiofs_meta::{
    MetaEngine, MetaError, MetaOpenOptions, connect_shared_metadata_admin,
    open_meta_engine_with_options,
};
use uuid::Uuid;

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
    assert_eq!(url::Url::parse(&dsn).unwrap().host_str(), Some("127.0.0.1"));
    let mut admin = rt.block_on(connect_shared_metadata_admin(&dsn)).unwrap();
    rt.block_on(admin.backend.provision_schema()).unwrap();
    let tmp = studiofs_test_support::workspace_target_tempdir("attachments-");
    let mut fmt = studiofs_meta::contract_harness::contract_format_info("attachments");
    fmt.uuid = Uuid::new_v4().to_string();
    fmt.name = format!("attachments-{}", fmt.uuid);
    fmt.data_prefix = format!("{}/objects/", fmt.name);
    let identity = validate_volume_crypto_provisioning(fmt.block_size, &fmt.encryption).unwrap();
    let id = rt
        .block_on(admin.backend.create_volume(
            &fmt.name,
            &fmt.uuid,
            fmt.encryption.enabled,
            &identity,
        ))
        .unwrap();
    fmt.metadata = shared_metadata_config(&admin.metadata_dsn, id);
    let seed = RedbMetaEngine::open(tmp.path().join("seed")).unwrap();
    seed.set_format_info(&fmt).unwrap();
    seed.init_root(0, 0).unwrap();
    let checkpoint = seed.export_serving_checkpoint_bytes().unwrap();
    rt.block_on(admin.backend.seed_initial_metadata_state(
        id,
        &checkpoint,
        &serde_json::to_vec(&fmt).unwrap(),
    ))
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

    let actor = ClientCapabilities::for_backend(fmt.metadata.backend);
    let mut epoch = None;
    let step = |feature: &str, phase, roles: &[CapabilityRole], offline| CutoverRequest {
        feature: feature.into(),
        phase,
        roles: roles.iter().copied().collect(),
        write_requirement: None,
        offline_client_policy: offline,
    };
    let mut steps = Vec::new();
    for name in ["byos.namespace.v1", "byos.history.v1"] {
        for phase in [CutoverPhase::Expand, CutoverPhase::Migrate] {
            steps.push(step(
                name,
                phase,
                &[],
                OfflineClientPolicy::BlockUnknownWork,
            ));
        }
    }
    steps.push(step(
        "byos.namespace.v1",
        CutoverPhase::Activate,
        &[
            CapabilityRole::Read,
            CapabilityRole::Write,
            CapabilityRole::Maintain,
        ],
        OfflineClientPolicy::AcceptFence,
    ));
    for request in &steps {
        let report = rt
            .block_on(admin.backend.execute_feature_cutover(
                id,
                &fmt.uuid,
                epoch,
                request,
                &actor,
                "attachments-test",
                &CutoverLocalState::default(),
            ))
            .unwrap();
        epoch = Some(report.next_epoch);
    }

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
    let row = sb.credential(&first, AccessLevel::ReadOnly).unwrap();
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
        sa.credential(&first, AccessLevel::ReadOnly),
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
    rt.block_on(async {
        tokio::time::timeout(Duration::from_secs(5), admin.backend.abort())
            .await
            .unwrap();
    });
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
