use studiofs_data::store::tier::{Capabilities, FreshClass, TierError};

#[test]
fn unqualified_operations_are_disabled() {
    let caps = Capabilities::default();
    assert_eq!(caps.fresh_class("STANDARD"), Err(TierError::Unsupported));
    let qualified = Capabilities {
        fresh: vec![FreshClass::Standard],
        ..Default::default()
    };
    assert_eq!(qualified.fresh_class("STANDARD"), Ok(FreshClass::Standard));
    for name in ["GLACIER", "ARCH1242", "COLDTIER", "REDUCED_REDUNDANCY", ""] {
        assert_eq!(qualified.fresh_class(name), Err(TierError::Unsupported));
    }
}

use bytes::Bytes;
use std::time::Duration;
use studiofs_data::store::tier::{
    ExclusiveTag, Placement, PublishedPayload, RequestState, RestoreState, RustFs,
};
use studiofs_data::{
    DataStore, DataStoreConfig, compression::decode_object_with_checksum,
    object::format_object_fragment_key,
};
use studiofs_meta::{EncryptionConfig, trash::CompressionPolicy};

fn fixture() -> DataStore {
    let address = std::env::var("STUDIOFS_TEST_TIER_ADDRESS")
        .unwrap()
        .parse::<std::net::SocketAddr>()
        .unwrap();
    assert!(address.ip().is_loopback());
    DataStore::new(&DataStoreConfig {
        endpoint: format!("http://{address}"),
        bucket: "source1242".into(),
        access_key: std::env::var("STUDIOFS_TEST_TIER_ACCESS").unwrap(),
        secret_key: std::env::var("STUDIOFS_TEST_TIER_SECRET").unwrap(),
        data_prefix: "vol/objects/".into(),
        volume_name: "vol".into(),
        volume_uuid: "7dd3a5c6-b58c-468d-a70c-71924369953a".into(),
        region: "us-east-1".into(),
        crypto: EncryptionConfig::new([42; 32]).into(),
        rotating_credentials: None,
    })
    .unwrap()
}

fn capabilities() -> Capabilities {
    Capabilities {
        fresh: vec![FreshClass::Standard, FreshClass::ReducedRedundancy],
        tag: Some(ExclusiveTag {
            key: "tier".into(),
            value: "move".into(),
        }),
        rustfs: Some(RustFs {
            version: "1.1.0".into(),
            tier: "ARCH1242".into(),
            restore: true,
        }),
    }
}

async fn check(store: &DataStore, key: &str, expected: &Bytes) {
    let (raw, _) = store.get_payload_by_key_with_stats(key).await.unwrap();
    assert_eq!(decode_object_with_checksum(raw).await.unwrap().0, *expected);
    let (range, _) = store
        .get_payload_range_by_key_with_stats(key, 65530..65610)
        .await
        .unwrap();
    assert_eq!(range, expected.slice(65530..65610));
}

#[tokio::test]
#[ignore = "dedicated loopback RustFS 1.1.0 pair and preconfigured transition-only rule"]
async fn native_transition_and_restore() {
    let store = fixture();
    let adapter = store.tier_provider(capabilities()).unwrap();
    let id = uuid::Uuid::new_v4().as_u128() as u64;
    let key = format_object_fragment_key(store.data_prefix(), id, 0);
    let data = Bytes::from((0..262144).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let object = adapter
        .create_fresh(
            &key,
            data.clone(),
            "STANDARD",
            CompressionPolicy::zstd_default(),
        )
        .await
        .unwrap();
    assert!(object.encoded_len < 131072);
    let probe = store.inspect_published_object(id).await.unwrap();
    assert_eq!(probe.payload.key, key);
    assert_eq!(probe.payload.encoded_len, object.encoded_len);
    assert_eq!(probe.payload.stfs_sha256, object.stfs_sha256);
    assert!(matches!(
        adapter
            .create_fresh(
                &key,
                Bytes::from_static(b"different"),
                "STANDARD",
                CompressionPolicy::off()
            )
            .await,
        Err(TierError::Conflict)
    ));
    let control = format_object_fragment_key(store.data_prefix(), id ^ 1, 0);
    let plain = adapter
        .create_fresh(
            &control,
            data.clone(),
            "REDUCED_REDUNDANCY",
            CompressionPolicy::off(),
        )
        .await
        .unwrap();
    assert_eq!(
        adapter.observe(&plain).await.unwrap().placement,
        Placement::ReducedRedundancy
    );
    assert_eq!(
        adapter.restore(&plain, 1, None).await,
        Err(TierError::Unsupported)
    );
    check(&store, &key, &data).await;
    let other = store
        .tier_provider(Capabilities {
            tag: Some(ExclusiveTag {
                key: "owner".into(),
                value: "q".into(),
            }),
            ..Default::default()
        })
        .unwrap();
    other.select(&object, true).await.unwrap();
    let mut wrong = object.clone();
    wrong.stfs_sha256[0] ^= 1;
    assert_eq!(adapter.select(&wrong, true).await, Err(TierError::Identity));
    assert_eq!(
        adapter.observe(&object).await.unwrap().placement,
        Placement::Standard
    );
    assert_eq!(
        adapter.select(&object, true).await.unwrap(),
        RequestState::Accepted
    );
    assert_eq!(
        adapter.select(&object, true).await.unwrap(),
        RequestState::Unchanged
    );
    assert_eq!(adapter.select(&wrong, true).await, Err(TierError::Identity));
    tokio::time::timeout(Duration::from_secs(45), async {
        loop {
            let seen = adapter.observe(&object).await.unwrap();
            assert_eq!(seen.selected, Ok(true));
            if seen.placement == Placement::Transitioned {
                break;
            }
            tokio::time::sleep(Duration::from_millis(250)).await;
        }
    })
    .await
    .unwrap();
    assert_eq!(other.observe(&object).await.unwrap().selected, Ok(true));
    check(&store, &key, &data).await;
    let remote = store.inspect_published_object(id).await.unwrap();
    assert_eq!(remote.class.as_deref(), Some("ARCH1242"));
    assert_eq!(remote.payload.encoded_len, object.encoded_len);
    let mut expiry = None;
    for days in [1, 3] {
        adapter.restore(&object, days, expiry).await.unwrap();
        let next = tokio::time::timeout(Duration::from_secs(25), async {
            loop {
                if let RestoreState::Temporary(until) =
                    adapter.observe(&object).await.unwrap().restore
                    && expiry.is_none_or(|prev| until > prev)
                {
                    break until;
                }
                tokio::time::sleep(Duration::from_millis(200)).await;
            }
        })
        .await
        .unwrap();
        expiry = Some(next);
        assert_eq!(
            adapter.restore(&object, days, None).await,
            Ok(RequestState::Unchanged)
        );
        check(&store, &key, &data).await;
    }
    assert_eq!(
        adapter.migrate_class(&object, "STANDARD"),
        Err(TierError::Unsupported)
    );
    assert_eq!(
        adapter.select(&object, false).await,
        Ok(RequestState::Accepted)
    );
    let withdrawn = adapter.observe(&object).await.unwrap();
    assert_eq!(withdrawn.selected, Ok(false));
    assert_eq!(withdrawn.placement, Placement::Transitioned);
    assert_eq!(other.observe(&object).await.unwrap().selected, Ok(true));
    check(&store, &key, &data).await;
    check(&store, &control, &data).await;
    assert_eq!(
        adapter.observe(&object).await.unwrap().placement,
        Placement::Transitioned
    );
    let legacy = studiofs_data::object::format_object_key(store.data_prefix(), id);
    adapter
        .create_fresh(&legacy, data.clone(), "STANDARD", CompressionPolicy::off())
        .await
        .unwrap();
    assert!(matches!(
        store.inspect_published_object(id).await,
        Err(TierError::Conflict)
    ));
    println!(
        "key {key}, stored {} bytes, renewed {expiry:?}",
        object.encoded_len
    );
}

#[tokio::test]
async fn reject_noncanonical_and_unsupported_before_io() {
    let mut caps = capabilities();
    caps.rustfs.as_mut().unwrap().version = "1.1.1".into();
    assert_eq!(caps.validate(), Err(TierError::Unsupported));
    for key in [
        "vol/objects/marker",
        "vol/objects/0000/0000000000000001",
        "other/0001/0000000000000001",
        "vol/objects/../a",
    ] {
        let obj = PublishedPayload {
            key: key.into(),
            encoded_len: 1,
            stfs_sha256: [1; 32],
        };
        assert_eq!(obj.validate("vol/objects/"), Err(TierError::Identity));
    }
}

#[test]
fn restore_header_does_not_prove_eviction() {
    let now = std::time::UNIX_EPOCH + Duration::from_secs(100);
    assert_eq!(RestoreState::parse(None, now), RestoreState::Absent);
    assert_eq!(
        RestoreState::parse(Some(r#"ongoing-request="true""#), now),
        RestoreState::Pending
    );
    assert_eq!(
        RestoreState::parse(Some(r#"ongoing-request="false""#), now),
        RestoreState::Unknown
    );
    assert_eq!(
        RestoreState::parse(
            Some(r#"ongoing-request="false", expiry-date="Thu, 01 Jan 1970 00:00:01 GMT""#),
            now
        ),
        RestoreState::DeadlinePassed
    );
}
