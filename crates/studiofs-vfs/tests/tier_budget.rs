//! Isolated closed inventory only. No mounted volume, old writers or retained refs.
use bytes::Bytes;
use std::time::Duration;
use std::time::{Instant, SystemTime};
use studiofs_data::store::tier::{Capabilities, ExclusiveTag, FreshClass, Placement, RustFs};
use studiofs_data::{
    DataStore, DataStoreConfig, compression::decode_object_with_checksum,
    object::format_object_fragment_key,
};
use studiofs_meta::{EncryptionConfig, trash::CompressionPolicy};
use studiofs_vfs::vfs::tier::budget::{Decision, History, Service, decide, service};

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
#[ignore = "isolated RustFS 1.1.0 pair with dedicated transition-only rule"]
async fn bounded_feedback_reaches_band_and_reserves_selective_recall() {
    let store = fixture();
    let reader = fixture();
    let adapter = store.tier_provider(capabilities()).unwrap();
    let body = Bytes::from((0..262144).map(|i| (i % 251) as u8).collect::<Vec<_>>());
    let mut keys = Vec::new();
    let base = uuid::Uuid::new_v4().as_u128() as u64;
    for i in 0..76 {
        let key = format_object_fragment_key(store.data_prefix(), base ^ i, 0);
        let payload = adapter
            .create_fresh(
                &key,
                body.clone(),
                "STANDARD",
                CompressionPolicy::zstd_default(),
            )
            .await
            .unwrap();
        keys.push(payload);
    }
    let unit = keys[0].encoded_len;
    assert!(keys.iter().all(|k| k.encoded_len == unit));
    let age = Duration::from_secs(30);
    let mut draining = false;
    let mut selected = 0;
    for _ in 0..6 {
        let start = Instant::now();
        let mut hot = 0;
        for (i, key) in keys.iter().enumerate() {
            let seen = adapter.observe(key).await.unwrap();
            let state = service(&seen, History::Settled, SystemTime::now(), age);
            assert_eq!(
                state,
                if i < selected {
                    Service::Remote
                } else {
                    Service::Hot
                }
            );
            if state == Service::Hot {
                hot += key.encoded_len;
            }
        }
        let decision = decide(60 * unit, hot, 0, start.elapsed(), age, draining);
        eprintln!(
            "unit={unit} known={hot} age={:?} {decision:?}",
            start.elapsed()
        );
        let Decision::Drain(limit) = decision else {
            assert_eq!(decision, Decision::RecallRoom(3 * unit));
            break;
        };
        draining = true;
        // Last six keys are protected. These new fixture objects have no other owners.
        let end = selected + usize::try_from((limit / unit).min(5)).unwrap();
        assert!(end > selected && end <= 70);
        for key in &keys[selected..end] {
            adapter.select(key, true).await.unwrap();
        }
        // On a shared RustFS fixture the scanner took 80 s to transition five
        // tagged keys after tier_live. Allow for further bucket growth on reruns.
        tokio::time::timeout(Duration::from_secs(120), async {
            for key in &keys[selected..end] {
                while adapter.observe(key).await.unwrap().placement != Placement::Transitioned {
                    tokio::time::sleep(Duration::from_millis(250)).await;
                }
            }
        })
        .await
        .unwrap();
        selected = end;
    }
    assert_eq!(selected, 19);
    for key in &keys {
        check(&reader, &key.key, &body).await;
    }
    // A separate demand signal is simulated here. Verification traffic never supplies it.
    let chosen = &keys[2];
    let seen = adapter.observe(chosen).await.unwrap();
    assert_eq!(
        service(&seen, History::PendingOrUnknown, SystemTime::now(), age),
        Service::Unresolved
    );
    assert_eq!(
        decide(60 * unit, 57 * unit, unit, Duration::ZERO, age, false),
        Decision::RecallRoom(2 * unit)
    );
    adapter.restore(chosen, 1, None).await.unwrap();
    tokio::time::timeout(Duration::from_secs(30), async {
        loop {
            let seen = adapter.observe(chosen).await.unwrap();
            if service(&seen, History::Restored, SystemTime::now(), age) == Service::Hot {
                break;
            }
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
    })
    .await
    .unwrap();
    let start = Instant::now();
    let mut hot = 0;
    for (i, key) in keys.iter().enumerate() {
        let seen = adapter.observe(key).await.unwrap();
        let history = if i == 2 {
            History::Restored
        } else {
            History::Settled
        };
        let state = service(&seen, history, SystemTime::now(), age);
        let expected_hot = i == 2 || i >= selected;
        assert_eq!(
            state,
            if expected_hot {
                Service::Hot
            } else {
                Service::Remote
            }
        );
        if state == Service::Hot {
            hot += key.encoded_len;
        }
    }
    assert_eq!(hot, 58 * unit);
    assert_eq!(
        decide(60 * unit, hot, 0, start.elapsed(), age, false),
        Decision::RecallRoom(2 * unit)
    );
    eprintln!(
        "after selective restore known={hot} age={:?}",
        start.elapsed()
    );
    check(&reader, &chosen.key, &body).await;
}
