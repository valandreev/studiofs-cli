use super::*;
use crate::{DataStoreConfig, object::format_object_key};
use opendal::{HttpBody, HttpTransporter};
use std::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use studiofs_meta::EncryptionConfig;

fn config(endpoint: String, access_key: String, secret_key: String) -> DataStoreConfig {
    DataStoreConfig {
        endpoint,
        access_key,
        secret_key,
        bucket: "source1242".into(),
        region: "us-east-1".into(),
        volume_name: "vol".into(),
        data_prefix: "vol/objects/".into(),
        volume_uuid: "7dd3a5c6-b58c-468d-a70c-71924369953a".into(),
        crypto: EncryptionConfig::new([42; 32]).into(),
        rotating_credentials: None,
    }
}

struct Interrupted(Arc<AtomicUsize>);
impl HttpTransport for Interrupted {
    async fn fetch(&self, req: Request<Buffer>) -> opendal::Result<http::Response<HttpBody>> {
        let index = self.0.fetch_add(1, Ordering::SeqCst);
        assert!(req.headers().contains_key(header::AUTHORIZATION));
        let status = match index {
            0 | 1 => {
                assert_eq!(req.method(), Method::HEAD);
                if index == 0 { 503 } else { 200 }
            }
            2 => {
                assert_eq!(req.method(), Method::GET);
                403
            }
            3 => {
                assert_eq!(req.method(), Method::HEAD);
                200
            }
            4 => {
                assert_eq!(req.method(), Method::POST);
                403
            }
            5 => {
                assert_eq!(req.method(), Method::POST);
                return Err(opendal::Error::new(
                    opendal::ErrorKind::Unexpected,
                    "lost reply",
                ));
            }
            _ => panic!("unexpected retry"),
        };
        Ok(http::Response::builder()
            .status(status)
            .header("x-amz-storage-class", "ARCH1242")
            .header(header::CONTENT_LENGTH, 42)
            .header("x-amz-restore", r#"ongoing-request="true""#)
            .body(HttpBody::new(futures::stream::empty(), Some(0)))
            .unwrap())
    }
}

#[tokio::test]
async fn retry_reads_keep_head_on_tag_denial_and_never_replay_restore() {
    let store = DataStore::new(&config(
        "http://127.0.0.1:1".into(),
        "test".into(),
        "test".into(),
    ))
    .unwrap();
    let mut adapter = store
        .tier_provider(Capabilities {
            tag: Some(ExclusiveTag {
                key: "tier".into(),
                value: "move".into(),
            }),
            rustfs: Some(RustFs {
                version: "1.1.0".into(),
                tier: "ARCH1242".into(),
                restore: true,
            }),
            ..Default::default()
        })
        .unwrap();
    let count = Arc::new(AtomicUsize::new(0));
    adapter.transport.inner = HttpTransporter::new(Interrupted(count.clone()));
    let obj = PublishedPayload {
        key: format_object_key(store.data_prefix(), 1),
        encoded_len: 42,
        stfs_sha256: [1; 32],
    };
    let seen = adapter.observe(&obj).await.unwrap();
    assert_eq!(seen.selected, Err(TierError::Refused(403)));
    assert_eq!(seen.placement, Placement::Transitioned);
    assert_eq!(seen.restore, RestoreState::Pending);
    assert_eq!(
        adapter.restore(&obj, 1, None).await,
        Ok(RequestState::Unchanged)
    );
    for error in [TierError::Refused(403), TierError::Unknown] {
        assert_eq!(
            adapter
                .send(Method::POST, "/key?restore", Buffer::from("request"), None)
                .await
                .unwrap_err(),
            error
        );
    }
    assert_eq!(count.load(Ordering::SeqCst), 6);
}

#[tokio::test]
#[ignore = "isolated loopback RustFS source only"]
async fn preserve_metadata_on_existing_ordinary_object() {
    let address = std::env::var("STUDIOFS_TEST_TIER_ADDRESS")
        .unwrap()
        .parse::<std::net::SocketAddr>()
        .unwrap();
    assert!(address.ip().is_loopback());
    let cfg = config(
        format!("http://{address}"),
        std::env::var("STUDIOFS_TEST_TIER_ACCESS").unwrap(),
        std::env::var("STUDIOFS_TEST_TIER_SECRET").unwrap(),
    );
    let store = DataStore::new(&cfg).unwrap();
    let adapter = store
        .tier_provider(Capabilities {
            tag: Some(ExclusiveTag {
                key: "mark".into(),
                value: "chosen".into(),
            }),
            ..Default::default()
        })
        .unwrap();
    let key = format_object_key(store.data_prefix(), uuid::Uuid::new_v4().as_u128() as u64);
    let prepared = store
        .prepare_payload(&key, Bytes::from_static(b"existing"))
        .await
        .unwrap();
    let object = PublishedPayload {
        key,
        encoded_len: prepared.encrypted_len() as u64,
        stfs_sha256: prepared.stfs_sha256(),
    };
    let path = format!("/{}", object.key);
    let request = Request::put(format!("{}/{}{}", cfg.endpoint, cfg.bucket, path))
        .header(header::IF_NONE_MATCH, "*")
        .header(header::CONTENT_LENGTH, object.encoded_len)
        .header("x-amz-meta-owner", "keep")
        .header("x-amz-tagging", "user=keep")
        .body(prepared.encrypted)
        .unwrap();
    assert_eq!(
        adapter.transport.fetch(request).await.unwrap().status(),
        StatusCode::OK
    );
    for selected in [true, false] {
        adapter.select(&object, selected).await.unwrap();
        let (headers, _) = adapter
            .send(Method::HEAD, &path, Buffer::new(), None)
            .await
            .unwrap();
        assert_eq!(headers["x-amz-meta-owner"], "keep");
        assert!(
            adapter
                .tags(&object)
                .await
                .unwrap()
                .selected(&ExclusiveTag {
                    key: "user".into(),
                    value: "keep".into()
                })
                .unwrap()
        );
        adapter.verify(&object).await.unwrap();
    }
}

#[test]
fn malformed_class_is_never_treated_as_omitted_standard() {
    let mut headers = http::HeaderMap::new();
    headers.insert("content-length", http::HeaderValue::from_static("42"));
    headers.insert(
        "x-amz-storage-class",
        http::HeaderValue::from_static("invalid class"),
    );
    assert!(matches!(
        head_fields(&headers, SystemTime::now()),
        Err(TierError::Unknown)
    ));
}
