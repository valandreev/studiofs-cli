use super::*;
use studiofs_meta::engine::MetaFsOps;

#[test]
fn tier_ipc_requires_authentication_and_keeps_requests_on_the_mount() {
    let fixture = ContractVfsFixture::new("tier-ipc").unwrap();
    let dir = fixture
        .meta()
        .create_dir(ROOT_INO, b"d", 0, 0, 0o755)
        .unwrap();
    fixture
        .meta()
        .create_file(dir.ino, b"f", 0, 0, 0o644)
        .unwrap();
    serve(&fixture, async |d| {
        let request = |op: Value, path: &[u8]| json!({"type":"tier","query":{"action":op,"root":path,"recursive":false,"dry_run":false,"observe":false,"budget":8}});
        let config = request(json!({"configure":"archive"}), b".");
        let mut bad = config.clone();
        bad["auth_token"] = json!("invalid");
        for (version, req) in [(7, bad), (6, config.clone())] {
            let mut peer = connect(&d, Some(version)).await;
            write(&mut peer, &d, req).await;
            assert_eq!(reply(&mut peer).await["type"], "error");
        }
        let mut peer = connect(&d, Some(7)).await;
        write(&mut peer, &d, request(json!({"hot_quota":1}), b".")).await;
        let result = reply(&mut peer).await;
        assert_eq!(result["report"]["hot_quota_bytes"], 1);
        assert_eq!(result["report"]["automatic_placement"], false);
        drop(peer);
        for (op, path, choice) in [
            (config, b".".as_slice(), "unclassified"),
            (request(json!({"set":"hot"}), b"d"), b"d".as_slice(), "hot"),
            (
                request(json!("show"), b"d/f"),
                b"d/f".as_slice(),
                "unclassified",
            ),
        ] {
            let mut peer = connect(&d, Some(7)).await;
            write(&mut peer, &d, op).await;
            let response = reply(&mut peer).await;
            assert_eq!(response["type"], "tier", "{response}");
            assert_eq!(response["report"]["mapping"], "archive");
            assert_eq!(response["report"]["hot_quota_bytes"], 1);
            assert_eq!(response["report"]["automatic_placement"], false);
            assert_eq!(response["report"]["choice"], choice, "{path:?}");
            if path == b"d" {
                assert_eq!(response["report"]["requested"], "hot");
            }
            assert!(response["report"]["hot_bytes"].is_null());
        }
        use studiofs_vfs::vfs::tier::{TierAction, TierQuery};
        let report = LocalDiagnosticsClient::new(d)
            .tier(TierQuery {
                root: b"d/f".to_vec(),
                action: TierAction::Show,
                recursive: false,
                dry_run: false,
                observe: true,
                budget: 1,
            })
            .await
            .unwrap();
        assert_eq!(report.pending, 1);
        assert_eq!(report.observation, "pending");
        assert_eq!(report.encoded_bytes, None);
    });
}
