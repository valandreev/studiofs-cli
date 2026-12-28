use studiofs_meta::{
    engine::{MetaEngineCore, MetaFsOps},
    schema::ROOT_INO,
    tier::{TierChoice, TierTarget},
};
use studiofs_vfs::{
    contract_harness::ContractVfsFixture,
    vfs::tier::{TierAction, TierQuery},
};
use tokio_util::sync::CancellationToken;

fn query(path: &str, action: TierAction) -> TierQuery {
    TierQuery {
        root: path.as_bytes().to_vec(),
        action,
        recursive: false,
        dry_run: false,
        budget: 32,
        observe: false,
    }
}

#[test]
fn mounted_tier_policy_preview_protection_and_restart() {
    let f = ContractVfsFixture::new("tier-vfs").unwrap();
    let m = f.meta();
    let v = f.vfs();
    let cancel = CancellationToken::new();
    let dir = m.create_dir(ROOT_INO, b"d", 0, 0, 0o755).unwrap().ino;
    let file = m.create_file(dir, b"f", 0, 0, 0o644).unwrap().ino;
    m.link(file, dir, b"alias").unwrap();
    let other = m.create_file(dir, b"other", 0, 0, 0o644).unwrap().ino;
    v.tier_request(
        query(".", TierAction::Configure(Some("archive".into()))),
        &cancel,
    )
    .unwrap();
    v.tier_request(query("d/f", TierAction::Set("hot".into())), &cancel)
        .unwrap();
    let t = m.tier_policy_store().unwrap();
    let check = || t.sample(TierTarget::entry(dir, b"other", other)).unwrap();
    let mut q = query("d", TierAction::Set("cold".into()));
    q.recursive = true;
    q.dry_run = true;
    let plan = v.tier_request(q.clone(), &cancel).unwrap();
    assert_eq!((plan.planned, plan.protected, plan.aliases), (2, 1, 1));
    assert!(check().choice().is_none());
    q.dry_run = false;
    q.budget = 2;
    assert!(v.tier_request(q.clone(), &cancel).unwrap().truncated);
    assert!(check().choice().is_none());
    q.budget = 32;
    let stopped = CancellationToken::new();
    stopped.cancel();
    assert!(v.tier_request(q.clone(), &stopped).is_err());
    assert!(check().choice().is_none());
    assert_eq!(v.tier_request(q.clone(), &cancel).unwrap().changed, 2);
    assert_eq!(v.tier_request(q, &cancel).unwrap().changed, 0);
    assert_eq!(check().choice(), Some(&TierChoice::Cold("archive".into())));
    assert!(!check().explicit());
    m.rename(dir, b"f", ROOT_INO, b"new").unwrap();
    assert_eq!(
        v.tier_request(query("new", TierAction::Show), &cancel)
            .unwrap()
            .choice,
        "hot"
    );
    v.tier_request(query("new", TierAction::Set("default".into())), &cancel)
        .unwrap();
    assert_eq!(
        v.tier_request(query("d/alias", TierAction::Show), &cancel)
            .unwrap()
            .choice,
        "default"
    );
    let child = m.create_file(dir, b"later", 0, 0, 0o644).unwrap();
    assert_eq!(
        t.sample(TierTarget::entry(dir, b"later", child.ino))
            .unwrap()
            .choice(),
        check().choice()
    );
}

#[test]
fn mounted_tier_excludes_scratch_symlink_read_only_and_hidden_paths() {
    use studiofs_meta::schema::{AccessLevel, InodeAttr};
    let f = ContractVfsFixture::new("tier-denied").unwrap();
    let m = f.meta();
    let v = f.vfs();
    let c = CancellationToken::new();
    let file = m.create_file(ROOT_INO, b"private", 0, 0, 0o644).unwrap();
    m.create_symlink(ROOT_INO, b"link", b"private", 0, 0)
        .unwrap();
    m.create_scratch_entry(
        ROOT_INO,
        b"tmp",
        &InodeAttr::new_file(700, ROOT_INO, 0, 0, 0o644),
    )
    .unwrap();
    v.set_acl_rule(file.ino, "*", AccessLevel::ReadOnly)
        .unwrap();
    for path in ["private", "link", "tmp", "../private"] {
        assert!(
            v.tier_request(query(path, TierAction::Set("hot".into())), &c)
                .is_err(),
            "{path}"
        );
    }
    v.set_acl_rule(file.ino, "*", AccessLevel::NoAccess)
        .unwrap();
    assert!(
        v.tier_request(query("private", TierAction::Show), &c)
            .is_err()
    );
}

#[test]
fn mounted_inactive_target_is_volume_only_and_never_enables_actions() {
    let f = ContractVfsFixture::new("inactive-target").unwrap();
    let cancel = CancellationToken::new();
    let v = f.vfs();
    let run = |q| v.tier_request(q, &cancel);
    let target: TierAction = serde_json::from_str(r#"{"hot_quota":42}"#).unwrap();
    f.meta()
        .create_dir(ROOT_INO, b"child", 0, 0, 0o755)
        .unwrap();
    assert!(run(query("child", target.clone())).is_err());
    let mut q = query(".", target);
    q.budget = 1;
    q.recursive = true;
    assert!(run(q.clone()).is_err());
    q.recursive = false;
    q.dry_run = true;
    let preview = run(q.clone()).unwrap();
    assert_eq!((preview.planned, preview.changed), (1, 0));
    q.dry_run = false;
    let applied = run(q.clone()).unwrap();
    assert_eq!(applied.changed, 1);
    let repeated = run(q).unwrap();
    assert_eq!(repeated.changed, 0);
    assert_eq!(repeated.volume_revision, applied.volume_revision);
    let show = || serde_json::to_value(run(query(".", TierAction::Show)).unwrap()).unwrap();
    assert_eq!(show()["hot_quota_bytes"], 42);
    assert_eq!(show()["automatic_placement"], false);
    assert!(show()["hot_bytes"].is_null());
    assert!(serde_json::from_str::<TierAction>(r#"{"hot_quota":0}"#).is_err());
    let clear = serde_json::from_str(r#"{"hot_quota":null}"#).unwrap();
    assert_eq!(run(query(".", clear)).unwrap().changed, 1);
    assert!(show()["hot_quota_bytes"].is_null());
}

#[test]
fn tier_uses_stored_scope_for_folded_requests() {
    let f = ContractVfsFixture::new("tier-fold").unwrap();
    let m = f.meta();
    let v = f.vfs();
    let cancel = CancellationToken::new();
    let dir = m.create_dir(ROOT_INO, b"Media", 0, 0, 0o755).unwrap().ino;
    m.create_file(dir, b"Clip", 0, 0, 0o644).unwrap();
    v.tier_request(query("MEDIA/clip", TierAction::Show), &cancel)
        .unwrap();
    let mut q = query("media", TierAction::Set("hot".into()));
    q.recursive = true;
    assert_eq!(v.tier_request(q, &cancel).unwrap().changed, 2);
    assert_eq!(
        v.tier_request(query("Media/Clip", TierAction::Show), &cancel)
            .unwrap()
            .choice,
        "hot"
    );
}

#[test]
fn mounted_rustfs_requires_supported_build_valid_mapping_and_quota() {
    let f = ContractVfsFixture::new("tier-provider").unwrap();
    let cancel = CancellationToken::new();
    let v = f.vfs();
    let run = |action| v.tier_request(query(".", action), &cancel);
    let provider = |name: &str| TierAction::RustFs(name.into(), "tier".into(), "move".into());
    assert!(run(provider("STANDARD")).is_err());
    let configured = run(provider("ARCH1242"));
    if !cfg!(all(
        feature = "shared-demand",
        any(
            target_os = "linux",
            target_os = "macos",
            target_os = "windows"
        )
    )) {
        assert!(configured.is_err());
        assert!(run(TierAction::Show).unwrap().mapping.is_none());
        return;
    }
    assert!(!configured.unwrap().automatic_placement);
    assert!(
        run(TierAction::HotQuota(std::num::NonZeroU64::new(42)))
            .unwrap()
            .automatic_placement
    );
    assert!(run(TierAction::Show).unwrap().automatic_placement);
    assert!(!run(TierAction::HotQuota(None)).unwrap().automatic_placement);
}
