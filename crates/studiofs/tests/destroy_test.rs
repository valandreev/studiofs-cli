//! Integration tests for `studiofs destroy`.
//!
//! Run fast-only tests:
//!   cargo test -p studiofs --test destroy_test
//!
//! Run infra-backed tests (RustFS/S3 + PostgreSQL):
//!   cargo test -p studiofs --test destroy_test -- --ignored --nocapture --test-threads=1

use bytes::Bytes;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Output, Stdio};
use std::sync::OnceLock;
use std::sync::mpsc;
use std::time::{Duration, Instant};
use studiofs_data::{DataStore, DataStoreConfig, DataStoreCryptoConfig};
use studiofs_meta::engine::MetaError;
use studiofs_meta::{
    CURRENT_FORMAT_VERSION, DEFAULT_BLOCK_SIZE, ENCRYPTION_KEY_LENGTH, EncryptionConfig,
    FormatInfo, MetaFormat, MetadataBackend, MetadataConfig, PostgresConfig, RedbMetaEngine,
    ensure_studiofs_database,
};
use studiofs_test_support::IsolatedPgSchema;
use uuid::Uuid;

struct TestEnv {
    s3_endpoint: String,
    s3_bucket: String,
    s3_access_key: String,
    s3_secret_key: String,
    s3_region: String,
}

struct InfraFixture {
    name: String,
    home_dir: tempfile::TempDir,
    meta_dir: PathBuf,
    marker_key: String,
    pg_schema: IsolatedPgSchema,
    pg_volume_id: i64,
    pg_uuid: String,
    env: TestEnv,
}

impl InfraFixture {
    fn pg_dsn(&self) -> &str {
        self.pg_schema.dsn()
    }
}

fn workspace_root() -> &'static Path {
    static ROOT: OnceLock<PathBuf> = OnceLock::new();
    ROOT.get_or_init(|| {
        let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
        manifest_dir
            .parent()
            .and_then(|dir| dir.parent())
            .unwrap_or(manifest_dir)
            .to_path_buf()
    })
    .as_path()
}

fn workspace_env_path() -> PathBuf {
    workspace_root().join(".env")
}

fn workspace_dotenv_vars() -> &'static BTreeMap<String, String> {
    static VARS: OnceLock<BTreeMap<String, String>> = OnceLock::new();
    VARS.get_or_init(|| {
        let mut vars = BTreeMap::new();
        let env_path = workspace_env_path();
        if let Ok(iter) = dotenvy::from_path_iter(&env_path) {
            for item in iter.flatten() {
                vars.insert(item.0, item.1);
            }
        }
        vars
    })
}

fn env_or_dotenv(key: &str, default: Option<&str>) -> Option<String> {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .or_else(|| workspace_dotenv_vars().get(key).cloned())
        .or_else(|| default.map(ToString::to_string))
}

fn load_test_env() -> &'static TestEnv {
    static ENV: OnceLock<TestEnv> = OnceLock::new();
    ENV.get_or_init(|| TestEnv {
        s3_endpoint: env_or_dotenv("STUDIOFS_S3_ENDPOINT", Some("http://127.0.0.1:9000"))
            .expect("resolve STUDIOFS_S3_ENDPOINT"),
        s3_bucket: env_or_dotenv("STUDIOFS_S3_BUCKET", Some("studiofs-test"))
            .expect("resolve STUDIOFS_S3_BUCKET"),
        s3_access_key: env_or_dotenv("STUDIOFS_S3_ACCESS_KEY", Some("studiofs"))
            .expect("resolve STUDIOFS_S3_ACCESS_KEY"),
        s3_secret_key: env_or_dotenv("STUDIOFS_S3_SECRET_KEY", Some("studiofs123"))
            .expect("resolve STUDIOFS_S3_SECRET_KEY"),
        s3_region: env_or_dotenv("STUDIOFS_S3_REGION", Some("us-east-1"))
            .expect("resolve STUDIOFS_S3_REGION"),
    })
}

fn random_name(prefix: &str) -> String {
    format!(
        "{prefix}-{}-{}",
        std::process::id(),
        Uuid::new_v4().simple()
    )
}

fn home_meta_dir(home: &Path, name: &str) -> PathBuf {
    home.join(".studiofs").join("meta").join(name)
}

fn set_home_env(cmd: &mut Command, home: &Path) {
    cmd.env("HOME", home);
    cmd.env("USERPROFILE", home);
    cmd.env_remove("STUDIOFS_CLIENT_ROOT");
}

fn run_destroy_cmd(home: &Path, name: &str, local_only: bool, confirm_name: &str) -> Output {
    let input = format!("y\n{confirm_name}\n");
    run_destroy_cmd_with_input(home, name, local_only, &input)
}

fn run_destroy_cmd_with_input(home: &Path, name: &str, local_only: bool, input: &str) -> Output {
    let exe = env!("CARGO_BIN_EXE_studiofs");
    let mut cmd = Command::new(exe);
    cmd.arg("destroy").arg(name);
    if local_only {
        cmd.arg("--local");
        // Keep a regressed PG-backed --local path bounded; any such access must fail the test.
        cmd.env("STUDIOFS_PG_CONNECT_TIMEOUT_MS", "50");
    }
    set_home_env(&mut cmd, home);
    cmd.stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped());

    let mut child = cmd.spawn().expect("spawn studiofs destroy");
    let mut stdin = child.stdin.take().expect("take stdin");
    stdin
        .write_all(input.as_bytes())
        .expect("write destroy input");
    drop(stdin);
    child.wait_with_output().expect("wait for destroy process")
}

fn output_text(output: &Output) -> String {
    let mut text = String::new();
    text.push_str(&String::from_utf8_lossy(&output.stdout));
    text.push_str(&String::from_utf8_lossy(&output.stderr));
    text
}

struct ChildGuard(Child);

impl Drop for ChildGuard {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn ensure_pg_schema(dsn: &str) {
    let rt = tokio::runtime::Runtime::new().expect("build runtime");
    rt.block_on(async {
        let (mut client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect postgres");
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });

        studiofs_meta::pg_engine::schema::ensure_studiofs_pg_schema_committed(&mut client)
            .await
            .expect("create StudioFS PostgreSQL schema");

        conn_task.abort();
    });
}

fn insert_pg_volume(dsn: &str, name: &str) -> (i64, String) {
    let uuid = Uuid::new_v4().to_string();
    let rt = tokio::runtime::Runtime::new().expect("build runtime");
    rt.block_on(async {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect postgres");
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let row = client
            .query_one(
                "INSERT INTO volumes (name, uuid, block_size) VALUES ($1, $2, $3) RETURNING vol",
                &[&name, &uuid, &(DEFAULT_BLOCK_SIZE as i32)],
            )
            .await
            .expect("insert volume");
        let vol: i64 = row.get(0);
        studiofs_meta::pg_engine::insert_initial_volume_protocol(&client, vol, "test fixture")
            .await
            .expect("insert volume protocol");
        let metadata_format_version =
            i16::try_from(CURRENT_FORMAT_VERSION).expect("current format fits PostgreSQL SMALLINT");
        let empty_checkpoint = Vec::<u8>::new();
        let checkpoint_sha256 = Sha256::digest(&empty_checkpoint).to_vec();
        client
            .execute(
                r#"
                INSERT INTO metadata_state (
                    vol,
                    metadata_format_version,
                    version,
                    checkpoint_version,
                    snapshot,
                    checkpoint_sha256,
                    checkpoint_publication_state,
                    checkpoint_generation
                )
                VALUES ($1, $2, 0, 0, $3, $4, 'published', 1)
                "#,
                &[
                    &vol,
                    &metadata_format_version,
                    &empty_checkpoint,
                    &checkpoint_sha256,
                ],
            )
            .await
            .expect("seed metadata state");
        conn_task.abort();
        (vol, uuid)
    })
}

fn pg_volume_exists(dsn: &str, volume_id: i64) -> bool {
    let rt = tokio::runtime::Runtime::new().expect("build runtime");
    rt.block_on(async {
        let (client, connection) = tokio_postgres::connect(dsn, tokio_postgres::NoTls)
            .await
            .expect("connect postgres");
        let conn_task = tokio::spawn(async move {
            let _ = connection.await;
        });
        let row = client
            .query_one(
                "SELECT EXISTS(SELECT 1 FROM volumes WHERE vol = $1)",
                &[&volume_id],
            )
            .await
            .expect("query volume");
        conn_task.abort();
        row.get::<_, bool>(0)
    })
}

fn make_datastore(env: &TestEnv, name: &str, uuid: &str) -> DataStore {
    let cfg = DataStoreConfig {
        endpoint: env.s3_endpoint.clone(),
        bucket: env.s3_bucket.clone(),
        access_key: env.s3_access_key.clone(),
        secret_key: env.s3_secret_key.clone(),
        region: env.s3_region.clone(),
        volume_name: name.to_string(),
        data_prefix: format!("{name}/objects/"),
        volume_uuid: uuid.to_string(),
        crypto: DataStoreCryptoConfig::from(EncryptionConfig::new([0xA5; ENCRYPTION_KEY_LENGTH])),
        rotating_credentials: None,
    };
    DataStore::new(&cfg).expect("create datastore")
}

fn create_local_metadata(
    meta_dir: &Path,
    name: &str,
    pg_dsn: &str,
    pg_volume_id: i64,
    env: &TestEnv,
    uuid: &str,
) {
    std::fs::create_dir_all(meta_dir).expect("create metadata dir");
    std::fs::create_dir_all(meta_dir.join("cache")).expect("create cache dir");
    std::fs::write(meta_dir.join("cache").join("cache.marker"), b"cache")
        .expect("write cache marker");

    let db_path = meta_dir.join(format!("{name}.db"));
    let meta = RedbMetaEngine::open(&db_path).expect("open redb");
    meta.init_root(0, 0).expect("init root inode");

    let format_info = FormatInfo {
        format_version: CURRENT_FORMAT_VERSION,
        name: name.to_string(),
        uuid: uuid.to_string(),
        endpoint: env.s3_endpoint.clone(),
        bucket: env.s3_bucket.clone(),
        access_key: env.s3_access_key.clone(),
        secret_key: env.s3_secret_key.clone(),
        region: env.s3_region.clone(),
        data_prefix: format!("{name}/objects/"),
        metadata: MetadataConfig {
            redis: None,
            backend: MetadataBackend::Postgres,
            remote: None,
            postgres: Some(PostgresConfig {
                url: pg_dsn.to_string(),
                volume_id: pg_volume_id,
            }),
        },
        encryption: studiofs_meta::EncryptionConfig::new(
            [0xA5; studiofs_meta::ENCRYPTION_KEY_LENGTH],
        ),
        block_size: DEFAULT_BLOCK_SIZE,
    };
    meta.set_format_info(&format_info).expect("set format info");
}

fn create_local_metadata_with_bad_s3_secret(
    meta_dir: &Path,
    name: &str,
    pg_dsn: &str,
    pg_volume_id: i64,
    env: &TestEnv,
) {
    std::fs::create_dir_all(meta_dir).expect("create metadata dir");
    let db_path = meta_dir.join(format!("{name}.db"));
    let meta = RedbMetaEngine::open(&db_path).expect("open redb");
    meta.init_root(0, 0).expect("init root inode");

    let format_info = FormatInfo {
        format_version: CURRENT_FORMAT_VERSION,
        name: name.to_string(),
        uuid: Uuid::new_v4().to_string(),
        endpoint: env.s3_endpoint.clone(),
        bucket: env.s3_bucket.clone(),
        access_key: env.s3_access_key.clone(),
        secret_key: "bad-secret-for-permission-test".to_string(),
        region: env.s3_region.clone(),
        data_prefix: format!("{name}/objects/"),
        metadata: MetadataConfig {
            redis: None,
            backend: MetadataBackend::Postgres,
            remote: None,
            postgres: Some(PostgresConfig {
                url: pg_dsn.to_string(),
                volume_id: pg_volume_id,
            }),
        },
        encryption: studiofs_meta::EncryptionConfig::new(
            [0xA5; studiofs_meta::ENCRYPTION_KEY_LENGTH],
        ),
        block_size: DEFAULT_BLOCK_SIZE,
    };
    meta.set_format_info(&format_info).expect("set format info");
}

fn build_infra_fixture(prefix: &str) -> InfraFixture {
    let raw_pg = env_or_dotenv("STUDIOFS_TEST_PG_DSN", None)
        .expect("STUDIOFS_TEST_PG_DSN is required for ignored S3/PostgreSQL tests");
    let env = load_test_env();

    let rt = tokio::runtime::Runtime::new().expect("build runtime");
    let studio_dsn = rt
        .block_on(async { ensure_studiofs_database(&raw_pg).await })
        .unwrap_or_else(|_| panic!("connect to PostgreSQL test service"))
        .metadata_dsn;
    let pg_schema = IsolatedPgSchema::new(&studio_dsn);

    ensure_pg_schema(pg_schema.dsn());

    let name = random_name(prefix);
    let home_dir = studiofs_test_support::workspace_target_tempdir("home-");
    let meta_dir = home_meta_dir(home_dir.path(), &name);

    let (pg_volume_id, pg_uuid) = insert_pg_volume(pg_schema.dsn(), &name);

    let store = make_datastore(env, &name, &pg_uuid);
    let marker_key = format!("{name}/objects/destroy-marker.txt");
    rt.block_on(store.put_by_key(&marker_key, Bytes::from_static(b"marker")))
        .expect("write S3 destroy fixture marker");

    InfraFixture {
        name,
        home_dir,
        meta_dir,
        marker_key,
        pg_schema,
        pg_volume_id,
        pg_uuid,
        env: TestEnv {
            s3_endpoint: env.s3_endpoint.clone(),
            s3_bucket: env.s3_bucket.clone(),
            s3_access_key: env.s3_access_key.clone(),
            s3_secret_key: env.s3_secret_key.clone(),
            s3_region: env.s3_region.clone(),
        },
    }
}

#[test]
fn destroy_fails_for_missing_volume_name() {
    let home = studiofs_test_support::workspace_target_tempdir("home-");
    let volume_name = random_name("destroy-missing");
    let output = run_destroy_cmd(home.path(), &volume_name, false, &volume_name);
    assert!(
        !output.status.success(),
        "destroy should fail for missing metadata DB"
    );
    let text = output_text(&output).to_lowercase();
    assert!(
        text.contains("not found"),
        "output should mention missing volume, got: {text}"
    );
}

#[test]
fn destroy_local_only_succeeds_without_remote_services() {
    let home = studiofs_test_support::workspace_target_tempdir("home-");
    let name = random_name("destroy-local-offline");
    let meta_dir = home_meta_dir(home.path(), &name);
    let port = 0;
    let remote_env = TestEnv {
        s3_endpoint: format!("http://127.0.0.1:{port}"),
        s3_bucket: "unreachable".to_string(),
        s3_access_key: "unused".to_string(),
        s3_secret_key: "unused".to_string(),
        s3_region: "us-east-1".to_string(),
    };
    let pg_dsn = format!("host=127.0.0.1 port={port} user=unused dbname=unused connect_timeout=1");
    create_local_metadata(
        &meta_dir,
        &name,
        &pg_dsn,
        1,
        &remote_env,
        &Uuid::new_v4().to_string(),
    );

    let output = run_destroy_cmd(home.path(), &name, true, &name);
    let text = output_text(&output);

    assert!(
        output.status.success(),
        "--local destroy should not need remote services, got: {}",
        text
    );
    assert!(
        text.contains(&format!("Volume '{name}' detached locally.")),
        "output should confirm local detachment, got: {text}"
    );
    assert!(
        !meta_dir.exists(),
        "--local destroy should remove local metadata while remote services are unavailable"
    );
}

fn write_redis_volume(home: &Path, name: &str) -> std::path::PathBuf {
    let meta_dir = home_meta_dir(home, name);
    std::fs::create_dir_all(&meta_dir).expect("create metadata dir");
    let db_path = meta_dir.join(format!("{name}.db"));
    let meta = RedbMetaEngine::open(&db_path).expect("open redb");
    meta.init_root(0, 0).expect("init root inode");
    // Port 1 refuses connections: any Redis contact would fail the command.
    let format_info = FormatInfo {
        format_version: CURRENT_FORMAT_VERSION,
        name: name.to_owned(),
        uuid: Uuid::new_v4().to_string(),
        endpoint: "http://127.0.0.1:1".to_string(),
        bucket: "unreachable".to_string(),
        access_key: "unused".to_string(),
        secret_key: "unused".to_string(),
        region: "us-east-1".to_string(),
        data_prefix: format!("{name}/objects/"),
        metadata: studiofs_meta::schema::shared_metadata_config(
            "rediss://sfs:sfs-redis-secret@127.0.0.1:1/0",
            1,
        ),
        encryption: studiofs_meta::EncryptionConfig::new(
            [0xA5; studiofs_meta::ENCRYPTION_KEY_LENGTH],
        ),
        block_size: DEFAULT_BLOCK_SIZE,
    };
    meta.set_format_info(&format_info).expect("set format info");
    drop(meta);

    meta_dir
}

#[test]
fn destroy_local_only_succeeds_for_redis_volume_without_remote_services() {
    let home = studiofs_test_support::workspace_target_tempdir("home-");
    let name = random_name("destroy-local-redis");
    let meta_dir = write_redis_volume(home.path(), &name);

    let output = run_destroy_cmd(home.path(), &name, true, &name);
    let text = output_text(&output);

    assert!(
        output.status.success(),
        "--local destroy of a Redis volume must not contact Redis or S3, got: {text}"
    );
    assert!(
        !text.contains("sfs-redis-secret"),
        "destroy output must not echo the Redis password: {text}"
    );
    assert!(
        !meta_dir.exists(),
        "--local destroy should remove local metadata"
    );
}

#[test]
fn destroy_full_refuses_unreachable_redis_before_touching_s3() {
    let home = studiofs_test_support::workspace_target_tempdir("home-");
    let name = random_name("destroy-full-redis");
    let meta_dir = write_redis_volume(home.path(), &name);

    let output = run_destroy_cmd(home.path(), &name, false, &name);
    let text = output_text(&output);

    assert!(
        !output.status.success(),
        "full destroy with an unreachable Redis must refuse: {text}"
    );
    // S3 is unreachable too: reaching it would fail with a data store error, so
    // its absence proves the Redis fence runs (and refuses) before S3 deletion.
    assert!(
        !text.contains("S3 data deleted") && !text.contains("data store operation failed"),
        "Redis refusal must precede any S3 deletion: {text}"
    );
    assert!(
        text.contains("temporarily unavailable"),
        "unexpected refusal: {text}"
    );
    // The shared S3 binding must be read before the operator confirms anything.
    assert!(
        !text.contains("Do you want to proceed"),
        "an unreadable shared format must refuse before the confirmation prompt: {text}"
    );
    assert!(
        !text.contains("sfs-redis-secret"),
        "destroy output must not echo the Redis password: {text}"
    );
    assert!(
        meta_dir.exists(),
        "refused destroy must keep local metadata"
    );
    let db_path = meta_dir.join(format!("{name}.db"));
    assert!(
        db_path.exists(),
        "refused destroy must keep the local redb database"
    );
    let format = RedbMetaEngine::read_format_info_readonly(&db_path)
        .expect("refused destroy must leave the Redis format header readable");
    assert_eq!(
        format.metadata.backend,
        MetadataBackend::RedisCompatible,
        "refused destroy must not change the volume's metadata backend"
    );
}

#[test]
fn destroy_local_only_refuses_active_local_metadata() {
    let home = studiofs_test_support::workspace_target_tempdir("home-");
    let name = random_name("destroy-local-active");
    let meta_dir = home_meta_dir(home.path(), &name);
    let remote_env = TestEnv {
        s3_endpoint: "http://127.0.0.1:0".to_string(),
        s3_bucket: "unreachable".to_string(),
        s3_access_key: "unused".to_string(),
        s3_secret_key: "unused".to_string(),
        s3_region: "us-east-1".to_string(),
    };
    create_local_metadata(
        &meta_dir,
        &name,
        "host=127.0.0.1 port=0 user=unused dbname=unused connect_timeout=1",
        1,
        &remote_env,
        &Uuid::new_v4().to_string(),
    );
    let _active_meta = RedbMetaEngine::open(meta_dir.join(format!("{name}.db")))
        .expect("open active local metadata");

    let output = run_destroy_cmd(home.path(), &name, true, &name);

    assert!(
        !output.status.success(),
        "--local destroy should refuse active local metadata, got: {}",
        output_text(&output)
    );
    assert!(
        output_text(&output).contains("unmount the volume or close that process"),
        "ownership conflict should explain how to release the local database: {}",
        output_text(&output)
    );
    assert!(
        meta_dir.exists(),
        "--local destroy should keep metadata while another engine owns it"
    );
}

#[test]
fn destroy_local_only_recovers_unclean_local_state_without_remote_services() {
    let home = studiofs_test_support::workspace_target_tempdir("home-");
    let name = random_name("destroy-local-repair");
    let meta_dir = home_meta_dir(home.path(), &name);
    let remote_env = TestEnv {
        s3_endpoint: "http://127.0.0.1:0".to_string(),
        s3_bucket: "unreachable".to_string(),
        s3_access_key: "unused".to_string(),
        s3_secret_key: "unused".to_string(),
        s3_region: "us-east-1".to_string(),
    };
    let pg_dsn = "host=127.0.0.1 port=0 user=unused dbname=unused connect_timeout=1";
    create_local_metadata(
        &meta_dir,
        &name,
        pg_dsn,
        1,
        &remote_env,
        &Uuid::new_v4().to_string(),
    );
    studiofs_test_support::mark_redb_repair_required(meta_dir.join(format!("{name}.db")))
        .expect("mark redb header for recovery");

    let output = run_destroy_cmd(home.path(), &name, true, &name);
    let text = output_text(&output);

    assert!(
        output.status.success(),
        "--local destroy should recover unclean local state, got: {text}"
    );
    assert!(
        text.contains(&format!("Volume '{name}' detached locally.")),
        "output should confirm local detachment, got: {text}"
    );
    assert!(
        !meta_dir.exists(),
        "--local destroy should remove recovered local metadata"
    );
}

#[test]
fn destroy_local_only_does_not_repair_before_confirmation() {
    let home = studiofs_test_support::workspace_target_tempdir("home-");
    let name = random_name("destroy-local-decline-repair");
    let meta_dir = home_meta_dir(home.path(), &name);
    let remote_env = TestEnv {
        s3_endpoint: "http://127.0.0.1:0".to_string(),
        s3_bucket: "unreachable".to_string(),
        s3_access_key: "unused".to_string(),
        s3_secret_key: "unused".to_string(),
        s3_region: "us-east-1".to_string(),
    };
    create_local_metadata(
        &meta_dir,
        &name,
        "host=127.0.0.1 port=0 user=unused dbname=unused connect_timeout=1",
        1,
        &remote_env,
        &Uuid::new_v4().to_string(),
    );
    let db_path = meta_dir.join(format!("{name}.db"));
    studiofs_test_support::mark_redb_repair_required(&db_path)
        .expect("mark redb header for recovery");

    let output = run_destroy_cmd_with_input(home.path(), &name, true, "n\n");

    assert!(
        output.status.success(),
        "declining local destroy should succeed, got: {}",
        output_text(&output)
    );
    assert!(
        output_text(&output).contains("Aborting."),
        "declining local destroy should abort before repair"
    );
    assert!(
        meta_dir.exists(),
        "declining local destroy should keep local metadata"
    );
    assert!(
        matches!(
            RedbMetaEngine::read_format_info_readonly(&db_path),
            Err(MetaError::RedbRepairRequired)
        ),
        "declining local destroy must not repair the redb database"
    );
}

#[test]
fn destroy_local_only_rejects_corrupt_local_state_without_remote_services() {
    let home = studiofs_test_support::workspace_target_tempdir("home-");
    let name = random_name("destroy-local-corrupt");
    let meta_dir = home_meta_dir(home.path(), &name);
    std::fs::create_dir_all(&meta_dir).expect("create metadata directory");
    std::fs::write(meta_dir.join(format!("{name}.db")), b"not a redb database")
        .expect("write corrupt metadata file");

    let output = run_destroy_cmd(home.path(), &name, true, &name);
    let text = output_text(&output);

    assert!(
        !output.status.success(),
        "--local destroy should refuse corrupt local state without ownership, got: {text}"
    );
    assert!(
        text.contains("metadata operation failed"),
        "output should explain the local metadata failure, got: {text}"
    );
    assert!(
        meta_dir.exists(),
        "--local destroy should keep corrupt local metadata when ownership cannot be acquired"
    );
}

#[test]
#[ignore = "requires RustFS/S3 + PostgreSQL test env (STUDIOFS_S3_*, STUDIOFS_TEST_PG_DSN)"]
fn destroy_fails_cleanly_with_incorrect_s3_permissions() {
    let fixture = build_infra_fixture("destroy-bad-creds");

    create_local_metadata_with_bad_s3_secret(
        &fixture.meta_dir,
        &fixture.name,
        fixture.pg_dsn(),
        fixture.pg_volume_id,
        &fixture.env,
    );
    let db_path = fixture.meta_dir.join(format!("{}.db", fixture.name));
    assert!(db_path.exists(), "local DB should exist before destroy");

    let output = run_destroy_cmd(fixture.home_dir.path(), &fixture.name, false, &fixture.name);
    let text = output_text(&output);
    assert!(
        output.status.success(),
        "destroy should exit cleanly (not fail) when S3 credentials are invalid, got: {text}"
    );
    assert!(
        db_path.exists(),
        "local DB should remain after destroy exits early due to consistency check failure"
    );

    let store = make_datastore(&fixture.env, &fixture.name, &fixture.pg_uuid);
    let rt = tokio::runtime::Runtime::new().expect("build runtime");
    let marker_exists = rt
        .block_on(store.exists(&fixture.marker_key))
        .expect("check marker key exists");
    assert!(
        marker_exists,
        "remote S3 marker should remain after failed destroy"
    );
    assert!(
        pg_volume_exists(fixture.pg_dsn(), fixture.pg_volume_id),
        "postgres metadata should remain after failed destroy"
    );
}

#[test]
#[ignore = "requires RustFS/S3 + PostgreSQL test env (STUDIOFS_S3_*, STUDIOFS_TEST_PG_DSN)"]
fn destroy_local_only_removes_local_state_and_keeps_remote() {
    let fixture = build_infra_fixture("destroy-local-only");

    create_local_metadata(
        &fixture.meta_dir,
        &fixture.name,
        fixture.pg_dsn(),
        fixture.pg_volume_id,
        &fixture.env,
        &fixture.pg_uuid,
    );
    assert!(
        fixture.meta_dir.exists(),
        "local metadata dir should exist before --local destroy"
    );

    let output = run_destroy_cmd(fixture.home_dir.path(), &fixture.name, true, &fixture.name);
    assert!(
        output.status.success(),
        "--local destroy should succeed, got: {}",
        output_text(&output)
    );
    assert!(
        !fixture.meta_dir.exists(),
        "--local destroy should remove local metadata/cache"
    );

    let store = make_datastore(&fixture.env, &fixture.name, &fixture.pg_uuid);
    let rt = tokio::runtime::Runtime::new().expect("build runtime");
    let marker_exists = rt
        .block_on(store.exists(&fixture.marker_key))
        .expect("check marker key exists");
    assert!(
        marker_exists,
        "--local destroy must not delete remote S3 data"
    );
    assert!(
        pg_volume_exists(fixture.pg_dsn(), fixture.pg_volume_id),
        "--local destroy must not delete postgres metadata"
    );
}

#[test]
#[ignore = "requires RustFS/S3 + PostgreSQL test env (STUDIOFS_S3_*, STUDIOFS_TEST_PG_DSN)"]
fn destroy_full_removes_local_s3_and_postgres_state() {
    let fixture = build_infra_fixture("destroy-full");

    create_local_metadata(
        &fixture.meta_dir,
        &fixture.name,
        fixture.pg_dsn(),
        fixture.pg_volume_id,
        &fixture.env,
        &fixture.pg_uuid,
    );

    let output = run_destroy_cmd(fixture.home_dir.path(), &fixture.name, false, &fixture.name);
    assert!(
        output.status.success(),
        "full destroy should succeed, got: {}",
        output_text(&output)
    );
    assert!(
        !fixture.meta_dir.exists(),
        "full destroy should remove local metadata/cache"
    );

    let store = make_datastore(&fixture.env, &fixture.name, &fixture.pg_uuid);
    let rt = tokio::runtime::Runtime::new().expect("build runtime");
    let marker_exists = rt
        .block_on(store.exists(&fixture.marker_key))
        .expect("check marker key exists");
    assert!(
        !marker_exists,
        "full destroy should remove remote S3 data for the volume"
    );
    assert!(
        !pg_volume_exists(fixture.pg_dsn(), fixture.pg_volume_id),
        "full destroy should delete postgres volume metadata"
    );
}

#[test]
#[ignore = "requires RustFS/S3 + PostgreSQL test env (STUDIOFS_S3_*, STUDIOFS_TEST_PG_DSN)"]
fn destroy_full_refuses_active_local_metadata_before_deleting_remote_state() {
    let fixture = build_infra_fixture("destroy-full-active-local");
    create_local_metadata(
        &fixture.meta_dir,
        &fixture.name,
        fixture.pg_dsn(),
        fixture.pg_volume_id,
        &fixture.env,
        &fixture.pg_uuid,
    );
    let db_path = fixture.meta_dir.join(format!("{}.db", fixture.name));
    assert!(db_path.exists(), "local DB should exist before destroy");

    let stderr = tempfile::NamedTempFile::new_in(fixture.home_dir.path())
        .expect("create child stderr capture");
    let diagnostics = |stdout: &[u8]| {
        format!(
            "stdout:\n{}\nstderr:\n{}",
            String::from_utf8_lossy(stdout),
            std::fs::read_to_string(stderr.path()).expect("read child stderr")
        )
    };
    let mut command = Command::new(env!("CARGO_BIN_EXE_studiofs"));
    command
        .arg("destroy")
        .arg(&fixture.name)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::from(
            stderr.reopen().expect("open child stderr capture"),
        ));
    set_home_env(&mut command, fixture.home_dir.path());
    let mut child = ChildGuard(command.spawn().expect("spawn studiofs destroy"));
    let stdout = child.0.stdout.take().expect("take child stdout");
    let (output_tx, output_rx) = mpsc::channel();
    let reader = std::thread::spawn(move || {
        let mut stdout = stdout;
        let mut buffer = [0; 512];
        loop {
            match stdout.read(&mut buffer) {
                Ok(0) | Err(_) => break,
                Ok(read) if output_tx.send(buffer[..read].to_vec()).is_err() => break,
                Ok(_) => {}
            }
        }
    });

    let prompt_deadline = Instant::now() + Duration::from_secs(15);
    let mut output = Vec::new();
    while !String::from_utf8_lossy(&output).contains("Do you want to proceed? [y/N]: ") {
        let remaining = prompt_deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "child did not flush the confirmation prompt: {}",
            diagnostics(&output)
        );
        match output_rx.recv_timeout(remaining) {
            Ok(chunk) => output.extend(chunk),
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!(
                    "child timed out before confirmation prompt: {}",
                    diagnostics(&output)
                )
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                panic!(
                    "child closed stdout before confirmation prompt: {}",
                    diagnostics(&output)
                )
            }
        }
    }

    let _active_meta = RedbMetaEngine::open(&db_path).expect("open active local metadata");
    let mut stdin = child.0.stdin.take().expect("take child stdin");
    write!(stdin, "y\n{}\n", fixture.name).expect("confirm destroy prompts");
    drop(stdin);

    let child_deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let remaining = child_deadline.saturating_duration_since(Instant::now());
        assert!(
            !remaining.is_zero(),
            "destroy child exceeded its lifetime bound: {}",
            diagnostics(&output)
        );
        match output_rx.recv_timeout(remaining) {
            Ok(chunk) => output.extend(chunk),
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
            Err(mpsc::RecvTimeoutError::Timeout) => {
                panic!(
                    "destroy child did not exit before its lifetime bound: {}",
                    diagnostics(&output)
                )
            }
        }
    }
    reader.join().expect("join child stdout reader");
    let status = child.0.wait().expect("wait for destroy child");
    let output = diagnostics(&output);

    assert!(
        !status.success(),
        "destroy should refuse active local metadata: {output}"
    );
    assert!(
        output.contains("unmount the volume or close that process"),
        "destroy should report local ownership failure: {output}"
    );
    assert!(
        !output.contains("Deleting data from S3 and metadata backends..."),
        "destroy must fail before remote deletion starts: {output}"
    );
    assert!(
        db_path.exists(),
        "local DB should remain after refused destroy"
    );

    let store = make_datastore(&fixture.env, &fixture.name, &fixture.pg_uuid);
    let rt = tokio::runtime::Runtime::new().expect("build runtime");
    let marker = rt
        .block_on(store.get_by_key(&fixture.marker_key))
        .expect("read S3 marker after refused destroy");
    assert_eq!(
        marker.to_bytes(),
        Bytes::from_static(b"marker"),
        "S3 marker content should remain unchanged"
    );
    assert!(
        pg_volume_exists(fixture.pg_dsn(), fixture.pg_volume_id),
        "PostgreSQL volume row should remain after refused destroy"
    );
}
