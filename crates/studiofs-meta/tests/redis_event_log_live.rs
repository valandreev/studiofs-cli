//! Live Valkey 9.2.1 tests for the event-log engine.
//!
//! Covers fail-closed layout and loaded-library checksum validation, concurrent
//! multi-client publication, bounded paged replay with oversize rejection,
//! publication fencing and co-committed trash/ACL/reachability/settings effects,
//! prune-floor replay errors, fault injection at each write stage, unresolved
//! slot-sequence payload binding, and diagnostics.
//!
//! **Isolation rule:** Redis Function libraries are instance-global across
//! Redis (`install_layout_and_library` uses non-replacing `FUNCTION LOAD`, and
//! tamper tests deliberately load alternate library code). These tests
//! therefore NEVER connect to `STUDIOFS_TEST_REDIS_URL` or any shared Redis
//! server. Instead, every test spawns its own disposable `valkey/valkey:9.2.1` Docker
//! container on an ephemeral loopback port (`127.0.0.1:0:6379`) with AOF
//! (`appendonly yes`, `appendfsync always`, `no-appendfsync-on-rewrite no`) and
//! `maxmemory-policy noeviction`, and removes that container in `Drop`.
//!
//! Run with:
//! `cargo test -p studiofs-meta --features redis --test redis_event_log_live -- --ignored --nocapture`
#![cfg(feature = "redis")]
#![forbid(unsafe_code)]

use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::future::Future;
use std::io::Read;
use std::panic::{AssertUnwindSafe, resume_unwind};
use std::process::{Command, Output, Stdio};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::thread;
use std::time::{Duration, Instant};

use base64::Engine as _;
use futures::FutureExt;
use jiff::Timestamp;
use redis::Value;
use sha2::{Digest, Sha256};
use studiofs_meta::engine::{MetaFormat, MetaFsOps, MetaInodes, MetaNamespace};
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::redis_engine::snapshots::backend::RedisSnapshotBackend;
use studiofs_meta::shared_metadata::lifecycle::snapshot_policy::RemoteSnapshotBackend;
use studiofs_meta::snapshot::{
    SnapshotArtifactDescriptor, SnapshotCreationState, SnapshotCut, SnapshotLifecycle,
    SnapshotOrigin, SnapshotRetention, SnapshotSha256,
};
use studiofs_meta::snapshot_ports::SnapshotSourceReader;
use studiofs_meta::snapshot_ports::{
    SnapshotClaimOrFollow, SnapshotJobStore, SnapshotPayloadProof, SnapshotWorkerId,
};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use studiofs_meta::client_sessions::SessionCapabilities;
use studiofs_meta::engine::CheckpointEncoding;
use studiofs_meta::events::{MetaEvent, encode_event, persisted_event_revision};
use studiofs_meta::janitor::{
    JanitorDeletionSettlement, JanitorMetadataError, JanitorRemoteBackend, JanitorSweepCheckpoint,
    JanitorSweepScope,
};
use studiofs_meta::redis_engine::bootstrap::{
    VolumeInitRecovery, close_session, initialize_volume, install_layout_and_library,
    recover_volume_init, register_session, renew_session, unlink_volume_keys,
};
use studiofs_meta::redis_engine::checkpoint::{
    CHECKPOINT_CHUNK_BYTES, CheckpointCommitStatus, LuaBeginCheckpoint, LuaReapReply,
    MAX_CHECKPOINT_LEASE_TTL, begin_checkpoint_cmd, checkpoint_commit_status_cmd, chunk_count,
    decode_begin_checkpoint_reply, decode_checkpoint_commit_status_reply,
    decode_pin_checkpoint_reply, decode_put_checkpoint_chunk_reply, decode_reap_checkpoint_reply,
    pin_checkpoint_cmd, put_checkpoint_chunk_cmd, reap_checkpoint_cmd, unpin_checkpoint_cmd,
};
use studiofs_meta::redis_engine::file_locks::FILE_LOCK_PRUNE_BATCH;
use studiofs_meta::redis_engine::janitor_backend::RedisJanitorBackend;
use studiofs_meta::redis_engine::keyspace::{GlobalKeys, RedisKeyPrefix, VolumeKeys};
use studiofs_meta::redis_engine::lua_library::{
    FN_ABORT_VOLUME_INIT, FN_ACTIVATE_VOLUME, FN_PUBLISH_EVENT_BATCH, FN_STAGE_VOLUME_INIT,
    LuaRetainedUpsert, LuaS3UpdateReply, LuaS3UpdateRequest, decode_activate_volume_reply,
    decode_publish_reply, decode_release_volume_identity_reply, decode_seed_trash_reply,
    decode_stage_volume_init_reply, decode_update_s3_reply, release_volume_identity_cmd,
    seed_trash_authority_cmd, update_s3_settings_cmd,
};
use studiofs_meta::redis_engine::maintenance_probe::{
    RedisMaintenanceActivity, require_no_maintenance,
};
use studiofs_meta::redis_engine::publish::publication_request_fingerprint;
use studiofs_meta::redis_engine::reconcile::UnknownOutcomeResolution;
use studiofs_meta::redis_engine::settings::read_active_crypto_key;
use studiofs_meta::redis_engine::transport::{RedisCommandTransport, RedisTransportFuture};
use studiofs_meta::redis_engine::wire_bytes::{
    BatchIndexEntry, MAX_CLIENT_ID_BYTES, MAX_EVENTS_PER_PUBLISHED_BATCH, MAX_PUBLISH_BATCH_BYTES,
    encode_resp_stream_entry, resp_array_header_len, stream_entry_wire_bytes,
};
use studiofs_meta::redis_engine::{RedisBatchIdentity, RedisEventLogAdapter};
use studiofs_meta::redis_transport::{
    DurableWriteOutcome, RedisEndpoint, RedisPool, RedisPoolConfig, RedisTransportError,
};
use studiofs_meta::schema::{
    ChunkId, EncryptionConfig, FileLockLease, FileLockLeaseAcquireOutcome,
    FileLockLeaseReleaseOutcome, FileLockLeaseRenewOutcome, FormatInfo, FormatInfoDataStore,
    HardLockKind, PayloadRef, PayloadRefState, SliceId, SliceOrder, SliceRange, SliceRecord,
};
use studiofs_meta::shared_metadata::error::{
    MaintenanceFenceReason, PublicationFenceReason, RedactedBackendMessage,
    RetainedAuthorityRejection, SharedMetadataError,
};
use studiofs_meta::shared_metadata::lifecycle::crypto::{
    VolumeCryptoKeyRecord, validate_volume_crypto_provisioning,
};
use studiofs_meta::shared_metadata::ports::{
    SharedAllocatorPort, SharedChangeNotificationPort, SharedChangeSubscription,
    SharedCheckpointPort, SharedEventLogPort, SharedFileLockPort, SharedJanitorLockPort,
    SharedRetainedAuthorityPort, SharedSessionPort, SharedVolumeSettingsPort,
};
use studiofs_meta::shared_metadata::types::{
    ChangeNotificationKind, ChangeNotificationScope, CheckpointPublishRequest,
    CheckpointPublishResponse, CompatibleCheckpointQuery, EncodedEvent, EncodedEventBatch,
    EventLogPruneRequest, LeaseToken, MaintenanceFence, PayloadUploadWatermark, PublicationFence,
    PublishEventBatchRequest, PublishEventBatchResponse, RemoteCallContext, ReplayPage,
    ReplayPageRequest, ReplayedEventRow, SessionRegistrationRequest, SharedS3SettingsPatch,
    SharedS3SettingsUpdateRequest, VolumeSettingsCasOutcome, VolumeSettingsCasRequest,
};
use studiofs_meta::snapshot_ports::{
    UploadedFragmentLedger, UploadedFragmentLedgerEntry, UploadedFragmentReconciliationClaim,
    UploadedFragmentReconciliationOutcome, UploadedObjectDeletionClaim,
    UploadedObjectDeletionOutcome,
};
use studiofs_meta::trash::{
    CompressionPolicy, RetainedEntry, RetainedEntryState, RetainedPurgeReason, VolumeSettings,
};
use studiofs_meta::types::{AccessLevel, Ino};
use studiofs_meta::version::{SHARED_VOLUME_FORMAT, SHARED_WRITE_REQUIREMENT};
use studiofs_meta::volume_protocol::ProtocolRejection;

/// Same pinned Valkey 9.2.1 image used by `tools/redis-test/start-redis-test-server.ps1`.
const DISPOSABLE_REDIS_IMAGE: &str =
    "valkey/valkey:9.2.1@sha256:1b0f8bddc9e92cfb06880738844dcfab84133c7b6a4825f5379cfcd7b8d53c70";
const VOLUME_ID: i64 = 1;
const TIMESTAMP_MS: i64 = 1_700_000_000_000;
const FULL_PAGE_BYTES: usize = 64 * 1024;
const MAX_PAGE_BATCHES: usize = 64;
const MAX_PAGE_EVENTS: usize = 4_096;
/// Receipt directory inode of the retained-authority fixtures.
const RECEIPT: Ino = 50;
/// Payload inode whose removal the retained authority must guard.
const RETAINED_INODE: Ino = 100;
/// Mirrors the crate-private `RETAINED_RECEIPT_XATTR` in `trash.rs`.
const RETAINED_XATTR: &[u8] = b"system.studiofs.retained.v1";
const RETAINED_DIGEST: [u8; 32] = [7; 32];

// ---------------------------------------------------------------------------
// Disposable per-test Docker Redis harness (never mutates a shared instance)
// ---------------------------------------------------------------------------

const DOCKER_INFO_TIMEOUT: Duration = Duration::from_secs(10);
const DOCKER_RUN_TIMEOUT: Duration = Duration::from_secs(30);
const DOCKER_PORT_TIMEOUT: Duration = Duration::from_secs(10);
const DOCKER_RM_TIMEOUT: Duration = Duration::from_secs(15);

/// Runs `docker <args>` with a hard wall-clock deadline so a wedged Docker CLI
/// or daemon can never hang an ignored test indefinitely.
fn run_docker_bounded(args: &[&str], timeout: Duration) -> Result<Output, String> {
    let mut child = Command::new("docker")
        .args(args)
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .map_err(|err| format!("spawn docker {:?} failed: {err}", args.first().copied()))?;
    let mut stdout = child.stdout.take();
    let mut stderr = child.stderr.take();
    let stdout_thread = thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(ref mut pipe) = stdout {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    });
    let stderr_thread = thread::spawn(move || {
        let mut buf = Vec::new();
        if let Some(ref mut pipe) = stderr {
            let _ = pipe.read_to_end(&mut buf);
        }
        buf
    });

    let deadline = Instant::now() + timeout;
    let status = loop {
        match child.try_wait() {
            Ok(Some(status)) => break Ok(status),
            Ok(None) => {
                if Instant::now() >= deadline {
                    let _ = child.kill();
                    let _ = child.wait();
                    break Err(format!(
                        "docker {:?} timed out after {}ms",
                        args.first().copied(),
                        timeout.as_millis()
                    ));
                }
                thread::sleep(Duration::from_millis(25));
            }
            Err(err) => {
                let _ = child.kill();
                let _ = child.wait();
                break Err(format!(
                    "wait docker {:?} failed: {err}",
                    args.first().copied()
                ));
            }
        }
    };
    let stdout_bytes = stdout_thread.join().unwrap_or_default();
    let stderr_bytes = stderr_thread.join().unwrap_or_default();
    status.map(|status| Output {
        status,
        stdout: stdout_bytes,
        stderr: stderr_bytes,
    })
}

struct DisposableRedisServer {
    container_id: String,
    url: String,
}

impl DisposableRedisServer {
    /// Spawns a fresh, isolated Valkey 9.2.1 container on an ephemeral loopback
    /// port. Returns `None` (printing a skip note) if Docker is unavailable.
    fn start(test: &str) -> Option<Self> {
        let probe = run_docker_bounded(
            &["info", "--format", "{{.ServerVersion}}"],
            DOCKER_INFO_TIMEOUT,
        );
        match probe {
            Ok(out) if out.status.success() => {}
            _ => {
                eprintln!(
                    "{test}: skipped, Docker daemon is required for disposable Valkey 9.2.1 tests"
                );
                return None;
            }
        }

        let name = format!("sfs-t1043-{}", Uuid::new_v4().simple());
        let output = match run_docker_bounded(
            &[
                "run",
                "-d",
                "--rm",
                "--name",
                &name,
                "--label",
                "studiofs.test-server=redis-event-disposable",
                "-p",
                "127.0.0.1:0:6379",
                DISPOSABLE_REDIS_IMAGE,
                "valkey-server",
                "--appendonly",
                "yes",
                "--appendfsync",
                "always",
                "--no-appendfsync-on-rewrite",
                "no",
                "--maxmemory-policy",
                "noeviction",
                "--save",
                "",
            ],
            DOCKER_RUN_TIMEOUT,
        ) {
            Ok(output) => output,
            Err(err) => {
                let _ = run_docker_bounded(&["rm", "-f", &name], DOCKER_RM_TIMEOUT);
                panic!("docker run must execute within timeout: {err}");
            }
        };
        if !output.status.success() {
            let _ = run_docker_bounded(&["rm", "-f", &name], DOCKER_RM_TIMEOUT);
            panic!(
                "docker run disposable redis failed: {}",
                String::from_utf8_lossy(&output.stderr)
            );
        }
        let container_id = String::from_utf8_lossy(&output.stdout).trim().to_owned();
        if container_id.is_empty() {
            let _ = run_docker_bounded(&["rm", "-f", &name], DOCKER_RM_TIMEOUT);
            panic!("docker run returned empty id");
        }

        let port_out =
            run_docker_bounded(&["port", &container_id, "6379/tcp"], DOCKER_PORT_TIMEOUT)
                .unwrap_or_else(|err| {
                    let _ = run_docker_bounded(&["rm", "-f", &container_id], DOCKER_RM_TIMEOUT);
                    panic!("docker port failed: {err}");
                });
        if !port_out.status.success() {
            let _ = run_docker_bounded(&["rm", "-f", &container_id], DOCKER_RM_TIMEOUT);
            panic!(
                "docker port failed: {}",
                String::from_utf8_lossy(&port_out.stderr)
            );
        }
        let port_line = String::from_utf8_lossy(&port_out.stdout)
            .lines()
            .next()
            .unwrap_or_default()
            .trim()
            .to_owned();
        let host_port = port_line
            .rsplit(':')
            .next()
            .and_then(|p| p.parse::<u16>().ok())
            .unwrap_or_else(|| {
                let _ = run_docker_bounded(&["rm", "-f", &container_id], DOCKER_RM_TIMEOUT);
                panic!("unexpected docker port output: {port_line:?}");
            });

        Some(Self {
            container_id,
            url: format!("redis://127.0.0.1:{host_port}/0"),
        })
    }

    fn url(&self) -> &str {
        &self.url
    }
}

impl Drop for DisposableRedisServer {
    fn drop(&mut self) {
        let _ = run_docker_bounded(&["rm", "-f", &self.container_id], DOCKER_RM_TIMEOUT);
    }
}

fn ctx() -> RemoteCallContext {
    RemoteCallContext::with_timeout(Duration::from_secs(60), CancellationToken::new())
}

/// Encrypted volume key material for provisioning; the key bytes are test-only.
fn encryption_fixture() -> EncryptionConfig {
    EncryptionConfig::new([0xAB; 32])
}

/// One unique volume with its own prefix, pool, layout, and library.
struct LiveVolume {
    pool: Arc<RedisPool>,
    prefix: RedisKeyPrefix,
    global: GlobalKeys,
    keys: VolumeKeys,
    anchor: String,
    uuid: String,
}

impl LiveVolume {
    async fn open(url: &str) -> Self {
        let prefix = RedisKeyPrefix::new(format!("sfs-t1043-{}", Uuid::new_v4().simple()))
            .expect("test prefix is valid");
        let anchor = format!("{}:durability-anchor", prefix.as_str());
        let config = RedisPoolConfig {
            durability_anchor_key: anchor.clone(),
            connect_attempts: 15,
            retry_base_delay: Duration::from_millis(100),
            retry_max_delay: Duration::from_millis(400),
            ..RedisPoolConfig::default()
        };
        let endpoint = RedisEndpoint::parse(url).expect("configured Redis URL must parse");
        let pool = RedisPool::connect(endpoint, config, &CancellationToken::new())
            .await
            .unwrap_or_else(|error| panic!("connect failed: {error}"));
        Self {
            pool: Arc::new(pool),
            global: GlobalKeys::new(&prefix),
            keys: VolumeKeys::new(&prefix, VOLUME_ID).expect("volume id is positive"),
            prefix,
            anchor,
            uuid: Uuid::new_v4().to_string(),
        }
    }

    fn adapter(&self) -> RedisEventLogAdapter {
        RedisEventLogAdapter::from_pool(Arc::clone(&self.pool), self.prefix.clone())
    }

    /// Adapter with a reserved and bound client slot, so sequences start at 1.
    async fn bound_adapter(&self) -> (RedisEventLogAdapter, u64) {
        let adapter = self.adapter();
        let slot = adapter
            .reserve_client_slot(VOLUME_ID, &ctx())
            .await
            .expect("client slot reserves");
        adapter
            .bind_client_slot(VOLUME_ID, slot, 0)
            .expect("client slot binds");
        (adapter, slot)
    }

    /// Installs the library and layout, then creates the active volume.
    async fn create_volume(&self, settings: &VolumeSettings) {
        install_layout_and_library(self.pool.as_ref(), &self.global, &ctx())
            .await
            .expect("layout and library install");
        let format_info = FormatInfo::new(
            "t1043-volume".to_owned(),
            self.uuid.clone(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".to_owned(),
                bucket: "t1043-bucket".to_owned(),
                access_key: "t1043-access".to_owned(),
                secret_key: format!("t1043-secret-{}", Uuid::new_v4().simple()),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info is valid");
        initialize_volume(
            self.pool.as_ref(),
            &self.prefix,
            VOLUME_ID,
            &format_info,
            settings,
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .expect("volume initializes");
    }

    async fn register(&self, owner: &str) -> Session {
        let id = Uuid::new_v4();
        let request = SessionRegistrationRequest {
            volume_id: VOLUME_ID,
            session_id: id,
            owner: owner.to_owned(),
            build: "sfs-t1043-live".to_owned(),
            capabilities: SessionCapabilities {
                volume_format_min: SHARED_VOLUME_FORMAT.current,
                volume_format_max: SHARED_VOLUME_FORMAT.current,
                write_requirement_max: SHARED_WRITE_REQUIREMENT.current,
                read: Vec::new(),
                write: Vec::new(),
                maintain: Vec::new(),
            },
            policy_epoch: 0,
            ttl: Duration::from_secs(600),
        };
        let lease = register_session(self.pool.as_ref(), &self.keys, &request, &ctx())
            .await
            .expect("session registers");
        Session {
            id,
            owner: owner.to_owned(),
            token: lease.fencing_token,
        }
    }

    /// Removes every key this test created. Runs before any assertion.
    async fn cleanup(&self) -> Result<(), String> {
        let mut errors = Vec::new();
        if let Err(error) = unlink_volume_keys(self.pool.as_ref(), &self.keys, &ctx()).await {
            errors.push(format!("volume keys: {error}"));
        }
        let mut global = redis::cmd("UNLINK");
        for key in [
            &self.global.layout,
            &self.global.layout_lock,
            &self.global.vol_next_id,
            &self.global.vol_names,
            &self.global.vol_uuids,
            &self.global.vols,
        ] {
            global.arg(key.as_str());
        }
        global.arg(self.anchor.as_str());
        if let Err(error) = self
            .pool
            .query::<i64>(&global, &CancellationToken::new())
            .await
        {
            errors.push(format!("global keys: {error}"));
        }
        if errors.is_empty() {
            Ok(())
        } else {
            Err(errors.join("; "))
        }
    }
}

/// Runs `body` against a fresh volume. Cleanup runs before a captured panic is resumed.
async fn run_live<F, Fut>(url: &str, body: F)
where
    F: FnOnce(Arc<LiveVolume>) -> Fut,
    Fut: Future<Output = ()>,
{
    let volume = Arc::new(LiveVolume::open(url).await);
    let outcome = AssertUnwindSafe(body(Arc::clone(&volume)))
        .catch_unwind()
        .await;
    let cleaned = volume.cleanup().await;
    if let Err(payload) = outcome {
        resume_unwind(payload);
    }
    cleaned.unwrap_or_else(|error| panic!("test volume cleanup failed: {error}"));
}

#[derive(Debug, Clone)]
struct Session {
    id: Uuid,
    owner: String,
    token: i64,
}

impl Session {
    fn fence(&self) -> PublicationFence {
        PublicationFence {
            expected_format_version: SHARED_VOLUME_FORMAT.current,
            write_requirement: SHARED_WRITE_REQUIREMENT.current,
            policy_epoch: 0,
            session_id: self.id,
            session_owner: self.owner.clone(),
            session_fencing_token: self.token,
        }
    }
}

// ---------------------------------------------------------------------------
// Redis and event helpers
// ---------------------------------------------------------------------------

async fn query<T: redis::FromRedisValue>(pool: &RedisPool, cmd: &redis::Cmd) -> T {
    pool.query(cmd, &CancellationToken::new())
        .await
        .unwrap_or_else(|error| panic!("Redis read failed: {error}"))
}

async fn hget(pool: &RedisPool, key: &str, field: &str) -> Option<String> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(key).arg(field);
    query(pool, &cmd).await
}

async fn hget_bytes(pool: &RedisPool, key: &str, field: &str) -> Option<Vec<u8>> {
    let mut cmd = redis::cmd("HGET");
    cmd.arg(key).arg(field);
    query(pool, &cmd).await
}

async fn hexists(pool: &RedisPool, key: &str, field: &str) -> bool {
    let mut cmd = redis::cmd("HEXISTS");
    cmd.arg(key).arg(field);
    query(pool, &cmd).await
}

/// Asserts that no volume init state exists beyond the `fenced:<token>`
/// fields `sfs_abort_volume_init` leaves in `settings`: no `meta`,
/// no `format_info`, and no staged `settings` payload or token.
async fn assert_no_init_state_beyond_fences(pool: &RedisPool, keys: &VolumeKeys, why: &str) {
    let mut exists = redis::cmd("EXISTS");
    exists.arg(&keys.meta).arg(&keys.format_info);
    assert_eq!(
        query::<i64>(pool, &exists).await,
        0,
        "{why}: meta/format_info"
    );
    let mut fields = redis::cmd("HKEYS");
    fields.arg(&keys.settings);
    let fields: Vec<String> = query(pool, &fields).await;
    assert!(
        fields.iter().all(|field| field.starts_with("fenced:")),
        "{why}: settings holds only abort fences, got {fields:?}"
    );
}

async fn hset(pool: &RedisPool, key: &str, fields: &[(&str, &str)]) {
    let mut cmd = redis::cmd("HSET");
    cmd.arg(key);
    for (field, value) in fields {
        cmd.arg(*field).arg(*value);
    }
    let _: i64 = query(pool, &cmd).await;
}

async fn stream_len(pool: &RedisPool, keys: &VolumeKeys) -> i64 {
    let mut cmd = redis::cmd("XLEN");
    cmd.arg(&keys.events);
    query(pool, &cmd).await
}

fn enc(event: MetaEvent) -> EncodedEvent {
    let payload = encode_event(&event).expect("test event encodes");
    EncodedEvent { event, payload }
}

fn remove_attr(ino: u64) -> EncodedEvent {
    enc(MetaEvent::RemoveAttr { ino })
}

fn remove_attr_payload(ino: u64) -> Vec<u8> {
    encode_event(&MetaEvent::RemoveAttr { ino }).expect("test event encodes")
}

/// Distinct inode per (client, batch index, event index) so every event is identifiable.
fn ino_for(client: usize, index: usize, event: usize) -> u64 {
    1_000 + (client * 1_000_000 + index * 4 + event) as u64
}

fn client_name(client: usize) -> String {
    format!("client-{client}")
}

fn batch(events: Vec<EncodedEvent>) -> EncodedEventBatch {
    let payload_bytes = events
        .iter()
        .map(|event| i64::try_from(event.payload.len()).expect("payload length fits i64"))
        .sum();
    EncodedEventBatch {
        events,
        payload_bytes,
    }
}

fn request(
    client: &str,
    fence: PublicationFence,
    batches: Vec<EncodedEventBatch>,
) -> PublishEventBatchRequest {
    PublishEventBatchRequest {
        volume_id: VOLUME_ID,
        client_id: client.to_owned(),
        client_timestamp_ms: TIMESTAMP_MS,
        fence,
        batches,
        retained_publication_digest: None,
        attachment_cut: None,
        payload_watermark: None,
    }
}

async fn publish(
    adapter: &RedisEventLogAdapter,
    request: &PublishEventBatchRequest,
) -> PublishEventBatchResponse {
    adapter
        .publish_event_batch(request, &ctx())
        .await
        .expect("publication succeeds")
}

async fn head(adapter: &RedisEventLogAdapter) -> i64 {
    adapter
        .read_head_state(VOLUME_ID, &ctx())
        .await
        .expect("head state reads")
        .head_version
}

fn page_request(
    after: i64,
    target: i64,
    max_batches: usize,
    max_bytes: usize,
) -> ReplayPageRequest {
    ReplayPageRequest {
        volume_id: VOLUME_ID,
        after_version: after,
        target_version: target,
        max_batches,
        max_response_bytes: max_bytes,
    }
}

/// Replays `after = 0 ..= target` page by page until `has_more` is false.
async fn replay_pages(
    adapter: &RedisEventLogAdapter,
    target: i64,
    max_batches: usize,
    max_bytes: usize,
) -> Vec<ReplayPage> {
    let mut pages = Vec::new();
    let mut after = 0;
    loop {
        let page = adapter
            .read_event_page(&page_request(after, target, max_batches, max_bytes), &ctx())
            .await
            .expect("replay page reads");
        let more = page.has_more;
        match page.last_batch_version {
            Some(last) => after = last,
            None => assert!(!more, "a page without batches must not claim more"),
        }
        pages.push(page);
        if !more {
            return pages;
        }
    }
}

fn replayed_rows(pages: &[ReplayPage]) -> Vec<&ReplayedEventRow> {
    pages.iter().flat_map(|page| page.rows.iter()).collect()
}

fn assert_page_bounds(page: &ReplayPage, max_bytes: usize) {
    assert!(
        page.batch_count <= MAX_PAGE_BATCHES,
        "page carries {} batches",
        page.batch_count
    );
    assert!(
        page.rows.len() <= MAX_PAGE_EVENTS,
        "page carries {} rows",
        page.rows.len()
    );
    assert!(
        page.response_bytes <= max_bytes,
        "page is {} bytes, cap {max_bytes}",
        page.response_bytes
    );
}

/// Asserts a publication is refused with `expected` and writes nothing.
async fn assert_refused_without_writes(
    vol: &LiveVolume,
    adapter: &RedisEventLogAdapter,
    request: &PublishEventBatchRequest,
    expected: SharedMetadataError,
    label: &str,
) {
    let before = (head(adapter).await, stream_len(&vol.pool, &vol.keys).await);
    match adapter.publish_event_batch(request, &ctx()).await {
        Ok(response) => panic!(
            "{label}: refused publication was accepted at version {}",
            response.last_batch_version
        ),
        Err(error) => assert_eq!(error, expected, "{label}"),
    }
    let after = (head(adapter).await, stream_len(&vol.pool, &vol.keys).await);
    assert_eq!(before, after, "{label}: refusal advanced head or stream");
}

/// One decoded `events` stream entry.
#[derive(Debug, Clone)]
struct StreamEntry {
    bv: i64,
    seq: usize,
    bid: String,
    et: u16,
    ep: Vec<u8>,
    cid: String,
    cts: i64,
}

fn parse_stream(value: Value) -> Vec<StreamEntry> {
    let Value::Array(entries) = value else {
        panic!("XRANGE reply is not an array");
    };
    entries
        .into_iter()
        .map(|entry| {
            let Value::Array(parts) = entry else {
                panic!("XRANGE entry is not an array");
            };
            let [id, Value::Array(fields)] = <[Value; 2]>::try_from(parts)
                .unwrap_or_else(|_| panic!("XRANGE entry has an unexpected shape"))
            else {
                panic!("XRANGE entry has an unexpected shape");
            };
            let Value::BulkString(id) = id else {
                panic!("XRANGE id is not a bulk string");
            };
            let id = String::from_utf8(id).expect("XRANGE id is UTF-8");
            let (bv, seq) = id.split_once('-').expect("XRANGE id has a dash");
            let mut map: HashMap<String, Vec<u8>> = HashMap::new();
            let mut pairs = fields.into_iter();
            while let (Some(name), Some(value)) = (pairs.next(), pairs.next()) {
                let (Value::BulkString(name), Value::BulkString(value)) = (name, value) else {
                    panic!("stream field is not a bulk string");
                };
                map.insert(String::from_utf8(name).expect("field name is UTF-8"), value);
            }
            let text = |name: &str| -> String {
                String::from_utf8(map.get(name).expect("stream field present").clone())
                    .expect("stream field is UTF-8")
            };
            let bv: i64 = bv.parse().expect("batch version");
            assert_eq!(text("bv"), bv.to_string(), "bv field matches the id");
            StreamEntry {
                bv,
                seq: seq.parse().expect("sequence in batch"),
                bid: text("bid"),
                et: text("et").parse().expect("event tag"),
                ep: map.get("ep").expect("payload present").clone(),
                cid: text("cid"),
                cts: text("cts").parse().expect("client timestamp"),
            }
        })
        .collect()
}

// ---------------------------------------------------------------------------
// Test 1: layout validation
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn crypto_key_record_persists_with_encrypted_init_and_refuses_conflicts() {
    let Some(server) = DisposableRedisServer::start(
        "crypto_key_record_persists_with_encrypted_init_and_refuses_conflicts",
    ) else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let pool = vol.pool.as_ref();
        install_layout_and_library(pool, &vol.global, &ctx())
            .await
            .expect("layout and library install");
        let encryption = encryption_fixture();
        let identity = validate_volume_crypto_provisioning(4096, &encryption).expect("identity");
        let format_info = FormatInfo::new(
            "t1047-crypto".to_owned(),
            vol.uuid.clone(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".to_owned(),
                bucket: "t1047-bucket".to_owned(),
                access_key: "t1047-access".to_owned(),
                secret_key: format!("t1047-secret-{}", Uuid::new_v4().simple()),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info is valid");
        let settings = VolumeSettings::default();

        // A different key under id 1 with no `meta` must refuse without any write.
        let other_material = base64::engine::general_purpose::STANDARD.encode([0x11; 32]);
        let conflicting = format!(
            r#"{{"algorithm":"xchacha20poly1305-v1","key_material_b64":"{other_material}","state":"active"}}"#
        );
        hset(pool, &vol.keys.crypto_keys, &[("1", conflicting.as_str())]).await;
        let err = initialize_volume(
            pool,
            &vol.prefix,
            VOLUME_ID,
            &format_info,
            &settings,
            &identity,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SharedMetadataError::Integrity { .. }),
            "a conflicting stored key must refuse with integrity, got {err:?}"
        );
        assert_eq!(
            hget(pool, &vol.keys.crypto_keys, "1").await.as_deref(),
            Some(conflicting.as_str()),
            "the stored key must not be overwritten"
        );
        let mut exists = redis::cmd("EXISTS");
        exists.arg(&vol.keys.meta);
        let meta_count: i64 = query(pool, &exists).await;
        assert_eq!(meta_count, 0, "a refused activation writes no metadata");

        // An identical stored record is a no-op, and the record reads back as active.
        let identical = studiofs_meta::redis_engine::settings::encode_crypto_key_json(
            &VolumeCryptoKeyRecord::from_encryption(&encryption),
        )
        .expect("crypto key record encodes");
        hset(pool, &vol.keys.crypto_keys, &[("1", identical.as_str())]).await;
        initialize_volume(
            pool,
            &vol.prefix,
            VOLUME_ID,
            &format_info,
            &settings,
            &identity,
            &ctx(),
        )
        .await
        .expect("identical stored key record is a no-op");
        let active = read_active_crypto_key(pool, &vol.keys, &ctx())
            .await
            .expect("active key reads back");
        assert_eq!(active.key_id, 1);
        assert_eq!(active.algorithm, "xchacha20poly1305-v1");
        assert_eq!(active.key_material.as_slice(), &[0xAB; 32][..]);
        assert!(!format!("{active:?}").contains("171"), "key bytes must stay redacted");
        assert_eq!(
            hget(pool, &vol.keys.meta, "active_crypto_key_id").await.as_deref(),
            Some("1")
        );
        assert_eq!(
            hget(pool, &vol.keys.meta, "encryption_enabled").await.as_deref(),
            Some("1")
        );

        // Re-initializing an existing volume with another key is refused by `meta`.
        let other = EncryptionConfig::new([0x11; 32]);
        let other_identity = validate_volume_crypto_provisioning(4096, &other).expect("identity");
        let err = initialize_volume(
            pool,
            &vol.prefix,
            VOLUME_ID,
            &format_info,
            &settings,
            &other_identity,
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SharedMetadataError::Storage { .. }), "{err:?}");
        let after = read_active_crypto_key(pool, &vol.keys, &ctx())
            .await
            .expect("active key still reads back");
        assert_eq!(after.key_material.as_slice(), &[0xAB; 32][..]);
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn layout_validation_fails_closed_before_install_and_passes_after() {
    let Some(server) = DisposableRedisServer::start(
        "layout_validation_fails_closed_before_install_and_passes_after",
    ) else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = vol.adapter();
        let before = adapter.validate_layout_and_library(&ctx()).await;
        assert!(
            matches!(&before, Err(SharedMetadataError::RepairRequired { .. })),
            "a fresh prefix must fail closed before install, got {before:?}"
        );
        install_layout_and_library(vol.pool.as_ref(), &vol.global, &ctx())
            .await
            .expect("layout and library install");
        adapter
            .validate_layout_and_library(&ctx())
            .await
            .expect("validation passes after install");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn validate_rejects_tampered_loaded_library_code() {
    let Some(server) =
        DisposableRedisServer::start("validate_rejects_tampered_loaded_library_code")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = vol.adapter();
        install_layout_and_library(vol.pool.as_ref(), &vol.global, &ctx())
            .await
            .expect("layout and library install");
        adapter
            .validate_layout_and_library(&ctx())
            .await
            .expect("validation passes for matching library code");

        // A second prefix on the SAME Redis instance running the SAME library
        // revision reuses the loaded library cleanly without REPLACE.
        let same_rev_prefix =
            RedisKeyPrefix::new(format!("sfs-same-{}", Uuid::new_v4().simple())).unwrap();
        let same_rev_global = GlobalKeys::new(&same_rev_prefix);
        install_layout_and_library(vol.pool.as_ref(), &same_rev_global, &ctx())
            .await
            .expect("same-revision install on another prefix reuses loaded library");
        let mut clean_same = redis::cmd("UNLINK");
        clean_same
            .arg(&same_rev_global.layout)
            .arg(&same_rev_global.layout_lock);
        let _: i64 = query(vol.pool.as_ref(), &clean_same).await;

        // Replace the loaded library under the SAME name without updating
        // `P:{global}:layout` (simulating an interrupted upgrade or mismatch).
        let tampered = "#!lua name=studiofs_meta_v1\nredis.register_function('sfs_noop', function() return 'ok' end)\n";
        let mut load = redis::cmd("FUNCTION");
        load.arg("LOAD").arg("REPLACE").arg(tampered);
        RedisPool::execute_durable_write(&vol.pool, &load, &CancellationToken::new())
            .await
            .expect("tampered library loads into disposable server");

        let after = adapter.validate_layout_and_library(&ctx()).await;
        assert!(
            matches!(&after, Err(SharedMetadataError::RepairRequired { .. })),
            "validation must verify loaded library code checksum, not only library name; got {after:?}"
        );

        // Another prefix on the SAME Redis instance must NOT silently replace
        // the differing server-wide library; it must fail closed with RepairRequired
        // and leave the server-wide library untouched!
        let other_prefix =
            RedisKeyPrefix::new(format!("sfs-other-{}", Uuid::new_v4().simple())).unwrap();
        let other_global = GlobalKeys::new(&other_prefix);
        let cross_prefix = install_layout_and_library(vol.pool.as_ref(), &other_global, &ctx())
            .await
            .unwrap_err();
        assert!(
            matches!(cross_prefix, SharedMetadataError::RepairRequired { .. }),
            "install on another prefix must refuse to overwrite differing server-wide library; got {cross_prefix:?}"
        );
        // Tampered library must remain untouched (not replaced) and lock released.
        assert!(
            matches!(
                adapter.validate_layout_and_library(&ctx()).await,
                Err(SharedMetadataError::RepairRequired { .. })
            ),
            "other prefix install must not have replaced the loaded library"
        );
        let mut exists_lock = redis::cmd("EXISTS");
        exists_lock.arg(&other_global.layout_lock);
        assert_eq!(query::<i64>(vol.pool.as_ref(), &exists_lock).await, 0);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Test 2: concurrent clients
// ---------------------------------------------------------------------------

/// Each client has its own adapter, session, and slot, and publishes two-event
/// batches concurrently. Versions must be an exact permutation and replay must
/// return every event once, in `(batch_version, seq_id)` order.
async fn concurrent_clients(vol: Arc<LiveVolume>, clients: usize, batches_per_client: usize) {
    vol.create_volume(&VolumeSettings::default()).await;
    let mut set = JoinSet::new();
    for client in 0..clients {
        let (adapter, _slot) = vol.bound_adapter().await;
        let adapter = Arc::new(adapter);
        let session = vol.register(&format!("client-{client}")).await;
        let fence = session.fence();
        set.spawn(async move {
            let mut published = Vec::with_capacity(batches_per_client);
            for index in 0..batches_per_client {
                let events = vec![
                    remove_attr(ino_for(client, index, 0)),
                    remove_attr(ino_for(client, index, 1)),
                ];
                let req = request(&client_name(client), fence.clone(), vec![batch(events)]);
                let response = adapter
                    .publish_event_batch(&req, &ctx())
                    .await
                    .expect("concurrent publication succeeds");
                published.push((response.last_batch_version, index));
            }
            (client, published)
        });
    }

    let mut versions: BTreeMap<i64, (usize, usize)> = BTreeMap::new();
    while let Some(joined) = set.join_next().await {
        let (client, published) = joined.expect("publisher task completes");
        for (version, index) in published {
            assert!(
                versions.insert(version, (client, index)).is_none(),
                "batch version {version} was returned twice"
            );
        }
    }
    let total = i64::try_from(clients * batches_per_client).expect("total fits i64");
    let returned: Vec<i64> = versions.keys().copied().collect();
    assert_eq!(
        returned,
        (1..=total).collect::<Vec<_>>(),
        "batch versions must be an exact permutation of 1..=N"
    );

    let (adapter, _) = vol.bound_adapter().await;
    assert_eq!(head(&adapter).await, total, "head must equal N");

    let pages = replay_pages(&adapter, total, 8, FULL_PAGE_BYTES).await;
    for page in &pages {
        assert_page_bounds(page, FULL_PAGE_BYTES);
    }
    let rows = replayed_rows(&pages);
    let expected_events = usize::try_from(total).expect("total fits usize") * 2;
    assert_eq!(
        rows.len(),
        expected_events,
        "every event replays exactly once"
    );

    let mut expected = Vec::new();
    for (version, (client, index)) in &versions {
        for event in 0..2 {
            expected.push((
                *version,
                i64::try_from(event + 1).expect("sequence fits i64"),
                client_name(*client),
                remove_attr_payload(ino_for(*client, *index, event)),
            ));
        }
    }
    for (row, (version, seq, client, payload)) in rows.iter().zip(&expected) {
        assert_eq!(
            (row.batch_version, row.seq_id, row.client_id.as_str()),
            (*version, *seq, client.as_str()),
            "replay order or attribution differs"
        );
        assert_eq!(row.event_type, "remove_attr", "event kind differs");
        assert!(
            row.event_payload == *payload,
            "payload differs at version {version} sequence {seq}"
        );
    }
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn concurrent_two_and_three_clients_publish_without_collisions_or_gaps() {
    let Some(server) = DisposableRedisServer::start(
        "concurrent_two_and_three_clients_publish_without_collisions_or_gaps",
    ) else {
        return;
    };
    run_live(server.url(), |vol| concurrent_clients(vol, 2, 20)).await;
    run_live(server.url(), |vol| concurrent_clients(vol, 3, 20)).await;
}

// ---------------------------------------------------------------------------
// Test 3: large backlog, bounded pages, oversize rejection
// ---------------------------------------------------------------------------

/// Deterministic binary payload, so the replayed bytes can be checked exactly.
fn binary_payload(index: usize, event: usize, len: usize) -> Vec<u8> {
    (0..len)
        .map(|k| (index * 31 + event * 7 + k * 13) as u8)
        .collect()
}

async fn backlog(vol: Arc<LiveVolume>) {
    const BATCHES: usize = 150;
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("backlog-owner").await;
    let (adapter, _) = vol.bound_adapter().await;
    let fence = session.fence();

    // (version, sequence, payload) for every event, in publication order.
    let mut expected: Vec<(i64, i64, Vec<u8>)> = Vec::new();
    for index in 0..BATCHES {
        let version = i64::try_from(index + 1).expect("version fits i64");
        let event_count = 1 + index % 3;
        let len = if index % 10 == 9 { 20_000 } else { 300 };
        let mut events = Vec::new();
        for event in 0..event_count {
            let payload = binary_payload(index, event, len);
            expected.push((
                version,
                i64::try_from(event + 1).expect("sequence fits i64"),
                payload.clone(),
            ));
            events.push(EncodedEvent {
                event: MetaEvent::RemoveAttr {
                    ino: ino_for(0, index, event),
                },
                payload,
            });
        }
        let response = publish(
            &adapter,
            &request(&client_name(0), fence.clone(), vec![batch(events)]),
        )
        .await;
        assert_eq!(response.last_batch_version, version, "publication order");
    }
    let total = i64::try_from(BATCHES).expect("count fits i64");
    assert_eq!(head(&adapter).await, total, "head after the backlog");

    let pages = replay_pages(&adapter, total, MAX_PAGE_BATCHES, FULL_PAGE_BYTES).await;
    assert!(pages.len() > 1, "backlog must span multiple pages");
    for page in &pages {
        assert_page_bounds(page, FULL_PAGE_BYTES);
    }
    let reassembled: usize = pages.iter().map(|page| page.batch_count).sum();
    assert_eq!(reassembled, BATCHES, "reassembled batch count");
    let rows = replayed_rows(&pages);
    assert_eq!(rows.len(), expected.len(), "reassembled event count");
    for (row, (version, seq, payload)) in rows.iter().zip(&expected) {
        assert_eq!(
            (row.batch_version, row.seq_id),
            (*version, *seq),
            "replay order"
        );
        assert!(row.event_payload == *payload, "payload bytes differ");
    }

    // events:idx must equal the exact RESP stream-entry bytes written by XADD.
    let mut xrange = redis::cmd("XRANGE");
    xrange.arg(&vol.keys.events).arg("-").arg("+");
    let entries = parse_stream(query(&vol.pool, &xrange).await);
    let mut index_cmd = redis::cmd("HGETALL");
    index_cmd.arg(&vol.keys.events_idx);
    let index_map: HashMap<String, String> = query(&vol.pool, &index_cmd).await;
    for version in 1..=total {
        let mine: Vec<&StreamEntry> = entries.iter().filter(|entry| entry.bv == version).collect();
        let idx = BatchIndexEntry::parse(&index_map[&version.to_string()])
            .expect("events:idx entry parses");
        assert_eq!(
            idx.event_count as usize,
            mine.len(),
            "events:idx count at version {version}"
        );
        let mut wire_sum = 0_usize;
        for entry in &mine {
            let encoded = encode_resp_stream_entry(
                entry.bv, entry.seq, &entry.bid, entry.et, &entry.ep, &entry.cid, entry.cts,
            );
            let predicted = stream_entry_wire_bytes(
                entry.bv,
                entry.seq,
                &entry.bid,
                entry.et,
                entry.ep.len(),
                entry.cid.len(),
                entry.cts,
            );
            assert_eq!(
                encoded.len(),
                predicted,
                "stream entry {}-{} wire size",
                entry.bv,
                entry.seq
            );
            wire_sum += predicted;
        }
        assert_eq!(
            idx.wire_bytes as usize, wire_sum,
            "events:idx wire bytes at version {version}"
        );
    }

    // Oversized publications are rejected before any write.
    let head_before = head(&adapter).await;
    let len_before = stream_len(&vol.pool, &vol.keys).await;
    let oversized_payload = EncodedEvent {
        event: MetaEvent::RemoveAttr { ino: 9 },
        payload: vec![0; MAX_PUBLISH_BATCH_BYTES + 1],
    };
    let too_many: Vec<EncodedEvent> = (0..=MAX_EVENTS_PER_PUBLISHED_BATCH)
        .map(|i| remove_attr(10 + i as u64))
        .collect();
    let oversize_cases = [
        (
            "payload over 4 MiB",
            request(
                &client_name(0),
                fence.clone(),
                vec![batch(vec![oversized_payload])],
            ),
            SharedMetadataError::EventTooLarge {
                estimated: i64::try_from(MAX_PUBLISH_BATCH_BYTES + 1).expect("fits i64"),
                limit: i64::try_from(MAX_PUBLISH_BATCH_BYTES).expect("fits i64"),
            },
        ),
        (
            "more than 4096 events",
            request(&client_name(0), fence.clone(), vec![batch(too_many)]),
            SharedMetadataError::EventTooLarge {
                estimated: 4_097,
                limit: 4_096,
            },
        ),
        (
            "client_id over 128 bytes",
            request(
                &"c".repeat(MAX_CLIENT_ID_BYTES + 1),
                fence.clone(),
                vec![batch(vec![remove_attr(11)])],
            ),
            SharedMetadataError::EventTooLarge {
                estimated: 129,
                limit: 128,
            },
        ),
    ];
    for (label, req, expected_error) in oversize_cases {
        assert_refused_without_writes(&vol, &adapter, &req, expected_error, label).await;
    }
    assert_eq!(
        head(&adapter).await,
        head_before,
        "oversize must not advance head"
    );
    assert_eq!(stream_len(&vol.pool, &vol.keys).await, len_before);

    // A page smaller than its first batch fails with EventTooLarge.
    let tiny = adapter
        .read_event_page(&page_request(0, total, 64, 16), &ctx())
        .await;
    assert!(
        matches!(tiny, Err(SharedMetadataError::EventTooLarge { .. })),
        "a page cap below the first batch must be EventTooLarge"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn large_backlog_replays_in_bounded_pages_and_rejects_oversized_batches() {
    let Some(server) = DisposableRedisServer::start(
        "large_backlog_replays_in_bounded_pages_and_rejects_oversized_batches",
    ) else {
        return;
    };
    run_live(server.url(), backlog).await;
}

// ---------------------------------------------------------------------------
// Test 4: publication fencing, trash authority, ACL, reachability, settings
// ---------------------------------------------------------------------------

fn retained_entry(state: RetainedEntryState, revision: u64) -> RetainedEntry {
    RetainedEntry {
        version: 1,
        revision,
        receipt: RECEIPT,
        inode: RETAINED_INODE,
        original_parent: 1,
        original_name: b"doc.txt".to_vec(),
        deleted_at_unix_secs: 1_700_000_000,
        state,
    }
}

/// Admission or transition of a retained receipt as one `SetXattr` event.
fn retained_xattr(entry: &RetainedEntry) -> EncodedEvent {
    enc(MetaEvent::SetXattr {
        ino: entry.receipt,
        name: RETAINED_XATTR.to_vec(),
        value: serde_json::to_vec(entry).expect("retained entry serializes"),
        flags: 1,
    })
}

fn object_id(namespace: u64, counter: u64) -> u64 {
    (namespace << 39) | counter
}

fn published_slice(object: u64) -> SliceRecord {
    SliceRecord {
        slice_id: SliceId(object),
        order: SliceOrder(1),
        range: SliceRange { start: 0, end: 4 },
        payload: Some(PayloadRef::new_full(object, 4)),
        payload_state: PayloadRefState::Published,
    }
}

fn base_slices(ino: u64, objects: &[u64]) -> EncodedEvent {
    enc(MetaEvent::PublishRegularFileBaseSlices {
        ino,
        chunk_slices: vec![(
            ChunkId(1),
            objects
                .iter()
                .map(|&object| published_slice(object))
                .collect(),
        )],
    })
}

async fn fencing_refusals(vol: &LiveVolume, adapter: &RedisEventLogAdapter, session: &Session) {
    let client = "cocommit-client";
    let event = || vec![remove_attr(ino_for(7, 0, 0))];

    let mut wrong_format = session.fence();
    wrong_format.expected_format_version = 8;
    assert_refused_without_writes(
        vol,
        adapter,
        &request(client, wrong_format, vec![batch(event())]),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::FormatMismatch {
            expected: 8,
            found: SHARED_VOLUME_FORMAT.current,
        }),
        "wrong expected_format_version",
    )
    .await;

    let mut stale_epoch = session.fence();
    stale_epoch.policy_epoch = 5;
    assert_refused_without_writes(
        vol,
        adapter,
        &request(client, stale_epoch, vec![batch(event())]),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::PolicyEpochStale {
            expected: 5,
            found: 0,
        }),
        "stale policy_epoch",
    )
    .await;

    let mut wrong_token = session.fence();
    wrong_token.session_fencing_token = session.token + 1_000;
    assert_refused_without_writes(
        vol,
        adapter,
        &request(client, wrong_token, vec![batch(event())]),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::SessionFenceLost),
        "wrong fencing token",
    )
    .await;
}

async fn closed_session_refusal(vol: &LiveVolume, adapter: &RedisEventLogAdapter) {
    let closed = vol.register("closed-owner").await;
    close_session(
        vol.pool.as_ref(),
        &vol.keys,
        closed.id,
        &closed.owner,
        &ctx(),
    )
    .await
    .expect("session closes");
    assert_refused_without_writes(
        vol,
        adapter,
        &request(
            "cocommit-client",
            closed.fence(),
            vec![batch(vec![remove_attr(ino_for(8, 0, 0))])],
        ),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::SessionFenceLost),
        "closed session",
    )
    .await;
}

async fn trash_authority(vol: &LiveVolume, adapter: &RedisEventLogAdapter, session: &Session) {
    let client = "cocommit-client";
    let admitted = retained_entry(RetainedEntryState::Retained, 0);
    let mut admission = request(
        client,
        session.fence(),
        vec![batch(vec![retained_xattr(&admitted)])],
    );
    admission.retained_publication_digest = Some(RETAINED_DIGEST);
    let first = publish(adapter, &admission).await;
    assert!(!first.deduplicated, "first admission is a fresh write");

    let listed = adapter
        .list_retained_authority(VOLUME_ID, &ctx())
        .await
        .expect("retained list reads");
    assert_eq!(listed, vec![admitted.clone()], "exact admitted receipt");
    let receipts = adapter
        .read_retained_authority_receipts(VOLUME_ID, &[RECEIPT], &ctx())
        .await
        .expect("receipt read succeeds");
    assert_eq!(receipts, vec![admitted.clone()], "exact receipt by id");

    // Digest-dedup slot-sequence behavior is checked by its own test below.
    let mut remove_receipt = request(
        client,
        session.fence(),
        vec![batch(vec![enc(MetaEvent::RemoveXattr {
            ino: RECEIPT,
            name: RETAINED_XATTR.to_vec(),
        })])],
    );
    remove_receipt.retained_publication_digest = None;
    assert_refused_without_writes(
        vol,
        adapter,
        &remove_receipt,
        SharedMetadataError::PublicationFenced(PublicationFenceReason::RetainedAuthorityRejected {
            reason: RetainedAuthorityRejection::ReceiptRemoval { ino: RECEIPT },
        }),
        "RemoveXattr of the retained receipt",
    )
    .await;

    assert_refused_without_writes(
        vol,
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![remove_attr(RECEIPT)])],
        ),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::RetainedAuthorityRejected {
            reason: RetainedAuthorityRejection::ReceiptRemoval { ino: RECEIPT },
        }),
        "RemoveAttr of the retained receipt inode",
    )
    .await;

    // Unsplit child-purge group: admitting a receipt and removing its trashed
    // child inode in the same batch must commit atomically (PG parity: only
    // removing the receipt inode itself is rejected).
    let child_receipt: Ino = RECEIPT + 100;
    let child_inode: Ino = RETAINED_INODE + 100;
    let child_entry = RetainedEntry {
        version: 1,
        revision: 0,
        receipt: child_receipt,
        inode: child_inode,
        original_parent: 1,
        original_name: b"purged-child.bin".to_vec(),
        deleted_at_unix_secs: 1_700_000_000,
        state: RetainedEntryState::Retained,
    };
    let child_purge_batch = batch(vec![
        retained_xattr(&child_entry),
        remove_attr(child_inode),
        enc(MetaEvent::RemoveEntry {
            parent: 1,
            name: b"purged-child.bin".to_vec(),
        }),
    ]);
    let child_resp = publish(
        adapter,
        &request(client, session.fence(), vec![child_purge_batch]),
    )
    .await;
    assert!(!child_resp.deduplicated);
    assert_eq!(
        adapter
            .read_retained_authority_receipts(VOLUME_ID, &[child_receipt], &ctx())
            .await
            .expect("child receipt read succeeds"),
        vec![child_entry.clone()],
    );

    let stale = retained_entry(
        RetainedEntryState::PurgeRequested {
            reason: RetainedPurgeReason::Expired {
                settings_revision: 999,
            },
        },
        1,
    );
    assert_refused_without_writes(
        vol,
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![retained_xattr(&stale)])],
        ),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::RetainedAuthorityRejected {
            reason: RetainedAuthorityRejection::StaleExpiry { receipt: RECEIPT },
        }),
        "expiry judged under superseded settings",
    )
    .await;

    // Settling Retained(rev 0) to Restored(rev 1) is the one legal transition.
    let restored = retained_entry(
        RetainedEntryState::Restored {
            parent: 1,
            name: b"restored.txt".to_vec(),
        },
        1,
    );
    let settle = publish(
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![retained_xattr(&restored)])],
        ),
    )
    .await;
    assert!(!settle.deduplicated, "settlement is a fresh write");
    let after_settle = adapter
        .list_retained_authority(VOLUME_ID, &ctx())
        .await
        .expect("retained list reads");
    assert_eq!(
        after_settle,
        vec![restored, child_entry],
        "settled receipt state"
    );

    let conflicting = retained_entry(
        RetainedEntryState::PurgeRequested {
            reason: RetainedPurgeReason::User,
        },
        1,
    );
    assert_refused_without_writes(
        vol,
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![retained_xattr(&conflicting)])],
        ),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::RetainedAuthorityRejected {
            reason: RetainedAuthorityRejection::ConflictingTransition {
                ino: RETAINED_INODE,
            },
        }),
        "second conflicting transition",
    )
    .await;
}

async fn acl_projection(vol: &LiveVolume, adapter: &RedisEventLogAdapter, session: &Session) {
    let client = "cocommit-client";
    let field = "200:bob";
    publish(
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![enc(MetaEvent::SetAclRule {
                ino: 200,
                principal: "bob".to_owned(),
                access_level: AccessLevel::ReadWrite,
            })])],
        ),
    )
    .await;
    let upserted = hget(&vol.pool, &vol.keys.acl, field)
        .await
        .expect("ACL upsert is stored");
    let (level, stamped) = upserted
        .split_once(':')
        .expect("ACL value is level:timestamp");
    assert_eq!(level, "2", "ReadWrite access level");
    assert!(
        stamped.parse::<u64>().is_ok_and(|value| value > 0),
        "ACL timestamp is a positive integer"
    );

    publish(
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![enc(MetaEvent::RemoveAclRule {
                ino: 200,
                principal: "bob".to_owned(),
            })])],
        ),
    )
    .await;
    assert!(
        !hexists(&vol.pool, &vol.keys.acl, field).await,
        "ACL rule is gone after removal"
    );
}

async fn reachability_and_gc(vol: &LiveVolume, adapter: &RedisEventLogAdapter, session: &Session) {
    let client = "cocommit-client";
    let pool = vol.pool.as_ref();
    let keys = &vol.keys;
    let oid = object_id(5, 1);

    hset(
        pool,
        &keys.gc_uploads,
        &[(
            &oid.to_string(),
            r#"{"state":"uploaded","updated_at_ms":1}"#,
        )],
    )
    .await;
    let first = publish(
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![base_slices(10, &[oid])])],
        ),
    )
    .await;
    let v1 = first.last_batch_version;
    assert_eq!(
        hget(pool, &keys.snap_iref, &format!("10:{oid}"))
            .await
            .as_deref(),
        Some("1"),
        "snap:iref holds the inode-object edge"
    );
    assert_eq!(
        hget(pool, &keys.snap_refcnt, &oid.to_string())
            .await
            .as_deref(),
        Some("1"),
        "snap:refcnt is 1"
    );
    assert_eq!(
        hget(pool, &keys.snap_reach_open, &oid.to_string()).await,
        Some(v1.to_string()),
        "snap:reach:open holds the opening batch"
    );
    let uploaded = hget(pool, &keys.gc_uploads, &oid.to_string())
        .await
        .expect("upload record exists");
    let doc: serde_json::Value = serde_json::from_str(&uploaded).expect("upload record is JSON");
    assert_eq!(doc["state"], "published", "upload record is published");

    let removed = publish(
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![enc(MetaEvent::RemoveRegularFileGraph {
                ino: 10,
            })])],
        ),
    )
    .await;
    let v2 = removed.last_batch_version;
    assert!(
        !hexists(pool, &keys.snap_refcnt, &oid.to_string()).await,
        "snap:refcnt is deleted at zero"
    );
    assert!(
        !hexists(pool, &keys.snap_reach_open, &oid.to_string()).await,
        "snap:reach:open is deleted at zero"
    );
    let hist = hget_bytes(pool, &keys.snap_reach_hist, &oid.to_string())
        .await
        .expect("snap:reach:hist records the closed interval");
    assert_eq!(hist.len(), 16, "history is two little-endian u64 values");
    let start = u64::from_le_bytes(hist[0..8].try_into().expect("8 bytes"));
    let end = u64::from_le_bytes(hist[8..16].try_into().expect("8 bytes"));
    assert_eq!((start, end), (v1 as u64, v2 as u64), "exact (start, end)");
    let mut zscore = redis::cmd("ZSCORE");
    zscore.arg(&keys.gc_cand).arg(oid.to_string());
    let candidate: Option<f64> = query(pool, &zscore).await;
    assert!(
        candidate.is_some(),
        "unreferenced published object is a GC candidate"
    );

    let reopened = publish(
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![base_slices(11, &[oid])])],
        ),
    )
    .await;
    let v3 = reopened.last_batch_version;
    let mut zscore = redis::cmd("ZSCORE");
    zscore.arg(&keys.gc_cand).arg(oid.to_string());
    let candidate: Option<f64> = query(pool, &zscore).await;
    assert!(candidate.is_none(), "re-reference removes the GC candidate");
    assert_eq!(
        hget(pool, &keys.snap_reach_open, &oid.to_string()).await,
        Some(v3.to_string()),
        "reopened interval starts at the new batch"
    );
    let hist_after = hget_bytes(pool, &keys.snap_reach_hist, &oid.to_string())
        .await
        .expect("history survives reopen");
    assert_eq!(hist_after, hist, "history is unchanged by reopen");

    // A delete-pending object is fenced for every new reference.
    let fenced = object_id(5, 2);
    hset(
        pool,
        &keys.gc_uploads,
        &[(&fenced.to_string(), r#"{"state":"delete_pending"}"#)],
    )
    .await;
    assert_refused_without_writes(
        vol,
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![base_slices(12, &[fenced])])],
        ),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::PayloadObjectFenced),
        "delete_pending object",
    )
    .await;

    // Watermarks only move forward.
    let watermark = |acked_through: u64| PayloadUploadWatermark {
        namespace: 5,
        acked_through,
    };
    let advanced = adapter
        .advance_payload_upload_watermark(VOLUME_ID, watermark(100), &ctx())
        .await
        .expect("watermark advances");
    assert_eq!(advanced, 100, "watermark after advance");
    let regressed = adapter
        .advance_payload_upload_watermark(VOLUME_ID, watermark(50), &ctx())
        .await
        .expect("watermark call succeeds");
    assert_eq!(regressed, 100, "watermark must not regress");

    // An untracked counter below the watermark, with no live reachability, is fenced.
    assert_refused_without_writes(
        vol,
        adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![base_slices(13, &[object_id(5, 42)])])],
        ),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::PayloadObjectFenced),
        "untracked object below the watermark",
    )
    .await;
}

fn settings(revision: u64) -> VolumeSettings {
    VolumeSettings {
        revision,
        ..VolumeSettings::default()
    }
}

fn cas_request(
    expected: u64,
    next: VolumeSettings,
    fence: PublicationFence,
) -> VolumeSettingsCasRequest {
    VolumeSettingsCasRequest {
        volume_id: VOLUME_ID,
        expected_revision: expected,
        next_settings: next,
        client_id: "cocommit-client".to_owned(),
        client_timestamp_ms: TIMESTAMP_MS,
        fence,
    }
}

async fn settings_scenario(vol: &LiveVolume, adapter: &RedisEventLogAdapter, session: &Session) {
    let fence = session.fence();
    let mut quota = settings(2);
    quota.logical_quota_bytes = Some(8_192);
    let mut compressed = settings(3);
    compressed.logical_quota_bytes = Some(8_192);
    compressed.compression = CompressionPolicy::zstd_default();

    for (expected, next) in [(0, settings(1)), (1, quota), (2, compressed)] {
        let outcome = adapter
            .compare_and_set_volume_settings(&cas_request(expected, next, fence.clone()), &ctx())
            .await
            .expect("settings CAS succeeds");
        assert!(
            matches!(outcome, VolumeSettingsCasOutcome::Applied { .. }),
            "CAS at revision {expected} must apply"
        );
    }
    let head_before_stale = head(adapter).await;
    let stale = adapter
        .compare_and_set_volume_settings(&cas_request(1, settings(2), fence.clone()), &ctx())
        .await
        .expect("stale CAS returns an outcome");
    let VolumeSettingsCasOutcome::RevisionConflict { current } = stale else {
        panic!("a stale expected revision must be a RevisionConflict");
    };
    assert_eq!(current.revision, 3, "conflict reports the current revision");
    assert_eq!(
        head(adapter).await,
        head_before_stale,
        "conflict wrote nothing"
    );

    let stored = adapter
        .read_volume_settings(VOLUME_ID, &ctx())
        .await
        .expect("settings read");
    assert_eq!(stored.revision, 3);
    assert_eq!(stored.logical_quota_bytes, Some(8_192));
    assert_eq!(stored.compression, CompressionPolicy::zstd_default());

    // S3-only update: no head bump, format info changes, UUID mismatch refused.
    let s3_only = |patch: SharedS3SettingsPatch, uuid: &str| SharedS3SettingsUpdateRequest {
        volume_id: VOLUME_ID,
        expected_uuid: uuid.to_owned(),
        patch,
        expected_s3_target: None,
        client_id: "cocommit-client".to_owned(),
        client_timestamp_ms: TIMESTAMP_MS,
        fence: fence.clone(),
    };
    let rotated = "https://s3-rotated.example.invalid".to_owned();
    let patch = SharedS3SettingsPatch {
        endpoint: Some(rotated.clone()),
        bucket: None,
        access_key: None,
        secret_key: Some(format!("rotated-{}", Uuid::new_v4().simple())),
        region: None,
        trash_days: None,
    };
    let head_before_s3 = head(adapter).await;
    let updated = adapter
        .update_shared_s3_settings(&s3_only(patch, &vol.uuid), &ctx())
        .await
        .expect("S3-only update succeeds");
    assert_eq!(updated.endpoint, rotated, "updated endpoint");
    assert_eq!(
        head(adapter).await,
        head_before_s3,
        "S3-only update has no head bump"
    );
    let mut get = redis::cmd("GET");
    get.arg(&vol.keys.format_info);
    let stored_format: Option<Vec<u8>> = query(&vol.pool, &get).await;
    let stored_format: serde_json::Value =
        serde_json::from_slice(&stored_format.expect("format info is stored"))
            .expect("format info is JSON");
    assert_eq!(
        stored_format["endpoint"].as_str(),
        Some(rotated.as_str()),
        "format info stores the rotated endpoint"
    );

    let mismatched = SharedS3SettingsPatch {
        endpoint: Some("https://s3-mismatch.example.invalid".to_owned()),
        bucket: None,
        access_key: None,
        secret_key: None,
        region: None,
        trash_days: None,
    };
    let refused = adapter
        .update_shared_s3_settings(&s3_only(mismatched, "not-the-volume-uuid"), &ctx())
        .await;
    assert!(refused.is_err(), "a UUID mismatch must be refused");
    assert_eq!(
        head(adapter).await,
        head_before_s3,
        "refused update wrote nothing"
    );

    // Trash days emits a SetVolumeSettings event in the same commit.
    let trash = SharedS3SettingsPatch {
        endpoint: None,
        bucket: None,
        access_key: None,
        secret_key: None,
        region: None,
        trash_days: Some(14),
    };
    adapter
        .update_shared_s3_settings(&s3_only(trash, &vol.uuid), &ctx())
        .await
        .expect("trash-days update succeeds");
    assert_eq!(
        head(adapter).await,
        head_before_s3 + 1,
        "trash-days bumps head once"
    );
    let settled = adapter
        .read_volume_settings(VOLUME_ID, &ctx())
        .await
        .expect("settings read");
    assert_eq!(settled.revision, 4, "trash-days advances the revision");
    assert_eq!(settled.trash.days(), 14, "trash days applied");
}

/// Red regression. A settings index entry stores its entry bytes plus one array header
/// (`settings_plan` adds `1 + digits(1) + 2`). Publish batches store entry bytes only,
/// so replay recomputes a different size and fails with `Integrity`.
async fn settings_replay_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("settings-replay-owner").await;
    let (adapter, _) = vol.bound_adapter().await;
    let outcome = adapter
        .compare_and_set_volume_settings(&cas_request(0, settings(1), session.fence()), &ctx())
        .await
        .expect("settings CAS succeeds");
    assert!(
        matches!(outcome, VolumeSettingsCasOutcome::Applied { .. }),
        "CAS applies"
    );
    let pages = replay_pages(&adapter, head(&adapter).await, 64, FULL_PAGE_BYTES).await;
    let rows = replayed_rows(&pages);
    assert_eq!(rows.len(), 1, "one settings event replays");
    persisted_event_revision(&rows[0].event_type, &rows[0].event_payload)
        .expect("settings event decodes");
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn settings_event_replay_matches_index_wire_size() {
    let Some(server) =
        DisposableRedisServer::start("settings_event_replay_matches_index_wire_size")
    else {
        return;
    };
    run_live(server.url(), settings_replay_scenario).await;
}

/// Red regression. A digest-deduplicated publish returns `dup_reply` from
/// `publish_validate` before the `client:ack` update, so the server keeps the slot at
/// its previous sequence. The adapter still advances `next_slot_seq` on that success,
/// so the next fresh publish on the slot is refused with `CasConflict`.
async fn digest_dedup_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("dedup-owner").await;
    let (adapter, _) = vol.bound_adapter().await;
    let client = "dedup-client";
    let admitted = retained_entry(RetainedEntryState::Retained, 0);
    let mut admission = request(
        client,
        session.fence(),
        vec![batch(vec![retained_xattr(&admitted)])],
    );
    admission.retained_publication_digest = Some(RETAINED_DIGEST);
    publish(&adapter, &admission).await;

    let duplicate = publish(&adapter, &admission).await;
    assert!(duplicate.deduplicated, "same digest must deduplicate");
    assert_eq!(
        head(&adapter).await,
        1,
        "deduplicated publish wrote nothing"
    );

    let fresh = publish(
        &adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![remove_attr(ino_for(20, 0, 0))])],
        ),
    )
    .await;
    assert!(!fresh.deduplicated, "fresh publish is a real write");
    assert_eq!(fresh.last_batch_version, 2, "fresh publish takes version 2");
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn digest_dedup_keeps_slot_sequence_in_sync() {
    let Some(server) = DisposableRedisServer::start("digest_dedup_keeps_slot_sequence_in_sync")
    else {
        return;
    };
    run_live(server.url(), digest_dedup_scenario).await;
}

// ---------------------------------------------------------------------------
// Upload ledger: begin/confirm, reconcile and deletion fences.
// The ledger port is synchronous, so these run on the multi-thread runtime.
// ---------------------------------------------------------------------------

/// Runs one synchronous ledger port call without starving the Redis driver.
fn blocking<T>(call: impl FnOnce() -> T) -> T {
    tokio::task::block_in_place(call)
}

fn upload_entry(object: u64, fragment_index: u32) -> UploadedFragmentLedgerEntry {
    UploadedFragmentLedgerEntry {
        volume_id: VOLUME_ID,
        object_id: object,
        fragment_index,
        object_key: format!("volume/{object}/{fragment_index}"),
        expected_byte_length: 4,
        expected_sha256: [7; 32],
    }
}

async fn upload_state(pool: &RedisPool, keys: &VolumeKeys, object: u64) -> Option<String> {
    let raw = hget(pool, &keys.gc_uploads, &object.to_string()).await?;
    let doc: serde_json::Value = serde_json::from_str(&raw).expect("upload record is JSON");
    doc["state"].as_str().map(str::to_owned)
}

async fn lease_indexed(pool: &RedisPool, keys: &VolumeKeys, object: u64) -> bool {
    let mut zscore = redis::cmd("ZSCORE");
    zscore
        .arg(&keys.gc_uploads_lease_exp)
        .arg(object.to_string());
    let score: Option<f64> = query(pool, &zscore).await;
    score.is_some()
}

async fn upload_ledger_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("upload-ledger-owner").await;
    let (adapter, _) = vol.bound_adapter().await;
    let pool = vol.pool.as_ref();
    let keys = &vol.keys;
    let client = "upload-ledger-client";
    let ledger = adapter.upload_ledger(VOLUME_ID);

    // Fragment indices must be exactly 0..count-1: a gap or an out-of-range index is
    // refused by the script before staging, so no upload record appears.
    let gapped = object_id(9, 9);
    let gapped_batch = [upload_entry(gapped, 0), upload_entry(gapped, 2)];
    assert!(
        blocking(|| ledger.begin_fragment_uploads(&gapped_batch)).is_err(),
        "a gapped fragment index set is refused"
    );
    assert!(
        blocking(|| ledger.begin_fragment_upload(&upload_entry(gapped, 1))).is_err(),
        "a single fragment at index 1 (count 1) is out of range"
    );
    assert!(
        upload_state(pool, keys, gapped).await.is_none(),
        "a refused fragment batch writes no upload record"
    );

    // Begin records the attempt; a single-fragment confirm completes the object.
    let confirmed = object_id(9, 1);
    let entry = upload_entry(confirmed, 0);
    blocking(|| ledger.begin_fragment_upload(&entry)).expect("begin records the attempt");
    assert_eq!(
        upload_state(pool, keys, confirmed).await.as_deref(),
        Some("uploading"),
        "begin records uploading"
    );
    blocking(|| ledger.confirm_fragment_uploaded(&entry)).expect("confirm records the PUT");
    assert_eq!(
        upload_state(pool, keys, confirmed).await.as_deref(),
        Some("uploaded"),
        "confirm completes the object"
    );

    // A client killed after the PUT was confirmed replays its dirty
    // payload on restart and begins the same fragment again. PostgreSQL keeps
    // the object row (`ON CONFLICT DO NOTHING`); Redis must accept the
    // identical replay as a no-op instead of refusing it forever.
    blocking(|| ledger.begin_fragment_upload(&entry))
        .expect("an identical begin replay of an uploaded object is accepted");
    blocking(|| ledger.begin_fragment_uploads(std::slice::from_ref(&entry)))
        .expect("an identical batch begin replay of an uploaded object is accepted");
    assert_eq!(
        upload_state(pool, keys, confirmed).await.as_deref(),
        Some("uploaded"),
        "a begin replay leaves the uploaded object uploaded"
    );
    blocking(|| ledger.confirm_fragment_uploaded(&entry))
        .expect("a confirm replay of an uploaded object is a no-op");
    let changed = UploadedFragmentLedgerEntry {
        expected_sha256: [8; 32],
        ..entry.clone()
    };
    assert!(
        blocking(|| ledger.begin_fragment_upload(&changed)).is_err(),
        "a begin with a different proof for an uploaded object is refused"
    );
    assert!(
        blocking(|| ledger.begin_fragment_uploads(&[entry.clone(), upload_entry(confirmed, 1)]))
            .is_err(),
        "a begin that adds a fragment to an uploaded object is refused"
    );
    assert_eq!(
        upload_state(pool, keys, confirmed).await.as_deref(),
        Some("uploaded"),
        "refused begins leave the uploaded object unchanged"
    );

    // Reconcile: an uploading object is claimed once, under a live lease.
    let pending = object_id(9, 2);
    let pending_entry = upload_entry(pending, 0);
    blocking(|| ledger.begin_fragment_upload(&pending_entry)).expect("begin");
    let claims = blocking(|| ledger.claim_uploaded_fragment_reconciliation("reconciler-a"))
        .expect("reconcile claim");
    assert_eq!(claims.len(), 1, "the one uploading object is claimed");
    let claim = claims[0].clone();
    assert_eq!(
        claim.entry, pending_entry,
        "claim carries the immutable proof"
    );
    assert!(claim.fencing_token > 0, "claim carries a positive fence");
    let contended = blocking(|| ledger.claim_uploaded_fragment_reconciliation("reconciler-b"))
        .expect("second reconcile claim");
    assert!(
        contended.is_empty(),
        "a live lease excludes a second reconciler"
    );

    // A stale fence does not settle the claim.
    let stale = UploadedFragmentReconciliationClaim {
        fencing_token: claim.fencing_token - 1,
        ..claim.clone()
    };
    blocking(|| {
        ledger.finish_uploaded_fragment_reconciliation(
            "reconciler-a",
            &stale,
            UploadedFragmentReconciliationOutcome::RemoteConfirmed,
        )
    })
    .expect("stale settlement is a no-op");
    assert_eq!(
        upload_state(pool, keys, pending).await.as_deref(),
        Some("uploading"),
        "stale settlement leaves the object uploading"
    );

    // A retryable settlement releases the lease and waits before the next claim.
    blocking(|| {
        ledger.finish_uploaded_fragment_reconciliation(
            "reconciler-a",
            &claim,
            UploadedFragmentReconciliationOutcome::Retryable,
        )
    })
    .expect("retryable settlement");
    assert_eq!(
        upload_state(pool, keys, pending).await.as_deref(),
        Some("uploading"),
        "retryable settlement keeps the object uploading"
    );
    let not_due = blocking(|| ledger.claim_uploaded_fragment_reconciliation("reconciler-c"))
        .expect("claim before retry is due");
    assert!(
        not_due.is_empty(),
        "a retried object is not claimable before its retry is due"
    );

    // A remote-confirmed settlement leaves the object out of the reconcile set.
    let remote = object_id(9, 3);
    let remote_entry = upload_entry(remote, 0);
    blocking(|| ledger.begin_fragment_upload(&remote_entry)).expect("begin");
    let remote_claims = blocking(|| ledger.claim_uploaded_fragment_reconciliation("reconciler-a"))
        .expect("claim remote object");
    assert_eq!(
        remote_claims.len(),
        1,
        "only the new uploading object is claimed"
    );
    blocking(|| {
        ledger.finish_uploaded_fragment_reconciliation(
            "reconciler-a",
            &remote_claims[0],
            UploadedFragmentReconciliationOutcome::RemoteConfirmed,
        )
    })
    .expect("remote-confirmed settlement");
    assert_ne!(
        upload_state(pool, keys, remote).await.as_deref(),
        Some("uploading"),
        "remote-confirmed settlement leaves uploading"
    );

    // Deletion: a referenced object is protected.
    let live = object_id(9, 4);
    hset(
        pool,
        &keys.gc_uploads,
        &[(
            &live.to_string(),
            r#"{"state":"uploaded","updated_at_ms":1}"#,
        )],
    )
    .await;
    let first = publish(
        &adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![base_slices(20, &[live])])],
        ),
    )
    .await;
    let v1 = first.last_batch_version;
    // Deletion claims are fenced by the live janitor lease.
    let janitor = acquire_janitor(&adapter, "upload-ledger-janitor", JANITOR_TTL)
        .await
        .expect("janitor lease");
    let claim_deletion = |object: u64, owner: &str| {
        blocking(|| ledger.claim_uploaded_object_deletion_under(&janitor, object, owner))
            .expect("deletion claim")
    };
    assert_eq!(
        claim_deletion(live, "gc-1"),
        UploadedObjectDeletionClaim::Protected,
        "a referenced object is protected"
    );

    let removed = publish(
        &adapter,
        &request(
            client,
            session.fence(),
            vec![batch(vec![enc(MetaEvent::RemoveRegularFileGraph {
                ino: 20,
            })])],
        ),
    )
    .await;
    let _v2 = removed.last_batch_version;

    // A stale or foreign janitor lease is refused before any record changes.
    let state_before = upload_state(pool, keys, live).await;
    for stale in [
        LeaseToken {
            fencing_token: janitor.fencing_token + 1,
            ..janitor.clone()
        },
        LeaseToken {
            owner: "foreign-janitor".to_owned(),
            ..janitor.clone()
        },
    ] {
        let error = blocking(|| ledger.claim_uploaded_object_deletion_under(&stale, live, "gc-0"))
            .expect_err("a stale janitor lease is refused");
        assert!(error.is_janitor_lease_lost(), "unexpected: {error}");
    }
    assert_eq!(
        upload_state(pool, keys, live).await,
        state_before,
        "a refused claim writes no record"
    );
    assert!(!lease_indexed(pool, keys, live).await);

    // A snapshot cut inside the closed interval pins the object.
    zset_add(pool, &keys.snap_cuts, v1, "pin-1").await;
    assert_eq!(
        claim_deletion(live, "gc-1"),
        UploadedObjectDeletionClaim::Protected,
        "a snapshot pin protects the closed interval"
    );
    zset_remove(pool, &keys.snap_cuts, "pin-1").await;

    let token = match claim_deletion(live, "gc-1") {
        UploadedObjectDeletionClaim::Claimed { fencing_token } => fencing_token,
        other => panic!("unpinned unreferenced object is claimable, got {other:?}"),
    };
    assert!(
        lease_indexed(pool, keys, live).await,
        "the live deletion lease is indexed"
    );
    assert_eq!(
        claim_deletion(live, "gc-2"),
        UploadedObjectDeletionClaim::Protected,
        "a live deletion lease excludes a second claimant"
    );

    // A stale deletion fence is a no-op.
    blocking(|| {
        ledger.finish_uploaded_object_deletion(
            live,
            "gc-1",
            token - 1,
            UploadedObjectDeletionOutcome::Retryable,
        )
    })
    .expect("stale deletion settlement is a no-op");
    assert!(
        lease_indexed(pool, keys, live).await,
        "stale settlement keeps the deletion lease"
    );

    // A retryable deletion keeps the object claimable and releases the lease.
    blocking(|| {
        ledger.finish_uploaded_object_deletion(
            live,
            "gc-1",
            token,
            UploadedObjectDeletionOutcome::Retryable,
        )
    })
    .expect("retryable deletion settlement");
    assert!(
        !lease_indexed(pool, keys, live).await,
        "retryable settlement releases the deletion lease"
    );
    assert_eq!(
        upload_state(pool, keys, live).await.as_deref(),
        Some("delete_pending"),
        "retryable deletion stays delete_pending"
    );
    let reclaimed = match claim_deletion(live, "gc-3") {
        UploadedObjectDeletionClaim::Claimed { fencing_token } => fencing_token,
        other => panic!("retryable object is claimable again, got {other:?}"),
    };
    assert!(reclaimed > token, "the deletion fence advances");
    blocking(|| {
        ledger.finish_uploaded_object_deletion(
            live,
            "gc-3",
            reclaimed,
            UploadedObjectDeletionOutcome::Deleted,
        )
    })
    .expect("deleted settlement");
    assert_eq!(
        upload_state(pool, keys, live).await.as_deref(),
        Some("deleted"),
        "a successful deletion is terminal"
    );
    assert!(
        blocking(|| ledger.begin_fragment_upload(&upload_entry(live, 0))).is_err(),
        "a deleted object cannot restart an upload"
    );

    // The payload watermark fences uploads below the acknowledged counter.
    let advanced = adapter
        .advance_payload_upload_watermark(
            VOLUME_ID,
            PayloadUploadWatermark {
                namespace: 9,
                acked_through: 100,
            },
            &ctx(),
        )
        .await
        .expect("watermark advances");
    assert_eq!(advanced, 100, "watermark after advance");
    assert!(
        blocking(|| ledger.begin_fragment_upload(&upload_entry(object_id(9, 5), 0))).is_err(),
        "an upload below the watermark is fenced"
    );
    blocking(|| ledger.begin_fragment_upload(&upload_entry(object_id(9, 150), 0)))
        .expect("an upload at or above the watermark begins");
    // An exact replay of an uploaded object below the watermark
    // writes nothing, so the fence does not refuse it.
    assert_eq!(
        upload_state(pool, keys, confirmed).await.as_deref(),
        Some("uploaded"),
        "the confirmed object is still uploaded below the watermark"
    );
    blocking(|| ledger.begin_fragment_upload(&entry))
        .expect("an exact replay below the watermark is a no-op");
    assert_eq!(
        upload_state(pool, keys, confirmed).await.as_deref(),
        Some("uploaded"),
        "the replay below the watermark leaves the object uploaded"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn upload_ledger_begin_reconcile_and_deletion_fences_on_live_redis() {
    let Some(server) = DisposableRedisServer::start(
        "upload_ledger_begin_reconcile_and_deletion_fences_on_live_redis",
    ) else {
        return;
    };
    run_live(server.url(), upload_ledger_scenario).await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn publication_fences_legacy_janitor_retries() {
    let Some(server) = DisposableRedisServer::start("publication_fences_legacy_janitor_retries")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        vol.create_volume(&VolumeSettings::default()).await;
        let session = vol.register("retry-owner").await;
        let (adapter, slot) = vol.bound_adapter().await;
        let oid = object_id(5, 1);
        let field = oid.to_string();
        let mut req = request(
            "retry-client",
            session.fence(),
            vec![
                batch(vec![base_slices(9, &[object_id(5, 2)])]),
                batch(vec![base_slices(10, &[oid])]),
            ],
        );
        let pool = vol.pool.as_ref();
        let uploads = &vol.keys.gc_uploads;
        for message in [
            "remote deletion retry required",
            "cli janitor remote deletion retry required",
        ] {
            let doc = serde_json::json!({"state": "retry_wait", "last_error": message}).to_string();
            hset(pool, uploads, &[(&field, &doc)]).await;
            assert_refused_without_writes(
                &vol,
                &adapter,
                &req,
                SharedMetadataError::PublicationFenced(PublicationFenceReason::PayloadObjectFenced),
                message,
            )
            .await;
            assert_eq!(hget(pool, uploads, &field).await, Some(doc));
            assert!(!hexists(pool, &vol.keys.snap_refcnt, &field).await);
        }

        hset(
            pool,
            uploads,
            &[(
                &field,
                r#"{"state":"retry_wait","last_error":"remote proof retry required"}"#,
            )],
        )
        .await;
        req.retained_publication_digest = Some(RETAINED_DIGEST);
        publish(&adapter, &req).await;
        let raw = hget(pool, uploads, &field).await.expect("upload record");
        let doc: serde_json::Value = serde_json::from_str(&raw).expect("upload JSON");
        assert_eq!(doc["state"], "published");

        // A later ledger change must not mask a committed slot or receipt.
        let legacy =
            r#"{"state":"retry_wait","last_error":"cli janitor remote deletion retry required"}"#;
        hset(pool, uploads, &[(&field, legacy)]).await;
        let replay = adapter
            .publish_event_batch_with_slot(
                &req,
                RedisBatchIdentity {
                    client_slot: slot,
                    slot_seq: 1,
                },
                &ctx(),
            )
            .await
            .expect("replay acknowledged slot");
        assert!(replay.response.deduplicated);
        assert!(publish(&adapter, &req).await.deduplicated);
        assert_eq!(head(&adapter).await, 2);
        assert_eq!(hget(pool, uploads, &field).await.as_deref(), Some(legacy));
    })
    .await;
}

async fn cocommit(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("cocommit-owner").await;
    let (adapter, _) = vol.bound_adapter().await;
    fencing_refusals(&vol, &adapter, &session).await;
    trash_authority(&vol, &adapter, &session).await;
    acl_projection(&vol, &adapter, &session).await;
    reachability_and_gc(&vol, &adapter, &session).await;
    settings_scenario(&vol, &adapter, &session).await;
    closed_session_refusal(&vol, &adapter).await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn cocommit_fencing_trash_acl_reachability_gc_and_settings() {
    let Some(server) =
        DisposableRedisServer::start("cocommit_fencing_trash_acl_reachability_gc_and_settings")
    else {
        return;
    };
    run_live(server.url(), cocommit).await;
}

// ---------------------------------------------------------------------------
// Test 5: prune floor and replay gaps
// ---------------------------------------------------------------------------

async fn prune_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("prune-owner").await;
    let (adapter, _) = vol.bound_adapter().await;
    for index in 0..10 {
        publish(
            &adapter,
            &request(
                &client_name(0),
                session.fence(),
                vec![batch(vec![remove_attr(ino_for(0, index, 0))])],
            ),
        )
        .await;
    }
    let pool = vol.pool.as_ref();
    hset(
        pool,
        &vol.keys.meta,
        &[
            ("checkpoint_version", "6"),
            ("checkpoint_publication_state", "published"),
        ],
    )
    .await;

    let step = adapter
        .prune_event_log_step(VOLUME_ID, 0, 4, &[], &ctx())
        .await
        .expect("prune step succeeds");
    assert_eq!(
        (
            step.pruned_rows,
            step.event_log_prune_floor,
            step.safe_target_floor
        ),
        (4, 4, 6),
        "one bounded prune step"
    );

    let below_floor = adapter
        .read_event_page(&page_request(2, 10, 64, FULL_PAGE_BYTES), &ctx())
        .await;
    assert!(
        matches!(
            &below_floor,
            Err(SharedMetadataError::RebootstrapRequired {
                local_version: 2,
                retained_floor: 4,
                ..
            })
        ),
        "a cursor below the prune floor must require rebootstrap, got {below_floor:?}"
    );

    let above_floor = adapter
        .read_event_page(&page_request(4, 10, 64, FULL_PAGE_BYTES), &ctx())
        .await
        .expect("replay above the floor succeeds");
    let versions: Vec<i64> = above_floor
        .rows
        .iter()
        .map(|row| row.batch_version)
        .collect();
    assert_eq!(
        versions,
        vec![5, 6, 7, 8, 9, 10],
        "versions 5..=10 replay cleanly"
    );
    assert!(!above_floor.has_more, "the range is fully returned");

    // A gap above the floor is a ReplayGap, not a rebootstrap.
    let mut hdel = redis::cmd("HDEL");
    hdel.arg(&vol.keys.events_idx).arg(7);
    let _: i64 = query(pool, &hdel).await;
    let gap = adapter
        .read_event_page(&page_request(4, 10, 64, FULL_PAGE_BYTES), &ctx())
        .await;
    assert!(
        matches!(
            &gap,
            Err(SharedMetadataError::ReplayGap {
                local_version: 4,
                first_available_version: 7,
                target_version: 10,
            })
        ),
        "a missing index entry above the floor must be ReplayGap, got {gap:?}"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn prune_floor_returns_rebootstrap_required_and_missing_entry_returns_replay_gap() {
    let Some(server) = DisposableRedisServer::start(
        "prune_floor_returns_rebootstrap_required_and_missing_entry_returns_replay_gap",
    ) else {
        return;
    };
    run_live(server.url(), prune_scenario).await;
}

// ---------------------------------------------------------------------------
// Test 6: fault injection at each write stage
// ---------------------------------------------------------------------------

/// A one-shot fault on the next `sfs_publish_event_batch` FCALL.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Fault {
    /// Fail before the FCALL reaches Redis; nothing commits.
    FailBeforeFcall,
    /// Commit the FCALL, then lose the reply.
    DropReplyAfterCommit,
    /// Commit the FCALL, then report that WAITAOF did not confirm durability.
    NotDurableAfterCommit,
    /// Delete this client slot's `client:ack` (operator retirement), then fail.
    RetireSlotThenFail(u64),
}

const PUBLISH_FUNCTION: &str = "sfs_publish_event_batch";

fn injected_unavailable() -> RedisTransportError {
    RedisTransportError::Unavailable {
        endpoint: "injected-fault".to_owned(),
        detail: RedactedBackendMessage::new("injected transport fault"),
    }
}

fn is_publish_fcall(cmd: &redis::Cmd) -> bool {
    cmd.args_iter().nth(1).is_some_and(
        |arg| matches!(arg, redis::Arg::Simple(bytes) if bytes == PUBLISH_FUNCTION.as_bytes()),
    )
}

/// Wraps the live pool and injects one fault at a chosen write stage. All other
/// commands pass through unchanged.
struct FaultInjectingTransport {
    inner: Arc<RedisPool>,
    keys: VolumeKeys,
    armed: Mutex<Option<Fault>>,
    publish_fcalls: AtomicUsize,
}

impl FaultInjectingTransport {
    fn new(inner: Arc<RedisPool>, keys: VolumeKeys) -> Self {
        Self {
            inner,
            keys,
            armed: Mutex::new(None),
            publish_fcalls: AtomicUsize::new(0),
        }
    }

    fn arm(&self, fault: Fault) {
        *self.armed.lock().expect("fault lock") = Some(fault);
    }

    fn publish_fcall_count(&self) -> usize {
        self.publish_fcalls.load(Ordering::SeqCst)
    }

    fn live(&self) -> &dyn RedisCommandTransport {
        self.inner.as_ref()
    }
}

impl RedisCommandTransport for FaultInjectingTransport {
    fn admission(&self) -> studiofs_meta::redis_transport::RedisAdmission {
        self.live().admission()
    }

    fn query_value<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, Value> {
        self.live().query_value(cmd, ctx)
    }

    fn execute_fcall_waitaof<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
        Box::pin(async move {
            if !is_publish_fcall(cmd) {
                return self.live().execute_fcall_waitaof(cmd, ctx).await;
            }
            self.publish_fcalls.fetch_add(1, Ordering::SeqCst);
            let fault = self.armed.lock().expect("fault lock").take();
            match fault {
                None => self.live().execute_fcall_waitaof(cmd, ctx).await,
                Some(Fault::FailBeforeFcall) => Err(injected_unavailable()),
                Some(Fault::DropReplyAfterCommit) => {
                    self.live().execute_fcall_waitaof(cmd, ctx).await?;
                    Err(injected_unavailable())
                }
                Some(Fault::NotDurableAfterCommit) => {
                    self.live().execute_fcall_waitaof(cmd, ctx).await?;
                    Err(RedisTransportError::NotDurable {
                        endpoint: "injected-fault".to_owned(),
                        numlocal: 0,
                    })
                }
                Some(Fault::RetireSlotThenFail(client_slot)) => {
                    let mut hdel = redis::cmd("HDEL");
                    hdel.arg(&self.keys.client_ack).arg(client_slot);
                    self.live().query_value(&hdel, ctx).await?;
                    Err(injected_unavailable())
                }
            }
        })
    }

    fn execute_durable_write<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
        self.live().execute_durable_write(cmd, ctx)
    }

    fn execute_waitaof<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
        self.live().execute_waitaof(ctx)
    }

    fn reprove_admission<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, studiofs_meta::redis_transport::RedisAdmission> {
        self.live().reprove_admission(ctx)
    }
}

fn two_event_request(
    client: &str,
    fence: PublicationFence,
    base: usize,
) -> PublishEventBatchRequest {
    request(
        client,
        fence,
        vec![batch(vec![
            remove_attr(ino_for(9, base, 0)),
            remove_attr(ino_for(9, base, 1)),
        ])],
    )
}

async fn fault_scenario(vol: Arc<LiveVolume>, fault: Fault) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("fault-owner").await;
    let transport = Arc::new(FaultInjectingTransport::new(
        Arc::clone(&vol.pool),
        vol.keys.clone(),
    ));
    let dyn_transport: Arc<dyn RedisCommandTransport> = transport.clone();
    let adapter = RedisEventLogAdapter::new(dyn_transport, vol.prefix.clone());
    let slot = adapter
        .reserve_client_slot(VOLUME_ID, &ctx())
        .await
        .expect("client slot reserves");
    let armed = match fault {
        Fault::RetireSlotThenFail(_) => Fault::RetireSlotThenFail(slot),
        other => other,
    };
    transport.arm(armed);

    let first_req = two_event_request(&client_name(9), session.fence(), 0);
    let first = adapter
        .publish_event_batch_reconciled(
            &first_req,
            RedisBatchIdentity {
                client_slot: slot,
                slot_seq: 1,
            },
            &ctx(),
        )
        .await;

    if let Fault::RetireSlotThenFail(_) = fault {
        let error = first.expect_err("a retired slot must not succeed");
        assert!(
            matches!(
                &error,
                SharedMetadataError::LeaseLost {
                    lease_kind: "client_slot",
                    ..
                }
            ),
            "retired slot must fail closed as LeaseLost, got {error:?}"
        );
        assert_eq!(
            transport.publish_fcall_count(),
            1,
            "no automatic republish after slot retirement"
        );
        assert_eq!(head(&adapter).await, 0, "nothing committed");
        assert_eq!(
            stream_len(&vol.pool, &vol.keys).await,
            0,
            "no entries written"
        );
        assert_eq!(adapter.diagnostics_snapshot().slot_retired_errors, 1);
        return;
    }

    let outcome = first.unwrap_or_else(|error| panic!("{fault:?} must succeed: {error}"));
    assert_eq!(outcome.first_batch_version, 1, "first batch version");
    assert_eq!(
        outcome.response.last_batch_version, 1,
        "single committed batch"
    );
    let snapshot = adapter.diagnostics_snapshot();
    match fault {
        Fault::FailBeforeFcall => {
            assert!(
                !outcome.reconciled,
                "a clean republish is not a reconciliation"
            );
            assert_eq!(snapshot.reconciliations_republished, 1, "safe republish");
        }
        _ => {
            assert!(outcome.reconciled, "unknown outcome must be reconciled");
            assert!(
                outcome.response.deduplicated,
                "committed batch is not rewritten"
            );
            assert!(
                outcome.waitaof_numlocal >= 1,
                "durability is proven on disk"
            );
            assert_eq!(snapshot.reconciliations_recovered_committed, 1);
        }
    }
    assert_eq!(
        head(&adapter).await,
        1,
        "head advanced by exactly one batch"
    );
    assert_eq!(
        stream_len(&vol.pool, &vol.keys).await,
        2,
        "no duplicate entries"
    );

    let second = adapter
        .publish_event_batch_reconciled(
            &two_event_request(&client_name(9), session.fence(), 10),
            RedisBatchIdentity {
                client_slot: slot,
                slot_seq: 2,
            },
            &ctx(),
        )
        .await
        .expect("the next batch on the same slot commits");
    assert_eq!(second.first_batch_version, 2, "contiguous next version");

    let head_now = head(&adapter).await;
    let pages = replay_pages(&adapter, head_now, 64, FULL_PAGE_BYTES).await;
    let order: Vec<(i64, i64)> = replayed_rows(&pages)
        .iter()
        .map(|row| (row.batch_version, row.seq_id))
        .collect();
    assert_eq!(
        order,
        vec![(1, 1), (1, 2), (2, 1), (2, 2)],
        "replay is contiguous with no gaps or duplicates"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn fault_injection_at_each_write_stage_produces_no_false_ack_duplicate_or_skip() {
    let Some(server) = DisposableRedisServer::start(
        "fault_injection_at_each_write_stage_produces_no_false_ack_duplicate_or_skip",
    ) else {
        return;
    };
    for fault in [
        Fault::FailBeforeFcall,
        Fault::DropReplyAfterCommit,
        Fault::NotDurableAfterCommit,
        Fault::RetireSlotThenFail(0),
    ] {
        run_live(server.url(), move |vol| fault_scenario(vol, fault)).await;
    }
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn unresolved_unknown_outcome_is_reconciled_before_different_batch_and_server_rejects_payload_mismatch()
 {
    let Some(server) = DisposableRedisServer::start(
        "unresolved_unknown_outcome_is_reconciled_before_different_batch_and_server_rejects_payload_mismatch",
    ) else {
        return;
    };
    run_live(server.url(), |vol| async move {
        vol.create_volume(&VolumeSettings::default()).await;
        let session = vol.register("fp-owner").await;
        let client = "fp-client";

        let faulty = Arc::new(FaultInjectingTransport::new(
            Arc::clone(&vol.pool),
            vol.keys.clone(),
        ));
        faulty.arm(Fault::DropReplyAfterCommit);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&faulty) as Arc<dyn RedisCommandTransport>,
            vol.prefix.clone(),
        )
        .with_max_reconcile_attempts(0);
        let slot = adapter
            .reserve_client_slot(VOLUME_ID, &ctx())
            .await
            .expect("slot reserves");
        adapter
            .bind_client_slot(VOLUME_ID, slot, 0)
            .expect("slot binds");

        let req_a = request(
            client,
            session.fence(),
            vec![batch(vec![remove_attr(ino_for(40, 1, 0))])],
        );
        let req_b = request(
            client,
            session.fence(),
            vec![batch(vec![remove_attr(ino_for(40, 2, 0))])],
        );

        // req_a commits on Redis, then reply is dropped (max_reconcile_attempts=0 leaves it unresolved).
        let err = adapter
            .publish_event_batch(&req_a, &ctx())
            .await
            .expect_err("dropped reply must return Unavailable");
        assert!(matches!(err, SharedMetadataError::Unavailable { .. }));
        assert_eq!(head(&adapter).await, 1, "req_a committed on server");

        // 1) Client-side guard: a DIFFERENT batch req_b never takes seq 1 blindly.
        // The adapter first reconciles req_a from the server; req_a
        // committed, so req_b is refused without publishing and the caller must
        // replay its own events before it builds the next request.
        let blocked = adapter
            .publish_event_batch(&req_b, &ctx())
            .await
            .expect_err("different batch must not publish in place of committed req_a");
        assert!(matches!(
            blocked,
            SharedMetadataError::IdempotentDuplicate {
                operation: "publish_event_batch",
                prior_version: 1,
            }
        ));
        assert_eq!(adapter.pending_unknown_publication(VOLUME_ID), None);
        assert_eq!(
            adapter
                .next_batch_identity(VOLUME_ID)
                .expect("slot still bound")
                .slot_seq,
            2,
            "committed req_a advances the local slot sequence"
        );

        // 2) Server-side guard: even a direct slot call reusing (slot, 1) with req_b
        // MUST be rejected by Lua with CasConflict instead of falsely returning dup.
        let server_rejected = adapter
            .publish_event_batch_with_slot(
                &req_b,
                RedisBatchIdentity {
                    client_slot: slot,
                    slot_seq: 1,
                },
                &ctx(),
            )
            .await
            .expect_err("Lua must reject payload mismatch on reused slot_seq");
        assert!(matches!(
            server_rejected,
            SharedMetadataError::CasConflict {
                resource: "client_ack",
                ..
            }
        ));
        assert_eq!(head(&adapter).await, 1, "head still 1 after refusals");

        let fp_a = publication_request_fingerprint(&req_a);
        let fp_b = publication_request_fingerprint(&req_b);

        // 3) Cross-process crash recovery: a brand-new adapter with NO in-memory
        // pending_unknown binds (slot, 0) and reconciles. Providing req_b's
        // fingerprint MUST fail closed as AmbiguousFailClosed, never confirming
        // req_b by sequence number alone.
        let restarted = vol.adapter();
        restarted
            .bind_client_slot(VOLUME_ID, slot, 0)
            .expect("restarted slot binds");
        let restart_id = restarted
            .next_batch_identity(VOLUME_ID)
            .expect("restarted slot bound");
        assert_eq!(restart_id.slot_seq, 1);
        let wrong_fp_res = restarted
            .reconcile_unknown_outcome(
                VOLUME_ID,
                restart_id,
                &fp_b,
                None,
                Some(&req_b.fence),
                &ctx(),
            )
            .await
            .expect("reconcile with wrong fingerprint returns resolution");
        assert!(matches!(
            wrong_fp_res,
            UnknownOutcomeResolution::AmbiguousFailClosed { .. }
        ));
        assert_eq!(
            restarted
                .next_batch_identity(VOLUME_ID)
                .expect("still bound")
                .slot_seq,
            1,
            "ambiguous reconcile must not advance slot_seq"
        );

        // 4) Reconciling on the restarted adapter with req_a's fingerprint proves
        // req_a committed and advances next_slot_seq to 2.
        let resolution = restarted
            .reconcile_unknown_outcome(
                VOLUME_ID,
                restart_id,
                &fp_a,
                None,
                Some(&req_a.fence),
                &ctx(),
            )
            .await
            .expect("reconcile with matching fingerprint succeeds");
        assert!(matches!(
            resolution,
            UnknownOutcomeResolution::CommittedAndDurable {
                last_batch_version: 1,
                slot_seq_acked: true,
                ..
            }
        ));

        // 5) Now req_b publishes cleanly at version 2 and BOTH events appear in replay!
        let resp_b = restarted
            .publish_event_batch(&req_b, &ctx())
            .await
            .expect("req_b commits after reconciliation");
        assert!(!resp_b.deduplicated);
        assert_eq!(resp_b.last_batch_version, 2);

        let pages = replay_pages(&adapter, 2, MAX_PAGE_BATCHES, FULL_PAGE_BYTES).await;
        let rows: Vec<_> = pages.iter().flat_map(|page| page.rows.iter()).collect();
        assert_eq!(rows.len(), 2, "both req_a and req_b must be present in log");
        assert_eq!(rows[0].event_payload, req_a.batches[0].events[0].payload);
        assert_eq!(rows[1].event_payload, req_b.batches[0].events[0].payload);
    })
    .await;
}

// ---------------------------------------------------------------------------
// Test 7: performance and size diagnostics
// ---------------------------------------------------------------------------

async fn diagnostics_scenario(vol: Arc<LiveVolume>) {
    const BATCHES: usize = 50;
    vol.create_volume(&VolumeSettings::default()).await;
    assert_eq!(
        vol.keys.publish_event_batch_keys().len(),
        19,
        "publication uses the 19-key script"
    );
    let session = vol.register("diagnostics-owner").await;
    let (adapter, _) = vol.bound_adapter().await;
    for index in 0..BATCHES {
        publish(
            &adapter,
            &request(
                &client_name(0),
                session.fence(),
                vec![two_event_batch(index)],
            ),
        )
        .await;
    }
    let total = i64::try_from(BATCHES).expect("count fits i64");
    let pages = replay_pages(&adapter, total, 8, FULL_PAGE_BYTES).await;
    let snapshot = adapter.diagnostics_snapshot();

    assert!(snapshot.publish_calls >= 50, "publish calls counted");
    assert_eq!(snapshot.published_batches, 50, "published batches");
    assert!(snapshot.published_events >= 50, "published events");
    assert!(
        snapshot.published_payload_bytes > 0,
        "payload bytes recorded"
    );
    assert!(
        snapshot.published_wire_bytes > snapshot.published_payload_bytes,
        "wire bytes include framing"
    );
    assert!(snapshot.last_publish.is_some(), "last publish recorded");

    assert_eq!(
        snapshot.replay_pages,
        pages.len() as u64,
        "replay pages counted"
    );
    assert!(snapshot.replay_pages >= 1, "replay pages recorded");
    assert_eq!(snapshot.replayed_batches, 50, "replayed batches");
    assert!(snapshot.replayed_events >= 50, "replayed events");
    assert!(
        snapshot.replayed_wire_bytes > 0,
        "replay wire bytes recorded"
    );
    assert!(
        snapshot.last_replay_page.is_some(),
        "last replay page recorded"
    );

    // Each publish records its stream-entry bytes plus one array header for its events
    // (Lua `total_wire`). Each replay page records its entries plus one header for its
    // rows (`replay.rs` planned bytes). Both wrap the same entry bytes.
    let publish_headers = BATCHES * resp_array_header_len(2);
    let page_headers: usize = pages
        .iter()
        .map(|page| resp_array_header_len(page.rows.len()))
        .sum();
    let published = usize::try_from(snapshot.published_wire_bytes).expect("fits usize");
    let replayed = usize::try_from(snapshot.replayed_wire_bytes).expect("fits usize");
    assert_eq!(
        published + page_headers,
        replayed + publish_headers,
        "entry bytes match once each side's array headers are removed"
    );
}

fn two_event_batch(index: usize) -> EncodedEventBatch {
    batch(vec![
        remove_attr(ino_for(0, index, 0)),
        remove_attr(ino_for(0, index, 1)),
    ])
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn performance_and_size_diagnostics_recorded_for_19_key_publish_and_replay() {
    let Some(server) = DisposableRedisServer::start(
        "performance_and_size_diagnostics_recorded_for_19_key_publish_and_replay",
    ) else {
        return;
    };
    run_live(server.url(), diagnostics_scenario).await;
}

// ---------------------------------------------------------------------------
// Test 8: Atomic Lua security & CAS invariants (PR #1128 review regressions)
// ---------------------------------------------------------------------------

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn atomic_security_fences_and_cas_invariants_enforced_on_live_redis() {
    let Some(server) = DisposableRedisServer::start(
        "atomic_security_fences_and_cas_invariants_enforced_on_live_redis",
    ) else {
        return;
    };
    run_live(server.url(), |vol| async move {
        vol.create_volume(&VolumeSettings::default()).await;
        let pool = vol.pool.as_ref();
        let (adapter, slot) = vol.bound_adapter().await;
        let session = vol.register("sec-owner").await;

        // 1) Object ID vs (ns, counter) agreement and allocatable namespace range (1..=MAX_NAMESPACE):
        //    a) Highest valid allocatable object id ((16_777_215 << 39) | 549_755_813_887 == i64::MAX)
        //       is well above 2^53 and succeeds without double precision loss.
        let high_oid: u64 = (16_777_215_u64 << 39) | 549_755_813_887;
        let high_slice = SliceRecord {
            slice_id: SliceId(high_oid),
            order: SliceOrder(1),
            range: SliceRange { start: 0, end: 4 },
            payload: Some(PayloadRef::new_full(high_oid, 4)),
            payload_state: PayloadRefState::Published,
        };
        let high_req = request(
            &client_name(0),
            session.fence(),
            vec![batch(vec![enc(MetaEvent::PublishRegularFileBaseSlices {
                ino: 700,
                chunk_slices: vec![(ChunkId(1), vec![high_slice])],
            })])],
        );
        let high_resp = publish(&adapter, &high_req).await;
        assert_eq!(high_resp.last_batch_version, 1);

        //    b) Namespaces outside allocator range (ns == 0 and ns > MAX_NAMESPACE) are rejected!
        for out_of_range_oid in [42_u64, (16_777_216_u64 << 39) | 1] {
            let bad_slice = SliceRecord {
                slice_id: SliceId(out_of_range_oid),
                order: SliceOrder(1),
                range: SliceRange { start: 0, end: 4 },
                payload: Some(PayloadRef::new_full(out_of_range_oid, 4)),
                payload_state: PayloadRefState::Published,
            };
            let bad_req = request(
                &client_name(0),
                session.fence(),
                vec![batch(vec![enc(MetaEvent::PublishRegularFileBaseSlices {
                    ino: 700,
                    chunk_slices: vec![(ChunkId(1), vec![bad_slice])],
                })])],
            );
            let err = adapter
                .publish_event_batch_with_slot(
                    &bad_req,
                    RedisBatchIdentity {
                        client_slot: slot,
                        slot_seq: 2,
                    },
                    &ctx(),
                )
                .await
                .unwrap_err();
            assert!(
                matches!(err, SharedMetadataError::Integrity { .. }),
                "out-of-range namespace oid {out_of_range_oid} must fail closed with Integrity, got {err:?}"
            );
        }
        assert_eq!(
            stream_len(pool, &vol.keys).await,
            1,
            "out-of-range namespace batches wrote 0 events"
        );

        //    b) Forged (oid, wrong_ns, wrong_counter) trying to bypass a watermark fence
        //       is rejected with INVALID_ARGUMENT and zero writes!
        let fenced_oid: u64 = (5_u64 << 39) | 2;
        adapter
            .advance_payload_upload_watermark(
                VOLUME_ID,
                PayloadUploadWatermark {
                    namespace: 5,
                    acked_through: 10,
                },
                &ctx(),
            )
            .await
            .expect("watermark advances");
        let mut forged = redis::cmd("FCALL");
        forged.arg(FN_PUBLISH_EVENT_BATCH).arg(19);
        for key in vol.keys.publish_event_batch_keys() {
            forged.arg(key);
        }
        let f = session.fence();
        let dummy_payload = remove_attr_payload(701);
        forged
            .arg(f.expected_format_version)
            .arg(f.write_requirement)
            .arg(f.policy_epoch)
            .arg(f.session_id.to_string())
            .arg(&f.session_owner)
            .arg(f.session_fencing_token)
            .arg(slot)
            .arg(2_u64)
            .arg("0123456789abcdef")
            .arg("forged-client")
            .arg(TIMESTAMP_MS)
            .arg("")
            .arg("")
            .arg("")
            .arg(&vol.keys.ch_meta)
            .arg(1_u64) // batch_count
            .arg(1_u64) // event_count
            .arg(1_u16) // et
            .arg(dummy_payload) // ep
            .arg(0_u64) // trash_op_count
            .arg(0_u64) // acl_op_count
            .arg(1_u64) // inode_replace_count
            .arg(701_u64) // ino
            .arg(1_u64) // object_count
            .arg(fenced_oid.to_string()) // oid in ns=5, counter=2
            .arg("6") // forged ns=6
            .arg("999"); // forged counter=999
        let (raw_forged, _) = pool
            .execute_fcall_waitaof(&forged, &CancellationToken::new())
            .await
            .expect("FCALL executes");
        let forged_err = decode_publish_reply(raw_forged).unwrap_err();
        assert!(
            matches!(forged_err, SharedMetadataError::Integrity { .. }),
            "forged (oid, ns, counter) tuple must fail closed with Integrity, got {forged_err:?}"
        );
        assert_eq!(
            stream_len(pool, &vol.keys).await,
            1,
            "forged batch wrote 0 events"
        );

        // 2) Maintenance capability fence in sfs_prune_event_log:
        hset(
            pool,
            &vol.keys.meta,
            &[
                ("checkpoint_version", "1"),
                ("checkpoint_publication_state", "published"),
            ],
        )
        .await;
        let proto_req_json = serde_json::json!({
            "read": ["event_codec_v1"],
            "write": ["event_codec_v1"],
            "maintain": ["payload_gc_v2"],
            "checkpoint": { "format": 4, "schema": 1 },
            "features": {
                "event_codec_v1": "required",
                "payload_gc_v2": "required"
            }
        })
        .to_string();
        hset(
            pool,
            &vol.keys.proto,
            &[
                ("policy_epoch", "0"),
                ("write_requirement", "1"),
                ("requirements_json", proto_req_json.as_str()),
            ],
        )
        .await;
        let missing_cap = adapter
            .prune_event_log_step(VOLUME_ID, 0, 4, &[], &ctx())
            .await
            .unwrap_err();
        assert_eq!(
            missing_cap,
            SharedMetadataError::MaintenanceFenced(MaintenanceFenceReason::CapabilityMissing {
                capability: "payload_gc_v2".to_owned(),
            })
        );
        assert_eq!(
            stream_len(pool, &vol.keys).await,
            1,
            "fenced prune wrote nothing"
        );

        let step = adapter
            .prune_event_log_step(VOLUME_ID, 0, 4, &["payload_gc_v2".to_owned()], &ctx())
            .await
            .expect("prune succeeds with required maintain capability");
        assert_eq!((step.pruned_rows, step.event_log_prune_floor), (1, 1));

        // 3) FormatInfo CAS conflict in sfs_update_s3_settings:
        let mut get_fi = redis::cmd("GET");
        get_fi.arg(&vol.keys.format_info);
        let live_fi: Vec<u8> = query(pool, &get_fi).await;
        let stale_cmd = update_s3_settings_cmd(
            vol.keys.update_s3_settings_keys(),
            &LuaS3UpdateRequest {
                fence: session.fence(),
                expected_uuid: vol.uuid.clone(),
                expected_format_info: b"{\"stale\":true}".to_vec(),
                next_format_info: live_fi.clone(),
                settings: None,
            },
        );
        let (raw_s3, _) = pool
            .execute_fcall_waitaof(&stale_cmd, &CancellationToken::new())
            .await
            .expect("s3 FCALL executes");
        assert_eq!(
            decode_update_s3_reply(raw_s3).expect("decodes conflict"),
            LuaS3UpdateReply::FormatInfoConflict
        );

        // 4) Atomic expected_policy_epoch in register_session and renew_session:
        let wrong_epoch_req = SessionRegistrationRequest {
            volume_id: VOLUME_ID,
            session_id: Uuid::new_v4(),
            owner: "stale-owner".to_owned(),
            build: "test".to_owned(),
            capabilities: SessionCapabilities {
                volume_format_min: SHARED_VOLUME_FORMAT.current,
                volume_format_max: SHARED_VOLUME_FORMAT.current,
                write_requirement_max: SHARED_WRITE_REQUIREMENT.current,
                read: Vec::new(),
                write: Vec::new(),
                maintain: Vec::new(),
            },
            policy_epoch: 99,
            ttl: Duration::from_secs(60),
        };
        let stale_reg = register_session(pool, &vol.keys, &wrong_epoch_req, &ctx())
            .await
            .unwrap_err();
        assert_eq!(
            stale_reg,
            SharedMetadataError::PublicationFenced(PublicationFenceReason::PolicyEpochStale {
                expected: 99,
                found: 0,
            })
        );
        let live_reg_req = SessionRegistrationRequest {
            policy_epoch: 0,
            ..wrong_epoch_req
        };
        let lease = register_session(pool, &vol.keys, &live_reg_req, &ctx())
            .await
            .expect("register at live epoch succeeds");
        assert_eq!(lease.policy_epoch, 0);
        let renewed = renew_session(
            pool,
            &vol.keys,
            &lease,
            0,
            Duration::from_secs(60),
            true,
            &ctx(),
        )
        .await
        .expect("renew at live epoch succeeds");
        assert_eq!(renewed.policy_epoch, 0);

        // 5) Atomic volume identity reservation rejects duplicate name/UUID/ID:
        let dup_name_info = FormatInfo::new(
            "t1043-volume".to_owned(),
            Uuid::new_v4().to_string(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".to_owned(),
                bucket: "t1043-bucket".to_owned(),
                access_key: "t1043-access".to_owned(),
                secret_key: "t1043-secret".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info");
        let dup_name_err = initialize_volume(
            pool,
            &vol.prefix,
            2,
            &dup_name_info,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(dup_name_err, SharedMetadataError::Storage { .. }));

        // 6) Malformed allocator counter fails closed instead of resetting to 1:
        hset(
            pool,
            &vol.keys.counters,
            &[("next_allocator_namespace", "not-a-number")],
        )
        .await;
        let corrupt_counter = adapter
            .reserve_allocator_namespaces(VOLUME_ID, &ctx())
            .await
            .unwrap_err();
        assert!(
            matches!(corrupt_counter, SharedMetadataError::Integrity { .. }),
            "corrupt counter must fail closed, got {corrupt_counter:?}"
        );

        // 7) install_layout_and_library serializes via layout:lock and refuses downgrade:
        let mut set_lock = redis::cmd("SET");
        set_lock
            .arg(&vol.global.layout_lock)
            .arg("other-installer")
            .arg("PX")
            .arg(30_000_u64);
        let _: Value = query(pool, &set_lock).await;
        let contended = install_layout_and_library(pool, &vol.global, &ctx())
            .await
            .unwrap_err();
        assert!(
            matches!(
                contended,
                SharedMetadataError::LeaseLost {
                    lease_kind: "redis_layout_install",
                    ..
                }
            ),
            "concurrent install while layout:lock is held must fail closed, got {contended:?}"
        );
        let mut del_lock = redis::cmd("DEL");
        del_lock.arg(&vol.global.layout_lock);
        let _: i64 = query(pool, &del_lock).await;

        hset(
            pool,
            &vol.global.layout,
            &[("redis_core", "2:0123456789abcdef:1700000000000")],
        )
        .await;
        let downgrade = install_layout_and_library(pool, &vol.global, &ctx())
            .await
            .unwrap_err();
        assert!(
            matches!(downgrade, SharedMetadataError::UpgradeRequired { .. }),
            "newer layout must refuse downgrade, got {downgrade:?}"
        );
        let mut exists_lock = redis::cmd("EXISTS");
        exists_lock.arg(&vol.global.layout_lock);
        assert_eq!(
            query::<i64>(pool, &exists_lock).await,
            0,
            "layout:lock must be released after downgrade refusal"
        );
    })
    .await;
}

/// Fault-injecting wrapper for `initialize_volume` intercepting `FCALL sfs_activate_volume`
/// to simulate (a) drop after server commit, or (b) timeout with the activation command
/// delayed in flight so the test can replay it AFTER abort + registry release.
struct ActivateFaultTransport {
    inner: Arc<RedisPool>,
    function: &'static str,
    commit_before_drop: bool,
    injected: AtomicUsize,
    delayed_activate_cmd: Mutex<Option<redis::Cmd>>,
    /// Also drops (never sends) the first `FCALL` of this function, so the
    /// fence that would resolve the dropped call stays unknown as well.
    drop_followup: Option<&'static str>,
    followup_dropped: AtomicUsize,
}

impl ActivateFaultTransport {
    fn take_delayed_cmd(&self) -> Option<redis::Cmd> {
        self.delayed_activate_cmd
            .lock()
            .expect("delayed lock")
            .take()
    }
}

impl RedisCommandTransport for ActivateFaultTransport {
    fn admission(&self) -> studiofs_meta::redis_transport::RedisAdmission {
        <RedisPool as RedisCommandTransport>::admission(self.inner.as_ref())
    }

    fn query_value<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, Value> {
        <RedisPool as RedisCommandTransport>::query_value(self.inner.as_ref(), cmd, ctx)
    }

    fn execute_fcall_waitaof<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
        let is_fcall_of = |function: &str| {
            let mut iter = cmd.args_iter();
            matches!(iter.next(), Some(redis::Arg::Simple(b"FCALL")))
                && matches!(iter.next(), Some(redis::Arg::Simple(name)) if name == function.as_bytes())
        };
        if self.drop_followup.is_some_and(is_fcall_of)
            && self.followup_dropped.fetch_add(1, Ordering::SeqCst) == 0
        {
            return Box::pin(async {
                Err(RedisTransportError::Unavailable {
                    endpoint: "redis://fault-injected".to_owned(),
                    detail: RedactedBackendMessage::new("simulated drop of the init fence"),
                })
            });
        }
        let is_activate = is_fcall_of(self.function);
        if is_activate && self.injected.fetch_add(1, Ordering::SeqCst) == 0 {
            if !self.commit_before_drop {
                *self.delayed_activate_cmd.lock().expect("delayed lock") = Some(cmd.clone());
            }
            let inner = Arc::clone(&self.inner);
            let commit_before_drop = self.commit_before_drop;
            return Box::pin(async move {
                if commit_before_drop {
                    let _ = <RedisPool as RedisCommandTransport>::execute_fcall_waitaof(
                        inner.as_ref(),
                        cmd,
                        ctx,
                    )
                    .await?;
                }
                Err(RedisTransportError::Unavailable {
                    endpoint: "redis://fault-injected".to_owned(),
                    detail: RedactedBackendMessage::new("simulated drop on volume activation"),
                })
            });
        }
        <RedisPool as RedisCommandTransport>::execute_fcall_waitaof(self.inner.as_ref(), cmd, ctx)
    }

    fn execute_durable_write<'a>(
        &'a self,
        cmd: &'a redis::Cmd,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
        <RedisPool as RedisCommandTransport>::execute_durable_write(self.inner.as_ref(), cmd, ctx)
    }

    fn execute_waitaof<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
        <RedisPool as RedisCommandTransport>::execute_waitaof(self.inner.as_ref(), ctx)
    }

    fn reprove_admission<'a>(
        &'a self,
        ctx: &'a RemoteCallContext,
    ) -> RedisTransportFuture<'a, studiofs_meta::redis_transport::RedisAdmission> {
        <RedisPool as RedisCommandTransport>::reprove_admission(self.inner.as_ref(), ctx)
    }
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn initialize_volume_meta_fault_reconciles_active_and_fences_delayed_activation_on_live_redis()
 {
    let Some(server) = DisposableRedisServer::start(
        "initialize_volume_meta_fault_reconciles_active_and_fences_delayed_activation_on_live_redis",
    ) else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let pool = vol.pool.as_ref();
        install_layout_and_library(pool, &vol.global, &ctx())
            .await
            .expect("layout installs");

        // 1) Drop AFTER Redis commits `sfs_activate_volume`: `sfs_abort_volume_init`
        //    observes `active` with 0 writes, confirms AOF barrier, keeps `{global}`,
        //    and leaves no temporary `init_token` in `settings`.
        let info_active = FormatInfo::new(
            "t1043-reconcile-active".to_owned(),
            vol.uuid.clone(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".to_owned(),
                bucket: "t1043-bucket".to_owned(),
                access_key: "t1043-access".to_owned(),
                secret_key: "t1043-secret".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info");
        let after_commit_fault = ActivateFaultTransport {
            inner: Arc::clone(&vol.pool),
            function: FN_ACTIVATE_VOLUME,
            commit_before_drop: true,
            injected: AtomicUsize::new(0),
            delayed_activate_cmd: Mutex::new(None),
            drop_followup: None,
            followup_dropped: AtomicUsize::new(0),
        };
        let keys = initialize_volume(
            &after_commit_fault,
            &vol.prefix,
            VOLUME_ID,
            &info_active,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .expect("committed activation with lost reply must reconcile cleanly");
        assert_eq!(keys.meta, vol.keys.meta);
        assert_eq!(
            hget(pool, &vol.keys.meta, "state").await.as_deref(),
            Some("active")
        );
        assert!(
            !hexists(pool, &vol.keys.settings, "init_token").await,
            "temporary init_token must be cleared on activation"
        );
        assert_eq!(
            hget(pool, &vol.global.vol_names, "t1043-reconcile-active")
                .await
                .as_deref(),
            Some("1"),
            "vol:names registration must NOT be released for an active volume"
        );
        assert_eq!(
            hget(pool, &vol.global.vol_uuids, &vol.uuid)
                .await
                .as_deref(),
            Some("1"),
            "vol:uuids registration must NOT be released for an active volume"
        );

        // 2) Timeout while `sfs_activate_volume(T1)` is STILL IN FLIGHT on another
        //    connection: `sfs_abort_volume_init(T1)` atomically deletes `format_info`
        //    and `settings` (destroying `T1`), `{global}` is released, AND when the
        //    delayed `sfs_activate_volume(T1)` finally arrives at Redis, the server
        //    rejects it with `VOLUME_INIT_ABORTED` and writes ZERO keys!
        let vol2_keys = VolumeKeys::new(&vol.prefix, 2).expect("vol 2 keys");
        let vol2_uuid = Uuid::new_v4().to_string();
        let info_delayed = FormatInfo::new(
            "t1043-delayed-activate".to_owned(),
            vol2_uuid.clone(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".to_owned(),
                bucket: "t1043-bucket".to_owned(),
                access_key: "t1043-access".to_owned(),
                secret_key: "t1043-secret".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info");
        let delayed_fault = ActivateFaultTransport {
            inner: Arc::clone(&vol.pool),
            function: FN_ACTIVATE_VOLUME,
            commit_before_drop: false,
            injected: AtomicUsize::new(0),
            delayed_activate_cmd: Mutex::new(None),
            drop_followup: None,
            followup_dropped: AtomicUsize::new(0),
        };
        let err = initialize_volume(
            &delayed_fault,
            &vol.prefix,
            2,
            &info_delayed,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(matches!(err, SharedMetadataError::Unavailable { .. }));
        assert!(!hexists(pool, &vol.global.vol_names, "t1043-delayed-activate").await);
        assert!(!hexists(pool, &vol.global.vol_uuids, &vol2_uuid).await);

        // Now deliver the delayed `sfs_activate_volume(T1)` to live Redis AFTER
        // rollback + registry release: Redis MUST reject it with zero writes!
        let delayed_cmd = delayed_fault
            .take_delayed_cmd()
            .expect("fault wrapper must have captured delayed activate command");
        let (delayed_reply, _) = pool
            .execute_fcall_waitaof(&delayed_cmd, &CancellationToken::new())
            .await
            .expect("delayed FCALL executes");
        let delayed_err = decode_activate_volume_reply(delayed_reply).unwrap_err();
        assert!(
            matches!(delayed_err, SharedMetadataError::Storage { .. }),
            "delayed sfs_activate_volume must be rejected with VOLUME_INIT_ABORTED, got {delayed_err:?}"
        );
        assert_no_init_state_beyond_fences(
            pool,
            &vol2_keys,
            "delayed activation MUST write nothing",
        )
        .await;

        // 3) Retry with fresh `init_token` succeeds cleanly, and even replaying the
        //    stale `T1` activation command afterwards is still rejected without effect!
        initialize_volume(
            pool,
            &vol.prefix,
            2,
            &info_delayed,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .expect("retry after fenced abort succeeds");
        let (late_reply, _) = pool
            .execute_fcall_waitaof(&delayed_cmd, &CancellationToken::new())
            .await
            .expect("late FCALL executes");
        assert!(
            decode_activate_volume_reply(late_reply).is_err(),
            "stale delayed activation must still be rejected after retry succeeds"
        );
        assert_eq!(
            hget(pool, &vol2_keys.meta, "state").await.as_deref(),
            Some("active")
        );
        unlink_volume_keys(pool, &vol2_keys, &ctx())
            .await
            .expect("vol2 cleanup");
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn recover_volume_init_unwedges_unknown_staging_outcome_on_live_redis() {
    let Some(server) = DisposableRedisServer::start(
        "recover_volume_init_unwedges_unknown_staging_outcome_on_live_redis",
    ) else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let pool = vol.pool.as_ref();
        install_layout_and_library(pool, &vol.global, &ctx())
            .await
            .expect("layout installs");
        let info = FormatInfo::new(
            "t1043-stage-unknown".to_owned(),
            vol.uuid.clone(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".to_owned(),
                bucket: "t1043-bucket".to_owned(),
                access_key: "t1043-access".to_owned(),
                secret_key: "t1043-secret".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info");

        // Stage request times out while still in flight, and the abort that
        // would fence its token is lost too: the identity stays reserved.
        let stage_fault = ActivateFaultTransport {
            inner: Arc::clone(&vol.pool),
            function: FN_STAGE_VOLUME_INIT,
            commit_before_drop: false,
            injected: AtomicUsize::new(0),
            delayed_activate_cmd: Mutex::new(None),
            drop_followup: Some(FN_ABORT_VOLUME_INIT),
            followup_dropped: AtomicUsize::new(0),
        };
        let err = initialize_volume(
            &stage_fault,
            &vol.prefix,
            VOLUME_ID,
            &info,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SharedMetadataError::RepairRequired { .. }),
            "{err:?}"
        );
        assert!(hexists(pool, &vol.global.vol_names, "t1043-stage-unknown").await);

        // The delayed stage lands afterwards; a plain retry is now wedged.
        let delayed_stage = stage_fault.take_delayed_cmd().expect("captured stage");
        pool.execute_fcall_waitaof(&delayed_stage, &CancellationToken::new())
            .await
            .expect("delayed stage executes");
        let stale_owner = hget(pool, &vol.global.vol_init_owner, &VOLUME_ID.to_string())
            .await
            .expect("reservation records its owner token");
        let retry = initialize_volume(
            pool,
            &vol.prefix,
            VOLUME_ID,
            &info,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(&retry, SharedMetadataError::Storage { detail, .. } if detail.as_str().contains("already registered")),
            "plain retry must stop at the reservation conflict, got {retry:?}"
        );
        assert_reserved(pool, &vol, "t1043-stage-unknown", Some(&stale_owner)).await;

        // Recovery with the wrong identity must not destroy this staging.
        let mut wrong = info.clone();
        wrong.uuid = Uuid::new_v4().to_string();
        assert!(
            recover_volume_init(pool, &vol.prefix, VOLUME_ID, &wrong, &ctx())
                .await
                .is_err(),
            "mismatched identity must fail closed"
        );
        let mut staging = redis::cmd("EXISTS");
        staging.arg(&vol.keys.format_info).arg(&vol.keys.settings);
        assert_eq!(query::<i64>(pool, &staging).await, 2, "staging survives");
        assert_reserved(pool, &vol, "t1043-stage-unknown", Some(&stale_owner)).await;

        // Explicit recovery fences the staged token and releases the identity.
        let recovery = recover_volume_init(pool, &vol.prefix, VOLUME_ID, &info, &ctx())
            .await
            .expect("recovery resolves the wedged attempt");
        assert!(matches!(recovery, VolumeInitRecovery::RolledBack));
        assert!(!hexists(pool, &vol.global.vol_names, "t1043-stage-unknown").await);
        assert_no_init_state_beyond_fences(pool, &vol.keys, "recovery removes the staging")
            .await;

        // Retry now succeeds; recovery on the active volume reports it unchanged.
        initialize_volume(
            pool,
            &vol.prefix,
            VOLUME_ID,
            &info,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .expect("retry after recovery succeeds");
        let again = recover_volume_init(pool, &vol.prefix, VOLUME_ID, &info, &ctx())
            .await
            .expect("recovery on active volume");
        assert!(matches!(again, VolumeInitRecovery::Active(_)));
        assert!(hexists(pool, &vol.global.vol_names, "t1043-stage-unknown").await);

        // A delayed or repeated release from the recovered attempt must not
        // remove the newer reservation.
        let stale_release = release_volume_identity_cmd(
            vol.global.volume_identity_keys(),
            VOLUME_ID,
            "t1043-stage-unknown",
            &vol.uuid,
            &stale_owner,
        );
        let (reply, _) = pool
            .execute_fcall_waitaof(&stale_release, &CancellationToken::new())
            .await
            .expect("stale release executes");
        assert!(
            decode_release_volume_identity_reply(reply).is_err(),
            "stale owner release must be refused"
        );
        assert!(hexists(pool, &vol.global.vol_names, "t1043-stage-unknown").await);
        assert!(hexists(pool, &vol.global.vol_uuids, &vol.uuid).await);
        let mut member = redis::cmd("SISMEMBER");
        member.arg(&vol.global.vols).arg(VOLUME_ID);
        assert_eq!(query::<i64>(pool, &member).await, 1);
    })
    .await;
}

/// Asserts the `{global}` reservation for `VOLUME_ID` is intact (and owned by
/// `owner` when given).
async fn assert_reserved(pool: &RedisPool, vol: &LiveVolume, name: &str, owner: Option<&str>) {
    assert!(
        hexists(pool, &vol.global.vol_names, name).await,
        "name reserved"
    );
    assert!(
        hexists(pool, &vol.global.vol_uuids, &vol.uuid).await,
        "uuid reserved"
    );
    let mut member = redis::cmd("SISMEMBER");
    member.arg(&vol.global.vols).arg(VOLUME_ID);
    assert_eq!(query::<i64>(pool, &member).await, 1, "id reserved");
    if let Some(owner) = owner {
        assert_eq!(
            hget(pool, &vol.global.vol_init_owner, &VOLUME_ID.to_string())
                .await
                .as_deref(),
            Some(owner)
        );
    }
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn delayed_stage_after_empty_slot_recovery_is_fenced_on_live_redis() {
    let Some(server) = DisposableRedisServer::start(
        "delayed_stage_after_empty_slot_recovery_is_fenced_on_live_redis",
    ) else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let pool = vol.pool.as_ref();
        install_layout_and_library(pool, &vol.global, &ctx())
            .await
            .expect("layout installs");
        let name = "t1043-late-stage";
        let info = FormatInfo::new(
            name.to_owned(),
            vol.uuid.clone(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".to_owned(),
                bucket: "t1043-bucket".to_owned(),
                access_key: "t1043-access".to_owned(),
                secret_key: "t1043-secret".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info");
        // 1) Stage still in flight and its fence lost: the slot is empty, the
        //    reservation is kept until explicit recovery.
        let stage_fault = ActivateFaultTransport {
            inner: Arc::clone(&vol.pool),
            function: FN_STAGE_VOLUME_INIT,
            commit_before_drop: false,
            injected: AtomicUsize::new(0),
            delayed_activate_cmd: Mutex::new(None),
            drop_followup: Some(FN_ABORT_VOLUME_INIT),
            followup_dropped: AtomicUsize::new(0),
        };
        let err = initialize_volume(
            &stage_fault,
            &vol.prefix,
            VOLUME_ID,
            &info,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SharedMetadataError::RepairRequired { .. }),
            "{err:?}"
        );
        assert_reserved(pool, &vol, name, None).await;

        // Empty-slot recovery fences the token and releases the reservation...
        let recovery = recover_volume_init(pool, &vol.prefix, VOLUME_ID, &info, &ctx())
            .await
            .expect("empty-slot recovery");
        assert!(matches!(recovery, VolumeInitRecovery::RolledBack));
        assert!(!hexists(pool, &vol.global.vol_names, name).await);
        assert!(!hexists(pool, &vol.global.vol_init_owner, &VOLUME_ID.to_string()).await);

        // ...so the delayed stage that lands afterwards is refused with zero writes.
        let delayed_stage = stage_fault.take_delayed_cmd().expect("captured stage");
        let (reply, _) = pool
            .execute_fcall_waitaof(&delayed_stage, &CancellationToken::new())
            .await
            .expect("delayed stage executes");
        let refused = decode_stage_volume_init_reply(reply).unwrap_err();
        assert!(
            matches!(refused, SharedMetadataError::Storage { .. }),
            "delayed stage must be refused as VOLUME_INIT_ABORTED, got {refused:?}"
        );
        assert_no_init_state_beyond_fences(pool, &vol.keys, "fenced delayed stage").await;

        // A plain retry with a fresh token then completes.
        initialize_volume(
            pool,
            &vol.prefix,
            VOLUME_ID,
            &info,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .expect("initialization completes after the late stage is fenced");
        assert_eq!(
            hget(pool, &vol.keys.meta, "state").await.as_deref(),
            Some("active")
        );
        assert_reserved(pool, &vol, name, None).await;

        // 2) Stage still in flight but its fence delivered: `initialize_volume`
        //    fences the empty slot itself, releases the reservation at once, and
        //    the delayed stage is refused without any recovery call.
        let vol2_keys = VolumeKeys::new(&vol.prefix, 2).expect("vol 2 keys");
        let vol2_name = "t1043-late-stage-direct";
        let vol2_uuid = Uuid::new_v4().to_string();
        let mut info2 = info.clone();
        info2.name = vol2_name.to_owned();
        info2.uuid = vol2_uuid.clone();
        let stage_fault = ActivateFaultTransport {
            inner: Arc::clone(&vol.pool),
            function: FN_STAGE_VOLUME_INIT,
            commit_before_drop: false,
            injected: AtomicUsize::new(0),
            delayed_activate_cmd: Mutex::new(None),
            drop_followup: None,
            followup_dropped: AtomicUsize::new(0),
        };
        let err = initialize_volume(
            &stage_fault,
            &vol.prefix,
            2,
            &info2,
            &VolumeSettings::default(),
            &validate_volume_crypto_provisioning(4096, &encryption_fixture()).expect("identity"),
            &ctx(),
        )
        .await
        .unwrap_err();
        assert!(
            matches!(err, SharedMetadataError::Unavailable { .. }),
            "{err:?}"
        );
        assert!(!hexists(pool, &vol.global.vol_names, vol2_name).await);
        assert!(!hexists(pool, &vol.global.vol_uuids, &vol2_uuid).await);
        assert!(!hexists(pool, &vol.global.vol_init_owner, "2").await);
        let delayed_stage = stage_fault.take_delayed_cmd().expect("captured stage");
        let (reply, _) = pool
            .execute_fcall_waitaof(&delayed_stage, &CancellationToken::new())
            .await
            .expect("delayed stage executes");
        assert!(
            decode_stage_volume_init_reply(reply).is_err(),
            "delayed stage after an in-place fence must be refused"
        );
        assert_no_init_state_beyond_fences(pool, &vol2_keys, "fenced delayed stage (direct)").await;
        unlink_volume_keys(pool, &vol2_keys, &ctx())
            .await
            .expect("vol2 cleanup");
    })
    .await;
}

// ---------------------------------------------------------------------------
// chunked serving checkpoints, leases, pins, reaping, and pruning
// ---------------------------------------------------------------------------

/// Baseline encoding published by `sfs_commit_checkpoint` (format 4, schema 1).
const BASELINE: (i16, i16) = (4, 1);
/// 2.5 MiB: three chunks, the last one partial.
const MULTI_CHUNK_BYTES: usize = 2_621_440;

fn maintenance_fence() -> MaintenanceFence {
    MaintenanceFence {
        policy_epoch: 0,
        capabilities: BTreeSet::new(),
        deletion_format: 6,
        deletion_volume_format: 7,
    }
}

fn checkpoint_query(
    min_format: i16,
    max_format: i16,
    excluded: Vec<(i16, i16, i64)>,
) -> CompatibleCheckpointQuery {
    CompatibleCheckpointQuery {
        min_format,
        max_format,
        min_schema: 1,
        max_schema: 1,
        excluded,
    }
}

fn baseline_query() -> CompatibleCheckpointQuery {
    checkpoint_query(BASELINE.0, BASELINE.0, Vec::new())
}

/// Deterministic bytes whose value also varies per MiB, so a misordered chunk is visible.
fn pattern_bytes(len: usize, seed: u8) -> Vec<u8> {
    (0..len)
        .map(|k| {
            (k as u8)
                .wrapping_mul(31)
                .wrapping_add((k >> 20) as u8)
                .wrapping_add(seed)
        })
        .collect()
}

fn sha256_of(bytes: &[u8]) -> [u8; 32] {
    Sha256::digest(bytes).into()
}

fn sha256_hex(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    sha256_of(bytes)
        .iter()
        .fold(String::new(), |mut out, byte| {
            let _ = write!(out, "{byte:02x}");
            out
        })
}

/// Publishes events `1..=count`, one single-event batch each.
async fn publish_batches(adapter: &RedisEventLogAdapter, session: &Session, count: usize) {
    for index in 0..count {
        publish(
            adapter,
            &request(
                &client_name(0),
                session.fence(),
                vec![batch(vec![remove_attr(ino_for(0, index, 0))])],
            ),
        )
        .await;
    }
}

async fn claim_lease(adapter: &RedisEventLogAdapter, owner: &str) -> LeaseToken {
    SharedCheckpointPort::claim_checkpoint_lease(
        adapter,
        VOLUME_ID,
        owner,
        Duration::from_secs(60),
        &ctx(),
    )
    .await
    .expect("checkpoint lease claim succeeds")
    .expect("checkpoint lease is free")
}

/// Publishes a checkpoint through the shared port, reading the head state for
/// the publication envelope. Errors are returned for the caller to assert on.
async fn publish_ckpt(
    adapter: &RedisEventLogAdapter,
    session: &Session,
    lease: &LeaseToken,
    version: i64,
    bytes: &[u8],
    format: i16,
    schema: i16,
) -> Result<CheckpointPublishResponse, SharedMetadataError> {
    let head = adapter
        .read_head_state(VOLUME_ID, &ctx())
        .await
        .expect("head state reads");
    let request = CheckpointPublishRequest {
        volume_id: VOLUME_ID,
        metadata_format_version: head.metadata_format_version,
        head_version: head.head_version,
        checkpoint_version: version,
        total_event_payload_bytes: head.total_event_payload_bytes,
        checkpoint_bytes: Arc::new(bytes.to_vec()),
        checkpoint_sha256: sha256_of(bytes),
        format_info_bytes: Vec::new(),
        encoding: CheckpointEncoding { format, schema },
        fence: session.fence(),
        lease: lease.clone(),
    };
    SharedCheckpointPort::publish_checkpoint(adapter, &request, &ctx()).await
}

/// Runs a durable `FCALL` directly on the volume's pool and returns the raw reply.
async fn fcall_raw(vol: &LiveVolume, cmd: &redis::Cmd) -> Value {
    let (value, _durability) =
        RedisCommandTransport::execute_fcall_waitaof(vol.pool.as_ref(), cmd, &ctx())
            .await
            .expect("durable FCALL succeeds");
    value
}

async fn key_exists(pool: &RedisPool, key: &str) -> bool {
    let mut cmd = redis::cmd("EXISTS");
    cmd.arg(key);
    query::<i64>(pool, &cmd).await == 1
}

async fn hash_len(pool: &RedisPool, key: &str) -> i64 {
    let mut cmd = redis::cmd("HLEN");
    cmd.arg(key);
    query(pool, &cmd).await
}

async fn zset_add(pool: &RedisPool, key: &str, score: i64, member: &str) {
    let mut cmd = redis::cmd("ZADD");
    cmd.arg(key).arg(score).arg(member);
    let _: i64 = query(pool, &cmd).await;
}

async fn zset_remove(pool: &RedisPool, key: &str, member: &str) {
    let mut cmd = redis::cmd("ZREM");
    cmd.arg(key).arg(member);
    let _: i64 = query(pool, &cmd).await;
}

/// Generation recorded in the published manifest of `encoding` (for example "4:1").
async fn indexed_generation(vol: &LiveVolume, encoding: &str) -> u64 {
    let raw = hget_bytes(vol.pool.as_ref(), &vol.keys.chk_index, encoding)
        .await
        .expect("manifest is published");
    let manifest: serde_json::Value = serde_json::from_slice(&raw).expect("manifest is JSON");
    match &manifest["gen"] {
        serde_json::Value::String(text) => text.parse().expect("generation is numeric"),
        other => other.as_u64().expect("generation is numeric"),
    }
}

async fn event_floor(adapter: &RedisEventLogAdapter) -> i64 {
    adapter
        .read_head_state(VOLUME_ID, &ctx())
        .await
        .expect("head state reads")
        .event_log_prune_floor
}

/// Runs single-volume prune steps until none is eligible. Bounded; no sleeps.
async fn prune_until_idle(adapter: &RedisEventLogAdapter, max_batches: usize, bound: usize) {
    for _ in 0..bound {
        let request = EventLogPruneRequest {
            volume_id: VOLUME_ID,
            max_batches,
            fence: maintenance_fence(),
        };
        let step = SharedCheckpointPort::prune_event_log(adapter, &request, &ctx())
            .await
            .expect("prune step succeeds");
        if step.is_none() {
            return;
        }
    }
    panic!("prune did not reach idle within {bound} steps");
}

// ---------------------------------------------------------------------------
// Test A: multi-chunk round trip and head state
// ---------------------------------------------------------------------------

async fn checkpoint_round_trip_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-a").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 10).await;
    let lease = claim_lease(&adapter, "ckpt-a").await;

    let bytes = pattern_bytes(MULTI_CHUNK_BYTES, 1);
    let response = publish_ckpt(&adapter, &session, &lease, 6, &bytes, 4, 1)
        .await
        .expect("baseline checkpoint publishes");
    assert_eq!(response.publication_generation, 1);
    assert_eq!(response.checkpoint_version, 6);

    let result = adapter
        .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
        .await
        .expect("compatible checkpoint reads");
    let descriptor = &result.descriptor;
    assert_eq!(
        descriptor.checkpoint_bytes, bytes,
        "all chunks reassemble in order"
    );
    assert_eq!(descriptor.checkpoint_sha256, sha256_of(&bytes));
    assert_eq!(descriptor.checkpoint_version, 6);
    assert_eq!(descriptor.remote_head_version, 10);
    assert_eq!(descriptor.checkpoint_encoding, None);
    assert_eq!(descriptor.publication_state, "published");
    assert_eq!(result.event_log_prune_floor, 0);

    let head = adapter
        .read_head_state(VOLUME_ID, &ctx())
        .await
        .expect("head state reads");
    assert_eq!(head.checkpoint_version, 6);
    assert!(head.checkpoint_published);
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn checkpoint_round_trips_multi_chunk_payload_and_updates_head_state() {
    let Some(server) = DisposableRedisServer::start(
        "checkpoint_round_trips_multi_chunk_payload_and_updates_head_state",
    ) else {
        return;
    };
    run_live(server.url(), checkpoint_round_trip_scenario).await;
}

// ---------------------------------------------------------------------------
// Test B: lease renewal, takeover, and publisher fencing
// ---------------------------------------------------------------------------

async fn checkpoint_lease_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-b").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 10).await;

    let a = claim_lease(&adapter, "a").await;
    assert_eq!(a.fencing_token, 1, "first claim starts at token 1");
    let renewed = claim_lease(&adapter, "a").await;
    assert_eq!(
        renewed.fencing_token, 1,
        "the same owner renewing a live lease keeps its token"
    );
    let busy = SharedCheckpointPort::claim_checkpoint_lease(
        &adapter,
        VOLUME_ID,
        "b",
        Duration::from_secs(60),
        &ctx(),
    )
    .await
    .expect("claim by b succeeds");
    assert!(busy.is_none(), "a live lease held by a refuses b");

    SharedCheckpointPort::release_checkpoint_lease(&adapter, VOLUME_ID, &a, &ctx())
        .await
        .expect("release of a's lease succeeds");
    let b = claim_lease(&adapter, "b").await;
    assert_eq!(
        b.fencing_token, 2,
        "takeover after release increments the token"
    );

    let stale = publish_ckpt(&adapter, &session, &a, 6, &pattern_bytes(1024, 2), 4, 1).await;
    assert!(
        matches!(
            stale,
            Err(SharedMetadataError::LeaseLost {
                lease_kind: "checkpoint",
                ..
            })
        ),
        "a stale publisher must be fenced, got {stale:?}"
    );
    publish_ckpt(&adapter, &session, &b, 6, &pattern_bytes(1024, 3), 4, 1)
        .await
        .expect("the current lease holder publishes");
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn checkpoint_lease_renews_takes_over_and_fences_stale_publisher() {
    let Some(server) = DisposableRedisServer::start(
        "checkpoint_lease_renews_takes_over_and_fences_stale_publisher",
    ) else {
        return;
    };
    run_live(server.url(), checkpoint_lease_scenario).await;
}

// ---------------------------------------------------------------------------
// Test C: advancing version requirement and superseded-generation reaping
// ---------------------------------------------------------------------------

async fn superseded_generation_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-c").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 10).await;
    let lease = claim_lease(&adapter, "ckpt-c").await;

    let v4 = pattern_bytes(MULTI_CHUNK_BYTES, 4);
    publish_ckpt(&adapter, &session, &lease, 4, &v4, 4, 1)
        .await
        .expect("version 4 publishes");
    let repeated = publish_ckpt(&adapter, &session, &lease, 4, &v4, 4, 1).await;
    assert!(
        matches!(
            repeated,
            Err(SharedMetadataError::LeaseLost {
                lease_kind: "checkpoint",
                ..
            })
        ),
        "an equal version must not advance the publication, got {repeated:?}"
    );

    let old_generation = indexed_generation(&vol, "4:1").await;
    let old_chunks = chunk_count(v4.len()) as u64;
    for index in 0..old_chunks {
        assert!(
            key_exists(
                vol.pool.as_ref(),
                &vol.keys.checkpoint_blob_key(old_generation, index)
            )
            .await,
            "generation {old_generation} chunk {index} exists before supersession"
        );
    }

    let response = publish_ckpt(
        &adapter,
        &session,
        &lease,
        8,
        &pattern_bytes(MULTI_CHUNK_BYTES, 8),
        4,
        1,
    )
    .await
    .expect("version 8 publishes");
    assert_eq!(response.publication_generation, 2);

    for index in 0..old_chunks {
        assert!(
            !key_exists(
                vol.pool.as_ref(),
                &vol.keys.checkpoint_blob_key(old_generation, index)
            )
            .await,
            "superseded generation {old_generation} chunk {index} is reclaimed"
        );
    }
    assert_eq!(
        hash_len(vol.pool.as_ref(), &vol.keys.chk_reap).await,
        0,
        "no retired generation remains queued"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn checkpoint_requires_advancing_version_and_reaps_superseded_generation() {
    let Some(server) = DisposableRedisServer::start(
        "checkpoint_requires_advancing_version_and_reaps_superseded_generation",
    ) else {
        return;
    };
    run_live(server.url(), superseded_generation_scenario).await;
}

// ---------------------------------------------------------------------------
// Test D: reader pins block reaping until released
// ---------------------------------------------------------------------------

async fn pinned_reader_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-d").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 10).await;
    let lease = claim_lease(&adapter, "ckpt-d").await;
    publish_ckpt(
        &adapter,
        &session,
        &lease,
        4,
        &pattern_bytes(MULTI_CHUNK_BYTES, 5),
        4,
        1,
    )
    .await
    .expect("version 4 publishes");

    let pin = pin_checkpoint_cmd(
        vol.keys.pin_checkpoint_keys(),
        "r1",
        60_000,
        &baseline_query(),
    );
    let pinned = decode_pin_checkpoint_reply(fcall_raw(&vol, &pin).await).expect("pin succeeds");
    assert_eq!(pinned.checkpoint_version, 4);

    publish_ckpt(
        &adapter,
        &session,
        &lease,
        8,
        &pattern_bytes(MULTI_CHUNK_BYTES, 6),
        4,
        1,
    )
    .await
    .expect("version 8 publishes while v4 is pinned");

    let blocked = adapter
        .reap_retired_checkpoints(VOLUME_ID, 8, &ctx())
        .await
        .expect("reap pass succeeds");
    assert_eq!(
        blocked.pinned_generations, 1,
        "the pinned generation is skipped"
    );
    assert!(
        blocked.more_remaining,
        "the pinned generation remains queued"
    );
    for index in 0..chunk_count(MULTI_CHUNK_BYTES) as u64 {
        assert!(
            key_exists(
                vol.pool.as_ref(),
                &vol.keys.checkpoint_blob_key(pinned.generation, index)
            )
            .await,
            "pinned chunk {index} survives reaping"
        );
    }

    let unpin = unpin_checkpoint_cmd(vol.keys.unpin_checkpoint_keys(), pinned.generation, "r1");
    fcall_raw(&vol, &unpin).await;
    let reaped = adapter
        .reap_retired_checkpoints(VOLUME_ID, 8, &ctx())
        .await
        .expect("reap pass succeeds after unpin");
    assert_eq!(reaped.pinned_generations, 0);
    assert_eq!(
        reaped.chunks_unlinked,
        chunk_count(MULTI_CHUNK_BYTES) as u64
    );
    for index in 0..chunk_count(MULTI_CHUNK_BYTES) as u64 {
        assert!(
            !key_exists(
                vol.pool.as_ref(),
                &vol.keys.checkpoint_blob_key(pinned.generation, index)
            )
            .await,
            "unpinned chunk {index} is reclaimed"
        );
    }
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn pinned_reader_blocks_reaping_until_unpinned() {
    let Some(server) = DisposableRedisServer::start("pinned_reader_blocks_reaping_until_unpinned")
    else {
        return;
    };
    run_live(server.url(), pinned_reader_scenario).await;
}

// ---------------------------------------------------------------------------
// Test E: crashed upload never exposes a partial generation
// ---------------------------------------------------------------------------

async fn crashed_upload_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-e").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 10).await;
    let lease = claim_lease(&adapter, "ckpt-e").await;
    let v4 = pattern_bytes(MULTI_CHUNK_BYTES, 7);
    publish_ckpt(&adapter, &session, &lease, 4, &v4, 4, 1)
        .await
        .expect("baseline version 4 publishes");

    // Simulate a publisher that stages version 8 (three chunks), uploads one, and dies.
    let v8 = pattern_bytes(MULTI_CHUNK_BYTES, 8);
    let head = adapter
        .read_head_state(VOLUME_ID, &ctx())
        .await
        .expect("head state reads");
    let begin = LuaBeginCheckpoint {
        fence: session.fence(),
        lease_owner: lease.owner.clone(),
        lease_token: lease.fencing_token,
        format: 4,
        schema: 1,
        checkpoint_version: 8,
        total_event_payload_bytes: head.total_event_payload_bytes as u64,
        byte_len: v8.len() as u64,
        chunks: chunk_count(v8.len()) as u64,
        sha256_hex: sha256_hex(&v8),
    };
    let begin_cmd = begin_checkpoint_cmd(vol.keys.begin_checkpoint_keys(), &begin);
    let (orphan, _) = decode_begin_checkpoint_reply(fcall_raw(&vol, &begin_cmd).await)
        .expect("begin stages a generation");
    let first_blob = vol.keys.checkpoint_blob_key(orphan, 0);
    let put = put_checkpoint_chunk_cmd(
        vol.keys.put_checkpoint_chunk_keys(),
        &first_blob,
        &lease,
        orphan,
        0,
        &v8[..CHECKPOINT_CHUNK_BYTES],
    );
    fcall_raw(&vol, &put).await;
    // No commit: the publisher crashed here.

    let visible = adapter
        .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
        .await
        .expect("compatible checkpoint reads");
    assert_eq!(visible.descriptor.checkpoint_version, 4);
    assert_eq!(
        visible.descriptor.checkpoint_bytes, v4,
        "partial version 8 is invisible"
    );
    assert!(
        key_exists(vol.pool.as_ref(), &first_blob).await,
        "the orphan chunk is uploaded"
    );
    assert!(
        hexists(
            vol.pool.as_ref(),
            &vol.keys.chk_staging,
            &orphan.to_string()
        )
        .await,
        "the orphan generation is staged"
    );

    // The next normal publication retires and reclaims the orphan generation.
    publish_ckpt(
        &adapter,
        &session,
        &lease,
        9,
        &pattern_bytes(MULTI_CHUNK_BYTES, 9),
        4,
        1,
    )
    .await
    .expect("version 9 publishes after the crash");
    assert!(
        !key_exists(vol.pool.as_ref(), &first_blob).await,
        "the orphan chunk is reclaimed"
    );
    assert!(
        !hexists(
            vol.pool.as_ref(),
            &vol.keys.chk_staging,
            &orphan.to_string()
        )
        .await,
        "no orphan staging entry remains"
    );
    assert_eq!(hash_len(vol.pool.as_ref(), &vol.keys.chk_staging).await, 0);
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn crash_during_checkpoint_upload_never_exposes_partial_generation() {
    let Some(server) = DisposableRedisServer::start(
        "crash_during_checkpoint_upload_never_exposes_partial_generation",
    ) else {
        return;
    };
    run_live(server.url(), crashed_upload_scenario).await;
}

// ---------------------------------------------------------------------------
// Test F: prune floor bounded by checkpoint and snapshot sources
// ---------------------------------------------------------------------------

async fn prune_bounds_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-f").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 20).await;
    let lease = claim_lease(&adapter, "ckpt-f").await;
    publish_ckpt(
        &adapter,
        &session,
        &lease,
        12,
        &pattern_bytes(4096, 10),
        4,
        1,
    )
    .await
    .expect("checkpoint v12 publishes");

    // A retained snapshot source at version 9 bounds pruning below the checkpoint.
    zset_add(vol.pool.as_ref(), &vol.keys.snap_src_floor, 9, "s1").await;
    prune_until_idle(&adapter, 4, 16).await;
    assert_eq!(
        event_floor(&adapter).await,
        9,
        "the snapshot source floor bounds pruning"
    );

    zset_remove(vol.pool.as_ref(), &vol.keys.snap_src_floor, "s1").await;
    prune_until_idle(&adapter, 4, 16).await;
    assert_eq!(
        event_floor(&adapter).await,
        12,
        "the published checkpoint bounds pruning"
    );

    let below = adapter
        .read_event_page(&page_request(5, 20, 64, FULL_PAGE_BYTES), &ctx())
        .await;
    assert!(
        matches!(
            below,
            Err(SharedMetadataError::RebootstrapRequired {
                local_version: 5,
                retained_floor: 12,
                ..
            })
        ),
        "a cursor below the floor requires rebootstrap, got {below:?}"
    );

    let checkpoint = adapter
        .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
        .await
        .expect("checkpoint covers the floor");
    assert_eq!(checkpoint.descriptor.checkpoint_version, 12);
    assert_eq!(checkpoint.event_log_prune_floor, 12);

    let replay = adapter
        .read_event_page(&page_request(12, 20, 64, FULL_PAGE_BYTES), &ctx())
        .await
        .expect("replay from the floor succeeds");
    let versions: Vec<i64> = replay.rows.iter().map(|row| row.batch_version).collect();
    assert_eq!(versions, (13..=20).collect::<Vec<i64>>());
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn prune_respects_checkpoint_and_snapshot_floor_and_replay_rebootstraps() {
    let Some(server) = DisposableRedisServer::start(
        "prune_respects_checkpoint_and_snapshot_floor_and_replay_rebootstraps",
    ) else {
        return;
    };
    run_live(server.url(), prune_bounds_scenario).await;
}

// ---------------------------------------------------------------------------
// Test G: concurrent prune and replay never observe a hole
// ---------------------------------------------------------------------------

async fn concurrent_prune_and_replay_scenario(vol: Arc<LiveVolume>) {
    const TARGET: i64 = 40;
    const MAX_PRUNE_CALLS: usize = 64;
    const MAX_READS: usize = 256;

    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-g").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 40).await;
    let lease = claim_lease(&adapter, "ckpt-g").await;
    publish_ckpt(
        &adapter,
        &session,
        &lease,
        TARGET,
        &pattern_bytes(4096, 11),
        4,
        1,
    )
    .await
    .expect("checkpoint v40 publishes");

    let pruner_adapter = vol.adapter();
    let pruner = tokio::spawn(async move {
        for call in 0..MAX_PRUNE_CALLS {
            let request = EventLogPruneRequest {
                volume_id: VOLUME_ID,
                max_batches: 1,
                fence: maintenance_fence(),
            };
            let call_ctx = ctx();
            let step = SharedCheckpointPort::prune_event_log(&pruner_adapter, &request, &call_ctx)
                .await
                .expect("prune step succeeds");
            if step.is_none() {
                return call;
            }
        }
        panic!("prune did not reach idle within {MAX_PRUNE_CALLS} calls");
    });

    let mut after = 0_i64;
    let mut pages = 0_usize;
    let mut rebootstraps = 0_usize;
    while after < TARGET {
        assert!(
            pages + rebootstraps < MAX_READS,
            "replay did not converge to the target"
        );
        match adapter
            .read_event_page(&page_request(after, TARGET, 4, FULL_PAGE_BYTES), &ctx())
            .await
        {
            Ok(page) => {
                pages += 1;
                let last = page
                    .last_batch_version
                    .expect("a page below the target carries batches");
                let versions: Vec<i64> = page.rows.iter().map(|row| row.batch_version).collect();
                assert_eq!(
                    versions,
                    (after + 1..=last).collect::<Vec<i64>>(),
                    "a page after {after} is contiguous and complete"
                );
                after = last;
            }
            Err(SharedMetadataError::RebootstrapRequired { retained_floor, .. }) => {
                rebootstraps += 1;
                let checkpoint = adapter
                    .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
                    .await
                    .expect("checkpoint covers the prune floor");
                assert!(
                    checkpoint.event_log_prune_floor >= retained_floor,
                    "the floor never moves backwards"
                );
                after = checkpoint.event_log_prune_floor;
            }
            Err(other) => panic!("replay after {after} failed with {other:?}"),
        }
    }

    pruner.await.expect("pruner task completes");
    assert_eq!(
        event_floor(&adapter).await,
        TARGET,
        "the pruner reaches the checkpoint bound"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn concurrent_prune_and_replay_never_return_holes() {
    let Some(server) =
        DisposableRedisServer::start("concurrent_prune_and_replay_never_return_holes")
    else {
        return;
    };
    run_live(server.url(), concurrent_prune_and_replay_scenario).await;
}

// ---------------------------------------------------------------------------
// Test H: encoding selection, exclusions, and the no-checkpoint refusal
// ---------------------------------------------------------------------------

async fn alternate_encoding_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-h").await;
    let (adapter, _) = vol.bound_adapter().await;

    let missing = adapter
        .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
        .await;
    assert!(
        matches!(
            missing,
            Err(SharedMetadataError::NeedCompatibleCheckpoint { replay_floor: 0 })
        ),
        "a fresh volume without checkpoints needs one, got {missing:?}"
    );

    publish_batches(&adapter, &session, 10).await;
    let lease = claim_lease(&adapter, "ckpt-h").await;
    let baseline_bytes = pattern_bytes(4096, 12);
    let alternate_bytes = pattern_bytes(4096, 13);
    publish_ckpt(&adapter, &session, &lease, 6, &baseline_bytes, 4, 1)
        .await
        .expect("baseline 4:1 at v6 publishes");
    publish_ckpt(&adapter, &session, &lease, 6, &alternate_bytes, 5, 1)
        .await
        .expect("alternate 5:1 at v6 publishes with the same lease");

    let newer = adapter
        .read_compatible_checkpoint(VOLUME_ID, &checkpoint_query(4, 5, Vec::new()), &ctx())
        .await
        .expect("range 4..=5 reads");
    assert_eq!(
        newer.descriptor.checkpoint_encoding,
        Some(CheckpointEncoding {
            format: 5,
            schema: 1
        }),
        "the newer encoding wins a tie at the same version"
    );
    assert_eq!(newer.descriptor.checkpoint_bytes, alternate_bytes);
    assert_eq!(
        newer.descriptor.checkpoint_sha256,
        sha256_of(&alternate_bytes)
    );

    let excluded = adapter
        .read_compatible_checkpoint(VOLUME_ID, &checkpoint_query(4, 5, vec![(5, 1, 6)]), &ctx())
        .await
        .expect("range 4..=5 with an exclusion reads");
    assert_eq!(
        excluded.descriptor.checkpoint_encoding, None,
        "an excluded alternate falls back to the baseline"
    );
    assert_eq!(excluded.descriptor.checkpoint_bytes, baseline_bytes);

    let baseline = adapter
        .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
        .await
        .expect("range 4..=4 reads");
    assert_eq!(baseline.descriptor.checkpoint_encoding, None);
    assert_eq!(baseline.descriptor.checkpoint_bytes, baseline_bytes);
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn alternate_encoding_selection_prefers_newer_encoding_and_honors_exclusions() {
    let Some(server) = DisposableRedisServer::start(
        "alternate_encoding_selection_prefers_newer_encoding_and_honors_exclusions",
    ) else {
        return;
    };
    run_live(server.url(), alternate_encoding_scenario).await;
}

// ---------------------------------------------------------------------------
// Test I: staging guards (immutable chunks, byte totals, generation sequence, TTL)
// ---------------------------------------------------------------------------

async fn staging_guards_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-i").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 10).await;
    let pool = vol.pool.as_ref();

    // An oversized lease TTL is refused before any write, so the lease stays free.
    let oversized = SharedCheckpointPort::claim_checkpoint_lease(
        &adapter,
        VOLUME_ID,
        "ckpt-greedy",
        MAX_CHECKPOINT_LEASE_TTL + Duration::from_secs(1),
        &ctx(),
    )
    .await;
    assert!(
        matches!(oversized, Err(SharedMetadataError::Storage { .. })),
        "oversized ttl is refused, got {oversized:?}"
    );
    assert_eq!(
        hash_len(pool, &vol.keys.chk_lease).await,
        0,
        "no lease was written"
    );
    let lease = claim_lease(&adapter, "ckpt-i").await;

    let head = adapter
        .read_head_state(VOLUME_ID, &ctx())
        .await
        .expect("head state reads");
    let bytes = pattern_bytes(MULTI_CHUNK_BYTES, 3);
    let begin = |total: u64| LuaBeginCheckpoint {
        fence: session.fence(),
        lease_owner: lease.owner.clone(),
        lease_token: lease.fencing_token,
        format: 4,
        schema: 1,
        checkpoint_version: 6,
        total_event_payload_bytes: total,
        byte_len: bytes.len() as u64,
        chunks: chunk_count(bytes.len()) as u64,
        sha256_hex: sha256_hex(&bytes),
    };
    let volume_total = head.total_event_payload_bytes as u64;

    // Checkpoint progress can never exceed the volume's event byte total.
    let ahead = decode_begin_checkpoint_reply(
        fcall_raw(
            &vol,
            &begin_checkpoint_cmd(vol.keys.begin_checkpoint_keys(), &begin(volume_total + 1)),
        )
        .await,
    );
    assert!(
        matches!(ahead, Err(SharedMetadataError::Storage { .. })),
        "checkpoint bytes ahead of the volume are refused, got {ahead:?}"
    );

    // A present but malformed generation sequence fails closed. Nothing is
    // staged yet, so a silent fallback to zero would succeed with generation 1:
    // only the malformed-value check can refuse this begin.
    assert_eq!(hash_len(pool, &vol.keys.chk_staging).await, 0);
    assert_eq!(hash_len(pool, &vol.keys.chk_active).await, 0);
    hset(pool, &vol.keys.meta, &[("checkpoint_gen_seq", "corrupt")]).await;
    let corrupt = decode_begin_checkpoint_reply(
        fcall_raw(
            &vol,
            &begin_checkpoint_cmd(vol.keys.begin_checkpoint_keys(), &begin(volume_total)),
        )
        .await,
    );
    assert!(
        matches!(corrupt, Err(SharedMetadataError::Integrity { .. })),
        "a corrupt generation sequence is refused, got {corrupt:?}"
    );
    assert_eq!(
        hash_len(pool, &vol.keys.chk_staging).await,
        0,
        "nothing was staged"
    );
    let mut clear_seq = redis::cmd("HDEL");
    clear_seq.arg(&vol.keys.meta).arg("checkpoint_gen_seq");
    let _: i64 = query(pool, &clear_seq).await;

    let (generation, _) = decode_begin_checkpoint_reply(
        fcall_raw(
            &vol,
            &begin_checkpoint_cmd(vol.keys.begin_checkpoint_keys(), &begin(volume_total)),
        )
        .await,
    )
    .expect("begin stages a generation");
    let blob = vol.keys.checkpoint_blob_key(generation, 0);
    let put = |chunk: &[u8]| {
        put_checkpoint_chunk_cmd(
            vol.keys.put_checkpoint_chunk_keys(),
            &blob,
            &lease,
            generation,
            0,
            chunk,
        )
    };
    let original = &bytes[..CHECKPOINT_CHUNK_BYTES];
    assert_eq!(
        decode_put_checkpoint_chunk_reply(fcall_raw(&vol, &put(original)).await).expect("put"),
        1
    );
    assert_eq!(
        decode_put_checkpoint_chunk_reply(fcall_raw(&vol, &put(original)).await)
            .expect("identical retry"),
        1,
        "an identical retry is a no-op"
    );
    let mut conflicting = original.to_vec();
    conflicting[0] ^= 0xff;
    let conflict = decode_put_checkpoint_chunk_reply(fcall_raw(&vol, &put(&conflicting)).await);
    assert!(
        matches!(conflict, Err(SharedMetadataError::Storage { .. })),
        "different bytes for a stored chunk are refused, got {conflict:?}"
    );
    let mut get = redis::cmd("GET");
    get.arg(&blob);
    let stored: Vec<u8> = query(pool, &get).await;
    assert_eq!(stored, original, "the stored chunk is unchanged");

    // An exhausted sequence (2^53 - 1) is refused before any write.
    hset(
        pool,
        &vol.keys.meta,
        &[("checkpoint_gen_seq", "9007199254740991")],
    )
    .await;
    let exhausted = decode_begin_checkpoint_reply(
        fcall_raw(
            &vol,
            &begin_checkpoint_cmd(vol.keys.begin_checkpoint_keys(), &begin(volume_total)),
        )
        .await,
    );
    assert!(
        matches!(exhausted, Err(SharedMetadataError::Integrity { .. })),
        "an exhausted generation sequence is refused, got {exhausted:?}"
    );
    assert_eq!(
        hget_bytes(pool, &vol.keys.meta, "checkpoint_gen_seq").await,
        Some(b"9007199254740991".to_vec()),
        "the refused begin wrote nothing"
    );
    // Rewinding the sequence onto a staged generation is refused too.
    hset(
        pool,
        &vol.keys.meta,
        &[("checkpoint_gen_seq", &(generation - 1).to_string())],
    )
    .await;
    let reuse = decode_begin_checkpoint_reply(
        fcall_raw(
            &vol,
            &begin_checkpoint_cmd(vol.keys.begin_checkpoint_keys(), &begin(volume_total)),
        )
        .await,
    );
    assert!(
        matches!(reuse, Err(SharedMetadataError::Integrity { .. })),
        "reusing a staged generation is refused, got {reuse:?}"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn checkpoint_staging_guards_refuse_conflicts_and_corruption() {
    let Some(server) =
        DisposableRedisServer::start("checkpoint_staging_guards_refuse_conflicts_and_corruption")
    else {
        return;
    };
    run_live(server.url(), staging_guards_scenario).await;
}

// ---------------------------------------------------------------------------
// Test J: an interrupted commit is never acknowledged and is repaired safely
// ---------------------------------------------------------------------------

async fn partial_commit_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-j").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 12).await;
    let pool = vol.pool.as_ref();
    let lease = claim_lease(&adapter, "ckpt-j").await;
    let v4 = pattern_bytes(MULTI_CHUNK_BYTES, 4);
    publish_ckpt(&adapter, &session, &lease, 4, &v4, 4, 1)
        .await
        .expect("baseline version 4 publishes");
    let gen4 = indexed_generation(&vol, "4:1").await;

    // Stage and fully upload version 8.
    let v8 = pattern_bytes(MULTI_CHUNK_BYTES, 8);
    let head = adapter
        .read_head_state(VOLUME_ID, &ctx())
        .await
        .expect("head state reads");
    let chunks = chunk_count(v8.len()) as u64;
    let begin = LuaBeginCheckpoint {
        fence: session.fence(),
        lease_owner: lease.owner.clone(),
        lease_token: lease.fencing_token,
        format: 4,
        schema: 1,
        checkpoint_version: 8,
        total_event_payload_bytes: head.total_event_payload_bytes as u64,
        byte_len: v8.len() as u64,
        chunks,
        sha256_hex: sha256_hex(&v8),
    };
    let (gen8, _) = decode_begin_checkpoint_reply(
        fcall_raw(
            &vol,
            &begin_checkpoint_cmd(vol.keys.begin_checkpoint_keys(), &begin),
        )
        .await,
    )
    .expect("begin stages version 8");
    for (index, chunk) in v8.chunks(CHECKPOINT_CHUNK_BYTES).enumerate() {
        let blob = vol.keys.checkpoint_blob_key(gen8, index as u64);
        let put = put_checkpoint_chunk_cmd(
            vol.keys.put_checkpoint_chunk_keys(),
            &blob,
            &lease,
            gen8,
            index as u64,
            chunk,
        );
        decode_put_checkpoint_chunk_reply(fcall_raw(&vol, &put).await).expect("chunk uploads");
    }

    // Simulate a commit that stopped right after its first two writes
    // (chk:active, then chk:index): meta, retirement, and staging cleanup never ran.
    let manifest = serde_json::json!({
        "gen": gen8.to_string(), "format": "4", "schema": "1", "version": "8",
        "chunks": chunks.to_string(), "len": v8.len().to_string(),
        "sha256": sha256_hex(&v8),
        "total_event_bytes": head.total_event_payload_bytes.to_string(),
        "published_at_ms": "1", "publication_generation": "2",
    })
    .to_string();
    let gen8_field = gen8.to_string();
    let active_value = format!("4:1:{chunks}");
    hset(
        pool,
        &vol.keys.chk_active,
        &[(gen8_field.as_str(), active_value.as_str())],
    )
    .await;
    hset(pool, &vol.keys.chk_index, &[("4:1", manifest.as_str())]).await;

    // Reconciliation sees a partial commit, never a committed one.
    let status_cmd =
        checkpoint_commit_status_cmd(vol.keys.checkpoint_commit_status_keys(), 4, 1, gen8);
    let status_reply: Value = query(pool, &status_cmd).await;
    let status = decode_checkpoint_commit_status_reply(status_reply, gen8).expect("status decodes");
    assert_eq!(status, CheckpointCommitStatus::Partial);

    // Reaping refuses a generation chk:index references, even if it is queued.
    let queued = format!("{chunks}:0");
    hset(
        pool,
        &vol.keys.chk_reap,
        &[(gen8_field.as_str(), queued.as_str())],
    )
    .await;
    let blobs: Vec<String> = (0..chunks)
        .map(|index| vol.keys.checkpoint_blob_key(gen8, index))
        .collect();
    let reap = reap_checkpoint_cmd(vol.keys.reap_checkpoint_keys(), &blobs, gen8, 0);
    assert_eq!(
        decode_reap_checkpoint_reply(fcall_raw(&vol, &reap).await).expect("reap decodes"),
        LuaReapReply::Referenced
    );
    for blob in &blobs {
        assert!(key_exists(pool, blob).await, "referenced chunks survive");
    }
    let mut hdel = redis::cmd("HDEL");
    hdel.arg(&vol.keys.chk_reap).arg(&gen8_field);
    let _: i64 = query(pool, &hdel).await;

    // A retirement stopped between its two writes leaves the old generation
    // queued and still active: reaping refuses it, and it is not lost.
    let gen4_field = gen4.to_string();
    hset(
        pool,
        &vol.keys.chk_reap,
        &[(gen4_field.as_str(), queued.as_str())],
    )
    .await;
    let gen4_blobs: Vec<String> = (0..chunks)
        .map(|index| vol.keys.checkpoint_blob_key(gen4, index))
        .collect();
    let reap4 = reap_checkpoint_cmd(vol.keys.reap_checkpoint_keys(), &gen4_blobs, gen4, 0);
    assert_eq!(
        decode_reap_checkpoint_reply(fcall_raw(&vol, &reap4).await).expect("reap decodes"),
        LuaReapReply::Referenced
    );
    assert!(
        hexists(pool, &vol.keys.chk_active, &gen4_field).await,
        "the queued generation is still protected"
    );

    // The next publication repairs the interrupted state: the referenced
    // generation keeps its chunks until superseded, and the stranded
    // version-4 generation is retired and reclaimed.
    let v9 = pattern_bytes(MULTI_CHUNK_BYTES, 9);
    publish_ckpt(&adapter, &session, &lease, 9, &v9, 4, 1)
        .await
        .expect("version 9 publishes after the interrupted commit");
    let read = adapter
        .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
        .await
        .expect("compatible checkpoint reads");
    assert_eq!(read.descriptor.checkpoint_version, 9);
    assert_eq!(read.descriptor.checkpoint_bytes, v9);
    adapter
        .reap_retired_checkpoints(VOLUME_ID, 64, &ctx())
        .await
        .expect("reclamation pass");
    for index in 0..chunks {
        assert!(
            !key_exists(pool, &vol.keys.checkpoint_blob_key(gen4, index)).await,
            "the stranded version-4 generation is reclaimed"
        );
        assert!(
            !key_exists(pool, &vol.keys.checkpoint_blob_key(gen8, index)).await,
            "the superseded version-8 generation is reclaimed"
        );
    }
    assert_eq!(hash_len(pool, &vol.keys.chk_staging).await, 0);
    assert_eq!(hash_len(pool, &vol.keys.chk_reap).await, 0);
    assert_eq!(
        hash_len(pool, &vol.keys.chk_active).await,
        1,
        "only version 9 stays active"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn interrupted_checkpoint_commit_is_never_acknowledged_and_is_repaired() {
    let Some(server) = DisposableRedisServer::start(
        "interrupted_checkpoint_commit_is_never_acknowledged_and_is_repaired",
    ) else {
        return;
    };
    run_live(server.url(), partial_commit_scenario).await;
}

// ---------------------------------------------------------------------------
// Test K: a commit stopped after its first write (chk:active only)
// ---------------------------------------------------------------------------

fn small_alt() -> Vec<u8> {
    pattern_bytes(16, 1)
}

async fn active_only_commit_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("ckpt-k").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 12).await;
    let pool = vol.pool.as_ref();
    let lease = claim_lease(&adapter, "ckpt-k").await;
    let v4 = pattern_bytes(MULTI_CHUNK_BYTES, 4);
    publish_ckpt(&adapter, &session, &lease, 4, &v4, 4, 1)
        .await
        .expect("baseline version 4 publishes");

    // Stage and fully upload version 8, then stop after chk:active only.
    let v8 = pattern_bytes(MULTI_CHUNK_BYTES, 8);
    let head = adapter
        .read_head_state(VOLUME_ID, &ctx())
        .await
        .expect("head state reads");
    let chunks = chunk_count(v8.len()) as u64;
    let begin = LuaBeginCheckpoint {
        fence: session.fence(),
        lease_owner: lease.owner.clone(),
        lease_token: lease.fencing_token,
        format: 4,
        schema: 1,
        checkpoint_version: 8,
        total_event_payload_bytes: head.total_event_payload_bytes as u64,
        byte_len: v8.len() as u64,
        chunks,
        sha256_hex: sha256_hex(&v8),
    };
    let (gen8, _) = decode_begin_checkpoint_reply(
        fcall_raw(
            &vol,
            &begin_checkpoint_cmd(vol.keys.begin_checkpoint_keys(), &begin),
        )
        .await,
    )
    .expect("begin stages version 8");
    for (index, chunk) in v8.chunks(CHECKPOINT_CHUNK_BYTES).enumerate() {
        let blob = vol.keys.checkpoint_blob_key(gen8, index as u64);
        let put = put_checkpoint_chunk_cmd(
            vol.keys.put_checkpoint_chunk_keys(),
            &blob,
            &lease,
            gen8,
            index as u64,
            chunk,
        );
        decode_put_checkpoint_chunk_reply(fcall_raw(&vol, &put).await).expect("chunk uploads");
    }
    let gen8_field = gen8.to_string();
    let active_value = format!("4:1:{chunks}");
    hset(
        pool,
        &vol.keys.chk_active,
        &[(gen8_field.as_str(), active_value.as_str())],
    )
    .await;

    // Nothing became visible: status is absent and version 4 still reads.
    let status_cmd =
        checkpoint_commit_status_cmd(vol.keys.checkpoint_commit_status_keys(), 4, 1, gen8);
    let status_reply: Value = query(pool, &status_cmd).await;
    assert_eq!(
        decode_checkpoint_commit_status_reply(status_reply, gen8).expect("status decodes"),
        CheckpointCommitStatus::Absent
    );
    let read = adapter
        .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
        .await
        .expect("previous checkpoint still reads");
    assert_eq!(read.descriptor.checkpoint_bytes, v4);

    // The next begin retires the staged, active, unindexed generation, and the
    // previous indexed checkpoint stays readable throughout.
    let v9 = pattern_bytes(MULTI_CHUNK_BYTES, 9);
    publish_ckpt(&adapter, &session, &lease, 9, &v9, 4, 1)
        .await
        .expect("version 9 publishes after the interrupted commit");
    adapter
        .reap_retired_checkpoints(VOLUME_ID, 64, &ctx())
        .await
        .expect("reclamation pass");
    for index in 0..chunks {
        assert!(
            !key_exists(pool, &vol.keys.checkpoint_blob_key(gen8, index)).await,
            "the active-only generation is reclaimed"
        );
    }
    assert!(!hexists(pool, &vol.keys.chk_active, &gen8_field).await);
    assert_eq!(hash_len(pool, &vol.keys.chk_staging).await, 0);
    assert_eq!(hash_len(pool, &vol.keys.chk_parts).await, 0);
    let read = adapter
        .read_compatible_checkpoint(VOLUME_ID, &baseline_query(), &ctx())
        .await
        .expect("version 9 reads");
    assert_eq!(read.descriptor.checkpoint_bytes, v9);

    // A cleanup stopped between its two deletions (staging cleared, parts
    // left) reads as partial; the next begin clears the stray parts field, so
    // the commit then classifies as committed instead of staying stuck.
    let gen9 = indexed_generation(&vol, "4:1").await;
    let gen9_field = gen9.to_string();
    let parts_value = chunks.to_string();
    hset(
        pool,
        &vol.keys.chk_parts,
        &[(gen9_field.as_str(), parts_value.as_str())],
    )
    .await;
    let status9 = |cmd: redis::Cmd| async move {
        let reply: Value = query(pool, &cmd).await;
        decode_checkpoint_commit_status_reply(reply, gen9).expect("status decodes")
    };
    let status9_cmd =
        || checkpoint_commit_status_cmd(vol.keys.checkpoint_commit_status_keys(), 4, 1, gen9);
    assert_eq!(
        status9(status9_cmd()).await,
        CheckpointCommitStatus::Partial
    );
    publish_ckpt(&adapter, &session, &lease, 9, &small_alt(), 6, 1)
        .await
        .expect("a later publication runs begin");
    assert!(!hexists(pool, &vol.keys.chk_parts, &gen9_field).await);
    assert!(matches!(
        status9(status9_cmd()).await,
        CheckpointCommitStatus::Committed(_)
    ));

    // The index is capped at 16 encodings, keeping every manifest scan bounded.
    let small = small_alt();
    for schema in 2..=15_i16 {
        publish_ckpt(&adapter, &session, &lease, 9, &small, 5, schema)
            .await
            .expect("encodings up to the cap publish");
    }
    assert_eq!(hash_len(pool, &vol.keys.chk_index).await, 16);
    let over = publish_ckpt(&adapter, &session, &lease, 9, &small, 5, 17).await;
    assert!(
        matches!(over, Err(SharedMetadataError::Storage { .. })),
        "a 17th encoding is refused, got {over:?}"
    );
    assert_eq!(hash_len(pool, &vol.keys.chk_index).await, 16);
    // Refused at begin: nothing was staged or uploaded for it.
    assert_eq!(hash_len(pool, &vol.keys.chk_staging).await, 0);
    assert_eq!(hash_len(pool, &vol.keys.chk_parts).await, 0);
    let mut seq = redis::cmd("HGET");
    seq.arg(&vol.keys.meta).arg("checkpoint_gen_seq");
    let last_gen: String = query(pool, &seq).await;
    let unused_gen: u64 = last_gen.parse::<u64>().expect("numeric sequence") + 1;
    assert!(
        !key_exists(pool, &vol.keys.checkpoint_blob_key(unused_gen, 0)).await,
        "no chunk was uploaded for the refused encoding"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn active_only_interrupted_commit_is_retired_and_index_is_capped() {
    let Some(server) = DisposableRedisServer::start(
        "active_only_interrupted_commit_is_retired_and_index_is_capped",
    ) else {
        return;
    };
    run_live(server.url(), active_only_commit_scenario).await;
}

// ---------------------------------------------------------------------------
// fenced file-lock leases
// ---------------------------------------------------------------------------

const LOCK_LONG_TTL: Duration = Duration::from_secs(60);
const LOCK_SHORT_TTL: Duration = Duration::from_millis(300);
const LOCK_EXPIRY_BOUND: Duration = Duration::from_secs(10);

async fn lock_acquire(
    adapter: &RedisEventLogAdapter,
    ino: u64,
    owner: &str,
    kind: HardLockKind,
    ttl: Duration,
) -> FileLockLeaseAcquireOutcome {
    SharedFileLockPort::acquire_file_lock(adapter, VOLUME_ID, ino, owner, kind, ttl, &ctx())
        .await
        .expect("acquire returns a typed outcome")
}

fn acquired(outcome: FileLockLeaseAcquireOutcome) -> FileLockLease {
    match outcome {
        FileLockLeaseAcquireOutcome::Acquired(lease) => lease,
        other => panic!("expected Acquired, got {other:?}"),
    }
}

fn blocked(outcome: FileLockLeaseAcquireOutcome) -> FileLockLease {
    match outcome {
        FileLockLeaseAcquireOutcome::Blocked(lease) => lease,
        other => panic!("expected Blocked, got {other:?}"),
    }
}

async fn lock_renew(
    adapter: &RedisEventLogAdapter,
    ino: u64,
    owner: &str,
    expected_generation: u64,
    ttl: Duration,
) -> FileLockLeaseRenewOutcome {
    SharedFileLockPort::renew_file_lock(
        adapter,
        VOLUME_ID,
        ino,
        owner,
        expected_generation,
        ttl,
        &ctx(),
    )
    .await
    .expect("renew returns a typed outcome")
}

async fn lock_release(
    adapter: &RedisEventLogAdapter,
    ino: u64,
    owner: &str,
) -> FileLockLeaseReleaseOutcome {
    SharedFileLockPort::release_file_lock(adapter, VOLUME_ID, ino, owner, &ctx())
        .await
        .expect("release returns a typed outcome")
}

async fn lock_read(adapter: &RedisEventLogAdapter, ino: u64) -> Option<FileLockLease> {
    SharedFileLockPort::read_file_lock(adapter, VOLUME_ID, ino, &ctx())
        .await
        .expect("read succeeds")
}

/// Polls the observable lease state until `ino` has no live lease, within a bound.
async fn wait_until_unlocked(adapter: &RedisEventLogAdapter, ino: u64) {
    let deadline = Instant::now() + LOCK_EXPIRY_BOUND;
    while lock_read(adapter, ino).await.is_some() {
        assert!(
            Instant::now() < deadline,
            "lease on inode {ino} did not expire within {LOCK_EXPIRY_BOUND:?}"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn file_lock_adapter(vol: &LiveVolume) -> RedisEventLogAdapter {
    vol.create_volume(&VolumeSettings::default()).await;
    vol.adapter()
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn file_lock_exclusive_contention_blocks_second_client_until_release() {
    let Some(server) =
        DisposableRedisServer::start("file_lock_exclusive_contention_blocks_second_client")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let a = acquired(
            lock_acquire(
                &adapter,
                5,
                "client-a",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert_eq!(a.exclusive_owner.as_deref(), Some("client-a"));
        assert!(a.generation >= 1);

        let conflict = blocked(
            lock_acquire(
                &adapter,
                5,
                "client-b",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert_eq!(conflict.exclusive_owner.as_deref(), Some("client-a"));
        assert_eq!(
            conflict.generation, a.generation,
            "a refused acquire writes nothing"
        );
        blocked(lock_acquire(&adapter, 5, "client-b", HardLockKind::Shared, LOCK_LONG_TTL).await);

        assert_eq!(
            lock_release(&adapter, 5, "client-a").await,
            FileLockLeaseReleaseOutcome::Released(None)
        );
        let b = acquired(
            lock_acquire(
                &adapter,
                5,
                "client-b",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert!(
            b.generation > a.generation,
            "a new holder advances the generation"
        );
        assert_eq!(b.exclusive_owner.as_deref(), Some("client-b"));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn file_lock_shared_readers_coexist_and_upgrade_is_blocked_by_other_reader() {
    let Some(server) =
        DisposableRedisServer::start("file_lock_shared_readers_coexist_and_upgrade_blocked")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let a1 = acquired(
            lock_acquire(&adapter, 6, "client-a", HardLockKind::Shared, LOCK_LONG_TTL).await,
        );
        assert_eq!(a1.generation, 1);
        let a2 = acquired(
            lock_acquire(&adapter, 6, "client-b", HardLockKind::Shared, LOCK_LONG_TTL).await,
        );
        assert_eq!(a2.generation, 2);
        assert_eq!(a2.shared_owners.len(), 2, "both readers hold the lock");

        blocked(
            lock_acquire(
                &adapter,
                6,
                "client-a",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );

        let after_b_leaves = match lock_release(&adapter, 6, "client-b").await {
            FileLockLeaseReleaseOutcome::Released(Some(lease)) => lease,
            other => panic!("expected partial release, got {other:?}"),
        };
        assert_eq!(after_b_leaves.generation, 3);
        assert_eq!(
            after_b_leaves.shared_owners,
            BTreeSet::from(["client-a".to_owned()])
        );

        let upgraded = acquired(
            lock_acquire(
                &adapter,
                6,
                "client-a",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert_eq!(upgraded.generation, 4);
        assert_eq!(upgraded.exclusive_owner.as_deref(), Some("client-a"));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn file_lock_renew_extends_and_stale_generation_is_lost_after_takeover() {
    let Some(server) =
        DisposableRedisServer::start("file_lock_renew_extends_and_stale_generation_is_lost")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let first = acquired(
            lock_acquire(
                &adapter,
                7,
                "client-a",
                HardLockKind::Exclusive,
                LOCK_SHORT_TTL,
            )
            .await,
        );
        let renewed =
            match lock_renew(&adapter, 7, "client-a", first.generation, LOCK_LONG_TTL).await {
                FileLockLeaseRenewOutcome::Renewed(lease) => lease,
                other => panic!("expected Renewed, got {other:?}"),
            };
        assert_eq!(renewed.generation, first.generation + 1);
        assert!(
            renewed.lease_expires_at_unix_ms > first.lease_expires_at_unix_ms,
            "renew extends the server-side expiry"
        );

        // The owner's own retry with an older expected generation stays idempotent.
        let retried =
            match lock_renew(&adapter, 7, "client-a", first.generation, LOCK_LONG_TTL).await {
                FileLockLeaseRenewOutcome::Renewed(lease) => lease,
                other => panic!("expected idempotent Renewed, got {other:?}"),
            };
        assert_eq!(retried.generation, renewed.generation + 1);

        // Expire a short lease, let another client take it over, then renew with the stale generation.
        let short = acquired(
            lock_acquire(
                &adapter,
                9,
                "client-a",
                HardLockKind::Exclusive,
                LOCK_SHORT_TTL,
            )
            .await,
        );
        wait_until_unlocked(&adapter, 9).await;
        let takeover = acquired(
            lock_acquire(
                &adapter,
                9,
                "client-b",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert!(takeover.generation > short.generation);
        match lock_renew(&adapter, 9, "client-a", short.generation, LOCK_LONG_TTL).await {
            FileLockLeaseRenewOutcome::Lost(Some(current)) => {
                assert_eq!(current, takeover, "a lost renew reports the current holder");
            }
            other => panic!("stale renew must be Lost, got {other:?}"),
        }
        assert_eq!(
            lock_read(&adapter, 9).await,
            Some(takeover),
            "a lost renew writes nothing"
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn file_lock_expired_lease_takeover_advances_generation_strictly() {
    let Some(server) =
        DisposableRedisServer::start("file_lock_expired_lease_takeover_advances_generation")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let stalled = acquired(
            lock_acquire(
                &adapter,
                10,
                "client-a",
                HardLockKind::Exclusive,
                LOCK_SHORT_TTL,
            )
            .await,
        );
        wait_until_unlocked(&adapter, 10).await;
        assert_eq!(
            lock_read(&adapter, 10).await,
            None,
            "expired lease is not live"
        );

        let successor = acquired(
            lock_acquire(
                &adapter,
                10,
                "client-b",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert!(
            successor.generation > stalled.generation,
            "takeover generation {} must exceed {}",
            successor.generation,
            stalled.generation
        );
        assert!(matches!(
            lock_renew(&adapter, 10, "client-a", stalled.generation, LOCK_LONG_TTL).await,
            FileLockLeaseRenewOutcome::Lost(Some(ref current)) if *current == successor
        ));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn file_lock_release_by_non_owner_is_not_held_and_leaves_state_unchanged() {
    let Some(server) =
        DisposableRedisServer::start("file_lock_release_by_non_owner_leaves_state_unchanged")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let held = acquired(
            lock_acquire(
                &adapter,
                11,
                "client-a",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        let before = lock_read(&adapter, 11).await;
        assert_eq!(before, Some(held.clone()));

        assert_eq!(
            lock_release(&adapter, 11, "client-b").await,
            FileLockLeaseReleaseOutcome::NotHeld(Some(held.clone()))
        );
        assert_eq!(
            lock_read(&adapter, 11).await,
            before,
            "non-owner release changes nothing"
        );

        assert_eq!(
            lock_release(&adapter, 12, "client-b").await,
            FileLockLeaseReleaseOutcome::NotHeld(None),
            "an inode nobody locked reports NotHeld"
        );

        assert_eq!(
            lock_release(&adapter, 11, "client-a").await,
            FileLockLeaseReleaseOutcome::Released(None)
        );
        assert_eq!(
            lock_release(&adapter, 11, "client-a").await,
            FileLockLeaseReleaseOutcome::NotHeld(None),
            "a repeated release is NotHeld"
        );

        // The released record keeps its generation, so the next holder never reuses it.
        let next = acquired(
            lock_acquire(
                &adapter,
                11,
                "client-b",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert!(
            next.generation > held.generation,
            "generation survives release"
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn file_lock_prune_is_bounded_and_generation_stays_monotonic() {
    let Some(server) =
        DisposableRedisServer::start("file_lock_prune_is_bounded_and_generation_monotonic")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let total = FILE_LOCK_PRUNE_BATCH as u64 + 2;
        let mut generations = Vec::new();
        for offset in 0..total {
            let lease = acquired(
                lock_acquire(
                    &adapter,
                    1000 + offset,
                    "client-p",
                    HardLockKind::Exclusive,
                    LOCK_SHORT_TTL,
                )
                .await,
            );
            generations.push(lease.generation);
        }
        // Acquires expire in issue order, so the last one expiring means all have.
        wait_until_unlocked(&adapter, 1000 + total - 1).await;

        let first_batch = adapter
            .prune_expired_file_locks(VOLUME_ID, &ctx())
            .await
            .expect("prune succeeds");
        assert_eq!(
            first_batch, FILE_LOCK_PRUNE_BATCH as u64,
            "one call removes at most the batch"
        );
        let second_batch = adapter
            .prune_expired_file_locks(VOLUME_ID, &ctx())
            .await
            .expect("second prune succeeds");
        assert_eq!(second_batch, 2);
        assert_eq!(
            adapter
                .prune_expired_file_locks(VOLUME_ID, &ctx())
                .await
                .expect("third prune succeeds"),
            0
        );

        // Pruned records are gone, yet the pruned inode's generation still advances.
        assert_eq!(lock_read(&adapter, 1000).await, None);
        let reacquired = acquired(
            lock_acquire(
                &adapter,
                1000,
                "client-q",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert!(
            reacquired.generation > generations[0],
            "generation {} must exceed pruned generation {}",
            reacquired.generation,
            generations[0]
        );
        let mut cmd = redis::cmd("HLEN");
        cmd.arg(vol.keys.locks.as_str());
        let remaining: i64 = query(vol.pool.as_ref(), &cmd).await;
        assert_eq!(remaining, 1, "only the live re-acquired record remains");
    })
    .await;
}

// ---------------------------------------------------------------------------
// fenced Janitor lock over gc:lock
// ---------------------------------------------------------------------------

const JANITOR_TTL: Duration = Duration::from_secs(60);
/// A server-clock score far in the future (year 2096), so the index member is live.
const FUTURE_SCORE_MS: i64 = 4_000_000_000_000;

async fn acquire_janitor(
    adapter: &RedisEventLogAdapter,
    owner: &str,
    ttl: Duration,
) -> Option<LeaseToken> {
    SharedJanitorLockPort::try_acquire_janitor_lock(adapter, VOLUME_ID, owner, ttl, &ctx())
        .await
        .expect("Janitor acquire reaches Redis")
}

async fn renew_janitor(
    adapter: &RedisEventLogAdapter,
    lease: &LeaseToken,
    ttl: Duration,
) -> Option<LeaseToken> {
    SharedJanitorLockPort::renew_janitor_lock(adapter, VOLUME_ID, lease, ttl, &ctx())
        .await
        .expect("Janitor renew reaches Redis")
}

async fn release_janitor(adapter: &RedisEventLogAdapter, lease: &LeaseToken) -> bool {
    SharedJanitorLockPort::release_janitor_lock(adapter, VOLUME_ID, lease, &ctx())
        .await
        .expect("Janitor release reaches Redis")
}

async fn validate_janitor(adapter: &RedisEventLogAdapter, lease: &LeaseToken) -> bool {
    adapter
        .validate_janitor_lock(VOLUME_ID, lease, &ctx())
        .await
        .expect("Janitor validate reaches Redis")
}

/// Polls the server-clock view until `lease` is no longer live. The deadline only
/// bounds the wait; the expiry itself is observed through `sfs_janitor_lock_validate`.
async fn wait_until_not_live(adapter: &RedisEventLogAdapter, lease: &LeaseToken) {
    let deadline = Instant::now() + Duration::from_secs(10);
    while validate_janitor(adapter, lease).await {
        assert!(
            Instant::now() < deadline,
            "lease {lease:?} stayed live past its TTL"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

async fn janitor_lock_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let (adapter, _) = vol.bound_adapter().await;

    let a = acquire_janitor(&adapter, "janitor-a", JANITOR_TTL)
        .await
        .expect("the first owner is granted the lock");
    assert_eq!(a.fencing_token, 1, "the first grant starts at token 1");
    assert!(
        acquire_janitor(&adapter, "janitor-b", JANITOR_TTL)
            .await
            .is_none(),
        "a live lock refuses a second owner"
    );

    let renewed = renew_janitor(&adapter, &a, JANITOR_TTL)
        .await
        .expect("the holder renews its live lease");
    assert_eq!(renewed.fencing_token, 1, "renewal keeps the token");
    assert!(
        renewed.expires_at >= a.expires_at,
        "renewal extends the expiry"
    );
    assert!(validate_janitor(&adapter, &renewed).await);

    assert!(
        release_janitor(&adapter, &renewed).await,
        "the holder releases its lease"
    );
    assert!(
        !validate_janitor(&adapter, &renewed).await,
        "a released lease is not live"
    );

    // A slow owner whose lease lapses without any release.
    let slow = acquire_janitor(&adapter, "janitor-slow", Duration::from_millis(300))
        .await
        .expect("the slow owner is granted the lock");
    assert_eq!(
        slow.fencing_token, 2,
        "a grant after a released lease advances the token"
    );
    wait_until_not_live(&adapter, &slow).await;

    let fresh = acquire_janitor(&adapter, "janitor-fresh", JANITOR_TTL)
        .await
        .expect("an expired lease is taken over");
    assert_eq!(
        fresh.fencing_token,
        slow.fencing_token + 1,
        "takeover advances the fencing token"
    );
    assert!(
        renew_janitor(&adapter, &slow, JANITOR_TTL).await.is_none(),
        "the expired owner cannot renew"
    );
    assert!(
        !release_janitor(&adapter, &slow).await,
        "the expired owner cannot release"
    );
    assert!(
        !validate_janitor(&adapter, &slow).await,
        "a stale token is not live"
    );
    assert!(
        validate_janitor(&adapter, &fresh).await,
        "the successor is unaffected by the stale owner's release"
    );
    assert!(
        acquire_janitor(&adapter, "janitor-b", JANITOR_TTL)
            .await
            .is_none(),
        "the successor still holds the lock"
    );

    assert!(release_janitor(&adapter, &fresh).await);
    // The released record keeps its token, so the next grant advances past it.
    let next = acquire_janitor(&adapter, "janitor-next", JANITOR_TTL)
        .await
        .expect("the lock is free after release");
    assert_eq!(
        next.fencing_token,
        fresh.fencing_token + 1,
        "the release tombstone keeps the token"
    );
    assert!(
        !validate_janitor(&adapter, &fresh).await,
        "a released token never matches a later lease"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn janitor_lock_contention_renewal_takeover_and_fencing_on_live_redis() {
    let Some(server) = DisposableRedisServer::start(
        "janitor_lock_contention_renewal_takeover_and_fencing_on_live_redis",
    ) else {
        return;
    };
    run_live(server.url(), janitor_lock_scenario).await;
}

async fn janitor_lease_replay_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("janitor-replay").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 5).await;
    let lease = acquire_janitor(&adapter, "janitor-replay", JANITOR_TTL)
        .await
        .expect("the lock is granted");

    // Head and replay reads share no lock with the Janitor lease, so they complete while it is held.
    let target = head(&adapter).await;
    assert_eq!(target, 5);
    let pages = replay_pages(&adapter, target, MAX_PAGE_BATCHES, FULL_PAGE_BYTES).await;
    assert_eq!(replayed_rows(&pages).len(), 5, "every event replays");
    assert!(
        validate_janitor(&adapter, &lease).await,
        "reads leave the lease held"
    );
    assert!(release_janitor(&adapter, &lease).await);
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn janitor_lease_does_not_block_event_replay_on_live_redis() {
    let Some(server) =
        DisposableRedisServer::start("janitor_lease_does_not_block_event_replay_on_live_redis")
    else {
        return;
    };
    run_live(server.url(), janitor_lease_replay_scenario).await;
}

// ---------------------------------------------------------------------------
// maintenance-activity probe
// ---------------------------------------------------------------------------

async fn maintenance(adapter: &RedisEventLogAdapter) -> Option<RedisMaintenanceActivity> {
    adapter
        .maintenance_activity(VOLUME_ID, &ctx())
        .await
        .expect("maintenance probe reads")
}

async fn maintenance_probe_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let (adapter, _) = vol.bound_adapter().await;
    let pool = vol.pool.as_ref();
    let snap_index = vol.keys.snap_cleanup_lease_exp.clone();
    let upload_index = vol.keys.gc_uploads_lease_exp.clone();

    assert_eq!(maintenance(&adapter).await, None, "an idle volume is idle");

    let lease = acquire_janitor(&adapter, "janitor-maint", JANITOR_TTL)
        .await
        .expect("the lock is granted");
    assert_eq!(
        maintenance(&adapter).await,
        Some(RedisMaintenanceActivity::JanitorLease)
    );
    assert_eq!(
        require_no_maintenance(maintenance(&adapter).await),
        Err(ProtocolRejection::MaintenanceInProgress)
    );
    assert!(release_janitor(&adapter, &lease).await);
    assert_eq!(
        maintenance(&adapter).await,
        None,
        "a released Janitor lease is idle"
    );

    zset_add(pool, &snap_index, FUTURE_SCORE_MS, "snap-1").await;
    assert_eq!(
        maintenance(&adapter).await,
        Some(RedisMaintenanceActivity::SnapshotCleanupLease)
    );
    zset_remove(pool, &snap_index, "snap-1").await;
    assert_eq!(maintenance(&adapter).await, None);

    zset_add(pool, &upload_index, FUTURE_SCORE_MS, "42").await;
    assert_eq!(
        maintenance(&adapter).await,
        Some(RedisMaintenanceActivity::ObjectDeletionLease)
    );
    zset_remove(pool, &upload_index, "42").await;
    assert_eq!(maintenance(&adapter).await, None);

    // Expired members (score at or before server now) are not maintenance.
    zset_add(pool, &snap_index, 1, "snap-old").await;
    zset_add(pool, &upload_index, 1, "43").await;
    assert_eq!(
        maintenance(&adapter).await,
        None,
        "past-scored leases are expired"
    );

    // The Janitor reason takes precedence over the index reasons.
    zset_add(pool, &snap_index, FUTURE_SCORE_MS, "snap-2").await;
    let lease = acquire_janitor(&adapter, "janitor-maint", JANITOR_TTL)
        .await
        .expect("the lock is granted");
    assert_eq!(
        maintenance(&adapter).await,
        Some(RedisMaintenanceActivity::JanitorLease)
    );
    assert!(release_janitor(&adapter, &lease).await);
    assert_eq!(
        maintenance(&adapter).await,
        Some(RedisMaintenanceActivity::SnapshotCleanupLease),
        "the cleanup index remains live after the Janitor releases"
    );
    zset_remove(pool, &snap_index, "snap-2").await;
    zset_remove(pool, &snap_index, "snap-old").await;
    zset_remove(pool, &upload_index, "43").await;
    assert_eq!(maintenance(&adapter).await, None);
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn maintenance_probe_reports_janitor_and_index_reasons_on_live_redis() {
    let Some(server) = DisposableRedisServer::start(
        "maintenance_probe_reports_janitor_and_index_reasons_on_live_redis",
    ) else {
        return;
    };
    run_live(server.url(), maintenance_probe_scenario).await;
}

// ---------------------------------------------------------------------------
// SharedSessionPort: leases, listing, bounded pruning
// ---------------------------------------------------------------------------

fn session_request(owner: &str, ttl: Duration) -> SessionRegistrationRequest {
    SessionRegistrationRequest {
        volume_id: VOLUME_ID,
        session_id: Uuid::new_v4(),
        owner: owner.to_owned(),
        build: "sfs-t1045-live".to_owned(),
        capabilities: SessionCapabilities {
            volume_format_min: SHARED_VOLUME_FORMAT.current,
            volume_format_max: SHARED_VOLUME_FORMAT.current,
            write_requirement_max: SHARED_WRITE_REQUIREMENT.current,
            read: Vec::new(),
            write: Vec::new(),
            maintain: Vec::new(),
        },
        policy_epoch: 0,
        ttl,
    }
}

/// `(active, fencing_token)` of a listed session, or `None` when absent.
async fn listed_state(adapter: &RedisEventLogAdapter, id: Uuid) -> Option<(bool, i64)> {
    adapter
        .list_sessions(VOLUME_ID, &ctx())
        .await
        .expect("session listing succeeds")
        .into_iter()
        .find(|session| session.session_id == id)
        .map(|session| (session.active, session.fencing_token))
}

fn assert_lease_lost<T: std::fmt::Debug>(result: Result<T, SharedMetadataError>, what: &str) {
    let error = result.expect_err(what);
    assert!(
        matches!(
            error,
            SharedMetadataError::LeaseLost {
                lease_kind: "client_session",
                ..
            }
        ),
        "{what}: {error:?}"
    );
}

/// Polls observable state until `check` yields a value, bounded by a deadline.
/// The loop waits on the server state; it is not a fixed sleep treated as proof.
async fn poll_until<T, F, Fut>(what: &str, mut check: F) -> T
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Option<T>>,
{
    let deadline = Instant::now() + Duration::from_secs(15);
    loop {
        if let Some(value) = check().await {
            return value;
        }
        assert!(Instant::now() < deadline, "timed out waiting for {what}");
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

async fn session_port_round_trip(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let adapter = vol.adapter();
    let request = session_request("port-owner", Duration::from_secs(600));
    let id = request.session_id;
    let lease = adapter
        .register_session(&request, &ctx())
        .await
        .expect("session registers through the port");
    assert_eq!(lease.fencing_token, 1);
    assert_eq!(listed_state(&adapter, id).await, Some((true, 1)));

    let renewed = adapter
        .renew_session(VOLUME_ID, &lease, 0, Duration::from_secs(600), &ctx())
        .await
        .expect("live lease renews");
    assert_eq!(renewed.fencing_token, 1, "a live renewal keeps its token");
    assert!(renewed.expires_at >= lease.expires_at);

    let mut forged_token = renewed.clone();
    forged_token.fencing_token = 99;
    assert_lease_lost(
        adapter
            .renew_session(
                VOLUME_ID,
                &forged_token,
                0,
                Duration::from_secs(600),
                &ctx(),
            )
            .await,
        "renew with a foreign fencing token",
    );
    let mut foreign_owner = renewed.clone();
    foreign_owner.owner = "intruder".to_owned();
    assert_lease_lost(
        adapter
            .renew_session(
                VOLUME_ID,
                &foreign_owner,
                0,
                Duration::from_secs(600),
                &ctx(),
            )
            .await,
        "renew by a foreign owner",
    );

    adapter
        .close_session(VOLUME_ID, id, "port-owner", &ctx())
        .await
        .expect("session closes");
    assert_eq!(
        listed_state(&adapter, id).await,
        Some((false, 2)),
        "close marks inactive and advances the fencing token"
    );
    assert_lease_lost(
        adapter
            .renew_session(VOLUME_ID, &renewed, 0, Duration::from_secs(600), &ctx())
            .await,
        "renew after close",
    );
    adapter
        .close_session(VOLUME_ID, id, "port-owner", &ctx())
        .await
        .expect("a second close is idempotent");
    assert_eq!(listed_state(&adapter, id).await, Some((false, 2)));
}

async fn session_port_expired_lease_reacquires_and_fences_stale_token_scenario(
    vol: Arc<LiveVolume>,
) {
    vol.create_volume(&VolumeSettings::default()).await;
    let adapter = vol.adapter();
    let request = session_request("expiry-owner", Duration::from_millis(300));
    let id = request.session_id;
    let lease = adapter
        .register_session(&request, &ctx())
        .await
        .expect("session registers with a short lease");
    // The record keeps its active flag, but the server clock now marks it inactive.
    poll_until("the short lease to lapse on the server clock", || async {
        (listed_state(&adapter, id).await == Some((false, 1))).then_some(())
    })
    .await;

    let reacquired = adapter
        .renew_session(VOLUME_ID, &lease, 0, Duration::from_secs(600), &ctx())
        .await
        .expect("an expired lease reacquires per the port contract");
    assert_eq!(reacquired.fencing_token, 2, "reacquire advances the token");
    assert_eq!(listed_state(&adapter, id).await, Some((true, 2)));
    assert_lease_lost(
        adapter
            .renew_session(VOLUME_ID, &lease, 0, Duration::from_secs(600), &ctx())
            .await,
        "the pre-expiry token after reacquire",
    );
}

async fn session_port_prune_is_bounded_and_leaves_client_ack_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let adapter = vol.adapter();
    // A slot acknowledgement that session retention must never touch.
    hset(vol.pool.as_ref(), &vol.keys.client_ack, &[("7", "5:1:1:1")]).await;

    let mut closed = Vec::new();
    for owner in ["prune-a", "prune-b"] {
        let request = session_request(owner, Duration::from_secs(600));
        let id = request.session_id;
        adapter
            .register_session(&request, &ctx())
            .await
            .expect("session registers");
        adapter
            .close_session(VOLUME_ID, id, owner, &ctx())
            .await
            .expect("session closes");
        closed.push(id);
    }
    let live_request = session_request("prune-live", Duration::from_secs(600));
    let live_id = live_request.session_id;
    adapter
        .register_session(&live_request, &ctx())
        .await
        .expect("live session registers");

    let retained = adapter
        .prune_expired_sessions(VOLUME_ID, Duration::from_secs(600), 128, &ctx())
        .await
        .expect("prune runs");
    assert_eq!(retained, 0, "freshly closed sessions are inside retention");

    let adapter_ref = &adapter;
    for expected in 1..=2_u64 {
        let pruned = poll_until(
            "a closed session to pass zero retention",
            move || async move {
                let deleted = adapter_ref
                    .prune_expired_sessions(VOLUME_ID, Duration::ZERO, 1, &ctx())
                    .await
                    .expect("prune runs");
                (deleted > 0).then_some(deleted)
            },
        )
        .await;
        assert_eq!(
            pruned, 1,
            "round {expected}: a bound of one deletes one record"
        );
    }
    assert_eq!(
        adapter
            .prune_expired_sessions(VOLUME_ID, Duration::ZERO, 1, &ctx())
            .await
            .expect("prune runs"),
        0,
        "the live lease is never pruned"
    );

    let listed: Vec<Uuid> = adapter
        .list_sessions(VOLUME_ID, &ctx())
        .await
        .expect("listing succeeds")
        .into_iter()
        .map(|session| session.session_id)
        .collect();
    assert_eq!(listed, vec![live_id], "only the live session remains");
    assert!(closed.iter().all(|id| !listed.contains(id)));
    assert_eq!(
        hget(vol.pool.as_ref(), &vol.keys.client_ack, "7")
            .await
            .as_deref(),
        Some("5:1:1:1"),
        "session pruning never touches client:ack"
    );
}

async fn session_port_listing_refuses_tables_above_the_bound_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let adapter = vol.adapter();
    let fields: Vec<(String, String)> = (0..257)
        .map(|_| (Uuid::new_v4().to_string(), "{}".to_owned()))
        .collect();
    let refs: Vec<(&str, &str)> = fields
        .iter()
        .map(|(field, value)| (field.as_str(), value.as_str()))
        .collect();
    hset(vol.pool.as_ref(), &vol.keys.sess_data, &refs).await;
    let error = adapter
        .list_sessions(VOLUME_ID, &ctx())
        .await
        .expect_err("a table above the listing bound is refused");
    assert!(
        matches!(
            error,
            SharedMetadataError::Storage {
                operation: "list_sessions",
                ..
            }
        ) && error.to_string().contains("holds 257 records"),
        "expected the SESSION_LIMIT refusal, got {error:?}"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn session_port_round_trip_fences_renew_and_close() {
    let Some(server) =
        DisposableRedisServer::start("session_port_round_trip_fences_renew_and_close")
    else {
        return;
    };
    run_live(server.url(), session_port_round_trip).await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn session_port_expired_lease_reacquires_and_fences_stale_token() {
    let Some(server) = DisposableRedisServer::start(
        "session_port_expired_lease_reacquires_and_fences_stale_token",
    ) else {
        return;
    };
    run_live(
        server.url(),
        session_port_expired_lease_reacquires_and_fences_stale_token_scenario,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn session_port_prune_is_bounded_and_leaves_client_ack() {
    let Some(server) =
        DisposableRedisServer::start("session_port_prune_is_bounded_and_leaves_client_ack")
    else {
        return;
    };
    run_live(
        server.url(),
        session_port_prune_is_bounded_and_leaves_client_ack_scenario,
    )
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn session_port_listing_refuses_tables_above_the_bound() {
    let Some(server) =
        DisposableRedisServer::start("session_port_listing_refuses_tables_above_the_bound")
    else {
        return;
    };
    run_live(
        server.url(),
        session_port_listing_refuses_tables_above_the_bound_scenario,
    )
    .await;
}

/// A cutover advances `publication_epoch`. A held session must renew into the
/// new epoch (PostgreSQL `GREATEST(policy_epoch, $5)`), and a renewal that still
/// names the old epoch is refused instead of silently succeeding.
async fn session_port_renew_advances_policy_epoch_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let adapter = vol.adapter();
    let request = session_request("epoch-owner", Duration::from_secs(600));
    let lease = adapter
        .register_session(&request, &ctx())
        .await
        .expect("session registers at epoch 0");
    assert_eq!(lease.policy_epoch, 0);

    hset(&vol.pool, &vol.keys.meta, &[("publication_epoch", "1")]).await;

    let stale = adapter
        .renew_session(VOLUME_ID, &lease, 0, Duration::from_secs(600), &ctx())
        .await;
    assert!(
        matches!(
            stale,
            Err(SharedMetadataError::PublicationFenced(
                PublicationFenceReason::PolicyEpochStale { .. }
            ))
        ),
        "a renewal naming the superseded epoch is refused: {stale:?}"
    );

    let renewed = adapter
        .renew_session(VOLUME_ID, &lease, 1, Duration::from_secs(600), &ctx())
        .await
        .expect("a held session renews into the new epoch");
    assert_eq!(renewed.policy_epoch, 1, "the stored epoch advances");
    assert_eq!(renewed.fencing_token, lease.fencing_token);
    let stored_epoch = adapter
        .list_sessions(VOLUME_ID, &ctx())
        .await
        .expect("session listing succeeds")
        .into_iter()
        .find(|session| session.session_id == lease.session_id)
        .map(|session| session.policy_epoch);
    assert_eq!(
        stored_epoch,
        Some(1),
        "the advanced epoch is persisted in Redis"
    );

    let again = adapter
        .renew_session(VOLUME_ID, &renewed, 1, Duration::from_secs(600), &ctx())
        .await
        .expect("renewal at the current epoch keeps working");
    assert_eq!(again.policy_epoch, 1);
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn session_port_renew_advances_policy_epoch_after_cutover() {
    let Some(server) =
        DisposableRedisServer::start("session_port_renew_advances_policy_epoch_after_cutover")
    else {
        return;
    };
    run_live(
        server.url(),
        session_port_renew_advances_policy_epoch_scenario,
    )
    .await;
}

/// A malformed live record must fail closed. Normalizing it (a missing owner
/// read as "no holder") would let a conflicting acquire overwrite it.
#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn file_lock_malformed_live_record_fails_closed() {
    let Some(server) = DisposableRedisServer::start("file_lock_malformed_live_record_fails_closed")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let malformed = [
            r#"{"kind":"exclusive","shared_owners":[],"generation":"4","expires_at_ms":"4000000000000"}"#,
            r#"{"kind":"exclusive","exclusive_owner":7,"shared_owners":[],"generation":"4","expires_at_ms":"4000000000000"}"#,
            r#"{"kind":"shared","exclusive_owner":null,"generation":"4","expires_at_ms":"4000000000000"}"#,
            r#"{"kind":"shared","exclusive_owner":"client-x","shared_owners":["client-y"],"generation":"4","expires_at_ms":"4000000000000"}"#,
            r#"{"kind":"exclusive","exclusive_owner":null,"shared_owners":[],"generation":"4","expires_at_ms":"4000000000000"}"#,
            r#"{"kind":"shared","exclusive_owner":null,"shared_owners":["client-z","client-z"],"generation":"4","expires_at_ms":"4000000000000"}"#,
        ];
        for (index, record) in malformed.iter().enumerate() {
            let ino = 40 + u64::try_from(index).expect("small index");
            let field = ino.to_string();
            hset(&vol.pool, &vol.keys.locks, &[(field.as_str(), record)]).await;
            let outcome = SharedFileLockPort::acquire_file_lock(
                &adapter,
                VOLUME_ID,
                ino,
                "client-z",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
                &ctx(),
            )
            .await;
            assert!(
                outcome.is_err(),
                "malformed record {index} must refuse, got {outcome:?}"
            );
            assert_eq!(
                hget(&vol.pool, &vol.keys.locks, &field).await.as_deref(),
                Some(*record),
                "malformed record {index} is left untouched"
            );
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// Redis Pub/Sub change notifications
// ---------------------------------------------------------------------------

/// Upper bound for a notification that must arrive.
const PUBSUB_BOUND: Duration = Duration::from_secs(5);
/// Window in which a notification must NOT arrive.
const PUBSUB_QUIET: Duration = Duration::from_millis(300);
const PUBSUB_CLIENT_BOUND: Duration = Duration::from_secs(5);

fn bounded_ctx(bound: Duration) -> RemoteCallContext {
    RemoteCallContext::with_timeout(bound, CancellationToken::new())
}

/// `subscribe` returns only after SUBSCRIBE is confirmed by the server.
async fn subscribe_scope(
    adapter: &RedisEventLogAdapter,
    scope: ChangeNotificationScope,
) -> Box<dyn SharedChangeSubscription> {
    SharedChangeNotificationPort::subscribe(adapter, VOLUME_ID, scope, &ctx())
        .await
        .expect("subscribe succeeds")
}

async fn next_change(
    subscription: &mut Box<dyn SharedChangeSubscription>,
    bound: Duration,
) -> ChangeNotificationKind {
    subscription
        .next_notification(&bounded_ctx(bound))
        .await
        .expect("notification arrives within bound")
        .kind
}

async fn pubsub_client_count(pool: &RedisPool) -> usize {
    let mut cmd = redis::cmd("CLIENT");
    cmd.arg("LIST").arg("TYPE").arg("pubsub");
    let listing: String = query(pool, &cmd).await;
    listing
        .lines()
        .filter(|line| !line.trim().is_empty())
        .count()
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn pubsub_metadata_publish_wakes_subscriber_with_committed_version() {
    let Some(server) = DisposableRedisServer::start(
        "pubsub_metadata_publish_wakes_subscriber_with_committed_version",
    ) else {
        return;
    };
    run_live(server.url(), |vol| async move {
        vol.create_volume(&VolumeSettings::default()).await;
        let subscriber = vol.adapter();
        let (publisher, _) = vol.bound_adapter().await;
        let session = vol.register(&client_name(0)).await;
        let mut sub = subscribe_scope(&subscriber, ChangeNotificationScope::Metadata).await;

        let response = publish(
            &publisher,
            &request(
                &client_name(0),
                session.fence(),
                vec![batch(vec![remove_attr(ino_for(0, 0, 0))])],
            ),
        )
        .await;

        let ChangeNotificationKind::MetadataChanged { observed_version } =
            next_change(&mut sub, PUBSUB_BOUND).await
        else {
            panic!("publish must wake a Metadata subscriber with MetadataChanged");
        };
        let version = observed_version.expect("well-formed ch:meta hint carries a version");
        assert_eq!(
            version,
            head(&subscriber).await,
            "hint version matches the durable head"
        );
        assert_eq!(version, response.head_version);
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn pubsub_settings_cas_wakes_metadata_subscriber() {
    let Some(server) =
        DisposableRedisServer::start("pubsub_settings_cas_wakes_metadata_subscriber")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        vol.create_volume(&VolumeSettings::default()).await;
        let subscriber = vol.adapter();
        let writer = vol.adapter();
        let session = vol.register("client-a").await;
        let mut sub = subscribe_scope(&subscriber, ChangeNotificationScope::Metadata).await;

        let outcome = writer
            .compare_and_set_volume_settings(&cas_request(0, settings(1), session.fence()), &ctx())
            .await
            .expect("settings CAS succeeds");
        assert!(matches!(outcome, VolumeSettingsCasOutcome::Applied { .. }));

        let ChangeNotificationKind::MetadataChanged { observed_version } =
            next_change(&mut sub, PUBSUB_BOUND).await
        else {
            panic!("settings CAS must wake a Metadata subscriber with MetadataChanged");
        };
        let version = observed_version.expect("well-formed ch:meta hint carries a version");
        assert_eq!(version, head(&subscriber).await);
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn pubsub_file_lock_acquire_release_wake_lock_subscriber() {
    let Some(server) =
        DisposableRedisServer::start("pubsub_file_lock_acquire_release_wake_lock_subscriber")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let mut sub = subscribe_scope(&adapter, ChangeNotificationScope::FileLocks).await;

        acquired(
            lock_acquire(
                &adapter,
                5,
                "client-a",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        assert_eq!(
            next_change(&mut sub, PUBSUB_BOUND).await,
            ChangeNotificationKind::FileLockChanged { ino: Some(5) }
        );

        blocked(
            lock_acquire(
                &adapter,
                5,
                "client-b",
                HardLockKind::Exclusive,
                LOCK_LONG_TTL,
            )
            .await,
        );
        let quiet = sub
            .next_notification(&bounded_ctx(PUBSUB_QUIET))
            .await
            .expect_err("a refused acquire publishes nothing");
        assert!(
            matches!(quiet, SharedMetadataError::DeadlineExceeded { .. }),
            "quiet window must end as DeadlineExceeded, got {quiet:?}"
        );

        assert_eq!(
            lock_release(&adapter, 5, "client-a").await,
            FileLockLeaseReleaseOutcome::Released(None)
        );
        assert_eq!(
            next_change(&mut sub, PUBSUB_BOUND).await,
            ChangeNotificationKind::FileLockChanged { ino: Some(5) }
        );
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn pubsub_dropped_connection_errors_and_resubscribe_converges() {
    let Some(server) =
        DisposableRedisServer::start("pubsub_dropped_connection_errors_and_resubscribe_converges")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        vol.create_volume(&VolumeSettings::default()).await;
        let (adapter, _) = vol.bound_adapter().await;
        let session = vol.register(&client_name(0)).await;
        let mut sub = subscribe_scope(&adapter, ChangeNotificationScope::Metadata).await;

        let mut kill = redis::cmd("CLIENT");
        kill.arg("KILL").arg("TYPE").arg("pubsub");
        let killed: i64 = query(&vol.pool, &kill).await;
        assert!(killed >= 1, "the pubsub client must be killed");

        let error = sub
            .next_notification(&bounded_ctx(PUBSUB_BOUND))
            .await
            .expect_err("a killed subscription must surface an error");
        assert!(
            matches!(error, SharedMetadataError::Unavailable { .. }),
            "dropped connection maps to Unavailable, got {error:?}"
        );
        drop(sub);

        // Published while no subscription exists: the hint is lost, durable state is not.
        let missed = publish(
            &adapter,
            &request(
                &client_name(0),
                session.fence(),
                vec![batch(vec![remove_attr(ino_for(0, 0, 0))])],
            ),
        )
        .await;

        let mut resubscribed = subscribe_scope(&adapter, ChangeNotificationScope::Metadata).await;
        assert_eq!(
            head(&adapter).await,
            missed.head_version,
            "durable head converges to the missed publish"
        );

        let fresh = publish(
            &adapter,
            &request(
                &client_name(0),
                session.fence(),
                vec![batch(vec![remove_attr(ino_for(0, 1, 0))])],
            ),
        )
        .await;
        let ChangeNotificationKind::MetadataChanged { observed_version } =
            next_change(&mut resubscribed, PUBSUB_BOUND).await
        else {
            panic!("resubscribed Metadata subscriber must receive the next publish");
        };
        assert_eq!(observed_version, Some(fresh.head_version));
    })
    .await;
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn pubsub_dropping_subscription_leaves_no_pubsub_client() {
    let Some(server) =
        DisposableRedisServer::start("pubsub_dropping_subscription_leaves_no_pubsub_client")
    else {
        return;
    };
    run_live(server.url(), |vol| async move {
        let adapter = file_lock_adapter(&vol).await;
        let metadata = subscribe_scope(&adapter, ChangeNotificationScope::Metadata).await;
        let locks = subscribe_scope(&adapter, ChangeNotificationScope::FileLocks).await;
        assert_eq!(pubsub_client_count(&vol.pool).await, 2);

        drop(metadata);
        drop(locks);
        let deadline = Instant::now() + PUBSUB_CLIENT_BOUND;
        while pubsub_client_count(&vol.pool).await != 0 {
            assert!(
                Instant::now() < deadline,
                "dropped subscriptions must close their pubsub clients within {PUBSUB_CLIENT_BOUND:?}"
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await;
}

// ---------------------------------------------------------------------------
// retained trash seed, receipt and orphan pruners
// ---------------------------------------------------------------------------

/// Deletion time of records old enough to pass the orphan age floor.
const OLD_DELETE_SECS: u64 = 1_700_000_000;

fn authority_entry(
    receipt: u64,
    state: RetainedEntryState,
    revision: u64,
    deleted_at_unix_secs: u64,
) -> RetainedEntry {
    RetainedEntry {
        version: 1,
        revision,
        receipt,
        inode: receipt + 1_000,
        original_parent: 1,
        original_name: format!("file-{receipt}.txt").into_bytes(),
        deleted_at_unix_secs,
        state,
    }
}

fn purge_user_state() -> RetainedEntryState {
    RetainedEntryState::PurgeRequested {
        reason: RetainedPurgeReason::User,
    }
}

fn unix_now_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .expect("clock is after the epoch")
        .as_secs()
}

/// Seeds records through the `sfs_seed_trash_authority` builder; returns the
/// count written, or the refusal text.
async fn seed_authority(
    pool: &RedisPool,
    keys: &VolumeKeys,
    entries: &[RetainedEntry],
) -> Result<u64, String> {
    let upserts: Vec<LuaRetainedUpsert> = entries
        .iter()
        .map(|entry| LuaRetainedUpsert::from_entry(entry).expect("entry encodes"))
        .collect();
    let cmd = seed_trash_authority_cmd(keys.seed_trash_authority_keys(), &upserts);
    let reply: Value = pool
        .query(&cmd, &CancellationToken::new())
        .await
        .map_err(|error| error.to_string())?;
    decode_seed_trash_reply(reply).map_err(|error| format!("{error:?}"))
}

async fn hlen(pool: &RedisPool, key: &str) -> i64 {
    let mut cmd = redis::cmd("HLEN");
    cmd.arg(key);
    query(pool, &cmd).await
}

async fn zcard(pool: &RedisPool, key: &str) -> i64 {
    let mut cmd = redis::cmd("ZCARD");
    cmd.arg(key);
    query(pool, &cmd).await
}

async fn listed(adapter: &RedisEventLogAdapter) -> Vec<RetainedEntry> {
    adapter
        .list_retained_authority(VOLUME_ID, &ctx())
        .await
        .expect("retained authority lists")
}

async fn retained_authority_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let adapter = vol.adapter();
    let pool = vol.pool.as_ref();
    let keys = &vol.keys;
    let retained = authority_entry(101, RetainedEntryState::Retained, 0, OLD_DELETE_SECS);
    let old_purge = authority_entry(102, purge_user_state(), 1, OLD_DELETE_SECS);
    let young_purge = authority_entry(103, purge_user_state(), 1, unix_now_secs());
    let seeded = [retained.clone(), old_purge.clone(), young_purge.clone()];

    // Seed admits every record; a rerun is idempotent and writes nothing.
    assert_eq!(seed_authority(pool, keys, &seeded).await, Ok(3));
    assert_eq!(
        seed_authority(pool, keys, &seeded).await,
        Ok(0),
        "rerun writes nothing"
    );
    assert_eq!(listed(&adapter).await, seeded.to_vec());

    // A different record for an existing receipt refuses the whole call.
    let conflicting = authority_entry(
        101,
        RetainedEntryState::Restored {
            parent: 1,
            name: b"restored.txt".to_vec(),
        },
        1,
        OLD_DELETE_SECS,
    );
    assert!(
        seed_authority(pool, keys, &[conflicting]).await.is_err(),
        "a conflicting transition must be refused"
    );
    assert_eq!(
        listed(&adapter).await,
        seeded.to_vec(),
        "refusal wrote nothing"
    );
    assert_eq!(
        hlen(pool, &keys.trash_auth).await,
        6,
        "three records plus three m: fields"
    );

    // Receipt and trash-orphan pruning is deferred: no pruner runs, so every seeded
    // record stays (PostgreSQL never deletes trash authority).
    assert_eq!(
        listed(&adapter).await,
        seeded.to_vec(),
        "authority is never pruned"
    );
}

#[tokio::test]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn retained_authority_seed_is_idempotent_and_refuses_conflicts() {
    let Some(server) =
        DisposableRedisServer::start("retained_authority_seed_is_idempotent_and_refuses_conflicts")
    else {
        return;
    };
    run_live(server.url(), retained_authority_scenario).await;
}

// ---------------------------------------------------------------------------
// Redis JanitorRemoteBackend
// ---------------------------------------------------------------------------

const JANITOR_OWNER: &str = "janitor-backend-deleter";
const UPLOADED_DOC: &str = r#"{"state":"uploaded","updated_at_ms":1}"#;
const PUBLISHED_DOC: &str = r#"{"state":"published","updated_at_ms":1}"#;
const DELETED_DOC: &str = r#"{"state":"deleted","updated_at_ms":1}"#;

fn janitor_format(vol: &LiveVolume) -> FormatInfo {
    FormatInfo::new(
        "t1047-janitor".to_owned(),
        vol.uuid.clone(),
        FormatInfoDataStore {
            endpoint: "https://s3.example.invalid".to_owned(),
            bucket: "t1047-bucket".to_owned(),
            access_key: "t1047-access".to_owned(),
            secret_key: format!("t1047-secret-{}", Uuid::new_v4().simple()),
            region: "us-east-1".to_owned(),
        },
        4,
    )
    .expect("format info is valid")
}

/// Sets each member's ZSET score in one `ZADD`.
async fn zadd(pool: &RedisPool, key: &str, pairs: &[(i64, String)]) {
    let mut cmd = redis::cmd("ZADD");
    cmd.arg(key);
    for (score, member) in pairs {
        cmd.arg(*score).arg(member.as_str());
    }
    let _: i64 = query(pool, &cmd).await;
}

async fn zrem(pool: &RedisPool, key: &str, member: &str) {
    let mut cmd = redis::cmd("ZREM");
    cmd.arg(key).arg(member);
    let _: i64 = query(pool, &cmd).await;
}

/// Calls the synchronous backend on a blocking section of the multi-thread runtime.
async fn janitor_lock_held(adapter: &Arc<RedisEventLogAdapter>) -> RedisJanitorBackend {
    let mut backend =
        RedisJanitorBackend::new(Arc::clone(adapter), VOLUME_ID).expect("backend binds");
    let acquired = blocking(|| backend.try_acquire_global_janitor_lock());
    assert!(acquired.expect("janitor lock acquires"), "lock is free");
    backend
}

async fn janitor_backend_protection_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("janitor-backend-owner").await;
    let (adapter, _) = vol.bound_adapter().await;
    let adapter = Arc::new(adapter);
    let pool = vol.pool.as_ref();
    let keys = &vol.keys;
    let referenced = object_id(8, 1);
    let pinned = object_id(8, 2);
    let free = object_id(8, 3);
    let stale = object_id(8, 4);
    for oid in [referenced, pinned] {
        hset(pool, &keys.gc_uploads, &[(&oid.to_string(), UPLOADED_DOC)]).await;
    }
    // An uploaded object is in flight and stays protected; only published objects are claimable.
    for oid in [free, stale] {
        hset(pool, &keys.gc_uploads, &[(&oid.to_string(), PUBLISHED_DOC)]).await;
    }
    // A published slice keeps `snap:refcnt` for `referenced`.
    publish(
        &adapter,
        &request(
            "janitor-backend-client",
            session.fence(),
            vec![batch(vec![base_slices(10, &[referenced])])],
        ),
    )
    .await;
    // `pinned` has no reference, but an open reachability interval started at 1
    // and a cut at 2 keeps it pinned.
    hset(pool, &keys.snap_reach_open, &[(&pinned.to_string(), "1")]).await;
    zadd(pool, &keys.snap_cuts, &[(2, "2".to_owned())]).await;

    let referenced_before = upload_state(pool, keys, referenced).await;
    let pinned_before = upload_state(pool, keys, pinned).await;

    let mut backend = janitor_lock_held(&adapter).await;
    let mut rival = RedisJanitorBackend::new(Arc::clone(&adapter), VOLUME_ID).expect("rival binds");
    let rival_acquired = blocking(|| rival.try_acquire_global_janitor_lock());
    assert!(
        !rival_acquired.expect("rival lock query"),
        "a second holder must not acquire a held lock"
    );

    let format = janitor_format(&vol);
    let protection =
        blocking(|| backend.check_eligibility(&format, 0, &[referenced, pinned, free], 0))
            .expect("protection reads");
    assert!(protection.referenced.contains(&referenced));
    assert!(protection.snapshot_pins.contains(&pinned));
    assert!(!protection.referenced.contains(&free));
    assert!(!protection.snapshot_pins.contains(&free));

    let claimed =
        blocking(|| backend.claim_object_deletions(&[referenced, pinned, free], JANITOR_OWNER))
            .expect("claim reads");
    assert_eq!(
        claimed.keys().copied().collect::<BTreeSet<u64>>(),
        BTreeSet::from([free]),
        "only the unprotected object may be claimed"
    );
    let free_fence = claimed[&free];
    assert!(free_fence >= 1, "claim returns a positive fence");
    assert_eq!(
        upload_state(pool, keys, free).await.as_deref(),
        Some("delete_pending")
    );
    assert_eq!(
        upload_state(pool, keys, referenced).await,
        referenced_before
    );
    assert_eq!(upload_state(pool, keys, pinned).await, pinned_before);

    let stale_settle = blocking(|| {
        backend.settle_object_deletions(
            &[JanitorDeletionSettlement::Finished {
                object_id: free,
                fencing_token: free_fence + 1,
                outcome: UploadedObjectDeletionOutcome::Deleted,
            }],
            JANITOR_OWNER,
        )
    })
    .expect("stale settle reads");
    assert!(stale_settle.is_empty(), "a stale fence settles nothing");
    assert_eq!(
        upload_state(pool, keys, free).await.as_deref(),
        Some("delete_pending")
    );

    let settled = blocking(|| {
        backend.settle_object_deletions(
            &[JanitorDeletionSettlement::Finished {
                object_id: free,
                fencing_token: free_fence,
                outcome: UploadedObjectDeletionOutcome::Deleted,
            }],
            JANITOR_OWNER,
        )
    })
    .expect("settle reads");
    assert_eq!(settled, HashSet::from([free]));
    assert_eq!(
        upload_state(pool, keys, free).await.as_deref(),
        Some("deleted")
    );

    // Releasing the lock makes every later Janitor write refuse without writing.
    blocking(|| backend.release_global_janitor_lock()).expect("release");
    assert!(!backend.lock_is_held());
    let refused = blocking(|| backend.claim_object_deletions(&[stale], JANITOR_OWNER));
    assert!(
        matches!(refused, Err(JanitorMetadataError::UnsafeToDelete(_))),
        "a claim without the lock must be refused, got {refused:?}"
    );
    assert_eq!(
        upload_state(pool, keys, stale).await.as_deref(),
        Some("published"),
        "a refused claim leaves the object untouched"
    );

    // Settlement needs the held Janitor lock too (PostgreSQL refuses the same way).
    let refused_settle = blocking(|| {
        backend.settle_object_deletions(
            &[JanitorDeletionSettlement::Finished {
                object_id: stale,
                fencing_token: 1,
                outcome: UploadedObjectDeletionOutcome::Deleted,
            }],
            JANITOR_OWNER,
        )
    });
    assert!(
        matches!(refused_settle, Err(JanitorMetadataError::UnsafeToDelete(_))),
        "a settlement without the lock must be refused, got {refused_settle:?}"
    );
    assert_eq!(
        upload_state(pool, keys, stale).await.as_deref(),
        Some("published"),
        "a refused settlement leaves the object untouched"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn janitor_backend_protects_referenced_and_pinned_objects_and_fences_settlements() {
    let Some(server) = DisposableRedisServer::start(
        "janitor_backend_protects_referenced_and_pinned_objects_and_fences_settlements",
    ) else {
        return;
    };
    run_live(server.url(), janitor_backend_protection_scenario).await;
}

async fn janitor_backend_paging_and_prune_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("janitor-backend-pager").await;
    let (adapter, _) = vol.bound_adapter().await;
    let adapter = Arc::new(adapter);
    let pool = vol.pool.as_ref();
    let keys = &vol.keys;
    let mut backend = janitor_lock_held(&adapter).await;

    // Two ties at 1 s, then 2 s (tie) and 3 s, then a 40-member tie group at 4 s
    // (paged by rank with a fixed read bound), plus one candidate beyond the bound.
    let members: Vec<u64> = (1..=45).map(|counter| object_id(9, counter)).collect();
    let scores: Vec<i64> = [1_000, 1_000, 2_000, 2_000, 3_000]
        .into_iter()
        .chain(std::iter::repeat_n(4_000, 40))
        .collect();
    let mut pairs: Vec<(i64, String)> = members
        .iter()
        .zip(scores.iter().copied())
        .map(|(oid, score)| (score, oid.to_string()))
        .collect();
    pairs.push((20_000, object_id(9, 1_000).to_string()));
    zadd(pool, &keys.gc_cand, &pairs).await;

    let mut collected: Vec<(u64, i64)> = Vec::new();
    let mut after: Option<(i64, u64)> = None;
    loop {
        let page = blocking(|| backend.gc_candidate_page(after, 2, 10, false))
            .expect("candidate page reads");
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 2, "a page never exceeds its limit");
        after = page.last().map(|&(oid, micros)| (micros, oid));
        collected.extend(page);
        assert!(collected.len() <= members.len(), "paging must terminate");
    }
    let mut expected: Vec<(u64, i64)> = members
        .iter()
        .zip(scores.iter().copied())
        .map(|(oid, score)| (*oid, score * 1_000))
        .collect();
    // Redis orders equal scores by member bytes, not by numeric object id.
    expected.sort_by(|a, b| {
        a.1.cmp(&b.1)
            .then_with(|| a.0.to_string().cmp(&b.0.to_string()))
    });
    assert_eq!(
        collected, expected,
        "paging resumes without skips or repeats"
    );

    // The Janitor claims (removes) each page before reading the next, so the cursor
    // member is usually gone; paging a tie group must still skip nothing.
    let tied: Vec<u64> = (1..=30).map(|counter| object_id(12, counter)).collect();
    let tied_pairs: Vec<(i64, String)> = tied.iter().map(|oid| (5_000, oid.to_string())).collect();
    zadd(pool, &keys.gc_cand, &tied_pairs).await;
    for oid in &members {
        zrem(pool, &keys.gc_cand, &oid.to_string()).await;
    }
    let mut drained: Vec<u64> = Vec::new();
    let mut after: Option<(i64, u64)> = None;
    loop {
        let page = blocking(|| backend.gc_candidate_page(after, 3, 10, false))
            .expect("candidate page reads");
        if page.is_empty() {
            break;
        }
        assert!(page.len() <= 3, "a page never exceeds its limit");
        after = page.last().map(|&(oid, micros)| (micros, oid));
        for &(oid, _) in &page {
            zrem(pool, &keys.gc_cand, &oid.to_string()).await;
            drained.push(oid);
        }
        assert!(drained.len() <= tied.len(), "paging must terminate");
    }
    let mut want: Vec<u64> = tied.clone();
    want.sort_by_key(|oid| oid.to_string());
    assert_eq!(
        drained, want,
        "removing the cursor member skips no tied candidate"
    );

    // Watermark 1_000_000 covers counters below it: 1030 of them are terminal and
    // prunable. The two counters above it are kept even at the head of the window.
    let ns_field = "10";
    hset(pool, &keys.watermarks, &[(ns_field, "1000000")]).await;
    let kept_low = object_id(10, 2_000_000);
    let kept_high = object_id(10, 2_000_001);
    let mut docs: Vec<(String, String)> = Vec::new();
    let mut fences: Vec<(i64, String)> =
        vec![(1, kept_low.to_string()), (2, kept_high.to_string())];
    docs.push((kept_low.to_string(), DELETED_DOC.to_owned()));
    docs.push((kept_high.to_string(), DELETED_DOC.to_owned()));
    for counter in 1..=1030_u64 {
        let oid = object_id(10, counter);
        docs.push((oid.to_string(), DELETED_DOC.to_owned()));
        fences.push((1_000 + counter as i64, oid.to_string()));
    }
    let doc_refs: Vec<(&str, &str)> = docs
        .iter()
        .map(|(field, value)| (field.as_str(), value.as_str()))
        .collect();
    hset(pool, &keys.gc_uploads, &doc_refs).await;
    zadd(pool, &keys.gc_fences, &fences).await;
    // A deleted object keeps the closed interval of its last reference until pruned.
    let gone = object_id(10, 7);
    hset(
        pool,
        &keys.snap_reach_hist,
        &[(&gone.to_string(), "closed")],
    )
    .await;

    let pruned = blocking(|| backend.prune_object_deletion_fences()).expect("prune runs");
    assert_eq!(
        pruned, 1030,
        "every below-watermark terminal fence is pruned"
    );
    assert_eq!(
        zcard(pool, &keys.gc_fences).await,
        2,
        "fences at or above the watermark survive"
    );
    assert_eq!(
        hget(pool, &keys.gc_uploads, &kept_high.to_string())
            .await
            .as_deref(),
        Some(DELETED_DOC),
        "the record of a kept fence is not dropped"
    );
    assert_eq!(
        hget(pool, &keys.snap_reach_hist, &gone.to_string()).await,
        None,
        "a pruned fence drops the deleted object's reachability history"
    );
    blocking(|| backend.release_global_janitor_lock()).expect("release");

    // With its fence and history gone, the deleted object stays unpublishable.
    assert_refused_without_writes(
        &vol,
        &adapter,
        &request(
            "janitor-backend-pager",
            session.fence(),
            vec![batch(vec![base_slices(11, &[gone])])],
        ),
        SharedMetadataError::PublicationFenced(PublicationFenceReason::PayloadObjectFenced),
        "republish of a pruned deleted object",
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn janitor_backend_candidate_paging_resumes_and_fence_prune_is_bounded() {
    let Some(server) = DisposableRedisServer::start(
        "janitor_backend_candidate_paging_resumes_and_fence_prune_is_bounded",
    ) else {
        return;
    };
    run_live(server.url(), janitor_backend_paging_and_prune_scenario).await;
}

async fn janitor_backend_sweep_scenario(vol: Arc<LiveVolume>) {
    vol.create_volume(&VolumeSettings::default()).await;
    let (adapter, _) = vol.bound_adapter().await;
    let adapter = Arc::new(adapter);
    let mut backend = janitor_lock_held(&adapter).await;
    let prefix = "data/";
    let scope = || JanitorSweepScope {
        volume_uuid: vol.uuid.as_str(),
        endpoint: "https://s3.example.invalid",
        bucket: "t1047-bucket",
        data_prefix: prefix,
        listing_strategy: "t1047-v1",
    };

    let initial = blocking(|| backend.load_sweep_checkpoint(scope(), true)).expect("initial load");
    assert!(initial.after_key.is_none() && initial.pending_key.is_none());

    let pending_oid = object_id(11, 7);
    let pending_key = format!("{prefix}{:04x}/{:016x}", pending_oid as u16, pending_oid);
    let after_key = format!("{pending_key}-after");
    let checkpoint = JanitorSweepCheckpoint {
        after_key: Some(after_key.clone()),
        pending_object_id: Some(pending_oid),
        pending_key: Some(pending_key.clone()),
    };
    blocking(|| backend.save_sweep_checkpoint(scope(), &checkpoint)).expect("save checkpoint");
    let loaded = blocking(|| backend.load_sweep_checkpoint(scope(), false)).expect("load");
    assert_eq!(loaded.after_key, Some(after_key.clone()));
    assert_eq!(loaded.pending_object_id, Some(pending_oid));
    assert_eq!(loaded.pending_key, Some(pending_key));

    // A different storage scope starts the sweep over and keeps the stored record.
    let other = || JanitorSweepScope {
        bucket: "other-bucket",
        ..scope()
    };
    let reset = blocking(|| backend.load_sweep_checkpoint(other(), false)).expect("scope load");
    assert!(reset.after_key.is_none() && reset.pending_object_id.is_none());
    let kept = blocking(|| backend.load_sweep_checkpoint(scope(), false)).expect("kept load");
    assert_eq!(kept.after_key, Some(after_key));

    // A traversal key is refused before anything is written.
    let escaping = JanitorSweepCheckpoint {
        after_key: Some(format!("{prefix}../escape")),
        pending_object_id: None,
        pending_key: None,
    };
    let refused = blocking(|| backend.save_sweep_checkpoint(scope(), &escaping));
    assert!(refused.is_err(), "a traversal checkpoint key is rejected");
    let still = blocking(|| backend.load_sweep_checkpoint(scope(), false)).expect("still loads");
    assert_eq!(still.pending_object_id, Some(pending_oid));
    blocking(|| backend.release_global_janitor_lock()).expect("release");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn janitor_backend_sweep_checkpoint_round_trips_and_rejects_unsafe_keys() {
    let Some(server) = DisposableRedisServer::start(
        "janitor_backend_sweep_checkpoint_round_trips_and_rejects_unsafe_keys",
    ) else {
        return;
    };
    run_live(server.url(), janitor_backend_sweep_scenario).await;
}

// ---------------------------------------------------------------------------
// Snapshot v2 catalog and creation jobs
// ---------------------------------------------------------------------------

/// Publishes a baseline checkpoint so a Snapshot v2 capture has a source to cut.
async fn snapshot_source(vol: &LiveVolume) -> (Arc<RedisEventLogAdapter>, Session, LeaseToken) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("snap-a").await;
    let (adapter, _) = vol.bound_adapter().await;
    publish_batches(&adapter, &session, 10).await;
    let lease = claim_lease(&adapter, "snap-a").await;
    let bytes = pattern_bytes(MULTI_CHUNK_BYTES, 7);
    publish_ckpt(&adapter, &session, &lease, 6, &bytes, 4, 1)
        .await
        .expect("source checkpoint publishes");
    (Arc::new(adapter), session, lease)
}

fn snapshot_backend(adapter: &Arc<RedisEventLogAdapter>) -> RedisSnapshotBackend {
    RedisSnapshotBackend::new(Arc::clone(adapter), VOLUME_ID)
}

fn snapshot_artifact(cut: SnapshotCut, sha: [u8; 32]) -> SnapshotArtifactDescriptor {
    SnapshotArtifactDescriptor::new(
        "snapshots/t1047/artifact.tar",
        1,
        1,
        SnapshotSha256::from_bytes(sha),
        42,
        cut,
        Timestamp::now(),
    )
    .expect("artifact descriptor is valid")
}

async fn snapshot_create_claim_publish_scenario(vol: Arc<LiveVolume>) {
    let (adapter, _session, _lease) = snapshot_source(&vol).await;
    let backend = snapshot_backend(&adapter);
    let created = blocking(|| {
        backend.create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).expect("manual retention"),
        )
    })
    .expect("capture commits the cut");
    assert_eq!(created.lifecycle, SnapshotLifecycle::Creating);
    assert_eq!(created.creation_state, SnapshotCreationState::Queued);
    assert_eq!(
        created.cut.cut_version(),
        10,
        "cut is the head at capture time"
    );

    let worker = SnapshotWorkerId::new("worker-a").expect("worker id");
    let claim = backend
        .claim_next(&worker, Duration::from_secs(60))
        .await
        .expect("claim reads")
        .expect("queued job is claimable");
    assert_eq!(claim.job.snapshot_id, created.snapshot_id);

    let rival = SnapshotWorkerId::new("worker-b").expect("worker id");
    let follow = backend
        .claim_id_or_follow(&created.snapshot_id, &rival, Duration::from_secs(60))
        .await
        .expect("follow reads");
    assert!(
        matches!(follow, SnapshotClaimOrFollow::Follow(_)),
        "a live lease must be followed, not re-claimed"
    );

    let sha = sha256_of(b"t1047-artifact");
    let descriptor = snapshot_artifact(created.cut, sha);
    let proofs = vec![SnapshotPayloadProof {
        object_id: 1,
        offset: 0,
        length: 42,
        sha256: SnapshotSha256::from_bytes(sha),
    }];
    let ready = backend
        .publish_ready(&claim, &descriptor, &proofs)
        .await
        .expect("publish_ready commits the artifact");
    assert_eq!(ready.lifecycle, SnapshotLifecycle::Ready);
    assert_eq!(ready.creation_state, SnapshotCreationState::Completed);
    assert_eq!(
        ready.artifact.as_ref().map(|artifact| artifact.byte_length),
        Some(42)
    );

    let loaded = backend
        .load_catalog(&created.snapshot_id)
        .await
        .expect("catalog entry loads");
    assert_eq!(loaded.lifecycle, SnapshotLifecycle::Ready);
    let listed = backend.list_catalog().await.expect("catalog lists");
    assert!(
        listed
            .iter()
            .any(|entry| entry.snapshot_id == created.snapshot_id
                && entry.lifecycle == SnapshotLifecycle::Ready),
        "paged catalog lists the ready snapshot"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn snapshot_v2_redis_create_claim_follow_and_publish_ready() {
    let Some(server) =
        DisposableRedisServer::start("snapshot_v2_redis_create_claim_follow_and_publish_ready")
    else {
        return;
    };
    run_live(server.url(), snapshot_create_claim_publish_scenario).await;
}

async fn snapshot_delete_scenario(vol: Arc<LiveVolume>) {
    let (adapter, _session, _lease) = snapshot_source(&vol).await;
    let backend = snapshot_backend(&adapter);
    let created = blocking(|| {
        backend.create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).expect("manual retention"),
        )
    })
    .expect("capture commits the cut");
    let deleting = blocking(|| backend.delete_snapshot_v2(&created.snapshot_id))
        .expect("delete marks the snapshot");
    assert_eq!(deleting.lifecycle, SnapshotLifecycle::Deleting);
    let again = blocking(|| backend.delete_snapshot_v2(&created.snapshot_id))
        .expect("delete is idempotent");
    assert_eq!(again.lifecycle, SnapshotLifecycle::Deleting);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn snapshot_v2_redis_delete_marks_deleting_and_is_idempotent() {
    let Some(server) =
        DisposableRedisServer::start("snapshot_v2_redis_delete_marks_deleting_and_is_idempotent")
    else {
        return;
    };
    run_live(server.url(), snapshot_delete_scenario).await;
}

async fn snapshot_takeover_scenario(vol: Arc<LiveVolume>) {
    let (adapter, _session, _lease) = snapshot_source(&vol).await;
    let backend = snapshot_backend(&adapter);
    let created = blocking(|| {
        backend.create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).expect("manual retention"),
        )
    })
    .expect("capture commits the cut");

    let worker_a = SnapshotWorkerId::new("worker-a").expect("worker id");
    let stale = backend
        .claim_next(&worker_a, Duration::from_secs(1))
        .await
        .expect("claim reads")
        .expect("queued job is claimable");

    // Bounded poll on the observable lease expiry; no fixed coordination sleep.
    let worker_b = SnapshotWorkerId::new("worker-b").expect("worker id");
    let deadline = Instant::now() + Duration::from_secs(30);
    let taken = loop {
        match backend
            .claim_id_or_follow(&created.snapshot_id, &worker_b, Duration::from_secs(60))
            .await
            .expect("takeover read")
        {
            SnapshotClaimOrFollow::Claimed(claim) => break claim,
            SnapshotClaimOrFollow::Follow(_) => {
                assert!(Instant::now() < deadline, "lease never expired");
                tokio::time::sleep(Duration::from_millis(25)).await;
            }
        }
    };
    assert_eq!(taken.lease.owner, "worker-b");
    assert_eq!(
        taken.lease.fencing_token,
        stale.lease.fencing_token + 1,
        "takeover advances the fencing token"
    );

    let sha = sha256_of(b"t1047-takeover");
    let descriptor = snapshot_artifact(created.cut, sha);
    let proofs = vec![SnapshotPayloadProof {
        object_id: 1,
        offset: 0,
        length: 42,
        sha256: SnapshotSha256::from_bytes(sha),
    }];
    assert!(
        backend
            .publish_ready(&stale, &descriptor, &proofs)
            .await
            .is_err(),
        "a stale token must not publish"
    );
    let ready = backend
        .publish_ready(&taken, &descriptor, &proofs)
        .await
        .expect("current holder publishes");
    assert_eq!(ready.lifecycle, SnapshotLifecycle::Ready);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn snapshot_v2_redis_expired_lease_is_taken_over_and_fences_stale_holder() {
    let Some(server) = DisposableRedisServer::start(
        "snapshot_v2_redis_expired_lease_is_taken_over_and_fences_stale_holder",
    ) else {
        return;
    };
    run_live(server.url(), snapshot_takeover_scenario).await;
}

// ---------------------------------------------------------------------------
// reconstruct, source-floor pruning and crash resume
// ---------------------------------------------------------------------------

/// Local redb writer that produces real serving-checkpoint bytes and the event
/// batches published to the Redis volume, so reconstruction replays namespace
/// events rather than opaque filler.
struct SnapshotWriter {
    engine: RedbMetaEngine,
    cursor: u64,
    _dir: tempfile::TempDir,
}

impl SnapshotWriter {
    fn new(uuid: &str) -> Self {
        let dir = tempfile::Builder::new()
            .prefix("snapshot-v2-redis-writer-")
            .tempdir()
            .expect("writer tempdir");
        let engine = RedbMetaEngine::open(dir.path().join("meta.redb")).expect("writer opens");
        let format = FormatInfo::new(
            "t1047-volume".to_owned(),
            uuid.to_owned(),
            FormatInfoDataStore {
                endpoint: "https://s3.example.invalid".to_owned(),
                bucket: "t1047-bucket".to_owned(),
                access_key: "t1047-access".to_owned(),
                secret_key: format!("t1047-secret-{}", Uuid::new_v4().simple()),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("format info is valid");
        engine.set_format_info(&format).expect("writer format info");
        engine.init_root(0, 0).expect("writer root");
        let cursor = engine
            .get_counter(studiofs_meta::schema::counters::NEXT_EVENT_SEQ)
            .expect("writer event cursor");
        Self {
            engine,
            cursor,
            _dir: dir,
        }
    }

    /// Creates `name` in the root and returns the events it produced as one batch.
    fn mkdir(&mut self, name: &[u8]) -> EncodedEventBatch {
        self.engine
            .create_dir(studiofs_meta::schema::ROOT_INO, name, 0, 0, 0o755)
            .expect("writer creates directory");
        let end = self
            .engine
            .get_counter(studiofs_meta::schema::counters::NEXT_EVENT_SEQ)
            .expect("writer event cursor");
        let events = self
            .engine
            .read_events_range(self.cursor, end)
            .expect("writer reads its events");
        assert!(!events.is_empty(), "directory creation emits events");
        self.cursor = end;
        batch(events.into_iter().map(enc).collect())
    }

    fn checkpoint(&self) -> Vec<u8> {
        self.engine
            .export_serving_checkpoint_bytes()
            .expect("writer exports its serving checkpoint")
    }
}

/// Publishes one writer directory as the next event version and returns the head.
async fn publish_mkdir(
    adapter: &RedisEventLogAdapter,
    session: &Session,
    writer: &mut SnapshotWriter,
    name: &[u8],
) -> i64 {
    let batch = writer.mkdir(name);
    publish(
        adapter,
        &request(&client_name(0), session.fence(), vec![batch]),
    )
    .await;
    head(adapter).await
}

fn root_has(meta: &RedbMetaEngine, name: &[u8]) -> bool {
    meta.lookup(studiofs_meta::schema::ROOT_INO, name).is_ok()
}

/// Checkpoints the `checkpointed` directories, captures a cut, then adds one
/// directory at the cut and one after it. The reconstructed cut must contain
/// everything up to and including the cut and nothing after it.
async fn snapshot_reconstruct_scenario(vol: Arc<LiveVolume>, checkpointed: &[&str]) {
    vol.create_volume(&VolumeSettings::default()).await;
    let session = vol.register("reconstruct").await;
    let (adapter, _) = vol.bound_adapter().await;
    let adapter = Arc::new(adapter);
    let mut writer = SnapshotWriter::new(&vol.uuid);
    for name in checkpointed {
        publish_mkdir(&adapter, &session, &mut writer, name.as_bytes()).await;
    }
    let checkpoint_version = head(&adapter).await;
    assert_eq!(
        checkpoint_version,
        i64::try_from(checkpointed.len()).expect("small fixture")
    );
    let lease = claim_lease(&adapter, "reconstruct").await;
    publish_ckpt(
        &adapter,
        &session,
        &lease,
        checkpoint_version,
        &writer.checkpoint(),
        4,
        1,
    )
    .await
    .expect("writer checkpoint publishes");

    let at_cut = publish_mkdir(&adapter, &session, &mut writer, b"at-cut").await;
    let backend = snapshot_backend(&adapter);
    let created = blocking(|| {
        backend.create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).expect("manual retention"),
        )
    })
    .expect("capture commits the cut");
    assert_eq!(created.cut.cut_version(), at_cut, "cut is the head");
    publish_mkdir(&adapter, &session, &mut writer, b"after-cut").await;

    let descriptor = backend
        .load_descriptor(&created.snapshot_id)
        .await
        .expect("source descriptor loads");
    let dir = tempfile::Builder::new()
        .prefix("snapshot-v2-redis-reconstruct-")
        .tempdir()
        .expect("destination tempdir");
    let destination = dir.path().join("meta.redb");
    let reconstruction = backend
        .reconstruct(&created.cut, &descriptor, &destination)
        .await
        .expect("captured cut reconstructs");
    let reconstructed = RedbMetaEngine::open(&reconstruction.path).expect("reconstruction opens");

    for name in checkpointed.iter().copied().chain(["at-cut"]) {
        assert!(
            root_has(&reconstructed, name.as_bytes()),
            "cut must contain {name}"
        );
    }
    assert!(
        !root_has(&reconstructed, b"after-cut"),
        "events after the cut must be absent"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn snapshot_v2_redis_reconstruct_empty_volume_cut_excludes_later_events() {
    let Some(server) = DisposableRedisServer::start(
        "snapshot_v2_redis_reconstruct_empty_volume_cut_excludes_later_events",
    ) else {
        return;
    };
    run_live(server.url(), |vol| snapshot_reconstruct_scenario(vol, &[])).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn snapshot_v2_redis_reconstruct_populated_cut_excludes_later_events() {
    let Some(server) = DisposableRedisServer::start(
        "snapshot_v2_redis_reconstruct_populated_cut_excludes_later_events",
    ) else {
        return;
    };
    run_live(server.url(), |vol| {
        snapshot_reconstruct_scenario(vol, &["before-a", "before-b"])
    })
    .await;
}

/// Worker A claims with a short lease and vanishes. Worker B re-claims after
/// expiry and publishes; the catalog then holds exactly one ready entry and no
/// further claim is possible.
async fn snapshot_crash_resume_scenario(vol: Arc<LiveVolume>) {
    let (adapter, _session, _lease) = snapshot_source(&vol).await;
    let backend = snapshot_backend(&adapter);
    let created = blocking(|| {
        backend.create_snapshot_v2(
            SnapshotOrigin::Manual,
            SnapshotRetention::manual(None).expect("manual retention"),
        )
    })
    .expect("capture commits the cut");

    let worker_a = SnapshotWorkerId::new("worker-a").expect("worker id");
    let vanished = backend
        .claim_next(&worker_a, Duration::from_secs(1))
        .await
        .expect("claim reads")
        .expect("queued job is claimable");

    let worker_b = SnapshotWorkerId::new("worker-b").expect("worker id");
    let taken = poll_until("expired lease takeover", || {
        let backend = &backend;
        let id = &created.snapshot_id;
        let worker = &worker_b;
        async move {
            match backend
                .claim_id_or_follow(id, worker, Duration::from_secs(60))
                .await
                .expect("takeover read")
            {
                SnapshotClaimOrFollow::Claimed(claim) => Some(claim),
                SnapshotClaimOrFollow::Follow(_) => None,
            }
        }
    })
    .await;
    assert_eq!(taken.lease.owner, "worker-b");

    let sha = sha256_of(b"t1047-crash-resume");
    let descriptor = snapshot_artifact(created.cut, sha);
    let proofs = vec![SnapshotPayloadProof {
        object_id: 1,
        offset: 0,
        length: 42,
        sha256: SnapshotSha256::from_bytes(sha),
    }];
    let ready = backend
        .publish_ready(&taken, &descriptor, &proofs)
        .await
        .expect("new holder publishes");
    assert_eq!(ready.lifecycle, SnapshotLifecycle::Ready);

    let worker_c = SnapshotWorkerId::new("worker-c").expect("worker id");
    assert!(
        backend
            .claim_next(&worker_c, Duration::from_secs(60))
            .await
            .expect("claim reads")
            .is_none(),
        "a ready snapshot is never re-claimed"
    );
    assert!(
        backend
            .publish_ready(&vanished, &descriptor, &proofs)
            .await
            .is_err(),
        "the vanished holder cannot publish after takeover"
    );

    let listed = backend.list_catalog().await.expect("catalog lists");
    let matches: Vec<_> = listed
        .iter()
        .filter(|entry| entry.snapshot_id == created.snapshot_id)
        .collect();
    assert_eq!(matches.len(), 1, "catalog holds the snapshot exactly once");
    assert_eq!(matches[0].lifecycle, SnapshotLifecycle::Ready);
    assert_eq!(matches[0].creation_state, SnapshotCreationState::Completed);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
#[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
async fn snapshot_v2_redis_crash_resume_publishes_ready_exactly_once() {
    let Some(server) =
        DisposableRedisServer::start("snapshot_v2_redis_crash_resume_publishes_ready_exactly_once")
    else {
        return;
    };
    run_live(server.url(), snapshot_crash_resume_scenario).await;
}

// ---------------------------------------------------------------------------
// snapshot cleanup, mount leases, and automatic policies
// ---------------------------------------------------------------------------

/// WU6 scenarios. Trait methods that share names across ports (`claim_next`,
/// `renew_lease`, `release_lease`) are called fully qualified, so the scenarios
/// name the exact port they test.
mod wu6 {
    use super::*;
    use jiff::civil::Time;
    use studiofs_meta::snapshot::{
        SnapshotCatalogEntry, SnapshotDailyPolicy, SnapshotPolicyEvaluation, SnapshotVolumeContext,
    };
    use studiofs_meta::snapshot_ports::{
        SnapshotCleanupStore, SnapshotMountStore, SnapshotPolicyEvaluatorId, SnapshotPolicyStore,
        SnapshotPortError,
    };

    /// Captures a manual snapshot; it starts Creating with its cut pinned.
    async fn capture(backend: &RedisSnapshotBackend) -> SnapshotCatalogEntry {
        blocking(|| {
            backend.create_snapshot_v2(
                SnapshotOrigin::Manual,
                SnapshotRetention::manual(None).expect("manual retention"),
            )
        })
        .expect("capture commits the cut")
    }

    /// Runs the creation job for `created` and publishes it, so it is Ready.
    async fn publish(
        backend: &RedisSnapshotBackend,
        created: &SnapshotCatalogEntry,
    ) -> SnapshotCatalogEntry {
        let maker = SnapshotWorkerId::new("maker").expect("worker id");
        let claim = SnapshotJobStore::claim_next(backend, &maker, Duration::from_secs(60))
            .await
            .expect("claim reads")
            .expect("queued job is claimable");
        let sha = sha256_of(b"wu6-artifact");
        let descriptor = snapshot_artifact(created.cut, sha);
        let proofs = vec![SnapshotPayloadProof {
            object_id: 1,
            offset: 0,
            length: 42,
            sha256: SnapshotSha256::from_bytes(sha),
        }];
        SnapshotJobStore::publish_ready(backend, &claim, &descriptor, &proofs)
            .await
            .expect("publish_ready commits the artifact")
    }

    fn worker(name: &str) -> SnapshotWorkerId {
        SnapshotWorkerId::new(name).expect("worker id")
    }

    fn cache_sha(seed: &[u8]) -> SnapshotSha256 {
        SnapshotSha256::from_bytes(sha256_of(seed))
    }

    /// Score of `member` in the sorted set `key`, or `None` when absent.
    async fn zscore(vol: &LiveVolume, key: &str, member: &str) -> Option<f64> {
        let mut cmd = redis::cmd("ZSCORE");
        cmd.arg(key).arg(member);
        query::<Option<f64>>(vol.pool.as_ref(), &cmd).await
    }

    fn is_permanent(result: &Result<impl Sized, SnapshotPortError>, expected: &str) -> bool {
        matches!(
            result,
            Err(SnapshotPortError::Permanent { code, .. }) if code.as_str() == expected
        )
    }

    async fn delete_waits_for_mount_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let id = publish(&backend, &capture(&backend).await)
            .await
            .snapshot_id;
        let sha = cache_sha(b"cache-a");

        let mount = SnapshotMountStore::acquire(
            &backend,
            &id,
            "mount-a",
            "cache-a",
            &sha,
            Duration::from_secs(60),
        )
        .await
        .expect("ready snapshot mounts");
        assert!(
            SnapshotMountStore::has_active_lease(&backend, &id, "cache-a", &sha)
                .await
                .expect("active check reads"),
            "the mount is active"
        );

        let deleting = SnapshotCleanupStore::request_delete(&backend, &id)
            .await
            .expect("delete enters deleting");
        assert_eq!(deleting.lifecycle, SnapshotLifecycle::Deleting);
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_some(),
            "the cut stays pinned while the snapshot is mounted"
        );

        let blocked = SnapshotCleanupStore::claim_next(
            &backend,
            &worker("cleaner-a"),
            Duration::from_secs(60),
        )
        .await
        .expect("claim reads");
        assert!(
            blocked.is_none(),
            "cleanup waits while a mount lease is live"
        );

        SnapshotMountStore::release(&backend, &mount)
            .await
            .expect("mount releases");
        let claim = SnapshotCleanupStore::claim_next(
            &backend,
            &worker("cleaner-a"),
            Duration::from_secs(60),
        )
        .await
        .expect("claim reads")
        .expect("cleanup claims once the mount is released");
        assert_eq!(claim.catalog.snapshot_id, id);

        let deleted = SnapshotCleanupStore::finalize_deleted(&backend, &claim)
            .await
            .expect("finalize deletes");
        assert_eq!(deleted.lifecycle, SnapshotLifecycle::Deleted);
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_none(),
            "finalize removes the cut"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_delete_waits_for_mount_release_and_pins_cut() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_delete_waits_for_mount_release_and_pins_cut",
        ) else {
            return;
        };
        run_live(server.url(), delete_waits_for_mount_scenario).await;
    }

    async fn cut_pin_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let created = capture(&backend).await;
        let id = created.snapshot_id.clone();
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_some(),
            "the cut is pinned while creating"
        );

        let ready = publish(&backend, &created).await;
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_some(),
            "the cut is pinned while ready"
        );

        SnapshotCleanupStore::request_delete(&backend, &ready.snapshot_id)
            .await
            .expect("delete enters deleting");
        let claim = SnapshotCleanupStore::claim_next(
            &backend,
            &worker("cleaner-a"),
            Duration::from_secs(60),
        )
        .await
        .expect("claim reads")
        .expect("unmounted deleting snapshot is claimable");
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_some(),
            "the cut is removed only by finalize"
        );

        SnapshotCleanupStore::finalize_deleted(&backend, &claim)
            .await
            .expect("finalize deletes");
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_none(),
            "finalize removes the cut"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_cut_stays_pinned_until_finalize() {
        let Some(server) =
            DisposableRedisServer::start("snapshot_v2_redis_cut_stays_pinned_until_finalize")
        else {
            return;
        };
        run_live(server.url(), cut_pin_scenario).await;
    }

    async fn lease_exp_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let id = publish(&backend, &capture(&backend).await)
            .await
            .snapshot_id;
        SnapshotCleanupStore::request_delete(&backend, &id)
            .await
            .expect("delete enters deleting");

        let first = SnapshotCleanupStore::claim_next(
            &backend,
            &worker("cleaner-a"),
            Duration::from_secs(1),
        )
        .await
        .expect("claim reads")
        .expect("deleting snapshot is claimable");
        assert_eq!(
            zscore(&vol, &vol.keys.snap_cleanup_lease_exp, id.as_str()).await,
            Some(first.lease.expires_at.as_millisecond() as f64),
            "lease_exp indexes the live expiry"
        );

        // The lease expires without release; a rival takes it over, so the index
        // member is replaced by the new expiry rather than duplicated.
        let rival = worker("cleaner-b");
        let (backend_ref, rival_ref) = (&backend, &rival);
        let taken = poll_until("cleanup lease expiry", || async move {
            SnapshotCleanupStore::claim_next(backend_ref, rival_ref, Duration::from_secs(60))
                .await
                .expect("takeover reads")
        })
        .await;
        assert_eq!(taken.lease.owner, "cleaner-b");
        assert_eq!(
            taken.lease.fencing_token,
            first.lease.fencing_token + 1,
            "takeover advances the cleanup fencing token"
        );
        assert_eq!(
            zscore(&vol, &vol.keys.snap_cleanup_lease_exp, id.as_str()).await,
            Some(taken.lease.expires_at.as_millisecond() as f64),
            "lease_exp is replaced by the takeover expiry"
        );

        let stale =
            SnapshotCleanupStore::renew_lease(&backend, &first, Duration::from_secs(60)).await;
        assert!(
            is_permanent(&stale, "stale_lease"),
            "the expired holder cannot renew"
        );

        SnapshotCleanupStore::release_lease(&backend, &taken)
            .await
            .expect("current holder releases");
        assert_eq!(
            zscore(&vol, &vol.keys.snap_cleanup_lease_exp, id.as_str()).await,
            None,
            "release removes the lease_exp member"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_cleanup_lease_exp_follows_the_live_lease_and_takeover() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_cleanup_lease_exp_follows_the_live_lease_and_takeover",
        ) else {
            return;
        };
        run_live(server.url(), lease_exp_scenario).await;
    }

    /// A caller without a required maintenance capability is refused by the maintenance
    /// fence before the delete; nothing is written (no deleting, no cleanup queue row).
    async fn delete_fenced_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let id = publish(&backend, &capture(&backend).await)
            .await
            .snapshot_id;
        let before = SnapshotJobStore::load_catalog(&backend, &id)
            .await
            .expect("catalog reads");
        hset(
            vol.pool.as_ref(),
            &vol.keys.proto,
            &[("requirements_json", r#"{"maintain":["janitor"]}"#)],
        )
        .await;

        let refused = SnapshotCleanupStore::request_delete(&backend, &id).await;
        assert!(
            matches!(refused, Err(SnapshotPortError::Retryable { .. })),
            "delete is refused by the maintenance fence: {refused:?}"
        );
        let after = SnapshotJobStore::load_catalog(&backend, &id)
            .await
            .expect("catalog reads");
        assert_eq!(after.lifecycle, before.lifecycle, "fence wrote nothing");
        assert!(
            zscore(&vol, &vol.keys.snap_cleanup_q, id.as_str())
                .await
                .is_none(),
            "no cleanup queue row was added"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_delete_refused_by_maintenance_fence_writes_nothing() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_delete_refused_by_maintenance_fence_writes_nothing",
        ) else {
            return;
        };
        run_live(server.url(), delete_fenced_scenario).await;
    }

    /// 64 queued deletions ahead of one free deletion: the mounted head must not stall
    /// the claim. Scores are pinned so the mounted candidates are scanned first.
    async fn cleanup_skips_do_not_stall_queue_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let mut blocked = Vec::new();
        let mut mounts = Vec::new();
        for i in 0..64 {
            let id = publish(&backend, &capture(&backend).await)
                .await
                .snapshot_id;
            let cache = format!("cache-{i}");
            let mount = SnapshotMountStore::acquire(
                &backend,
                &id,
                &format!("mount-{i}"),
                &cache,
                &cache_sha(cache.as_bytes()),
                Duration::from_secs(60),
            )
            .await
            .expect("ready snapshot mounts");
            mounts.push(mount);
            blocked.push(id);
        }
        let target = publish(&backend, &capture(&backend).await)
            .await
            .snapshot_id;
        for id in blocked.iter().chain(std::iter::once(&target)) {
            SnapshotCleanupStore::request_delete(&backend, id)
                .await
                .expect("delete enters deleting");
        }
        for id in &blocked {
            zset_add(&vol.pool, &vol.keys.snap_cleanup_q, 1, id.as_str()).await;
        }
        zset_add(&vol.pool, &vol.keys.snap_cleanup_q, 2, target.as_str()).await;

        let claim = SnapshotCleanupStore::claim_next(
            &backend,
            &worker("cleaner-a"),
            Duration::from_secs(60),
        )
        .await
        .expect("claim reads")
        .expect("the 65th candidate is claimable past the mounted head");
        assert_eq!(claim.catalog.snapshot_id, target);

        // Each skipped candidate moved past now, to at least one second ahead or the
        // blocker's expiry (60 s), so later claims do not rescan it at the head.
        let now_ms = 1_000_000_000_000.0;
        for id in &blocked {
            let score = zscore(&vol, &vol.keys.snap_cleanup_q, id.as_str())
                .await
                .expect("blocked candidate stays queued");
            assert!(score > now_ms, "blocked candidate was rescheduled: {score}");
        }
        drop(mounts);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_blocked_cleanup_head_does_not_stall_later_claims() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_blocked_cleanup_head_does_not_stall_later_claims",
        ) else {
            return;
        };
        run_live(server.url(), cleanup_skips_do_not_stall_queue_scenario).await;
    }

    async fn stale_epoch_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let id = publish(&backend, &capture(&backend).await)
            .await
            .snapshot_id;
        SnapshotCleanupStore::request_delete(&backend, &id)
            .await
            .expect("delete enters deleting");
        let claim = SnapshotCleanupStore::claim_next(
            &backend,
            &worker("cleaner-a"),
            Duration::from_secs(60),
        )
        .await
        .expect("claim reads")
        .expect("deleting snapshot is claimable");

        // A maintenance epoch advance: the epoch recorded at claim no longer matches.
        // This simulates the maintenance transition by writing the meta field directly.
        let mut bump = redis::cmd("HINCRBY");
        bump.arg(vol.keys.meta.as_str())
            .arg("publication_epoch")
            .arg(1);
        let _: i64 = query(vol.pool.as_ref(), &bump).await;

        let renew =
            SnapshotCleanupStore::renew_lease(&backend, &claim, Duration::from_secs(60)).await;
        assert!(
            matches!(renew, Err(SnapshotPortError::Retryable { .. })),
            "renew refuses a stale maintenance epoch"
        );
        let finalize = SnapshotCleanupStore::finalize_deleted(&backend, &claim).await;
        assert!(
            matches!(finalize, Err(SnapshotPortError::Retryable { .. })),
            "finalize refuses a stale maintenance epoch"
        );

        let entry = SnapshotJobStore::load_catalog(&backend, &id)
            .await
            .expect("catalog reads");
        assert_eq!(
            entry.lifecycle,
            SnapshotLifecycle::Deleting,
            "nothing was finalized"
        );
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_some(),
            "the cut is still pinned"
        );
        assert!(
            zscore(&vol, &vol.keys.snap_cleanup_lease_exp, id.as_str())
                .await
                .is_some(),
            "the cleanup lease is still indexed"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_stale_maintenance_epoch_finalizes_nothing() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_stale_maintenance_epoch_finalizes_nothing",
        ) else {
            return;
        };
        run_live(server.url(), stale_epoch_scenario).await;
    }

    async fn mount_requires_ready_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let created = capture(&backend).await;
        let sha = cache_sha(b"cache-a");

        let refused = SnapshotMountStore::acquire(
            &backend,
            &created.snapshot_id,
            "mount-a",
            "cache-a",
            &sha,
            Duration::from_secs(60),
        )
        .await;
        assert!(
            is_permanent(&refused, "snapshot_not_ready"),
            "a creating snapshot refuses a mount"
        );
        assert!(
            !SnapshotMountStore::has_active_lease(&backend, &created.snapshot_id, "cache-a", &sha)
                .await
                .expect("active check reads"),
            "a refused mount leaves no lease"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_mount_acquire_refuses_non_ready() {
        let Some(server) =
            DisposableRedisServer::start("snapshot_v2_redis_mount_acquire_refuses_non_ready")
        else {
            return;
        };
        run_live(server.url(), mount_requires_ready_scenario).await;
    }

    fn daily_policy(daily_at: (i8, i8, i8)) -> SnapshotDailyPolicy {
        SnapshotDailyPolicy::new(
            Time::new(daily_at.0, daily_at.1, daily_at.2, 0).expect("valid time"),
            "UTC",
            Duration::from_secs(86_400),
        )
        .expect("policy is valid")
    }

    async fn policy_admission_scenario(vol: Arc<LiveVolume>) {
        use studiofs_meta::redis_engine::snapshot_policy::{EvaluateRequest, evaluate_cmd};
        let (adapter, _, _) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let policy = daily_policy((9, 0, 0));
        backend.set_policy(&policy, None).await.unwrap();
        let context =
            SnapshotVolumeContext::new(VOLUME_ID, "t1043-volume", vol.uuid.clone()).unwrap();
        let owner = SnapshotPolicyEvaluatorId::new("evaluator-a").unwrap();
        let lease = backend
            .claim_evaluator_lease(&context, &owner, Duration::from_secs(60))
            .await
            .unwrap();
        let key = &vol.keys.snap_policy;
        let pool = vol.pool.as_ref();
        let slot = "2026-12-17T09:00:00Z".parse::<Timestamp>().unwrap();
        let due = slot.as_millisecond().to_string();
        let candidate =
            studiofs_meta::snapshot::SnapshotId::from_cut("t1043-volume", slot).unwrap();
        let request = EvaluateRequest {
            owner: &lease.owner,
            token: lease.fencing_token,
            generation: 1,
            slot_field: "1:2026-12-17:09:00:00",
            kind: "due",
            due_ms: &due,
            candidate: candidate.as_str(),
            retention_secs: 86400,
        };
        let command = evaluate_cmd(vol.keys.snapshot_policy_evaluate_keys(), &request);
        for (confirmed, cutoff, completed) in [
            ("", "", ""),
            ("2", "1", ""),
            ("1", &due, ""),
            ("1", "1", &due),
        ] {
            hset(
                pool,
                key,
                &[
                    ("activation_generation", confirmed),
                    ("activation_ms", cutoff),
                    ("latest_completed_ms", completed),
                ],
            )
            .await;
            let reply: Vec<String> = query(pool, &command).await;
            assert_eq!(reply, ["err", "SNAP_POLICY_STALE"]);
            assert_eq!(hash_len(pool, &vol.keys.snap_jobs).await, 0);
        }
        backend.cancel_policy(1).await.unwrap();
        assert!(!backend.policy_is_confirmed(1).await.unwrap());
        backend.set_policy(&policy, None).await.unwrap();
        assert!(backend.policy_is_confirmed(2).await.unwrap());
        assert!(!backend.policy_is_confirmed(1).await.unwrap());
        let reply: Vec<String> = query(pool, &command).await;
        assert_eq!(reply, ["err", "SNAP_POLICY_STALE"]);
        assert_eq!(hash_len(pool, &vol.keys.snap_jobs).await, 0);

        // Reproduce the precise clock boundary, including the next morning's
        // yesterday candidate and catch-up after an outage spanning 09:00.
        for cutoff in ["2026-12-17T09:00:00Z", "2026-12-17T12:00:00Z"] {
            let ms = cutoff
                .parse::<Timestamp>()
                .unwrap()
                .as_millisecond()
                .to_string();
            hset(pool, key, &[("activation_ms", &ms)]).await;
            for now in [cutoff, "2026-12-18T08:59:59Z"] {
                let result = backend
                    .evaluate_due_slot(&context, &lease, now.parse().unwrap())
                    .await
                    .unwrap();
                assert!(matches!(result, SnapshotPolicyEvaluation::NoPolicy { .. }));
            }
        }
        let before = "2026-12-17T08:59:59Z".parse::<Timestamp>().unwrap();
        hset(
            pool,
            key,
            &[("activation_ms", &before.as_millisecond().to_string())],
        )
        .await;
        assert!(matches!(
            backend
                .evaluate_due_slot(&context, &lease, before)
                .await
                .unwrap(),
            SnapshotPolicyEvaluation::NoPolicy { .. }
        ));
        let after = "2026-12-18T08:59:59Z".parse::<Timestamp>().unwrap();
        assert!(matches!(
            backend
                .evaluate_due_slot(&context, &lease, after)
                .await
                .unwrap(),
            SnapshotPolicyEvaluation::Created { .. }
        ));
        assert!(matches!(
            backend
                .evaluate_due_slot(&context, &lease, after)
                .await
                .unwrap(),
            SnapshotPolicyEvaluation::Followed { .. }
        ));
        assert_eq!(hash_len(pool, &vol.keys.snap_jobs).await, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_policy_admission_rechecks_activation_and_history() {
        let Some(server) = DisposableRedisServer::start("snapshot_v2_redis_policy_admission")
        else {
            return;
        };
        run_live(server.url(), policy_admission_scenario).await;
    }

    async fn policy_cas_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let policy = daily_policy((0, 0, 0));

        let first = SnapshotPolicyStore::set_policy(&backend, &policy, None)
            .await
            .expect("first generation sets");
        assert_eq!(first.generation, 1);
        let second = SnapshotPolicyStore::set_policy(&backend, &policy, Some(1))
            .await
            .expect("CAS on the current generation sets");
        assert_eq!(second.generation, 2);

        let stale = SnapshotPolicyStore::set_policy(&backend, &policy, Some(1)).await;
        assert!(
            is_permanent(&stale, "stale_policy_generation"),
            "a stale expected generation conflicts"
        );
        let loaded = SnapshotPolicyStore::load_policy(&backend)
            .await
            .expect("policy loads")
            .expect("policy is active");
        assert_eq!(loaded.generation, 2, "the conflict wrote nothing");

        let stale_cancel = SnapshotPolicyStore::cancel_policy(&backend, 1).await;
        assert!(
            is_permanent(&stale_cancel, "stale_policy_generation"),
            "a stale cancel conflicts"
        );
        SnapshotPolicyStore::cancel_policy(&backend, 2)
            .await
            .expect("cancel at the current generation");
        assert!(
            SnapshotPolicyStore::load_policy(&backend)
                .await
                .expect("policy loads")
                .is_none(),
            "a cancelled policy is no longer active"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_policy_generation_cas_conflicts() {
        let Some(server) =
            DisposableRedisServer::start("snapshot_v2_redis_policy_generation_cas_conflicts")
        else {
            return;
        };
        run_live(server.url(), policy_cas_scenario).await;
    }

    /// A snapshot source below the published checkpoint bounds pruning at its floor
    /// until its `snap:src_floor` member is gone. The member is removed only by the
    /// real delete path (request, claim, finalize), which this scenario drives.
    async fn snapshot_prune_floor_scenario(vol: Arc<LiveVolume>) {
        let (adapter, session, lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let created = blocking(|| {
            backend.create_snapshot_v2(
                SnapshotOrigin::Manual,
                SnapshotRetention::manual(None).expect("manual retention"),
            )
        })
        .expect("capture commits the cut");
        assert_eq!(created.cut.cut_version(), 10);

        // Supersede the source checkpoint (6) with a newer one (9) below the cut.
        publish_ckpt(
            &adapter,
            &session,
            &lease,
            9,
            &pattern_bytes(4096, 11),
            4,
            1,
        )
        .await
        .expect("newer checkpoint publishes");

        prune_until_idle(&adapter, 4, 16).await;
        assert_eq!(
            event_floor(&adapter).await,
            6,
            "pruning stops at the snapshot source floor"
        );
        let retained = adapter
            .read_event_page(&page_request(6, 10, 64, FULL_PAGE_BYTES), &ctx())
            .await
            .expect("events above the snapshot floor remain readable");
        let versions: Vec<i64> = retained.rows.iter().map(|row| row.batch_version).collect();
        assert_eq!(versions, (7..=10).collect::<Vec<i64>>());

        // Delete through the real path (request, claim, finalize). Finalize removes the
        // cut and the source-floor member, so pruning may advance past the source.
        let ready = publish(&backend, &created).await;
        SnapshotCleanupStore::request_delete(&backend, &ready.snapshot_id)
            .await
            .expect("delete enters deleting");
        let claim = SnapshotCleanupStore::claim_next(
            &backend,
            &worker("cleaner-a"),
            Duration::from_secs(60),
        )
        .await
        .expect("claim reads")
        .expect("unmounted deleting snapshot is claimable");
        SnapshotCleanupStore::finalize_deleted(&backend, &claim)
            .await
            .expect("finalize deletes");
        let id = created.snapshot_id.as_str();
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id).await.is_none(),
            "finalize removes the cut member"
        );
        assert!(
            zscore(&vol, &vol.keys.snap_src_floor, id).await.is_none(),
            "finalize removes the source-floor member"
        );
        prune_until_idle(&adapter, 4, 16).await;
        assert_eq!(
            event_floor(&adapter).await,
            9,
            "pruning advances to the checkpoint once the floor member is removed"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_source_floor_bounds_prune_until_member_removed() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_source_floor_bounds_prune_until_member_removed",
        ) else {
            return;
        };
        run_live(server.url(), snapshot_prune_floor_scenario).await;
    }

    /// The one catalog entry still in `Creating`; scenarios keep at most one queued job.
    async fn creating_entry(backend: &RedisSnapshotBackend) -> SnapshotCatalogEntry {
        SnapshotJobStore::list_catalog(backend)
            .await
            .expect("catalog lists")
            .into_iter()
            .find(|entry| entry.lifecycle == SnapshotLifecycle::Creating)
            .expect("one snapshot is creating")
    }

    async fn capture_refuses_wrong_typed_source_key_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let pool = vol.pool.as_ref();
        // A string where the source hash belongs: the preflight refuses before any write.
        let mut set = redis::cmd("SET");
        set.arg(&vol.keys.snap_src).arg("not-a-hash");
        let _: String = query(pool, &set).await;
        let catalog_before = hash_len(pool, &vol.keys.snap_cat).await;
        let captured = blocking(|| {
            backend.create_snapshot_v2(
                SnapshotOrigin::Manual,
                SnapshotRetention::manual(None).expect("manual retention"),
            )
        });
        assert!(
            captured.is_err(),
            "a wrong-typed snap:src refuses the capture"
        );
        assert_eq!(
            hash_len(pool, &vol.keys.snap_cat).await,
            catalog_before,
            "the refused capture writes no catalog row"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_capture_refuses_wrong_typed_source_key_without_writes() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_capture_refuses_wrong_typed_source_key_without_writes",
        ) else {
            return;
        };
        run_live(
            server.url(),
            capture_refuses_wrong_typed_source_key_scenario,
        )
        .await;
    }

    /// Only the generation that scheduled a slot may advance the policy's completed
    /// marker; a superseded generation and a manual snapshot leave it alone.
    async fn policy_marker_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let pool = vol.pool.as_ref();
        SnapshotPolicyStore::set_policy(&backend, &daily_policy((0, 0, 0)), None)
            .await
            .expect("generation 1 sets");
        let context = SnapshotVolumeContext::new(VOLUME_ID, "t1043-volume", vol.uuid.clone())
            .expect("volume context is valid");
        let owner = SnapshotPolicyEvaluatorId::new("evaluator-a").expect("evaluator id");
        let lease = SnapshotPolicyStore::claim_evaluator_lease(
            &backend,
            &context,
            &owner,
            Duration::from_secs(60),
        )
        .await
        .expect("evaluator claims the lease");
        let before = Timestamp::now();
        let inactive = SnapshotPolicyStore::evaluate_due_slot(&backend, &context, &lease, before)
            .await
            .unwrap();
        assert!(
            matches!(inactive, SnapshotPolicyEvaluation::NoPolicy { .. }),
            "confirmation must not backfill midnight"
        );
        let now = before.checked_add(Duration::from_secs(86400)).unwrap();
        let created = SnapshotPolicyStore::evaluate_due_slot(&backend, &context, &lease, now)
            .await
            .expect("generation 1 evaluation");
        assert!(matches!(created, SnapshotPolicyEvaluation::Created { .. }));
        let gen1 = creating_entry(&backend).await;

        // Generation 2 clears the marker; gen1's snapshot publishes afterwards.
        SnapshotPolicyStore::set_policy(&backend, &daily_policy((0, 0, 0)), Some(1))
            .await
            .expect("generation 2 sets");
        publish(&backend, &gen1).await;
        assert!(
            hget(pool, &vol.keys.snap_policy, "latest_completed_ms")
                .await
                .is_none(),
            "a superseded generation does not mark the current policy"
        );

        let manual = capture(&backend).await;
        publish(&backend, &manual).await;
        assert!(
            hget(pool, &vol.keys.snap_policy, "latest_completed_ms")
                .await
                .is_none(),
            "a manual snapshot never touches the marker"
        );

        // Positive control: the current generation's own slot advances the marker.
        let created = SnapshotPolicyStore::evaluate_due_slot(&backend, &context, &lease, now)
            .await
            .expect("generation 2 evaluation");
        assert!(matches!(created, SnapshotPolicyEvaluation::Created { .. }));
        let gen2 = creating_entry(&backend).await;
        publish(&backend, &gen2).await;
        assert!(
            hget(pool, &vol.keys.snap_policy, "latest_completed_ms")
                .await
                .is_some(),
            "the current generation advances the marker"
        );
        SnapshotPolicyStore::release_evaluator_lease(&backend, &lease)
            .await
            .expect("evaluator releases the lease");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_policy_marker_follows_only_the_current_generation() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_policy_marker_follows_only_the_current_generation",
        ) else {
            return;
        };
        run_live(server.url(), policy_marker_scenario).await;
    }

    async fn cleanup_finalize_refuses_foreign_proof_key_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let id = publish(&backend, &capture(&backend).await)
            .await
            .snapshot_id;
        SnapshotCleanupStore::request_delete(&backend, &id)
            .await
            .expect("delete enters deleting");
        let claim = SnapshotCleanupStore::claim_next(
            &backend,
            &worker("cleaner-a"),
            Duration::from_secs(60),
        )
        .await
        .expect("claim reads")
        .expect("deleting snapshot is claimable");

        // KEYS[16] names another snapshot's proof hash, which finalize would UNLINK.
        let mut owned = vol.keys.snapshot_cleanup_finalize_keys(id.as_str());
        owned[15] = vol.keys.snapshot_proofs_key("snap-foreign");
        let refs: Vec<&str> = owned.iter().map(String::as_str).collect();
        let caps: Vec<String> = studiofs_meta::compat::ClientCapabilities::current()
            .maintain
            .into_iter()
            .map(str::to_owned)
            .collect();
        let cmd = studiofs_meta::redis_engine::snapshot_leases::cleanup_finalize_cmd(
            &refs,
            id.as_str(),
            &claim.lease.owner,
            claim.lease.fencing_token,
            &caps,
        );
        // The guard must answer with an `{'err', code, ...}` reply; a transport or
        // protocol error would not prove the script ran.
        let reply = RedisCommandTransport::execute_fcall_waitaof(vol.pool.as_ref(), &cmd, &ctx())
            .await
            .expect("finalize reaches the Lua guard");
        assert!(
            matches!(&reply.0, Value::Array(items)
                if matches!(items.first(), Some(Value::BulkString(tag)) if tag == b"err")),
            "a foreign proof key refuses finalize with an err reply, got {:?}",
            reply.0
        );
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_some(),
            "the refused finalize keeps the cut"
        );

        SnapshotCleanupStore::finalize_deleted(&backend, &claim)
            .await
            .expect("the correct finalize deletes");
        assert!(
            zscore(&vol, &vol.keys.snap_cuts, id.as_str())
                .await
                .is_none(),
            "the correct finalize removes the cut"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_cleanup_finalize_refuses_foreign_proof_key() {
        let Some(server) = DisposableRedisServer::start(
            "snapshot_v2_redis_cleanup_finalize_refuses_foreign_proof_key",
        ) else {
            return;
        };
        run_live(
            server.url(),
            cleanup_finalize_refuses_foreign_proof_key_scenario,
        )
        .await;
    }

    async fn conflicting_slot(vol: Arc<LiveVolume>, gap: bool) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        let policy = SnapshotDailyPolicy::new(
            Time::new(2, 30, 0, 0).unwrap(),
            if gap {
                "America/New_York"
            } else {
                "America/Vancouver"
            },
            Duration::from_secs(86400),
        )
        .unwrap();
        backend.set_policy(&policy, None).await.unwrap();
        let context =
            SnapshotVolumeContext::new(VOLUME_ID, "t1043-volume", vol.uuid.clone()).unwrap();
        let owner = SnapshotPolicyEvaluatorId::new("evaluator-a").unwrap();
        let lease = backend
            .claim_evaluator_lease(&context, &owner, Duration::from_secs(60))
            .await
            .unwrap();
        let pool = vol.pool.as_ref();
        let cutoff = "2027-03-13T12:00:00Z".parse::<Timestamp>().unwrap();
        hset(
            pool,
            &vol.keys.snap_policy,
            &[("activation_ms", &cutoff.as_millisecond().to_string())],
        )
        .await;
        // Model the opposite decision made with different time zone rules.
        let prior = if gap {
            r#"{"kind":"due","snapshot_id":"vol.x"}"#
        } else {
            r#"{"kind":"skipped"}"#
        };
        hset(
            pool,
            &vol.keys.snap_policy_slots,
            &[("1:2027-03-14:02:30:00", prior)],
        )
        .await;
        let now = "2027-03-14T12:00:00Z".parse::<Timestamp>().unwrap();
        let result = backend
            .evaluate_due_slot(&context, &lease, now)
            .await
            .unwrap();
        if gap {
            assert_eq!(
                result,
                SnapshotPolicyEvaluation::Followed {
                    next_wake_at: "2027-03-15T06:30:00Z".parse().unwrap(),
                }
            );
        } else {
            assert_eq!(
                result,
                SnapshotPolicyEvaluation::SkippedDstGap {
                    next_wake_at: now.checked_add(Duration::from_secs(30)).unwrap(),
                }
            );
        }
        assert_eq!(hash_len(pool, &vol.keys.snap_jobs).await, 0);
        let tomorrow = now.checked_add(Duration::from_secs(86400)).unwrap();
        let result = backend
            .evaluate_due_slot(&context, &lease, tomorrow)
            .await
            .unwrap();
        assert!(matches!(result, SnapshotPolicyEvaluation::Created { .. }));
        assert_eq!(hash_len(pool, &vol.keys.snap_jobs).await, 1);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_conflicting_slot_due() {
        let Some(server) = DisposableRedisServer::start("snapshot_v2_redis_conflicting_slot_due")
        else {
            return;
        };
        run_live(server.url(), |vol| conflicting_slot(vol, false)).await;
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_conflicting_slot_gap() {
        let Some(server) = DisposableRedisServer::start("snapshot_v2_redis_conflicting_slot_gap")
        else {
            return;
        };
        run_live(server.url(), |vol| conflicting_slot(vol, true)).await;
    }

    async fn evaluate_idempotent_scenario(vol: Arc<LiveVolume>) {
        let (adapter, _session, _lease) = snapshot_source(&vol).await;
        let backend = snapshot_backend(&adapter);
        SnapshotPolicyStore::set_policy(&backend, &daily_policy((0, 0, 0)), None)
            .await
            .expect("policy sets");

        let context = SnapshotVolumeContext::new(VOLUME_ID, "t1043-volume", vol.uuid.clone())
            .expect("volume context is valid");
        let owner = SnapshotPolicyEvaluatorId::new("evaluator-a").expect("evaluator id");
        let lease = SnapshotPolicyStore::claim_evaluator_lease(
            &backend,
            &context,
            &owner,
            Duration::from_secs(60),
        )
        .await
        .expect("evaluator claims the lease");

        let before = Timestamp::now();
        let inactive = SnapshotPolicyStore::evaluate_due_slot(&backend, &context, &lease, before)
            .await
            .unwrap();
        assert!(
            matches!(inactive, SnapshotPolicyEvaluation::NoPolicy { .. }),
            "confirmation must not backfill midnight"
        );
        let now = before.checked_add(Duration::from_secs(86400)).unwrap();
        let created = SnapshotPolicyStore::evaluate_due_slot(&backend, &context, &lease, now)
            .await
            .expect("first evaluation");
        assert!(
            matches!(created, SnapshotPolicyEvaluation::Created { .. }),
            "the daily slot is due and captured"
        );
        let followed = SnapshotPolicyStore::evaluate_due_slot(&backend, &context, &lease, now)
            .await
            .expect("second evaluation");
        assert!(
            matches!(followed, SnapshotPolicyEvaluation::Followed { .. }),
            "the recorded slot is followed, not captured again"
        );
        assert_eq!(
            hash_len(vol.pool.as_ref(), &vol.keys.snap_policy_slots).await,
            1
        );
        assert_eq!(hash_len(vol.pool.as_ref(), &vol.keys.snap_cat).await, 1);

        SnapshotPolicyStore::release_evaluator_lease(&backend, &lease)
            .await
            .expect("evaluator releases the lease");
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    #[ignore = "requires Docker daemon for disposable Valkey 9.2.1"]
    async fn snapshot_v2_redis_evaluate_due_slot_is_idempotent() {
        let Some(server) =
            DisposableRedisServer::start("snapshot_v2_redis_evaluate_due_slot_is_idempotent")
        else {
            return;
        };
        run_live(server.url(), evaluate_idempotent_scenario).await;
    }
}
