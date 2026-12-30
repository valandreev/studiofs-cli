//! Metadata workload generator for Valkey 9.2.1 sizing runs.
//!
//! Drives real Redis-backed StudioFS metadata clients
//! (`open_meta_engine_with_options` with background workers, the same engine a
//! mount uses) against a Valkey server, so the server holds exactly the keys a
//! mounted volume writes: event stream and index, reachability, upload ledger,
//! trash authority, sessions, chunked serving checkpoints and snapshot cuts.
//! The orchestrator `tools/valkey-bench/valkey_bench.py` starts the server in a
//! memory-capped container, samples it, and calls these subcommands:
//!
//! - `init`: install the layout and library and create the volume.
//! - `populate`: run N concurrent clients through a create/write/rename/
//!   setattr/trash/delete mix, then measure Pub/Sub propagation to peers.
//! - `cold-join`: bootstrap a brand-new client and time checkpoint + replay.
//! - `snapshot`: register Snapshot v2 cuts (they pin retained events).
//! - `publish-latency`: time raw event-batch publication (used for the
//!   `appendfsync always` versus `everysec` comparison, which a mount would
//!   refuse at admission).
//!
//! The Redis URL comes from `STUDIOFS_BENCH_REDIS_URL` and is never printed.
//! S3 settings come from `STUDIOFS_BENCH_S3_*` (placeholders when unset); the
//! generator never contacts S3. Every subcommand prints one JSON report line.
//!
//! Run with:
//! `cargo run --release -p studiofs-meta --features redis --example valkey_metadata_bench -- <subcommand> [--flag value]...`
#![forbid(unsafe_code)]

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use serde::{Deserialize, Serialize};
use serde_json::json;
use studiofs_meta::events::{MetaEvent, encode_event};
use studiofs_meta::redb_engine::RedbMetaEngine;
use studiofs_meta::redis_engine::RedisEventLogAdapter;
use studiofs_meta::redis_engine::bootstrap::{
    initialize_volume, install_layout_and_library, register_session,
};
use studiofs_meta::redis_engine::keyspace::{GlobalKeys, RedisKeyPrefix, VolumeKeys};
use studiofs_meta::redis_engine::snapshots::backend::RedisSnapshotBackend;
use studiofs_meta::redis_transport::{RedisEndpoint, RedisPool, RedisPoolConfig};
use studiofs_meta::schema::{
    ChunkId, DEFAULT_BLOCK_SIZE, DEFAULT_CHUNK_SIZE, DirEntryValue, FileType, FormatInfo,
    FormatInfoDataStore, MetadataBackend, MetadataConfig, PayloadRef, PayloadRefState, RedisConfig,
    SliceId, SliceOrder, SliceRange, SliceRecord,
};
use studiofs_meta::shared_metadata::lifecycle::crypto::validate_volume_crypto_provisioning;
use studiofs_meta::shared_metadata::lifecycle::snapshot_policy::RemoteSnapshotBackend;
use studiofs_meta::shared_metadata::lifecycle::volume_settings::VolumeSettingsChange;
use studiofs_meta::shared_metadata::ports::{SharedAllocatorPort, SharedEventLogPort};
use studiofs_meta::shared_metadata::types::{
    EncodedEvent, EncodedEventBatch, PublicationFence, PublishEventBatchRequest, RemoteCallContext,
    ReplayPageRequest, SessionRegistrationRequest,
};
use studiofs_meta::snapshot::{SnapshotOrigin, SnapshotRetention};
use studiofs_meta::snapshot_ports::UploadedFragmentLedgerEntry;
use studiofs_meta::trash::VolumeSettings;
use studiofs_meta::types::{InodeAttr, ROOT_INO};
use studiofs_meta::version::{SHARED_VOLUME_FORMAT, SHARED_WRITE_REQUIREMENT};
use studiofs_meta::{MetaEngine, MetaError, MetaOpenOptions, open_meta_engine_with_options};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

type BenchResult<T> = Result<T, String>;

/// Deterministic SplitMix64 stream, so a seed reproduces the same workload.
struct Prng(u64);

impl Prng {
    fn new(seed: u64) -> Self {
        Self(seed)
    }

    fn next_u64(&mut self) -> u64 {
        self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
        z ^ (z >> 31)
    }

    /// Uniform in `lo..=hi`.
    fn range(&mut self, lo: u64, hi: u64) -> u64 {
        lo + self.next_u64() % (hi - lo + 1)
    }

    fn index(&mut self, len: usize) -> usize {
        self.range(0, len as u64 - 1) as usize
    }

    fn fill(&mut self, out: &mut [u8]) {
        for chunk in out.chunks_mut(8) {
            let bytes = self.next_u64().to_le_bytes();
            chunk.copy_from_slice(&bytes[..chunk.len()]);
        }
    }
}

const VOLUME_ID: i64 = 1;
const URL_ENV: &str = "STUDIOFS_BENCH_REDIS_URL";
const RETAINED_STORE_NAME: &[u8] = b".studiofs-retained";
const BLOCK_BYTES: u32 = DEFAULT_BLOCK_SIZE;
const BLOCKS_PER_CHUNK: u32 = DEFAULT_CHUNK_SIZE / DEFAULT_BLOCK_SIZE;

fn main() {
    let mut args = std::env::args().skip(1);
    let Some(command) = args.next() else {
        eprintln!(
            "usage: valkey_metadata_bench <init|populate|cold-join|snapshot|publish-latency> [--flag value]..."
        );
        std::process::exit(2);
    };
    let flags = match Flags::parse(args) {
        Ok(flags) => flags,
        Err(error) => {
            eprintln!("{error}");
            std::process::exit(2);
        }
    };
    let outcome = match command.as_str() {
        "init" => init(&flags),
        "populate" => populate(&flags),
        "cold-join" => cold_join(&flags),
        "snapshot" => snapshot(&flags),
        "publish-latency" => publish_latency(&flags),
        other => Err(format!("unknown subcommand {other}")),
    };
    match outcome {
        Ok(report) => println!("{report}"),
        Err(error) => {
            println!("{}", json!({ "command": command, "error": error }));
            std::process::exit(1);
        }
    }
}

// ---------------------------------------------------------------------------
// Flags, state and shared helpers
// ---------------------------------------------------------------------------

struct Flags(BTreeMap<String, String>);

impl Flags {
    fn parse(mut args: impl Iterator<Item = String>) -> BenchResult<Self> {
        let mut map = BTreeMap::new();
        while let Some(flag) = args.next() {
            let name = flag
                .strip_prefix("--")
                .ok_or_else(|| format!("expected --flag, got {flag}"))?;
            let value = args
                .next()
                .ok_or_else(|| format!("missing value for --{name}"))?;
            map.insert(name.to_owned(), value);
        }
        Ok(Self(map))
    }

    fn str(&self, name: &str) -> BenchResult<&str> {
        self.0
            .get(name)
            .map(String::as_str)
            .ok_or_else(|| format!("missing --{name}"))
    }

    fn num<T: std::str::FromStr>(&self, name: &str, default: T) -> BenchResult<T> {
        match self.0.get(name) {
            None => Ok(default),
            Some(raw) => raw
                .parse()
                .map_err(|_| format!("--{name} must be a number, got {raw}")),
        }
    }

    fn state_dir(&self) -> BenchResult<PathBuf> {
        Ok(PathBuf::from(self.str("state-dir")?))
    }
}

/// Non-secret volume identity shared by every subcommand of one run.
#[derive(Serialize, Deserialize)]
struct VolumeState {
    name: String,
    uuid: String,
    key_prefix: String,
}

impl VolumeState {
    fn path(dir: &Path) -> PathBuf {
        dir.join("volume.json")
    }

    fn load(dir: &Path) -> BenchResult<Self> {
        let raw = std::fs::read(Self::path(dir)).map_err(|e| format!("read volume.json: {e}"))?;
        serde_json::from_slice(&raw).map_err(|e| format!("parse volume.json: {e}"))
    }

    fn format(&self) -> BenchResult<FormatInfo> {
        let env =
            |name: &str, default: &str| std::env::var(name).unwrap_or_else(|_| default.to_owned());
        let mut format = FormatInfo::new(
            self.name.clone(),
            self.uuid.clone(),
            FormatInfoDataStore {
                endpoint: env("STUDIOFS_BENCH_S3_ENDPOINT", "http://127.0.0.1:9000"),
                bucket: env("STUDIOFS_BENCH_S3_BUCKET", "studiofs-sfs1051"),
                access_key: env("STUDIOFS_BENCH_S3_ACCESS_KEY", "sfs1051-access"),
                secret_key: env("STUDIOFS_BENCH_S3_SECRET_KEY", "sfs1051-secret"),
                region: env("STUDIOFS_BENCH_S3_REGION", "us-east-1"),
            },
            4,
        )
        .map_err(|e| format!("format info: {e}"))?;
        format.metadata = MetadataConfig {
            backend: MetadataBackend::RedisCompatible,
            postgres: None,
            redis: Some(RedisConfig {
                url: redis_url()?,
                volume_id: VOLUME_ID,
                key_prefix: self.key_prefix.clone(),
            }),
            remote: None,
        };
        Ok(format)
    }
}

fn redis_url() -> BenchResult<String> {
    std::env::var(URL_ENV).map_err(|_| format!("{URL_ENV} must be set"))
}

fn ctx() -> RemoteCallContext {
    RemoteCallContext::with_timeout(Duration::from_secs(120), CancellationToken::new())
}

fn runtime() -> BenchResult<tokio::runtime::Runtime> {
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .map_err(|e| format!("tokio runtime: {e}"))
}

async fn connect(prefix: &RedisKeyPrefix) -> BenchResult<RedisPool> {
    let endpoint = RedisEndpoint::parse(&redis_url()?).map_err(|e| format!("redis url: {e}"))?;
    let config = RedisPoolConfig {
        durability_anchor_key: format!("{}:durability-anchor", prefix.as_str()),
        ..RedisPoolConfig::default()
    };
    RedisPool::connect(endpoint, config, &CancellationToken::new())
        .await
        .map_err(|e| format!("redis connect: {e}"))
}

fn now_ms() -> u128 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map(|d| d.as_millis())
        .unwrap_or_default()
}

/// Latency summary with the field names of `benchmark_engine::OpReport`.
#[derive(Default)]
struct Latencies(Vec<f64>);

impl Latencies {
    fn push(&mut self, started: Instant) {
        self.0.push(started.elapsed().as_secs_f64() * 1000.0);
    }

    fn report(&self, elapsed: Duration, bytes: u64) -> serde_json::Value {
        let mut sorted = self.0.clone();
        sorted.sort_by(f64::total_cmp);
        let pick = |q: f64| -> f64 {
            if sorted.is_empty() {
                return 0.0;
            }
            let rank = ((sorted.len() as f64) * q).ceil() as usize;
            sorted[rank.clamp(1, sorted.len()) - 1]
        };
        let elapsed_ms = elapsed.as_secs_f64() * 1000.0;
        let avg = if sorted.is_empty() {
            0.0
        } else {
            sorted.iter().sum::<f64>() / sorted.len() as f64
        };
        json!({
            "operations": sorted.len(),
            "bytes": bytes,
            "elapsed_ms": elapsed_ms,
            "avg_latency_ms": avg,
            "p50_ms": pick(0.50),
            "p95_ms": pick(0.95),
            "p99_ms": pick(0.99),
            "max_ms": sorted.last().copied().unwrap_or(0.0),
            "throughput_ops_per_sec": if elapsed_ms > 0.0 { sorted.len() as f64 * 1000.0 / elapsed_ms } else { 0.0 },
        })
    }
}

// ---------------------------------------------------------------------------
// init
// ---------------------------------------------------------------------------

fn init(flags: &Flags) -> BenchResult<serde_json::Value> {
    let dir = flags.state_dir()?;
    std::fs::create_dir_all(&dir).map_err(|e| format!("state dir: {e}"))?;
    let state = VolumeState {
        name: format!("sfs1051-{}", &Uuid::new_v4().simple().to_string()[..8]),
        uuid: Uuid::new_v4().to_string(),
        key_prefix: flags.str("prefix").unwrap_or("sfs1051").to_owned(),
    };
    let format = state.format()?;
    let prefix = RedisKeyPrefix::new(&state.key_prefix).map_err(|e| format!("prefix: {e}"))?;
    let settings = VolumeSettings::default();
    let started = Instant::now();
    runtime()?.block_on(async {
        let pool = connect(&prefix).await?;
        let globals = GlobalKeys::new(&prefix);
        install_layout_and_library(&pool, &globals, &ctx())
            .await
            .map_err(|e| format!("install layout: {e}"))?;
        let identity = validate_volume_crypto_provisioning(format.block_size, &format.encryption)
            .map_err(|e| format!("crypto provisioning: {e}"))?;
        initialize_volume(
            &pool,
            &prefix,
            VOLUME_ID,
            &format,
            &settings,
            &identity,
            &ctx(),
        )
        .await
        .map_err(|e| format!("initialize volume: {e}"))?;
        // Turn trash on the way `studiofs trash days` does: a shared settings
        // update that every client replays, so deletes create trash authority.
        let mut admin = studiofs_meta::open_shared_volume_admin_backend(&format)
            .await
            .map_err(|e| format!("admin backend: {e}"))?;
        let updated = admin
            .update_volume_settings(
                VOLUME_ID,
                None,
                VolumeSettingsChange::TrashDays(7),
                &format!("sfs1051-init-{}", Uuid::new_v4()),
                now_ms() as i64,
            )
            .await;
        admin.close().await;
        updated
            .map_err(|e| format!("trash days: {e}"))?
            .ok_or("trash days update returned no result")?;
        BenchResult::Ok(())
    })?;
    let raw = serde_json::to_vec_pretty(&state).map_err(|e| format!("encode state: {e}"))?;
    std::fs::write(VolumeState::path(&dir), raw).map_err(|e| format!("write state: {e}"))?;
    Ok(json!({
        "command": "init",
        "volume": state.name,
        "key_prefix": state.key_prefix,
        "elapsed_ms": started.elapsed().as_secs_f64() * 1000.0,
    }))
}

// ---------------------------------------------------------------------------
// Client engines
// ---------------------------------------------------------------------------

/// Opens (seeding on first use) the persistent local client `name`.
fn open_client(
    dir: &Path,
    state: &VolumeState,
    name: &str,
    fresh_client: bool,
) -> BenchResult<Arc<dyn MetaEngine>> {
    let client_dir = dir.join("clients").join(name);
    std::fs::create_dir_all(&client_dir).map_err(|e| format!("client dir: {e}"))?;
    let db = client_dir.join("meta.redb");
    if !db.exists() {
        let format = state.format()?;
        let redb = RedbMetaEngine::open(&db).map_err(|e| format!("open redb: {e}"))?;
        use studiofs_meta::engine::{MetaFormat, MetaInodes};
        redb.set_format_info(&format)
            .map_err(|e| format!("seed format: {e}"))?;
        redb.set_attr(&InodeAttr::new_dir(ROOT_INO, ROOT_INO, 0, 0, 0o755))
            .map_err(|e| format!("seed root: {e}"))?;
    }
    let options = MetaOpenOptions {
        background_poll: true,
        fresh_client,
        ..MetaOpenOptions::default()
    };
    open_meta_engine_with_options(&db, options).map_err(|e| format!("open client {name}: {e}"))
}

/// One live file the client may later rename, touch or delete.
#[derive(Clone)]
struct LiveFile {
    parent: u64,
    name: Vec<u8>,
    ino: u64,
}

#[derive(Default)]
struct ClientStats {
    creates: u64,
    objects: u64,
    logical_bytes: u64,
    setattrs: u64,
    renames: u64,
    trashed: u64,
    deleted: u64,
    flushes: Latencies,
    rebootstraps: u64,
    first_error: Option<String>,
    refused_oom: bool,
}

/// Size mix in 4 MiB blocks: mostly small files, some medium, a few large.
fn blocks_for(rng: &mut Prng) -> u32 {
    match rng.range(0, 99) {
        0..70 => 1,
        70..95 => rng.range(2, 8) as u32,
        _ => rng.range(16, 64) as u32,
    }
}

fn object_key(volume: &str, object_id: u64) -> String {
    format!(
        "{volume}/objects/{:04x}/{object_id:016x}/0",
        object_id & 0xffff
    )
}

/// Creates one regular file the way the VFS publishes an uploaded write:
/// local overlay slices, upload-ledger rows, uploaded marks, base promotion.
fn create_file(
    engine: &dyn MetaEngine,
    volume: &str,
    parent: u64,
    name: &[u8],
    blocks: u32,
    rng: &mut Prng,
) -> BenchResult<(u64, u64)> {
    let mut attr = engine
        .create_file(parent, name, 1000, 1000, 0o644)
        .map_err(|e| format!("create_file: {e}"))?;
    let objects = engine
        .next_object_ids(blocks)
        .map_err(|e| format!("next_object_ids: {e}"))?;
    let tail = rng.range(4096, u64::from(BLOCK_BYTES)) as u32;
    let mut chunks: BTreeMap<u64, Vec<SliceRecord>> = BTreeMap::new();
    let mut size = 0_u64;
    let mut ledger = Vec::with_capacity(objects.len());
    for (index, &object_id) in objects.iter().enumerate() {
        let index = index as u32;
        let len = if index + 1 == blocks {
            tail
        } else {
            BLOCK_BYTES
        };
        let chunk = u64::from(index / BLOCKS_PER_CHUNK);
        let start = (index % BLOCKS_PER_CHUNK) * BLOCK_BYTES;
        chunks.entry(chunk).or_default().push(SliceRecord {
            slice_id: SliceId::default(),
            order: SliceOrder::default(),
            range: SliceRange::new(start, start + len).ok_or("slice range")?,
            payload: Some(if len == BLOCK_BYTES {
                PayloadRef::new_full(object_id, len)
            } else {
                PayloadRef::new_partial(object_id, len)
            }),
            payload_state: PayloadRefState::LocalOnly,
        });
        size += u64::from(len);
        let mut sha = [0_u8; 32];
        rng.fill(&mut sha);
        ledger.push(UploadedFragmentLedgerEntry {
            volume_id: VOLUME_ID,
            object_id,
            fragment_index: 0,
            object_key: object_key(volume, object_id),
            expected_byte_length: u64::from(len) + 64,
            expected_sha256: sha,
        });
    }
    attr.size = size;
    attr.content_epoch += 1;
    let epoch = attr.content_epoch;
    let chunk_slices: Vec<(ChunkId, Vec<SliceRecord>)> = chunks
        .into_iter()
        .map(|(chunk, slices)| (ChunkId(chunk), slices))
        .collect();
    engine
        .flush_regular_file_overlay_slices_with_attr(attr.ino, &chunk_slices, Some(&attr))
        .map_err(|e| format!("flush overlay: {e}"))?;
    engine
        .begin_fragment_uploads(&ledger)
        .map_err(|e| format!("begin uploads: {e}"))?;
    engine
        .confirm_fragment_uploads(&ledger)
        .map_err(|e| format!("confirm uploads: {e}"))?;
    let marked = engine
        .mark_regular_file_overlay_objects_uploaded_if_match(attr.ino, epoch, &objects)
        .map_err(|e| format!("mark uploaded: {e}"))?;
    if marked.len() != objects.len() {
        return Err(format!(
            "marked {} of {} objects uploaded",
            marked.len(),
            objects.len()
        ));
    }
    if !engine
        .publish_regular_file_overlay_to_base_if_matches(attr.ino, epoch)
        .map_err(|e| format!("publish base: {e}"))?
    {
        return Err("base promotion refused".to_owned());
    }
    Ok((attr.ino, size))
}

struct WorkloadMix {
    files: u64,
    dirs: u64,
    flush_every: u64,
    setattr_pct: u32,
    rename_pct: u32,
    trash_pct: u32,
    delete_pct: u32,
}

#[expect(clippy::too_many_arguments, reason = "benchmark driver plumbing")]
fn run_client(
    engine: &dyn MetaEngine,
    volume: &str,
    client: usize,
    run_tag: &str,
    mix: &WorkloadMix,
    store: u64,
    seed: u64,
    stop: &AtomicBool,
) -> ClientStats {
    let mut stats = ClientStats::default();
    if let Err(error) = run_client_inner(
        engine, volume, client, run_tag, mix, store, seed, stop, &mut stats,
    ) {
        stats.refused_oom = error.contains("OOM") || error.contains("maxmemory");
        stats.first_error = Some(error);
    }
    stats
}

#[expect(clippy::too_many_arguments, reason = "benchmark driver plumbing")]
fn run_client_inner(
    engine: &dyn MetaEngine,
    volume: &str,
    client: usize,
    run_tag: &str,
    mix: &WorkloadMix,
    store: u64,
    seed: u64,
    stop: &AtomicBool,
    stats: &mut ClientStats,
) -> BenchResult<()> {
    let mut rng = Prng::new(seed ^ (client as u64).wrapping_mul(0x9E37_79B9));
    let top_name = format!("c{client}-{run_tag}");
    let top = engine
        .create_dir(ROOT_INO, top_name.as_bytes(), 1000, 1000, 0o755)
        .map_err(|e| format!("create top dir: {e}"))?
        .ino;
    let mut dirs = vec![top];
    for d in 0..mix.dirs {
        let parent = dirs[rng.index(dirs.len())];
        let dir = engine
            .create_dir(parent, format!("d{d:05}").as_bytes(), 1000, 1000, 0o755)
            .map_err(|e| format!("create dir: {e}"))?;
        dirs.push(dir.ino);
    }
    let mut live: Vec<LiveFile> = Vec::new();
    let mut ops = 0_u64;
    let mut serial = 0_u64;
    while stats.creates < mix.files && !stop.load(Ordering::Relaxed) {
        let roll = rng.range(0, 99) as u32;
        let a = mix.setattr_pct;
        let b = a + mix.rename_pct;
        let c = b + mix.trash_pct;
        let d = c + mix.delete_pct;
        if live.is_empty() || roll >= d {
            let parent = dirs[rng.index(dirs.len())];
            let name = format!("f{serial:08}.bin").into_bytes();
            serial += 1;
            let blocks = blocks_for(&mut rng);
            let (ino, size) = create_file(engine, volume, parent, &name, blocks, &mut rng)?;
            stats.creates += 1;
            stats.objects += u64::from(blocks);
            stats.logical_bytes += size;
            live.push(LiveFile { parent, name, ino });
        } else {
            let pick = rng.index(live.len());
            if roll < a {
                let file = &live[pick];
                let mut attr = engine.get_attr(file.ino).map_err(|e| {
                    // Evidence for a lost local file: name lookup and sync state.
                    let by_name = engine.lookup(file.parent, &file.name).map(|v| v.ino);
                    let parent = engine.get_attr(file.parent).map(|a| a.ino);
                    let d = engine.pg_sync_diagnostics();
                    format!(
                        "get_attr: {e}; op {ops}; lookup(parent {}, {}) = {by_name:?}; parent attr = {parent:?}; \
                         lifecycle {:?}, local {:?}, head {:?}, rebootstrap_required {}, last_sync_error {:?}, \
                         checkpoint {:?}/{:?}",
                        file.parent,
                        String::from_utf8_lossy(&file.name),
                        d.lifecycle,
                        d.local_applied_version,
                        d.remote_head_version,
                        d.rebootstrap_required,
                        d.last_sync_error,
                        d.checkpoint.checkpoint_version,
                        d.checkpoint.head_version,
                    )
                })?;
                attr.mode = (attr.mode & !0o777) | if rng.range(0, 1) == 0 { 0o640 } else { 0o644 };
                attr.mtime = InodeAttr::now_nanos();
                engine
                    .set_attr(&attr)
                    .map_err(|e| format!("set_attr: {e}"))?;
                stats.setattrs += 1;
            } else if roll < b {
                let file = live[pick].clone();
                let new_parent = dirs[rng.index(dirs.len())];
                let new_name = format!("r{serial:08}.bin").into_bytes();
                serial += 1;
                engine
                    .rename(file.parent, &file.name, new_parent, &new_name)
                    .map_err(|e| format!("rename: {e}"))?;
                live[pick] = LiveFile {
                    parent: new_parent,
                    name: new_name,
                    ino: file.ino,
                };
                stats.renames += 1;
            } else if roll < c {
                let file = live.swap_remove(pick);
                let retained = engine.retained_store().ok_or("no retained store")?;
                let receipt = engine
                    .next_inode()
                    .map_err(|e| format!("next_inode: {e}"))?;
                retained
                    .retain_namespace_entry(file.parent, &file.name, store, receipt)
                    .map_err(|e| format!("retain: {e}"))?;
                stats.trashed += 1;
            } else {
                let file = live.swap_remove(pick);
                engine
                    .unlink(file.parent, &file.name)
                    .map_err(|e| format!("unlink: {e}"))?;
                // The VFS removes the graph after the last link.
                engine
                    .remove_regular_file_graph(file.ino, None)
                    .map_err(|e| format!("remove_regular_file_graph: {e}"))?;
                stats.deleted += 1;
            }
        }
        ops += 1;
        if ops.is_multiple_of(mix.flush_every) {
            let started = Instant::now();
            stats.rebootstraps += flush(engine)?;
            stats.flushes.push(started);
        }
    }
    let started = Instant::now();
    stats.rebootstraps += flush(engine)?;
    stats.flushes.push(started);
    Ok(())
}

/// Flushes like a mount's background loop: a cursor that fell below the prune
/// floor (or a replay gap) is recovered by `sync_metadata`'s checkpoint
/// rebootstrap, then the flush is retried once. Returns the recoveries used.
fn flush(engine: &dyn MetaEngine) -> BenchResult<u64> {
    match engine.flush_metadata() {
        Ok(()) => Ok(0),
        Err(MetaError::RebootstrapRequired { .. } | MetaError::ReplayGap { .. }) => {
            engine
                .sync_metadata()
                .map_err(|e| format!("rebootstrap sync: {e}"))?;
            engine
                .flush_metadata()
                .map_err(|e| format!("flush after rebootstrap: {e}"))?;
            Ok(1)
        }
        Err(error) => Err(format!("flush_metadata: {error}")),
    }
}

// ---------------------------------------------------------------------------
// populate
// ---------------------------------------------------------------------------

fn ensure_retained_store(engine: &dyn MetaEngine) -> BenchResult<u64> {
    let ino = match engine.lookup(ROOT_INO, RETAINED_STORE_NAME) {
        Ok(entry) => entry.ino,
        Err(MetaError::EntryNotFound { .. }) => {
            engine
                .create_dir(ROOT_INO, RETAINED_STORE_NAME, 0, 0, 0o700)
                .map_err(|e| format!("create retained store: {e}"))?
                .ino
        }
        Err(error) => return Err(format!("lookup retained store: {error}")),
    };
    flush(engine)?;
    Ok(ino)
}

fn populate(flags: &Flags) -> BenchResult<serde_json::Value> {
    let dir = flags.state_dir()?;
    let clients: usize = flags.num("clients", 3)?;
    if clients == 0 {
        return Err("--clients must be at least 1".to_owned());
    }
    let tag = flags.str("tag").unwrap_or("p").to_owned();
    let mix = WorkloadMix {
        files: flags.num("files", 1000)?,
        dirs: flags.num("dirs", 20)?,
        flush_every: flags.num("flush-every", 200)?.max(1),
        setattr_pct: flags.num("setattr-pct", 10)?,
        rename_pct: flags.num("rename-pct", 6)?,
        trash_pct: flags.num("trash-pct", 4)?,
        delete_pct: flags.num("delete-pct", 6)?,
    };
    // Every iteration must keep a create probability, or `files` is never reached.
    let non_create: u64 = [
        mix.setattr_pct,
        mix.rename_pct,
        mix.trash_pct,
        mix.delete_pct,
    ]
    .iter()
    .map(|&pct| u64::from(pct))
    .sum();
    if non_create >= 100 {
        return Err("setattr/rename/trash/delete percentages must sum to less than 100".to_owned());
    }
    let state = VolumeState::load(&dir)?;
    let seed: u64 = flags.num("seed", 1051)?;
    let open_started = Instant::now();
    let engines = (0..clients)
        .map(|c| open_client(&dir, &state, &format!("writer-{c}"), c > 0))
        .collect::<BenchResult<Vec<_>>>()?;
    let open_ms = open_started.elapsed().as_secs_f64() * 1000.0;
    // Peers start from the current head before the timed phase.
    for engine in &engines {
        engine
            .sync_metadata()
            .map_err(|e| format!("initial sync: {e}"))?;
    }
    // One client owns the shared retained store, so concurrent writers never
    // create divergent copies of it; peers pick it up by syncing.
    let store = ensure_retained_store(engines[0].as_ref())?;
    for engine in &engines[1..] {
        engine
            .sync_metadata()
            .map_err(|e| format!("retained store sync: {e}"))?;
    }
    let stop = Arc::new(AtomicBool::new(false));
    let started = Instant::now();
    let stats: Vec<ClientStats> = std::thread::scope(|scope| {
        let handles: Vec<_> = engines
            .iter()
            .enumerate()
            .map(|(client, engine)| {
                let (stop, mix, tag, volume) = (&stop, &mix, &tag, &state.name);
                scope.spawn(move || {
                    let stats =
                        run_client(engine.as_ref(), volume, client, tag, mix, store, seed, stop);
                    if stats.first_error.is_some() {
                        stop.store(true, Ordering::Relaxed);
                    }
                    stats
                })
            })
            .collect();
        handles
            .into_iter()
            .map(|h| h.join().unwrap_or_default())
            .collect()
    });
    let elapsed = started.elapsed();
    let propagation = if stats.iter().all(|s| s.first_error.is_none()) {
        Some(measure_propagation(&engines, &tag)?)
    } else {
        None
    };
    let close_started = Instant::now();
    for engine in &engines {
        let _ = engine.prepare_for_close();
    }
    let close_ms = close_started.elapsed().as_secs_f64() * 1000.0;
    let per_client: Vec<_> = stats
        .iter()
        .enumerate()
        .map(|(client, s)| {
            json!({
                "client": client,
                "creates": s.creates,
                "objects": s.objects,
                "logical_bytes": s.logical_bytes,
                "setattrs": s.setattrs,
                "renames": s.renames,
                "trashed": s.trashed,
                "deleted": s.deleted,
                "flush": s.flushes.report(elapsed, 0),
                "rebootstraps": s.rebootstraps,
                "error": s.first_error,
                "refused_oom": s.refused_oom,
            })
        })
        .collect();
    let mut all = Latencies::default();
    for s in &stats {
        all.0.extend_from_slice(&s.flushes.0);
    }
    Ok(json!({
        "command": "populate",
        "tag": tag,
        "clients": clients,
        "files_per_client_target": mix.files,
        "open_ms": open_ms,
        "elapsed_ms": elapsed.as_secs_f64() * 1000.0,
        "close_ms": close_ms,
        "creates": stats.iter().map(|s| s.creates).sum::<u64>(),
        "objects": stats.iter().map(|s| s.objects).sum::<u64>(),
        "logical_bytes": stats.iter().map(|s| s.logical_bytes).sum::<u64>(),
        "trashed": stats.iter().map(|s| s.trashed).sum::<u64>(),
        "deleted": stats.iter().map(|s| s.deleted).sum::<u64>(),
        "flush": all.report(elapsed, 0),
        "rebootstraps": stats.iter().map(|s| s.rebootstraps).sum::<u64>(),
        "refused_oom": stats.iter().any(|s| s.refused_oom),
        "errors": stats.iter().filter_map(|s| s.first_error.clone()).collect::<Vec<_>>(),
        "pubsub_propagation": propagation,
        "per_client": per_client,
    }))
}

/// Times how long a published directory takes to appear on each peer without
/// an explicit sync: only the Pub/Sub hint and background replication move it.
fn measure_propagation(
    engines: &[Arc<dyn MetaEngine>],
    tag: &str,
) -> BenchResult<serde_json::Value> {
    let Some((writer, peers)) = engines.split_first() else {
        return Ok(json!(null));
    };
    let mut samples = Vec::new();
    for round in 0..5 {
        let name = format!("probe-{tag}-{round}-{}", now_ms());
        writer
            .create_dir(ROOT_INO, name.as_bytes(), 1000, 1000, 0o755)
            .map_err(|e| format!("probe dir: {e}"))?;
        // Peers usually see the hint before flush returns, so time from flush start.
        let published = Instant::now();
        flush(writer.as_ref()).map_err(|e| format!("probe {e}"))?;
        let flush_ms = published.elapsed().as_secs_f64() * 1000.0;
        let mut peer_ms = Vec::new();
        for peer in peers {
            let deadline = published + Duration::from_secs(30);
            loop {
                if peer.lookup(ROOT_INO, name.as_bytes()).is_ok() {
                    peer_ms.push(json!(published.elapsed().as_secs_f64() * 1000.0));
                    break;
                }
                if Instant::now() >= deadline {
                    peer_ms.push(json!(null));
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
        }
        samples.push(json!({ "round": round, "flush_ms": flush_ms, "peer_visible_ms": peer_ms }));
    }
    Ok(json!(samples))
}

// ---------------------------------------------------------------------------
// cold-join
// ---------------------------------------------------------------------------

fn cold_join(flags: &Flags) -> BenchResult<serde_json::Value> {
    let dir = flags.state_dir()?;
    let state = VolumeState::load(&dir)?;
    let name = format!("cold-{}", &Uuid::new_v4().simple().to_string()[..8]);
    let started = Instant::now();
    let engine = open_client(&dir, &state, &name, true)?;
    let open_ms = started.elapsed().as_secs_f64() * 1000.0;
    let sync_started = Instant::now();
    engine
        .sync_metadata()
        .map_err(|e| format!("cold sync: {e}"))?;
    let sync_ms = sync_started.elapsed().as_secs_f64() * 1000.0;
    let root_entries = engine
        .readdir(ROOT_INO)
        .map_err(|e| format!("readdir: {e}"))?
        .len();
    let freshness = engine.metadata_checkpoint_freshness_diagnostics();
    let _ = engine.prepare_for_close();
    drop(engine);
    let local_db_bytes = std::fs::metadata(dir.join("clients").join(&name).join("meta.redb"))
        .map(|m| m.len())
        .unwrap_or_default();
    // A cold client is single-use; keep the disk free for later phases.
    let _ = std::fs::remove_dir_all(dir.join("clients").join(&name));
    Ok(json!({
        "command": "cold-join",
        "open_ms": open_ms,
        "sync_ms": sync_ms,
        "total_ms": open_ms + sync_ms,
        "root_entries": root_entries,
        "local_db_bytes": local_db_bytes,
        "checkpoint_freshness": format!("{freshness:?}"),
    }))
}

// ---------------------------------------------------------------------------
// snapshot
// ---------------------------------------------------------------------------

fn snapshot(flags: &Flags) -> BenchResult<serde_json::Value> {
    let dir = flags.state_dir()?;
    let state = VolumeState::load(&dir)?;
    let count: usize = flags.num("count", 1)?;
    let prefix = RedisKeyPrefix::new(&state.key_prefix).map_err(|e| format!("prefix: {e}"))?;
    let rt = runtime()?;
    let pool = rt.block_on(connect(&prefix))?;
    let adapter = Arc::new(RedisEventLogAdapter::from_pool(Arc::new(pool), prefix));
    let backend = Arc::new(RedisSnapshotBackend::new(adapter, VOLUME_ID));
    let retention = SnapshotRetention::manual(None).map_err(|e| format!("retention: {e}"))?;
    let mut created = Vec::new();
    let mut latencies = Latencies::default();
    let started = Instant::now();
    for _ in 0..count {
        let call = Instant::now();
        let entry = rt
            .block_on(async {
                tokio::task::spawn_blocking({
                    let (backend, retention) = (Arc::clone(&backend), retention);
                    move || backend.create_snapshot_v2(SnapshotOrigin::Manual, retention)
                })
                .await
            })
            .map_err(|e| format!("snapshot task: {e}"))?
            .map_err(|e| format!("create snapshot: {e}"))?;
        latencies.push(call);
        created.push(json!({
            "snapshot_id": entry.snapshot_id.to_string(),
            "cut_version": entry.cut.cut_version(),
        }));
    }
    Ok(json!({
        "command": "snapshot",
        "created": created,
        "latency": latencies.report(started.elapsed(), 0),
    }))
}

// ---------------------------------------------------------------------------
// publish-latency
// ---------------------------------------------------------------------------

fn publish_latency(flags: &Flags) -> BenchResult<serde_json::Value> {
    let dir = flags.state_dir()?;
    let state = VolumeState::load(&dir)?;
    let batches: usize = flags.num("batches", 500)?;
    let files_per_batch: u64 = flags.num("files-per-batch", 30)?;
    let concurrency: usize = flags.num("concurrency", 1)?;
    let prefix = RedisKeyPrefix::new(&state.key_prefix).map_err(|e| format!("prefix: {e}"))?;
    let rt = runtime()?;
    rt.block_on(async move {
        let pool = Arc::new(connect(&prefix).await?);
        let keys = VolumeKeys::new(&prefix, VOLUME_ID).map_err(|e| format!("keys: {e}"))?;
        let started = Instant::now();
        let mut tasks = tokio::task::JoinSet::new();
        for worker in 0..concurrency {
            let (pool, prefix, keys) = (Arc::clone(&pool), prefix.clone(), keys.clone());
            tasks.spawn(async move {
                publish_worker(pool, prefix, keys, worker, batches, files_per_batch).await
            });
        }
        let mut all = Latencies::default();
        let mut bytes = 0_u64;
        let mut errors = Vec::new();
        while let Some(joined) = tasks.join_next().await {
            match joined.map_err(|e| format!("worker: {e}"))? {
                Ok((lat, b)) => {
                    all.0.extend(lat.0);
                    bytes += b;
                }
                Err(error) => errors.push(error),
            }
        }
        let elapsed = started.elapsed();
        // Bounded paged replay of the whole log, as a lagging peer would.
        let adapter = RedisEventLogAdapter::from_pool(Arc::clone(&pool), prefix.clone());
        let head = adapter
            .read_head_state(VOLUME_ID, &ctx())
            .await
            .map_err(|e| format!("head: {e}"))?
            .head_version;
        let replay_started = Instant::now();
        let (mut after, mut pages, mut rows, mut replay_bytes) = (0_i64, 0_u64, 0_u64, 0_u64);
        let mut replay_error = None;
        loop {
            let page = match adapter
                .read_event_page(
                    &ReplayPageRequest {
                        volume_id: VOLUME_ID,
                        after_version: after,
                        target_version: head,
                        max_batches: 64,
                        max_response_bytes: 8 * 1024 * 1024,
                    },
                    &ctx(),
                )
                .await
            {
                Ok(page) => page,
                Err(error) => {
                    replay_error = Some(error.to_string());
                    break;
                }
            };
            pages += 1;
            rows += page.rows.len() as u64;
            replay_bytes += page.rows.iter().map(|r| r.event_payload.len() as u64).sum::<u64>();
            match page.last_batch_version {
                Some(last) if page.has_more => after = last,
                _ => break,
            }
        }
        let replay_ms = replay_started.elapsed().as_secs_f64() * 1000.0;
        Ok(json!({
            "command": "publish-latency",
            "concurrency": concurrency,
            "files_per_batch": files_per_batch,
            "events_per_batch": files_per_batch * 3,
            "publish": all.report(elapsed, bytes),
            "errors": errors,
            "replay": {
                "head_version": head,
                "pages": pages,
                "rows": rows,
                "payload_bytes": replay_bytes,
                "elapsed_ms": replay_ms,
                "rows_per_sec": if replay_ms > 0.0 { rows as f64 * 1000.0 / replay_ms } else { 0.0 },
                "error": replay_error,
            },
        }))
    })
}

fn encoded(event: MetaEvent) -> BenchResult<EncodedEvent> {
    let payload = encode_event(&event).map_err(|e| format!("encode event: {e}"))?;
    Ok(EncodedEvent { event, payload })
}

/// A batch that creates `files` one-block files: attr, dentry and base slices.
fn file_batch(first_ino: u64, files: u64, first_object: u64) -> BenchResult<EncodedEventBatch> {
    let mut events = Vec::with_capacity(files as usize * 3);
    for i in 0..files {
        let ino = first_ino + i;
        let object = first_object + i;
        let mut attr = InodeAttr::new_file(ino, ROOT_INO, 1000, 1000, 0o644);
        attr.size = u64::from(BLOCK_BYTES);
        events.push(encoded(MetaEvent::SetAttr { attr })?);
        events.push(encoded(MetaEvent::AddEntry {
            parent: ROOT_INO,
            name: format!("lat-{ino}.bin").into_bytes(),
            entry: DirEntryValue {
                ino,
                kind: FileType::RegularFile,
            },
        })?);
        events.push(encoded(MetaEvent::PublishRegularFileBaseSlices {
            ino,
            chunk_slices: vec![(
                ChunkId(0),
                vec![SliceRecord {
                    slice_id: SliceId(object),
                    order: SliceOrder(1),
                    range: SliceRange::new(0, BLOCK_BYTES).ok_or("slice range")?,
                    payload: Some(PayloadRef::new_full(object, BLOCK_BYTES)),
                    payload_state: PayloadRefState::Published,
                }],
            )],
        })?);
    }
    let payload_bytes = events.iter().map(|e| e.payload.len() as i64).sum();
    Ok(EncodedEventBatch {
        events,
        payload_bytes,
    })
}

async fn publish_worker(
    pool: Arc<RedisPool>,
    prefix: RedisKeyPrefix,
    keys: VolumeKeys,
    worker: usize,
    batches: usize,
    files_per_batch: u64,
) -> BenchResult<(Latencies, u64)> {
    let session_id = Uuid::new_v4();
    let owner = format!("lat-{worker}");
    let request = SessionRegistrationRequest {
        volume_id: VOLUME_ID,
        session_id,
        owner: owner.clone(),
        build: "sfs1051-bench".to_owned(),
        capabilities: studiofs_meta::client_sessions::SessionCapabilities {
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
    let lease = register_session(pool.as_ref(), &keys, &request, &ctx())
        .await
        .map_err(|e| format!("register session: {e}"))?;
    let adapter = RedisEventLogAdapter::from_pool(Arc::clone(&pool), prefix);
    let slot = adapter
        .reserve_client_slot(VOLUME_ID, &ctx())
        .await
        .map_err(|e| format!("reserve slot: {e}"))?;
    adapter
        .bind_client_slot(VOLUME_ID, slot, 0)
        .map_err(|e| format!("bind slot: {e}"))?;
    let fence = PublicationFence {
        expected_format_version: SHARED_VOLUME_FORMAT.current,
        write_requirement: SHARED_WRITE_REQUIREMENT.current,
        policy_epoch: 0,
        session_id,
        session_owner: owner.clone(),
        session_fencing_token: lease.fencing_token,
    };
    // Disjoint inode and object ranges per worker and run.
    let base = (now_ms() as u64 % 1_000_000) * 1_000_000_000 + (worker as u64) * 100_000_000;
    let mut latencies = Latencies::default();
    let mut bytes = 0_u64;
    for index in 0..batches as u64 {
        let first = base + index * files_per_batch;
        let batch = file_batch(first, files_per_batch, (1 << 40) + first)?;
        bytes += batch.payload_bytes as u64;
        let request = PublishEventBatchRequest {
            volume_id: VOLUME_ID,
            client_id: owner.clone(),
            client_timestamp_ms: now_ms() as i64,
            fence: fence.clone(),
            batches: vec![batch],
            retained_publication_digest: None,
            attachment_cut: None,
            payload_watermark: None,
        };
        let started = Instant::now();
        adapter
            .publish_event_batch(&request, &ctx())
            .await
            .map_err(|e| format!("publish batch {index}: {e}"))?;
        latencies.push(started);
    }
    Ok((latencies, bytes))
}
