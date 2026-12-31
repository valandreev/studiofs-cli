//! DataStore — S3 storage abstraction via OpenDAL.

pub mod byos;
pub mod tier;
use crate::compression::{EncodedFragment, StoreRawReason, compress_fragment_admitted};
use crate::crypto::{self, ObjectCipher, VolumeMasterKey};
use crate::envelope::{
    DEFAULT_SFEC_FRAME_SIZE, SFEC_HEADER_FIXED_LEN, SMALL_SFEC_FRAME_SIZE, SfecError, SfecHeader,
    SfecHeaderLayout,
};
use crate::object::{ObjectHeader, create_object_buffer, validate_object_payload_size};
use crate::observations::{CODEC, elapsed};
use crate::payload_throttle::PayloadThrottle;
use crate::snapshot_key::{SnapshotArtifactKey, SnapshotArtifactPrefix};
use bytes::{Buf, Bytes};
use futures::{Stream, StreamExt};
use opendal::layers::{ConcurrentLimitLayer, RetryLayer, TimeoutLayer};
use opendal::{
    Buffer, EntryMode, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator,
    services::S3,
};
use reqsign_aws_v4::{Credential, RequestSigner};
use reqsign_core::{Context, SignRequest};
use sha2::{Digest, Sha256};
use std::collections::HashSet;
use std::fmt;
use std::ops::Range;
use std::sync::{Arc, LazyLock, Mutex, OnceLock};
use std::time::{Duration, SystemTime};
use studiofs_meta::trash::CompressionPolicy;
use studiofs_meta::{EncryptionConfig, FormatInfo};
use thiserror::Error;
use tokio::sync::Semaphore;
use tokio::task;
use tracing::{debug, info};

/// Errors returned by the data store layer during storage operations.
#[derive(Debug, Error)]
pub enum DataError {
    /// Storage service rejected the operation or returned an invalid response.
    #[error("storage error: {0}")]
    Storage(String),

    /// OpenDAL reported an underlying storage-layer failure.
    #[error("opendal error: {0}")]
    OpenDal(#[from] opendal::Error),

    /// Configured S3 endpoint violates the transport policy.
    #[error("invalid S3 endpoint: {0}")]
    InvalidEndpoint(String),

    /// Persisted encryption configuration is not supported by this binary.
    #[error("invalid data encryption config: {0}")]
    InvalidCryptoConfig(#[from] studiofs_meta::EncryptionContractError),

    /// Object encryption or authentication failed.
    #[error("crypto error: {0}")]
    Crypto(#[from] crypto::CryptoError),

    /// The authenticated plaintext object has invalid STFS metadata.
    #[error("object error: {0}")]
    Object(#[from] crate::object::ObjectError),

    /// A maintenance key is outside the configured volume or contains path-like segments.
    #[error("invalid object key: {0}")]
    InvalidObjectKey(String),

    /// Dedicated crypto worker failed before returning an encryption result.
    #[error("crypto worker join error: {0}")]
    CryptoWorkerJoin(#[from] task::JoinError),

    /// A caller-requested payload range is empty, reversed, or beyond the object size limit.
    #[error("invalid payload range {start}..{end}")]
    InvalidRange {
        /// Requested inclusive start offset.
        start: u64,
        /// Requested exclusive end offset.
        end: u64,
    },

    /// Payload transfer was stopped by mount shutdown.
    #[error("payload transfer cancelled by shutdown")]
    TransferCancelled,

    /// The bucket volume ownership marker is malformed or incomplete.
    #[error("invalid volume ownership marker: {0}")]
    InvalidVolumeMarker(String),
}

impl DataError {
    /// Return whether this error may be resolved by retrying the same remote operation.
    pub fn is_retryable(&self) -> bool {
        match self {
            Self::OpenDal(oe) => {
                oe.kind() == opendal::ErrorKind::RateLimited
                    || oe.kind() == opendal::ErrorKind::Unexpected
                    || oe.is_temporary()
            }
            Self::Storage(_) => true,
            Self::InvalidEndpoint(_)
            | Self::InvalidCryptoConfig(_)
            | Self::Crypto(_)
            | Self::Object(_)
            | Self::InvalidObjectKey(_)
            | Self::InvalidRange { .. }
            | Self::CryptoWorkerJoin(_)
            | Self::InvalidVolumeMarker(_) => false,
            Self::TransferCancelled => false,
        }
    }
}

/// Filename of the per-name volume ownership marker (`<name>/.studiofs-volume`).
pub const VOLUME_MARKER_FILENAME: &str = ".studiofs-volume";

const MAX_VOLUME_MARKER_BYTES: u64 = 4096;
const MAX_VOLUME_MARKER_UUID_BYTES: usize = 128;
const MAX_VOLUME_MARKER_NAME_BYTES: usize = 255;

/// The bounded, single-component ID accepted by volume ownership markers.
#[must_use]
pub fn is_valid_volume_marker_uuid(uuid: &str) -> bool {
    !uuid.is_empty()
        && uuid.len() <= MAX_VOLUME_MARKER_UUID_BYTES
        && uuid
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

fn is_valid_volume_marker_name(name: &str) -> bool {
    !name.is_empty()
        && name.len() <= MAX_VOLUME_MARKER_NAME_BYTES
        && !matches!(name, "." | "..")
        && !name.contains('/')
        && !name.contains('\\')
        && !name.chars().any(char::is_control)
}

/// Metadata backend kind recorded in a bucket volume ownership marker.
#[derive(Debug, Clone, Copy, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum VolumeMarkerBackend {
    /// PostgreSQL-backed shared metadata.
    Postgres,
    /// Redis-compatible shared metadata.
    Redis,
}

impl fmt::Display for VolumeMarkerBackend {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Postgres => f.write_str("postgres"),
            Self::Redis => f.write_str("redis"),
        }
    }
}

impl From<studiofs_meta::MetadataBackend> for VolumeMarkerBackend {
    fn from(backend: studiofs_meta::MetadataBackend) -> Self {
        match backend {
            studiofs_meta::MetadataBackend::Postgres
            | studiofs_meta::MetadataBackend::RedbLocal => Self::Postgres,
            studiofs_meta::MetadataBackend::RedisCompatible => Self::Redis,
        }
    }
}

/// JSON ownership marker stored at `<name>/.studiofs-volume`.
///
/// Records only volume identity and backend kind; never credentials or DSNs.
#[derive(Debug, Clone, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct VolumeMarker {
    /// Immutable volume UUID owning this `<name>/` namespace in the bucket.
    pub uuid: String,
    /// Volume name.
    pub name: String,
    /// Metadata backend managing this volume.
    pub backend: VolumeMarkerBackend,
}

/// Result of claiming or verifying a volume's `<name>/.studiofs-volume` marker.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum VolumeMarkerClaim {
    /// Marker was absent and was atomically created for this volume.
    Claimed(VolumeMarker),
    /// Marker already existed and names this volume's UUID.
    AlreadyOurs(VolumeMarker),
    /// Marker already existed and names a different volume's UUID.
    Foreign(VolumeMarker),
}

/// Result type for all datastore operations.
pub type DataResult<T> = Result<T, DataError>;

/// A file returned by a provider listing without exposing provider-specific types.
#[derive(Debug)]
pub struct DataStoreObjectEntry {
    /// Full storage key for the listed file.
    pub key: String,
    /// Provider-reported modification time, when available.
    pub last_modified: Option<SystemTime>,
}

/// Byte accounting for an encrypted remote write.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteObjectWriteStats {
    /// Plaintext bytes before SFEC encryption (STFS v2/v3 object bytes for
    /// payload fragments, or raw plaintext bytes for generic objects).
    pub plaintext_bytes: u64,
    /// Logical (uncompressed) payload bytes represented by the uploaded object.
    pub logical_bytes: u64,
    /// Ciphertext SFEC bytes written to the remote object store.
    pub encrypted_bytes: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum FragmentUploadOutcome {
    V3,
    Raw(StoreRawReason),
}

/// Encrypted payload prepared before upload throttling and request timeouts.
#[derive(Clone)]
pub struct PreparedPayload {
    encrypted: Buffer,
    plaintext_len: usize,
    logical_len: usize,
    stfs_sha256: [u8; 32],
    payload_xxh64: u64,
    compression_outcome: Option<FragmentUploadOutcome>,
}

impl PreparedPayload {
    /// Encrypted SFEC byte length transferred to object storage.
    pub fn encrypted_len(&self) -> usize {
        self.encrypted.len()
    }

    /// Plaintext byte length before SFEC encryption (STFS v2 or v3 object length).
    pub fn plaintext_len(&self) -> usize {
        self.plaintext_len
    }

    /// Logical (uncompressed) payload byte length.
    pub fn logical_len(&self) -> usize {
        self.logical_len
    }

    /// SHA-256 of the exact plaintext STFS object bytes sealed inside SFEC.
    pub fn stfs_sha256(&self) -> [u8; 32] {
        self.stfs_sha256
    }

    /// XXH64 checksum of the logical (uncompressed) fragment payload.
    pub fn payload_xxh64(&self) -> u64 {
        self.payload_xxh64
    }
}

/// Byte accounting for an encrypted remote read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RemoteObjectReadStats {
    /// Ciphertext SFEC bytes read from the remote object store.
    pub encrypted_bytes: u64,
    /// Plaintext bytes returned: a complete STFS object or a requested payload range.
    pub plaintext_bytes: u64,
}

/// One admitted range request. Finish after releasing network permits, even on timeout.
#[must_use = "finish the range budget to charge completed frame reads"]
pub struct RangeDownloadBudget<'a> {
    store: &'a DataStore,
    range: Range<u64>,
    foreground: bool,
    // Head and distant target may complete concurrently, even if the other read fails.
    frame_bytes: std::sync::atomic::AtomicU64,
}

impl RangeDownloadBudget<'_> {
    async fn read_frames(&self, key: &str, range: Range<u64>) -> DataResult<Buffer> {
        let bytes = self.store.op.read_with(key).range(range).await?;
        self.frame_bytes
            .fetch_add(bytes.len() as u64, std::sync::atomic::Ordering::Relaxed);
        Ok(bytes)
    }

    fn encrypted_bytes(&self) -> u64 {
        SFEC_HEADER_FIXED_LEN as u64 + self.frame_bytes.load(std::sync::atomic::Ordering::Relaxed)
    }

    /// Fetch and authenticate this range inside the caller's request timeout.
    pub async fn read(&mut self, key: &str) -> DataResult<(Bytes, RemoteObjectReadStats)> {
        self.store.read_admitted_range(key, self).await
    }

    /// Charge completed frame bodies exactly once, excluding the prepaid prefix.
    pub async fn finish(mut self) -> DataResult<()> {
        // Transfer ownership to the settlement ticket in this poll. Dropping
        // an unpolled finish future still runs the budget's Drop below.
        let bytes = std::mem::take(self.frame_bytes.get_mut());
        if self
            .store
            .payload_throttle
            .settle_download(bytes, self.foreground)
            .await
        {
            Ok(())
        } else {
            Err(DataError::TransferCancelled)
        }
    }
}

impl Drop for RangeDownloadBudget<'_> {
    fn drop(&mut self) {
        let bytes = *self.frame_bytes.get_mut();
        if bytes != 0 {
            self.store
                .payload_throttle
                .retain_download(bytes, self.foreground);
        }
    }
}

/// Configuration for the data store.
#[derive(Clone)]
pub struct DataStoreConfig {
    /// Endpoint URL for the S3-compatible backend (for example,
    /// `http://127.0.0.1:9000`).
    pub endpoint: String,
    /// Target bucket name where objects are stored.
    pub bucket: String,
    /// Access key for backend authentication.
    pub access_key: String,
    /// Secret key for backend authentication.
    pub secret_key: String,
    /// Optional region used for signature generation; empty defaults to `us-east-1`.
    pub region: String,
    /// Stable namespace used as the object key prefix (often a volume name).
    pub volume_name: String,
    /// Persisted prefix for remote data objects; empty uses `{volume_name}/objects/`.
    pub data_prefix: String,
    /// Immutable volume UUID authenticated into every encrypted remote payload.
    pub volume_uuid: String,
    /// Transparent remote-object encryption settings.
    pub crypto: DataStoreCryptoConfig,
    /// Optional shared credential source used by a live mount and its profile clones.
    pub rotating_credentials: Option<Arc<S3CredentialHolder>>,
}

/// Atomically replaceable S3 access/secret key pair for a running mount.
pub struct S3CredentialHolder {
    pair: Mutex<(String, String)>,
}

impl fmt::Debug for S3CredentialHolder {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("S3CredentialHolder")
            .field("credentials", &"<redacted>")
            .finish()
    }
}

impl S3CredentialHolder {
    /// Create a shared holder for the initial access/secret key pair.
    pub fn new(access_key: String, secret_key: String) -> Arc<Self> {
        Arc::new(Self {
            pair: Mutex::new((access_key, secret_key)),
        })
    }

    /// Replace both credentials together so a request never signs with a mixed pair.
    pub fn replace(&self, access_key: String, secret_key: String) {
        let mut pair = self
            .pair
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        pair.0 = access_key;
        pair.1 = secret_key;
    }

    fn snapshot(&self) -> (String, String) {
        self.pair
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }
}

struct RotatingS3Transport {
    holder: Arc<S3CredentialHolder>,
    signer: RequestSigner,
    signing_context: Context,
    inner: HttpTransporter,
}

impl HttpTransport for RotatingS3Transport {
    async fn fetch(
        &self,
        request: http::Request<Buffer>,
    ) -> opendal::Result<http::Response<HttpBody>> {
        let (mut parts, body) = request.into_parts();
        let (access_key_id, secret_access_key) = self.holder.snapshot();
        let credential = Credential {
            access_key_id,
            secret_access_key,
            ..Default::default()
        };
        // Use the SigV4 request signer directly so no wall-clock-based cache can reuse a key.
        self.signer
            .sign_request(&self.signing_context, &mut parts, Some(&credential), None)
            .await
            .map_err(|error| opendal::raw::new_request_sign_error(error.into()))?;
        // As in OpenDAL S3, let the HTTP client set Host for the negotiated version.
        parts.headers.remove(http::header::HOST);
        self.inner
            .fetch(http::Request::from_parts(parts, body))
            .await
    }
}

/// Encryption settings used by [`DataStore`] for remote payload objects.
#[derive(Clone)]
pub struct DataStoreCryptoConfig {
    /// Persisted volume encryption contract and active key material.
    pub encryption: EncryptionConfig,
}

impl DataStoreCryptoConfig {
    fn to_runtime(&self, volume_uuid: &str) -> DataResult<DataStoreCryptoRuntime> {
        self.encryption.validate()?;
        Ok(DataStoreCryptoRuntime {
            cipher: Arc::new(ObjectCipher::new(
                &VolumeMasterKey::from_bytes(self.encryption.volume_master_key),
                volume_uuid,
            )?),
            key_id: self.encryption.active_key_id,
        })
    }
}

impl From<EncryptionConfig> for DataStoreCryptoConfig {
    fn from(encryption: EncryptionConfig) -> Self {
        Self { encryption }
    }
}

impl From<&EncryptionConfig> for DataStoreCryptoConfig {
    fn from(encryption: &EncryptionConfig) -> Self {
        encryption.clone().into()
    }
}

impl fmt::Debug for DataStoreCryptoConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataStoreCryptoConfig")
            .field("encryption", &"<redacted>")
            .finish()
    }
}

#[derive(Clone)]
struct DataStoreCryptoRuntime {
    cipher: Arc<ObjectCipher>,
    key_id: u32,
}

impl fmt::Debug for DataStoreConfig {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("DataStoreConfig")
            .field("endpoint", &self.endpoint)
            .field("bucket", &self.bucket)
            .field("access_key", &"<redacted>")
            .field("secret_key", &"<redacted>")
            .field("region", &self.region)
            .field("volume_name", &self.volume_name)
            .field("data_prefix", &self.data_prefix)
            .field("volume_uuid", &self.volume_uuid)
            .field("crypto", &self.crypto)
            .field("rotating_credentials", &self.rotating_credentials.is_some())
            .finish()
    }
}

/// I/O profile that tunes timeout and concurrency settings per use-case.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IoProfile {
    /// Default: balanced for mixed read/write workloads.
    /// io_timeout=60s, concurrent_limit=128, retries=3.
    Default,
    /// Optimised for reads: dedicated connection pool so uploads can never
    /// starve reads.
    /// io_timeout=30s, concurrent_limit=512, retries=0.
    Read,
    /// Optimised for writes (uploads, deletes): higher timeout budget for
    /// high-latency object stores.
    /// io_timeout=90s, concurrent_limit=256, retries=0.
    Write,
}

impl From<&FormatInfo> for DataStoreConfig {
    fn from(info: &FormatInfo) -> Self {
        Self {
            endpoint: info.endpoint.clone(),
            bucket: info.bucket.clone(),
            access_key: info.access_key.clone(),
            secret_key: info.secret_key.clone(),
            region: info.region.clone(),
            volume_name: info.name.clone(),
            data_prefix: normalize_data_prefix(&info.name, &info.data_prefix),
            volume_uuid: info.uuid.clone(),
            crypto: DataStoreCryptoConfig::from(&info.encryption),
            rotating_credentials: None,
        }
    }
}

/// The S3 data prefix of volume `volume_name`, `<volume_name>/objects/`, used
/// by every metadata backend. Its trailing slash keeps `<name>/objects2/` and
/// `<name>x/` outside it.
#[must_use]
pub fn canonical_data_prefix(volume_name: &str) -> String {
    format!("{volume_name}/objects/")
}

fn normalize_data_prefix(volume_name: &str, data_prefix: &str) -> String {
    if data_prefix == "/" {
        return data_prefix.to_owned();
    }
    let configured_prefix = data_prefix.trim_end_matches('/');
    if configured_prefix.is_empty() {
        canonical_data_prefix(volume_name)
    } else {
        format!("{configured_prefix}/")
    }
}

/// Process-wide admission for object crypto and compression: one permit per
/// CPU thread that may run SFEC frame or zstd chunk work at once, shared by
/// every `DataStore`.
pub(crate) static CRYPTO_ADMISSION: LazyLock<Arc<Semaphore>> = LazyLock::new(|| {
    let cpus = std::thread::available_parallelism().map_or(1, usize::from);
    Arc::new(Semaphore::new(cpus))
});

/// Frame-parallelism hint for an object payload of `len` bytes.
fn crypto_worker_hint(len: usize) -> usize {
    len.div_ceil(crypto::DEFAULT_ENCRYPTION_FRAME_SIZE).max(1)
}

// Peek only for admission. The cipher still validates and authenticates the envelope.
fn decrypt_worker_hint(ciphertext: &Buffer) -> usize {
    let prefix = ciphertext
        .slice(..ciphertext.len().min(SFEC_HEADER_FIXED_LEN))
        .to_bytes();
    SfecHeaderLayout::from_prefix(&prefix)
        .ok()
        .filter(|layout| {
            layout
                .expected_ciphertext_len()
                .ok()
                .and_then(|len| len.checked_add(layout.header_len()))
                == Some(ciphertext.len())
        })
        .map_or(1, |layout| (layout.frame_count() as usize).max(1))
}

/// Run object crypto or compression on the blocking pool once admitted.
///
/// Waits for one CPU permit, then opportunistically takes up to
/// `max_workers - 1` more without waiting; `operation` gets the number of
/// threads it may use. Permits move into the blocking task, so they are held
/// until the work finishes even if the caller is cancelled, and a caller
/// cancelled while still waiting holds nothing.
pub(crate) async fn run_crypto_blocking<T: Send + 'static>(
    admission: &Arc<Semaphore>,
    max_workers: usize,
    operation: impl FnOnce(usize) -> DataResult<T> + Send + 'static,
) -> DataResult<T> {
    use std::sync::atomic::Ordering::Relaxed;
    let stats = CODEC.try_with(Arc::clone).ok();
    let waiting = std::time::Instant::now();
    let first = Arc::clone(admission)
        .acquire_owned()
        .await
        .expect("crypto admission semaphore is never closed");
    let admitted = std::time::Instant::now();
    if let Some(stats) = &stats {
        stats.codec_permit_ns.fetch_add(
            u64::try_from(admitted.duration_since(waiting).as_nanos()).unwrap_or(u64::MAX),
            Relaxed,
        );
    }
    let admission = Arc::clone(admission);
    // `spawn_blocking` tasks cannot be aborted once running, so CPU pressure is
    // bounded by admission above rather than by a per-task timeout.
    match task::spawn_blocking(move || {
        let _permit = first;
        if let Some(stats) = &stats {
            stats.codec_queue_ns.fetch_add(elapsed(admitted), Relaxed);
            stats.codec_jobs.fetch_add(1, Relaxed);
        }
        let started = std::time::Instant::now();
        let result = with_idle_workers(&admission, max_workers, operation);
        if let Some(stats) = stats {
            stats.codec_compute_ns.fetch_add(elapsed(started), Relaxed);
        }
        result
    })
    .await
    {
        Ok(result) => result,
        Err(err) if err.is_panic() => std::panic::resume_unwind(err.into_panic()),
        Err(err) => Err(DataError::from(err)),
    }
}

/// The caller already owns one permit. Never wait for more while holding it.
/// Drop extras as soon as this parallel stage joins, before the next stage.
pub(crate) fn with_idle_workers<T>(
    admission: &Semaphore,
    max_workers: usize,
    operation: impl FnOnce(usize) -> T,
) -> T {
    let extra = u32::try_from(
        admission
            .available_permits()
            .min(max_workers.saturating_sub(1)),
    )
    .ok()
    .filter(|&n| n > 0)
    .and_then(|n| admission.try_acquire_many(n).ok());
    let workers = 1 + extra.as_ref().map_or(0, |permits| permits.num_permits());
    operation(workers)
}

/// Signing region used by mounted requests and read-only diagnostics.
pub fn effective_s3_region(region: &str) -> &str {
    if region.is_empty() {
        "us-east-1"
    } else {
        region
    }
}

/// Validate and normalize an S3-compatible endpoint according to StudioFS'
/// transport policy.
///
/// Explicit `http://` endpoints are accepted as an operator-selected cleartext
/// transport. Bare host-port endpoints are accepted only for loopback
/// development/test hosts and are normalized to `http://`.
pub fn normalize_s3_endpoint_transport(endpoint: &str) -> DataResult<String> {
    studiofs_meta::s3_endpoint::normalize_s3_endpoint_transport(endpoint)
        .map_err(DataError::InvalidEndpoint)
}

/// Validate an S3-compatible endpoint according to StudioFS' transport policy.
pub fn validate_s3_endpoint_transport(endpoint: &str) -> DataResult<()> {
    normalize_s3_endpoint_transport(endpoint).map(|_| ())
}

/// Client-lifetime successful fragment upload and v3 decode accounting.
#[derive(Debug, Clone, Copy, Default)]
pub struct CompressionStats {
    /// Logical payload bytes of successful fragment PUTs, including repeated PUTs.
    pub logical_bytes_uploaded: u64,
    /// Stored payload bytes, including v3 seek tables, excluding STFS/SFEC framing.
    pub stored_bytes_uploaded: u64,
    /// Successfully uploaded STFS v3 fragments.
    pub v3_fragments_uploaded: u64,
    /// Successful raw fragment PUTs rejected by the entropy probe.
    pub raw_probe_fragments_uploaded: u64,
    /// Successful raw fragment PUTs rejected by the final savings threshold.
    pub raw_threshold_fragments_uploaded: u64,
    /// V3 decode wall time, including blocking admission but excluding remote I/O/decryption.
    pub decompression_nanos: u64,
}

impl CompressionStats {
    fn record_upload(&mut self, outcome: FragmentUploadOutcome, logical: u64, stored: u64) {
        self.logical_bytes_uploaded = self.logical_bytes_uploaded.saturating_add(logical);
        self.stored_bytes_uploaded = self.stored_bytes_uploaded.saturating_add(stored);
        let counter = match outcome {
            FragmentUploadOutcome::V3 => &mut self.v3_fragments_uploaded,
            FragmentUploadOutcome::Raw(StoreRawReason::ProbeSkipped) => {
                &mut self.raw_probe_fragments_uploaded
            }
            FragmentUploadOutcome::Raw(StoreRawReason::FinalThreshold) => {
                &mut self.raw_threshold_fragments_uploaded
            }
            FragmentUploadOutcome::Raw(StoreRawReason::PolicyOff) => return,
        };
        *counter = counter.saturating_add(1);
    }
}

type CompressionPolicyReader = Arc<dyn Fn() -> DataResult<CompressionPolicy> + Send + Sync>;

/// DataStore — manages payload-object I/O to S3-compatible storage.
pub struct DataStore {
    op: Operator,
    volume_name: String,
    volume_uuid: Arc<str>,
    crypto: DataStoreCryptoRuntime,
    config: DataStoreConfig,
    profile: IoProfile,
    payload_throttle: Arc<PayloadThrottle>,
    compression_policy_reader: Option<CompressionPolicyReader>,
    compression_stats: Arc<Mutex<CompressionStats>>,
    observations: Arc<crate::observations::Observations>,
    test_operator: bool,
}

fn is_ip_endpoint(endpoint: &str) -> bool {
    fn check_host(url: &url::Url) -> bool {
        url.host()
            .map(|h| matches!(h, url::Host::Ipv4(_) | url::Host::Ipv6(_)))
            .unwrap_or(false)
    }

    if let Ok(url) = url::Url::parse(endpoint)
        && check_host(&url)
    {
        return true;
    }
    if let Ok(url) = url::Url::parse(&format!("http://{endpoint}"))
        && check_host(&url)
    {
        return true;
    }
    false
}

static PATH_STYLE_LOGGED_ENDPOINTS: OnceLock<Mutex<HashSet<String>>> = OnceLock::new();

fn should_log_path_style_endpoint(seen: &mut HashSet<String>, endpoint: &str) -> bool {
    seen.insert(endpoint.to_string())
}

fn log_path_style_endpoint_once(endpoint: &str) {
    let seen = PATH_STYLE_LOGGED_ENDPOINTS.get_or_init(|| Mutex::new(HashSet::new()));
    match seen.lock() {
        Ok(mut guard) => {
            if should_log_path_style_endpoint(&mut guard, endpoint) {
                info!(
                    endpoint,
                    "using path-style addressing for IP-based S3 endpoint"
                );
            }
        }
        Err(_) => {
            debug!(
                endpoint,
                "skipping path-style addressing log because endpoint log-once state is poisoned"
            );
        }
    }
}

impl DataStore {
    /// Create a new DataStore with the default I/O profile.
    pub fn new(config: &DataStoreConfig) -> DataResult<Self> {
        Self::with_profile(config, IoProfile::Default)
    }

    /// Create a DataStore with a specific I/O profile.
    pub fn with_profile(config: &DataStoreConfig, profile: IoProfile) -> DataResult<Self> {
        Self::with_profile_and_throttle(config, profile, Arc::new(PayloadThrottle::default()))
    }

    /// Create a profile store sharing one mount's payload transfer limiter.
    pub fn with_profile_and_throttle(
        config: &DataStoreConfig,
        profile: IoProfile,
        payload_throttle: Arc<PayloadThrottle>,
    ) -> DataResult<Self> {
        Self::with_profile_and_crypto(
            config,
            profile,
            payload_throttle,
            config.crypto.to_runtime(&config.volume_uuid)?,
        )
    }

    fn with_profile_and_crypto(
        config: &DataStoreConfig,
        profile: IoProfile,
        payload_throttle: Arc<PayloadThrottle>,
        crypto: DataStoreCryptoRuntime,
    ) -> DataResult<Self> {
        if config.bucket.ends_with("--x-s3") {
            return Err(opendal::Error::new(
                opendal::ErrorKind::ConfigInvalid,
                "S3 Express directory buckets are unsupported for StudioFS volumes",
            )
            .into());
        }
        let mut config = config.clone();
        config.endpoint = normalize_s3_endpoint_transport(&config.endpoint)?;
        config.data_prefix = normalize_data_prefix(&config.volume_name, &config.data_prefix);

        let builder = match &config.rotating_credentials {
            Some(_) => S3::default().skip_signature(),
            None => crate::http::s3_static_builder(&config.access_key, &config.secret_key),
        }
        .endpoint(&config.endpoint)
        .bucket(&config.bucket)
        .disable_config_load()
        .disable_ec2_metadata();

        // For IP-based endpoints, ensure we use path-style (default in OpenDAL).
        // Virtual-host style (bucket.host) doesn't work with IP addresses.
        if is_ip_endpoint(&config.endpoint) {
            log_path_style_endpoint_once(&config.endpoint);
        }

        let region = effective_s3_region(&config.region);
        let builder = builder.region(region);

        fn env_u64(key: &str, default: u64) -> u64 {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse::<u64>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(default)
        }

        fn env_usize(key: &str, default: usize) -> usize {
            std::env::var(key)
                .ok()
                .and_then(|v| v.parse::<usize>().ok())
                .filter(|v| *v > 0)
                .unwrap_or(default)
        }

        // Per-profile tuning of timeouts, retries, and concurrency.
        //
        // Read profile: generous io_timeout for high-latency object stores.
        // NO OpenDAL retries on reads — FetchScheduler owns retry logic and
        // adaptive back-pressure, avoiding stacked retry delays across layers.
        let (
            default_meta_timeout_s,
            default_io_timeout_s,
            default_max_retries,
            default_concurrent_limit,
        ): (u64, u64, usize, usize) = match profile {
            IoProfile::Default => (10, 60, 3, 128),
            IoProfile::Read => (3, 30, 0, 512),
            // UploadScheduler owns retry policy for writes; keep OpenDAL retries
            // off by default to avoid stacked retry storms.
            IoProfile::Write => (10, 90, 0, 256),
        };

        let profile_key = match profile {
            IoProfile::Default => "DEFAULT",
            IoProfile::Read => "READ",
            IoProfile::Write => "WRITE",
        };
        let meta_timeout_s = env_u64(
            &format!("STUDIOFS_S3_{}_META_TIMEOUT_SECS", profile_key),
            default_meta_timeout_s,
        );
        let io_timeout_s = env_u64(
            &format!("STUDIOFS_S3_{}_IO_TIMEOUT_SECS", profile_key),
            default_io_timeout_s,
        );
        let max_retries = env_usize(
            &format!("STUDIOFS_S3_{}_MAX_RETRIES", profile_key),
            default_max_retries,
        );
        let concurrent_limit = env_usize(
            &format!("STUDIOFS_S3_{}_CONCURRENT_LIMIT", profile_key),
            default_concurrent_limit,
        );

        let observations = Arc::new(crate::observations::Observations::default());
        let transport = crate::http::build_transport(false, Some(observations.clone()))?;
        let operator = if let Some(holder) = &config.rotating_credentials {
            let transport = HttpTransporter::new(RotatingS3Transport {
                holder: holder.clone(),
                signer: RequestSigner::new("s3", region),
                signing_context: Context::new(),
                inner: transport,
            });
            Operator::new(builder)?
                .with_context(OperationContext::new().with_http_transport(transport))
        } else {
            Operator::new(builder)?
                .with_context(OperationContext::new().with_http_transport(transport))
        };
        let base = operator
            // TimeoutLayer MUST come before RetryLayer (see opendal docs).
            .layer(
                TimeoutLayer::new()
                    .with_timeout(Duration::from_secs(meta_timeout_s))
                    .with_io_timeout(Duration::from_secs(io_timeout_s)),
            );

        let op = if max_retries > 0 {
            // Attach RetryLayer only when explicitly enabled. With max_retries=0 we
            // leave retries entirely to upper schedulers (fetch/upload), avoiding
            // stacked retry storms and duplicate warning noise.
            base.layer(
                RetryLayer::new()
                    .with_max_times(max_retries)
                    .with_min_delay(Duration::from_millis(200))
                    .with_max_delay(Duration::from_secs(3))
                    .with_jitter(),
            )
            // Each profile gets its own connection pool — reads never compete
            // with uploads for HTTP connections.
            .layer(ConcurrentLimitLayer::new(concurrent_limit))
        } else {
            base.layer(ConcurrentLimitLayer::new(concurrent_limit))
        };

        debug!(
            profile = ?profile,
            meta_timeout_s,
            io_timeout_s,
            max_retries,
            concurrent_limit,
            "connected to S3: endpoint={}, bucket={}",
            config.endpoint, config.bucket,
        );

        Ok(Self {
            op,
            volume_name: config.volume_name.clone(),
            volume_uuid: Arc::from(config.volume_uuid.as_str()),
            crypto,
            config,
            profile,
            payload_throttle,
            compression_policy_reader: None,
            compression_stats: Arc::new(Mutex::new(CompressionStats::default())),
            observations,
            test_operator: false,
        })
    }

    /// Create a DataStore around an already-built operator for focused tests.
    #[cfg(any(test, feature = "test-utils"))]
    pub fn with_operator_for_test(config: &DataStoreConfig, op: Operator) -> DataResult<Self> {
        let mut config = config.clone();
        config.data_prefix = normalize_data_prefix(&config.volume_name, &config.data_prefix);
        Ok(Self {
            op,
            volume_name: config.volume_name.clone(),
            volume_uuid: Arc::from(config.volume_uuid.as_str()),
            crypto: config.crypto.to_runtime(&config.volume_uuid)?,
            config,
            profile: IoProfile::Default,
            payload_throttle: Arc::new(PayloadThrottle::default()),
            compression_policy_reader: None,
            compression_stats: Arc::new(Mutex::new(CompressionStats::default())),
            observations: Arc::default(),
            test_operator: true,
        })
    }

    /// Attach a reader that supplies the current volume compression policy
    /// from local metadata when preparing remote payload fragments for upload.
    pub fn with_compression_policy_reader<F>(mut self, reader: F) -> Self
    where
        F: Fn() -> DataResult<CompressionPolicy> + Send + Sync + 'static,
    {
        self.compression_policy_reader = Some(Arc::new(reader));
        self
    }

    /// Effective volume compression policy, preserving metadata lookup errors.
    pub fn current_compression_policy(&self) -> DataResult<CompressionPolicy> {
        match &self.compression_policy_reader {
            Some(reader) => reader(),
            None => Ok(CompressionPolicy::off()),
        }
    }

    /// Cumulative observations for this pool. A supplied test operator has no HTTP instrumentation.
    pub fn io_observations(&self) -> std::collections::BTreeMap<&'static str, u64> {
        let mut counters = self.observations.snapshot();
        if self.test_operator {
            counters.retain(|name, _| !name.starts_with("http_"));
        }
        counters
    }

    /// Return the counters shared by this client's read/write connection pools.
    pub fn compression_stats(&self) -> CompressionStats {
        *self
            .compression_stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    fn record_decompression(&self, elapsed: std::time::Duration) {
        let nanos = u64::try_from(elapsed.as_nanos()).unwrap_or(u64::MAX);
        let mut stats = self
            .compression_stats
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        stats.decompression_nanos = stats.decompression_nanos.saturating_add(nanos);
    }

    /// Decode a full fragment and account v3 decode wall time, including failed decodes.
    pub async fn decode_payload_with_checksum(&self, data: Buffer) -> DataResult<(Bytes, u64)> {
        let mut header_bytes = [0; ObjectHeader::SIZE];
        let is_v3 = if data.len() >= ObjectHeader::SIZE {
            data.slice(..ObjectHeader::SIZE)
                .copy_to_slice(&mut header_bytes);
            ObjectHeader::from_bytes(&header_bytes)
                .is_ok_and(|header| header.version == crate::object::VERSION_V3)
        } else {
            false
        };
        let start = std::time::Instant::now();
        let result = CODEC
            .scope(
                self.observations.clone(),
                crate::compression::decode_object_with_checksum(data),
            )
            .await;
        if is_v3 {
            self.record_decompression(start.elapsed());
        }
        result
    }

    /// Create a read-optimised clone with its own connection pool.
    ///
    /// The new store connects to the same endpoint/bucket but uses tighter
    /// timeouts and a dedicated concurrency limit so that background uploads
    /// can never starve read requests.
    pub fn clone_for_reads(&self) -> DataResult<Self> {
        let mut store = Self::with_profile_and_crypto(
            &self.config,
            IoProfile::Read,
            self.payload_throttle.clone(),
            self.crypto.clone(),
        )?;
        store.compression_stats = self.compression_stats.clone();
        store.volume_uuid = self.volume_uuid.clone();
        store.compression_policy_reader = self.compression_policy_reader.clone();
        Ok(store)
    }

    /// Create a write-optimised clone with its own connection pool.
    pub fn clone_for_writes(&self) -> DataResult<Self> {
        let mut store = Self::with_profile_and_crypto(
            &self.config,
            IoProfile::Write,
            self.payload_throttle.clone(),
            self.crypto.clone(),
        )?;
        store.compression_stats = self.compression_stats.clone();
        store.volume_uuid = self.volume_uuid.clone();
        store.compression_policy_reader = self.compression_policy_reader.clone();
        Ok(store)
    }

    /// Install the mount-wide aggregate payload transfer limits.
    pub fn set_payload_limits(&self, upload_mbps: Option<u64>, download_mbps: Option<u64>) {
        self.payload_throttle.set_limits(upload_mbps, download_mbps);
    }

    /// Cancel limiter waits when the owning mount shuts down.
    pub fn cancel_payload_transfers(&self) {
        self.payload_throttle.cancel();
    }

    /// Return configured limits and cumulative throttle wait in nanoseconds.
    pub fn payload_limit_status(&self) -> (u64, u64, u64, u64) {
        let (upload, download) = self.payload_throttle.limits();
        let (upload_wait, download_wait) = self.payload_throttle.wait_nanos();
        (upload, download, upload_wait, download_wait)
    }

    /// Admit the fixed SFEC prefix. Frame geometry and compressed offsets are still unknown.
    pub async fn acquire_download_range_budget(
        &self,
        range: &Range<u64>,
        foreground: bool,
    ) -> DataResult<RangeDownloadBudget<'_>> {
        if range.start >= range.end || range.end > u64::from(crate::object::MAX_OBJECT_SIZE) {
            return Err(DataError::InvalidRange {
                start: range.start,
                end: range.end,
            });
        }
        if !self
            .payload_throttle
            .acquire_download(SFEC_HEADER_FIXED_LEN, foreground)
            .await
        {
            return Err(DataError::TransferCancelled);
        }
        Ok(RangeDownloadBudget {
            store: self,
            range: range.clone(),
            foreground,
            frame_bytes: Default::default(),
        })
    }

    /// Charge encrypted bytes measured from completed GETs.
    pub async fn charge_download_bytes(&self, bytes: u64, foreground: bool) -> DataResult<()> {
        if !self
            .payload_throttle
            .settle_download(bytes, foreground)
            .await
        {
            return Err(DataError::TransferCancelled);
        }
        Ok(())
    }

    /// The I/O profile this store was created with.
    pub fn profile(&self) -> IoProfile {
        self.profile
    }

    /// Return the normalized configured prefix used by typed storage keys.
    pub fn data_prefix(&self) -> &str {
        &self.config.data_prefix
    }

    /// Return the immutable volume UUID used by transparent object crypto.
    pub fn volume_uuid(&self) -> &str {
        &self.volume_uuid
    }

    /// Get the S3 object key for a generic object (content-addressable).
    ///
    /// Keep both two-byte directories when both slices are valid UTF-8.
    /// Short IDs and IDs split inside a character use the prefix directly.
    pub fn object_key(&self, object_id: &str) -> String {
        let configured_prefix = self.config.data_prefix.trim_end_matches('/');
        match (object_id.get(..2), object_id.get(2..4)) {
            (Some(first), Some(second)) => {
                format!("{configured_prefix}/{first}/{second}/{object_id}")
            }
            _ => format!("{configured_prefix}/{object_id}"),
        }
    }

    /// Upload a generic object to S3.
    pub async fn put_object(&self, object_id: &str, data: impl Into<Buffer>) -> DataResult<()> {
        let data: Buffer = data.into();
        let key = self.object_key(object_id);
        debug!("uploading object: {key} ({} bytes)", data.len());
        self.put_by_key(&key, data).await
    }

    /// Upload bytes to an already-formatted storage key.
    ///
    /// Accepts both contiguous (`Bytes`) and non-contiguous (`Buffer`) payloads.
    /// Note: some service implementations may still materialize into contiguous
    /// buffers internally if vectored writes are unsupported.
    pub async fn put_by_key(&self, key: &str, data: impl Into<Buffer>) -> DataResult<()> {
        self.put_by_key_with_stats(key, data).await.map(|_| ())
    }

    /// Upload an attempt or create an immutable final Snapshot v2 artifact.
    /// A repeated final write succeeds only for the same plaintext.
    pub async fn put_snapshot_artifact(
        &self,
        key: &SnapshotArtifactKey,
        data: impl Into<Buffer>,
    ) -> DataResult<()> {
        self.validate_volume_key(key.as_str())?;
        if key.locator().kind == studiofs_meta::snapshot_ports::SnapshotArtifactKind::Attempt {
            return self.put_by_key(key.as_str(), data).await;
        }

        let data = data.into();
        if let Some(existing) = self.create_snapshot_metadata(key, data.clone()).await?
            && existing.to_bytes() != data.to_bytes()
        {
            return Err(opendal::Error::new(
                opendal::ErrorKind::AlreadyExists,
                "snapshot metadata already exists",
            )
            .into());
        }
        Ok(())
    }

    /// Conditionally create a final image. On conflict return the authenticated
    /// plaintext for the materializer to compare with its reconstruction.
    pub async fn create_snapshot_metadata(
        &self,
        key: &SnapshotArtifactKey,
        data: impl Into<Buffer>,
    ) -> DataResult<Option<Buffer>> {
        self.validate_volume_key(key.as_str())?;
        if key.locator().kind != studiofs_meta::snapshot_ports::SnapshotArtifactKind::Metadata {
            return Err(DataError::InvalidObjectKey(
                "expected final snapshot key".into(),
            ));
        }
        let prepared = self.prepare_raw_payload(key.as_str(), data.into()).await?;
        self.acquire_upload_budget(&prepared).await?;
        match self
            .op
            .write_with(key.as_str(), prepared.encrypted)
            .if_not_exists(true)
            .await
        {
            Ok(_) => Ok(None),
            Err(error)
                if matches!(
                    error.kind(),
                    opendal::ErrorKind::ConditionNotMatch
                        | opendal::ErrorKind::AlreadyExists
                        | opendal::ErrorKind::Conflict
                ) =>
            {
                self.get_snapshot_artifact(key).await.map(Some)
            }
            Err(error) => Err(error.into()),
        }
    }

    /// Upload bytes to an already-formatted storage key and return crypto-safe byte counters.
    pub async fn put_by_key_with_stats(
        &self,
        key: &str,
        data: impl Into<Buffer>,
    ) -> DataResult<RemoteObjectWriteStats> {
        let prepared = self.prepare_raw_payload(key, data.into()).await?;
        self.acquire_upload_budget(&prepared).await?;
        self.put_prepared_by_key(key, prepared).await
    }

    /// Encrypt arbitrary non-fragment bytes (such as snapshot artifacts or test keys)
    /// without STFS framing or payload compression.
    async fn prepare_raw_payload(&self, key: &str, data: Buffer) -> DataResult<PreparedPayload> {
        let plaintext_len = data.len();
        let encrypted = self.encrypt_payload(key, data).await?;
        Ok(PreparedPayload {
            encrypted,
            plaintext_len,
            logical_len: plaintext_len,
            stfs_sha256: [0; 32],
            payload_xxh64: 0,
            compression_outcome: None,
        })
    }

    /// Compress (according to the current volume compression policy) and encrypt a
    /// remote payload fragment before the request timeout and upload AIMD permit begin.
    ///
    /// - `off`: produces an STFS v2 object sealed with 1 MiB SFEC frames.
    /// - `zstd`: runs the 64 KiB level-1 entropy probe and chunk compressor;
    ///   "store raw" produces STFS v2 with 1 MiB SFEC frames, otherwise STFS v3
    ///   sealed with 64 KiB SFEC frames.
    pub async fn prepare_payload(&self, key: &str, payload: Bytes) -> DataResult<PreparedPayload> {
        let policy = self.current_compression_policy()?;
        self.prepare_payload_with_policy(key, payload, policy).await
    }

    /// Compress and encrypt a remote payload fragment under an explicit compression policy.
    pub async fn prepare_payload_with_policy(
        &self,
        key: &str,
        payload: Bytes,
        policy: CompressionPolicy,
    ) -> DataResult<PreparedPayload> {
        self.prepare_payload_with_admission(
            key,
            payload,
            policy,
            &CRYPTO_ADMISSION,
            #[cfg(test)]
            || {},
        )
        .await
    }

    async fn prepare_payload_with_admission(
        &self,
        key: &str,
        payload: Bytes,
        policy: CompressionPolicy,
        admission: &Arc<Semaphore>,
        #[cfg(test)] before_seal: impl FnOnce() + Send + 'static,
    ) -> DataResult<PreparedPayload> {
        let logical_len = payload.len();
        let key = key.to_string();
        let crypto = self.crypto.clone();
        let stages = admission.clone();
        CODEC
            .scope(
                self.observations.clone(),
                run_crypto_blocking(admission, 1, move |_| {
                    let compressed = compress_fragment_admitted(payload, policy, &stages)?;
                    let outcome = compressed
                        .raw_reason()
                        .map_or(FragmentUploadOutcome::V3, FragmentUploadOutcome::Raw);
                    let (stfs_buf, frame_size) = match compressed.fragment {
                        EncodedFragment::V3(buf) => (buf, SMALL_SFEC_FRAME_SIZE),
                        EncodedFragment::StoreRaw { payload, .. } => {
                            (create_object_buffer(payload)?, DEFAULT_SFEC_FRAME_SIZE)
                        }
                    };
                    let mut prepared = seal_stfs_buffer_blocking(
                        &crypto,
                        &key,
                        stfs_buf,
                        logical_len,
                        frame_size,
                        &stages,
                        #[cfg(test)]
                        before_seal,
                    )?;
                    prepared.compression_outcome = Some(outcome);
                    Ok(prepared)
                }),
            )
            .await
    }

    #[cfg(test)]
    async fn seal_stfs_object(
        &self,
        key: &str,
        stfs_buf: Buffer,
        logical_len: usize,
        frame_size: usize,
    ) -> DataResult<PreparedPayload> {
        let key = key.to_string();
        let crypto = self.crypto.clone();
        CODEC
            .scope(
                self.observations.clone(),
                run_crypto_blocking(&CRYPTO_ADMISSION, 1, move |_| {
                    seal_stfs_buffer_blocking(
                        &crypto,
                        &key,
                        stfs_buf,
                        logical_len,
                        frame_size,
                        &CRYPTO_ADMISSION,
                        || {},
                    )
                }),
            )
            .await
    }

    /// Charge one prepared object's full encrypted size before its network request.
    pub async fn acquire_upload_budget(&self, prepared: &PreparedPayload) -> DataResult<()> {
        if !self
            .payload_throttle
            .acquire_upload(prepared.encrypted.len())
            .await
        {
            return Err(DataError::TransferCancelled);
        }
        Ok(())
    }

    /// Send a previously prepared object without waiting for its transfer budget.
    pub async fn put_prepared_by_key(
        &self,
        key: &str,
        prepared: PreparedPayload,
    ) -> DataResult<RemoteObjectWriteStats> {
        let plaintext_len = prepared.plaintext_len;
        let logical_len = prepared.logical_len;
        let outcome = prepared.compression_outcome;
        let encrypted = prepared.encrypted;
        let encrypted_len = encrypted.len();
        debug!(
            key,
            plaintext_bytes = plaintext_len,
            logical_bytes = logical_len,
            remote_bytes = encrypted_len,
            "uploading encrypted object"
        );
        self.op.write(key, encrypted).await?;
        if let Some(outcome) = outcome {
            self.compression_stats
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .record_upload(
                    outcome,
                    logical_len as u64,
                    plaintext_len.saturating_sub(ObjectHeader::SIZE) as u64,
                );
        }
        Ok(RemoteObjectWriteStats {
            plaintext_bytes: plaintext_len as u64,
            logical_bytes: logical_len as u64,
            encrypted_bytes: encrypted_len as u64,
        })
    }

    /// Download a generic object from S3.
    pub async fn get_object(&self, object_id: &str) -> DataResult<Buffer> {
        let key = self.object_key(object_id);
        debug!("downloading object: {key}");
        self.get_by_key(&key).await
    }

    /// Download bytes from an already-formatted storage key.
    pub async fn get_by_key(&self, key: &str) -> DataResult<Buffer> {
        self.get_by_key_with_stats(key).await.map(|(data, _)| data)
    }

    /// Download bytes under a validated Snapshot v2 artifact key.
    pub async fn get_snapshot_artifact(&self, key: &SnapshotArtifactKey) -> DataResult<Buffer> {
        self.validate_volume_key(key.as_str())?;
        self.get_by_key(key.as_str()).await
    }

    /// Download bytes from an already-formatted storage key and return crypto-safe byte counters.
    pub async fn get_by_key_with_stats(
        &self,
        key: &str,
    ) -> DataResult<(Buffer, RemoteObjectReadStats)> {
        debug!("downloading by key: {key}");
        let encrypted = self.op.read(key).await?;
        let encrypted_len = encrypted.len();
        self.charge_download_bytes(encrypted_len as u64, true)
            .await?;
        let plaintext = self.decrypt_payload(key, encrypted).await?;
        let plaintext_len = plaintext.len();
        Ok((
            plaintext,
            RemoteObjectReadStats {
                encrypted_bytes: encrypted_len as u64,
                plaintext_bytes: plaintext_len as u64,
            },
        ))
    }

    /// Download a regular STFS fragment with a bound on the encrypted response body.
    ///
    /// Accepts at most `MAX_REGULAR_OBJECT_PLAINTEXT_LEN` plaintext bytes (the STFS
    /// header, up to `CLOUD_FRAGMENT_SIZE` payload bytes, and the largest valid v3
    /// seek table); actual encrypted bytes must fit the SFEC prefix's header/frame
    /// geometry (including 64 KiB-frame tag overhead for v3 objects).
    /// Snapshot artifacts and other larger objects must use the generic full-read API.
    pub async fn get_payload_by_key_with_stats(
        &self,
        key: &str,
    ) -> DataResult<(Buffer, RemoteObjectReadStats)> {
        debug!(key, "downloading bounded regular payload");
        // No chunk/prefetch option: each buffer is checked before requesting the next one.
        let mut stream = self.op.reader(key).await?.into_stream(..).await?;
        let mut prefix = Vec::with_capacity(SFEC_HEADER_FIXED_LEN);
        let mut buffers = Vec::new();
        let mut encrypted_len = 0usize;
        let mut limit = SFEC_HEADER_FIXED_LEN;
        while let Some(buffer) = stream.next().await {
            let buffer = buffer?;
            if prefix.len() < SFEC_HEADER_FIXED_LEN {
                let needed = (SFEC_HEADER_FIXED_LEN - prefix.len()).min(buffer.len());
                prefix.extend_from_slice(&buffer.slice(..needed).to_bytes());
                if prefix.len() == SFEC_HEADER_FIXED_LEN {
                    let layout = SfecHeaderLayout::from_prefix(&prefix)
                        .map_err(crypto::CryptoError::from)?;
                    if layout.plaintext_len()
                        > crate::object::MAX_REGULAR_OBJECT_PLAINTEXT_LEN as u64
                    {
                        return Err(
                            crypto::CryptoError::from(SfecError::ObjectLengthOverflow).into()
                        );
                    }
                    limit = layout
                        .expected_ciphertext_len()
                        .and_then(|len| {
                            len.checked_add(layout.header_len())
                                .ok_or(SfecError::ObjectLengthOverflow)
                        })
                        .map_err(crypto::CryptoError::from)?;
                }
            }
            if buffer.len() > limit - encrypted_len {
                return Err(crypto::CryptoError::from(SfecError::TrailingMalformedData).into());
            }
            encrypted_len += buffer.len();
            buffers.push(buffer);
        }
        let plaintext = self
            .decrypt_payload(key, buffers.into_iter().flatten().collect())
            .await?;
        let stats = RemoteObjectReadStats {
            encrypted_bytes: encrypted_len as u64,
            plaintext_bytes: plaintext.len() as u64,
        };
        Ok((plaintext, stats))
    }

    /// Read a payload range by opening only the SFEC frames that cover it.
    ///
    /// Frame zero is also authenticated to validate the STFS header. No complete
    /// payload checksum or cache entry can be produced from these partial bytes.
    /// Requests past the authenticated payload length return a short read.
    pub async fn get_payload_range_by_key_with_stats(
        &self,
        key: &str,
        range: Range<u64>,
    ) -> DataResult<(Bytes, RemoteObjectReadStats)> {
        let mut budget = self.acquire_download_range_budget(&range, true).await?;
        let result = budget.read(key).await;
        budget.finish().await?;
        result
    }

    async fn read_admitted_range(
        &self,
        key: &str,
        budget: &RangeDownloadBudget<'_>,
    ) -> DataResult<(Bytes, RemoteObjectReadStats)> {
        let range = budget.range.clone();
        let invalid_range = || DataError::Crypto(crypto::CryptoError::FrameLayoutOverflow);
        let fixed = self
            .op
            .read_with(key)
            .range(0..SFEC_HEADER_FIXED_LEN as u64)
            .await?
            .to_bytes();
        let layout = SfecHeaderLayout::from_prefix(&fixed).map_err(crypto::CryptoError::from)?;
        let header_len = layout.header_len();
        let plaintext_len = layout.plaintext_len();
        if plaintext_len < ObjectHeader::SIZE as u64
            || plaintext_len > crate::object::MAX_REGULAR_OBJECT_PLAINTEXT_LEN as u64
        {
            return Err(crypto::CryptoError::from(SfecError::InvalidRange).into());
        }
        let first_end = u64::from(layout.frame_size())
            .max(ObjectHeader::SIZE as u64)
            .min(plaintext_len);
        // Geometry comes from the prefix alone, so every range is known before frame 0 is decrypted.
        let payload_len = plaintext_len - ObjectHeader::SIZE as u64;
        let start = range.start.min(payload_len) + ObjectHeader::SIZE as u64;
        let end = range.end.min(payload_len) + ObjectHeader::SIZE as u64;
        let remaining_start = start.max(first_end);
        let target_range = if start == end || end <= first_end {
            None
        } else {
            Some(
                layout
                    .ciphertext_range(remaining_start..end)
                    .map_err(crypto::CryptoError::from)?,
            )
        };
        let head_range = layout
            .ciphertext_range(0..first_end)
            .map_err(crypto::CryptoError::from)?;
        // Round 2: the tail and frame 0 are contiguous; with large frames a target
        // directly after frame 0 is merged into the same read. 64 KiB framing (v3)
        // defers the target until the authenticated seek table gives stored offsets.
        let deferred_target = layout.frame_size() == SMALL_SFEC_FRAME_SIZE as u32;
        let merge_target = !deferred_target
            && target_range
                .as_ref()
                .is_some_and(|target| target.start == head_range.end);
        let round2_end = match (&target_range, merge_target) {
            (Some(target), true) => target.end,
            _ => head_range.end,
        };
        let (round2, separate_target) = match &target_range {
            Some(target) if !merge_target && !deferred_target => {
                let (round2, target_bytes) = futures::try_join!(
                    budget.read_frames(key, SFEC_HEADER_FIXED_LEN as u64..round2_end),
                    budget.read_frames(key, target.clone()),
                )?;
                (round2, Some(target_bytes))
            }
            _ => (
                budget
                    .read_frames(key, SFEC_HEADER_FIXED_LEN as u64..round2_end)
                    .await?,
                None,
            ),
        };
        let tail_len = header_len - SFEC_HEADER_FIXED_LEN;
        if round2.len() < tail_len {
            return Err(crypto::CryptoError::from(SfecError::TruncatedHeader).into());
        }
        let header_bytes =
            Bytes::from([fixed.as_ref(), round2.slice(..tail_len).to_bytes().as_ref()].concat());
        // Authoritative strict parse of the header bytes read above.
        let sfec_header =
            SfecHeader::parse(header_bytes.clone()).map_err(crypto::CryptoError::from)?;
        let local = |offset: u64| {
            usize::try_from(offset - SFEC_HEADER_FIXED_LEN as u64).map_err(|_| invalid_range())
        };
        let first_ciphertext = round2.slice(tail_len..local(head_range.end)?.min(round2.len()));
        let first = self
            .decrypt_payload_range(key, header_bytes.clone(), first_ciphertext, 0..first_end)
            .await?;
        let object_header = ObjectHeader::from_bytes(&first)?;
        if object_header.version == crate::object::VERSION_V3 {
            // Stored offsets are authoritative only after the seek table in frame 0 authenticates.
            // For canonical 64 KiB v3 framing no target bytes have been fetched speculatively.
            return self
                .read_v3_payload_range(key, range, sfec_header, header_bytes, first, budget)
                .await;
        }
        if payload_len > crate::object::CLOUD_FRAGMENT_SIZE as u64 {
            return Err(crypto::CryptoError::from(SfecError::InvalidRange).into());
        }
        let payload_len = usize::try_from(payload_len).map_err(|_| invalid_range())?;
        validate_object_payload_size(&object_header, payload_len)?;

        let payload = if start == end {
            Bytes::new()
        } else if end <= first_end {
            first.slice(start as usize..end as usize)
        } else {
            let target = target_range.ok_or_else(invalid_range)?;
            let ciphertext = if merge_target {
                round2.slice(local(target.start)?..local(target.end)?.min(round2.len()))
            } else {
                match separate_target {
                    Some(read) => read,
                    None if deferred_target => budget.read_frames(key, target).await?,
                    None => return Err(invalid_range()),
                }
            };
            let remaining = self
                .decrypt_payload_range(key, header_bytes, ciphertext, remaining_start..end)
                .await?;
            if start >= first_end {
                remaining
            } else {
                let mut payload = Vec::with_capacity((end - start) as usize);
                payload.extend_from_slice(&first[start as usize..first_end as usize]);
                payload.extend_from_slice(&remaining);
                Bytes::from(payload)
            }
        };
        let stats = RemoteObjectReadStats {
            encrypted_bytes: budget.encrypted_bytes(),
            plaintext_bytes: payload.len() as u64,
        };
        Ok((payload, stats))
    }

    async fn read_v3_payload_range(
        &self,
        key: &str,
        range: Range<u64>,
        layout: SfecHeader,
        header_bytes: Bytes,
        first: Bytes,
        budget: &RangeDownloadBudget<'_>,
    ) -> DataResult<(Bytes, RemoteObjectReadStats)> {
        let table = crate::object::V3SeekTable::parse_from_plaintext(&first)?;
        if ObjectHeader::SIZE as u64 + table.compressed_size() as u64 != layout.plaintext_len() {
            return Err(crate::object::ObjectError::InvalidV3Format(
                "stored object length does not match SFEC plaintext length".into(),
            )
            .into());
        }
        let mapping = table.map_range(range);
        let mut stored = Vec::new();
        if let Some(needed) = &mapping.plaintext_range {
            let first_end = first.len() as u64;
            if needed.start < first_end {
                stored.extend_from_slice(
                    &first[needed.start as usize..needed.end.min(first_end) as usize],
                );
            }
            if needed.end > first_end {
                let remaining = needed.start.max(first_end)..needed.end;
                let ciphertext_range = layout
                    .ciphertext_range(remaining.clone())
                    .map_err(crypto::CryptoError::from)?;
                let ciphertext = budget.read_frames(key, ciphertext_range).await?;
                let plaintext = self
                    .decrypt_payload_range(key, header_bytes, ciphertext, remaining)
                    .await?;
                stored.extend_from_slice(&plaintext);
            }
        }
        let decode_start = std::time::Instant::now();
        let result = CODEC
            .scope(
                self.observations.clone(),
                crate::compression::decompress_v3_range(mapping, Bytes::from(stored)),
            )
            .await;
        self.record_decompression(decode_start.elapsed());
        let payload = result?;
        let stats = RemoteObjectReadStats {
            encrypted_bytes: budget.encrypted_bytes(),
            plaintext_bytes: payload.len() as u64,
        };
        Ok((payload, stats))
    }

    async fn decrypt_payload_range(
        &self,
        key: &str,
        header_bytes: Bytes,
        ciphertext: Buffer,
        range: Range<u64>,
    ) -> DataResult<Bytes> {
        let key = key.to_owned();
        let crypto = self.crypto.clone();
        CODEC
            .scope(
                self.observations.clone(),
                run_crypto_blocking(&CRYPTO_ADMISSION, 1, move |_| {
                    crypto
                        .cipher
                        .decrypt_range(header_bytes, ciphertext, &key, range)
                        .map_err(DataError::from)
                }),
            )
            .await
    }

    /// Delete a generic object from S3.
    pub async fn delete_object(&self, object_id: &str) -> DataResult<()> {
        let key = self.object_key(object_id);
        debug!("deleting object: {key}");
        self.delete_by_key(&key).await
    }

    /// Delete an object by an already-formatted storage key.
    pub async fn delete_by_key(&self, key: &str) -> DataResult<()> {
        self.validate_volume_key(key)?;
        debug!("deleting by key: {key}");
        self.op.delete(key).await?;
        Ok(())
    }

    /// Delete a Snapshot v2 artifact by its validated typed key.
    pub async fn delete_snapshot_artifact(&self, key: &SnapshotArtifactKey) -> DataResult<()> {
        self.delete_by_key(key.as_str()).await
    }

    /// Stream files below a validated storage prefix.
    ///
    /// Directory entries are skipped. Provider failures are yielded as
    /// [`DataError::OpenDal`] values and the stream then ends.
    pub async fn list_object_entries(
        &self,
        prefix: &str,
    ) -> DataResult<impl Stream<Item = DataResult<DataStoreObjectEntry>>> {
        self.validate_volume_prefix(prefix)?;
        let lister = self.op.lister_with(prefix).recursive(true).await?;

        Ok(lister.filter_map(|entry| {
            std::future::ready(match entry {
                Ok(entry) if entry.metadata().mode() == EntryMode::FILE => {
                    Some(Ok(DataStoreObjectEntry {
                        key: entry.path().to_owned(),
                        last_modified: entry.metadata().last_modified().map(Into::into),
                    }))
                }
                Ok(_) => None,
                Err(error) => Some(Err(DataError::from(error))),
            })
        }))
    }

    /// Stream Snapshot v2 artifacts below a validated typed snapshot prefix.
    pub async fn list_snapshot_artifacts(
        &self,
        prefix: &SnapshotArtifactPrefix,
    ) -> DataResult<impl Stream<Item = DataResult<DataStoreObjectEntry>>> {
        self.list_object_entries(prefix.as_str()).await
    }

    /// Check if the storage backend is accessible and the bucket exists.
    pub async fn check(&self) -> DataResult<()> {
        self.op.check().await.map_err(DataError::from)
    }

    /// Check if a specific path exists (can be used to check bucket access).
    pub async fn exists(&self, path: &str) -> DataResult<bool> {
        self.op.exists(path).await.map_err(DataError::from)
    }

    /// Return the bucket key for this volume's ownership marker (`<name>/.studiofs-volume`).
    pub fn volume_marker_key(&self) -> DataResult<String> {
        let name = self.volume_name.as_str();
        if name.is_empty()
            || matches!(name, "." | "..")
            || name.contains('/')
            || name.contains('\\')
        {
            return Err(DataError::InvalidObjectKey(self.volume_name.clone()));
        }
        Ok(format!("{name}/{VOLUME_MARKER_FILENAME}"))
    }

    /// Read `<name>/.studiofs-volume`, returning `Ok(None)` when absent.
    pub async fn read_volume_marker(&self) -> DataResult<Option<VolumeMarker>> {
        let key = self.volume_marker_key()?;
        // Stat first: S3 answers an over-long range with a short 206 body, which OpenDAL rejects.
        let len = match self.op.stat(&key).await {
            Ok(meta) => meta.content_length(),
            Err(err) if err.kind() == opendal::ErrorKind::NotFound => return Ok(None),
            Err(err) => return Err(DataError::from(err)),
        };
        if len > MAX_VOLUME_MARKER_BYTES {
            return Err(DataError::InvalidVolumeMarker(format!(
                "{key}: exceeds maximum size of {MAX_VOLUME_MARKER_BYTES} bytes"
            )));
        }
        let bytes = if len == 0 {
            bytes::Bytes::new()
        } else {
            match self.op.read_with(&key).range(0..len).await {
                Ok(buf) => buf.to_bytes(),
                Err(err) if err.kind() == opendal::ErrorKind::NotFound => return Ok(None),
                Err(err) => return Err(DataError::from(err)),
            }
        };
        if bytes.len() > MAX_VOLUME_MARKER_BYTES as usize {
            return Err(DataError::InvalidVolumeMarker(format!(
                "{key}: exceeds maximum size of {MAX_VOLUME_MARKER_BYTES} bytes"
            )));
        }
        let marker: VolumeMarker = serde_json::from_slice(&bytes)
            .map_err(|err| DataError::InvalidVolumeMarker(format!("{key}: {err}")))?;
        if !is_valid_volume_marker_uuid(&marker.uuid) {
            return Err(DataError::InvalidVolumeMarker(format!(
                "{key}: invalid volume uuid"
            )));
        }
        if !is_valid_volume_marker_name(&marker.name) || marker.name != self.volume_name {
            return Err(DataError::InvalidVolumeMarker(format!(
                "{key}: invalid volume name"
            )));
        }
        Ok(Some(marker))
    }

    /// Atomically claim `<name>/.studiofs-volume` with a conditional create
    /// (`if_not_exists(true)`).
    ///
    /// If the conditional create loses a race (condition failed), reads the
    /// existing marker back and compares UUIDs to distinguish
    /// [`VolumeMarkerClaim::AlreadyOurs`] from [`VolumeMarkerClaim::Foreign`].
    pub async fn claim_volume_marker(
        &self,
        backend: VolumeMarkerBackend,
    ) -> DataResult<VolumeMarkerClaim> {
        let key = self.volume_marker_key()?;
        if !is_valid_volume_marker_uuid(&self.config.volume_uuid) {
            return Err(DataError::InvalidVolumeMarker(
                "cannot claim volume marker with invalid uuid".to_owned(),
            ));
        }
        if !is_valid_volume_marker_name(&self.volume_name) {
            return Err(DataError::InvalidVolumeMarker(
                "cannot claim volume marker with invalid volume name".to_owned(),
            ));
        }
        let marker = VolumeMarker {
            uuid: self.config.volume_uuid.clone(),
            name: self.volume_name.clone(),
            backend,
        };
        let payload = serde_json::to_vec(&marker)
            .map_err(|err| DataError::InvalidVolumeMarker(format!("serialize marker: {err}")))?;

        for attempt in 0..2 {
            match self
                .op
                .write_with(&key, payload.clone())
                .if_not_exists(true)
                .await
            {
                Ok(_) => return Ok(VolumeMarkerClaim::Claimed(marker)),
                Err(err)
                    if matches!(
                        err.kind(),
                        opendal::ErrorKind::ConditionNotMatch
                            | opendal::ErrorKind::AlreadyExists
                            | opendal::ErrorKind::Conflict
                    ) =>
                {
                    match self.read_volume_marker().await? {
                        Some(existing) if existing.uuid == self.config.volume_uuid => {
                            return Ok(VolumeMarkerClaim::AlreadyOurs(existing));
                        }
                        Some(existing) => return Ok(VolumeMarkerClaim::Foreign(existing)),
                        None if attempt == 0 => continue,
                        None => {
                            return Err(DataError::Storage(
                                "volume ownership marker vanished during claim; retry".to_owned(),
                            ));
                        }
                    }
                }
                Err(err) => return Err(DataError::from(err)),
            }
        }
        Err(DataError::Storage(
            "volume ownership marker claim did not settle; retry".to_owned(),
        ))
    }

    /// Verify an existing `<name>/.studiofs-volume` marker or atomically claim
    /// it when absent (used by writable mount, janitor, destroy, and `umeta`).
    pub async fn ensure_volume_marker(
        &self,
        backend: VolumeMarkerBackend,
    ) -> DataResult<VolumeMarkerClaim> {
        if let Some(existing) = self.read_volume_marker().await? {
            return if existing.uuid == self.config.volume_uuid {
                Ok(VolumeMarkerClaim::AlreadyOurs(existing))
            } else {
                Ok(VolumeMarkerClaim::Foreign(existing))
            };
        }
        self.claim_volume_marker(backend).await
    }

    /// Delete `<name>/.studiofs-volume` (called last during full destroy).
    pub async fn delete_volume_marker(&self) -> DataResult<()> {
        let key = self.volume_marker_key()?;
        self.op.delete(&key).await?;
        Ok(())
    }

    /// Delete this volume's payload and metadata artifacts under its configured
    /// `data_prefix` (normally [`canonical_data_prefix`]).
    ///
    /// Leaves `<volume_name>/.studiofs-volume` and sibling prefixes untouched. Refuses without deleting if
    /// `data_prefix` is empty, root (`/`), contains traversal segments, or
    /// equals `<volume_name>/`.
    pub async fn delete_volume_data(&self) -> DataResult<()> {
        let prefix = &self.config.data_prefix;
        let volume_root = format!("{}/", self.volume_name);
        if prefix.is_empty()
            || prefix == "/"
            || prefix == &volume_root
            || !prefix.ends_with('/')
            || prefix.contains('\\')
            || prefix
                .split('/')
                .any(|segment| matches!(segment, "." | ".."))
        {
            return Err(DataError::InvalidObjectKey(prefix.clone()));
        }
        self.delete_all_under(prefix).await
    }

    async fn delete_all_under(&self, prefix: &str) -> DataResult<()> {
        info!("deleting all objects with prefix: {}", prefix);

        // S3 prefixes need not be objects; remove_all's preliminary stat is unnecessary.
        let objects = self.op.lister_with(prefix).recursive(true).await?;
        self.op.delete_try_stream(objects).await?;

        Ok(())
    }

    fn validate_volume_key(&self, key: &str) -> DataResult<()> {
        self.validate_volume_path(key, false)
    }

    fn validate_volume_prefix(&self, prefix: &str) -> DataResult<()> {
        self.validate_volume_path(prefix, true)
    }

    fn validate_volume_path(&self, key: &str, allow_prefix: bool) -> DataResult<()> {
        let volume_prefix = &self.config.data_prefix;
        let Some(relative_key) = key.strip_prefix(volume_prefix.as_str()) else {
            return Err(DataError::InvalidObjectKey(key.to_owned()));
        };
        if (!allow_prefix && relative_key.is_empty())
            || key.contains('\\')
            || relative_key
                .split('/')
                .any(|segment| matches!(segment, "." | ".."))
        {
            return Err(DataError::InvalidObjectKey(key.to_owned()));
        }
        Ok(())
    }

    async fn encrypt_payload(&self, key: &str, plaintext: Buffer) -> DataResult<Buffer> {
        let key = key.to_string();
        let crypto = self.crypto.clone();
        let max_workers = crypto_worker_hint(plaintext.len());
        CODEC
            .scope(
                self.observations.clone(),
                run_crypto_blocking(&CRYPTO_ADMISSION, max_workers, move |workers| {
                    crypto
                        .cipher
                        .encrypt_object(
                            plaintext,
                            &key,
                            crypto.key_id,
                            crypto::DEFAULT_ENCRYPTION_FRAME_SIZE as u32,
                            workers,
                        )
                        .map_err(DataError::from)
                }),
            )
            .await
    }

    async fn decrypt_payload(&self, key: &str, ciphertext: Buffer) -> DataResult<Buffer> {
        let key = key.to_string();
        let crypto = self.crypto.clone();
        let max_workers = decrypt_worker_hint(&ciphertext);
        CODEC
            .scope(
                self.observations.clone(),
                run_crypto_blocking(&CRYPTO_ADMISSION, max_workers, move |workers| {
                    let plaintext = crypto.cipher.decrypt_object(ciphertext, &key, workers)?;
                    Ok(Buffer::from(plaintext))
                }),
            )
            .await
    }
}

fn seal_stfs_buffer_blocking(
    crypto: &DataStoreCryptoRuntime,
    key: &str,
    stfs_buf: Buffer,
    logical_len: usize,
    frame_size: usize,
    admission: &Semaphore,
    #[cfg(test)] before_seal: impl FnOnce(),
) -> DataResult<PreparedPayload> {
    let plaintext_len = stfs_buf.len();
    let mut header_bytes = [0u8; ObjectHeader::SIZE];
    stfs_buf
        .slice(..ObjectHeader::SIZE)
        .copy_to_slice(&mut header_bytes);
    let payload_xxh64 = ObjectHeader::from_bytes(&header_bytes)?.checksum;

    let mut hasher = Sha256::new();
    for chunk in stfs_buf.clone() {
        hasher.update(&chunk);
    }
    let stfs_sha256: [u8; 32] = hasher.finalize().into();

    let frame_size = u32::try_from(frame_size)
        .map_err(|_| crypto::CryptoError::from(SfecError::InvalidFrameSize(u32::MAX)))?;
    let frames = plaintext_len.div_ceil(frame_size.max(1) as usize);
    let encrypted = with_idle_workers(admission, frames, |workers| {
        #[cfg(test)]
        before_seal();
        crypto
            .cipher
            .encrypt_object(stfs_buf, key, crypto.key_id, frame_size, workers)
    })?;

    Ok(PreparedPayload {
        encrypted,
        plaintext_len,
        logical_len,
        stfs_sha256,
        payload_xxh64,
        // Only `prepare_payload_with_policy` knows the outcome; v2 seals share this path.
        compression_outcome: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::envelope::SFEC_MAGIC;
    use crate::object::{MAGIC as STFS_MAGIC, create_object_buffer, read_object};
    use bytes::Bytes;
    use futures::StreamExt;
    use opendal::raw::{
        Layer, OpCopy, OpCreateDir, OpList, OpPresign, OpRead, OpRename, OpStat, OpWrite,
        RpCreateDir, RpPresign, RpRead, RpRename, RpStat, Service, ServiceInfo, Servicer, oio,
    };
    use opendal::services::Memory;
    use opendal::{BytesRange, Capability, MetadataBuilder};
    use reqsign_core::hash::{hex_hmac_sha256, hex_sha256, hmac_sha256};
    use std::io::{Read, Write};
    use std::net::TcpListener;
    use std::thread;
    use studiofs_meta::EncryptionConfig;

    #[test]
    fn crypto_worker_hint_counts_partial_final_frame() {
        assert_eq!(crypto_worker_hint(0), 1);
        assert_eq!(crypto_worker_hint(DEFAULT_SFEC_FRAME_SIZE), 1);
        assert_eq!(crypto_worker_hint(DEFAULT_SFEC_FRAME_SIZE + 1), 2);
    }

    #[test]
    fn decrypt_worker_hint_uses_validated_frame_geometry() {
        let config = encrypted_test_config();
        let crypto = config.crypto.to_runtime(&config.volume_uuid).unwrap();
        for (size, count) in [(SMALL_SFEC_FRAME_SIZE, 17), (DEFAULT_SFEC_FRAME_SIZE, 2)] {
            let sealed = crypto
                .cipher
                .encrypt_object(
                    Bytes::from(vec![7; DEFAULT_SFEC_FRAME_SIZE + 1]),
                    "geometry",
                    crypto.key_id,
                    size as u32,
                    1,
                )
                .unwrap();
            assert_eq!(decrypt_worker_hint(&sealed), count);
            assert_eq!(decrypt_worker_hint(&sealed.slice(..sealed.len() - 1)), 1);
        }
        assert_eq!(decrypt_worker_hint(&Buffer::new()), 1);
    }

    #[test]
    fn credential_holder_replaces_pair_atomically_and_redacts_debug() {
        let holder = S3CredentialHolder::new("access-a".into(), "secret-a".into());
        let debug = format!("{holder:?}");
        assert!(!debug.contains("access-a"));
        assert!(!debug.contains("secret-a"));
        let barrier = Arc::new(std::sync::Barrier::new(2));
        let writer_holder = holder.clone();
        let writer_barrier = barrier.clone();
        let writer = thread::spawn(move || {
            writer_barrier.wait();
            for index in 0..2_000 {
                let suffix = if index % 2 == 0 { "a" } else { "b" };
                writer_holder.replace(format!("access-{suffix}"), format!("secret-{suffix}"));
            }
        });
        barrier.wait();
        for _ in 0..2_000 {
            let (access, secret) = holder.snapshot();
            assert!(
                (access == "access-a" && secret == "secret-a")
                    || (access == "access-b" && secret == "secret-b")
            );
        }
        writer.join().unwrap();
    }

    #[test]
    fn datastore_rejects_s3_express_directory_buckets_at_build_time() {
        let mut config = encrypted_test_config();
        config.bucket = "example--usw2-az1--x-s3".into();
        config.endpoint =
            "https://example--usw2-az1--x-s3.s3express-usw2-az1.us-west-2.amazonaws.com".into();
        config.region = "us-west-2".into();
        for credentials in [
            None,
            Some(S3CredentialHolder::new("key".into(), "secret".into())),
        ] {
            config.rotating_credentials = credentials;
            let error = DataStore::new(&config)
                .err()
                .expect("directory bucket must be rejected");
            assert!(
                matches!(&error, DataError::OpenDal(error) if error.kind() == opendal::ErrorKind::ConfigInvalid)
            );
            assert!(error.to_string().contains("S3 Express directory buckets"));
        }
    }

    #[tokio::test]
    async fn datastore_signs_with_replaced_credentials_without_rebuild() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let (in_flight, signed) = tokio::sync::oneshot::channel();
        let server = thread::spawn(move || {
            let response =
                b"HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            let mut in_flight = Some(in_flight);
            let mut pending = None;
            let mut requests = Vec::new();
            for index in 0..7 {
                let (mut stream, _) = listener.accept().unwrap();
                stream
                    .set_read_timeout(Some(Duration::from_secs(5)))
                    .unwrap();
                let mut request = Vec::new();
                let mut chunk = [0; 1024];
                loop {
                    let read = stream.read(&mut chunk).unwrap();
                    if read == 0 {
                        break;
                    }
                    request.extend_from_slice(&chunk[..read]);
                    if request.windows(4).any(|part| part == b"\r\n\r\n") {
                        break;
                    }
                }
                requests.push(String::from_utf8(request).unwrap());
                if index == 3 {
                    pending = Some(stream);
                    in_flight.take().unwrap().send(()).unwrap();
                } else {
                    stream.write_all(response).unwrap();
                }
            }
            pending.unwrap().write_all(response).unwrap();
            requests
        });

        let mut config = encrypted_test_config();
        config.endpoint = endpoint;
        let holder = S3CredentialHolder::new("old-access".into(), "old-secret".into());
        config.rotating_credentials = Some(holder.clone());
        let debug_config = format!("{config:?}");
        assert!(!debug_config.contains("old-secret"));
        assert!(!debug_config.contains("new-secret"));
        let store = DataStore::new(&config).unwrap();
        let read = store.clone_for_reads().unwrap();
        let write = store.clone_for_writes().unwrap();
        let key = "unit-volume/objects/item";
        for profile in [&store, &read, &write] {
            assert!(!profile.exists(key).await.unwrap());
        }
        let rotate = async {
            tokio::time::timeout(Duration::from_secs(5), signed)
                .await
                .unwrap()
                .unwrap();
            // Keep the ID to make the regression depend on the replacement secret.
            holder.replace("old-access".into(), "new-secret".into());
            for profile in [&store, &read, &write] {
                assert!(!profile.exists(key).await.unwrap());
            }
        };
        let (old_request, ()) = tokio::join!(store.exists(key), rotate);
        assert!(!old_request.unwrap());
        let requests = server.join().unwrap();
        assert_eq!(requests.len(), 7);
        for (index, request) in requests.iter().enumerate() {
            let secret = if index < 4 {
                "old-secret"
            } else {
                "new-secret"
            };
            assert_wire_signature(request, &config.region, secret);
        }
    }

    fn assert_wire_signature(request: &str, region: &str, secret: &str) {
        use std::fmt::Write as _;

        let mut lines = request.lines();
        let mut request_line = lines.next().unwrap().split_ascii_whitespace();
        let method = request_line.next().unwrap();
        let path = request_line.next().unwrap();
        let headers: http::HeaderMap<_> = lines
            .take_while(|line| !line.is_empty())
            .map(|line| {
                let (name, value) = line.split_once(':').unwrap();
                (
                    http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                    http::HeaderValue::from_str(value.trim()).unwrap(),
                )
            })
            .collect();
        let authorization = headers[http::header::AUTHORIZATION].to_str().unwrap();
        let (credential, signed_headers) = authorization.split_once(", SignedHeaders=").unwrap();
        let (signed_headers, signature) = signed_headers.split_once(", Signature=").unwrap();
        let date = headers["x-amz-date"].to_str().unwrap();
        let day = &date[..8];
        let scope = format!("{day}/{region}/s3/aws4_request");
        assert_eq!(
            credential,
            format!("AWS4-HMAC-SHA256 Credential=old-access/{scope}")
        );
        // This fixture uses a literal S3 path with no query or escaping.
        assert_eq!(method, "HEAD");
        assert!(!path.contains(['?', '%']));
        let mut canonical = format!("{method}\n{path}\n\n");
        for name in signed_headers.split(';') {
            writeln!(canonical, "{name}:{}", headers[name].to_str().unwrap()).unwrap();
        }
        let payload_hash = headers["x-amz-content-sha256"].to_str().unwrap();
        write!(canonical, "\n{signed_headers}\n{payload_hash}").unwrap();
        let request_hash = hex_sha256(canonical.as_bytes());
        let to_sign = format!("AWS4-HMAC-SHA256\n{date}\n{scope}\n{request_hash}");
        let date_key = hmac_sha256(format!("AWS4{secret}").as_bytes(), day.as_bytes());
        let region_key = hmac_sha256(&date_key, region.as_bytes());
        let service_key = hmac_sha256(&region_key, b"s3");
        let signing_key = hmac_sha256(&service_key, b"aws4_request");
        assert!(
            hex_hmac_sha256(&signing_key, to_sign.as_bytes()) == signature,
            "request was not signed with the expected credential pair"
        );
        assert!(!authorization.contains("old-secret"));
        assert!(!authorization.contains("new-secret"));
    }

    #[tokio::test]
    async fn default_profile_retries_only_unclassified_s3_conflicts() {
        for (body, conditional, retry) in [
            ("", false, true),
            ("", true, false),
            ("<Error><Code>VendorConflict</Code></Error>", false, true),
            (
                "<Error><Code>BucketAlreadyExists</Code></Error>",
                false,
                false,
            ),
            ("<Error><Code>NoSuchBucket</Code></Error>", false, false),
            (
                "<Error><Code>ConditionalRequestConflict</Code></Error>",
                false,
                false,
            ),
        ] {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let mut config = encrypted_test_config();
            config.endpoint = format!("http://{}", listener.local_addr().unwrap());
            let store = DataStore::new(&config).unwrap();
            let first = format!(
                "HTTP/1.1 409 Conflict\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
                body.len()
            );
            let server = tokio::spawn(async move {
                use tokio::io::{AsyncReadExt, AsyncWriteExt};

                let mut requests = 0;
                loop {
                    let (mut stream, _) = listener.accept().await.unwrap();
                    let mut request = Vec::new();
                    while !request.ends_with(b"\r\n\r\n") {
                        request.push(stream.read_u8().await.unwrap());
                    }
                    let response = if requests == 0 {
                        first.as_bytes()
                    } else {
                        b"HTTP/1.1 200 OK\r\nContent-Length: 2\r\nConnection: close\r\n\r\nok"
                    };
                    stream.write_all(response).await.unwrap();
                    requests += 1;
                }
            });

            let result = tokio::time::timeout(Duration::from_secs(5), async {
                let read = store.op.read_with("key");
                if conditional {
                    read.if_match("\"etag\"").await
                } else {
                    read.await
                }
            })
            .await
            .unwrap();
            server.abort();
            let _ = server.await;
            let observations = store.observations.snapshot();
            assert_eq!(observations["http_get_attempts"], if retry { 2 } else { 1 });
            assert_eq!(
                observations["http_get_body_bytes"],
                body.len() as u64 + if retry { 2 } else { 0 }
            );
            if retry {
                assert_eq!(result.unwrap().to_bytes(), "ok", "{body}");
            } else {
                assert!(result.is_err(), "{body}");
            }
        }
    }

    #[derive(Debug, Clone)]
    struct FullPayloadLayer {
        body: Bytes,
        advertised_size: Option<u64>,
        consumed: Arc<std::sync::atomic::AtomicUsize>,
    }

    struct FullPayloadReader {
        body: Bytes,
        consumed: Arc<std::sync::atomic::AtomicUsize>,
    }

    impl oio::ReadStream for FullPayloadReader {
        async fn read(&mut self) -> opendal::Result<Buffer> {
            let chunk = self.body.split_to(self.body.len().min(17));
            self.consumed
                .fetch_add(chunk.len(), std::sync::atomic::Ordering::SeqCst);
            Ok(chunk.into())
        }
    }

    impl oio::Read for FullPayloadLayer {
        async fn open(
            &self,
            _: BytesRange,
        ) -> opendal::Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            let response = self.advertised_size.map_or_else(RpRead::default, |size| {
                RpRead::new(MetadataBuilder::file(size).build())
            });
            Ok((
                response,
                Box::new(FullPayloadReader {
                    body: self.body.clone(),
                    consumed: self.consumed.clone(),
                }),
            ))
        }

        async fn read(&self, range: BytesRange) -> opendal::Result<(RpRead, Buffer)> {
            let (response, mut stream) = self.open(range).await?;
            Ok((response, stream.read_all_dyn().await?))
        }
    }

    #[derive(Debug, Clone)]
    enum TestLayer {
        FullPayload(FullPayloadLayer),
        ReadCounter(Arc<std::sync::atomic::AtomicUsize>),
        InFlightRead(Arc<InFlightReads>),
        FailingList,
        PrefixStatFailure,
        LoseConditionalWrite(opendal::ErrorKind),
    }

    impl Layer for TestLayer {
        fn apply_service(&self, inner: Servicer) -> Servicer {
            Arc::new(TestService {
                inner,
                mode: self.clone(),
            })
        }
    }

    #[derive(Debug)]
    struct TestService {
        inner: Servicer,
        mode: TestLayer,
    }

    impl Service for TestService {
        type Reader = oio::Reader;
        type Writer = oio::Writer;
        type Lister = oio::Lister;
        type Deleter = oio::Deleter;
        type Copier = oio::Copier;
        type Composer = oio::Composer;

        fn info(&self) -> ServiceInfo {
            self.inner.info()
        }
        fn capability(&self) -> Capability {
            self.inner.capability()
        }

        async fn create_dir(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpCreateDir,
        ) -> opendal::Result<RpCreateDir> {
            self.inner.create_dir(ctx, path, args).await
        }

        async fn stat(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpStat,
        ) -> opendal::Result<RpStat> {
            if matches!(self.mode, TestLayer::PrefixStatFailure) {
                return Err(opendal::Error::new(
                    opendal::ErrorKind::Unexpected,
                    "prefix stat timed out",
                ));
            }
            self.inner.stat(ctx, path, args).await
        }

        fn read(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpRead,
        ) -> opendal::Result<Self::Reader> {
            match &self.mode {
                TestLayer::FullPayload(response) => Ok(Box::new(response.clone())),
                TestLayer::ReadCounter(reads) => {
                    reads.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                    self.inner.read(ctx, path, args)
                }
                TestLayer::InFlightRead(reads) => Ok(Box::new(InFlightReader {
                    inner: self.inner.read(ctx, path, args)?,
                    reads: reads.clone(),
                })),
                _ => self.inner.read(ctx, path, args),
            }
        }

        fn write(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpWrite,
        ) -> opendal::Result<Self::Writer> {
            if let TestLayer::LoseConditionalWrite(kind) = self.mode
                && args.if_not_exists()
            {
                return Err(opendal::Error::new(
                    kind,
                    "simulated conditional create race loss",
                ));
            }
            self.inner.write(ctx, path, args)
        }

        fn list(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpList,
        ) -> opendal::Result<Self::Lister> {
            if matches!(self.mode, TestLayer::FailingList) {
                return Ok(Box::new(FailingLister));
            }
            self.inner.list(ctx, path, args)
        }

        fn delete(&self, ctx: &OperationContext) -> opendal::Result<Self::Deleter> {
            self.inner.delete(ctx)
        }

        fn copy(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpCopy,
        ) -> opendal::Result<Self::Copier> {
            self.inner.copy(ctx, from, to, args)
        }

        async fn rename(
            &self,
            ctx: &OperationContext,
            from: &str,
            to: &str,
            args: OpRename,
        ) -> opendal::Result<RpRename> {
            self.inner.rename(ctx, from, to, args).await
        }

        async fn presign(
            &self,
            ctx: &OperationContext,
            path: &str,
            args: OpPresign,
        ) -> opendal::Result<RpPresign> {
            self.inner.presign(ctx, path, args).await
        }
    }

    #[tokio::test]
    async fn full_payload_stops_consuming_oversized_response_despite_advertised_size() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let config = encrypted_test_config();
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();
        let key = "unit-volume/objects/full-payload-oversized";
        store
            .put_by_key(key, Bytes::from_static(b"valid plaintext"))
            .await
            .unwrap();
        let encrypted = raw.read(key).await.unwrap().to_bytes();
        let accepted_len = encrypted.len();
        let consumed = Arc::new(AtomicUsize::new(0));
        let segmented = raw.clone().layer(TestLayer::FullPayload(FullPayloadLayer {
            body: encrypted.clone(),
            advertised_size: Some(accepted_len as u64),
            consumed: consumed.clone(),
        }));
        let segmented = DataStore::with_operator_for_test(&config, segmented).unwrap();
        let (plaintext, stats) = segmented.get_payload_by_key_with_stats(key).await.unwrap();
        assert_eq!(plaintext.to_bytes(), Bytes::from_static(b"valid plaintext"));
        assert_eq!(stats.encrypted_bytes, accepted_len as u64);
        assert_eq!(consumed.load(Ordering::SeqCst), accepted_len);
        let mut oversized = encrypted.to_vec();
        oversized.resize(accepted_len + 1024 * 1024, 0);
        for advertised_size in [
            None,
            Some(accepted_len as u64),
            Some(oversized.len() as u64),
        ] {
            let consumed = Arc::new(AtomicUsize::new(0));
            let fake = raw.clone().layer(TestLayer::FullPayload(FullPayloadLayer {
                body: Bytes::copy_from_slice(&oversized),
                advertised_size,
                consumed: consumed.clone(),
            }));
            let store = DataStore::with_operator_for_test(&config, fake).unwrap();
            let error = store.get_payload_by_key_with_stats(key).await.unwrap_err();
            assert!(matches!(error, DataError::Crypto(_)));
            assert!(!error.is_retryable());
            let actual = consumed.load(Ordering::SeqCst);
            assert!(
                actual <= accepted_len + 17,
                "consumed {actual} of {} bytes",
                oversized.len()
            );
            assert!(actual < oversized.len());
        }
    }

    #[tokio::test]
    async fn full_payload_round_trips_supported_fragment_boundary() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "unit-volume/objects/full-payload-boundary";
        for size in [0, crate::object::CLOUD_FRAGMENT_SIZE] {
            let payload = Bytes::from(vec![0x5a; size]);
            let object = create_object_buffer(payload.clone()).unwrap();
            let plaintext_len = object.len();
            let write_stats = store.put_by_key_with_stats(key, object).await.unwrap();
            let (object, stats) = store.get_payload_by_key_with_stats(key).await.unwrap();
            let observations = store.observations.snapshot();
            assert!(observations["codec_jobs"] >= 2);
            assert!(observations["codec_compute_ns"] > 0);
            assert_eq!(read_object(object).unwrap(), payload);
            assert_eq!(stats.encrypted_bytes, write_stats.encrypted_bytes);
            assert_eq!(stats.plaintext_bytes, plaintext_len as u64);
        }
    }

    #[tokio::test]
    async fn full_payload_rejects_excessive_geometry_but_snapshot_keeps_generic_allowance() {
        use std::sync::atomic::{AtomicUsize, Ordering};
        use studiofs_meta::snapshot::SnapshotId;

        let config = encrypted_test_config();
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();
        let key = SnapshotArtifactKey::final_artifact(
            &config.data_prefix,
            7,
            &config.volume_uuid,
            &SnapshotId::parse("unit-volume.2026-10-16T12-00-00.000Z").unwrap(),
        )
        .unwrap();
        let payload = Bytes::from(vec![
            0x5a;
            crate::object::MAX_REGULAR_OBJECT_PLAINTEXT_LEN + 1
        ]);
        store
            .put_snapshot_artifact(&key, payload.clone())
            .await
            .unwrap();
        assert_eq!(
            store.get_snapshot_artifact(&key).await.unwrap().to_bytes(),
            payload
        );
        let encrypted = raw.read(key.as_str()).await.unwrap().to_bytes();
        let consumed = Arc::new(AtomicUsize::new(0));
        let fake = raw.layer(TestLayer::FullPayload(FullPayloadLayer {
            body: encrypted.clone(),
            advertised_size: Some(40),
            consumed: consumed.clone(),
        }));
        let store = DataStore::with_operator_for_test(&config, fake).unwrap();
        let error = store
            .get_payload_by_key_with_stats(key.as_str())
            .await
            .unwrap_err();
        assert!(matches!(
            error,
            DataError::Crypto(crypto::CryptoError::ObjectLengthOverflow)
        ));
        assert!(!error.is_retryable());
        assert_eq!(consumed.load(Ordering::SeqCst), 51);
        assert!(consumed.load(Ordering::SeqCst) < encrypted.len());
    }

    #[tokio::test]
    async fn full_payload_reads_v3_with_64k_and_1m_sfec_frames_and_enforces_bound() {
        use crate::compression::{EncodedFragment, compress_fragment, decode_object_with_checksum};
        use crate::envelope::{DEFAULT_SFEC_FRAME_SIZE, SMALL_SFEC_FRAME_SIZE};
        use crate::object::{
            CLOUD_FRAGMENT_SIZE, CompressionCodec, DEFAULT_V3_CHUNK_SIZE,
            MAX_REGULAR_OBJECT_PLAINTEXT_LEN, MIN_V3_CHUNK_LOG2, ObjectError, ObjectFlags,
            V3EncodedChunk, create_v3_object_buffer,
        };
        use std::sync::atomic::{AtomicUsize, Ordering};
        use studiofs_meta::trash::CompressionPolicy;
        use xxhash_rust::xxh64::xxh64;

        const STFS_V3_BASELINE_FIXTURE: &[u8] =
            include_bytes!("../tests/fixtures/stfs-v3-mixed.bin");

        let config = encrypted_test_config();
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();
        let cipher = ObjectCipher::new(
            &VolumeMasterKey::from_bytes(config.crypto.encryption.volume_master_key),
            &config.volume_uuid,
        )
        .unwrap();

        // 1. Pinned v3 baseline fixture sealed with both 64 KiB and 1 MiB SFEC frames.
        let mut expected_fixture = vec![0x42u8; DEFAULT_V3_CHUNK_SIZE];
        expected_fixture.extend_from_slice(b"v3 raw tail chunk");
        let fixture_xxh64 = xxh64(&expected_fixture, 0);

        for frame_size in [SMALL_SFEC_FRAME_SIZE as u32, DEFAULT_SFEC_FRAME_SIZE as u32] {
            let key = format!("unit-volume/objects/v3-fixture-{frame_size}");
            let sealed = cipher
                .encrypt_object(
                    Bytes::from_static(STFS_V3_BASELINE_FIXTURE),
                    &key,
                    config.crypto.encryption.active_key_id,
                    frame_size,
                    1,
                )
                .unwrap();
            let encrypted_len = sealed.len() as u64;
            raw.write(&key, sealed).await.unwrap();

            let (stfs_buf, stats) = store.get_payload_by_key_with_stats(&key).await.unwrap();
            assert_eq!(stats.encrypted_bytes, encrypted_len);
            assert_eq!(stats.plaintext_bytes, STFS_V3_BASELINE_FIXTURE.len() as u64);
            let (decoded, checksum) = decode_object_with_checksum(stfs_buf).await.unwrap();
            assert_eq!(decoded.as_ref(), expected_fixture.as_slice());
            assert_eq!(checksum, fixture_xxh64);
        }

        // 2. Encoder-generated v3 object sealed with 64 KiB SFEC frames.
        let generated_payload = Bytes::from(
            b"def Xform \"hero_asset\" { double3 translate = (1.0, 2.0, 3.0) }\n".repeat(4096),
        );
        let compressed =
            compress_fragment(generated_payload.clone(), CompressionPolicy::zstd_default())
                .await
                .unwrap();
        let EncodedFragment::V3(v3_buf) = compressed.fragment else {
            panic!("expected v3 encoded fragment");
        };
        let v3_bytes = v3_buf.to_bytes();
        let gen_key = "unit-volume/objects/v3-generated-64k";
        let sealed_gen = cipher
            .encrypt_object(
                v3_bytes.clone(),
                gen_key,
                config.crypto.encryption.active_key_id,
                SMALL_SFEC_FRAME_SIZE as u32,
                1,
            )
            .unwrap();
        raw.write(gen_key, sealed_gen).await.unwrap();
        let (stfs_buf, _) = store.get_payload_by_key_with_stats(gen_key).await.unwrap();
        let (decoded_gen, checksum_gen) = decode_object_with_checksum(stfs_buf).await.unwrap();
        assert_eq!(decoded_gen, generated_payload);
        assert_eq!(checksum_gen, xxh64(generated_payload.as_ref(), 0));

        // 3. Forged v3 object: SFEC frames authenticate with test key, but STFS XXH64 fails.
        let mut forged_v3 = v3_bytes.to_vec();
        forged_v3[16] ^= 0x01; // flip checksum bit
        let forged_key = "unit-volume/objects/v3-forged-checksum";
        let sealed_forged = cipher
            .encrypt_object(
                Bytes::from(forged_v3),
                forged_key,
                config.crypto.encryption.active_key_id,
                SMALL_SFEC_FRAME_SIZE as u32,
                1,
            )
            .unwrap();
        raw.write(forged_key, sealed_forged).await.unwrap();
        let (stfs_forged, _) = store
            .get_payload_by_key_with_stats(forged_key)
            .await
            .unwrap();
        let err = decode_object_with_checksum(stfs_forged).await.unwrap_err();
        assert!(
            matches!(err, DataError::Object(ObjectError::ChecksumMismatch { .. })),
            "expected ChecksumMismatch corruption, got {err:?}"
        );

        // 4. Max-size v3 object (4 MiB all-raw chunks with largest seek table) sealed in 64 KiB
        // SFEC frames fits the full-fetch bound (including seek table and 64 KiB frame tags),
        // while trailing bytes past that bound are rejected before consuming the excess.
        let chunk_size = 1usize << MIN_V3_CHUNK_LOG2;
        let chunk_count = CLOUD_FRAGMENT_SIZE / chunk_size;
        let max_payload = Bytes::from(vec![0x3Cu8; CLOUD_FRAGMENT_SIZE]);
        let raw_chunks = (0..chunk_count)
            .map(|i| V3EncodedChunk::Raw(max_payload.slice(i * chunk_size..(i + 1) * chunk_size)))
            .collect();
        let max_v3 = create_v3_object_buffer(
            CLOUD_FRAGMENT_SIZE as u32,
            xxh64(max_payload.as_ref(), 0),
            CompressionCodec::Zstd,
            MIN_V3_CHUNK_LOG2,
            ObjectFlags::empty(),
            raw_chunks,
        )
        .unwrap();
        assert_eq!(max_v3.len(), MAX_REGULAR_OBJECT_PLAINTEXT_LEN);
        let max_key = "unit-volume/objects/v3-max-64k";
        let sealed_max = cipher
            .encrypt_object(
                max_v3,
                max_key,
                config.crypto.encryption.active_key_id,
                SMALL_SFEC_FRAME_SIZE as u32,
                1,
            )
            .unwrap()
            .to_bytes();
        raw.write(max_key, sealed_max.clone()).await.unwrap();
        let (stfs_max, stats_max) = store.get_payload_by_key_with_stats(max_key).await.unwrap();
        assert_eq!(
            stats_max.plaintext_bytes,
            MAX_REGULAR_OBJECT_PLAINTEXT_LEN as u64
        );
        assert_eq!(stats_max.encrypted_bytes, sealed_max.len() as u64);
        let (decoded_max, _) = decode_object_with_checksum(stfs_max).await.unwrap();
        assert_eq!(decoded_max, max_payload);

        let mut trailing = sealed_max.to_vec();
        trailing.resize(sealed_max.len() + 256 * 1024, 0);
        let consumed = Arc::new(AtomicUsize::new(0));
        let fake = raw.clone().layer(TestLayer::FullPayload(FullPayloadLayer {
            body: Bytes::from(trailing.clone()),
            advertised_size: Some(trailing.len() as u64),
            consumed: consumed.clone(),
        }));
        let bounded_store = DataStore::with_operator_for_test(&config, fake).unwrap();
        let err = bounded_store
            .get_payload_by_key_with_stats(max_key)
            .await
            .unwrap_err();
        assert!(matches!(err, DataError::Crypto(_)));
        assert!(!err.is_retryable());
        assert!(consumed.load(Ordering::SeqCst) <= sealed_max.len() + 17);
        assert!(consumed.load(Ordering::SeqCst) < trailing.len());
    }

    #[tokio::test]
    async fn payload_range_v3_reads_only_selected_chunks_with_three_requests() {
        use crate::object::{CLOUD_FRAGMENT_SIZE, DEFAULT_V3_CHUNK_SIZE};
        use std::sync::atomic::{AtomicUsize, Ordering};

        let reads = Arc::new(AtomicUsize::new(0));
        let raw = Operator::new(Memory::default())
            .unwrap()
            .layer(TestLayer::ReadCounter(reads.clone()));
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "unit-volume/objects/v3-range";
        // Half of every chunk repeats, giving compression while retaining multiple SFEC frames.
        let mut seed = 17u64;
        let mut data = vec![0; CLOUD_FRAGMENT_SIZE];
        for chunk in data.chunks_mut(DEFAULT_V3_CHUNK_SIZE) {
            for byte in &mut chunk[..DEFAULT_V3_CHUNK_SIZE / 2] {
                seed ^= seed << 13;
                seed ^= seed >> 7;
                seed ^= seed << 17;
                *byte = seed as u8;
            }
        }
        // Keep the initial probe compressible and force one mixed raw chunk.
        data[..DEFAULT_V3_CHUNK_SIZE].fill(42);
        for byte in &mut data[16 * DEFAULT_V3_CHUNK_SIZE..17 * DEFAULT_V3_CHUNK_SIZE] {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            *byte = seed as u8;
        }
        let payload = Bytes::from(data);
        let prepared = store
            .prepare_payload_with_policy(key, payload.clone(), CompressionPolicy::zstd_default())
            .await
            .unwrap();
        store.put_prepared_by_key(key, prepared).await.unwrap();
        let original = raw.read(key).await.unwrap().to_bytes();
        let envelope = crate::envelope::SfecEnvelope::parse(original.clone()).unwrap();
        let header_len = envelope.header_bytes().len();
        let stfs = store.get_by_key(key).await.unwrap().to_bytes();
        let table = crate::object::V3SeekTable::parse_from_plaintext(&stfs).unwrap();
        assert!(table.entries().iter().any(|entry| entry.is_raw));
        assert!(table.entries().iter().any(|entry| !entry.is_raw));
        let full_len = original.len() as u64;
        for start in [
            0,
            CLOUD_FRAGMENT_SIZE / 2,
            CLOUD_FRAGMENT_SIZE - 4096,
            DEFAULT_V3_CHUNK_SIZE - 2048,
            // Compressed chunk 15 into raw chunk 16: zstd decode and raw slice in one read.
            16 * DEFAULT_V3_CHUNK_SIZE - 2048,
        ] {
            reads.store(0, Ordering::SeqCst);
            let (bytes, stats) = store
                .get_payload_range_by_key_with_stats(key, start as u64..start as u64 + 4096)
                .await
                .unwrap();
            assert_eq!(bytes, payload.slice(start..start + 4096));
            assert_eq!(stats.plaintext_bytes, 4096);
            assert!(stats.encrypted_bytes < full_len);
            let mapping = table.map_range(start as u64..start as u64 + 4096);
            let needed = mapping.plaintext_range.unwrap();
            let frame = SMALL_SFEC_FRAME_SIZE as u64;
            let first_target = (needed.start / frame).max(1);
            let end_frame = needed.end.div_ceil(frame);
            let mut expected = header_len as u64 + frame + 16;
            for index in first_target..end_frame {
                expected += (stfs.len() as u64 - index * frame).min(frame) + 16;
            }
            assert_eq!(stats.encrypted_bytes, expected, "offset {start}");
            assert_eq!(
                reads.load(Ordering::SeqCst),
                if end_frame > first_target { 3 } else { 2 }
            );
        }
        // Frame 0 contains the seek table; frame 16 covers the distant raw chunk.
        for offset in [
            header_len + ObjectHeader::SIZE,
            header_len + 16 * (SMALL_SFEC_FRAME_SIZE + 16),
        ] {
            let mut tampered = original.to_vec();
            tampered[offset] ^= 1;
            raw.write(key, tampered).await.unwrap();
            let err = store
                .get_payload_range_by_key_with_stats(
                    key,
                    (CLOUD_FRAGMENT_SIZE / 2) as u64..(CLOUD_FRAGMENT_SIZE / 2 + 4096) as u64,
                )
                .await
                .unwrap_err();
            assert!(matches!(
                err,
                DataError::Crypto(crypto::CryptoError::AuthenticationFailed)
            ));
        }
        // A distant ciphertext frame does not affect a range held entirely in frame 0.
        let mut tampered = original.to_vec();
        tampered[header_len + 16 * (SMALL_SFEC_FRAME_SIZE + 16)] ^= 1;
        raw.write(key, tampered).await.unwrap();
        assert_eq!(
            store
                .get_payload_range_by_key_with_stats(key, 0..4096)
                .await
                .unwrap()
                .0,
            payload.slice(..4096)
        );

        // Recompute a structurally valid prefix after swapping 64 KiB for 1 MiB.
        let mut tampered = original.to_vec();
        tampered[26..30].copy_from_slice(&(DEFAULT_SFEC_FRAME_SIZE as u32).to_le_bytes());
        let count = stfs.len().div_ceil(DEFAULT_SFEC_FRAME_SIZE) as u32;
        tampered[30..34].copy_from_slice(&count.to_le_bytes());
        raw.write(key, tampered).await.unwrap();
        assert!(matches!(
            store
                .get_payload_range_by_key_with_stats(key, 0..4096)
                .await,
            Err(DataError::Crypto(crypto::CryptoError::AuthenticationFailed))
        ));

        // The whole table is validated even when requesting just the first chunk.
        let mut malformed = stfs.to_vec();
        malformed[ObjectHeader::SIZE + 31 * 4..ObjectHeader::SIZE + 32 * 4].fill(0);
        let prepared = store
            .seal_stfs_object(
                key,
                Bytes::from(malformed).into(),
                payload.len(),
                SMALL_SFEC_FRAME_SIZE,
            )
            .await
            .unwrap();
        store.put_prepared_by_key(key, prepared).await.unwrap();
        assert!(matches!(
            store
                .get_payload_range_by_key_with_stats(key, 0..4096)
                .await,
            Err(DataError::Object(
                crate::object::ObjectError::InvalidV3Format(_)
            ))
        ));
    }

    #[tokio::test]
    async fn payload_range_v3_accepts_maximum_geometry_and_keeps_v2_fragment_bound() {
        use crate::object::{
            CLOUD_FRAGMENT_SIZE, CompressionCodec, MIN_V3_CHUNK_LOG2, ObjectFlags, V3EncodedChunk,
            create_v3_object_buffer,
        };
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "unit-volume/objects/v3-range-maximum";
        let payload = Bytes::from(vec![21; CLOUD_FRAGMENT_SIZE]);
        let chunks = (0..payload.len())
            .step_by(1 << MIN_V3_CHUNK_LOG2)
            .map(|start| {
                V3EncodedChunk::Raw(payload.slice(start..start + (1 << MIN_V3_CHUNK_LOG2)))
            })
            .collect();
        // Partial reads deliberately do not check this whole-payload checksum.
        let object = create_v3_object_buffer(
            payload.len() as u32,
            0,
            CompressionCodec::Zstd,
            MIN_V3_CHUNK_LOG2,
            ObjectFlags::empty(),
            chunks,
        )
        .unwrap();
        assert_eq!(
            object.len(),
            crate::object::MAX_REGULAR_OBJECT_PLAINTEXT_LEN
        );
        let prepared = store
            .seal_stfs_object(key, object, payload.len(), SMALL_SFEC_FRAME_SIZE)
            .await
            .unwrap();
        store.put_prepared_by_key(key, prepared).await.unwrap();
        for range in [
            0..4096,
            CLOUD_FRAGMENT_SIZE as u64 - 2048..CLOUD_FRAGMENT_SIZE as u64 + 2048,
        ] {
            let (bytes, stats) = store
                .get_payload_range_by_key_with_stats(key, range.clone())
                .await
                .unwrap();
            assert_eq!(
                bytes,
                payload.slice(range.start as usize..(range.end as usize).min(payload.len()))
            );
            assert_eq!(stats.plaintext_bytes, bytes.len() as u64);
        }
        let (bytes, stats) = store
            .get_payload_range_by_key_with_stats(
                key,
                CLOUD_FRAGMENT_SIZE as u64..CLOUD_FRAGMENT_SIZE as u64 + 4096,
            )
            .await
            .unwrap();
        assert!(bytes.is_empty());
        assert_eq!(stats.plaintext_bytes, 0);

        let oversized_v2 =
            create_object_buffer(Bytes::from(vec![0; CLOUD_FRAGMENT_SIZE + 1])).unwrap();
        store.put_by_key(key, oversized_v2).await.unwrap();
        assert!(matches!(
            store
                .get_payload_range_by_key_with_stats(key, 0..4096)
                .await,
            Err(DataError::Crypto(_))
        ));
    }

    #[tokio::test]
    async fn payload_range_reads_bound_transfer_and_preserve_frame_boundaries() {
        use crate::envelope::DEFAULT_SFEC_FRAME_SIZE;
        use crate::object::CLOUD_FRAGMENT_SIZE;

        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "unit-volume/objects/aa/bb/range-object";
        let payload = Bytes::from(
            (0..CLOUD_FRAGMENT_SIZE)
                .map(|i| (i % 251) as u8)
                .collect::<Vec<_>>(),
        );
        store
            .put_by_key(key, create_object_buffer(payload.clone()).unwrap())
            .await
            .unwrap();
        let complete_remote_len = raw.stat(key).await.unwrap().content_length();
        let boundary = DEFAULT_SFEC_FRAME_SIZE as u64 - ObjectHeader::SIZE as u64;
        for range in [
            0..4096,
            boundary..boundary + 4096,
            boundary - 100..boundary + 100,
            CLOUD_FRAGMENT_SIZE as u64 - 100..CLOUD_FRAGMENT_SIZE as u64,
            CLOUD_FRAGMENT_SIZE as u64 - 100..CLOUD_FRAGMENT_SIZE as u64 + 100,
        ] {
            let (bytes, stats) = store
                .get_payload_range_by_key_with_stats(key, range.clone())
                .await
                .unwrap();
            let end = (range.end as usize).min(payload.len());
            assert_eq!(
                bytes,
                payload.slice(range.start as usize..end),
                "range {range:?}"
            );
            assert_eq!(stats.plaintext_bytes, bytes.len() as u64);
            assert!(
                stats.encrypted_bytes < complete_remote_len,
                "range {range:?}: {stats:?}"
            );
            assert!(stats.encrypted_bytes <= 2 * DEFAULT_SFEC_FRAME_SIZE as u64 + 512);
        }
        let (bytes, _) = store
            .get_payload_range_by_key_with_stats(
                key,
                CLOUD_FRAGMENT_SIZE as u64..CLOUD_FRAGMENT_SIZE as u64 + 100,
            )
            .await
            .unwrap();
        assert!(bytes.is_empty());
        assert_eq!(
            read_object(store.get_by_key(key).await.unwrap()).unwrap(),
            payload
        );
    }

    #[tokio::test]
    async fn payload_range_authenticates_header_and_requested_frames_only() {
        use crate::envelope::{DEFAULT_SFEC_FRAME_SIZE, SfecEnvelope};
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "unit-volume/objects/aa/bb/range-tamper";
        let payload = Bytes::from(vec![42; 4 * DEFAULT_SFEC_FRAME_SIZE]);
        store
            .put_by_key(key, create_object_buffer(payload).unwrap())
            .await
            .unwrap();
        let original = raw.read(key).await.unwrap().to_bytes();
        let envelope = SfecEnvelope::parse(original.clone()).unwrap();
        let header_len = envelope.header_bytes().len();
        let second_frame = header_len + DEFAULT_SFEC_FRAME_SIZE + 16;
        let mut tampered = original.to_vec();
        tampered[second_frame] ^= 1;
        raw.write(key, tampered).await.unwrap();
        assert!(matches!(
            store
                .get_payload_range_by_key_with_stats(
                    key,
                    DEFAULT_SFEC_FRAME_SIZE as u64..DEFAULT_SFEC_FRAME_SIZE as u64 + 4096
                )
                .await,
            Err(DataError::Crypto(crypto::CryptoError::AuthenticationFailed))
        ));
        assert_eq!(
            store
                .get_payload_range_by_key_with_stats(key, 0..4096)
                .await
                .unwrap()
                .0,
            Bytes::from(vec![42; 4096])
        );
        assert!(store.get_by_key(key).await.is_err());

        let mut tampered = original.to_vec();
        tampered[header_len] ^= 1;
        raw.write(key, tampered).await.unwrap();
        assert!(matches!(
            store
                .get_payload_range_by_key_with_stats(
                    key,
                    DEFAULT_SFEC_FRAME_SIZE as u64..DEFAULT_SFEC_FRAME_SIZE as u64 + 4096
                )
                .await,
            Err(DataError::Crypto(crypto::CryptoError::AuthenticationFailed))
        ));
    }

    #[tokio::test]
    async fn payload_range_rejects_invalid_stfs_sizes_and_request_bounds() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "unit-volume/objects/aa/bb/range-invalid";
        let mut stfs = create_object_buffer(Bytes::from_static(b"payload"))
            .unwrap()
            .to_bytes()
            .to_vec();
        stfs[8..12].copy_from_slice(&99u32.to_le_bytes());
        store.put_by_key(key, stfs).await.unwrap();
        assert!(matches!(
            store.get_payload_range_by_key_with_stats(key, 0..3).await,
            Err(DataError::Object(
                crate::object::ObjectError::SizeMismatch { .. }
            ))
        ));
        for (range, start, end) in [
            (0..0, 0, 0),
            (Range { start: 2, end: 1 }, 2, 1),
            (0..u64::MAX, 0, u64::MAX),
        ] {
            let err = store
                .get_payload_range_by_key_with_stats(key, range)
                .await
                .unwrap_err();
            assert!(matches!(
                err,
                DataError::InvalidRange { start: s, end: e } if s == start && e == end
            ));
            assert!(!err.is_retryable());
        }
    }

    #[tokio::test]
    async fn payload_range_middle_frame_uses_at_most_three_reads() {
        use crate::envelope::DEFAULT_SFEC_FRAME_SIZE;
        use std::sync::atomic::{AtomicUsize, Ordering};

        let reads = Arc::new(AtomicUsize::new(0));
        let raw = Operator::new(Memory::default())
            .unwrap()
            .layer(TestLayer::ReadCounter(reads.clone()));
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "unit-volume/objects/aa/bb/range-count";
        // Exactly four frames of plaintext (STFS header + payload).
        let payload = Bytes::from(vec![
            7u8;
            crate::object::CLOUD_FRAGMENT_SIZE - ObjectHeader::SIZE
        ]);
        store
            .put_by_key(key, create_object_buffer(payload.clone()).unwrap())
            .await
            .unwrap();

        // Plaintext offset 2 * frame + 10 lies in frame 2, away from frames 0 and 1.
        let start = 2 * DEFAULT_SFEC_FRAME_SIZE as u64 + 10 - ObjectHeader::SIZE as u64;
        reads.store(0, Ordering::SeqCst);
        let (bytes, _) = store
            .get_payload_range_by_key_with_stats(key, start..start + 4096)
            .await
            .unwrap();
        assert_eq!(bytes, payload.slice(start as usize..start as usize + 4096));
        let read_calls = reads.load(Ordering::SeqCst);
        assert!(
            read_calls <= 3,
            "expected at most 3 reads, got {read_calls}"
        );
    }

    /// Read `len` payload bytes at `plaintext_start` (STFS header included in
    /// plaintext coordinates) from a four-frame object and return the read-call count.
    async fn range_read_calls(plaintext_start: u64, len: u64) -> usize {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let reads = Arc::new(AtomicUsize::new(0));
        let raw = Operator::new(Memory::default())
            .unwrap()
            .layer(TestLayer::ReadCounter(reads.clone()));
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "unit-volume/objects/aa/bb/range-count";
        // Exactly four frames of plaintext (STFS header + payload).
        let payload = Bytes::from(vec![
            7u8;
            crate::object::CLOUD_FRAGMENT_SIZE - ObjectHeader::SIZE
        ]);
        store
            .put_by_key(key, create_object_buffer(payload.clone()).unwrap())
            .await
            .unwrap();

        let start = plaintext_start - ObjectHeader::SIZE as u64;
        reads.store(0, Ordering::SeqCst);
        let (bytes, _) = store
            .get_payload_range_by_key_with_stats(key, start..start + len)
            .await
            .unwrap();
        assert_eq!(bytes, payload.slice(start as usize..(start + len) as usize));
        reads.load(Ordering::SeqCst)
    }

    #[tokio::test]
    async fn payload_range_adjacent_frame_merges_into_head_read() {
        use crate::envelope::DEFAULT_SFEC_FRAME_SIZE;
        // Plaintext offset lies in frame 1, directly after frame 0: prefix plus one merged read.
        let reads = range_read_calls(DEFAULT_SFEC_FRAME_SIZE as u64 + 10, 4096).await;
        assert!(reads <= 2, "expected at most 2 reads, got {reads}");
    }

    #[tokio::test]
    async fn payload_range_distant_frame_reads_head_and_target_separately() {
        use crate::envelope::DEFAULT_SFEC_FRAME_SIZE;
        // Plaintext offset in frame 3 is not adjacent to frame 0: prefix, head, target.
        let reads = range_read_calls(3 * DEFAULT_SFEC_FRAME_SIZE as u64 + 10, 4096).await;
        assert!(reads <= 3, "expected at most 3 reads, got {reads}");
    }

    #[derive(Debug)]
    struct InFlightReads {
        armed: std::sync::atomic::AtomicBool,
        in_flight: tokio::sync::watch::Sender<usize>,
        max_in_flight: std::sync::atomic::AtomicUsize,
    }

    impl InFlightReads {
        fn new() -> Arc<Self> {
            Arc::new(Self {
                armed: std::sync::atomic::AtomicBool::new(false),
                in_flight: tokio::sync::watch::channel(0).0,
                max_in_flight: std::sync::atomic::AtomicUsize::new(0),
            })
        }
    }

    struct InFlightReader {
        inner: oio::Reader,
        reads: Arc<InFlightReads>,
    }

    impl oio::Read for InFlightReader {
        async fn open(
            &self,
            range: BytesRange,
        ) -> opendal::Result<(RpRead, Box<dyn oio::ReadStreamDyn>)> {
            // The first header read (offset 0) runs on its own.
            if !self.reads.armed.load(std::sync::atomic::Ordering::SeqCst) || range.offset() == 0 {
                return self.inner.open(range).await;
            }
            let max = &self.reads.max_in_flight;
            self.reads.in_flight.send_modify(|pending| {
                *pending += 1;
                max.fetch_max(*pending, std::sync::atomic::Ordering::SeqCst);
            });
            let mut pending = self.reads.in_flight.subscribe();
            let _ =
                tokio::time::timeout(Duration::from_secs(2), pending.wait_for(|n| *n >= 2)).await;
            let result = self.inner.open(range).await;
            self.reads.in_flight.send_modify(|pending| *pending -= 1);
            result
        }

        async fn read(&self, range: BytesRange) -> opendal::Result<(RpRead, Buffer)> {
            self.inner.read(range).await
        }
    }

    /// Reads `len` plaintext bytes at `plaintext_start` from a four-frame object and
    /// returns the peak number of concurrently pending ranged reads.
    async fn peak_concurrent_range_reads(plaintext_start: u64, len: u64) -> usize {
        let gate = InFlightReads::new();
        let raw = Operator::new(Memory::default())
            .unwrap()
            .layer(TestLayer::InFlightRead(gate.clone()));
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "unit-volume/objects/aa/bb/range-concurrent";
        let payload = Bytes::from(vec![
            7u8;
            crate::object::CLOUD_FRAGMENT_SIZE - ObjectHeader::SIZE
        ]);
        store
            .put_by_key(key, create_object_buffer(payload.clone()).unwrap())
            .await
            .unwrap();

        gate.armed.store(true, std::sync::atomic::Ordering::SeqCst);
        let start = plaintext_start - ObjectHeader::SIZE as u64;
        let (bytes, _) = store
            .get_payload_range_by_key_with_stats(key, start..start + len)
            .await
            .unwrap();
        assert_eq!(bytes, payload.slice(start as usize..(start + len) as usize));
        gate.max_in_flight.load(std::sync::atomic::Ordering::SeqCst)
    }

    #[tokio::test]
    async fn payload_range_reads_distant_target_concurrently_with_head() {
        use crate::envelope::DEFAULT_SFEC_FRAME_SIZE;
        // Frame 2 is not adjacent to frame 0: the head and target reads must overlap.
        let peak = peak_concurrent_range_reads(2 * DEFAULT_SFEC_FRAME_SIZE as u64 + 10, 4096).await;
        assert_eq!(peak, 2, "head and target reads must be in flight together");
    }

    #[tokio::test]
    async fn payload_range_adjacent_frame_merges_into_single_gated_read() {
        use crate::envelope::DEFAULT_SFEC_FRAME_SIZE;
        // Frame 1 directly follows frame 0 and is merged into the head read: nothing to overlap.
        let peak = peak_concurrent_range_reads(DEFAULT_SFEC_FRAME_SIZE as u64 + 10, 4096).await;
        assert_eq!(peak, 1, "adjacent frame must not issue a separate read");
    }

    enum RangeEnd {
        DropAfterGet,
        DropDuringSettlement,
        RequestTimeout,
    }

    async fn check_range_cost(end: RangeEnd) {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "cancelled-range";
        store
            .put_by_key(
                key,
                create_object_buffer(Bytes::from(vec![7; 250_000])).unwrap(),
            )
            .await
            .unwrap();
        let len = raw.stat(key).await.unwrap().content_length();
        store.set_payload_limits(None, Some(8));
        let budget = store
            .acquire_download_range_budget(&(0..1), true)
            .await
            .unwrap();
        let read = budget.read_frames(key, SFEC_HEADER_FIXED_LEN as u64..len);
        if matches!(end, RangeEnd::RequestTimeout) {
            // Complete a real frame GET, then stall the remaining request
            // inside the timeout while the scheduler owns the budget.
            let request = async {
                read.await.unwrap();
                std::future::pending::<()>().await;
            };
            assert!(
                tokio::time::timeout(std::time::Duration::from_millis(10), request)
                    .await
                    .is_err()
            );
        } else {
            read.await.unwrap();
        }
        let started = tokio::time::Instant::now();
        match end {
            RangeEnd::DropDuringSettlement => {
                let mut finish = Box::pin(budget.finish());
                assert!(futures::poll!(&mut finish).is_pending());
                tokio::time::advance(std::time::Duration::from_millis(100)).await;
                drop(finish);
            }
            RangeEnd::DropAfterGet => drop(budget),
            RangeEnd::RequestTimeout => budget.finish().await.unwrap(),
        }
        // At 8 Mbps each ciphertext byte takes one microsecond. A real
        // subsequent read pays its own full cost plus the prior frame body.
        let (payload, stats) = store
            .get_payload_range_by_key_with_stats(key, 0..1)
            .await
            .unwrap();
        assert_eq!(payload.as_ref(), &[7]);
        let expected = u128::from(len - SFEC_HEADER_FIXED_LEN as u64 + stats.encrypted_bytes);
        let elapsed = started.elapsed().as_micros();
        assert!(
            (expected..expected + 6_000).contains(&elapsed),
            "{elapsed} vs {expected}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn full_download_cancelled_during_settlement_keeps_completed_bytes() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "cancelled-full-get";
        let plaintext = Bytes::from(vec![7; 250_000]);
        store.put_by_key(key, plaintext.clone()).await.unwrap();
        let len = raw.stat(key).await.unwrap().content_length();
        store.set_payload_limits(None, Some(8));

        let started = tokio::time::Instant::now();
        let mut read = Box::pin(store.get_by_key_with_stats(key));
        assert!(futures::poll!(&mut read).is_pending());
        tokio::time::advance(Duration::from_millis(100)).await;
        drop(read);

        let (payload, stats) = store.get_by_key_with_stats(key).await.unwrap();
        assert_eq!(payload.to_bytes(), plaintext);
        assert_eq!(stats.encrypted_bytes, len);
        // At 8 Mbps both completed GETs cost one microsecond per byte.
        let expected = 2 * u128::from(len);
        let elapsed = started.elapsed().as_micros();
        assert!(
            (expected..expected + 6_000).contains(&elapsed),
            "{elapsed} vs {expected}"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn payload_range_cancelled_before_get_refunds_prefix() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        store.set_payload_limits(None, Some(1));
        for _ in 0..100 {
            let mut reservation = Box::pin(store.acquire_download_range_budget(&(0..1), true));
            assert!(futures::poll!(&mut reservation).is_pending());
        }
        let started = tokio::time::Instant::now();
        let _budget = store
            .acquire_download_range_budget(&(0..1), true)
            .await
            .unwrap();
        assert!(started.elapsed() < Duration::from_millis(3));
    }

    #[tokio::test(start_paused = true)]
    async fn payload_range_cancelled_after_frame_get() {
        check_range_cost(RangeEnd::DropAfterGet).await;
    }

    #[tokio::test(start_paused = true)]
    async fn payload_range_cancelled_during_settlement() {
        check_range_cost(RangeEnd::DropDuringSettlement).await;
    }

    #[tokio::test(start_paused = true)]
    async fn payload_range_timeout_settles_completed_frames_once() {
        check_range_cost(RangeEnd::RequestTimeout).await;
    }

    #[tokio::test(start_paused = true)]
    async fn payload_range_charges_ciphertext_once_for_small_and_short_reads() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "unit-volume/objects/aa/bb/range-budget";
        store
            .put_by_key(
                key,
                create_object_buffer(Bytes::from(vec![7; 250_000])).unwrap(),
            )
            .await
            .unwrap();
        let remote_len = raw.stat(key).await.unwrap().content_length();
        store.set_payload_limits(None, Some(8));
        for range in [0..4096, 249_999..1_000_000] {
            let before = store.payload_limit_status().3;
            let (_, stats) = store
                .get_payload_range_by_key_with_stats(key, range)
                .await
                .unwrap();
            assert_eq!(stats.encrypted_bytes, remote_len);
            let waited = store.payload_limit_status().3 - before;
            let expected = remote_len * 1000;
            assert!(
                (expected..expected + 4_000_000).contains(&waited),
                "{waited} vs {expected}"
            );
        }

        // Authentication failure must not erase the bytes fetched before a fallback.
        let mut corrupted = raw.read(key).await.unwrap().to_bytes().to_vec();
        *corrupted.last_mut().unwrap() ^= 1;
        raw.write(key, corrupted).await.unwrap();
        let before = store.payload_limit_status().3;
        assert!(matches!(
            store
                .get_payload_range_by_key_with_stats(key, 0..4096)
                .await,
            Err(DataError::Crypto(crypto::CryptoError::AuthenticationFailed))
        ));
        assert!(store.payload_limit_status().3 - before >= remote_len * 1000);
    }

    #[tokio::test]
    async fn payload_range_short_object_stays_within_remote_length() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "unit-volume/objects/aa/bb/range-short";
        store
            .put_by_key(
                key,
                create_object_buffer(Bytes::from_static(b"short")).unwrap(),
            )
            .await
            .unwrap();
        let remote_len = raw.stat(key).await.unwrap().content_length();
        // Requests well past both the payload and the first frame must clamp, not over-read.
        let (bytes, stats) = store
            .get_payload_range_by_key_with_stats(key, 1..4096)
            .await
            .unwrap();
        assert_eq!(bytes, Bytes::from_static(b"hort"));
        assert_eq!(stats.encrypted_bytes, remote_len);
        assert_eq!(stats.plaintext_bytes, 4);
    }

    fn encrypted_test_config() -> DataStoreConfig {
        DataStoreConfig {
            endpoint: "memory://".into(),
            bucket: "unit-test".into(),
            access_key: "access".into(),
            secret_key: "secret".into(),
            region: "us-east-1".into(),
            volume_name: "unit-volume".into(),
            data_prefix: "unit-volume/objects/".into(),
            volume_uuid: "1a4c0fe2-8550-4892-952c-5ec26c0e0d8d".into(),
            crypto: DataStoreCryptoConfig::from(EncryptionConfig::new([0x42; 32])),
            rotating_credentials: None,
        }
    }

    #[test]
    fn data_prefix_normalization_defaults_and_removes_trailing_slashes() {
        assert_eq!(
            normalize_data_prefix("unit-volume", ""),
            "unit-volume/objects/"
        );
        assert_eq!(
            normalize_data_prefix("unit-volume", "tenant/demo///"),
            "tenant/demo/"
        );
        assert_eq!(normalize_data_prefix("unit-volume", "/"), "/");
    }

    fn assert_send<T: Send>() {}

    #[test]
    fn opendal_buffer_is_send_for_blocking_crypto_handoff() {
        assert_send::<Buffer>();
    }

    #[test]
    fn test_is_ip_endpoint_ipv4() {
        assert!(is_ip_endpoint("http://192.168.1.50:9000"));
        assert!(is_ip_endpoint("https://10.0.0.1:9000"));
        assert!(is_ip_endpoint("192.168.1.50:9000"));
    }

    #[test]
    fn test_is_ip_endpoint_ipv6() {
        assert!(is_ip_endpoint("http://[::1]:9000"));
        assert!(is_ip_endpoint("https://[::1]"));
    }

    #[test]
    fn test_is_ip_endpoint_hostname() {
        assert!(!is_ip_endpoint("http://minio.local:9000"));
        assert!(!is_ip_endpoint("https://s3.amazonaws.com"));
        assert!(!is_ip_endpoint("minio.local:9000"));
    }

    #[test]
    fn datastore_accepts_user_selected_plain_http_endpoint() {
        let mut config = encrypted_test_config();
        config.endpoint = "http://192.168.1.20:10000".to_string();

        let store = DataStore::new(&config)
            .expect("explicit http:// endpoint should honor the operator transport choice");

        assert_eq!(store.config.endpoint, "http://192.168.1.20:10000");
    }

    #[test]
    fn datastore_accepts_https_and_http_endpoints() {
        for endpoint in [
            "https://s3.amazonaws.com",
            "http://s3.example.com",
            "http://localhost:9000",
            "http://my-bucket.localhost:9000",
            "http://My-Bucket.LOCALHOST:9000",
            "http://127.0.0.1:9000",
            "http://127.1.2.3:9000",
            "http://[::1]:9000",
            "http://[::ffff:127.0.0.1]:9000",
            "http://[::127.0.0.1]:9000",
            "http://192.168.1.20:10000",
        ] {
            let mut config = encrypted_test_config();
            config.endpoint = endpoint.to_string();

            DataStore::new(&config)
                .unwrap_or_else(|err| panic!("endpoint {endpoint} should be accepted, got {err}"));
        }
    }

    #[test]
    fn s3_endpoint_policy_rejects_credentials_without_leaking_them() {
        let mut config = encrypted_test_config();
        config.endpoint = "https://AKIA_TEST:super-secret@s3.example.com".to_string();

        let err = DataStore::new(&config)
            .err()
            .expect("endpoint credentials must be rejected")
            .to_string();

        assert!(err.contains("credentials"));
        assert!(!err.contains("AKIA_TEST"));
        assert!(!err.contains("super-secret"));
        assert!(!err.contains("secret"));
        assert!(!err.contains("access"));
    }

    #[test]
    fn datastore_normalizes_bare_loopback_endpoint_before_building_client() {
        let mut config = encrypted_test_config();
        config.endpoint = "127.0.0.1:9000".to_string();

        let store = DataStore::new(&config).expect("bare loopback endpoint should build");

        assert_eq!(store.config.endpoint, "http://127.0.0.1:9000");
    }

    #[test]
    fn datastore_rejects_memory_endpoint_for_runtime_client() {
        let err = match DataStore::new(&encrypted_test_config()) {
            Ok(_) => panic!("memory endpoint is test-only"),
            Err(err) => err,
        };

        assert!(err.to_string().contains("test"));
    }

    #[test]
    fn path_style_endpoint_log_once_helper_is_per_endpoint() {
        let mut seen = std::collections::HashSet::new();

        assert!(should_log_path_style_endpoint(
            &mut seen,
            "http://192.168.1.50:9000"
        ));
        assert!(!should_log_path_style_endpoint(
            &mut seen,
            "http://192.168.1.50:9000"
        ));
        assert!(should_log_path_style_endpoint(
            &mut seen,
            "http://192.168.1.51:9000"
        ));
    }

    #[test]
    fn datastore_config_debug_redacts_crypto_key_material() {
        let rendered = format!("{:?}", encrypted_test_config());

        assert!(rendered.contains("crypto"));
        assert!(rendered.contains("<redacted>"));
        assert!(!rendered.contains("volume_master_key"));
        assert!(!rendered.contains("42"));
    }

    #[test]
    fn disabled_crypto_config_is_rejected_without_plaintext_passthrough() {
        let mut config = encrypted_test_config();
        config.crypto.encryption.enabled = false;
        let raw = Operator::new(Memory::default()).unwrap();

        let result = DataStore::with_operator_for_test(&config, raw);

        assert!(matches!(
            result,
            Err(DataError::InvalidCryptoConfig(
                studiofs_meta::EncryptionContractError::Disabled
            ))
        ));
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 1)]
    async fn crypto_blocking_helper_runs_work_off_async_worker_thread() {
        let async_worker_thread = thread::current().id();

        let crypto_thread =
            run_crypto_blocking(&CRYPTO_ADMISSION, 1, |_| Ok(thread::current().id()))
                .await
                .unwrap();

        assert_ne!(crypto_thread, async_worker_thread);
    }

    #[tokio::test]
    #[should_panic(expected = "crypto worker panic")]
    async fn crypto_blocking_helper_resumes_worker_panics() {
        let admission = Arc::new(Semaphore::new(1));
        let _ = run_crypto_blocking::<()>(&admission, 1, |_| panic!("crypto worker panic")).await;
    }

    #[tokio::test]
    async fn crypto_admission_grants_only_idle_extra_workers() {
        let admission = Arc::new(Semaphore::new(4));
        let grant = |max| run_crypto_blocking(&admission, max, Ok);

        assert_eq!(grant(3).await.unwrap(), 3);
        assert_eq!(grant(8).await.unwrap(), 4);
        assert_eq!(grant(1).await.unwrap(), 1);
        let held = Arc::clone(&admission).acquire_many_owned(3).await.unwrap();
        assert_eq!(grant(4).await.unwrap(), 1);
        drop(held);
        assert_eq!(admission.available_permits(), 4);
    }

    /// Start crypto work that reports its start and then holds its permits
    /// until `release` is signalled.
    fn gated_crypto(
        admission: &Arc<Semaphore>,
        max_workers: usize,
    ) -> (
        tokio::task::JoinHandle<DataResult<usize>>,
        std::sync::mpsc::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (started_tx, started_rx) = std::sync::mpsc::channel();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let admission = Arc::clone(admission);
        let handle = tokio::spawn(async move {
            run_crypto_blocking(&admission, max_workers, move |workers| {
                started_tx.send(()).unwrap();
                let _ = release_rx.recv();
                Ok(workers)
            })
            .await
        });
        (handle, started_rx, release_tx)
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn crypto_admission_bounds_concurrency_and_waiters_hold_nothing() {
        let admission = Arc::new(Semaphore::new(2));
        let (first, first_started, release_first) = gated_crypto(&admission, 1);
        let (second, second_started, release_second) = gated_crypto(&admission, 1);
        task::spawn_blocking(move || {
            first_started.recv().unwrap();
            second_started.recv().unwrap();
        })
        .await
        .unwrap();
        assert_eq!(admission.available_permits(), 0);

        // A third operation must wait; cancelling it while waiting leaks nothing.
        let mut waiting = Box::pin(run_crypto_blocking(&admission, 1, Ok));
        assert!(futures::poll!(waiting.as_mut()).is_pending());
        drop(waiting);

        release_first.send(()).unwrap();
        assert_eq!(first.await.unwrap().unwrap(), 1);
        assert_eq!(admission.available_permits(), 1);
        release_second.send(()).unwrap();
        assert_eq!(second.await.unwrap().unwrap(), 1);
        assert_eq!(admission.available_permits(), 2);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn cancelled_caller_keeps_permits_until_crypto_work_finishes() {
        let admission = Arc::new(Semaphore::new(3));
        let (caller, started, release) = gated_crypto(&admission, 3);
        task::spawn_blocking(move || started.recv().unwrap())
            .await
            .unwrap();
        caller.abort();
        assert!(caller.await.unwrap_err().is_cancelled());
        // The running blocking task still owns all three CPU slots.
        assert_eq!(admission.available_permits(), 0);

        release.send(()).unwrap();
        let all = tokio::time::timeout(Duration::from_secs(10), admission.acquire_many(3))
            .await
            .expect("permits are released once crypto work finishes");
        drop(all.unwrap());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 4)]
    async fn high_concurrency_crypto_never_exceeds_admission() {
        use std::sync::atomic::{AtomicUsize, Ordering};

        let admission = Arc::new(Semaphore::new(3));
        let active = Arc::new(AtomicUsize::new(0));
        let peak = Arc::new(AtomicUsize::new(0));
        let tasks: Vec<_> = (0..64)
            .map(|i| {
                let (admission, active, peak) = (
                    Arc::clone(&admission),
                    Arc::clone(&active),
                    Arc::clone(&peak),
                );
                tokio::spawn(async move {
                    run_crypto_blocking(&admission, 1 + i % 4, move |workers| {
                        let now = active.fetch_add(workers, Ordering::SeqCst) + workers;
                        peak.fetch_max(now, Ordering::SeqCst);
                        std::hint::black_box((0..10_000u64).sum::<u64>());
                        active.fetch_sub(workers, Ordering::SeqCst);
                        Ok(())
                    })
                    .await
                })
            })
            .collect();
        for task in tasks {
            task.await.unwrap().unwrap();
        }

        assert!(peak.load(Ordering::SeqCst) <= 3);
        assert_eq!(admission.available_permits(), 3);
    }

    #[test]
    fn profile_clones_share_volume_uuid_allocation() {
        let mut config = encrypted_test_config();
        config.endpoint = "http://127.0.0.1:9000".to_string();
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();

        let read_store = store.clone_for_reads().unwrap();
        let write_store = store.clone_for_writes().unwrap();

        assert!(Arc::ptr_eq(&store.volume_uuid, &read_store.volume_uuid));
        assert!(Arc::ptr_eq(&store.volume_uuid, &write_store.volume_uuid));
    }

    #[tokio::test]
    async fn key_and_object_paths_store_sfec_remotely_and_return_stfs_plaintext() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();

        let key = "unit-volume/objects/aa/bb/key-path-object";
        let key_plaintext = create_object_buffer(Bytes::from_static(b"key path secret"))
            .unwrap()
            .to_bytes();

        store.put_by_key(key, key_plaintext.clone()).await.unwrap();

        let remote_key_bytes = raw.read(key).await.unwrap().to_bytes();
        assert!(remote_key_bytes.starts_with(SFEC_MAGIC));
        assert!(!remote_key_bytes.starts_with(STFS_MAGIC));

        let downloaded_key_bytes = store.get_by_key(key).await.unwrap().to_bytes();
        assert_eq!(downloaded_key_bytes, key_plaintext);
        assert_eq!(
            read_object(Bytes::clone(&downloaded_key_bytes)).unwrap(),
            Bytes::from_static(b"key path secret")
        );

        let object_id = "0011223344556677";
        let object_plaintext = create_object_buffer(Bytes::from_static(b"object path secret"))
            .unwrap()
            .to_bytes();
        store
            .put_object(object_id, object_plaintext.clone())
            .await
            .unwrap();

        let object_key = store.object_key(object_id);
        let remote_object_bytes = raw.read(&object_key).await.unwrap().to_bytes();
        assert!(remote_object_bytes.starts_with(SFEC_MAGIC));
        assert!(!remote_object_bytes.starts_with(STFS_MAGIC));

        let downloaded_object_bytes = store.get_object(object_id).await.unwrap().to_bytes();
        assert_eq!(downloaded_object_bytes, object_plaintext);
        assert_eq!(
            read_object(downloaded_object_bytes).unwrap(),
            Bytes::from_static(b"object path secret")
        );
    }

    #[tokio::test]
    async fn key_path_stats_preserve_plaintext_and_encrypted_byte_counts() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();
        let key = "unit-volume/objects/aa/bb/stats-object";
        let plaintext = create_object_buffer(Bytes::from_static(b"stats secret"))
            .unwrap()
            .to_bytes();

        let write_stats = store
            .put_by_key_with_stats(key, plaintext.clone())
            .await
            .unwrap();

        let remote_bytes = raw.read(key).await.unwrap().to_bytes();
        assert_eq!(write_stats.plaintext_bytes, plaintext.len() as u64);
        assert_eq!(write_stats.encrypted_bytes, remote_bytes.len() as u64);

        let (downloaded, read_stats) = store.get_by_key_with_stats(key).await.unwrap();

        assert_eq!(downloaded.to_bytes(), plaintext);
        assert_eq!(read_stats.encrypted_bytes, remote_bytes.len() as u64);
        assert_eq!(read_stats.plaintext_bytes, write_stats.plaintext_bytes);
    }

    #[tokio::test(start_paused = true)]
    async fn prepared_upload_budget_is_charged_once() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "unit-volume/objects/aa/bb/prepared-limit";
        let prepared = store
            .prepare_payload(key, Bytes::from(vec![0x5a; 125_000]))
            .await
            .unwrap();
        let bytes = prepared.encrypted.len();
        store.set_payload_limits(Some(1), Some(0));
        let start = tokio::time::Instant::now();
        store.acquire_upload_budget(&prepared).await.unwrap();
        let admitted = tokio::time::Instant::now();
        store.put_prepared_by_key(key, prepared).await.unwrap();
        assert!(admitted - start >= Duration::from_secs_f64(bytes as f64 / 125_000.0));
        assert_eq!(
            tokio::time::Instant::now(),
            admitted,
            "sending must not charge a second budget"
        );
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_prefetch_budget_yields_to_foreground() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "prefetch";
        store.op.write(key, vec![0u8; 125_000]).await.unwrap();
        store.set_payload_limits(None, Some(1));
        let budget = store
            .acquire_download_range_budget(&(0..125_000), false)
            .await
            .unwrap();
        budget.read_frames(key, 0..125_000).await.unwrap();
        drop(budget);

        let start = tokio::time::Instant::now();
        store.charge_download_bytes(125_000, true).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_secs(1));
        store.charge_download_bytes(125_000, false).await.unwrap();
        assert_eq!(start.elapsed(), Duration::from_secs(3));
    }

    #[tokio::test(start_paused = true)]
    async fn limited_large_download_charges_complete_encrypted_object() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "unit-volume/objects/aa/bb/large-limited-read";
        let plaintext = Bytes::from(vec![0x5a; 128 * 1024]);
        store.put_by_key(key, plaintext.clone()).await.unwrap();
        store.set_payload_limits(Some(0), Some(1));

        let store = Arc::new(store);
        let reader = store.clone();
        let task = tokio::spawn(async move { reader.get_by_key_with_stats(key).await });

        tokio::task::yield_now().await;
        tokio::time::advance(Duration::from_millis(500)).await;
        tokio::task::yield_now().await;
        assert!(
            !task.is_finished(),
            "the object must wait for its full budget"
        );
        tokio::time::advance(Duration::from_millis(530)).await;
        tokio::task::yield_now().await;
        assert!(
            !task.is_finished(),
            "the complete encrypted size must be charged before returning the plaintext"
        );
        tokio::time::advance(Duration::from_millis(100)).await;

        let (downloaded, stats) = task.await.unwrap().unwrap();
        assert_eq!(downloaded.to_bytes(), plaintext);
        assert!(stats.encrypted_bytes > 128 * 1024);
        assert!(store.payload_limit_status().3 >= 1_000_000_000);
    }

    #[tokio::test(start_paused = true)]
    async fn shutdown_cancels_a_waiting_download_reader() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let key = "unit-volume/objects/aa/bb/cancel-limited-read";
        store
            .put_by_key(key, Bytes::from(vec![0x5a; 128 * 1024]))
            .await
            .unwrap();
        store.set_payload_limits(Some(0), Some(1));

        let store = Arc::new(store);
        let reader = store.clone();
        let task = tokio::spawn(async move { reader.get_by_key_with_stats(key).await });
        tokio::task::yield_now().await;
        store.cancel_payload_transfers();

        assert!(matches!(
            task.await.unwrap(),
            Err(DataError::TransferCancelled)
        ));
    }

    #[tokio::test]
    async fn list_object_entries_streams_file_keys() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();

        for key in [
            "unit-volume/objects/aa/bb/0000000000000001",
            "unit-volume/objects/cc/dd/0000000000000002",
        ] {
            store
                .put_by_key(key, Bytes::from_static(b"payload"))
                .await
                .unwrap();
        }

        let entries = store
            .list_object_entries("unit-volume/objects/")
            .await
            .unwrap();
        let mut entries = std::pin::pin!(entries);
        let mut keys = Vec::new();
        while let Some(entry) = entries.next().await {
            keys.push(entry.unwrap().key);
        }
        keys.sort();

        assert_eq!(
            keys,
            vec![
                "unit-volume/objects/aa/bb/0000000000000001".to_string(),
                "unit-volume/objects/cc/dd/0000000000000002".to_string(),
            ]
        );
    }

    #[derive(Debug)]
    struct FailingLister;

    impl opendal::raw::oio::List for FailingLister {
        async fn next(&mut self) -> opendal::Result<Option<opendal::raw::oio::Entry>> {
            Err(opendal::Error::new(
                opendal::ErrorKind::Unexpected,
                "forced listing failure",
            ))
        }
    }

    #[tokio::test]
    async fn list_object_entries_preserves_provider_error_kind() {
        let raw = Operator::new(Memory::default())
            .unwrap()
            .layer(TestLayer::FailingList);
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let entries = store
            .list_object_entries("unit-volume/objects/")
            .await
            .unwrap();
        let mut entries = std::pin::pin!(entries);

        let error = entries.next().await.unwrap().unwrap_err();
        match error {
            DataError::OpenDal(error) => {
                assert_eq!(error.kind(), opendal::ErrorKind::Unexpected)
            }
            error => panic!("provider failure was misclassified: {error:?}"),
        }
    }

    #[tokio::test]
    async fn maintenance_operations_use_configured_data_prefix() {
        let raw = Operator::new(Memory::default()).unwrap();
        let mut config = encrypted_test_config();
        config.data_prefix = "tenant/demo".into();
        let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();
        let key = "tenant/demo/objects/aa/bb/custom-prefix-object";

        store
            .put_by_key(key, Bytes::from_static(b"payload"))
            .await
            .unwrap();

        let entries = store.list_object_entries("tenant/demo/").await.unwrap();
        let mut entries = std::pin::pin!(entries);
        assert_eq!(entries.next().await.unwrap().unwrap().key, key);
        assert!(entries.next().await.is_none());

        store.delete_by_key(key).await.unwrap();
        assert!(!raw.exists(key).await.unwrap());
    }

    #[tokio::test]
    async fn delete_volume_data_does_not_stat_prefix_or_delete_neighboring_keys() {
        let raw = Operator::new(Memory::default()).unwrap();
        let owned = [
            "unit-volume/objects/aa/bb/payload",
            "unit-volume/objects/metadata/snapshots/marker",
        ];
        let neighbors = [
            "unit-volume-other/objects/payload",
            "unit-volume",
            "other/marker",
        ];
        for key in owned.into_iter().chain(neighbors) {
            raw.write(key, "payload").await.unwrap();
        }
        let op = raw.clone().layer(TestLayer::PrefixStatFailure);
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), op).unwrap();

        store.delete_volume_data().await.unwrap();

        for key in owned {
            assert!(!raw.exists(key).await.unwrap(), "volume key remains: {key}");
        }
        for key in neighbors {
            assert!(
                raw.exists(key).await.unwrap(),
                "neighbor key deleted: {key}"
            );
        }
        store.delete_volume_data().await.unwrap();
    }

    #[tokio::test]
    async fn delete_volume_data_preserves_marker_and_sibling_prefixes() {
        let raw = Operator::new(Memory::default()).unwrap();
        let owned = [
            "unit-volume/objects/aa/bb/payload",
            "unit-volume/objects/metadata/snapshots/snap-1/metadata.redb",
        ];
        let protected = [
            "unit-volume/objects2/z",
            "unit-volumex/objects/y",
            "unit-volume/.studiofs-volume",
            "unit-volumex/.studiofs-volume",
        ];
        for key in owned.into_iter().chain(protected) {
            raw.write(key, "payload").await.unwrap();
        }
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();

        store.delete_volume_data().await.unwrap();

        for key in owned {
            assert!(!raw.exists(key).await.unwrap(), "volume key remains: {key}");
        }
        for key in protected {
            assert!(raw.exists(key).await.unwrap(), "sibling key deleted: {key}");
        }
    }

    #[tokio::test]
    async fn delete_volume_data_refuses_volume_root_or_bucket_root() {
        let raw = Operator::new(Memory::default()).unwrap();
        raw.write("unit-volume/objects/aa/bb/payload", "payload")
            .await
            .unwrap();
        for unsafe_prefix in ["unit-volume/", "/"] {
            let mut config = encrypted_test_config();
            config.data_prefix = unsafe_prefix.to_owned();
            let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();
            let err = store.delete_volume_data().await.unwrap_err();
            assert!(
                matches!(err, DataError::InvalidObjectKey(_)),
                "expected InvalidObjectKey for {unsafe_prefix:?}, got {err:?}"
            );
        }
        assert!(
            raw.exists("unit-volume/objects/aa/bb/payload")
                .await
                .unwrap()
        );
    }

    #[tokio::test]
    async fn volume_marker_name_matches_its_bucket_entry() {
        let raw = Operator::new(Memory::default()).unwrap();
        let config = encrypted_test_config();
        let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();
        let mut marker = VolumeMarker {
            uuid: config.volume_uuid.clone(),
            name: "Archive".into(),
            backend: VolumeMarkerBackend::Postgres,
        };
        let key = store.volume_marker_key().unwrap();
        raw.write(&key, serde_json::to_vec(&marker).unwrap())
            .await
            .unwrap();
        assert!(matches!(
            store.read_volume_marker().await,
            Err(DataError::InvalidVolumeMarker(_))
        ));

        marker.name.clone_from(&config.volume_name);
        raw.write(&key, serde_json::to_vec(&marker).unwrap())
            .await
            .unwrap();
        assert_eq!(
            store
                .ensure_volume_marker(VolumeMarkerBackend::Redis)
                .await
                .unwrap(),
            VolumeMarkerClaim::AlreadyOurs(marker)
        );
    }

    #[tokio::test]
    async fn volume_marker_claim_and_ensure_outcomes() {
        let raw = Operator::new(Memory::default()).unwrap();
        let pg_cfg = encrypted_test_config();
        let pg_store = DataStore::with_operator_for_test(&pg_cfg, raw.clone()).unwrap();

        assert_eq!(pg_store.read_volume_marker().await.unwrap(), None);

        let claimed = pg_store
            .claim_volume_marker(VolumeMarkerBackend::Postgres)
            .await
            .unwrap();
        let expected_marker = VolumeMarker {
            uuid: pg_cfg.volume_uuid.clone(),
            name: pg_cfg.volume_name.clone(),
            backend: VolumeMarkerBackend::Postgres,
        };
        assert_eq!(claimed, VolumeMarkerClaim::Claimed(expected_marker.clone()));

        // Persisted JSON has only {uuid, name, backend} and no credentials.
        let bytes = raw
            .read("unit-volume/.studiofs-volume")
            .await
            .unwrap()
            .to_bytes();
        let json: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
        let obj = json.as_object().unwrap();
        assert_eq!(obj.len(), 3);
        assert_eq!(obj["uuid"], pg_cfg.volume_uuid);
        assert_eq!(obj["name"], pg_cfg.volume_name);
        assert_eq!(obj["backend"], "postgres");

        // Re-claiming with the same UUID hits ConditionNotMatch -> reads back -> AlreadyOurs.
        let ours = pg_store
            .claim_volume_marker(VolumeMarkerBackend::Postgres)
            .await
            .unwrap();
        assert_eq!(
            ours,
            VolumeMarkerClaim::AlreadyOurs(expected_marker.clone())
        );
        assert_eq!(
            pg_store
                .ensure_volume_marker(VolumeMarkerBackend::Postgres)
                .await
                .unwrap(),
            VolumeMarkerClaim::AlreadyOurs(expected_marker.clone())
        );

        // A second volume with the same name (Redis) sees Foreign and leaves the PG marker intact.
        let mut redis_cfg = encrypted_test_config();
        redis_cfg.volume_uuid = "11111111-2222-4333-8444-555555555555".into();
        redis_cfg.data_prefix = format!("unit-volume/{}/objects/", redis_cfg.volume_uuid);
        let redis_store = DataStore::with_operator_for_test(&redis_cfg, raw.clone()).unwrap();
        assert_eq!(
            redis_store
                .claim_volume_marker(VolumeMarkerBackend::Redis)
                .await
                .unwrap(),
            VolumeMarkerClaim::Foreign(expected_marker.clone())
        );
        assert_eq!(
            redis_store
                .ensure_volume_marker(VolumeMarkerBackend::Redis)
                .await
                .unwrap(),
            VolumeMarkerClaim::Foreign(expected_marker.clone())
        );
        assert_eq!(
            pg_store.read_volume_marker().await.unwrap(),
            Some(expected_marker)
        );

        // Deleting the marker removes only the marker, not payload objects.
        raw.write("unit-volume/objects/aa/bb/payload", "payload")
            .await
            .unwrap();
        pg_store.delete_volume_marker().await.unwrap();
        assert_eq!(pg_store.read_volume_marker().await.unwrap(), None);
        assert!(
            raw.exists("unit-volume/objects/aa/bb/payload")
                .await
                .unwrap()
        );

        // Malformed marker fails closed as non-retryable InvalidVolumeMarker.
        raw.write("unit-volume/.studiofs-volume", "{not-json")
            .await
            .unwrap();
        let err = pg_store.read_volume_marker().await.unwrap_err();
        assert!(matches!(err, DataError::InvalidVolumeMarker(_)));
        assert!(!err.is_retryable());
    }

    #[tokio::test]
    async fn volume_marker_rejects_oversized_objects() {
        let raw = Operator::new(Memory::default()).unwrap();
        let pg_cfg = encrypted_test_config();
        let pg_store = DataStore::with_operator_for_test(&pg_cfg, raw.clone()).unwrap();

        let oversized = vec![b' '; (MAX_VOLUME_MARKER_BYTES as usize) + 1];
        raw.write("unit-volume/.studiofs-volume", oversized)
            .await
            .unwrap();
        let err = pg_store.read_volume_marker().await.unwrap_err();
        assert!(
            matches!(err, DataError::InvalidVolumeMarker(_)),
            "expected InvalidVolumeMarker, got {err:?}"
        );
        assert!(err.to_string().contains("exceeds maximum size"), "{err}");
    }

    #[tokio::test]
    async fn volume_marker_rejects_control_characters_without_leaking_them() {
        let raw = Operator::new(Memory::default()).unwrap();
        let pg_cfg = encrypted_test_config();
        let pg_store = DataStore::with_operator_for_test(&pg_cfg, raw.clone()).unwrap();

        let bad_payloads = [
            serde_json::json!({
                "uuid": "uuid-\x1b[31mred\r\n",
                "name": "unit-volume",
                "backend": "postgres",
            }),
            serde_json::json!({
                "uuid": "uuid-valid",
                "name": "unit-\x1b[2J\r\nvolume",
                "backend": "postgres",
            }),
            serde_json::json!({
                "uuid": "uuid-valid",
                "name": "../escape",
                "backend": "postgres",
            }),
        ];

        for payload in bad_payloads {
            raw.write(
                "unit-volume/.studiofs-volume",
                serde_json::to_vec(&payload).unwrap(),
            )
            .await
            .unwrap();
            let err = pg_store.read_volume_marker().await.unwrap_err();
            assert!(
                matches!(err, DataError::InvalidVolumeMarker(_)),
                "expected InvalidVolumeMarker, got {err:?}"
            );
            let rendered = err.to_string();
            assert!(
                !rendered.chars().any(char::is_control),
                "error string must not contain control chars: {rendered:?}"
            );
        }

        // claim_volume_marker also rejects control characters in volume_uuid.
        let mut bad_cfg = pg_cfg.clone();
        bad_cfg.volume_uuid = "uuid-\x1b[31m".into();
        let bad_store = DataStore::with_operator_for_test(&bad_cfg, raw.clone()).unwrap();
        let err = bad_store
            .claim_volume_marker(VolumeMarkerBackend::Postgres)
            .await
            .unwrap_err();
        assert!(matches!(err, DataError::InvalidVolumeMarker(_)));
        assert!(!err.to_string().chars().any(char::is_control));
    }

    #[tokio::test]
    async fn volume_marker_claim_lost_race_reads_winner_back() {
        let raw = Operator::new(Memory::default()).unwrap();
        let pg_cfg = encrypted_test_config();
        let foreign = VolumeMarker {
            uuid: "22222222-3333-4444-8555-666666666666".into(),
            name: pg_cfg.volume_name.clone(),
            backend: VolumeMarkerBackend::Redis,
        };
        for err_kind in [
            opendal::ErrorKind::ConditionNotMatch,
            opendal::ErrorKind::AlreadyExists,
            opendal::ErrorKind::Conflict,
        ] {
            raw.write(
                "unit-volume/.studiofs-volume",
                serde_json::to_vec(&foreign).unwrap(),
            )
            .await
            .unwrap();

            let racing_op = raw.clone().layer(TestLayer::LoseConditionalWrite(err_kind));
            let pg_store = DataStore::with_operator_for_test(&pg_cfg, racing_op.clone()).unwrap();
            assert_eq!(
                pg_store
                    .claim_volume_marker(VolumeMarkerBackend::Postgres)
                    .await
                    .unwrap(),
                VolumeMarkerClaim::Foreign(foreign.clone())
            );

            // If the concurrent winner had our own UUID, losing the conditional write returns AlreadyOurs.
            let ours = VolumeMarker {
                uuid: pg_cfg.volume_uuid.clone(),
                name: pg_cfg.volume_name.clone(),
                backend: VolumeMarkerBackend::Postgres,
            };
            raw.write(
                "unit-volume/.studiofs-volume",
                serde_json::to_vec(&ours).unwrap(),
            )
            .await
            .unwrap();
            assert_eq!(
                pg_store
                    .claim_volume_marker(VolumeMarkerBackend::Postgres)
                    .await
                    .unwrap(),
                VolumeMarkerClaim::AlreadyOurs(ours)
            );
        }
    }

    #[test]
    fn object_keys_do_not_split_utf8() {
        let mut config = encrypted_test_config();
        config.data_prefix = "tenant/demo/".into();
        let store =
            DataStore::with_operator_for_test(&config, Operator::new(Memory::default()).unwrap())
                .unwrap();
        for id in ["a界bc", "abc界", "abc"] {
            assert_eq!(store.object_key(id), format!("tenant/demo/{id}"));
        }
        assert_eq!(store.object_key("abcd"), "tenant/demo/ab/cd/abcd");
        assert_eq!(store.object_key("abcd界"), "tenant/demo/ab/cd/abcd界");
        assert_eq!(store.object_key("éé"), "tenant/demo/é/é/éé");
    }

    #[tokio::test]
    async fn generic_object_lifecycle_uses_configured_data_prefix() {
        let raw = Operator::new(Memory::default()).unwrap();
        let mut config = encrypted_test_config();
        config.data_prefix = "tenant/demo".into();
        let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();
        let object_id = "aabbccdd";
        let key = store.object_key(object_id);

        assert_eq!(key, "tenant/demo/aa/bb/aabbccdd");
        store
            .put_object(object_id, Bytes::from_static(b"payload"))
            .await
            .unwrap();
        assert!(raw.exists(&key).await.unwrap());

        store.delete_object(object_id).await.unwrap();
        assert!(!raw.exists(&key).await.unwrap());
    }

    #[tokio::test]
    async fn delete_by_key_rejects_key_outside_volume_scope() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();

        let error = store
            .delete_by_key("other-volume/object")
            .await
            .unwrap_err();

        assert!(matches!(error, DataError::InvalidObjectKey(_)));
    }

    #[tokio::test]
    async fn delete_by_key_rejects_path_segments() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();

        for key in [
            "unit-volume/../other-volume/object",
            "unit-volume\\objects\\object",
        ] {
            let error = store.delete_by_key(key).await.unwrap_err();

            assert!(matches!(error, DataError::InvalidObjectKey(_)));
        }
    }

    #[tokio::test]
    async fn list_object_entries_rejects_prefix_outside_volume_scope() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store =
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap();

        let error = match store.list_object_entries("other-volume/objects/").await {
            Ok(_) => panic!("invalid list prefix must be rejected"),
            Err(error) => error,
        };

        assert!(matches!(error, DataError::InvalidObjectKey(_)));
    }

    fn deterministic_random_bytes(len: usize) -> Bytes {
        let mut state: u64 = 0x9e37_79b9_7f4a_7c15;
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            state ^= state >> 12;
            state ^= state << 25;
            state ^= state >> 27;
            let word = state.wrapping_mul(0x2545_f491_4f6c_dd1d).to_le_bytes();
            let take = (len - out.len()).min(word.len());
            out.extend_from_slice(&word[..take]);
        }
        Bytes::from(out)
    }

    fn compressible_bytes(len: usize) -> Bytes {
        let pattern = b"studiofs-compressible-fragment-payload-0123456789-abcdef\n";
        let mut out = Vec::with_capacity(len);
        while out.len() < len {
            let take = (len - out.len()).min(pattern.len());
            out.extend_from_slice(&pattern[..take]);
        }
        Bytes::from(out)
    }

    #[tokio::test]
    async fn prepare_payload_raw_probe_fallback_holds_only_actual_frame_permits() {
        let admission = Arc::new(Semaphore::new(16));
        let observed = admission.clone();
        let store = DataStore::with_operator_for_test(
            &encrypted_test_config(),
            Operator::new(Memory::default()).unwrap(),
        )
        .unwrap();
        let prepared = store
            .prepare_payload_with_admission(
                "unit-volume/objects/0001/probe",
                deterministic_random_bytes(DEFAULT_SFEC_FRAME_SIZE + 1),
                CompressionPolicy::zstd_default(),
                &admission,
                move || {
                    assert_eq!(16 - observed.available_permits(), 2);
                },
            )
            .await
            .unwrap();
        assert_eq!(
            prepared.compression_outcome,
            Some(FragmentUploadOutcome::Raw(StoreRawReason::ProbeSkipped))
        );
        assert_eq!(admission.available_permits(), 16);
    }

    #[tokio::test]
    async fn prepare_payload_v3_returns_compression_permits_before_sealing() {
        let admission = Arc::new(Semaphore::new(16));
        let observed = admission.clone();
        let store = DataStore::with_operator_for_test(
            &encrypted_test_config(),
            Operator::new(Memory::default()).unwrap(),
        )
        .unwrap();
        // Eight compression chunks fit into one SFEC frame after compression.
        let prepared = store
            .prepare_payload_with_admission(
                "unit-volume/objects/0001/compressed",
                compressible_bytes(1024 * 1024),
                CompressionPolicy::zstd_default(),
                &admission,
                move || assert_eq!(16 - observed.available_permits(), 1),
            )
            .await
            .unwrap();
        assert_eq!(
            prepared.compression_outcome,
            Some(FragmentUploadOutcome::V3)
        );
        assert_eq!(prepared.plaintext_len().div_ceil(SMALL_SFEC_FRAME_SIZE), 1);
        assert_eq!(admission.available_permits(), 16);
    }

    #[tokio::test]
    async fn rustcrypto_upload_ledger_hashes_stfs_before_encryption() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let prepared = store
            .prepare_payload_with_policy(
                "objects/kat",
                Bytes::from_static(b"abc"),
                CompressionPolicy::off(),
            )
            .await
            .unwrap();
        assert_eq!(
            prepared.stfs_sha256(),
            [
                0xef, 0x5c, 0x62, 0xa1, 0x0c, 0x4c, 0x55, 0x18, 0xf7, 0x92, 0x54, 0x78, 0x5c, 0x61,
                0x9b, 0x85, 0x85, 0xc9, 0xf6, 0xd1, 0x2c, 0x58, 0xd0, 0x68, 0x22, 0xc5, 0x4f, 0xed,
                0xca, 0x31, 0xa1, 0x89
            ]
        );
    }

    #[tokio::test]
    async fn prepare_payload_policy_off_writes_v2_and_zstd_writes_v3_or_v2_for_random() {
        use crate::compression::decode_object_with_checksum;
        use crate::envelope::{DEFAULT_SFEC_FRAME_SIZE, SMALL_SFEC_FRAME_SIZE, SfecEnvelope};
        use crate::object::{VERSION, VERSION_V3};

        let raw = Operator::new(Memory::default()).unwrap();
        let mut config = encrypted_test_config();
        // The read clone builds a runtime operator, but decoding below performs no I/O on it.
        config.endpoint = "http://127.0.0.1:9000".into();
        let store = DataStore::with_operator_for_test(&config, raw.clone()).unwrap();
        let compressible = compressible_bytes(256 * 1024);
        let random = deterministic_random_bytes(256 * 1024);

        // 1. Policy `off`: STFS v2 with 1 MiB SFEC frames.
        let key_off = "unit-volume/objects/0001/policy-off";
        let prepared_off = store
            .prepare_payload_with_policy(key_off, compressible.clone(), CompressionPolicy::off())
            .await
            .unwrap();
        let stats_off = store
            .put_prepared_by_key(key_off, prepared_off)
            .await
            .unwrap();
        let raw_off = raw.read(key_off).await.unwrap().to_bytes();
        let env_off = SfecEnvelope::parse(raw_off.clone()).unwrap();
        assert_eq!(
            env_off.header().frame_size(),
            DEFAULT_SFEC_FRAME_SIZE as u32
        );
        let (stfs_off, _) = store.get_payload_by_key_with_stats(key_off).await.unwrap();
        let header_off =
            ObjectHeader::from_bytes(&stfs_off.slice(..ObjectHeader::SIZE).to_bytes()).unwrap();
        assert_eq!(header_off.version, VERSION);
        assert_eq!(stats_off.logical_bytes, compressible.len() as u64);
        assert_eq!(stats_off.encrypted_bytes, raw_off.len() as u64);
        let (decoded_off, _) = decode_object_with_checksum(stfs_off).await.unwrap();
        assert_eq!(decoded_off, compressible);

        // 2. Policy `zstd` with compressible data: STFS v3 with 64 KiB SFEC frames.
        let key_v3 = "unit-volume/objects/0001/policy-zstd-compressible";
        let prepared_v3 = store
            .prepare_payload_with_policy(
                key_v3,
                compressible.clone(),
                CompressionPolicy::zstd_default(),
            )
            .await
            .unwrap();
        let stats_v3 = store
            .put_prepared_by_key(key_v3, prepared_v3)
            .await
            .unwrap();
        let raw_v3 = raw.read(key_v3).await.unwrap().to_bytes();
        let env_v3 = SfecEnvelope::parse(raw_v3.clone()).unwrap();
        assert_eq!(env_v3.header().frame_size(), SMALL_SFEC_FRAME_SIZE as u32);
        let (stfs_v3, _) = store.get_payload_by_key_with_stats(key_v3).await.unwrap();
        let header_v3 =
            ObjectHeader::from_bytes(&stfs_v3.slice(..ObjectHeader::SIZE).to_bytes()).unwrap();
        assert_eq!(header_v3.version, VERSION_V3);
        assert_eq!(stats_v3.logical_bytes, compressible.len() as u64);
        assert_eq!(stats_v3.encrypted_bytes, raw_v3.len() as u64);
        assert!(
            stats_v3.encrypted_bytes < stats_v3.logical_bytes,
            "compressed v3 object should be smaller than logical payload"
        );
        let (decoded_v3, _) = decode_object_with_checksum(stfs_v3).await.unwrap();
        assert_eq!(decoded_v3, compressible);

        // 3. Policy `zstd` with random data: store raw -> STFS v2 with 1 MiB SFEC frames.
        let key_raw = "unit-volume/objects/0001/policy-zstd-random";
        let prepared_raw = store
            .prepare_payload_with_policy(key_raw, random.clone(), CompressionPolicy::zstd_default())
            .await
            .unwrap();
        let stats_raw = store
            .put_prepared_by_key(key_raw, prepared_raw)
            .await
            .unwrap();
        let raw_rand = raw.read(key_raw).await.unwrap().to_bytes();
        let env_rand = SfecEnvelope::parse(raw_rand.clone()).unwrap();
        assert_eq!(
            env_rand.header().frame_size(),
            DEFAULT_SFEC_FRAME_SIZE as u32
        );
        let (stfs_rand, _) = store.get_payload_by_key_with_stats(key_raw).await.unwrap();
        let header_rand =
            ObjectHeader::from_bytes(&stfs_rand.slice(..ObjectHeader::SIZE).to_bytes()).unwrap();
        assert_eq!(header_rand.version, VERSION);
        assert_eq!(stats_raw.logical_bytes, random.len() as u64);
        assert_eq!(stats_raw.encrypted_bytes, raw_rand.len() as u64);
        let (decoded_rand, _) = decode_object_with_checksum(stfs_rand).await.unwrap();
        assert_eq!(decoded_rand, random);
        let counts = store.compression_stats();
        assert_eq!(
            counts.logical_bytes_uploaded,
            (3 * compressible.len()) as u64
        );
        assert_eq!(
            counts.stored_bytes_uploaded,
            2 * compressible.len() as u64 + u64::from(header_v3.compressed_size)
        );
        assert_eq!(counts.v3_fragments_uploaded, 1);
        assert_eq!(counts.raw_probe_fragments_uploaded, 1);
        assert_eq!(counts.raw_threshold_fragments_uploaded, 0);
        assert_eq!(counts.decompression_nanos, 0);
        let (stfs, _) = store.get_payload_by_key_with_stats(key_v3).await.unwrap();
        let read_pool = store.clone_for_reads().unwrap();
        read_pool.decode_payload_with_checksum(stfs).await.unwrap();
        assert!(Arc::ptr_eq(
            &store.compression_stats,
            &read_pool.compression_stats
        ));
        let full_nanos = store.compression_stats().decompression_nanos;
        assert!(full_nanos > 0);
        store
            .get_payload_range_by_key_with_stats(key_v3, 0..4096)
            .await
            .unwrap();
        assert!(store.compression_stats().decompression_nanos > full_nanos);
        // Generic objects and preparation alone do not count as successful fragment PUTs.
        store
            .put_by_key("unit-volume/snapshot", Bytes::from_static(b"generic"))
            .await
            .unwrap();
        store
            .prepare_payload_with_policy(key_raw, random, CompressionPolicy::off())
            .await
            .unwrap();
        assert_eq!(
            store.compression_stats().logical_bytes_uploaded,
            counts.logical_bytes_uploaded
        );
    }

    #[tokio::test]
    async fn compression_accounting_counts_final_rejection_only_after_successful_put() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw).unwrap();
        let mut payload = vec![0; crate::compression::PROBE_BYTES];
        payload.extend_from_slice(&deterministic_random_bytes(
            crate::object::CLOUD_FRAGMENT_SIZE - payload.len(),
        ));
        let key = "unit-volume/objects/0001/final-threshold";
        let prepared = store
            .prepare_payload_with_policy(
                key,
                Bytes::from(payload),
                CompressionPolicy::zstd_default(),
            )
            .await
            .unwrap();
        assert_eq!(store.compression_stats().logical_bytes_uploaded, 0);
        assert_eq!(
            prepared.compression_outcome,
            Some(FragmentUploadOutcome::Raw(StoreRawReason::FinalThreshold))
        );
        // A failed PUT does not consume the outcome; a retry counts only on success.
        assert!(
            store
                .put_prepared_by_key("", prepared.clone())
                .await
                .is_err()
        );
        assert_eq!(
            store.compression_stats().raw_threshold_fragments_uploaded,
            0
        );
        store.put_prepared_by_key(key, prepared).await.unwrap();
        let counts = store.compression_stats();
        assert_eq!(
            counts.logical_bytes_uploaded,
            crate::object::CLOUD_FRAGMENT_SIZE as u64
        );
        assert_eq!(counts.stored_bytes_uploaded, counts.logical_bytes_uploaded);
        assert_eq!(counts.raw_threshold_fragments_uploaded, 1);
        assert_eq!(counts.raw_probe_fragments_uploaded, 0);
        assert_eq!(counts.v3_fragments_uploaded, 0);
    }

    #[tokio::test]
    async fn prepare_payload_reads_policy_at_preparation_time_without_rewriting_uploaded() {
        use crate::envelope::{DEFAULT_SFEC_FRAME_SIZE, SMALL_SFEC_FRAME_SIZE, SfecEnvelope};
        use crate::object::{VERSION, VERSION_V3};

        let raw = Operator::new(Memory::default()).unwrap();
        let active_policy = Arc::new(Mutex::new(CompressionPolicy::off()));
        let policy_reader = active_policy.clone();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone())
            .unwrap()
            .with_compression_policy_reader(move || Ok(*policy_reader.lock().unwrap()));

        let payload = compressible_bytes(256 * 1024);

        let key_first = "unit-volume/objects/0002/first-off";
        let prepared_first = store
            .prepare_payload(key_first, payload.clone())
            .await
            .unwrap();
        store
            .put_prepared_by_key(key_first, prepared_first)
            .await
            .unwrap();

        // Switch policy before preparing the second fragment.
        *active_policy.lock().unwrap() = CompressionPolicy::zstd_default();
        let key_second = "unit-volume/objects/0002/second-zstd";
        let prepared_second = store
            .prepare_payload(key_second, payload.clone())
            .await
            .unwrap();
        store
            .put_prepared_by_key(key_second, prepared_second)
            .await
            .unwrap();

        // First uploaded object stays v2 with 1 MiB frames; second is v3 with 64 KiB frames.
        let env_first = SfecEnvelope::parse(raw.read(key_first).await.unwrap().to_bytes()).unwrap();
        let env_second =
            SfecEnvelope::parse(raw.read(key_second).await.unwrap().to_bytes()).unwrap();
        assert_eq!(
            env_first.header().frame_size(),
            DEFAULT_SFEC_FRAME_SIZE as u32
        );
        assert_eq!(
            env_second.header().frame_size(),
            SMALL_SFEC_FRAME_SIZE as u32
        );

        let (stfs_first, _) = store
            .get_payload_by_key_with_stats(key_first)
            .await
            .unwrap();
        let (stfs_second, _) = store
            .get_payload_by_key_with_stats(key_second)
            .await
            .unwrap();
        assert_eq!(
            ObjectHeader::from_bytes(&stfs_first.slice(..ObjectHeader::SIZE).to_bytes())
                .unwrap()
                .version,
            VERSION
        );
        assert_eq!(
            ObjectHeader::from_bytes(&stfs_second.slice(..ObjectHeader::SIZE).to_bytes())
                .unwrap()
                .version,
            VERSION_V3
        );
    }

    #[tokio::test(start_paused = true)]
    async fn prepare_payload_upload_budget_charges_compressed_encrypted_size() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&encrypted_test_config(), raw)
            .unwrap()
            .with_compression_policy_reader(|| Ok(CompressionPolicy::zstd_default()));
        let key = "unit-volume/objects/0003/zstd-budget";
        let payload = compressible_bytes(512 * 1024);

        let prepared = store.prepare_payload(key, payload.clone()).await.unwrap();
        assert!(
            prepared.encrypted_len() < payload.len() / 4,
            "expected strong compression ratio on repetitive payload"
        );
        assert_eq!(prepared.logical_len(), payload.len());

        // 1 Mbps = 125_000 B/s: charging 512 KiB would take >4s, while charging the
        // compressed encrypted size takes well under 1s.
        store.set_payload_limits(Some(1), Some(0));
        let start = tokio::time::Instant::now();
        store.acquire_upload_budget(&prepared).await.unwrap();
        let elapsed = tokio::time::Instant::now() - start;
        assert!(
            elapsed < Duration::from_secs(1),
            "upload budget must charge stored encrypted size, not logical size (elapsed={elapsed:?})"
        );
        let stats = store.put_prepared_by_key(key, prepared).await.unwrap();
        assert_eq!(stats.logical_bytes, payload.len() as u64);
        assert!(stats.encrypted_bytes < stats.logical_bytes);
    }

    #[tokio::test]
    async fn put_snapshot_artifact_is_never_compressed_under_zstd_policy() {
        use crate::envelope::{DEFAULT_SFEC_FRAME_SIZE, SfecEnvelope};

        let raw = Operator::new(Memory::default()).unwrap();
        let config = encrypted_test_config();
        let store = DataStore::with_operator_for_test(&config, raw.clone())
            .unwrap()
            .with_compression_policy_reader(|| Ok(CompressionPolicy::zstd_default()));
        let key = SnapshotArtifactKey::final_artifact(
            &config.data_prefix,
            7,
            &config.volume_uuid,
            &studiofs_meta::snapshot::SnapshotId::parse("unit-volume.2026-10-16T12-00-00.000Z")
                .unwrap(),
        )
        .unwrap();
        let artifact = compressible_bytes(128 * 1024);

        store
            .put_snapshot_artifact(&key, artifact.clone())
            .await
            .unwrap();

        let remote = raw.read(key.as_str()).await.unwrap().to_bytes();
        let env = SfecEnvelope::parse(remote).unwrap();
        assert_eq!(env.header().frame_size(), DEFAULT_SFEC_FRAME_SIZE as u32);
        let decrypted = store.get_snapshot_artifact(&key).await.unwrap().to_bytes();
        assert_eq!(decrypted, artifact);
    }
}
