//! UploadScheduler — adaptive object uploader with AIMD concurrency and retries.
//!
//! This mirrors the fetch-side adaptive control, but for PUT requests.

use crate::aimd::{AimdConfig, AimdController};
use crate::runtime::{TimeoutOrCancel, run_with_timeout_or_cancel, sleep_or_cancel};
use crate::vfs::VfsConfig;
use bytes::Bytes;
use opendal::ErrorKind;
use std::convert::TryFrom;
use std::future::Future;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};
use studiofs_data::store::{DataError, DataStore, PreparedPayload, RemoteObjectWriteStats};
use tokio_util::sync::CancellationToken;
use tracing::{debug, error};

/// Lock-free counters for upload observability.
pub struct UploadMetrics {
    /// Total number of upload attempts made since process start.
    pub attempts: AtomicU64,
    /// Number of uploads that completed successfully.
    pub uploads_ok: AtomicU64,
    /// Number of upload attempts that failed.
    pub uploads_err: AtomicU64,
    /// Number of times an upload request was retried.
    pub retries: AtomicU64,
    /// Number of uploads that exhausted all allowed attempts.
    pub exhausted: AtomicU64,
    /// Number of upload attempts that failed due to request timeouts.
    pub timeout_err: AtomicU64,
    /// Number of errors categorized as temporary.
    pub temporary_err: AtomicU64,
    /// Number of 5xx HTTP/storage responses observed.
    pub status_5xx_err: AtomicU64,
    /// Number of failures classified as network-related.
    pub network_err: AtomicU64,
    /// Total number of plaintext STFS bytes successfully uploaded.
    pub bytes_uploaded: AtomicU64,
    /// Total number of logical (uncompressed) payload bytes successfully uploaded.
    pub logical_bytes_uploaded: AtomicU64,
    /// Number of encrypted remote objects successfully written.
    pub encrypted_objects_written: AtomicU64,
    /// Number of encrypted remote bytes successfully written.
    pub encrypted_bytes_written: AtomicU64,
    /// Number of encryption/config failures observed before remote write.
    pub encrypted_object_write_failures: AtomicU64,
}

impl UploadMetrics {
    fn new() -> Self {
        Self {
            attempts: AtomicU64::new(0),
            uploads_ok: AtomicU64::new(0),
            uploads_err: AtomicU64::new(0),
            retries: AtomicU64::new(0),
            exhausted: AtomicU64::new(0),
            timeout_err: AtomicU64::new(0),
            temporary_err: AtomicU64::new(0),
            status_5xx_err: AtomicU64::new(0),
            network_err: AtomicU64::new(0),
            bytes_uploaded: AtomicU64::new(0),
            logical_bytes_uploaded: AtomicU64::new(0),
            encrypted_objects_written: AtomicU64::new(0),
            encrypted_bytes_written: AtomicU64::new(0),
            encrypted_object_write_failures: AtomicU64::new(0),
        }
    }
}

impl std::fmt::Display for UploadMetrics {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "attempts={} ok={} err={} retries={} exhausted={} timeout={} temporary={} http_5xx={} network={} bytes={} logical_bytes={} encrypted_objects={} encrypted_bytes={} crypto_write_failures={}",
            self.attempts.load(Ordering::Relaxed),
            self.uploads_ok.load(Ordering::Relaxed),
            self.uploads_err.load(Ordering::Relaxed),
            self.retries.load(Ordering::Relaxed),
            self.exhausted.load(Ordering::Relaxed),
            self.timeout_err.load(Ordering::Relaxed),
            self.temporary_err.load(Ordering::Relaxed),
            self.status_5xx_err.load(Ordering::Relaxed),
            self.network_err.load(Ordering::Relaxed),
            self.bytes_uploaded.load(Ordering::Relaxed),
            self.logical_bytes_uploaded.load(Ordering::Relaxed),
            self.encrypted_objects_written.load(Ordering::Relaxed),
            self.encrypted_bytes_written.load(Ordering::Relaxed),
            self.encrypted_object_write_failures.load(Ordering::Relaxed),
        )
    }
}

#[derive(Debug, thiserror::Error)]
/// Errors that can occur while uploading data through the scheduler.
pub enum UploadError {
    /// Upload failed after the configured retry budget was exhausted.
    #[error("upload failed after {attempts} attempts: {source}")]
    Exhausted {
        /// Number of attempts performed before giving up.
        attempts: u32,
        /// Last underlying data layer error observed during upload attempts.
        source: DataError,
    },
    /// Upload operation was cancelled.
    #[error("upload cancelled")]
    Cancelled,
}

/// Remote object write port used by the upload scheduler.
pub trait UploadObjectStore: Send + Sync + 'static {
    /// Payload prepared before throttling, AIMD admission, and request timeout.
    type Prepared: Clone + Send + 'static;

    /// Prepare the compressed (if enabled) and encrypted object without starting
    /// the remote request.
    fn prepare_upload<'a>(
        &'a self,
        key: &'a str,
        payload: Bytes,
    ) -> impl Future<Output = Result<Self::Prepared, DataError>> + Send + 'a;

    /// Wait for the complete object budget before acquiring an AIMD slot.
    fn acquire_upload_budget<'a>(
        &'a self,
        prepared: &'a Self::Prepared,
    ) -> impl Future<Output = Result<(), DataError>> + Send + 'a;

    /// Upload an already-prepared encrypted object to a remote storage key.
    fn put_by_key<'a>(
        &'a self,
        key: &'a str,
        payload: Self::Prepared,
    ) -> impl Future<Output = Result<RemoteObjectWriteStats, DataError>> + Send + 'a;
}

impl UploadObjectStore for DataStore {
    type Prepared = PreparedPayload;

    fn prepare_upload<'a>(
        &'a self,
        key: &'a str,
        payload: Bytes,
    ) -> impl Future<Output = Result<Self::Prepared, DataError>> + Send + 'a {
        DataStore::prepare_payload(self, key, payload)
    }

    fn acquire_upload_budget<'a>(
        &'a self,
        prepared: &'a Self::Prepared,
    ) -> impl Future<Output = Result<(), DataError>> + Send + 'a {
        DataStore::acquire_upload_budget(self, prepared)
    }

    fn put_by_key<'a>(
        &'a self,
        key: &'a str,
        payload: Self::Prepared,
    ) -> impl Future<Output = Result<RemoteObjectWriteStats, DataError>> + Send + 'a {
        DataStore::put_prepared_by_key(self, key, payload)
    }
}

/// Adaptive uploader with AIMD concurrency and per-request retry.
pub struct UploadScheduler<S = DataStore> {
    aimd: AimdController,
    data_store: Arc<S>,
    max_concurrency_hint: usize,
    max_attempts: u32,
    request_timeout: Duration,
    retry_base_delay: Duration,
    retry_max_delay: Duration,
    adaptive_penalty_ms: AtomicU64,
    /// Runtime metrics for upload requests and outcomes.
    pub metrics: UploadMetrics,
}

impl<S> UploadScheduler<S>
where
    S: UploadObjectStore,
{
    /// Creates a new scheduler bound to the supplied data store and configuration.
    pub fn new(data_store: Arc<S>, aimd_config: AimdConfig, config: &VfsConfig) -> Self {
        let max_attempts = config.upload_max_attempts.max(1);
        let request_timeout_s = config.upload_request_timeout_secs.max(1);
        let retry_base_ms = config.upload_retry_base_ms.max(1);
        let retry_max_ms = config.upload_retry_max_ms.max(retry_base_ms);
        let max_concurrency_hint = if aimd_config.max_window.is_finite() {
            aimd_config.max_window.clamp(1.0, usize::MAX as f64).floor() as usize
        } else {
            1
        };

        debug!(
            initial_window = aimd_config.initial_window,
            max_window = aimd_config.max_window,
            max_attempts,
            request_timeout_s,
            retry_base_ms,
            retry_max_ms,
            "UploadScheduler created"
        );

        Self {
            aimd: AimdController::new(aimd_config),
            data_store,
            max_concurrency_hint,
            max_attempts,
            request_timeout: Duration::from_secs(request_timeout_s),
            retry_base_delay: Duration::from_millis(retry_base_ms),
            retry_max_delay: Duration::from_millis(retry_max_ms),
            adaptive_penalty_ms: AtomicU64::new(0),
            metrics: UploadMetrics::new(),
        }
    }

    /// Sets the current adaptive penalty delay, in milliseconds, for future window calculations.
    pub fn set_adaptive_penalty(&self, delay: Duration) {
        let penalty_ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.adaptive_penalty_ms
            .store(penalty_ms, Ordering::Relaxed);
    }

    /// Returns the currently configured adaptive penalty in milliseconds.
    pub fn adaptive_penalty_ms(&self) -> u64 {
        self.adaptive_penalty_ms.load(Ordering::Relaxed)
    }

    /// Prepare a raw fragment payload for upload using the current compression
    /// policy and SFEC encryption without starting the remote request.
    pub async fn prepare(&self, key: &str, payload: Bytes) -> Result<S::Prepared, UploadError> {
        self.data_store
            .prepare_upload(key, payload)
            .await
            .map_err(|source| {
                classify_data_error(&self.metrics, &source);
                UploadError::Exhausted {
                    attempts: 0,
                    source,
                }
            })
    }

    /// Upload a previously prepared payload to `key` with adaptive retries.
    pub async fn put_prepared(
        &self,
        key: &str,
        prepared: S::Prepared,
        cancel_token: &CancellationToken,
    ) -> Result<(), UploadError> {
        let mut last_err: Option<DataError> = None;
        let overall_start = Instant::now();
        let mut attempts_made = 0;

        for attempt in 0..self.max_attempts {
            if cancel_token.is_cancelled() {
                return Err(UploadError::Cancelled);
            }
            attempts_made = attempt + 1;
            self.metrics.attempts.fetch_add(1, Ordering::Relaxed);
            tokio::select! {
                biased;
                _ = cancel_token.cancelled() => return Err(UploadError::Cancelled),
                result = self.data_store.acquire_upload_budget(&prepared) => {
                    result.map_err(|source| UploadError::Exhausted { attempts: attempts_made, source })?;
                }
            }
            let permit = tokio::select! {
                biased;
                _ = cancel_token.cancelled() => return Err(UploadError::Cancelled),
                permit = self.aimd.acquire() => permit,
            };
            let req_start = Instant::now();
            let put_result = run_with_timeout_or_cancel(
                cancel_token,
                self.request_timeout,
                self.data_store.put_by_key(key, prepared.clone()),
            )
            .await;
            let req_ms = req_start.elapsed().as_millis();

            match put_result {
                TimeoutOrCancel::Completed(Ok(stats)) => {
                    permit.success();
                    self.metrics.uploads_ok.fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .bytes_uploaded
                        .fetch_add(stats.plaintext_bytes, Ordering::Relaxed);
                    self.metrics
                        .logical_bytes_uploaded
                        .fetch_add(stats.logical_bytes, Ordering::Relaxed);
                    self.metrics
                        .encrypted_objects_written
                        .fetch_add(1, Ordering::Relaxed);
                    self.metrics
                        .encrypted_bytes_written
                        .fetch_add(stats.encrypted_bytes, Ordering::Relaxed);
                    debug!(
                        key,
                        logical_bytes = stats.logical_bytes,
                        plaintext_bytes = stats.plaintext_bytes,
                        encrypted_bytes = stats.encrypted_bytes,
                        req_ms,
                        total_ms = overall_start.elapsed().as_millis() as u64,
                        attempt,
                        "S3 PUT ok"
                    );
                    return Ok(());
                }
                TimeoutOrCancel::Completed(Err(e)) => {
                    self.metrics.uploads_err.fetch_add(1, Ordering::Relaxed);
                    classify_data_error(&self.metrics, &e);
                    let retryable = e.is_retryable();

                    if retryable {
                        permit.failure();
                    } else {
                        drop(permit);
                    }

                    if retryable && attempt + 1 < self.max_attempts {
                        let delay = self
                            .retry_base_delay
                            .saturating_mul(2u32.saturating_pow(attempt))
                            .min(self.retry_max_delay);
                        self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                        debug!(
                            attempt = attempt + 1,
                            max = self.max_attempts,
                            key,
                            req_ms,
                            delay_ms = delay.as_millis() as u64,
                            error = %e,
                            "upload failed, retrying"
                        );
                        if !sleep_or_cancel(cancel_token, delay).await {
                            return Err(UploadError::Cancelled);
                        }
                    } else if retryable {
                        debug!(
                            attempts = self.max_attempts,
                            key,
                            req_ms,
                            total_ms = overall_start.elapsed().as_millis() as u64,
                            error = %e,
                            "upload exhausted all retries"
                        );
                    } else {
                        error!(
                            key,
                            req_ms,
                            total_ms = overall_start.elapsed().as_millis() as u64,
                            error = %e,
                            "upload failed with non-retryable error"
                        );
                    }

                    last_err = Some(e);
                    if !retryable {
                        break;
                    }
                }
                TimeoutOrCancel::TimedOut => {
                    permit.failure();
                    self.metrics.uploads_err.fetch_add(1, Ordering::Relaxed);
                    self.metrics.timeout_err.fetch_add(1, Ordering::Relaxed);

                    let timeout_err = DataError::Storage(format!(
                        "request timeout after {}s",
                        self.request_timeout.as_secs()
                    ));

                    if attempt + 1 < self.max_attempts {
                        let delay = self
                            .retry_base_delay
                            .saturating_mul(2u32.saturating_pow(attempt))
                            .min(self.retry_max_delay);
                        self.metrics.retries.fetch_add(1, Ordering::Relaxed);
                        debug!(
                            attempt = attempt + 1,
                            max = self.max_attempts,
                            key,
                            timeout_s = self.request_timeout.as_secs(),
                            delay_ms = delay.as_millis() as u64,
                            "upload timed out, retrying"
                        );
                        if !sleep_or_cancel(cancel_token, delay).await {
                            return Err(UploadError::Cancelled);
                        }
                    } else {
                        debug!(
                            attempts = self.max_attempts,
                            key,
                            total_ms = overall_start.elapsed().as_millis() as u64,
                            "upload timed out, all retries exhausted"
                        );
                    }

                    last_err = Some(timeout_err);
                }
                TimeoutOrCancel::Cancelled => {
                    return Err(UploadError::Cancelled);
                }
            }
        }

        self.metrics.exhausted.fetch_add(1, Ordering::Relaxed);
        let source = last_err.unwrap_or_else(|| {
            DataError::Storage("upload exhausted without any captured error".to_string())
        });
        Err(UploadError::Exhausted {
            attempts: attempts_made,
            source,
        })
    }

    /// Prepare and upload raw fragment bytes to `key` with adaptive retries.
    pub async fn put(
        &self,
        key: &str,
        payload: Bytes,
        cancel_token: &CancellationToken,
    ) -> Result<(), UploadError> {
        let prepared = self.prepare(key, payload).await?;
        self.put_prepared(key, prepared, cancel_token).await
    }

    /// Returns the current AIMD window size as a floating-point control value.
    pub fn window(&self) -> f64 {
        self.aimd.window()
    }

    /// Returns the number of requests currently in flight.
    pub fn in_flight(&self) -> usize {
        self.aimd.in_flight()
    }

    /// Returns the effective concurrency cap for upload scheduling.
    pub fn max_concurrency_hint(&self) -> usize {
        self.max_concurrency_hint.max(1)
    }

    /// Log a periodic summary line for upload pipeline health.
    pub fn log_stats(&self, pending: usize, pending_age_p95_ms: u64, pending_age_max_ms: u64) {
        self.log_stats_with_ages(pending, || (pending_age_p95_ms, pending_age_max_ms));
    }

    pub(crate) fn log_stats_with_ages(&self, pending: usize, sample: impl FnOnce() -> (u64, u64)) {
        if upload_log_is_idle(pending, self.aimd.in_flight()) {
            return;
        }
        // Let the actual debug callsite filter the scan. Both fields share one sample.
        let ages = std::cell::LazyCell::new(sample);
        debug!(
            window = format!("{:.1}", self.aimd.window()),
            inflight = self.aimd.in_flight(),
            pending,
            pending_age_p95_ms = ages.0,
            pending_age_max_ms = ages.1,
            "upload: {}",
            self.metrics,
        );
    }
}

/// Indicates whether upload logging is considered idle.
///
/// The scheduler treats pending and in-flight work as idle only when both are zero.
pub(crate) fn upload_log_is_idle(pending: usize, inflight: usize) -> bool {
    pending == 0 && inflight == 0
}

fn classify_data_error(metrics: &UploadMetrics, err: &DataError) {
    if matches!(
        err,
        DataError::InvalidCryptoConfig(_) | DataError::Crypto(_)
    ) {
        metrics
            .encrypted_object_write_failures
            .fetch_add(1, Ordering::Relaxed);
    }
    if let DataError::OpenDal(oe) = err {
        if oe.is_temporary() {
            metrics.temporary_err.fetch_add(1, Ordering::Relaxed);
        }
        let kind = oe.kind();
        if kind == ErrorKind::Unexpected {
            let msg = oe.to_string();
            if msg.contains("status: 5")
                || msg.contains(" 500")
                || msg.contains(" 502")
                || msg.contains(" 503")
                || msg.contains(" 504")
            {
                metrics.status_5xx_err.fetch_add(1, Ordering::Relaxed);
            }
            if msg.contains("send http request")
                || msg.contains("error sending request")
                || msg.contains("connection")
                || msg.contains("timed out")
            {
                metrics.network_err.fetch_add(1, Ordering::Relaxed);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::{UploadError, UploadObjectStore, UploadScheduler, upload_log_is_idle};
    use crate::AimdConfig;
    use crate::vfs::VfsConfig;
    use bytes::Bytes;
    use opendal::{Operator, services::Memory};
    use parking_lot::Mutex;
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};
    use std::time::Duration;
    use studiofs_data::envelope::SFEC_MAGIC;
    use studiofs_data::object::{MAGIC as STFS_MAGIC, create_object_buffer};
    use studiofs_data::{
        crypto::CryptoError,
        store::{
            DataError, DataStore, DataStoreConfig, DataStoreCryptoConfig, RemoteObjectWriteStats,
        },
    };
    use studiofs_meta::{EncryptionConfig, EncryptionContractError};
    use tokio_util::sync::CancellationToken;

    fn encrypted_test_config() -> DataStoreConfig {
        DataStoreConfig {
            endpoint: "memory://".into(),
            bucket: "unit-test".into(),
            access_key: "access".into(),
            secret_key: "secret".into(),
            rotating_credentials: None,
            region: "us-east-1".into(),
            volume_name: "unit-volume".into(),
            data_prefix: "unit-volume/objects/".into(),
            volume_uuid: "scheduler-upload-test-volume".into(),
            crypto: DataStoreCryptoConfig::from(EncryptionConfig::new([0x51; 32])),
        }
    }

    fn upload_test_config() -> VfsConfig {
        VfsConfig {
            upload_max_attempts: 2,
            upload_retry_base_ms: 1,
            upload_retry_max_ms: 1,
            upload_request_timeout_secs: 5,
            ..VfsConfig::default()
        }
    }

    #[test]
    fn pending_descriptor_selection_samples_ages_only_for_active_debug_events() {
        let scheduler = UploadScheduler::new(
            Arc::new(NonRetryableUploadStore {
                attempts: AtomicU64::new(0),
            }),
            AimdConfig::upload_default(),
            &upload_test_config(),
        );
        for (level, expected) in [(tracing::Level::INFO, 0), (tracing::Level::DEBUG, 1)] {
            let subscriber = tracing_subscriber::fmt()
                .with_max_level(level)
                .with_writer(std::io::sink)
                .finish();
            tracing::subscriber::with_default(subscriber, || {
                let mut samples = 0;
                for pending in [0, 4] {
                    scheduler.log_stats_with_ages(pending, || {
                        samples += 1;
                        (7, 9)
                    });
                }
                assert_eq!(samples, expected);
            });
        }
    }

    #[test]
    fn idle_upload_info_log_is_compact() {
        assert!(upload_log_is_idle(0, 0));
        assert!(!upload_log_is_idle(1, 0));
        assert!(!upload_log_is_idle(0, 1));
    }

    #[test]
    fn crypto_failures_are_not_upload_retryable() {
        assert!(!DataError::InvalidCryptoConfig(EncryptionContractError::Disabled).is_retryable());
        assert!(!DataError::Crypto(CryptoError::AuthenticationFailed).is_retryable());
    }

    #[tokio::test]
    async fn scheduler_writes_sfec_remote_object_from_plaintext_stfs_payload() {
        let raw = Operator::new(Memory::default()).unwrap();
        let store = Arc::new(
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone()).unwrap(),
        );
        let scheduler = UploadScheduler::new(
            store.clone(),
            AimdConfig::upload_default(),
            &upload_test_config(),
        );
        let raw_payload = Bytes::from_static(b"upload plaintext");
        let expected_stfs = create_object_buffer(raw_payload.clone()).unwrap();
        assert!(expected_stfs.to_bytes().starts_with(STFS_MAGIC));

        let key = "unit-volume/objects/aa/bb/scheduler-upload";
        scheduler
            .put(key, raw_payload.clone(), &CancellationToken::new())
            .await
            .unwrap();

        let remote_bytes = raw.read(key).await.unwrap().to_bytes();
        assert!(remote_bytes.starts_with(SFEC_MAGIC));
        assert!(!remote_bytes.starts_with(STFS_MAGIC));
        assert!(remote_bytes.len() > expected_stfs.len());
        assert_eq!(
            store.get_by_key(key).await.unwrap().to_bytes(),
            expected_stfs.to_bytes()
        );
        assert_eq!(
            scheduler
                .metrics
                .encrypted_objects_written
                .load(Ordering::Relaxed),
            1
        );
        assert_eq!(
            scheduler
                .metrics
                .encrypted_bytes_written
                .load(Ordering::Relaxed),
            remote_bytes.len() as u64
        );
        assert_eq!(
            scheduler
                .metrics
                .logical_bytes_uploaded
                .load(Ordering::Relaxed),
            raw_payload.len() as u64
        );
        assert!(
            scheduler
                .metrics
                .encrypted_bytes_written
                .load(Ordering::Relaxed)
                > scheduler.metrics.bytes_uploaded.load(Ordering::Relaxed)
        );
    }

    #[derive(Default)]
    struct AdmissionStore {
        budgets: AtomicU64,
        puts: AtomicU64,
    }

    impl UploadObjectStore for AdmissionStore {
        type Prepared = Bytes;

        async fn prepare_upload(&self, _key: &str, payload: Bytes) -> Result<Bytes, DataError> {
            Ok(payload)
        }

        async fn acquire_upload_budget(&self, _prepared: &Bytes) -> Result<(), DataError> {
            self.budgets.fetch_add(1, Ordering::Relaxed);
            Ok(())
        }

        async fn put_by_key(
            &self,
            _key: &str,
            data: Bytes,
        ) -> Result<RemoteObjectWriteStats, DataError> {
            self.puts.fetch_add(1, Ordering::Relaxed);
            let len = data.len() as u64;
            Ok(RemoteObjectWriteStats {
                plaintext_bytes: len,
                logical_bytes: len,
                encrypted_bytes: len,
            })
        }
    }

    #[tokio::test]
    async fn cancel_while_waiting_for_aimd() {
        use std::task::Poll;

        let store = Arc::new(AdmissionStore::default());
        let scheduler = UploadScheduler::new(
            Arc::clone(&store),
            AimdConfig {
                initial_window: 1.0,
                min_window: 1.0,
                max_window: 1.0,
                ..AimdConfig::upload_default()
            },
            &upload_test_config(),
        );
        let held = scheduler.aimd.try_acquire().expect("only slot");
        let token = CancellationToken::new();
        let data = Bytes::from_static(b"batch");
        let mut waiting = std::pin::pin!(scheduler.put_prepared("first", data.clone(), &token));
        assert!(futures::poll!(&mut waiting).is_pending());
        assert_eq!(store.budgets.load(Ordering::Relaxed), 1);
        assert_eq!(store.puts.load(Ordering::Relaxed), 0);

        token.cancel();
        let outcome = futures::poll!(&mut waiting);
        assert!(
            matches!(outcome, Poll::Ready(Err(UploadError::Cancelled))),
            "cancelled waiter while slot is held: {outcome:?}"
        );
        assert_eq!(store.budgets.load(Ordering::Relaxed), 1);
        assert_eq!(store.puts.load(Ordering::Relaxed), 0);
        assert_eq!(scheduler.in_flight(), 1);
        assert_eq!(scheduler.window(), 1.0);
        assert_eq!(scheduler.aimd.total_successes(), 0);
        assert_eq!(scheduler.aimd.total_failures(), 0);
        let metrics = &scheduler.metrics;
        assert_eq!(metrics.attempts.load(Ordering::Relaxed), 1);
        assert_eq!(metrics.uploads_ok.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.uploads_err.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.retries.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.exhausted.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.timeout_err.load(Ordering::Relaxed), 0);
        assert_eq!(metrics.bytes_uploaded.load(Ordering::Relaxed), 0);

        drop(held);
        scheduler
            .put_prepared("next", data, &CancellationToken::new())
            .await
            .expect("ordinary admission after cancellation");
        assert_eq!(store.budgets.load(Ordering::Relaxed), 2);
        assert_eq!(store.puts.load(Ordering::Relaxed), 1);
        assert_eq!(scheduler.in_flight(), 0);
        assert_eq!(scheduler.aimd.total_successes(), 1);
        assert_eq!(metrics.attempts.load(Ordering::Relaxed), 2);
        assert_eq!(metrics.uploads_ok.load(Ordering::Relaxed), 1);
    }

    #[derive(Default)]
    struct RetryOnceUploadStore {
        attempts: AtomicU64,
        budget_delay: Duration,
        prepare_error: bool,
        payloads: Mutex<Vec<(String, Bytes)>>,
    }

    impl UploadObjectStore for RetryOnceUploadStore {
        type Prepared = Bytes;

        async fn prepare_upload(&self, _key: &str, payload: Bytes) -> Result<Bytes, DataError> {
            if self.prepare_error {
                Err(DataError::InvalidCryptoConfig(
                    studiofs_meta::EncryptionContractError::Disabled,
                ))
            } else {
                Ok(payload)
            }
        }

        async fn acquire_upload_budget(&self, _prepared: &Bytes) -> Result<(), DataError> {
            tokio::time::sleep(self.budget_delay).await;
            Ok(())
        }

        async fn put_by_key(
            &self,
            key: &str,
            data: Bytes,
        ) -> Result<RemoteObjectWriteStats, DataError> {
            let plaintext_bytes = data.len() as u64;
            self.payloads.lock().push((key.to_string(), data));
            let attempt = self.attempts.fetch_add(1, Ordering::Relaxed);
            if attempt == 0 {
                return Err(DataError::Storage("temporary encrypted put failure".into()));
            }
            Ok(RemoteObjectWriteStats {
                plaintext_bytes,
                logical_bytes: plaintext_bytes,
                encrypted_bytes: plaintext_bytes + 16,
            })
        }
    }

    #[tokio::test]
    async fn prepare_upload_error_updates_crypto_failure_metric() {
        let store = Arc::new(RetryOnceUploadStore {
            prepare_error: true,
            ..Default::default()
        });
        let scheduler =
            UploadScheduler::new(store, AimdConfig::upload_default(), &upload_test_config());
        assert!(
            scheduler
                .put(
                    "bad-config",
                    Bytes::from_static(b"payload"),
                    &CancellationToken::new()
                )
                .await
                .is_err()
        );
        assert_eq!(
            scheduler
                .metrics
                .encrypted_object_write_failures
                .load(Ordering::Relaxed),
            1
        );
    }

    #[tokio::test(start_paused = true)]
    async fn upload_budget_wait_is_outside_request_timeout() {
        let store = Arc::new(RetryOnceUploadStore {
            attempts: AtomicU64::new(1),
            budget_delay: Duration::from_secs(10),
            ..Default::default()
        });
        let scheduler =
            UploadScheduler::new(store, AimdConfig::upload_default(), &upload_test_config());
        scheduler
            .put(
                "budget-timeout",
                Bytes::from_static(b"payload"),
                &CancellationToken::new(),
            )
            .await
            .expect("ten-second budget wait must not consume five-second request timeout");
        assert_eq!(scheduler.metrics.timeout_err.load(Ordering::Relaxed), 0);
    }

    struct NonRetryableUploadStore {
        attempts: AtomicU64,
    }

    impl UploadObjectStore for NonRetryableUploadStore {
        type Prepared = Bytes;

        async fn prepare_upload(&self, _key: &str, payload: Bytes) -> Result<Bytes, DataError> {
            Ok(payload)
        }

        async fn acquire_upload_budget(&self, _prepared: &Bytes) -> Result<(), DataError> {
            Ok(())
        }

        async fn put_by_key(
            &self,
            _key: &str,
            _data: Bytes,
        ) -> Result<RemoteObjectWriteStats, DataError> {
            self.attempts.fetch_add(1, Ordering::Relaxed);
            Err(DataError::Crypto(CryptoError::AuthenticationFailed))
        }
    }

    #[tokio::test]
    async fn scheduler_reports_actual_attempts_for_non_retryable_upload_failure() {
        let store = Arc::new(NonRetryableUploadStore {
            attempts: AtomicU64::new(0),
        });
        let scheduler = UploadScheduler::new(
            store.clone(),
            AimdConfig::upload_default(),
            &upload_test_config(),
        );
        let plaintext_object = Bytes::from_static(b"non retryable plaintext");

        let err = scheduler
            .put(
                "unit-volume/objects/aa/bb/non-retryable-upload",
                plaintext_object,
                &CancellationToken::new(),
            )
            .await
            .expect_err("non-retryable upload failure should be reported");

        match err {
            UploadError::Exhausted { attempts, source } => {
                assert_eq!(attempts, 1);
                assert!(matches!(
                    source,
                    DataError::Crypto(CryptoError::AuthenticationFailed)
                ));
            }
            other => panic!("expected exhausted upload error, got {other:?}"),
        }
        assert_eq!(store.attempts.load(Ordering::Relaxed), 1);
        assert_eq!(scheduler.metrics.retries.load(Ordering::Relaxed), 0);
    }

    #[tokio::test]
    async fn scheduler_retries_after_retryable_encrypted_put_failure() {
        let store = Arc::new(RetryOnceUploadStore::default());
        let scheduler = UploadScheduler::new(
            store.clone(),
            AimdConfig::upload_default(),
            &upload_test_config(),
        );
        let plaintext_object = Bytes::from_static(b"retry plaintext");

        scheduler
            .put(
                "unit-volume/objects/aa/bb/retry-upload",
                plaintext_object.clone(),
                &CancellationToken::new(),
            )
            .await
            .unwrap();

        assert_eq!(store.attempts.load(Ordering::Relaxed), 2);
        let payloads = store.payloads.lock();
        assert_eq!(payloads.len(), 2);
        assert!(payloads.iter().all(|(_, bytes)| bytes == &plaintext_object));
        assert_eq!(scheduler.metrics.retries.load(Ordering::Relaxed), 1);
        assert_eq!(scheduler.metrics.uploads_ok.load(Ordering::Relaxed), 1);
    }

    #[tokio::test]
    async fn scheduler_reads_redb_compression_policy_at_preparation_time() {
        use studiofs_data::compression::decode_object_with_checksum;
        use studiofs_data::envelope::{
            DEFAULT_SFEC_FRAME_SIZE, SMALL_SFEC_FRAME_SIZE, SfecEnvelope,
        };
        use studiofs_data::object::{ObjectHeader, VERSION, VERSION_V3};
        use studiofs_meta::RedbMetaEngine;
        use studiofs_meta::trash::{CompressionPolicy, MetaVolumeSettings};

        let tmp = studiofs_test_support::workspace_target_tempdir("upload-policy-");
        let meta = Arc::new(RedbMetaEngine::open(tmp.path().join("meta.redb")).unwrap());
        let raw = Operator::new(Memory::default()).unwrap();
        let meta_for_store = meta.clone();
        let store = Arc::new(
            DataStore::with_operator_for_test(&encrypted_test_config(), raw.clone())
                .unwrap()
                .with_compression_policy_reader(move || {
                    meta_for_store
                        .volume_settings()
                        .map(|s| s.compression)
                        .map_err(|err| DataError::Storage(err.to_string()))
                }),
        );
        let scheduler = UploadScheduler::new(
            store.clone(),
            AimdConfig::upload_default(),
            &upload_test_config(),
        );

        let payload =
            Bytes::from(b"upload-scheduler-compressible-pattern-0123456789\n".repeat(4096));
        let key_off = "unit-volume/objects/aa/bb/redb-policy-off";
        scheduler
            .put(key_off, payload.clone(), &CancellationToken::new())
            .await
            .unwrap();

        // Update redb volume settings to zstd:3 before preparing the next object.
        meta.compare_and_set_compression(0, CompressionPolicy::zstd_default())
            .unwrap()
            .expect("CAS compression to zstd:3");

        let key_zstd = "unit-volume/objects/aa/bb/redb-policy-zstd";
        scheduler
            .put(key_zstd, payload.clone(), &CancellationToken::new())
            .await
            .unwrap();

        let env_off = SfecEnvelope::parse(raw.read(key_off).await.unwrap().to_bytes()).unwrap();
        let env_zstd = SfecEnvelope::parse(raw.read(key_zstd).await.unwrap().to_bytes()).unwrap();
        assert_eq!(
            env_off.header().frame_size(),
            DEFAULT_SFEC_FRAME_SIZE as u32
        );
        assert_eq!(env_zstd.header().frame_size(), SMALL_SFEC_FRAME_SIZE as u32);

        let (stfs_off, _) = store.get_payload_by_key_with_stats(key_off).await.unwrap();
        let (stfs_zstd, _) = store.get_payload_by_key_with_stats(key_zstd).await.unwrap();
        assert_eq!(
            ObjectHeader::from_bytes(&stfs_off.slice(..ObjectHeader::SIZE).to_bytes())
                .unwrap()
                .version,
            VERSION
        );
        assert_eq!(
            ObjectHeader::from_bytes(&stfs_zstd.slice(..ObjectHeader::SIZE).to_bytes())
                .unwrap()
                .version,
            VERSION_V3
        );
        assert_eq!(
            decode_object_with_checksum(stfs_off).await.unwrap().0,
            payload
        );
        assert_eq!(
            decode_object_with_checksum(stfs_zstd).await.unwrap().0,
            payload
        );
        assert_eq!(
            scheduler
                .metrics
                .logical_bytes_uploaded
                .load(Ordering::Relaxed),
            (payload.len() * 2) as u64
        );
    }
}
