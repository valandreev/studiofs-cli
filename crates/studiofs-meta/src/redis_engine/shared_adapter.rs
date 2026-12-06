//! Backend-neutral shared metadata adapter for Redis OSS / Valkey (SFS-1043).
//!
//! [`RedisEventLogAdapter`] implements [`SharedEventLogPort`],
//! [`SharedAllocatorPort`], [`SharedVolumeSettingsPort`], and
//! [`SharedRetainedAuthorityPort`] over a [`RedisCommandTransport`] (typically
//! an admitted [`RedisPool`]). It also exposes Redis-specific slot-addressed
//! publication, unknown-outcome reconciliation, `client:ack` release, and
//! diagnostics snapshots.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::Mutex as AsyncMutex;

use crate::redis_transport::RedisPool;
use crate::schema::FormatInfo;
use crate::shared_metadata::capabilities::{SharedBackendPrimitive, SharedBackendProfile};
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::{
    SharedAllocatorPort, SharedEventLogPort, SharedMetadataFuture, SharedRetainedAuthorityPort,
    SharedVolumeSettingsPort,
};
use crate::shared_metadata::types::{
    AllocatorNamespacePair, PayloadUploadWatermark, PublicationFence, PublishEventBatchRequest,
    PublishEventBatchResponse, RemoteCallContext, ReplayPage, ReplayPageRequest,
    SharedS3SettingsUpdateRequest, VolumeHeadState, VolumeSettingsCasOutcome,
    VolumeSettingsCasRequest,
};
use crate::trash::{RetainedEntry, VolumeSettings};
use crate::types::Ino;

use super::bootstrap::{
    advance_payload_upload_watermark, prune_event_log_step, reserve_allocator_namespaces,
    reserve_client_slot, validate_layout_and_library,
};
use super::diagnostics::{RedisDiagnosticsRecorder, RedisDiagnosticsSnapshot};
use super::keyspace::{GlobalKeys, RedisKeyPrefix, VolumeKeys};
use super::publish::{
    RedisBatchIdentity, RedisPublishOutcome, publish_event_batch_once, release_client_ack,
    validate_publication_session,
};
use super::reconcile::{
    UnknownOutcomeResolution, publish_event_batch_reconciled, reconcile_unknown_outcome,
};
use super::replay::{read_event_page, read_head_state};
use super::settings::{
    compare_and_set_volume_settings, list_retained_authority, read_retained_authority_receipts,
    read_volume_settings, update_shared_s3_settings,
};
use super::transport::RedisCommandTransport;

/// Default maximum unknown-outcome reconciliation attempts per publish call.
pub const DEFAULT_MAX_RECONCILE_ATTEMPTS: usize = 3;

const REQUIRED_PUBLISH_PRIMITIVES: [SharedBackendPrimitive; 3] = [
    SharedBackendPrimitive::AtomicMultiRecordPublication,
    SharedBackendPrimitive::ServerSidePublicationFencing,
    SharedBackendPrimitive::MonotonicPerVolumeVersion,
];

#[derive(Debug, Clone, Copy)]
struct VolumeSlotState {
    client_slot: u64,
    next_slot_seq: u64,
}

#[derive(Debug, Default)]
struct PerVolumeSlotSlot {
    gate: AsyncMutex<()>,
    state: Mutex<Option<VolumeSlotState>>,
}

/// Shared metadata adapter backed by standalone Redis OSS (>= 8.0.3) or
/// Valkey (>= 8.1.3) running the `studiofs_meta_v1` Lua library.
pub struct RedisEventLogAdapter {
    transport: Arc<dyn RedisCommandTransport>,
    prefix: RedisKeyPrefix,
    profile: SharedBackendProfile,
    diagnostics: Arc<RedisDiagnosticsRecorder>,
    max_reconcile_attempts: usize,
    volume_slots: Mutex<BTreeMap<i64, Arc<PerVolumeSlotSlot>>>,
}

impl std::fmt::Debug for RedisEventLogAdapter {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("RedisEventLogAdapter")
            .field("prefix", &self.prefix)
            .field("profile", &self.profile)
            .field("max_reconcile_attempts", &self.max_reconcile_attempts)
            .finish_non_exhaustive()
    }
}

impl RedisEventLogAdapter {
    /// Creates an adapter over any [`RedisCommandTransport`] under `prefix`.
    #[must_use]
    pub fn new(transport: Arc<dyn RedisCommandTransport>, prefix: RedisKeyPrefix) -> Self {
        Self {
            transport,
            prefix,
            profile: SharedBackendProfile::redis_v1(),
            diagnostics: Arc::new(RedisDiagnosticsRecorder::default()),
            max_reconcile_attempts: DEFAULT_MAX_RECONCILE_ATTEMPTS,
            volume_slots: Mutex::new(BTreeMap::new()),
        }
    }

    /// Creates an adapter directly from an admitted [`RedisPool`].
    #[must_use]
    pub fn from_pool(pool: Arc<RedisPool>, prefix: RedisKeyPrefix) -> Self {
        Self::new(pool, prefix)
    }

    /// Overrides the maximum number of unknown-outcome reconciliation rounds
    /// attempted before returning the transport failure.
    #[must_use]
    pub const fn with_max_reconcile_attempts(mut self, attempts: usize) -> Self {
        self.max_reconcile_attempts = attempts;
        self
    }

    /// Returns the configured keyspace prefix.
    #[must_use]
    pub const fn prefix(&self) -> &RedisKeyPrefix {
        &self.prefix
    }

    /// Builds deployment-global keys under this adapter's prefix.
    #[must_use]
    pub fn global_keys(&self) -> GlobalKeys {
        GlobalKeys::new(&self.prefix)
    }

    /// Builds volume-scoped keys for `volume_id`.
    pub fn volume_keys(&self, volume_id: i64) -> SharedMetadataResult<VolumeKeys> {
        VolumeKeys::new(&self.prefix, volume_id)
    }

    /// Returns the static primitive profile declared by this Redis adapter.
    #[must_use]
    pub fn backend_profile(&self) -> SharedBackendProfile {
        self.profile.clone()
    }

    /// Returns a point-in-time snapshot of publish, replay, and reconciliation
    /// performance/size diagnostics.
    #[must_use]
    pub fn diagnostics_snapshot(&self) -> RedisDiagnosticsSnapshot {
        self.diagnostics.snapshot()
    }

    /// Returns the shared diagnostics recorder handle.
    #[must_use]
    pub const fn diagnostics(&self) -> &Arc<RedisDiagnosticsRecorder> {
        &self.diagnostics
    }

    /// Binds a persisted `(client_slot, last_acked_slot_seq)` pair for
    /// `volume_id` so [`SharedEventLogPort::publish_event_batch`] resumes at
    /// `last_acked_slot_seq + 1`.
    pub fn bind_client_slot(
        &self,
        volume_id: i64,
        client_slot: u64,
        last_acked_slot_seq: u64,
    ) -> SharedMetadataResult<()> {
        if volume_id <= 0 {
            return Err(SharedMetadataError::Storage {
                operation: "bind_client_slot",
                detail: RedactedBackendMessage::new("volume_id must be positive"),
            });
        }
        if client_slot == 0 {
            return Err(SharedMetadataError::Storage {
                operation: "bind_client_slot",
                detail: RedactedBackendMessage::new("client_slot must be positive"),
            });
        }
        let next_slot_seq =
            last_acked_slot_seq
                .checked_add(1)
                .ok_or_else(|| SharedMetadataError::Integrity {
                    operation: "bind_client_slot",
                    detail: RedactedBackendMessage::new("slot sequence counter overflow"),
                })?;
        let slot = self.volume_slot(volume_id);
        let mut guard = slot.state.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = Some(VolumeSlotState {
            client_slot,
            next_slot_seq,
        });
        Ok(())
    }

    /// Returns the next pending [`RedisBatchIdentity`] bound for `volume_id`,
    /// if a client slot has been bound or reserved.
    #[must_use]
    pub fn next_batch_identity(&self, volume_id: i64) -> Option<RedisBatchIdentity> {
        let slots = self
            .volume_slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let slot = slots.get(&volume_id)?;
        let guard = slot.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.map(|state| RedisBatchIdentity {
            client_slot: state.client_slot,
            slot_seq: state.next_slot_seq,
        })
    }

    /// Verifies fail-closed that `P:{global}:layout` matches this binary and
    /// `studiofs_meta_v1` is loaded on the Redis server. Never installs or
    /// replaces anything.
    pub async fn validate_layout_and_library(
        &self,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<()> {
        let global = self.global_keys();
        validate_layout_and_library(self.transport.as_ref(), &global, ctx).await
    }

    /// Executes a single attempt of `sfs_publish_event_batch` using an explicit
    /// `(client_slot, slot_seq)` identity without automatic reconciliation.
    pub async fn publish_event_batch_with_slot(
        &self,
        request: &PublishEventBatchRequest,
        identity: RedisBatchIdentity,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<RedisPublishOutcome> {
        self.profile
            .require_all(&REQUIRED_PUBLISH_PRIMITIVES, "publish_event_batch")?;
        let keys = self.volume_keys(request.volume_id)?;
        publish_event_batch_once(
            self.transport.as_ref(),
            &keys,
            request,
            identity,
            &self.diagnostics,
            ctx,
        )
        .await
    }

    /// Executes `sfs_publish_event_batch` with an explicit `(client_slot, slot_seq)`
    /// identity and runs retry-safe unknown-outcome reconciliation on transient
    /// / `NotDurable` failures.
    pub async fn publish_event_batch_reconciled(
        &self,
        request: &PublishEventBatchRequest,
        identity: RedisBatchIdentity,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<RedisPublishOutcome> {
        self.profile
            .require_all(&REQUIRED_PUBLISH_PRIMITIVES, "publish_event_batch")?;
        let keys = self.volume_keys(request.volume_id)?;
        publish_event_batch_reconciled(
            self.transport.as_ref(),
            &keys,
            request,
            identity,
            self.max_reconcile_attempts,
            &self.diagnostics,
            ctx,
        )
        .await
    }

    /// Explicitly reconciles an unknown-outcome publication for `identity`.
    pub async fn reconcile_unknown_outcome(
        &self,
        volume_id: i64,
        identity: RedisBatchIdentity,
        retained_digest: Option<[u8; 32]>,
        session_hint: Option<&PublicationFence>,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<UnknownOutcomeResolution> {
        let keys = self.volume_keys(volume_id)?;
        reconcile_unknown_outcome(
            self.transport.as_ref(),
            &keys,
            identity,
            retained_digest,
            session_hint,
            &self.diagnostics,
            ctx,
        )
        .await
    }

    /// Releases `client:ack[client_slot]` once the caller has confirmed
    /// `final_slot_seq` and holds no unknown-outcome batches.
    pub async fn release_client_ack(
        &self,
        volume_id: i64,
        fence: &PublicationFence,
        client_slot: u64,
        final_slot_seq: u64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<()> {
        let keys = self.volume_keys(volume_id)?;
        let slot = self.volume_slot(volume_id);
        let _gate = slot.gate.lock().await;
        release_client_ack(
            self.transport.as_ref(),
            &keys,
            fence,
            client_slot,
            final_slot_seq,
            ctx,
        )
        .await?;
        let mut guard = slot.state.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.is_some_and(|state| state.client_slot == client_slot) {
            *guard = None;
        }
        Ok(())
    }

    /// Executes one bounded step of `sfs_prune_event_log` (at most 64 batches).
    pub async fn prune_event_log_step(
        &self,
        volume_id: i64,
        maintenance_epoch: u64,
        owner: &str,
        fencing_token: i64,
        max_batches: usize,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<(usize, i64)> {
        let keys = self.volume_keys(volume_id)?;
        prune_event_log_step(
            self.transport.as_ref(),
            &keys,
            maintenance_epoch,
            owner,
            fencing_token,
            max_batches,
            ctx,
        )
        .await
    }

    fn volume_slot(&self, volume_id: i64) -> Arc<PerVolumeSlotSlot> {
        let mut slots = self
            .volume_slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        Arc::clone(slots.entry(volume_id).or_default())
    }
}

impl SharedEventLogPort for RedisEventLogAdapter {
    fn validate_publication_session<'a>(
        &'a self,
        volume_id: i64,
        fence: &'a PublicationFence,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        Box::pin(async move {
            self.profile.require(
                SharedBackendPrimitive::ServerSidePublicationFencing,
                "validate_publication_session",
            )?;
            let keys = self.volume_keys(volume_id)?;
            validate_publication_session(self.transport.as_ref(), &keys, fence, ctx).await
        })
    }

    fn publish_event_batch<'a>(
        &'a self,
        request: &'a PublishEventBatchRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, PublishEventBatchResponse> {
        Box::pin(async move {
            self.profile
                .require_all(&REQUIRED_PUBLISH_PRIMITIVES, "publish_event_batch")?;
            let keys = self.volume_keys(request.volume_id)?;
            let slot_entry = self.volume_slot(request.volume_id);
            let _gate = slot_entry.gate.lock().await;

            let current_state = {
                let guard = slot_entry
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                *guard
            };
            let state = match current_state {
                Some(existing) => existing,
                None => {
                    let client_slot =
                        reserve_client_slot(self.transport.as_ref(), &keys, ctx).await?;
                    let fresh = VolumeSlotState {
                        client_slot,
                        next_slot_seq: 1,
                    };
                    let mut guard = slot_entry
                        .state
                        .lock()
                        .unwrap_or_else(PoisonError::into_inner);
                    *guard = Some(fresh);
                    fresh
                }
            };

            let identity = RedisBatchIdentity {
                client_slot: state.client_slot,
                slot_seq: state.next_slot_seq,
            };
            let outcome = publish_event_batch_reconciled(
                self.transport.as_ref(),
                &keys,
                request,
                identity,
                self.max_reconcile_attempts,
                &self.diagnostics,
                ctx,
            )
            .await?;

            // Advance `next_slot_seq` only when `client:ack[slot]` moved to
            // `identity.slot_seq`. Receipt-deduplicated replies perform zero
            // writes to `client:ack`, so leaving `next_slot_seq` unchanged keeps
            // the local sequence aligned with the server.
            if outcome.slot_seq_acked {
                let next_seq = state.next_slot_seq.checked_add(1).ok_or_else(|| {
                    SharedMetadataError::Integrity {
                        operation: "publish_event_batch",
                        detail: RedactedBackendMessage::new("slot sequence counter overflow"),
                    }
                })?;
                let mut guard = slot_entry
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                *guard = Some(VolumeSlotState {
                    client_slot: state.client_slot,
                    next_slot_seq: next_seq,
                });
            }
            Ok(outcome.response)
        })
    }

    fn read_head_state<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeHeadState> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            read_head_state(self.transport.as_ref(), &keys, ctx).await
        })
    }

    fn read_event_page<'a>(
        &'a self,
        request: &'a ReplayPageRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ReplayPage> {
        Box::pin(async move {
            let keys = self.volume_keys(request.volume_id)?;
            read_event_page(
                self.transport.as_ref(),
                &keys,
                request,
                &self.diagnostics,
                ctx,
            )
            .await
        })
    }
}

impl SharedAllocatorPort for RedisEventLogAdapter {
    fn reserve_client_slot<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        Box::pin(async move {
            self.profile.require(
                SharedBackendPrimitive::MonotonicCountersAndWatermarks,
                "reserve_client_slot",
            )?;
            let keys = self.volume_keys(volume_id)?;
            reserve_client_slot(self.transport.as_ref(), &keys, ctx).await
        })
    }

    fn reserve_allocator_namespaces<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, AllocatorNamespacePair> {
        Box::pin(async move {
            self.profile.require(
                SharedBackendPrimitive::MonotonicCountersAndWatermarks,
                "reserve_allocator_namespaces",
            )?;
            let keys = self.volume_keys(volume_id)?;
            reserve_allocator_namespaces(self.transport.as_ref(), &keys, ctx).await
        })
    }

    fn advance_payload_upload_watermark<'a>(
        &'a self,
        volume_id: i64,
        watermark: PayloadUploadWatermark,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        Box::pin(async move {
            self.profile.require(
                SharedBackendPrimitive::MonotonicCountersAndWatermarks,
                "advance_payload_upload_watermark",
            )?;
            let keys = self.volume_keys(volume_id)?;
            advance_payload_upload_watermark(self.transport.as_ref(), &keys, watermark, ctx).await
        })
    }
}

impl SharedVolumeSettingsPort for RedisEventLogAdapter {
    fn read_volume_settings<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettings> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            read_volume_settings(self.transport.as_ref(), &keys, ctx).await
        })
    }

    fn compare_and_set_volume_settings<'a>(
        &'a self,
        request: &'a VolumeSettingsCasRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettingsCasOutcome> {
        Box::pin(async move {
            self.profile.require_all(
                &REQUIRED_PUBLISH_PRIMITIVES,
                "compare_and_set_volume_settings",
            )?;
            let keys = self.volume_keys(request.volume_id)?;
            compare_and_set_volume_settings(self.transport.as_ref(), &keys, request, ctx).await
        })
    }

    fn update_shared_s3_settings<'a>(
        &'a self,
        request: &'a SharedS3SettingsUpdateRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FormatInfo> {
        Box::pin(async move {
            self.profile
                .require_all(&REQUIRED_PUBLISH_PRIMITIVES, "update_shared_s3_settings")?;
            let keys = self.volume_keys(request.volume_id)?;
            update_shared_s3_settings(self.transport.as_ref(), &keys, request, ctx).await
        })
    }
}

impl SharedRetainedAuthorityPort for RedisEventLogAdapter {
    fn list_retained_authority<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<RetainedEntry>> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            list_retained_authority(self.transport.as_ref(), &keys, ctx).await
        })
    }

    fn read_retained_authority_receipts<'a>(
        &'a self,
        volume_id: i64,
        receipts: &'a [Ino],
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<RetainedEntry>> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            read_retained_authority_receipts(self.transport.as_ref(), &keys, receipts, ctx).await
        })
    }
}
