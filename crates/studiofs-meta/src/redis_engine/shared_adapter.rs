//! Backend-neutral shared metadata adapter for Redis OSS / Valkey (SFS-1043).
//!
//! [`RedisEventLogAdapter`] implements [`SharedEventLogPort`](crate::shared_metadata::ports::SharedEventLogPort),
//! [`SharedAllocatorPort`](crate::shared_metadata::ports::SharedAllocatorPort), [`SharedVolumeSettingsPort`](crate::shared_metadata::ports::SharedVolumeSettingsPort), and
//! [`SharedRetainedAuthorityPort`](crate::shared_metadata::ports::SharedRetainedAuthorityPort) over a [`RedisCommandTransport`] (typically
//! an admitted [`RedisPool`](crate::redis_transport::RedisPool)). An adapter built with
//! [`RedisEventLogAdapter::from_pool`] also implements
//! [`SharedChangeNotificationPort`](crate::shared_metadata::ports::SharedChangeNotificationPort) over Pub/Sub (SFS-1046), in
//! `notifications.rs`. It also exposes Redis-specific slot-addressed
//! publication, unknown-outcome reconciliation, `client:ack` release, and
//! diagnostics snapshots.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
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
use super::lua_library::{LuaPruneReply, publish_event_batch_cmd};
use super::publish::{
    RedisBatchIdentity, RedisPublishOutcome, build_lua_publish_request,
    publication_request_fingerprint, publish_event_batch_once, release_client_ack,
    validate_publication_session,
};
use super::reconcile::{
    UnknownOutcomeResolution, publish_event_batch_reconciled,
    publish_prepared_event_batch_reconciled, reconcile_unknown_outcome,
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

#[derive(Debug, Clone, PartialEq, Eq)]
struct PendingSlotPublication {
    slot_seq: u64,
    fingerprint: String,
}

#[derive(Debug, Clone)]
struct VolumeSlotState {
    client_slot: u64,
    next_slot_seq: u64,
    pending_unknown: Option<PendingSlotPublication>,
}

/// Returns `true` only when `error` is guaranteed to have executed zero writes
/// on the server (pre-flight validation or Lua Phase-1 refusal). Any transport,
/// timeout, cancellation, or malformed-reply error may have left an unknown
/// outcome and therefore returns `false`.
pub(super) const fn is_definite_no_write_error(error: &SharedMetadataError) -> bool {
    matches!(
        error,
        SharedMetadataError::PublicationFenced(_)
            | SharedMetadataError::EventTooLarge { .. }
            | SharedMetadataError::CasConflict { .. }
            | SharedMetadataError::NotFound { .. }
            | SharedMetadataError::UnsupportedCapability { .. }
            | SharedMetadataError::InvalidFormatConfig(_)
            | SharedMetadataError::UpgradeRequired { .. }
            | SharedMetadataError::ProtocolRejected(_)
            | SharedMetadataError::PolicyEpochConflict { .. }
            | SharedMetadataError::CutoverRefused { .. }
    )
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
    /// Pool used to open Pub/Sub connections; `None` for custom transports.
    pub(super) subscriber_pool: Option<Arc<RedisPool>>,
    prefix: RedisKeyPrefix,
    pub(super) profile: SharedBackendProfile,
    pub(super) diagnostics: Arc<RedisDiagnosticsRecorder>,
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
            subscriber_pool: None,
            prefix,
            // Pub/Sub needs a concrete pool; only `from_pool` advertises it.
            profile: SharedBackendProfile::redis_v1()
                .without(SharedBackendPrimitive::ChangeNotification),
            diagnostics: Arc::new(RedisDiagnosticsRecorder::default()),
            max_reconcile_attempts: DEFAULT_MAX_RECONCILE_ATTEMPTS,
            volume_slots: Mutex::new(BTreeMap::new()),
        }
    }

    /// Creates an adapter directly from an admitted [`RedisPool`].
    #[must_use]
    pub fn from_pool(pool: Arc<RedisPool>, prefix: RedisKeyPrefix) -> Self {
        Self {
            subscriber_pool: Some(Arc::clone(&pool)),
            profile: SharedBackendProfile::redis_v1(),
            ..Self::new(pool, prefix)
        }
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
    ///
    /// Fails closed if a publication, reconciliation, or slot release is
    /// currently in flight for `volume_id`, preventing a racing publish from
    /// overwriting the newly bound slot state.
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
        let _gate = slot
            .gate
            .try_lock()
            .map_err(|_| SharedMetadataError::Storage {
                operation: "bind_client_slot",
                detail: RedactedBackendMessage::new(
                    "cannot rebind client slot while publication or reconciliation is in flight",
                ),
            })?;
        let mut guard = slot.state.lock().unwrap_or_else(PoisonError::into_inner);
        *guard = Some(VolumeSlotState {
            client_slot,
            next_slot_seq,
            pending_unknown: None,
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
        guard.as_ref().map(|state| RedisBatchIdentity {
            client_slot: state.client_slot,
            slot_seq: state.next_slot_seq,
        })
    }

    /// Returns the `(slot_seq, request_fingerprint)` of an unresolved
    /// unknown-outcome publication blocking new distinct batches on `volume_id`,
    /// if any.
    #[must_use]
    pub fn pending_unknown_publication(&self, volume_id: i64) -> Option<(u64, String)> {
        let slots = self
            .volume_slots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let slot = slots.get(&volume_id)?;
        let guard = slot.state.lock().unwrap_or_else(PoisonError::into_inner);
        guard.as_ref().and_then(|state| {
            state
                .pending_unknown
                .as_ref()
                .map(|pending| (pending.slot_seq, pending.fingerprint.clone()))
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
    ///
    /// `expected_fingerprint` (from [`publication_request_fingerprint`]) is
    /// mandatory so crash recovery after a process restart (where in-memory
    /// `pending_unknown` is absent) never confirms a different batch merely
    /// because the sequence number matches. When an in-memory pending
    /// publication exists for `identity`, its fingerprint must agree with
    /// `expected_fingerprint`.
    pub async fn reconcile_unknown_outcome(
        &self,
        volume_id: i64,
        identity: RedisBatchIdentity,
        expected_fingerprint: &str,
        retained_digest: Option<[u8; 32]>,
        session_hint: Option<&PublicationFence>,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<UnknownOutcomeResolution> {
        let keys = self.volume_keys(volume_id)?;
        let slot_entry = self.volume_slot(volume_id);
        let _gate = slot_entry.gate.lock().await;
        {
            let guard = slot_entry
                .state
                .lock()
                .unwrap_or_else(PoisonError::into_inner);
            if let Some(state) = guard.as_ref()
                && state.client_slot == identity.client_slot
                && let Some(pending) = &state.pending_unknown
                && pending.slot_seq == identity.slot_seq
                && pending.fingerprint != expected_fingerprint
            {
                return Err(SharedMetadataError::CasConflict {
                    resource: "client_ack",
                    expected: pending.slot_seq,
                    found: identity.slot_seq,
                });
            }
        }
        let resolution = reconcile_unknown_outcome(
            self.transport.as_ref(),
            &keys,
            identity,
            expected_fingerprint,
            retained_digest,
            session_hint,
            &self.diagnostics,
            ctx,
        )
        .await?;
        let mut guard = slot_entry
            .state
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        if let Some(state) = guard.as_mut()
            && state.client_slot == identity.client_slot
            && state.next_slot_seq == identity.slot_seq
        {
            match &resolution {
                UnknownOutcomeResolution::CommittedAndDurable { slot_seq_acked, .. } => {
                    state.pending_unknown = None;
                    if *slot_seq_acked {
                        state.next_slot_seq =
                            state.next_slot_seq.checked_add(1).ok_or_else(|| {
                                SharedMetadataError::Integrity {
                                    operation: "reconcile_unknown_outcome",
                                    detail: RedactedBackendMessage::new(
                                        "slot sequence counter overflow",
                                    ),
                                }
                            })?;
                    }
                }
                UnknownOutcomeResolution::NotCommittedSafeToRepublish {
                    last_acked_slot_seq,
                } if last_acked_slot_seq.checked_add(1) == Some(identity.slot_seq) => {
                    state.pending_unknown = None;
                }
                _ => {}
            }
        }
        Ok(resolution)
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
        if guard
            .as_ref()
            .is_some_and(|state| state.client_slot == client_slot)
        {
            *guard = None;
        }
        Ok(())
    }

    /// Executes one bounded step of `sfs_prune_event_log` (at most 64 batches).
    ///
    /// # Errors
    ///
    /// See [`super::bootstrap::prune_event_log_step`].
    pub async fn prune_event_log_step(
        &self,
        volume_id: i64,
        maintenance_epoch: u64,
        max_batches: usize,
        maintain_capabilities: &[String],
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<LuaPruneReply> {
        let keys = self.volume_keys(volume_id)?;
        prune_event_log_step(
            self.transport.as_ref(),
            &keys,
            maintenance_epoch,
            max_batches,
            maintain_capabilities,
            ctx,
        )
        .await
    }

    /// Returns the command transport shared by every adapter operation.
    pub(super) fn transport(&self) -> &dyn RedisCommandTransport {
        self.transport.as_ref()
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
                guard.clone()
            };
            let Some(state) = current_state else {
                return Err(SharedMetadataError::RepairRequired {
                    detail: RedactedBackendMessage::new(
                        "redis client slot must be reserved, persisted locally, and bound via bind_client_slot before publishing",
                    ),
                });
            };

            let fingerprint = publication_request_fingerprint(request);
            let was_already_pending = if let Some(pending) = &state.pending_unknown {
                if pending.fingerprint != fingerprint {
                    return Err(SharedMetadataError::CasConflict {
                        resource: "client_ack",
                        expected: pending.slot_seq,
                        found: state.next_slot_seq,
                    });
                }
                true
            } else {
                false
            };

            let identity = RedisBatchIdentity {
                client_slot: state.client_slot,
                slot_seq: state.next_slot_seq,
            };
            // Project and encode the FCALL once BEFORE the final deadline/cancel
            // check and BEFORE recording `pending_unknown`, so neither local
            // validation nor deadline expiry during projection can ever wedge the
            // slot before any RPC is issued.
            let lua = build_lua_publish_request(request, identity)?;
            let cmd = publish_event_batch_cmd(keys.publish_event_batch_keys(), &lua);
            ctx.check("publish_event_batch")?;
            {
                let mut guard = slot_entry
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                if let Some(slot_state) = guard.as_mut() {
                    slot_state.pending_unknown = Some(PendingSlotPublication {
                        slot_seq: identity.slot_seq,
                        fingerprint: fingerprint.clone(),
                    });
                }
            }

            let maybe_dispatched = AtomicBool::new(false);
            let outcome = match publish_prepared_event_batch_reconciled(
                self.transport.as_ref(),
                &keys,
                request,
                &cmd,
                identity,
                &fingerprint,
                self.max_reconcile_attempts,
                &self.diagnostics,
                &maybe_dispatched,
                ctx,
            )
            .await
            {
                Ok(outcome) => outcome,
                Err(error) => {
                    let never_sent = !maybe_dispatched.load(Ordering::Relaxed);
                    if !was_already_pending && (never_sent || is_definite_no_write_error(&error)) {
                        let mut guard = slot_entry
                            .state
                            .lock()
                            .unwrap_or_else(PoisonError::into_inner);
                        if let Some(slot_state) = guard.as_mut() {
                            slot_state.pending_unknown = None;
                        }
                    }
                    return Err(error);
                }
            };

            // Advance `next_slot_seq` only when `client:ack[slot]` moved to
            // `identity.slot_seq`. Receipt-deduplicated replies perform zero
            // writes to `client:ack`, so leaving `next_slot_seq` unchanged keeps
            // the local sequence aligned with the server.
            let next_seq = if outcome.slot_seq_acked {
                state.next_slot_seq.checked_add(1).ok_or_else(|| {
                    SharedMetadataError::Integrity {
                        operation: "publish_event_batch",
                        detail: RedactedBackendMessage::new("slot sequence counter overflow"),
                    }
                })?
            } else {
                state.next_slot_seq
            };
            {
                let mut guard = slot_entry
                    .state
                    .lock()
                    .unwrap_or_else(PoisonError::into_inner);
                *guard = Some(VolumeSlotState {
                    client_slot: state.client_slot,
                    next_slot_seq: next_seq,
                    pending_unknown: None,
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

#[cfg(test)]
mod tests {
    use std::collections::VecDeque;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use redis::Value;
    use tokio_util::sync::CancellationToken;
    use uuid::Uuid;

    use crate::events::{MetaEvent, encode_event};
    use crate::redis_engine::keyspace::RedisKeyPrefix;
    use crate::redis_engine::lua_library::{
        FN_PUBLISH_EVENT_BATCH, FN_RENEW_SESSION, FN_TOUCH_AOF_BARRIER,
    };
    use crate::redis_engine::publish::publication_request_fingerprint;
    use crate::redis_engine::reconcile::UnknownOutcomeResolution;
    use crate::redis_engine::shared_adapter::RedisEventLogAdapter;
    use crate::redis_engine::transport::{RedisCommandTransport, RedisTransportFuture};
    use crate::redis_transport::{DurableWriteOutcome, RedisAdmission, RedisTransportError};
    use crate::shared_metadata::error::{RedactedBackendMessage, SharedMetadataError};
    use crate::shared_metadata::ports::SharedEventLogPort;
    use crate::shared_metadata::types::{
        EncodedEvent, EncodedEventBatch, PublicationFence, PublishEventBatchRequest,
        RemoteCallContext,
    };

    enum Step {
        Query(&'static str, Result<Value, RedisTransportError>),
        Fcall(
            &'static str,
            Result<(Value, DurableWriteOutcome), RedisTransportError>,
        ),
        Reprove(RedisAdmission),
        /// The next call must be the post-WAITAOF change hint on `ch:meta` (volume 1).
        Hint(&'static str),
    }

    struct Scripted {
        steps: Mutex<VecDeque<Step>>,
    }

    impl Scripted {
        fn new(steps: Vec<Step>) -> Arc<Self> {
            Arc::new(Self {
                steps: Mutex::new(steps.into()),
            })
        }

        fn remaining(&self) -> usize {
            self.steps.lock().unwrap().len()
        }
    }

    fn cmd_text(cmd: &redis::Cmd) -> Vec<String> {
        cmd.args_iter()
            .map(|arg| match arg {
                redis::Arg::Simple(bytes) => String::from_utf8_lossy(bytes).into_owned(),
                redis::Arg::Cursor => "0".to_owned(),
                _ => "<arg>".to_owned(),
            })
            .collect()
    }

    impl RedisCommandTransport for Scripted {
        fn admission(&self) -> RedisAdmission {
            RedisAdmission::ReadWrite
        }

        fn query_value<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, Value> {
            let args = cmd_text(cmd);
            let step = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| panic!("unexpected query: {args:?}"));
            Box::pin(async move {
                match step {
                    Step::Query(expected, reply) => {
                        assert_eq!(args[0], expected);
                        reply
                    }
                    Step::Hint(payload) => {
                        assert_eq!(args, ["PUBLISH", "sfs:v1:{v:1}:ch:meta", payload]);
                        Ok(Value::Int(1))
                    }
                    _ => panic!("expected non-query step, got {args:?}"),
                }
            })
        }

        fn execute_fcall_waitaof<'a>(
            &'a self,
            cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            let args = cmd_text(cmd);
            let step = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .unwrap_or_else(|| panic!("unexpected fcall: {args:?}"));
            Box::pin(async move {
                match step {
                    Step::Fcall(expected, reply) => {
                        assert_eq!(args[0], "FCALL");
                        assert_eq!(args[1], expected);
                        reply
                    }
                    _ => panic!("expected non-fcall step, got {args:?}"),
                }
            })
        }

        fn execute_durable_write<'a>(
            &'a self,
            _cmd: &'a redis::Cmd,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, (Value, DurableWriteOutcome)> {
            Box::pin(async { panic!("unexpected execute_durable_write") })
        }

        fn execute_waitaof<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, DurableWriteOutcome> {
            Box::pin(async { panic!("unexpected execute_waitaof") })
        }

        fn reprove_admission<'a>(
            &'a self,
            _ctx: &'a RemoteCallContext,
        ) -> RedisTransportFuture<'a, RedisAdmission> {
            let step = self
                .steps
                .lock()
                .unwrap()
                .pop_front()
                .expect("unexpected reprove");
            Box::pin(async move {
                match step {
                    Step::Reprove(admission) => Ok(admission),
                    _ => panic!("expected reprove step"),
                }
            })
        }
    }

    fn bulk(s: &str) -> Value {
        Value::BulkString(s.as_bytes().to_vec())
    }

    fn durable() -> DurableWriteOutcome {
        DurableWriteOutcome {
            numlocal: 1,
            numreplicas: 0,
        }
    }

    fn unavailable() -> RedisTransportError {
        RedisTransportError::Unavailable {
            endpoint: "redis://test".to_owned(),
            detail: RedactedBackendMessage::new("connection dropped"),
        }
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(30), CancellationToken::new())
    }

    fn sample_request(ino: u64) -> PublishEventBatchRequest {
        let event = MetaEvent::RemoveAttr { ino };
        let payload = encode_event(&event).expect("encode");
        let payload_bytes = i64::try_from(payload.len()).expect("len fits i64");
        PublishEventBatchRequest {
            volume_id: 1,
            client_id: "client-a".to_owned(),
            client_timestamp_ms: 1_700_000_000_000,
            fence: PublicationFence {
                expected_format_version: 7,
                write_requirement: 1,
                policy_epoch: 0,
                session_id: Uuid::nil(),
                session_owner: "owner".to_owned(),
                session_fencing_token: 1,
            },
            batches: vec![EncodedEventBatch {
                events: vec![EncodedEvent { event, payload }],
                payload_bytes,
            }],
            retained_publication_digest: None,
            payload_watermark: None,
        }
    }

    fn publish_ok(bv: i64) -> Value {
        Value::Array(vec![
            bulk("ok"),
            Value::Int(bv),
            Value::Int(bv),
            Value::Int(1),
            Value::Int(bv),
            Value::Int(0),
            Value::Int(20),
            Value::Int(0),
            Value::Int(-1),
            Value::Int(0),
            Value::Int(120),
        ])
    }

    fn head_meta(version: i64) -> Value {
        Value::Array(vec![
            bulk("metadata_format_version"),
            bulk("7"),
            bulk("version"),
            bulk(&version.to_string()),
            bulk("checkpoint_version"),
            bulk("0"),
            bulk("checkpoint_publication_state"),
            bulk("pending"),
            bulk("event_log_prune_floor"),
            bulk("0"),
            bulk("total_event_payload_bytes"),
            bulk("20"),
            bulk("checkpoint_total_event_bytes"),
            bulk("0"),
            bulk("publication_epoch"),
            bulk("0"),
            bulk("write_requirement"),
            bulk("1"),
        ])
    }

    #[tokio::test]
    async fn unknown_outcome_blocks_different_batch_until_reconciled_then_allows_next() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);

        // 1) req_a fails with Unavailable (max_reconcile_attempts = 0 -> unresolved!).
        // 2) req_b is blocked immediately with zero RPCs.
        // 3) reconcile_unknown_outcome confirms req_a committed -> clears pending, advances seq to 2.
        // 4) req_b then publishes at seq 2 -> bv 2.
        let transport = Scripted::new(vec![
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Err(unavailable())),
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk(&format!("1:1:1:1:{fp_a}")))),
            Step::Fcall(
                FN_RENEW_SESSION,
                Ok((
                    Value::Array(vec![
                        bulk("ok"),
                        Value::Int(1),
                        Value::Int(0),
                        Value::Int(100),
                        Value::Int(60_100),
                    ]),
                    durable(),
                )),
            ),
            Step::Query("HGETALL", Ok(head_meta(1))),
            Step::Query("HGETALL", Ok(Value::Array(Vec::new()))),
            Step::Hint(r#"{"v":1}"#),
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Ok((publish_ok(2), durable()))),
            Step::Hint(r#"{"v":2}"#),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        )
        .with_max_reconcile_attempts(0);
        adapter.bind_client_slot(1, 5, 0).unwrap();

        let err = adapter
            .publish_event_batch(&req_a, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(err, SharedMetadataError::Unavailable { .. }));
        assert_eq!(
            adapter.pending_unknown_publication(1),
            Some((1, fp_a.clone()))
        );

        // A different batch MUST be blocked before touching Redis.
        let blocked = adapter
            .publish_event_batch(&req_b, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(
            blocked,
            SharedMetadataError::CasConflict {
                resource: "client_ack",
                expected: 1,
                found: 1,
            }
        ));

        // Reconciling resolves req_a and advances next_slot_seq to 2.
        let identity = adapter.next_batch_identity(1).unwrap();
        assert_eq!(identity.slot_seq, 1);
        let res = adapter
            .reconcile_unknown_outcome(1, identity, &fp_a, None, Some(&req_a.fence), &ctx())
            .await
            .unwrap();
        assert!(matches!(
            res,
            UnknownOutcomeResolution::CommittedAndDurable {
                last_batch_version: 1,
                slot_seq_acked: true,
                ..
            }
        ));
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 2);

        // Now req_b publishes cleanly as version 2.
        let resp = adapter.publish_event_batch(&req_b, &ctx()).await.unwrap();
        assert_eq!(resp.last_batch_version, 2);
        assert!(!resp.deduplicated);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 3);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn unknown_outcome_allows_retrying_identical_batch_and_clears_pending() {
        let req_a = sample_request(101);
        let transport = Scripted::new(vec![
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Err(unavailable())),
            // Retry of identical req_a succeeds via server-side dup + AOF barrier.
            Step::Fcall(
                FN_PUBLISH_EVENT_BATCH,
                Ok((
                    Value::Array(vec![
                        bulk("dup"),
                        Value::Int(1),
                        Value::Int(1),
                        Value::Int(1),
                        Value::Int(1),
                        Value::Int(0),
                        Value::Int(20),
                        Value::Int(0),
                        Value::Int(-1),
                        Value::Int(1),
                    ]),
                    durable(),
                )),
            ),
            Step::Fcall(
                FN_RENEW_SESSION,
                Ok((
                    Value::Array(vec![
                        bulk("ok"),
                        Value::Int(1),
                        Value::Int(0),
                        Value::Int(100),
                        Value::Int(60_100),
                    ]),
                    durable(),
                )),
            ),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        )
        .with_max_reconcile_attempts(0);
        adapter.bind_client_slot(1, 5, 0).unwrap();

        assert!(matches!(
            adapter.publish_event_batch(&req_a, &ctx()).await,
            Err(SharedMetadataError::Unavailable { .. })
        ));
        let resp = adapter.publish_event_batch(&req_a, &ctx()).await.unwrap();
        assert!(resp.deduplicated);
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 2);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn definite_phase1_refusal_does_not_wedge_subsequent_different_batch() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let transport = Scripted::new(vec![
            Step::Fcall(
                FN_PUBLISH_EVENT_BATCH,
                Ok((
                    Value::Array(vec![bulk("err"), bulk("SESSION_FENCE_LOST")]),
                    durable(),
                )),
            ),
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Ok((publish_ok(1), durable()))),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );
        adapter.bind_client_slot(1, 5, 0).unwrap();

        assert!(matches!(
            adapter.publish_event_batch(&req_a, &ctx()).await,
            Err(SharedMetadataError::PublicationFenced(_))
        ));
        assert_eq!(adapter.pending_unknown_publication(1), None);

        let resp = adapter.publish_event_batch(&req_b, &ctx()).await.unwrap();
        assert_eq!(resp.last_batch_version, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn reconcile_not_committed_clears_pending_without_advancing_sequence() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let transport = Scripted::new(vec![
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Err(unavailable())),
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk("0:0:0:0"))),
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Ok((publish_ok(1), durable()))),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        )
        .with_max_reconcile_attempts(0);
        adapter.bind_client_slot(1, 5, 0).unwrap();

        assert!(matches!(
            adapter.publish_event_batch(&req_a, &ctx()).await,
            Err(SharedMetadataError::Unavailable { .. })
        ));
        let identity = adapter.next_batch_identity(1).unwrap();
        let fp_a = publication_request_fingerprint(&req_a);
        let res = adapter
            .reconcile_unknown_outcome(1, identity, &fp_a, None, Some(&req_a.fence), &ctx())
            .await
            .unwrap();
        assert!(matches!(
            res,
            UnknownOutcomeResolution::NotCommittedSafeToRepublish {
                last_acked_slot_seq: 0
            }
        ));
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 1);

        // Server proved seq 1 did not commit, so req_b can safely use seq 1.
        let resp = adapter.publish_event_batch(&req_b, &ctx()).await.unwrap();
        assert_eq!(resp.last_batch_version, 1);
        assert_eq!(transport.remaining(), 0);
        let _ = FN_TOUCH_AOF_BARRIER;
    }

    #[tokio::test]
    async fn rebound_slot_after_restart_requires_matching_fingerprint_to_reconcile() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);
        let fp_b = publication_request_fingerprint(&req_b);

        // Fresh adapter after restart: bind_client_slot has NO in-memory pending_unknown.
        // 1) Reconciling with req_b's fingerprint against server's req_a ack fails closed.
        // 2) Reconciling with req_a's fingerprint confirms commit and advances seq to 2.
        let transport = Scripted::new(vec![
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk(&format!("1:1:1:1:{fp_a}")))),
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk(&format!("1:1:1:1:{fp_a}")))),
            Step::Fcall(
                FN_RENEW_SESSION,
                Ok((
                    Value::Array(vec![
                        bulk("ok"),
                        Value::Int(1),
                        Value::Int(0),
                        Value::Int(100),
                        Value::Int(60_100),
                    ]),
                    durable(),
                )),
            ),
            Step::Query("HGETALL", Ok(head_meta(1))),
            Step::Query("HGETALL", Ok(Value::Array(Vec::new()))),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );
        adapter.bind_client_slot(1, 5, 0).unwrap();
        let identity = adapter.next_batch_identity(1).unwrap();

        let wrong = adapter
            .reconcile_unknown_outcome(1, identity, &fp_b, None, Some(&req_b.fence), &ctx())
            .await
            .unwrap();
        assert!(matches!(
            wrong,
            UnknownOutcomeResolution::AmbiguousFailClosed { .. }
        ));
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 1);

        let right = adapter
            .reconcile_unknown_outcome(1, identity, &fp_a, None, Some(&req_a.fence), &ctx())
            .await
            .unwrap();
        assert!(matches!(
            right,
            UnknownOutcomeResolution::CommittedAndDurable {
                last_batch_version: 1,
                slot_seq_acked: true,
                ..
            }
        ));
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 2);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn publish_without_bound_client_slot_fails_closed_without_io() {
        let transport = Scripted::new(Vec::new());
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );
        let req = sample_request(101);
        let err = adapter.publish_event_batch(&req, &ctx()).await.unwrap_err();
        assert!(matches!(err, SharedMetadataError::RepairRequired { .. }));
        assert_eq!(adapter.next_batch_identity(1), None);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn bind_client_slot_fails_closed_while_publish_is_in_flight() {
        let transport = Scripted::new(Vec::new());
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );
        adapter.bind_client_slot(1, 5, 0).unwrap();
        let slot_entry = adapter.volume_slot(1);
        let _inflight = slot_entry.gate.lock().await;
        let err = adapter.bind_client_slot(1, 9, 0).unwrap_err();
        assert!(matches!(
            err,
            SharedMetadataError::Storage {
                operation: "bind_client_slot",
                ..
            }
        ));
        assert_eq!(adapter.next_batch_identity(1).unwrap().client_slot, 5);
    }

    #[tokio::test]
    async fn preflight_validation_error_does_not_wedge_pending_unknown() {
        let valid_req = sample_request(101);
        let mut invalid_req = sample_request(101);
        invalid_req.batches.clear();

        let transport = Scripted::new(vec![
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Ok((publish_ok(1), durable()))),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );
        adapter.bind_client_slot(1, 5, 0).unwrap();

        let err = adapter
            .publish_event_batch(&invalid_req, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(err, SharedMetadataError::Storage { .. }));
        assert_eq!(
            adapter.pending_unknown_publication(1),
            None,
            "local preflight failure must not leave pending_unknown set"
        );

        let resp = adapter
            .publish_event_batch(&valid_req, &ctx())
            .await
            .unwrap();
        assert_eq!(resp.last_batch_version, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn pending_unknown_is_cleared_only_when_transport_proves_no_dispatch() {
        let cases = [
            (
                RedisTransportError::NotDispatched(Box::new(RedisTransportError::Cancelled)),
                false,
            ),
            (RedisTransportError::Cancelled, true),
        ];
        for (error, expect_pending) in cases {
            let transport = Scripted::new(vec![Step::Fcall(FN_PUBLISH_EVENT_BATCH, Err(error))]);
            let adapter = RedisEventLogAdapter::new(
                Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
                RedisKeyPrefix::default_v1(),
            )
            .with_max_reconcile_attempts(0);
            adapter.bind_client_slot(1, 5, 0).unwrap();
            adapter
                .publish_event_batch(&sample_request(101), &ctx())
                .await
                .unwrap_err();
            assert_eq!(
                adapter.pending_unknown_publication(1).is_some(),
                expect_pending,
                "only a proven pre-dispatch failure may clear pending_unknown"
            );
        }
    }

    #[tokio::test]
    async fn expired_deadline_before_send_does_not_wedge_pending_unknown() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let transport = Scripted::new(vec![
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Ok((publish_ok(1), durable()))),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );
        adapter.bind_client_slot(1, 5, 0).unwrap();

        let expired_ctx = RemoteCallContext::with_timeout(Duration::ZERO, CancellationToken::new());
        let err = adapter
            .publish_event_batch(&req_a, &expired_ctx)
            .await
            .unwrap_err();
        assert!(matches!(err, SharedMetadataError::DeadlineExceeded { .. }));
        assert_eq!(
            adapter.pending_unknown_publication(1),
            None,
            "deadline expiry before FCALL must not leave pending_unknown set"
        );

        let resp = adapter.publish_event_batch(&req_b, &ctx()).await.unwrap();
        assert_eq!(resp.last_batch_version, 1);
        assert_eq!(transport.remaining(), 0);
    }
}
