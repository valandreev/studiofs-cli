//! Backend-neutral shared metadata adapter for Redis OSS / Valkey.
//!
//! [`RedisEventLogAdapter`] implements [`SharedEventLogPort`](crate::shared_metadata::ports::SharedEventLogPort),
//! [`SharedAllocatorPort`](crate::shared_metadata::ports::SharedAllocatorPort), [`SharedVolumeSettingsPort`](crate::shared_metadata::ports::SharedVolumeSettingsPort), and
//! [`SharedRetainedAuthorityPort`](crate::shared_metadata::ports::SharedRetainedAuthorityPort) over a [`RedisCommandTransport`] (typically
//! an admitted [`RedisPool`](crate::redis_transport::RedisPool)). An adapter built with
//! [`RedisEventLogAdapter::from_pool`] also implements
//! [`SharedChangeNotificationPort`](crate::shared_metadata::ports::SharedChangeNotificationPort) over Pub/Sub, in
//! `notifications.rs`. It also exposes Redis-specific slot-addressed
//! publication, unknown-outcome reconciliation, `client:ack` release, and
//! diagnostics snapshots.

#![forbid(unsafe_code)]
#![warn(missing_docs)]

use std::collections::{BTreeMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex, PoisonError};

use tokio::sync::Mutex as AsyncMutex;

use crate::compat::ClientCapabilities;
use crate::redis_transport::RedisPool;
use crate::schema::FormatInfo;
use crate::shared_metadata::capabilities::{SharedBackendPrimitive, SharedBackendProfile};
use crate::shared_metadata::error::{
    RedactedBackendMessage, SharedMetadataError, SharedMetadataResult,
};
use crate::shared_metadata::ports::{
    SharedAllocatorPort, SharedEventLogPort, SharedMetadataFuture, SharedRetainedAuthorityPort,
    SharedVolumeBootstrapPort, SharedVolumeSettingsPort,
};
use crate::shared_metadata::types::{
    AllocatorNamespacePair, CompatibleCheckpointQuery, CompatibleCheckpointResult,
    PayloadUploadWatermark, PublicationFence, PublishEventBatchRequest, PublishEventBatchResponse,
    RemoteCallContext, ReplayPage, ReplayPageRequest, SharedS3SettingsUpdateRequest,
    SharedVolumeIdentity, VolumeHeadState, VolumeSettingsCasOutcome, VolumeSettingsCasRequest,
};
use crate::trash::{RetainedEntry, VolumeSettings};
use crate::types::Ino;
use crate::volume_protocol::{
    CutoverDryRunReport, CutoverLocalState, CutoverRequest, VolumeProtocol,
};

use super::bootstrap::{
    advance_payload_upload_watermark, prune_event_log_step, reserve_allocator_namespaces,
    reserve_client_slot, validate_layout_and_library,
};
use super::diagnostics::{RedisDiagnosticsRecorder, RedisDiagnosticsSnapshot};
use super::keyspace::{GlobalKeys, RedisKeyPrefix, VolumeKeys};
use super::lua_library::LuaPruneReply;
use super::publish::{
    RedisBatchIdentity, RedisPublishOutcome, prepare_publish, publication_request_fingerprint,
    publish_event_batch_once, release_client_ack, validate_publication_session,
};
use super::reconcile::{
    ClientAckRecord, UnknownOutcomeResolution, publish_event_batch_reconciled,
    publish_prepared_event_batch_reconciled, reconcile_unknown_outcome,
};
use super::replay::{read_event_page, read_head_state};
use super::settings::{
    bytes_of, compare_and_set_volume_settings, integrity, list_retained_authority, query,
    read_raw_format_info, read_retained_authority_receipts, read_volume_settings, storage,
    update_shared_s3_settings,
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
    /// The pending request itself. A later, different request republishes it
    /// at `slot_seq` instead of taking the sequence, so a delayed copy of it
    /// can never win the sequence from a replacement.
    request: Box<PublishEventBatchRequest>,
}

/// A request the server refused at `slot_seq` after reconciliation proved it
/// had not committed. A delayed copy of it may still be in flight, so a later
/// `client_ack` conflict at the same sequence is checked against it.
#[derive(Debug, Clone, PartialEq, Eq)]
struct RefusedSlotPublication {
    slot_seq: u64,
    fingerprint: String,
    retained_digest: Option<[u8; 32]>,
}

#[derive(Debug, Clone)]
struct VolumeSlotState {
    client_slot: u64,
    next_slot_seq: u64,
    pending_unknown: Option<PendingSlotPublication>,
    refused_at_seq: Option<RefusedSlotPublication>,
}

impl VolumeSlotState {
    /// Records that `slot_seq` is settled: `client:ack` reached it when
    /// `slot_seq_acked`, otherwise (receipt deduplication) the sequence stays.
    fn settled(&self, slot_seq: u64, slot_seq_acked: bool) -> SharedMetadataResult<Self> {
        let next_slot_seq = if slot_seq_acked {
            slot_seq
                .checked_add(1)
                .ok_or_else(|| SharedMetadataError::Integrity {
                    operation: "publish_event_batch",
                    detail: RedactedBackendMessage::new("slot sequence counter overflow"),
                })?
        } else {
            slot_seq
        };
        Ok(Self {
            client_slot: self.client_slot,
            next_slot_seq,
            pending_unknown: None,
            refused_at_seq: self
                .refused_at_seq
                .clone()
                .filter(|refused| refused.slot_seq == next_slot_seq),
        })
    }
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

fn store_slot_state(slot_entry: &PerVolumeSlotSlot, state: VolumeSlotState) {
    *slot_entry
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner) = Some(state);
}

fn current_slot_state(slot_entry: &PerVolumeSlotSlot) -> Option<VolumeSlotState> {
    slot_entry
        .state
        .lock()
        .unwrap_or_else(PoisonError::into_inner)
        .clone()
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
    snapshot_pins: Mutex<BTreeMap<i64, SnapshotPinCache>>,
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
    /// Read one owner edge, count and protection interval in one read-only call.
    pub(crate) async fn sole_tier_reference(
        &self,
        volume_id: i64,
        uuid: &str,
        head: u64,
        ino: u64,
        object: u64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<bool> {
        let keys = self.volume_keys(volume_id)?;
        let mut cmd = redis::cmd("EVAL_RO");
        cmd.arg(include_str!("lua/tier_reference.lua"))
            .arg(9)
            .arg(&keys.janitor_protection_keys()[..])
            .arg(&keys.snap_iref)
            .arg(&keys.trash_auth)
            .arg(uuid)
            .arg(head)
            .arg(ino)
            .arg(object);
        Ok(matches!(
            query(self.transport.as_ref(), &cmd, "tier_reference", ctx).await?,
            redis::Value::Int(1)
        ))
    }

    pub(crate) async fn tier_inventory(
        &self,
        volume_id: i64,
        uuid: &str,
        head: u64,
        cursor: (u8, u64),
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<Vec<String>> {
        let keys = self.volume_keys(volume_id)?;
        let mut cmd = redis::cmd("EVAL_RO");
        cmd.arg(include_str!("lua/tier_inventory.lua"))
            .arg(9)
            .arg(&keys.janitor_protection_keys()[..])
            .arg(&keys.snap_iref)
            .arg(&keys.trash_auth)
            .arg(uuid)
            .arg(head)
            .arg(cursor.0)
            .arg(cursor.1);
        let invalid = || integrity("tier_inventory", "invalid reference row");
        let redis::Value::Array(rows) =
            query(self.transport.as_ref(), &cmd, "tier_inventory", ctx).await?
        else {
            return Err(invalid());
        };
        rows.iter()
            .map(|row| String::from_utf8(bytes_of(row).ok_or_else(invalid)?).map_err(|_| invalid()))
            .collect()
    }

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
            snapshot_pins: Mutex::new(BTreeMap::new()),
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
            refused_at_seq: None,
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

    /// Publishes `request` at `state.next_slot_seq` and records the outcome.
    ///
    /// The caller holds the slot gate. The attempt is recorded as pending
    /// before the FCALL and cleared only on a confirmed outcome, or when this
    /// is a first attempt that provably wrote nothing.
    async fn publish_at_slot(
        &self,
        slot_entry: &PerVolumeSlotSlot,
        keys: &VolumeKeys,
        state: &VolumeSlotState,
        request: &PublishEventBatchRequest,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<RedisPublishOutcome> {
        let was_already_pending = state.pending_unknown.is_some();
        let identity = RedisBatchIdentity {
            client_slot: state.client_slot,
            slot_seq: state.next_slot_seq,
        };
        // Project and encode the FCALL once BEFORE the final deadline/cancel
        // check and BEFORE recording `pending_unknown`, so neither local
        // validation nor deadline expiry during projection can ever wedge the
        // slot before any RPC is issued.
        let (cmd, fingerprint) =
            prepare_publish(self.transport.as_ref(), keys, request, identity, ctx).await?;
        ctx.check("publish_event_batch")?;
        let mut attempting = state.clone();
        attempting.pending_unknown = Some(PendingSlotPublication {
            slot_seq: identity.slot_seq,
            fingerprint: fingerprint.clone(),
            request: Box::new(request.clone()),
        });
        store_slot_state(slot_entry, attempting.clone());

        let maybe_dispatched = AtomicBool::new(false);
        match publish_prepared_event_batch_reconciled(
            self.transport.as_ref(),
            keys,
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
            Ok(outcome) => {
                // Advance `next_slot_seq` only when `client:ack[slot]` moved to
                // `identity.slot_seq`. Receipt-deduplicated replies perform zero
                // writes to `client:ack`, so the local sequence stays aligned.
                store_slot_state(
                    slot_entry,
                    attempting.settled(identity.slot_seq, outcome.slot_seq_acked)?,
                );
                Ok(outcome)
            }
            Err(error) => {
                let never_sent = !maybe_dispatched.load(Ordering::Relaxed);
                if !was_already_pending && (never_sent || is_definite_no_write_error(&error)) {
                    attempting.pending_unknown = None;
                    store_slot_state(slot_entry, attempting.clone());
                }
                if let SharedMetadataError::CasConflict {
                    resource: "client_ack",
                    ..
                } = &error
                    && let Some(refused) = attempting
                        .refused_at_seq
                        .clone()
                        .filter(|refused| refused.slot_seq == identity.slot_seq)
                {
                    return Err(self
                        .confirm_refused_copy(slot_entry, keys, &attempting, &refused, request, ctx)
                        .await
                        .unwrap_or(error));
                }
                Err(error)
            }
        }
    }

    /// Settles a pending request the server refused definitively.
    ///
    /// Reconciliation decides with the pending request's fingerprint and
    /// receipt. Not committed: returns a state without the pending request,
    /// which is kept as refused at that sequence. Committed: records the
    /// sequence and returns [`SharedMetadataError::IdempotentDuplicate`].
    ///
    /// # Errors
    ///
    /// - [`SharedMetadataError::IdempotentDuplicate`] when it committed.
    /// - The reconciliation error while the server cannot be read; the request
    ///   stays pending.
    /// - [`SharedMetadataError::LeaseLost`] for a retired slot, and
    ///   [`SharedMetadataError::RepairRequired`] for an ambiguous proof.
    async fn retire_refused_pending(
        &self,
        slot_entry: &PerVolumeSlotSlot,
        keys: &VolumeKeys,
        state: &VolumeSlotState,
        live_fence: &PublicationFence,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<VolumeSlotState> {
        let state = current_slot_state(slot_entry).unwrap_or_else(|| state.clone());
        let Some(pending) = state.pending_unknown.clone() else {
            return Ok(state);
        };
        let identity = RedisBatchIdentity {
            client_slot: state.client_slot,
            slot_seq: pending.slot_seq,
        };
        let retained_digest = pending.request.retained_publication_digest;
        let resolution = reconcile_unknown_outcome(
            self.transport.as_ref(),
            keys,
            identity,
            &pending.fingerprint,
            retained_digest,
            Some(live_fence),
            &self.diagnostics,
            ctx,
        )
        .await?;
        match resolution {
            UnknownOutcomeResolution::NotCommittedSafeToRepublish {
                last_acked_slot_seq,
            } if last_acked_slot_seq.checked_add(1) == Some(pending.slot_seq) => {
                self.diagnostics.record_reconcile_republished();
                let retired = VolumeSlotState {
                    pending_unknown: None,
                    refused_at_seq: Some(RefusedSlotPublication {
                        slot_seq: pending.slot_seq,
                        fingerprint: pending.fingerprint,
                        retained_digest,
                    }),
                    ..state
                };
                store_slot_state(slot_entry, retired.clone());
                Ok(retired)
            }
            UnknownOutcomeResolution::CommittedAndDurable {
                last_batch_version,
                slot_seq_acked,
                ..
            } => {
                store_slot_state(slot_entry, state.settled(pending.slot_seq, slot_seq_acked)?);
                Err(SharedMetadataError::IdempotentDuplicate {
                    operation: "publish_event_batch",
                    prior_version: last_batch_version,
                })
            }
            UnknownOutcomeResolution::NotCommittedSafeToRepublish {
                last_acked_slot_seq,
            } => Err(SharedMetadataError::RepairRequired {
                detail: RedactedBackendMessage::new(format!(
                    "client slot {} acknowledged sequence {last_acked_slot_seq} but pending publication sequence is {}",
                    identity.client_slot, pending.slot_seq
                )),
            }),
            UnknownOutcomeResolution::SlotRetiredQuarantineRequired { client_slot } => {
                Err(SharedMetadataError::LeaseLost {
                    lease_kind: "client_slot",
                    detail: RedactedBackendMessage::new(format!(
                        "client slot {client_slot} retired; quarantine and rebootstrap required"
                    )),
                })
            }
            UnknownOutcomeResolution::AmbiguousFailClosed { detail } => {
                Err(SharedMetadataError::RepairRequired {
                    detail: RedactedBackendMessage::new(detail),
                })
            }
        }
    }

    /// After a `client_ack` conflict at the sequence of `refused`, returns
    /// [`SharedMetadataError::IdempotentDuplicate`] when a delayed copy of the
    /// refused request committed there, and `None` otherwise.
    async fn confirm_refused_copy(
        &self,
        slot_entry: &PerVolumeSlotSlot,
        keys: &VolumeKeys,
        state: &VolumeSlotState,
        refused: &RefusedSlotPublication,
        request: &PublishEventBatchRequest,
        ctx: &RemoteCallContext,
    ) -> Option<SharedMetadataError> {
        let identity = RedisBatchIdentity {
            client_slot: state.client_slot,
            slot_seq: refused.slot_seq,
        };
        let resolution = reconcile_unknown_outcome(
            self.transport.as_ref(),
            keys,
            identity,
            &refused.fingerprint,
            refused.retained_digest,
            Some(&request.fence),
            &self.diagnostics,
            ctx,
        )
        .await
        .ok()?;
        let UnknownOutcomeResolution::CommittedAndDurable {
            last_batch_version,
            slot_seq_acked,
            ..
        } = resolution
        else {
            return None;
        };
        let settled = match state.settled(refused.slot_seq, slot_seq_acked) {
            Ok(settled) => settled,
            Err(error) => return Some(error),
        };
        store_slot_state(slot_entry, settled);
        Some(SharedMetadataError::IdempotentDuplicate {
            operation: "publish_event_batch",
            prior_version: last_batch_version,
        })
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

            // A different request never takes the slot sequence of an
            // unresolved publication: that publication may have committed, or a
            // delayed copy of it may still commit. Republish the pending request
            // itself at its sequence (fenced by the caller's live session; the
            // fingerprint does not bind the fence) until the server settles it.
            let superseded = state
                .pending_unknown
                .as_ref()
                .filter(|pending| pending.fingerprint != publication_request_fingerprint(request))
                .map(|pending| PublishEventBatchRequest {
                    fence: request.fence.clone(),
                    ..(*pending.request).clone()
                });
            let Some(pending_request) = superseded else {
                return self
                    .publish_at_slot(&slot_entry, &keys, &state, request, ctx)
                    .await
                    .map(|outcome| outcome.response);
            };
            match self
                .publish_at_slot(&slot_entry, &keys, &state, &pending_request, ctx)
                .await
            {
                // The pending publication is now in; the caller's request was
                // not published and can repeat its events, so it must replay
                // its own events and build the next request.
                Ok(outcome) => Err(SharedMetadataError::IdempotentDuplicate {
                    operation: "publish_event_batch",
                    prior_version: outcome.response.last_batch_version,
                }),
                // A definite refusal (for example a retained purge that a
                // concurrent policy change made stale) can repeat forever.
                // Once reconciliation proves the pending request did not
                // commit, the caller's rebuilt request takes the sequence.
                Err(error) if is_definite_no_write_error(&error) => {
                    let state = self
                        .retire_refused_pending(&slot_entry, &keys, &state, &request.fence, ctx)
                        .await?;
                    self.publish_at_slot(&slot_entry, &keys, &state, request, ctx)
                        .await
                        .map(|outcome| outcome.response)
                }
                Err(error) => Err(error),
            }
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

impl SharedVolumeBootstrapPort for RedisEventLogAdapter {
    fn backend_profile(&self) -> SharedBackendProfile {
        self.profile.clone()
    }

    fn resolve_volume<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SharedVolumeIdentity> {
        const OP: &str = "resolve_volume";
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            let mut cmd = redis::cmd("HMGET");
            cmd.arg(&keys.meta)
                .arg("uuid")
                .arg("metadata_format_version");
            let redis::Value::Array(parts) = query(self.transport.as_ref(), &cmd, OP, ctx).await?
            else {
                return Err(integrity(OP, "HMGET meta reply is not an array"));
            };
            let uuid_bytes =
                parts
                    .first()
                    .and_then(bytes_of)
                    .ok_or(SharedMetadataError::NotFound {
                        resource: "redis volume metadata",
                    })?;
            let volume_uuid = String::from_utf8(uuid_bytes)
                .map_err(|_| integrity(OP, "volume uuid is not valid UTF-8"))?;
            let format_version = parts
                .get(1)
                .and_then(bytes_of)
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .and_then(|text| text.parse::<u16>().ok());

            let raw_format = match read_raw_format_info(self.transport.as_ref(), &keys, ctx).await {
                Ok(bytes) => bytes,
                Err(SharedMetadataError::NotFound { .. }) => {
                    return Err(SharedMetadataError::NotFound {
                        resource: "shared_format_info",
                    });
                }
                Err(error) => return Err(error),
            };
            if raw_format.is_empty() {
                return Err(SharedMetadataError::NotFound {
                    resource: "shared_format_info",
                });
            }
            let format_info = crate::decode_format_info(&raw_format)
                .map_err(|error| storage(OP, &format!("decode shared format info: {error}")))?;
            if format_info.uuid != volume_uuid {
                return Err(storage(OP, "shared volume identity mismatch"));
            }
            let metadata_format_version = format_version.unwrap_or(format_info.format_version);
            Ok(SharedVolumeIdentity {
                volume_id,
                volume_uuid,
                metadata_format_version,
                format_info,
            })
        })
    }

    fn read_volume_protocol<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<VolumeProtocol>> {
        Box::pin(async move {
            let keys = self.volume_keys(volume_id)?;
            Ok(read_head_state(self.transport.as_ref(), &keys, ctx)
                .await?
                .policy)
        })
    }

    fn inspect_cutover_dry_run<'a>(
        &'a self,
        volume_id: i64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        local: &'a CutoverLocalState,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CutoverDryRunReport> {
        Box::pin(super::cutover::inspect_feature_cutover(
            self, volume_id, request, actor, local, ctx,
        ))
    }

    fn execute_feature_cutover<'a>(
        &'a self,
        volume_id: i64,
        expected_epoch: u64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        actor_id: &'a str,
        local: &'a CutoverLocalState,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CutoverDryRunReport> {
        Box::pin(async move {
            // A mount-bound adapter resolved and checked this identity at bootstrap.
            let volume_uuid = self.fetch_volume_uuid(volume_id, ctx).await?;
            super::cutover::execute_feature_cutover(
                self,
                volume_id,
                &volume_uuid,
                Some(expected_epoch),
                request,
                actor,
                actor_id,
                local,
                ctx,
            )
            .await
        })
    }

    fn read_compatible_checkpoint<'a>(
        &'a self,
        volume_id: i64,
        query: &'a CompatibleCheckpointQuery,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CompatibleCheckpointResult> {
        Box::pin(async move {
            RedisEventLogAdapter::read_compatible_checkpoint(self, volume_id, query, ctx).await
        })
    }
}

impl RedisEventLogAdapter {
    /// Reauthenticate the mount account without repeating server admission.
    #[cfg(feature = "postgres")]
    pub(crate) async fn recheck_volume_access(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<()> {
        const OP: &str = "recheck_volume_access";
        ctx.check(OP)?;
        let pool = self
            .subscriber_pool
            .as_ref()
            .ok_or_else(|| storage(OP, "missing Redis connection pool"))?;
        let keys = self.volume_keys(volume_id)?;
        let mut cmd = redis::cmd("HGET");
        cmd.arg(&keys.meta).arg("uuid");
        pool.probe_access(&cmd, ctx.remaining().unwrap_or_default(), &ctx.cancel)
            .await
            .map_err(|error| super::transport::map_transport_error(OP, error, ctx))
    }

    /// Reads the authoritative volume UUID from `meta` without requiring `format_info`.
    pub async fn fetch_volume_uuid(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<String> {
        self.lookup_volume_uuid(volume_id, ctx)
            .await?
            .ok_or(SharedMetadataError::NotFound {
                resource: "redis volume metadata",
            })
    }
    pub(crate) async fn lookup_volume_uuid(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<Option<String>> {
        const OP: &str = "fetch_volume_uuid";
        let keys = self.volume_keys(volume_id)?;
        let mut cmd = redis::cmd("HGET");
        cmd.arg(&keys.meta).arg("uuid");
        let value = query(self.transport.as_ref(), &cmd, OP, ctx).await?;
        if matches!(value, redis::Value::Nil) {
            return Ok(None);
        }
        let bytes = bytes_of(&value).ok_or_else(|| integrity(OP, "invalid volume uuid reply"))?;
        String::from_utf8(bytes)
            .map(Some)
            .map_err(|_| integrity(OP, "volume uuid is not valid UTF-8"))
    }

    /// Reads the authoritative `last_acked_slot_seq` from `client:ack[client_slot]`.
    ///
    /// `sfs_reserve_counter` writes the empty ack (`0`) in the same script that
    /// reserves the slot, so a missing record means the slot was released or
    /// retired. That surfaces as `LeaseLost { lease_kind: "client_slot" }`, the
    /// error `sfs_publish_event_batch` and unknown-outcome reconcile raise for it.
    pub async fn read_client_ack_seq(
        &self,
        volume_id: i64,
        client_slot: u64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<u64> {
        const OP: &str = "read_client_ack_seq";
        let keys = self.volume_keys(volume_id)?;
        let mut cmd = redis::cmd("HGET");
        cmd.arg(&keys.client_ack).arg(client_slot);
        let value = query(self.transport.as_ref(), &cmd, OP, ctx).await?;
        let Some(bytes) = bytes_of(&value) else {
            return Err(SharedMetadataError::LeaseLost {
                lease_kind: "client_slot",
                detail: RedactedBackendMessage::new(format!(
                    "client slot {client_slot} retired; quarantine and rebootstrap required"
                )),
            });
        };
        let raw = String::from_utf8(bytes)
            .map_err(|_| integrity(OP, "client ack record is not valid UTF-8"))?;
        let record = ClientAckRecord::parse(&raw)
            .ok_or_else(|| integrity(OP, "client ack record is malformed"))?;
        Ok(record.last_acked_slot_seq)
    }

    /// Returns all currently-referenced object IDs recorded in `snap:refcnt`.
    pub async fn read_current_reference_object_ids(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<HashSet<u64>> {
        const OP: &str = "read_current_reference_object_ids";
        let keys = self.volume_keys(volume_id)?;
        let mut out = HashSet::new();
        super::settings::scan_hash(
            self.transport.as_ref(),
            &keys.snap_refcnt,
            OP,
            ctx,
            |field, _| {
                let oid = std::str::from_utf8(&field)
                    .ok()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(|| integrity(OP, "snap:refcnt object id is invalid"))?;
                out.insert(oid);
                Ok(())
            },
        )
        .await?;
        Ok(out)
    }

    /// Returns all object IDs pinned by active or leased Snapshot v2 cuts.
    ///
    /// `snap:reach:hist` only grows, so it is read only when the cut versions
    /// differ from the previous call for this volume. Otherwise every new pin
    /// enters through `snap:reach:open`: a cut is the meta version when it was
    /// taken and `decref` closes an interval at a later batch version, so an
    /// interval that closed since then is pinned only if it started at or below
    /// the newest cut, which means the previous call saw it open. Pins are never
    /// dropped while the cut versions stay the same. The deletion claim scripts
    /// re-check pins atomically, so this set only filters candidates.
    pub async fn read_global_snapshot_pins(
        &self,
        volume_id: i64,
        ctx: &RemoteCallContext,
    ) -> SharedMetadataResult<HashSet<u64>> {
        const OP: &str = "read_global_snapshot_pins";
        let keys = self.volume_keys(volume_id)?;
        let mut cuts_cmd = redis::cmd("ZRANGE");
        cuts_cmd
            .arg(&keys.snap_cuts)
            .arg(0_i64)
            .arg(-1_i64)
            .arg("WITHSCORES");
        let redis::Value::Array(raw_cuts) =
            query(self.transport.as_ref(), &cuts_cmd, OP, ctx).await?
        else {
            return Err(integrity(OP, "ZRANGE snap:cuts reply is not an array"));
        };
        let mut cuts: Vec<u64> = Vec::with_capacity(raw_cuts.len() / 2);
        for pair in raw_cuts.as_chunks::<2>().0 {
            let score_str = bytes_of(&pair[1])
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .ok_or_else(|| integrity(OP, "snap:cuts score is not UTF-8"))?;
            let cut = score_str
                .parse::<u64>()
                .or_else(|_| {
                    score_str
                        .parse::<f64>()
                        .ok()
                        .filter(|v| v.is_finite() && *v >= 0.0 && v.fract() == 0.0)
                        .map(|v| v as u64)
                        .ok_or(())
                })
                .map_err(|_| integrity(OP, "snap:cuts score is not a valid version"))?;
            cuts.push(cut);
        }
        if cuts.is_empty() {
            self.lock_snapshot_pin_cache().remove(&volume_id);
            return Ok(HashSet::new());
        }
        cuts.sort_unstable();
        cuts.dedup();
        let max_cut = *cuts.last().expect("non-empty cuts");
        let cached = self
            .lock_snapshot_pin_cache()
            .get(&volume_id)
            .is_some_and(|cache| cache.cuts == cuts);

        let mut pinned = HashSet::new();
        super::settings::scan_hash(
            self.transport.as_ref(),
            &keys.snap_reach_open,
            OP,
            ctx,
            |oid_bytes, start_bytes| {
                let oid = String::from_utf8(oid_bytes)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| integrity(OP, "snap:reach:open object id is invalid"))?;
                let start = String::from_utf8(start_bytes)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| integrity(OP, "snap:reach:open start version is invalid"))?;
                if max_cut >= start {
                    pinned.insert(oid);
                }
                Ok(())
            },
        )
        .await?;
        if cached {
            let mut caches = self.lock_snapshot_pin_cache();
            // Re-checked under the lock: a concurrent call may have changed the cuts.
            if let Some(cache) = caches
                .get_mut(&volume_id)
                .filter(|cache| cache.cuts == cuts)
            {
                cache.pinned.extend(pinned);
                return Ok(cache.pinned.clone());
            }
        }
        super::settings::scan_hash(
            self.transport.as_ref(),
            &keys.snap_reach_hist,
            OP,
            ctx,
            |oid_bytes, blob| {
                let oid = String::from_utf8(oid_bytes)
                    .ok()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| integrity(OP, "snap:reach:hist object id is invalid"))?;
                if pinned.contains(&oid) {
                    return Ok(());
                }
                if blob.len() % 16 != 0 {
                    return Err(integrity(OP, "snap:reach:hist blob length is malformed"));
                }
                for chunk in blob.as_chunks::<16>().0 {
                    let start = u64::from_le_bytes(chunk[0..8].try_into().expect("8 bytes"));
                    let stop = u64::from_le_bytes(chunk[8..16].try_into().expect("8 bytes"));
                    let idx = cuts.partition_point(|&cut| cut < start);
                    if cuts.get(idx).is_some_and(|&cut| cut < stop) {
                        pinned.insert(oid);
                        break;
                    }
                }
                Ok(())
            },
        )
        .await?;
        self.lock_snapshot_pin_cache().insert(
            volume_id,
            SnapshotPinCache {
                cuts,
                pinned: pinned.clone(),
            },
        );
        Ok(pinned)
    }

    fn lock_snapshot_pin_cache(
        &self,
    ) -> std::sync::MutexGuard<'_, BTreeMap<i64, SnapshotPinCache>> {
        self.snapshot_pins
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }
}

/// Pins computed for one set of cut versions; see
/// [`RedisEventLogAdapter::read_global_snapshot_pins`].
struct SnapshotPinCache {
    cuts: Vec<u64>,
    pinned: HashSet<u64>,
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
        /// Like `Fcall`, and the FCALL must carry this request fingerprint.
        FcallCarrying(
            &'static str,
            String,
            Result<(Value, DurableWriteOutcome), RedisTransportError>,
        ),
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
                    Step::FcallCarrying(expected, fingerprint, reply) => {
                        assert_eq!(args[0], "FCALL");
                        assert_eq!(args[1], expected);
                        assert!(
                            args.iter().any(|arg| arg.contains(&fingerprint)),
                            "FCALL must carry request fingerprint {fingerprint}"
                        );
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
            attachment_cut: None,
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

    fn renew_session_ok() -> Step {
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
        )
    }

    /// Leaves `req` as an unresolved unknown outcome at slot sequence 1: the
    /// FCALL reply is lost and the in-call reconciliation fails too, as when
    /// the server is killed mid-publication.
    async fn leave_unknown_outcome(adapter: &RedisEventLogAdapter, req: &PublishEventBatchRequest) {
        let err = adapter.publish_event_batch(req, &ctx()).await.unwrap_err();
        assert!(matches!(err, SharedMetadataError::Unavailable { .. }));
        assert_eq!(
            adapter.pending_unknown_publication(1),
            Some((1, publication_request_fingerprint(req)))
        );
    }

    fn unknown_outcome_steps() -> Vec<Step> {
        vec![
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Err(unavailable())),
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Err(unavailable())),
        ]
    }

    fn adapter_with(transport: &Arc<Scripted>) -> RedisEventLogAdapter {
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        )
        .with_max_reconcile_attempts(1);
        adapter.bind_client_slot(1, 5, 0).unwrap();
        adapter
    }

    fn publish_dup(bv: i64, slot_acked: bool) -> Value {
        Value::Array(vec![
            bulk("dup"),
            Value::Int(bv),
            Value::Int(bv),
            Value::Int(1),
            Value::Int(bv),
            Value::Int(0),
            Value::Int(20),
            Value::Int(0),
            Value::Int(-1),
            Value::Int(i64::from(slot_acked)),
        ])
    }

    fn refusal(code: &str, fields: &[&str]) -> Value {
        let mut items = vec![bulk("err"), bulk(code)];
        items.extend(fields.iter().map(|field| bulk(field)));
        Value::Array(items)
    }

    fn head_state_steps(version: i64) -> [Step; 3] {
        [
            renew_session_ok(),
            Step::Query("HGETALL", Ok(head_meta(version))),
            Step::Query("HGETALL", Ok(Value::Array(Vec::new()))),
        ]
    }

    #[tokio::test]
    async fn different_batch_after_unknown_outcome_republishes_the_pending_request_first() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);
        let fp_b = publication_request_fingerprint(&req_b);
        let mut steps = unknown_outcome_steps();
        steps.extend([
            // req_b never takes seq 1: req_a itself is republished there.
            Step::FcallCarrying(
                FN_PUBLISH_EVENT_BATCH,
                fp_a.clone(),
                Ok((publish_ok(1), durable())),
            ),
            Step::Hint(r#"{"v":1}"#),
            // After the caller replays its own events, its next request takes seq 2.
            Step::FcallCarrying(FN_PUBLISH_EVENT_BATCH, fp_b, Ok((publish_ok(2), durable()))),
            Step::Hint(r#"{"v":2}"#),
        ]);
        let transport = Scripted::new(steps);
        let adapter = adapter_with(&transport);
        leave_unknown_outcome(&adapter, &req_a).await;

        // req_b may repeat req_a's events, so it is refused once req_a is in.
        let err = adapter
            .publish_event_batch(&req_b, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            SharedMetadataError::IdempotentDuplicate {
                operation: "publish_event_batch",
                prior_version: 1,
            }
        ));
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 2);

        let resp = adapter.publish_event_batch(&req_b, &ctx()).await.unwrap();
        assert_eq!(resp.last_batch_version, 2);
        assert!(!resp.deduplicated);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 3);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn different_batch_after_unknown_outcome_confirms_committed_pending_without_rewriting_it()
    {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);
        let mut steps = unknown_outcome_steps();
        steps.extend([
            // req_a already committed (or a delayed copy of it did): the server
            // deduplicates the republished req_a, then the AOF barrier proves it.
            Step::FcallCarrying(
                FN_PUBLISH_EVENT_BATCH,
                fp_a,
                Ok((publish_dup(1, true), durable())),
            ),
            renew_session_ok(),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let transport = Scripted::new(steps);
        let adapter = adapter_with(&transport);
        leave_unknown_outcome(&adapter, &req_a).await;

        let err = adapter
            .publish_event_batch(&req_b, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            SharedMetadataError::IdempotentDuplicate {
                operation: "publish_event_batch",
                prior_version: 1,
            }
        ));
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 2);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn different_batch_keeps_pending_while_server_cannot_resolve_it() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);
        let mut steps = unknown_outcome_steps();
        steps.extend([
            // Server still down: the republished req_a has an unknown outcome too.
            Step::FcallCarrying(FN_PUBLISH_EVENT_BATCH, fp_a.clone(), Err(unavailable())),
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Err(unavailable())),
        ]);
        let transport = Scripted::new(steps);
        let adapter = adapter_with(&transport);
        leave_unknown_outcome(&adapter, &req_a).await;

        let err = adapter
            .publish_event_batch(&req_b, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(err, SharedMetadataError::Unavailable { .. }));
        assert_eq!(adapter.pending_unknown_publication(1), Some((1, fp_a)));
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 1);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn definitely_refused_pending_gives_its_sequence_to_the_rebuilt_request_once_proven_absent()
     {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);
        let fp_b = publication_request_fingerprint(&req_b);
        let mut steps = unknown_outcome_steps();
        steps.extend([
            // A concurrent trash policy change makes req_a's purge stale.
            Step::FcallCarrying(
                FN_PUBLISH_EVENT_BATCH,
                fp_a,
                Ok((
                    refusal("RETAINED_STALE_EXPIRY", &["50", "1", "2"]),
                    durable(),
                )),
            ),
            // Reconciliation proves req_a did not commit at seq 1...
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk("0:0:0:0"))),
            // ...so the rebuilt req_b takes seq 1 in the same call.
            Step::FcallCarrying(FN_PUBLISH_EVENT_BATCH, fp_b, Ok((publish_ok(1), durable()))),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let transport = Scripted::new(steps);
        let adapter = adapter_with(&transport);
        leave_unknown_outcome(&adapter, &req_a).await;

        let resp = adapter.publish_event_batch(&req_b, &ctx()).await.unwrap();
        assert_eq!(resp.last_batch_version, 1);
        assert!(!resp.deduplicated);
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 2);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn delayed_copy_of_refused_pending_that_wins_the_sequence_is_confirmed() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);
        let fp_b = publication_request_fingerprint(&req_b);
        let mut steps = unknown_outcome_steps();
        steps.extend([
            Step::FcallCarrying(
                FN_PUBLISH_EVENT_BATCH,
                fp_a.clone(),
                Ok((
                    refusal("RETAINED_STALE_EXPIRY", &["50", "1", "2"]),
                    durable(),
                )),
            ),
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk("0:0:0:0"))),
            // A delayed copy of req_a took seq 1 first: req_b is refused.
            Step::FcallCarrying(
                FN_PUBLISH_EVENT_BATCH,
                fp_b,
                Ok((
                    refusal("CAS_CONFLICT", &["client_ack", "2", "1"]),
                    durable(),
                )),
            ),
            // The refused request recorded for seq 1 is checked and confirmed.
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk(&format!("1:1:1:1:{fp_a}")))),
        ]);
        steps.extend(head_state_steps(1));
        steps.push(Step::Hint(r#"{"v":1}"#));
        let transport = Scripted::new(steps);
        let adapter = adapter_with(&transport);
        leave_unknown_outcome(&adapter, &req_a).await;

        let err = adapter
            .publish_event_batch(&req_b, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            SharedMetadataError::IdempotentDuplicate {
                operation: "publish_event_batch",
                prior_version: 1,
            }
        ));
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 2);
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn receipt_confirmed_pending_keeps_the_unacknowledged_sequence() {
        let mut req_a = sample_request(101);
        req_a.retained_publication_digest = Some([7; 32]);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);
        let mut steps = unknown_outcome_steps();
        steps.extend([
            // req_a's retained publication was already committed under another
            // sequence: the receipt deduplicates it without touching client:ack.
            Step::FcallCarrying(
                FN_PUBLISH_EVENT_BATCH,
                fp_a,
                Ok((publish_dup(1, false), durable())),
            ),
            renew_session_ok(),
            Step::Hint(r#"{"v":1}"#),
        ]);
        let transport = Scripted::new(steps);
        let adapter = adapter_with(&transport);
        leave_unknown_outcome(&adapter, &req_a).await;

        let err = adapter
            .publish_event_batch(&req_b, &ctx())
            .await
            .unwrap_err();
        assert!(matches!(
            err,
            SharedMetadataError::IdempotentDuplicate {
                operation: "publish_event_batch",
                prior_version: 1,
            }
        ));
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(
            adapter.next_batch_identity(1).unwrap().slot_seq,
            1,
            "client:ack did not move, so seq 1 stays free"
        );
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn explicit_reconcile_resolves_pending_then_allows_next_batch() {
        let req_a = sample_request(101);
        let req_b = sample_request(202);
        let fp_a = publication_request_fingerprint(&req_a);

        // 1) req_a fails with Unavailable (max_reconcile_attempts = 0 -> unresolved!).
        // 2) reconcile_unknown_outcome confirms req_a committed -> clears pending, advances seq to 2.
        // 3) req_b then publishes at seq 2 -> bv 2.
        let transport = Scripted::new(vec![
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Err(unavailable())),
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk(&format!("1:1:1:1:{fp_a}")))),
            renew_session_ok(),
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
    async fn pending_unknown_survives_checkout_failure_on_republish() {
        let transport = Scripted::new(vec![
            Step::Fcall(FN_PUBLISH_EVENT_BATCH, Err(unavailable())),
            Step::Reprove(RedisAdmission::ReadWrite),
            Step::Query("HGET", Ok(bulk("0:0:0:0"))),
            Step::Fcall(
                FN_PUBLISH_EVENT_BATCH,
                Err(RedisTransportError::NotDispatched(Box::new(unavailable()))),
            ),
        ]);
        let adapter = adapter_with(&transport);
        leave_unknown_outcome(&adapter, &sample_request(101)).await;
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn checkout_failure_before_first_publish_leaves_no_pending_unknown() {
        let transport = Scripted::new(vec![Step::Fcall(
            FN_PUBLISH_EVENT_BATCH,
            Err(RedisTransportError::NotDispatched(Box::new(unavailable()))),
        )]);
        let adapter = adapter_with(&transport);
        let error = adapter
            .publish_event_batch(&sample_request(101), &ctx())
            .await
            .unwrap_err();
        assert!(matches!(error, SharedMetadataError::Unavailable { .. }));
        assert_eq!(adapter.pending_unknown_publication(1), None);
        assert_eq!(adapter.next_batch_identity(1).unwrap().slot_seq, 1);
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

    #[cfg(feature = "postgres")]
    #[tokio::test]
    async fn snapshot_uuid_absence_redis() {
        let transport = Scripted::new(vec![
            Step::Query("HGET", Ok(Value::Int(1))),
            Step::Query("HGET", Ok(Value::Nil)),
            Step::Query("HGET", Ok(Value::Nil)),
        ]);
        let adapter = RedisEventLogAdapter::new(transport, RedisKeyPrefix::default_v1());
        let malformed = adapter.lookup_volume_uuid(1, &ctx()).await.unwrap_err();
        assert!(matches!(
            crate::mount_access::admit_snapshot("original", Err(malformed.into_meta_error())),
            Err(crate::engine::MetaError::Serialization(_))
        ));
        assert!(matches!(
            adapter.fetch_volume_uuid(1, &ctx()).await,
            Err(SharedMetadataError::NotFound { .. })
        ));
        crate::mount_access::assert_snapshot_absence(
            adapter
                .lookup_volume_uuid(1, &ctx())
                .await
                .map_err(SharedMetadataError::into_meta_error),
        );
    }
    #[tokio::test]
    async fn fetch_volume_uuid_and_read_client_ack_seq_decode_redis_replies() {
        let transport = Scripted::new(vec![
            Step::Query(
                "HGET",
                Ok(Value::BulkString(
                    b"11111111-2222-3333-4444-555555555555".to_vec(),
                )),
            ),
            Step::Query("HGET", Ok(Value::Nil)),
            Step::Query("HGET", Ok(Value::BulkString(b"0:0:0:0".to_vec()))),
            Step::Query(
                "HGET",
                Ok(Value::BulkString(b"7:10:12:3:0123456789abcdef".to_vec())),
            ),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );

        let uuid = adapter.fetch_volume_uuid(1, &ctx()).await.unwrap();
        assert_eq!(uuid, "11111111-2222-3333-4444-555555555555");
        // A missing record means the slot was released or retired, never "fresh".
        let retired = adapter.read_client_ack_seq(1, 3, &ctx()).await.unwrap_err();
        assert!(
            matches!(
                retired,
                SharedMetadataError::LeaseLost {
                    lease_kind: "client_slot",
                    ..
                }
            ),
            "{retired:?}"
        );
        // Reservation writes the empty ack, so a fresh slot reads as sequence 0.
        assert_eq!(adapter.read_client_ack_seq(1, 3, &ctx()).await.unwrap(), 0);
        assert_eq!(adapter.read_client_ack_seq(1, 3, &ctx()).await.unwrap(), 7);
        assert_eq!(transport.remaining(), 0);
    }

    fn scan_page(cursor: &[u8], rows: Vec<Value>) -> Step {
        Step::Query(
            "HSCAN",
            Ok(Value::Array(vec![
                Value::BulkString(cursor.to_vec()),
                Value::Array(rows),
            ])),
        )
    }

    #[tokio::test]
    async fn read_current_reference_object_ids_and_global_snapshot_pins_match_lua_intervals() {
        let mut hist_blob = Vec::new();
        hist_blob.extend_from_slice(&5_u64.to_le_bytes());
        hist_blob.extend_from_slice(&12_u64.to_le_bytes());
        let mut unpinned_blob = Vec::new();
        unpinned_blob.extend_from_slice(&1_u64.to_le_bytes());
        unpinned_blob.extend_from_slice(&4_u64.to_le_bytes());

        let transport = Scripted::new(vec![
            scan_page(b"7", vec![]),
            scan_page(
                b"9",
                vec![
                    Value::BulkString(b"100".to_vec()),
                    Value::BulkString(b"1".to_vec()),
                ],
            ),
            scan_page(
                b"0",
                vec![
                    Value::BulkString(b"100".to_vec()),
                    Value::BulkString(b"1".to_vec()),
                    Value::BulkString(b"200".to_vec()),
                    Value::BulkString(b"1".to_vec()),
                ],
            ),
            Step::Query("ZRANGE", Ok(Value::Array(vec![]))),
            // Active cut at version 10: pins open oid 300 (start=8 <= 10) and hist oid 400 ([5, 12)),
            // but not open oid 301 (start=11 > 10) or hist oid 401 ([1, 4)).
            Step::Query(
                "ZRANGE",
                Ok(Value::Array(vec![
                    Value::BulkString(b"snap-1".to_vec()),
                    Value::BulkString(b"10".to_vec()),
                ])),
            ),
            scan_page(
                b"0",
                vec![
                    Value::BulkString(b"300".to_vec()),
                    Value::BulkString(b"8".to_vec()),
                    Value::BulkString(b"301".to_vec()),
                    Value::BulkString(b"11".to_vec()),
                ],
            ),
            scan_page(
                b"0",
                vec![
                    Value::BulkString(b"400".to_vec()),
                    Value::BulkString(hist_blob),
                    Value::BulkString(b"401".to_vec()),
                    Value::BulkString(unpinned_blob),
                ],
            ),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );

        let refs = adapter
            .read_current_reference_object_ids(1, &ctx())
            .await
            .unwrap();
        assert_eq!(refs, std::collections::HashSet::from([100_u64, 200_u64]));
        assert!(
            adapter
                .read_global_snapshot_pins(1, &ctx())
                .await
                .unwrap()
                .is_empty()
        );
        let pins = adapter.read_global_snapshot_pins(1, &ctx()).await.unwrap();
        assert_eq!(pins, std::collections::HashSet::from([300_u64, 400_u64]));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn global_snapshot_pins_read_history_only_when_the_cut_set_changes() {
        fn interval(start: u64, stop: u64) -> Vec<u8> {
            [start.to_le_bytes(), stop.to_le_bytes()].concat()
        }
        fn bulk(bytes: &[u8]) -> Value {
            Value::BulkString(bytes.to_vec())
        }
        let cuts = |pairs: &[(&[u8], &[u8])]| {
            Step::Query(
                "ZRANGE",
                Ok(Value::Array(
                    pairs
                        .iter()
                        .flat_map(|(id, cut)| [bulk(id), bulk(cut)])
                        .collect(),
                )),
            )
        };
        let hash = |pairs: Vec<(&[u8], Vec<u8>)>| {
            scan_page(
                b"0",
                pairs
                    .into_iter()
                    .flat_map(|(field, value)| [bulk(field), Value::BulkString(value)])
                    .collect(),
            )
        };
        let transport = Scripted::new(vec![
            // First pass: full history read at cut 10.
            cuts(&[(b"snap-1", b"10")]),
            hash(vec![(b"300", b"8".to_vec()), (b"301", b"11".to_vec())]),
            hash(vec![(b"400", interval(5, 12)), (b"401", interval(1, 4))]),
            // Same cut set: only the open intervals are read. 300 has closed since,
            // so it is in history now, and 500 opened at version 9.
            cuts(&[(b"snap-1", b"10")]),
            hash(vec![(b"500", b"9".to_vec())]),
            // A changed cut set recomputes from history and drops stale pins.
            cuts(&[(b"snap-2", b"3")]),
            hash(vec![(b"500", b"9".to_vec())]),
            hash(vec![
                (b"300", interval(8, 15)),
                (b"400", interval(5, 12)),
                (b"401", interval(1, 4)),
            ]),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );
        let pins = |expected: &[u64]| {
            expected
                .iter()
                .copied()
                .collect::<std::collections::HashSet<u64>>()
        };

        let first = adapter.read_global_snapshot_pins(1, &ctx()).await.unwrap();
        assert_eq!(first, pins(&[300, 400]));
        let second = adapter.read_global_snapshot_pins(1, &ctx()).await.unwrap();
        assert_eq!(second, pins(&[300, 400, 500]));
        let third = adapter.read_global_snapshot_pins(1, &ctx()).await.unwrap();
        assert_eq!(third, pins(&[401]));
        assert_eq!(transport.remaining(), 0);
    }

    #[tokio::test]
    async fn shared_volume_bootstrap_port_resolves_volume_and_protocol() {
        use crate::shared_metadata::ports::SharedVolumeBootstrapPort;

        let format = crate::schema::FormatInfo::new(
            "vol-test".to_owned(),
            "aaaaaaaa-bbbb-cccc-dddd-eeeeeeeeeeee".to_owned(),
            crate::schema::FormatInfoDataStore {
                bucket: "bkt".to_owned(),
                endpoint: "http://127.0.0.1:9000".to_owned(),
                region: "us-east-1".to_owned(),
                access_key: "ak".to_owned(),
                secret_key: "sk".to_owned(),
            },
            4,
        )
        .unwrap();
        let format_bytes = serde_json::to_vec(&format).unwrap();

        let transport = Scripted::new(vec![
            Step::Query(
                "HMGET",
                Ok(Value::Array(vec![
                    Value::BulkString(format.uuid.as_bytes().to_vec()),
                    Value::BulkString(format.format_version.to_string().into_bytes()),
                ])),
            ),
            Step::Query("GET", Ok(Value::BulkString(format_bytes))),
            Step::Query(
                "HGETALL",
                Ok(Value::Array(
                    [
                        "metadata_format_version",
                        "7",
                        "publication_epoch",
                        "0",
                        "write_requirement",
                        "1",
                        "version",
                        "0",
                        "checkpoint_version",
                        "0",
                        "checkpoint_publication_state",
                        "pending",
                        "event_log_prune_floor",
                        "0",
                        "total_event_payload_bytes",
                        "0",
                        "checkpoint_total_event_bytes",
                        "0",
                    ]
                    .map(|s| Value::BulkString(s.as_bytes().to_vec()))
                    .to_vec(),
                )),
            ),
            Step::Query("HGETALL", Ok(Value::Array(vec![]))),
        ]);
        let adapter = RedisEventLogAdapter::new(
            Arc::clone(&transport) as Arc<dyn RedisCommandTransport>,
            RedisKeyPrefix::default_v1(),
        );

        let identity = adapter.resolve_volume(1, &ctx()).await.unwrap();
        assert_eq!(identity.volume_id, 1);
        assert_eq!(identity.volume_uuid, format.uuid);
        assert_eq!(identity.format_info.name, "vol-test");
        assert_eq!(
            adapter
                .read_volume_protocol(1, &ctx())
                .await
                .unwrap()
                .unwrap()
                .epoch,
            0
        );
        assert_eq!(transport.remaining(), 0);
    }
}
