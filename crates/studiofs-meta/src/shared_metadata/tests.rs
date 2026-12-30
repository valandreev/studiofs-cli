//! Unit tests for the backend-neutral shared metadata protocol contracts.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::sync::Mutex;
use std::time::Duration;

use jiff::Timestamp;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

use crate::client_sessions::{ClientSession, SessionCapabilities};
use crate::compat::{CheckpointDescriptor, ClientCapabilities};
use crate::engine::{
    BootstrapCheckpointDescriptor, CheckpointEncoding, MetaError, UpgradeRequiredReason,
};
use crate::events::{MetaEvent, encode_event};
use crate::schema::{
    FileLockLease, FileLockLeaseAcquireOutcome, FileLockLeaseReleaseOutcome,
    FileLockLeaseRenewOutcome, FormatInfo, HardLockKind,
};
use crate::trash::VolumeSettings;
use crate::types::Ino;
use crate::volume_protocol::{
    CapabilityRole, CutoverDryRunReport, CutoverLocalState, CutoverPhase, CutoverRequest,
    CutoverSharedState, FeatureState, OfflineClientPolicy, ProtocolRejection, VolumeProtocol,
    evaluate_cutover_readiness,
};

use super::*;

#[derive(Default)]
struct InMemoryState {
    head_version: i64,
    checkpoint_version: i64,
    checkpoint_generation: i64,
    checkpoint_encoding: Option<CheckpointEncoding>,
    snapshot_source_floor: Option<i64>,
    prune_floor: i64,
    total_pruned_rows: u64,
    next_seq_id: i64,
    next_client_slot: u64,
    next_namespace: u32,
    policy: Option<VolumeProtocol>,
    format_info: Option<FormatInfo>,
    settings: VolumeSettings,
    events: Vec<ReplayedEventRow>,
    receipts: HashMap<[u8; 32], i64>,
    /// Event kinds of the most recent `publish_event_batch` request, before deduplication.
    last_publish_event_kinds: Vec<&'static str>,
    checkpoint_lease: Option<LeaseToken>,
    janitor_lock: Option<LeaseToken>,
    clock_offset_ms: i64,
    sessions: HashMap<Uuid, (ClientSession, String)>,
    file_locks: HashMap<Ino, FileLockLease>,
    watermarks: HashMap<u32, u64>,
    notifications: VecDeque<ChangeNotification>,
    retained_authority: BTreeMap<Ino, crate::trash::RetainedEntry>,
    fail_read_protocol: Option<SharedMetadataError>,
    /// Makes every `prune_event_log` call report a stale maintenance epoch.
    force_stale_prune: bool,
    prune_calls: usize,
    protocol_reads: usize,
}

impl InMemoryState {
    fn cutover_report(
        &self,
        current: &VolumeProtocol,
        request: &CutoverRequest,
        actor: &ClientCapabilities,
        local: &CutoverLocalState,
    ) -> CutoverDryRunReport {
        let now = Timestamp::now();
        let sessions = self
            .sessions
            .values()
            .map(|(session, _)| {
                let mut session = session.clone();
                session.active = session.lease_expires_at > now;
                session
            })
            .collect::<Vec<_>>();
        let available_checkpoints = self
            .checkpoint_encoding
            .iter()
            .filter_map(|encoding| {
                Some(CheckpointDescriptor {
                    format: u16::try_from(encoding.format).ok()?,
                    schema: u16::try_from(encoding.schema).ok()?,
                })
            })
            .collect();
        evaluate_cutover_readiness(
            current,
            request,
            actor,
            &sessions,
            local,
            &CutoverSharedState {
                remote_head_version: self.head_version,
                checkpoint_version: self.checkpoint_version,
                checkpoint_ready: self.checkpoint_encoding.is_some(),
                available_checkpoints,
                snapshot_or_gc_active: false,
                active_maintenance_detail: None,
            },
        )
    }
}

struct InMemorySharedMetadataAdapter {
    profile: SharedBackendProfile,
    volume_id: i64,
    volume_uuid: String,
    metadata_format_version: u16,
    state: Mutex<InMemoryState>,
}

impl InMemorySharedMetadataAdapter {
    fn new(profile: SharedBackendProfile) -> Self {
        let state = InMemoryState {
            next_namespace: 1,
            policy: Some(VolumeProtocol::baseline()),
            ..Default::default()
        };
        Self {
            profile,
            volume_id: 1,
            volume_uuid: "00000000-0000-0000-0000-000000000001".to_owned(),
            metadata_format_version: crate::version::SHARED_VOLUME_FORMAT.current,
            state: Mutex::new(state),
        }
    }

    fn check_publication_fence(
        &self,
        state: &InMemoryState,
        fence: &PublicationFence,
    ) -> SharedMetadataResult<()> {
        if fence.expected_format_version != self.metadata_format_version {
            return Err(PublicationFenceReason::FormatMismatch {
                expected: fence.expected_format_version,
                found: self.metadata_format_version,
            }
            .into());
        }
        if let Some(policy) = &state.policy
            && fence.write_requirement < policy.write_requirement
        {
            return Err(PublicationFenceReason::WriteRequirementNewer {
                found: policy.write_requirement,
                supported: fence.write_requirement,
            }
            .into());
        }
        Self::check_publication_session(state, fence)
    }

    fn check_publication_session(
        state: &InMemoryState,
        fence: &PublicationFence,
    ) -> SharedMetadataResult<()> {
        let (session, _) = state
            .sessions
            .get(&fence.session_id)
            .filter(|(session, owner)| {
                owner == &fence.session_owner
                    && session.fencing_token == fence.session_fencing_token
                    && session.lease_expires_at > Timestamp::now()
            })
            .ok_or(PublicationFenceReason::SessionFenceLost)?;
        let current_epoch = state.policy.as_ref().map_or(0, |policy| policy.epoch);
        if fence.policy_epoch != current_epoch
            || u64::try_from(session.policy_epoch) != Ok(current_epoch)
        {
            return Err(PublicationFenceReason::PolicyEpochStale {
                expected: fence.policy_epoch,
                found: current_epoch,
            }
            .into());
        }
        Ok(())
    }
}

struct InMemorySubscription {
    queue: VecDeque<ChangeNotification>,
}

impl SharedChangeSubscription for InMemorySubscription {
    fn next_notification<'a>(
        &'a mut self,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ChangeNotification> {
        Box::pin(async move {
            ctx.check("next_notification")?;
            self.queue
                .pop_front()
                .ok_or_else(|| SharedMetadataError::DeadlineExceeded {
                    operation: "next_notification",
                    detail: RedactedBackendMessage::new("no pending notifications"),
                })
        })
    }
}

impl SharedVolumeBootstrapPort for InMemorySharedMetadataAdapter {
    fn backend_profile(&self) -> SharedBackendProfile {
        self.profile.clone()
    }

    fn resolve_volume<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SharedVolumeIdentity> {
        Box::pin(async move {
            ctx.check("resolve_volume")?;
            if volume_id != self.volume_id {
                return Err(SharedMetadataError::NotFound { resource: "volume" });
            }
            let guard = self.state.lock().expect("state lock");
            let format_info = guard
                .format_info
                .clone()
                .ok_or(SharedMetadataError::NotFound {
                    resource: "format_info",
                })?;
            Ok(SharedVolumeIdentity {
                volume_id: self.volume_id,
                volume_uuid: self.volume_uuid.clone(),
                metadata_format_version: self.metadata_format_version,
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
            ctx.check("read_volume_protocol")?;
            if volume_id != self.volume_id {
                return Err(SharedMetadataError::NotFound { resource: "volume" });
            }
            let mut guard = self.state.lock().expect("state lock");
            guard.protocol_reads += 1;
            if let Some(error) = &guard.fail_read_protocol {
                return Err(error.clone());
            }
            Ok(guard.policy.clone())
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
        Box::pin(async move {
            ctx.check("inspect_cutover_dry_run")?;
            if volume_id != self.volume_id {
                return Err(SharedMetadataError::NotFound { resource: "volume" });
            }
            let guard = self.state.lock().expect("state lock");
            let current = guard.policy.as_ref().ok_or(SharedMetadataError::NotFound {
                resource: "volume_protocol",
            })?;
            Ok(guard.cutover_report(current, request, actor, local))
        })
    }

    fn execute_feature_cutover<'a>(
        &'a self,
        volume_id: i64,
        expected_epoch: u64,
        request: &'a CutoverRequest,
        actor: &'a ClientCapabilities,
        _actor_id: &'a str,
        local: &'a CutoverLocalState,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CutoverDryRunReport> {
        Box::pin(async move {
            ctx.check("execute_feature_cutover")?;
            if volume_id != self.volume_id {
                return Err(SharedMetadataError::NotFound { resource: "volume" });
            }
            let mut guard = self.state.lock().expect("state lock");
            let current = guard.policy.as_ref().ok_or(SharedMetadataError::NotFound {
                resource: "volume_protocol",
            })?;
            if expected_epoch != current.epoch {
                return Err(SharedMetadataError::PolicyEpochConflict {
                    expected: expected_epoch,
                    found: current.epoch,
                });
            }
            let report = guard.cutover_report(current, request, actor, local);
            if !report.is_ready() {
                let summary = report
                    .blockers
                    .iter()
                    .map(ToString::to_string)
                    .collect::<Vec<_>>()
                    .join("; ");
                return Err(SharedMetadataError::CutoverRefused {
                    detail: RedactedBackendMessage::new(summary),
                });
            }
            if let Some(proposed) = &report.proposed
                && report.current_epoch != report.next_epoch
            {
                guard.policy = Some(VolumeProtocol {
                    epoch: report.next_epoch,
                    ..proposed.clone()
                });
            }
            Ok(report)
        })
    }

    fn read_compatible_checkpoint<'a>(
        &'a self,
        volume_id: i64,
        _query: &'a CompatibleCheckpointQuery,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CompatibleCheckpointResult> {
        Box::pin(async move {
            ctx.check("read_compatible_checkpoint")?;
            if volume_id != self.volume_id {
                return Err(SharedMetadataError::NotFound { resource: "volume" });
            }
            let guard = self.state.lock().expect("state lock");
            if guard.checkpoint_generation == 0 {
                return Err(SharedMetadataError::NeedCompatibleCheckpoint {
                    replay_floor: guard.prune_floor,
                });
            }
            Ok(CompatibleCheckpointResult {
                descriptor: BootstrapCheckpointDescriptor {
                    volume_id: self.volume_id,
                    volume_uuid: self.volume_uuid.clone(),
                    format_info_bytes: Vec::new(),
                    metadata_format_version: self.metadata_format_version,
                    remote_head_version: guard.head_version,
                    checkpoint_version: guard.checkpoint_version,
                    checkpoint_encoding: guard.checkpoint_encoding,
                    checkpoint_bytes: Vec::new(),
                    checkpoint_sha256: vec![0; 32],
                    publication_state: "published".to_owned(),
                    publication_generation: guard.checkpoint_generation,
                },
                event_log_prune_floor: guard.prune_floor,
            })
        })
    }
}

impl SharedEventLogPort for InMemorySharedMetadataAdapter {
    fn validate_publication_session<'a>(
        &'a self,
        _volume_id: i64,
        fence: &'a PublicationFence,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        Box::pin(async move {
            ctx.check("validate_publication_session")?;
            Self::check_publication_session(&self.state.lock().expect("state lock"), fence)
        })
    }

    fn publish_event_batch<'a>(
        &'a self,
        request: &'a PublishEventBatchRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, PublishEventBatchResponse> {
        Box::pin(async move {
            ctx.check("publish_event_batch")?;
            self.profile.require_all(
                &[
                    SharedBackendPrimitive::AtomicMultiRecordPublication,
                    SharedBackendPrimitive::ServerSidePublicationFencing,
                    SharedBackendPrimitive::MonotonicPerVolumeVersion,
                ],
                "publish_event_batch",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            guard.last_publish_event_kinds = request
                .batches
                .iter()
                .flat_map(|batch| batch.events.iter().map(|ev| ev.event.kind()))
                .collect();
            self.check_publication_fence(&guard, &request.fence)?;
            if let Some(digest) = request.retained_publication_digest
                && let Some(&prior_version) = guard.receipts.get(&digest)
            {
                return Ok(PublishEventBatchResponse {
                    last_batch_version: prior_version,
                    head_version: guard.head_version,
                    checkpoint_version: guard.checkpoint_version,
                    total_event_payload_bytes: 0,
                    checkpoint_total_event_bytes: 0,
                    checkpoint_age_ms: 0,
                    deduplicated: true,
                });
            }
            for batch in &request.batches {
                guard.head_version += 1;
                let batch_version = guard.head_version;
                for EncodedEvent { event, payload } in &batch.events {
                    guard.next_seq_id += 1;
                    let seq_id = guard.next_seq_id;
                    guard.events.push(ReplayedEventRow {
                        batch_version,
                        seq_id,
                        event_type: event.kind().to_owned(),
                        event_payload: payload.clone(),
                        client_id: request.client_id.clone(),
                        client_timestamp: None,
                    });
                }
            }
            let last_batch_version = guard.head_version;
            if let Some(digest) = request.retained_publication_digest {
                guard.receipts.insert(digest, last_batch_version);
            }
            if let Some(watermark) = request.payload_watermark {
                let entry = guard.watermarks.entry(watermark.namespace).or_insert(0);
                *entry = (*entry).max(watermark.acked_through);
            }
            guard.notifications.push_back(ChangeNotification {
                volume_id: request.volume_id,
                kind: ChangeNotificationKind::MetadataChanged {
                    observed_version: Some(last_batch_version),
                },
            });
            Ok(PublishEventBatchResponse {
                last_batch_version,
                head_version: guard.head_version,
                checkpoint_version: guard.checkpoint_version,
                total_event_payload_bytes: 0,
                checkpoint_total_event_bytes: 0,
                checkpoint_age_ms: 0,
                deduplicated: false,
            })
        })
    }

    fn read_head_state<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeHeadState> {
        Box::pin(async move {
            ctx.check("read_head_state")?;
            if volume_id != self.volume_id {
                return Err(SharedMetadataError::NotFound { resource: "volume" });
            }
            let guard = self.state.lock().expect("state lock");
            Ok(VolumeHeadState {
                metadata_format_version: self.metadata_format_version,
                head_version: guard.head_version,
                checkpoint_version: guard.checkpoint_version,
                checkpoint_published: guard.checkpoint_generation > 0,
                format_info_present: true,
                event_log_prune_floor: guard.prune_floor,
                total_event_payload_bytes: 0,
                checkpoint_total_event_bytes: 0,
                checkpoint_age_ms: 0,
                policy: guard.policy.clone(),
            })
        })
    }

    fn read_event_page<'a>(
        &'a self,
        request: &'a ReplayPageRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ReplayPage> {
        Box::pin(async move {
            ctx.check("read_event_page")?;
            let guard = self.state.lock().expect("state lock");
            if request.after_version < guard.prune_floor {
                return Err(SharedMetadataError::RebootstrapRequired {
                    local_version: request.after_version,
                    retained_floor: guard.prune_floor,
                    checkpoint_version: guard.checkpoint_version,
                    target_version: request.target_version,
                });
            }
            let rows: Vec<ReplayedEventRow> = guard
                .events
                .iter()
                .filter(|row| {
                    row.batch_version > request.after_version
                        && row.batch_version <= request.target_version
                })
                .cloned()
                .collect();
            let first_batch_version = rows.first().map(|r| r.batch_version);
            let last_batch_version = rows.last().map(|r| r.batch_version);
            let batch_count = rows
                .iter()
                .map(|r| r.batch_version)
                .collect::<BTreeSet<_>>()
                .len();
            let response_bytes = rows.iter().map(|r| r.event_payload.len()).sum();
            Ok(ReplayPage {
                rows,
                first_batch_version,
                last_batch_version,
                batch_count,
                response_bytes,
                has_more: false,
                oversized: false,
                event_log_prune_floor: guard.prune_floor,
                checkpoint_version: guard.checkpoint_version,
            })
        })
    }
}

impl SharedCheckpointPort for InMemorySharedMetadataAdapter {
    fn claim_checkpoint_lease<'a>(
        &'a self,
        _volume_id: i64,
        owner: &'a str,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>> {
        Box::pin(async move {
            ctx.check("claim_checkpoint_lease")?;
            self.profile.require(
                SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                "claim_checkpoint_lease",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let now = Timestamp::now();
            if let Some(existing) = &guard.checkpoint_lease
                && existing.owner != owner
                && existing.expires_at > now
            {
                return Ok(None);
            }
            let next_token = guard
                .checkpoint_lease
                .as_ref()
                .map_or(1, |lease| lease.fencing_token + 1);
            let token = LeaseToken {
                owner: owner.to_owned(),
                fencing_token: next_token,
                expires_at: now + ttl,
            };
            guard.checkpoint_lease = Some(token.clone());
            Ok(Some(token))
        })
    }

    fn release_checkpoint_lease<'a>(
        &'a self,
        _volume_id: i64,
        lease: &'a LeaseToken,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        Box::pin(async move {
            ctx.check("release_checkpoint_lease")?;
            let mut guard = self.state.lock().expect("state lock");
            if let Some(existing) = &guard.checkpoint_lease
                && existing.owner == lease.owner
                && existing.fencing_token == lease.fencing_token
            {
                guard.checkpoint_lease = None;
            }
            Ok(())
        })
    }

    fn publish_checkpoint<'a>(
        &'a self,
        request: &'a CheckpointPublishRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, CheckpointPublishResponse> {
        Box::pin(async move {
            ctx.check("publish_checkpoint")?;
            self.profile.require(
                SharedBackendPrimitive::ServerSidePublicationFencing,
                "publish_checkpoint",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            self.check_publication_fence(&guard, &request.fence)?;
            if request.metadata_format_version != self.metadata_format_version {
                return Err(PublicationFenceReason::FormatMismatch {
                    expected: request.metadata_format_version,
                    found: self.metadata_format_version,
                }
                .into());
            }
            let active = guard.checkpoint_lease.as_ref().is_some_and(|lease| {
                lease.owner == request.lease.owner
                    && lease.fencing_token == request.lease.fencing_token
                    && lease.expires_at > Timestamp::now()
            });
            if !active {
                return Err(SharedMetadataError::LeaseLost {
                    lease_kind: "checkpoint",
                    detail: RedactedBackendMessage::new("checkpoint lease expired or superseded"),
                });
            }
            if request.checkpoint_version <= guard.checkpoint_version {
                return Err(SharedMetadataError::CasConflict {
                    resource: "checkpoint",
                    expected: request.checkpoint_version.max(0) as u64,
                    found: guard.checkpoint_version.max(0) as u64,
                });
            }
            guard.checkpoint_version = request.checkpoint_version;
            guard.checkpoint_encoding = Some(request.encoding);
            guard.checkpoint_generation += 1;
            guard.head_version = guard.head_version.max(request.head_version);
            Ok(CheckpointPublishResponse {
                checkpoint_version: guard.checkpoint_version,
                publication_generation: guard.checkpoint_generation,
                head_version: guard.head_version,
                total_event_payload_bytes: request.total_event_payload_bytes,
                checkpoint_total_event_bytes: request.total_event_payload_bytes,
                checkpoint_age_ms: 0,
                format_info_present: true,
            })
        })
    }

    fn prune_event_log<'a>(
        &'a self,
        request: &'a EventLogPruneRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<EventLogPruneResponse>> {
        Box::pin(async move {
            ctx.check("prune_event_log")?;
            self.profile.require(
                SharedBackendPrimitive::ServerSideMaintenanceFencing,
                "prune_event_log",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            guard.prune_calls += 1;
            if guard.force_stale_prune {
                return Err(MaintenanceFenceReason::PolicyEpochStale {
                    expected: request.fence.policy_epoch,
                    found: request.fence.policy_epoch.wrapping_add(1),
                }
                .into());
            }
            // Mirrors the PostgreSQL order: the cheap no-op check precedes the fence.
            if guard.prune_floor >= guard.checkpoint_version {
                return Ok(None);
            }
            let Some(policy) = &guard.policy else {
                return Err(SharedMetadataError::ProtocolRejected(
                    ProtocolRejection::Missing,
                ));
            };
            if request.fence.policy_epoch != policy.epoch {
                return Err(MaintenanceFenceReason::PolicyEpochStale {
                    expected: request.fence.policy_epoch,
                    found: policy.epoch,
                }
                .into());
            }
            if let Some(capability) = policy
                .requirements
                .maintain
                .difference(&request.fence.capabilities)
                .next()
            {
                return Err(MaintenanceFenceReason::CapabilityMissing {
                    capability: capability.clone(),
                }
                .into());
            }
            let checkpoint_version = guard.checkpoint_version;
            let safe_target_floor =
                checkpoint_version.min(guard.snapshot_source_floor.unwrap_or(checkpoint_version));
            if safe_target_floor < guard.prune_floor {
                return Err(SharedMetadataError::Integrity {
                    operation: "prune_event_log",
                    detail: RedactedBackendMessage::new(
                        "event-log prune floor would move backwards",
                    ),
                });
            }
            if guard.prune_floor >= safe_target_floor {
                return Ok(None);
            }

            let eligible = guard
                .events
                .iter()
                .map(|row| row.batch_version)
                .filter(|&version| version <= safe_target_floor)
                .collect::<BTreeSet<_>>();
            let more_remaining = eligible.len() > request.max_batches;
            let last_deleted_batch = eligible
                .iter()
                .take(request.max_batches)
                .next_back()
                .copied();
            let before = guard.events.len();
            if let Some(last_deleted) = last_deleted_batch {
                guard.events.retain(|row| row.batch_version > last_deleted);
            }
            guard.prune_floor = if more_remaining {
                guard
                    .prune_floor
                    .max(last_deleted_batch.unwrap_or(guard.prune_floor))
            } else {
                safe_target_floor
            };
            let pruned_rows = (before - guard.events.len()) as u64;
            guard.total_pruned_rows += pruned_rows;
            Ok(Some(EventLogPruneResponse {
                pruned_rows,
                total_pruned_rows: guard.total_pruned_rows,
                new_prune_floor: guard.prune_floor,
                safe_target_floor,
                more_remaining,
            }))
        })
    }
}

impl SharedSessionPort for InMemorySharedMetadataAdapter {
    fn register_session<'a>(
        &'a self,
        request: &'a SessionRegistrationRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease> {
        Box::pin(async move {
            ctx.check("register_session")?;
            self.profile.require(
                SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                "register_session",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let now = Timestamp::now();
            let expires_at = now + request.ttl;
            let session = ClientSession {
                session_id: request.session_id,
                build: request.build.clone(),
                capabilities: request.capabilities.clone(),
                policy_epoch: request.policy_epoch as i64,
                fencing_token: 1,
                heartbeat_at: now,
                lease_expires_at: expires_at,
                active: true,
            };
            guard
                .sessions
                .insert(request.session_id, (session, request.owner.clone()));
            Ok(SessionLease {
                session_id: request.session_id,
                owner: request.owner.clone(),
                fencing_token: 1,
                policy_epoch: request.policy_epoch,
                expires_at,
            })
        })
    }

    fn renew_session<'a>(
        &'a self,
        _volume_id: i64,
        lease: &'a SessionLease,
        policy_epoch: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, SessionLease> {
        Box::pin(async move {
            ctx.check("renew_session")?;
            let mut guard = self.state.lock().expect("state lock");
            let Some((session, owner)) = guard.sessions.get_mut(&lease.session_id) else {
                return Err(SharedMetadataError::LeaseLost {
                    lease_kind: "client_session",
                    detail: RedactedBackendMessage::new("session not found"),
                });
            };
            if owner != &lease.owner || session.fencing_token != lease.fencing_token {
                return Err(SharedMetadataError::LeaseLost {
                    lease_kind: "client_session",
                    detail: RedactedBackendMessage::new("session owner or fencing token mismatch"),
                });
            }
            let now = Timestamp::now();
            if session.lease_expires_at <= now {
                session.fencing_token += 1;
            }
            session.heartbeat_at = now;
            session.lease_expires_at = now + ttl;
            session.policy_epoch = session.policy_epoch.max(policy_epoch as i64);
            Ok(SessionLease {
                session_id: session.session_id,
                owner: owner.clone(),
                fencing_token: session.fencing_token,
                policy_epoch: session.policy_epoch as u64,
                expires_at: session.lease_expires_at,
            })
        })
    }

    fn close_session<'a>(
        &'a self,
        _volume_id: i64,
        session_id: Uuid,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, ()> {
        Box::pin(async move {
            ctx.check("close_session")?;
            let mut guard = self.state.lock().expect("state lock");
            if let Some((session, stored_owner)) = guard.sessions.get_mut(&session_id)
                && stored_owner == owner
            {
                session.fencing_token += 1;
                session.active = false;
                session.lease_expires_at = Timestamp::now();
                stored_owner.clear();
            }
            Ok(())
        })
    }

    fn list_sessions<'a>(
        &'a self,
        _volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<ClientSession>> {
        Box::pin(async move {
            ctx.check("list_sessions")?;
            let guard = self.state.lock().expect("state lock");
            Ok(guard.sessions.values().map(|(s, _)| s.clone()).collect())
        })
    }

    fn prune_expired_sessions<'a>(
        &'a self,
        _volume_id: i64,
        _retention: Duration,
        _max_sessions: usize,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        Box::pin(async move {
            ctx.check("prune_expired_sessions")?;
            Ok(0)
        })
    }
}

impl SharedFileLockPort for InMemorySharedMetadataAdapter {
    fn read_file_lock<'a>(
        &'a self,
        _volume_id: i64,
        ino: Ino,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<FileLockLease>> {
        Box::pin(async move {
            ctx.check("read_file_lock")?;
            let guard = self.state.lock().expect("state lock");
            let now_ms = Timestamp::now().as_millisecond() + guard.clock_offset_ms;
            Ok(coordination::file_locks::live_file_lock_lease(
                guard.file_locks.get(&ino).cloned(),
                now_ms,
            ))
        })
    }

    fn acquire_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        kind: HardLockKind,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseAcquireOutcome> {
        Box::pin(async move {
            ctx.check("acquire_file_lock")?;
            self.profile.require(
                SharedBackendPrimitive::CrossClientFileLocks,
                "acquire_file_lock",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let now_ms = Timestamp::now().as_millisecond() + guard.clock_offset_ms;
            let current = guard.file_locks.get(&ino).cloned();
            let prior_gen = current.as_ref().map_or(0, |lease| lease.generation);
            match coordination::file_locks::evaluate_file_lock_acquire(
                current.as_ref(),
                prior_gen,
                ino,
                owner,
                kind,
                now_ms,
                ttl,
            ) {
                coordination::file_locks::FileLockAcquireDecision::PersistAndNotify(next) => {
                    guard.file_locks.insert(ino, next.clone());
                    guard.notifications.push_back(ChangeNotification {
                        volume_id,
                        kind: ChangeNotificationKind::FileLockChanged { ino: Some(ino) },
                    });
                    Ok(FileLockLeaseAcquireOutcome::Acquired(next))
                }
                coordination::file_locks::FileLockAcquireDecision::Blocked(conflict) => {
                    Ok(FileLockLeaseAcquireOutcome::Blocked(conflict))
                }
            }
        })
    }

    fn renew_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        expected_generation: u64,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseRenewOutcome> {
        Box::pin(async move {
            ctx.check("renew_file_lock")?;
            let mut guard = self.state.lock().expect("state lock");
            let now_ms = Timestamp::now().as_millisecond() + guard.clock_offset_ms;
            let current = guard.file_locks.get(&ino).cloned();
            match coordination::file_locks::evaluate_file_lock_renew(
                current.as_ref(),
                owner,
                Some(expected_generation),
                now_ms,
                ttl,
            ) {
                coordination::file_locks::FileLockRenewDecision::PersistAndNotify(next) => {
                    guard.file_locks.insert(ino, next.clone());
                    guard.notifications.push_back(ChangeNotification {
                        volume_id,
                        kind: ChangeNotificationKind::FileLockChanged { ino: Some(ino) },
                    });
                    Ok(FileLockLeaseRenewOutcome::Renewed(next))
                }
                coordination::file_locks::FileLockRenewDecision::Lost(current) => {
                    Ok(FileLockLeaseRenewOutcome::Lost(current))
                }
            }
        })
    }

    fn release_file_lock<'a>(
        &'a self,
        volume_id: i64,
        ino: Ino,
        owner: &'a str,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FileLockLeaseReleaseOutcome> {
        Box::pin(async move {
            ctx.check("release_file_lock")?;
            let mut guard = self.state.lock().expect("state lock");
            let now_ms = Timestamp::now().as_millisecond() + guard.clock_offset_ms;
            let current = guard.file_locks.get(&ino).cloned();
            match coordination::file_locks::evaluate_file_lock_release(
                current.as_ref(),
                owner,
                now_ms,
            ) {
                coordination::file_locks::FileLockReleaseDecision::UpdateAndNotify(next) => {
                    guard.file_locks.insert(ino, next.clone());
                    guard.notifications.push_back(ChangeNotification {
                        volume_id,
                        kind: ChangeNotificationKind::FileLockChanged { ino: Some(ino) },
                    });
                    Ok(FileLockLeaseReleaseOutcome::Released(Some(next)))
                }
                coordination::file_locks::FileLockReleaseDecision::DeleteAndNotify { .. } => {
                    guard.file_locks.remove(&ino);
                    guard.notifications.push_back(ChangeNotification {
                        volume_id,
                        kind: ChangeNotificationKind::FileLockChanged { ino: Some(ino) },
                    });
                    Ok(FileLockLeaseReleaseOutcome::Released(None))
                }
                coordination::file_locks::FileLockReleaseDecision::NotHeld(current) => {
                    Ok(FileLockLeaseReleaseOutcome::NotHeld(current))
                }
            }
        })
    }
}

impl SharedJanitorLockPort for InMemorySharedMetadataAdapter {
    fn try_acquire_janitor_lock<'a>(
        &'a self,
        _volume_id: i64,
        owner: &'a str,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>> {
        Box::pin(async move {
            ctx.check("try_acquire_janitor_lock")?;
            self.profile.require(
                SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                "try_acquire_janitor_lock",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let now = Timestamp::now() + jiff::SignedDuration::from_millis(guard.clock_offset_ms);
            let Some(expires_at) = coordination::leases::compute_lease_expiry(now, ttl) else {
                return Err(SharedMetadataError::Storage {
                    operation: "try_acquire_janitor_lock",
                    detail: RedactedBackendMessage::new("invalid janitor lock TTL"),
                });
            };
            match coordination::leases::evaluate_exclusive_lease_acquire(
                guard.janitor_lock.as_ref(),
                owner,
                now,
                expires_at,
            ) {
                coordination::leases::ExclusiveLeaseAcquireDecision::Acquired(token) => {
                    guard.janitor_lock = Some(token.clone());
                    Ok(Some(token))
                }
                coordination::leases::ExclusiveLeaseAcquireDecision::HeldByOther { .. } => Ok(None),
            }
        })
    }

    fn renew_janitor_lock<'a>(
        &'a self,
        _volume_id: i64,
        lease: &'a LeaseToken,
        ttl: Duration,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Option<LeaseToken>> {
        Box::pin(async move {
            ctx.check("renew_janitor_lock")?;
            self.profile.require(
                SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                "renew_janitor_lock",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let now = Timestamp::now() + jiff::SignedDuration::from_millis(guard.clock_offset_ms);
            let Some(expires_at) = coordination::leases::compute_lease_expiry(now, ttl) else {
                return Ok(None);
            };
            let renewed = coordination::leases::evaluate_exclusive_lease_renew(
                guard.janitor_lock.as_ref(),
                lease,
                now,
                expires_at,
            );
            if let Some(ref token) = renewed {
                guard.janitor_lock = Some(token.clone());
            }
            Ok(renewed)
        })
    }

    fn release_janitor_lock<'a>(
        &'a self,
        _volume_id: i64,
        lease: &'a LeaseToken,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, bool> {
        Box::pin(async move {
            ctx.check("release_janitor_lock")?;
            self.profile.require(
                SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                "release_janitor_lock",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let now = Timestamp::now() + jiff::SignedDuration::from_millis(guard.clock_offset_ms);
            let tombstone = coordination::leases::evaluate_exclusive_lease_release(
                guard.janitor_lock.as_ref(),
                lease,
                now,
            );
            let released = tombstone.is_some();
            if tombstone.is_some() {
                guard.janitor_lock = tombstone;
            }
            Ok(released)
        })
    }
}

impl SharedChangeNotificationPort for InMemorySharedMetadataAdapter {
    fn subscribe<'a>(
        &'a self,
        _volume_id: i64,
        scope: ChangeNotificationScope,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Box<dyn SharedChangeSubscription>> {
        Box::pin(async move {
            ctx.check("subscribe")?;
            self.profile
                .require(SharedBackendPrimitive::ChangeNotification, "subscribe")?;
            let mut guard = self.state.lock().expect("state lock");
            // Drain only this scope's hints so metadata and file-lock subscribers never
            // consume each other's notifications.
            let (queue, rest) = std::mem::take(&mut guard.notifications)
                .into_iter()
                .partition(|notification| {
                    matches!(
                        (scope, &notification.kind),
                        (
                            ChangeNotificationScope::FileLocks,
                            ChangeNotificationKind::FileLockChanged { .. }
                        ) | (
                            ChangeNotificationScope::Metadata,
                            ChangeNotificationKind::MetadataChanged { .. }
                        )
                    )
                });
            guard.notifications = rest;
            Ok(Box::new(InMemorySubscription { queue }) as Box<dyn SharedChangeSubscription>)
        })
    }
}

impl SharedAllocatorPort for InMemorySharedMetadataAdapter {
    fn reserve_client_slot<'a>(
        &'a self,
        _volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        Box::pin(async move {
            ctx.check("reserve_client_slot")?;
            self.profile.require(
                SharedBackendPrimitive::MonotonicCountersAndWatermarks,
                "reserve_client_slot",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let slot = guard.next_client_slot;
            guard.next_client_slot += 1;
            Ok(slot)
        })
    }

    fn reserve_allocator_namespaces<'a>(
        &'a self,
        _volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, AllocatorNamespacePair> {
        Box::pin(async move {
            ctx.check("reserve_allocator_namespaces")?;
            self.profile.require(
                SharedBackendPrimitive::MonotonicCountersAndWatermarks,
                "reserve_allocator_namespaces",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let inode_namespace = guard.next_namespace;
            let payload_namespace = guard.next_namespace + 1;
            guard.next_namespace += 2;
            Ok(AllocatorNamespacePair {
                inode_namespace,
                payload_namespace,
            })
        })
    }

    fn advance_payload_upload_watermark<'a>(
        &'a self,
        _volume_id: i64,
        watermark: PayloadUploadWatermark,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, u64> {
        Box::pin(async move {
            ctx.check("advance_payload_upload_watermark")?;
            self.profile.require(
                SharedBackendPrimitive::MonotonicCountersAndWatermarks,
                "advance_payload_upload_watermark",
            )?;
            let mut guard = self.state.lock().expect("state lock");
            let entry = guard.watermarks.entry(watermark.namespace).or_insert(0);
            *entry = (*entry).max(watermark.acked_through);
            Ok(*entry)
        })
    }
}

impl SharedVolumeSettingsPort for InMemorySharedMetadataAdapter {
    fn read_volume_settings<'a>(
        &'a self,
        _volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettings> {
        Box::pin(async move {
            ctx.check("read_volume_settings")?;
            let guard = self.state.lock().expect("state lock");
            Ok(guard.settings)
        })
    }

    fn compare_and_set_volume_settings<'a>(
        &'a self,
        request: &'a VolumeSettingsCasRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, VolumeSettingsCasOutcome> {
        Box::pin(async move {
            ctx.check("compare_and_set_volume_settings")?;
            let mut guard = self.state.lock().expect("state lock");
            if guard.settings.revision != request.expected_revision {
                return Ok(VolumeSettingsCasOutcome::RevisionConflict {
                    current: guard.settings,
                });
            }
            guard.settings = request.next_settings;
            guard.head_version += 1;
            let batch_version = guard.head_version;
            Ok(VolumeSettingsCasOutcome::Applied {
                settings: guard.settings,
                batch_version,
            })
        })
    }

    fn update_shared_s3_settings<'a>(
        &'a self,
        request: &'a SharedS3SettingsUpdateRequest,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, FormatInfo> {
        Box::pin(async move {
            ctx.check("update_shared_s3_settings")?;
            let mut guard = self.state.lock().expect("state lock");
            let format = guard
                .format_info
                .as_mut()
                .ok_or(SharedMetadataError::NotFound {
                    resource: "format_info",
                })?;
            if format.uuid != request.expected_uuid {
                return Err(SharedMetadataError::Integrity {
                    operation: "update_shared_s3_settings",
                    detail: RedactedBackendMessage::new("volume uuid mismatch"),
                });
            }
            if let Some(endpoint) = &request.patch.endpoint {
                format.endpoint.clone_from(endpoint);
            }
            if let Some(bucket) = &request.patch.bucket {
                format.bucket.clone_from(bucket);
            }
            if let Some(access_key) = &request.patch.access_key {
                format.access_key.clone_from(access_key);
            }
            if let Some(secret_key) = &request.patch.secret_key {
                format.secret_key.clone_from(secret_key);
            }
            if let Some(region) = &request.patch.region {
                format.region.clone_from(region);
            }
            Ok(format.clone())
        })
    }
}

fn test_ctx() -> RemoteCallContext {
    RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new())
}

#[test]
fn redacted_backend_message_strips_dsns_and_secrets() {
    for sensitive in [
        "postgres://user:supersecret@db.example.com:5432/studiofs?sslmode=require",
        "redis://:my_password@127.0.0.1:6379/0",
        "auth token=abc123 failed",
        "password mismatch for admin",
        "AUTH abc123 rejected",
        "Authorization: Bearer abc123",
        "rejected access_key: abc123",
        "invalid api key: abcdef",
        "rejected ABCDEFGHIJKLMNOPQRSTUV",
        "request failed for AKIAIOSFODNN7EXAMPLE1",
    ] {
        let msg = RedactedBackendMessage::new(sensitive);
        let rendered = format!("{msg:?} {msg}");
        assert!(!rendered.contains("supersecret"));
        assert!(!rendered.contains("my_password"));
        assert!(!rendered.contains("abc123"));
        assert!(!rendered.contains("postgres://"));
        assert!(!rendered.contains("redis://"));
        assert_eq!(msg.as_str(), "shared metadata operation failed");
    }

    let safe = RedactedBackendMessage::new("connection reset by peer");
    assert_eq!(safe.as_str(), "connection reset by peer");
}

#[test]
fn s3_settings_patch_debug_redacts_credentials() {
    let patch = SharedS3SettingsPatch {
        endpoint: Some("https://s3.example.com".to_owned()),
        bucket: Some("media".to_owned()),
        access_key: Some("AKIA_REAL_KEY".to_owned()),
        secret_key: Some("SUPER_SECRET_VALUE".to_owned()),
        region: Some("us-east-1".to_owned()),
        trash_days: Some(14),
    };
    let rendered = format!("{patch:?}");
    assert!(!rendered.contains("AKIA_REAL_KEY"));
    assert!(!rendered.contains("SUPER_SECRET_VALUE"));
    assert!(rendered.contains("<redacted>"));
    assert!(rendered.contains("https://s3.example.com"));

    let with_userinfo = SharedS3SettingsPatch {
        endpoint: Some("https://user:hunter2@s3.example.com/?X-Amz-Signature=abc".to_owned()),
        ..patch
    };
    let rendered = format!("{with_userinfo:?}");
    assert!(!rendered.contains("hunter2"));
    assert!(!rendered.contains("X-Amz-Signature"));
}

#[test]
fn error_retryability_and_meta_error_mapping() {
    let transient = SharedMetadataError::Unavailable {
        operation: "publish",
        detail: RedactedBackendMessage::new("pool exhausted"),
    };
    assert!(transient.is_retryable());
    assert!(matches!(
        MetaError::from(transient),
        MetaError::RemoteUnavailable(_)
    ));

    let fenced_write_req =
        SharedMetadataError::PublicationFenced(PublicationFenceReason::WriteRequirementNewer {
            found: 2,
            supported: 1,
        });
    assert!(!fenced_write_req.is_retryable());
    assert!(matches!(
        MetaError::from(fenced_write_req),
        MetaError::UpgradeRequired {
            reason: UpgradeRequiredReason::WriteRequirementNewer {
                found: 2,
                supported: 1
            }
        }
    ));

    let stale_epoch =
        SharedMetadataError::PublicationFenced(PublicationFenceReason::PolicyEpochStale {
            expected: 1,
            found: 2,
        });
    assert!(stale_epoch.is_retryable());
    assert!(matches!(
        MetaError::from(stale_epoch),
        MetaError::VolumeProtocolRejected(ProtocolRejection::EpochConflict {
            expected: 1,
            found: 2
        })
    ));

    let maint_missing =
        SharedMetadataError::MaintenanceFenced(MaintenanceFenceReason::CapabilityMissing {
            capability: "maintenance.payload_gc.v3".to_owned(),
        });
    assert!(!maint_missing.is_retryable());
    assert!(matches!(
        MetaError::from(maint_missing),
        MetaError::VolumeProtocolRejected(ProtocolRejection::MaintenanceForbidden { .. })
    ));

    let rebootstrap = SharedMetadataError::RebootstrapRequired {
        local_version: 3,
        retained_floor: 10,
        checkpoint_version: 12,
        target_version: 20,
    };
    assert!(!rebootstrap.is_retryable());
    assert!(matches!(
        MetaError::from(rebootstrap),
        MetaError::RebootstrapRequired {
            local_version: 3,
            retained_floor: 10,
            checkpoint_version: 12,
            target_version: 20
        }
    ));

    let shutdown = SharedMetadataError::Cancelled {
        operation: "read_event_page",
        cause: CancellationCause::WorkerShutdown,
    };
    assert!(!shutdown.is_retryable());
    assert!(matches!(
        MetaError::from(shutdown),
        MetaError::WorkerShutdownCancelled
    ));
    // Caller cancellation (CLI Ctrl-C) must not look like engine close.
    let caller = SharedMetadataError::Cancelled {
        operation: "read_event_page",
        cause: CancellationCause::Caller,
    };
    assert!(matches!(
        MetaError::from(caller),
        MetaError::OperationCancelled {
            operation: "read_event_page"
        }
    ));

    // A stale cutover epoch keeps the PostgreSQL protocol-rejection category.
    assert!(matches!(
        MetaError::from(SharedMetadataError::PolicyEpochConflict {
            expected: 3,
            found: 4
        }),
        MetaError::VolumeProtocolRejected(ProtocolRejection::EpochConflict {
            expected: 3,
            found: 4
        })
    ));

    let unrepresentable =
        SharedMetadataError::PublicationFenced(PublicationFenceReason::EventNotRepresentable {
            kind: "set_xattr",
            capability: "event.codec.v2",
        });
    assert!(matches!(
        MetaError::from(unrepresentable),
        MetaError::VolumeProtocolRejected(ProtocolRejection::EventNotRepresentable {
            kind: "set_xattr",
            capability: "event.codec.v2",
        })
    ));
}

#[test]
fn backend_profile_fails_closed_on_missing_primitive() {
    let minimal =
        SharedBackendProfile::new("minimal", [SharedBackendPrimitive::ChangeNotification]);
    assert!(
        minimal
            .require(SharedBackendPrimitive::ChangeNotification, "subscribe")
            .is_ok()
    );
    let err = minimal
        .require(
            SharedBackendPrimitive::ServerSidePublicationFencing,
            "publish_event_batch",
        )
        .expect_err("missing primitive must fail closed");
    assert_eq!(
        err,
        SharedMetadataError::UnsupportedCapability {
            primitive: SharedBackendPrimitive::ServerSidePublicationFencing,
            operation: "publish_event_batch",
        }
    );
}

#[tokio::test]
async fn cutover_dry_run_and_epoch_cas_preserve_the_policy_on_refusal() {
    let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
    let ctx = test_ctx();
    let local = CutoverLocalState::default();
    let feature = "metadata.future.v1";
    let mut actor = ClientCapabilities::current();
    actor.read.insert(feature);
    let mut request = CutoverRequest {
        feature: feature.to_owned(),
        phase: CutoverPhase::Expand,
        roles: BTreeSet::new(),
        write_requirement: None,
        offline_client_policy: OfflineClientPolicy::BlockUnknownWork,
    };
    let preview = adapter
        .inspect_cutover_dry_run(1, &request, &actor, &local, &ctx)
        .await
        .expect("preview");
    assert!(preview.is_ready());
    assert_eq!(
        adapter.read_volume_protocol(1, &ctx).await.unwrap(),
        Some(preview.current)
    );
    let applied = adapter
        .execute_feature_cutover(
            1,
            preview.current_epoch,
            &request,
            &actor,
            "operator",
            &local,
            &ctx,
        )
        .await
        .expect("expand");
    assert_eq!(applied.next_epoch, preview.current_epoch + 1);
    let no_change = adapter
        .execute_feature_cutover(
            1,
            applied.next_epoch,
            &request,
            &actor,
            "operator",
            &local,
            &ctx,
        )
        .await
        .expect("no-op expand");
    assert_eq!(no_change.next_epoch, applied.next_epoch);

    request.phase = CutoverPhase::Migrate;
    assert!(matches!(
        adapter.execute_feature_cutover(1, preview.current_epoch, &request, &actor, "operator", &local, &ctx).await,
        Err(SharedMetadataError::PolicyEpochConflict { expected, found })
            if expected == preview.current_epoch && found == applied.next_epoch
    ));

    for (phase, roles, state) in [
        (
            CutoverPhase::Migrate,
            BTreeSet::new(),
            FeatureState::Compatible,
        ),
        (
            CutoverPhase::Activate,
            BTreeSet::from([CapabilityRole::Read]),
            FeatureState::Required,
        ),
        (
            CutoverPhase::Deactivate,
            BTreeSet::new(),
            FeatureState::Compatible,
        ),
        (
            CutoverPhase::Deactivate,
            BTreeSet::new(),
            FeatureState::Available,
        ),
        (
            CutoverPhase::Contract,
            BTreeSet::new(),
            FeatureState::Retired,
        ),
    ] {
        request.phase = phase;
        request.roles = roles;
        let current = adapter
            .read_volume_protocol(1, &ctx)
            .await
            .unwrap()
            .unwrap();
        if phase == CutoverPhase::Activate {
            let dirty = CutoverLocalState {
                unpublished_events: 1,
                ..local
            };
            assert!(matches!(
                adapter
                    .execute_feature_cutover(
                        1,
                        current.epoch,
                        &request,
                        &actor,
                        "operator",
                        &dirty,
                        &ctx
                    )
                    .await,
                Err(SharedMetadataError::CutoverRefused { .. })
            ));
            assert_eq!(
                adapter
                    .read_volume_protocol(1, &ctx)
                    .await
                    .unwrap()
                    .as_ref(),
                Some(&current)
            );
        }
        adapter
            .execute_feature_cutover(1, current.epoch, &request, &actor, "operator", &local, &ctx)
            .await
            .expect("apply cutover");
        let saved = adapter
            .read_volume_protocol(1, &ctx)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(saved.epoch, current.epoch + 1);
        assert_eq!(saved.requirements.features[feature], state);
    }
}

#[tokio::test]
async fn in_memory_stub_exercises_all_shared_metadata_ports() {
    let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
    let ctx = test_ctx();

    assert_eq!(adapter.backend_profile().backend_name(), "postgres");

    // Allocators are monotonic and never reused.
    let slot0 = adapter.reserve_client_slot(1, &ctx).await.expect("slot 0");
    let slot1 = adapter.reserve_client_slot(1, &ctx).await.expect("slot 1");
    assert_eq!((slot0, slot1), (0, 1));
    let ns = adapter
        .reserve_allocator_namespaces(1, &ctx)
        .await
        .expect("namespaces");
    assert_ne!(ns.inode_namespace, ns.payload_namespace);
    let wm1 = adapter
        .advance_payload_upload_watermark(
            1,
            PayloadUploadWatermark {
                namespace: ns.payload_namespace,
                acked_through: 50,
            },
            &ctx,
        )
        .await
        .expect("watermark 50");
    let wm2 = adapter
        .advance_payload_upload_watermark(
            1,
            PayloadUploadWatermark {
                namespace: ns.payload_namespace,
                acked_through: 10,
            },
            &ctx,
        )
        .await
        .expect("watermark non-regression");
    assert_eq!((wm1, wm2), (50, 50));

    // Session registration, renewal, and listing.
    let session = adapter
        .register_session(
            &SessionRegistrationRequest {
                volume_id: 1,
                session_id: Uuid::new_v4(),
                owner: "client-slot:0".to_owned(),
                build: "0.2.7".to_owned(),
                capabilities: SessionCapabilities {
                    volume_format_min: 7,
                    volume_format_max: 7,
                    write_requirement_max: 1,
                    read: vec![],
                    write: vec![],
                    maintain: vec![],
                },
                policy_epoch: 1,
                ttl: Duration::from_secs(60),
            },
            &ctx,
        )
        .await
        .expect("register session");
    let renewed = adapter
        .renew_session(1, &session, 1, Duration::from_secs(60), &ctx)
        .await
        .expect("renew session");
    assert_eq!(renewed.fencing_token, session.fencing_token);
    assert_eq!(adapter.list_sessions(1, &ctx).await.expect("list").len(), 1);

    // Atomic event-batch publication with idempotent receipt deduplication.
    let digest = [7_u8; 32];
    let event = MetaEvent::SetVolumeSettings {
        settings: VolumeSettings::default(),
    };
    let payload = encode_event(&event).expect("encode event");
    let req = PublishEventBatchRequest {
        volume_id: 1,
        client_id: "client-slot:0".to_owned(),
        client_timestamp_ms: 1_000,
        fence: PublicationFence {
            expected_format_version: crate::version::SHARED_VOLUME_FORMAT.current,
            write_requirement: 1,
            policy_epoch: 1,
            session_id: renewed.session_id,
            session_owner: renewed.owner.clone(),
            session_fencing_token: renewed.fencing_token,
        },
        batches: vec![EncodedEventBatch {
            payload_bytes: payload.len() as i64,
            events: vec![EncodedEvent { event, payload }],
        }],
        retained_publication_digest: Some(digest),
        attachment_cut: None,
        payload_watermark: None,
    };
    let pub1 = adapter.publish_event_batch(&req, &ctx).await.expect("pub1");
    assert!(!pub1.deduplicated);
    assert_eq!(pub1.last_batch_version, 1);
    let pub2 = adapter.publish_event_batch(&req, &ctx).await.expect("pub2");
    assert!(pub2.deduplicated);
    assert_eq!(pub2.last_batch_version, 1);

    // Change notification delivers the post-commit hint.
    let mut sub = adapter
        .subscribe(1, ChangeNotificationScope::Metadata, &ctx)
        .await
        .expect("subscribe");
    let note = sub.next_notification(&ctx).await.expect("notification");
    assert_eq!(
        note.kind,
        ChangeNotificationKind::MetadataChanged {
            observed_version: Some(1)
        }
    );

    let second_batch = PublishEventBatchRequest {
        retained_publication_digest: None,
        ..req.clone()
    };
    assert_eq!(
        adapter
            .publish_event_batch(&second_batch, &ctx)
            .await
            .unwrap()
            .last_batch_version,
        2
    );

    // Checkpoint lease + publish + maintenance-fenced prune -> RebootstrapRequired on old cursor.
    let lease = adapter
        .claim_checkpoint_lease(1, "client-slot:0", Duration::from_secs(30), &ctx)
        .await
        .expect("claim")
        .expect("lease acquired");
    let mut checkpoint = CheckpointPublishRequest {
        volume_id: 1,
        metadata_format_version: crate::version::SHARED_VOLUME_FORMAT.current,
        head_version: 2,
        checkpoint_version: 2,
        total_event_payload_bytes: 0,
        checkpoint_bytes: std::sync::Arc::new(vec![]),
        checkpoint_sha256: [0; 32],
        format_info_bytes: vec![],
        encoding: CheckpointEncoding {
            format: 4,
            schema: 1,
        },
        fence: req.fence.clone(),
        lease: lease.clone(),
    };
    checkpoint.fence.session_fencing_token += 1;
    assert!(matches!(
        adapter.publish_checkpoint(&checkpoint, &ctx).await,
        Err(SharedMetadataError::PublicationFenced(
            PublicationFenceReason::SessionFenceLost
        ))
    ));
    checkpoint.fence = req.fence.clone();
    let chk = adapter
        .publish_checkpoint(&checkpoint, &ctx)
        .await
        .expect("publish checkpoint");
    assert_eq!(chk.checkpoint_version, 2);
    assert_eq!(chk.publication_generation, 1);
    adapter
        .release_checkpoint_lease(1, &lease, &ctx)
        .await
        .expect("release lease");

    let prune = EventLogPruneRequest {
        volume_id: 1,
        max_batches: 1,
        fence: MaintenanceFence {
            policy_epoch: 1,
            capabilities: ClientCapabilities::current()
                .maintain
                .into_iter()
                .map(str::to_owned)
                .collect(),
            deletion_format: 7,
            deletion_volume_format: 7,
        },
    };
    let first = adapter
        .prune_event_log(&prune, &ctx)
        .await
        .expect("prune first batch")
        .expect("eligible batches");
    assert_eq!(first.safe_target_floor, 2);
    assert_eq!(first.new_prune_floor, 1);
    assert!(first.more_remaining);
    let page = adapter
        .read_event_page(
            &ReplayPageRequest {
                volume_id: 1,
                after_version: first.new_prune_floor,
                target_version: 2,
                max_batches: 1,
                max_response_bytes: 1024,
            },
            &ctx,
        )
        .await
        .expect("remaining batch is replayable");
    assert_eq!(page.last_batch_version, Some(2));

    let last = adapter
        .prune_event_log(&prune, &ctx)
        .await
        .expect("prune last batch")
        .expect("eligible batch");
    assert_eq!(last.new_prune_floor, 2);
    assert!(!last.more_remaining);

    let err = adapter
        .read_event_page(
            &ReplayPageRequest {
                volume_id: 1,
                after_version: 0,
                target_version: 2,
                max_batches: 16,
                max_response_bytes: 1024 * 1024,
            },
            &ctx,
        )
        .await
        .expect_err("cursor below prune floor must require rebootstrap");
    assert!(matches!(
        err,
        SharedMetadataError::RebootstrapRequired {
            local_version: 0,
            retained_floor: 2,
            ..
        }
    ));

    // VolumeSettings CAS.
    let current = adapter
        .read_volume_settings(1, &ctx)
        .await
        .expect("read settings");
    let mut next = current;
    next.revision += 1;
    let applied = adapter
        .compare_and_set_volume_settings(
            &VolumeSettingsCasRequest {
                volume_id: 1,
                expected_revision: current.revision,
                next_settings: next,
                client_id: "client-slot:0".to_owned(),
                client_timestamp_ms: 2_000,
                fence: req.fence.clone(),
            },
            &ctx,
        )
        .await
        .expect("cas");
    assert!(matches!(applied, VolumeSettingsCasOutcome::Applied { .. }));

    // File lock acquire/renew/release.
    let lock = adapter
        .acquire_file_lock(
            1,
            42,
            "client-slot:0",
            HardLockKind::Exclusive,
            Duration::from_secs(30),
            &ctx,
        )
        .await
        .expect("acquire lock");
    assert!(matches!(lock, FileLockLeaseAcquireOutcome::Acquired(_)));
    let released = adapter
        .release_file_lock(1, 42, "client-slot:0", &ctx)
        .await
        .expect("release lock");
    assert!(matches!(released, FileLockLeaseReleaseOutcome::Released(_)));

    // Keep unused import check satisfied while verifying BTreeMap diagnostics interop.
    let _empty_map: BTreeMap<String, u16> = BTreeMap::new();
}

/// Scans Rust source for trait methods that carry a default body.
///
/// Returns `(traits, methods)` seen, or the first default body found. The
/// scanner works on tokens across lines, so `async fn`, `unsafe fn`,
/// non-`pub` traits and single-line trait blocks are all covered.
fn scan_trait_default_bodies(source: &str) -> Result<(usize, usize), String> {
    let code: String = source
        .lines()
        .map(|line| line.split("//").next().unwrap_or(""))
        .collect::<Vec<_>>()
        .join("\n");
    let mut depth = 0usize;
    // Depth of the `{` that opened the trait body currently being scanned.
    let mut trait_body_depth: Option<usize> = None;
    let mut pending_trait = false;
    let mut in_fn_sig = false;
    let mut traits = 0usize;
    let mut methods = 0usize;
    let mut word = String::new();

    for ch in code.chars() {
        if ch.is_alphanumeric() || ch == '_' {
            word.push(ch);
            continue;
        }
        if !word.is_empty() {
            match (word.as_str(), trait_body_depth) {
                ("trait", None) => pending_trait = true,
                ("fn", Some(body)) if depth == body => {
                    in_fn_sig = true;
                    methods += 1;
                }
                _ => {}
            }
            word.clear();
        }
        match ch {
            '{' => {
                if in_fn_sig {
                    return Err(format!(
                        "trait method has a default body (method #{methods})"
                    ));
                }
                depth += 1;
                if pending_trait {
                    pending_trait = false;
                    trait_body_depth = Some(depth);
                    traits += 1;
                }
            }
            '}' => {
                if trait_body_depth == Some(depth) {
                    trait_body_depth = None;
                    in_fn_sig = false;
                }
                depth = depth.saturating_sub(1);
            }
            ';' => {
                in_fn_sig = false;
                // `trait Alias = ...;` or a declaration without a body.
                pending_trait = false;
            }
            _ => {}
        }
    }
    if trait_body_depth.is_some() {
        return Err("unclosed trait block".to_owned());
    }
    Ok((traits, methods))
}

#[test]
fn port_traits_define_no_default_method_bodies() {
    let (traits, methods) =
        scan_trait_default_bodies(include_str!("ports.rs")).unwrap_or_else(|error| {
            panic!("ports.rs: {error}");
        });
    assert!(
        traits >= 9,
        "expected every port trait to be scanned, saw {traits}"
    );
    assert!(
        methods >= 30,
        "expected every port method to be scanned, saw {methods}"
    );
}

#[test]
fn default_body_scanner_rejects_every_default_body_form() {
    let rejected = [
        "pub trait T: Send {\n    fn f(&self) -> u8 {\n        0\n    }\n}",
        "pub trait T { fn f(&self) {} }",
        "pub(crate) trait T {\n    async fn f(&self) {}\n}",
        "trait T {\n    unsafe fn f(&self)\n    {\n    }\n}",
        "pub trait T {\n    fn ok(&self);\n    fn f<'a>(\n        &'a self,\n    ) -> Box<dyn Fn() + 'a> {\n        todo!()\n    }\n}",
    ];
    for source in rejected {
        assert!(
            scan_trait_default_bodies(source).is_err(),
            "scanner accepted a default body:\n{source}"
        );
    }
    let accepted = "pub trait T: Send {\n    fn f(&self) -> u8;\n    async fn g(&self);\n}\nimpl T for () {\n    fn f(&self) -> u8 { 0 }\n    async fn g(&self) {}\n}";
    assert_eq!(scan_trait_default_bodies(accepted), Ok((1, 2)));
}

impl SharedRetainedAuthorityPort for InMemorySharedMetadataAdapter {
    fn list_retained_authority<'a>(
        &'a self,
        volume_id: i64,
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<crate::trash::RetainedEntry>> {
        Box::pin(async move {
            ctx.check("list_retained_authority")?;
            if volume_id != self.volume_id {
                return Err(SharedMetadataError::NotFound { resource: "volume" });
            }
            let guard = self.state.lock().expect("state lock");
            Ok(guard.retained_authority.values().cloned().collect())
        })
    }

    fn read_retained_authority_receipts<'a>(
        &'a self,
        volume_id: i64,
        receipts: &'a [Ino],
        ctx: &'a RemoteCallContext,
    ) -> SharedMetadataFuture<'a, Vec<crate::trash::RetainedEntry>> {
        Box::pin(async move {
            ctx.check("read_retained_authority_receipts")?;
            if volume_id != self.volume_id {
                return Err(SharedMetadataError::NotFound { resource: "volume" });
            }
            let guard = self.state.lock().expect("state lock");
            Ok(receipts
                .iter()
                .filter_map(|receipt| guard.retained_authority.get(receipt).cloned())
                .collect())
        })
    }
}

#[test]
fn validate_volume_protocol_undecodable_policy_registers_at_epoch_zero() {
    use crate::shared_metadata::replication::sessions::{
        ClientSessionManager, PolicyValidation, RefreshMode, SessionRole,
        validate_volume_protocol_via_port,
    };
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
        SharedBackendProfile::postgres_baseline(),
    ));
    adapter.state.lock().expect("state lock").fail_read_protocol =
        Some(SharedMetadataError::UpgradeRequired {
            reason: UpgradeRequiredReason::VolumeProtocolUnknown {
                detail: "unknown field `future_flag`".to_owned(),
            },
        });

    let ctx = RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new());
    let validation = rt
        .block_on(validate_volume_protocol_via_port(
            adapter.as_ref(),
            adapter.volume_id,
            SessionRole::Mount,
            crate::schema::MetadataBackend::Postgres,
            &ctx,
        ))
        .expect("undecodable policy must not fail validation call");
    assert!(matches!(
        validation,
        PolicyValidation::Incompatible(MetaError::UpgradeRequired {
            reason: UpgradeRequiredReason::VolumeProtocolUnknown { .. }
        })
    ));

    // Background heartbeat still registers the session at epoch 0 so it does not expire.
    let manager = ClientSessionManager::new(crate::schema::MetadataBackend::Postgres);
    let shutdown = AtomicBool::new(false);
    let lease = manager
        .refresh_session(
            Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
            Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
            adapter.volume_id,
            Duration::from_secs(5),
            &shutdown,
            RefreshMode::Background,
            |fut| rt.block_on(fut),
        )
        .expect("background heartbeat must succeed at epoch 0 on undecodable policy");
    assert_eq!(lease.validated_epoch(), 0);
    assert_eq!(adapter.state.lock().expect("state lock").sessions.len(), 1);

    // Publication refresh refuses with the typed UpgradeRequired error.
    let pub_err = manager
        .refresh_session(
            Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
            Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
            adapter.volume_id,
            Duration::from_secs(5),
            &shutdown,
            RefreshMode::Publication,
            |fut| rt.block_on(fut),
        )
        .err()
        .expect("publication must be refused on undecodable policy");
    assert!(matches!(
        pub_err,
        MetaError::UpgradeRequired {
            reason: UpgradeRequiredReason::VolumeProtocolUnknown { .. }
        }
    ));
}

#[tokio::test]
async fn validate_volume_protocol_missing_policy_fences_sessions() {
    use crate::shared_metadata::replication::sessions::{
        PolicyValidation, SessionRole, validate_volume_protocol_via_port,
    };
    let mut adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
    adapter.state.lock().unwrap().format_info =
        Some(crate::baseline_fixtures::fixture_format_info());
    adapter.state.lock().unwrap().policy = None;
    for role in [SessionRole::Mount, SessionRole::Maintenance] {
        let ctx = RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new());
        let result = validate_volume_protocol_via_port(
            &adapter,
            adapter.volume_id,
            role,
            crate::schema::MetadataBackend::Postgres,
            &ctx,
        )
        .await
        .unwrap();
        assert!(matches!(
            result,
            PolicyValidation::Incompatible(MetaError::VolumeProtocolRejected(
                crate::volume_protocol::ProtocolRejection::Missing
            ))
        ));
    }
    for format in [5, 6] {
        adapter.metadata_format_version = format;
        let ctx = RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new());
        let result = validate_volume_protocol_via_port(
            &adapter,
            adapter.volume_id,
            SessionRole::Maintenance,
            crate::schema::MetadataBackend::Postgres,
            &ctx,
        )
        .await
        .unwrap();
        assert!(matches!(result, PolicyValidation::Compatible(0, _)));
    }
}

#[test]
fn validate_volume_protocol_propagates_transient_remote_errors() {
    use crate::shared_metadata::replication::sessions::{
        SessionRole, validate_volume_protocol_via_port,
    };

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
    let ctx = RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new());
    let validate = |error| {
        adapter.state.lock().unwrap().fail_read_protocol = Some(error);
        rt.block_on(validate_volume_protocol_via_port(
            &adapter,
            adapter.volume_id,
            SessionRole::Mount,
            crate::schema::MetadataBackend::Postgres,
            &ctx,
        ))
    };

    assert!(matches!(
        validate(SharedMetadataError::Unavailable {
            operation: "read_volume_protocol",
            detail: RedactedBackendMessage::new("backend unavailable"),
        }),
        Err(MetaError::RemoteUnavailable(_))
    ));
    assert!(matches!(
        validate(SharedMetadataError::DeadlineExceeded {
            operation: "read_volume_protocol",
            detail: RedactedBackendMessage::new("request deadline elapsed"),
        }),
        Err(MetaError::Timeout(_))
    ));
}

#[test]
fn client_session_manager_refresh_and_fenced_rotation() {
    use crate::shared_metadata::replication::sessions::{ClientSessionManager, RefreshMode};
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
        SharedBackendProfile::postgres_baseline(),
    ));
    let manager = ClientSessionManager::new(crate::schema::MetadataBackend::Postgres);
    let shutdown = AtomicBool::new(false);

    let first = manager
        .refresh_session(
            Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
            Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
            adapter.volume_id,
            Duration::from_secs(5),
            &shutdown,
            RefreshMode::Publication,
            |fut| rt.block_on(fut),
        )
        .expect("initial registration");
    let first_id = first.owner().uuid();
    let first_token = first.token();

    // Simulate server fencing the session (e.g., ambiguous timeout bumped fencing token).
    {
        let mut guard = adapter.state.lock().expect("state lock");
        let (session, _) = guard
            .sessions
            .get_mut(&first_id)
            .expect("registered session");
        session.fencing_token += 1;
    }

    let rotated = manager
        .refresh_session(
            Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
            Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
            adapter.volume_id,
            Duration::from_secs(5),
            &shutdown,
            RefreshMode::ForcePublication(&first),
            |fut| rt.block_on(fut),
        )
        .expect("fenced session must rotate to a new owner");
    assert_ne!(
        rotated.owner().uuid(),
        first_id,
        "fenced renewal must rotate to a new session id"
    );
    assert!(rotated.token() >= first_token);
    let guard = adapter.state.lock().expect("state lock");
    let (closed_session, closed_owner) = guard
        .sessions
        .get(&first_id)
        .expect("closed session tombstone retained");
    assert!(
        !closed_session.active && closed_owner.is_empty(),
        "old diverged session owner must be closed on rotation"
    );
    assert!(guard.sessions.contains_key(&rotated.owner().uuid()));
}

#[test]
fn coordinator_publish_retries_on_session_fence_lost_and_policy_epoch_stale() {
    use crate::redb_engine::RedbMetaEngine;
    use crate::shared_metadata::replication::coordinator::publish_projected_event_batches_via_port;
    use crate::shared_metadata::replication::sessions::{ClientSessionManager, RefreshMode};
    use std::sync::Arc;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let dir = tempfile::tempdir().expect("tempdir");
    let local = RedbMetaEngine::open(dir.path().join("meta.redb")).expect("open redb");
    let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
        SharedBackendProfile::postgres_baseline(),
    ));
    let manager = ClientSessionManager::new(crate::schema::MetadataBackend::Postgres);
    let shutdown = AtomicBool::new(false);

    // 1. Register initial session, then fence it so publish hits SessionFenceLost and retries once.
    let initial = manager
        .refresh_session(
            Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
            Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
            adapter.volume_id,
            Duration::from_secs(5),
            &shutdown,
            RefreshMode::Publication,
            |fut| rt.block_on(fut),
        )
        .expect("initial session");
    {
        let mut guard = adapter.state.lock().expect("state lock");
        let (session, _) = guard
            .sessions
            .get_mut(&initial.owner().uuid())
            .expect("session");
        session.fencing_token += 1;
    }

    let refresh_calls = AtomicUsize::new(0);
    let mut oversized = None;
    let event = MetaEvent::SetXattr {
        ino: 1,
        name: b"user.retry".to_vec(),
        value: b"v1".to_vec(),
        flags: 0,
    };
    let response = publish_projected_event_batches_via_port(
        &local,
        Arc::clone(&adapter) as Arc<dyn SharedEventLogPort>,
        adapter.volume_id,
        "client-slot:1",
        1_000,
        1024 * 1024,
        Duration::from_secs(5),
        vec![event.clone()],
        None,
        None,
        None,
        &mut oversized,
        || Ok(initial.clone()),
        |stale| {
            refresh_calls.fetch_add(1, Ordering::Relaxed);
            manager.refresh_session(
                Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
                Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
                adapter.volume_id,
                Duration::from_secs(5),
                &shutdown,
                RefreshMode::ForcePublication(stale),
                |fut| rt.block_on(fut),
            )
        },
        |fut| rt.block_on(fut),
        |res| res,
    )
    .expect("publish must recover after single SessionFenceLost retry");
    assert_eq!(refresh_calls.load(Ordering::Relaxed), 1);
    assert_eq!(response.last_batch_version, 1);

    // 2. Bump policy epoch on the server so publish hits PolicyEpochStale and retries once.
    let current_lease = manager
        .refresh_session(
            Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
            Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
            adapter.volume_id,
            Duration::from_secs(5),
            &shutdown,
            RefreshMode::Publication,
            |fut| rt.block_on(fut),
        )
        .expect("current lease");
    {
        let mut guard = adapter.state.lock().expect("state lock");
        guard.policy.as_mut().expect("policy").epoch += 1;
    }
    let refresh_calls_epoch = AtomicUsize::new(0);
    let response2 = publish_projected_event_batches_via_port(
        &local,
        Arc::clone(&adapter) as Arc<dyn SharedEventLogPort>,
        adapter.volume_id,
        "client-slot:1",
        2_000,
        1024 * 1024,
        Duration::from_secs(5),
        vec![event],
        None,
        None,
        None,
        &mut oversized,
        || Ok(current_lease.clone()),
        |stale| {
            refresh_calls_epoch.fetch_add(1, Ordering::Relaxed);
            manager.refresh_session(
                Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
                Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
                adapter.volume_id,
                Duration::from_secs(5),
                &shutdown,
                RefreshMode::ForcePublication(stale),
                |fut| rt.block_on(fut),
            )
        },
        |fut| rt.block_on(fut),
        |res| res,
    )
    .expect("publish must recover after single PolicyEpochStale retry");
    assert_eq!(refresh_calls_epoch.load(Ordering::Relaxed), 1);
    assert_eq!(response2.last_batch_version, 2);
}

#[test]
fn coordinator_negotiation_validates_session_and_shares_retry_budget() {
    use crate::compat::CAP_EVENT_CODEC_V1;
    use crate::redb_engine::RedbMetaEngine;
    use crate::shared_metadata::replication::coordinator::publish_projected_event_batches_via_port;
    use crate::shared_metadata::replication::sessions::{
        ClientSessionManager, ManagedSessionLease, RefreshMode,
    };
    use std::cell::{Cell, RefCell};
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    let dir = tempfile::tempdir().unwrap();
    let local = RedbMetaEngine::open(dir.path().join("meta.redb")).unwrap();
    let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
        SharedBackendProfile::postgres_baseline(),
    ));
    let mut narrowed = VolumeProtocol::baseline();
    narrowed.requirements.read.remove(CAP_EVENT_CODEC_V1);
    narrowed.requirements.write.remove(CAP_EVENT_CODEC_V1);
    narrowed
        .requirements
        .features
        .insert(CAP_EVENT_CODEC_V1.to_owned(), FeatureState::Compatible);
    narrowed.validate().unwrap();
    let original_epoch = narrowed.epoch;
    adapter.state.lock().unwrap().policy = Some(narrowed);

    let manager = ClientSessionManager::new(crate::schema::MetadataBackend::Postgres);
    let shutdown = AtomicBool::new(false);
    let timeout = Duration::from_secs(5);
    let refresh = |mode: RefreshMode<'_>| {
        manager.refresh_session(
            Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
            Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
            adapter.volume_id,
            timeout,
            &shutdown,
            mode,
            |fut| rt.block_on(fut),
        )
    };
    let initial = refresh(RefreshMode::Publication).unwrap();
    let refreshed_epochs = RefCell::new(Vec::new());
    let fence_after_refresh = Cell::new(false);
    let publish = |initial: &ManagedSessionLease| {
        publish_projected_event_batches_via_port(
            &local,
            Arc::clone(&adapter) as Arc<dyn SharedEventLogPort>,
            adapter.volume_id,
            "client-slot:1",
            1_000,
            1024 * 1024,
            timeout,
            vec![MetaEvent::RemoveAttr { ino: 7 }],
            None,
            None,
            None,
            &mut None,
            || Ok(initial.clone()),
            |stale| {
                refreshed_epochs.borrow_mut().push(stale.validated_epoch());
                let renewed = refresh(RefreshMode::ForcePublication(stale))?;
                if fence_after_refresh.replace(false) {
                    let mut guard = adapter.state.lock().unwrap();
                    let (session, _) = guard.sessions.get_mut(&renewed.owner().uuid()).unwrap();
                    session.fencing_token += 1;
                }
                Ok(renewed)
            },
            |fut| rt.block_on(fut),
            |res| res,
        )
    };

    assert!(matches!(
        publish(&initial),
        Err(MetaError::VolumeProtocolRejected(
            ProtocolRejection::EventNotRepresentable { .. }
        ))
    ));
    assert!(refreshed_epochs.borrow().is_empty());

    // The original lease still has the current epoch but its token is no longer valid.
    adapter
        .state
        .lock()
        .unwrap()
        .sessions
        .get_mut(&initial.owner().uuid())
        .unwrap()
        .0
        .fencing_token += 1;
    assert!(matches!(
        publish(&initial),
        Err(MetaError::VolumeProtocolRejected(
            ProtocolRejection::EventNotRepresentable { .. }
        ))
    ));
    let original_epoch_i64 = i64::try_from(original_epoch).unwrap();
    assert_eq!(*refreshed_epochs.borrow(), [original_epoch_i64]);
    refreshed_epochs.borrow_mut().clear();

    let initial = refresh(RefreshMode::Publication).unwrap();
    let new_epoch = original_epoch + 1;
    let mut widened = VolumeProtocol::baseline();
    widened.epoch = new_epoch;
    adapter.state.lock().unwrap().policy = Some(widened);
    fence_after_refresh.set(true);
    let error = publish(&initial).expect_err("negotiation already consumed the publication retry");
    assert!(
        matches!(error, MetaError::Storage(message) if message == "publication client session is inactive")
    );
    assert_eq!(*refreshed_epochs.borrow(), [original_epoch_i64]);
}

#[test]
fn classify_losing_retained_terminal_records_via_in_memory_ports() {
    use crate::shared_metadata::replication::local_state::LocalEventRange;
    use crate::shared_metadata::replication::retained::classify_losing_retained_terminal_records_via_ports;
    use crate::trash::{
        RETAINED_RECEIPT_XATTR, RetainedEntry, RetainedEntryState, RetainedPurgeReason,
    };
    use std::sync::Arc;

    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .expect("tokio runtime");

    let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
        SharedBackendProfile::postgres_baseline(),
    ));
    {
        let mut guard = adapter.state.lock().expect("state lock");
        guard.settings.revision = 5;
        // Receipt 100 is already PurgeRequested(User) in shared authority -> local PurgeRequested(Expired) loses.
        guard.retained_authority.insert(
            100,
            RetainedEntry {
                version: 1,
                revision: 1,
                receipt: 100,
                inode: 200,
                original_parent: 1,
                original_name: b"lost.bin".to_vec(),
                deleted_at_unix_secs: 10,
                state: RetainedEntryState::PurgeRequested {
                    reason: RetainedPurgeReason::User,
                },
            },
        );
        // Receipt 101 is still Retained in shared authority, but local expiry used stale revision 2 < 5.
        guard.retained_authority.insert(
            101,
            RetainedEntry {
                version: 1,
                revision: 0,
                receipt: 101,
                inode: 201,
                original_parent: 1,
                original_name: b"stale_expiry.bin".to_vec(),
                deleted_at_unix_secs: 10,
                state: RetainedEntryState::Retained,
            },
        );
    }

    let losing_entry = RetainedEntry {
        version: 1,
        revision: 1,
        receipt: 100,
        inode: 200,
        original_parent: 1,
        original_name: b"lost.bin".to_vec(),
        deleted_at_unix_secs: 10,
        state: RetainedEntryState::PurgeRequested {
            reason: RetainedPurgeReason::Expired {
                settings_revision: 5,
            },
        },
    };
    let stale_expiry_entry = RetainedEntry {
        version: 1,
        revision: 1,
        receipt: 101,
        inode: 201,
        original_parent: 1,
        original_name: b"stale_expiry.bin".to_vec(),
        deleted_at_unix_secs: 10,
        state: RetainedEntryState::PurgeRequested {
            reason: RetainedPurgeReason::Expired {
                settings_revision: 2,
            },
        },
    };

    let events = vec![
        MetaEvent::SetXattr {
            ino: 100,
            name: RETAINED_RECEIPT_XATTR.to_vec(),
            value: serde_json::to_vec(&losing_entry).expect("encode"),
            flags: 0,
        },
        MetaEvent::SetXattr {
            ino: 101,
            name: RETAINED_RECEIPT_XATTR.to_vec(),
            value: serde_json::to_vec(&stale_expiry_entry).expect("encode"),
            flags: 0,
        },
    ];
    let dir = tempfile::tempdir().expect("tempdir");
    let local =
        crate::redb_engine::RedbMetaEngine::open(dir.path().join("meta.redb")).expect("open redb");
    let ranges = [LocalEventRange { start: 1, end: 3 }];
    let ctx = RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new());

    let (losing_indices, stale_expiries) = rt
        .block_on(classify_losing_retained_terminal_records_via_ports(
            &local,
            0,
            0,
            adapter.volume_id,
            &events,
            &ranges,
            64,
            1024 * 1024,
            adapter.as_ref(),
            adapter.as_ref(),
            adapter.as_ref(),
            adapter.as_ref(),
            &ctx,
        ))
        .expect("classify retained terminal records");

    assert_eq!(losing_indices, vec![0, 1]);
    assert_eq!(stale_expiries, vec![(101, 2)]);
}

#[test]
fn shared_retained_base_graph_merges_a_partial_winner_publish_like_replay() {
    use crate::engine::MetaPayloadObjects;
    use crate::redb_engine::RedbMetaEngine;
    use crate::schema::{
        ChunkId, DEFAULT_BLOCK_SIZE, InodeAttr, PayloadRef, RegularFileChunkState, SliceId,
        SliceOrder, SliceRange, SliceRecord, UploadState, resolve_chunk_slice_spans,
    };
    use crate::shared_metadata::replication::remote_apply::{
        OverlayConflictSets, RemoteApplyCoordinator,
    };
    use crate::shared_metadata::replication::retained::SharedRetainedStateFold;
    use std::collections::HashSet;

    const INO: Ino = 500;
    let block = DEFAULT_BLOCK_SIZE;
    let file_size = 3 * u64::from(block);
    let slice = |id: u64, order: u64, start: u32, object_id: u64| {
        SliceRecord::new(
            SliceId(id),
            SliceOrder(order),
            SliceRange::new(start, start + block).expect("slice range"),
            PayloadRef::new_full(object_id, block),
        )
    };
    let ready_attr = |epoch: u64| {
        let mut attr = InodeAttr::new_file(INO, crate::types::ROOT_INO, 0, 0, 0o644);
        attr.size = file_size;
        attr.committed_size = file_size;
        attr.content_epoch = epoch;
        attr.committed_content_epoch = epoch;
        attr.upload_state = UploadState::Ready;
        attr
    };
    // Batch 1 publishes blocks 0 and 2; batch 2 is the winner's partial write:
    // it publishes only block 1 and does not cover the committed extent.
    let batches = vec![
        vec![
            MetaEvent::PublishRegularFileBaseSlices {
                ino: INO,
                chunk_slices: vec![(
                    ChunkId(0),
                    vec![slice(0, 0, 0, 81_001), slice(1, 1, 2 * block, 81_003)],
                )],
            },
            MetaEvent::SetAttr {
                attr: ready_attr(1),
            },
        ],
        vec![
            MetaEvent::PublishRegularFileBaseSlices {
                ino: INO,
                chunk_slices: vec![(ChunkId(0), vec![slice(0, 0, block, 82_002)])],
            },
            MetaEvent::SetAttr {
                attr: ready_attr(2),
            },
        ],
    ];
    assert!(
        RemoteApplyCoordinator::partial_regular_file_publish_indices(&batches[1]).contains(&0),
        "the winner's second publish must be a partial publication"
    );

    // Reference: what replay leaves in REGULAR_FILE_BASE_TABLE on a fresh peer.
    let dir = tempfile::tempdir().expect("tempdir");
    let reference = RedbMetaEngine::open(dir.path().join("reference.redb")).expect("open redb");
    for batch in &batches {
        RemoteApplyCoordinator::new(&reference)
            .apply_foreign_batch(batch, &OverlayConflictSets::default(), &HashSet::new())
            .expect("replay batch");
    }
    let objects = |spans: Vec<crate::schema::ResolvedSliceSpan>| {
        spans
            .into_iter()
            .map(|span| {
                (
                    span.range.start,
                    span.range.end,
                    span.payload
                        .map(|payload| (payload.object_id, payload.offset)),
                )
            })
            .collect::<Vec<_>>()
    };
    let replayed = objects(
        reference
            .lookup_regular_file_slices(INO, 0, file_size)
            .expect("lookup replayed base"),
    );
    assert_eq!(
        replayed
            .iter()
            .map(|(_, _, payload)| payload.map(|(object_id, _)| object_id))
            .collect::<Vec<_>>(),
        vec![Some(81_001), Some(82_002), Some(81_003)],
        "replay keeps the ranges a partial publication does not cover"
    );

    // The shared reconstruction folds the same batches as a peer replays them.
    let mut fold = SharedRetainedStateFold::for_local_events(&[MetaEvent::SetAttr {
        attr: ready_attr(7),
    }]);
    for batch in &batches {
        fold.apply_batch(batch.clone(), true)
            .expect("fold shared batch");
    }
    let states = fold.finish();
    let graph = states
        .get(&INO)
        .and_then(|state| state.base_graph.as_ref())
        .expect("reconstructed base graph");
    let reconstructed = objects(
        graph
            .chunks
            .iter()
            .flat_map(|(chunk_id, slices)| {
                let mut state = RegularFileChunkState::default();
                for slice in slices {
                    state.slices.insert(slice.slice_id, slice.clone());
                }
                resolve_chunk_slice_spans(
                    *chunk_id,
                    SliceRange::new(0, 3 * block).expect("query range"),
                    None,
                    Some(&state),
                )
            })
            .collect(),
    );
    assert_eq!(
        reconstructed, replayed,
        "the reconstructed shared base must match replay over the whole file"
    );
}

#[test]
fn shared_retained_fold_preserves_complete_then_partial_publish_spans() {
    use crate::schema::{
        ChunkId, DEFAULT_BLOCK_SIZE, PayloadRef, SliceId, SliceOrder, SliceRange, SliceRecord,
        UploadState,
    };
    use crate::shared_metadata::replication::retained::SharedRetainedStateFold;

    const INO: Ino = 501;
    let block = DEFAULT_BLOCK_SIZE;
    let file_size = 3 * u64::from(block);
    let mut attr = crate::schema::InodeAttr::new_file(INO, crate::types::ROOT_INO, 0, 0, 0o644);
    attr.size = file_size;
    attr.committed_size = file_size;
    attr.content_epoch = 2;
    attr.committed_content_epoch = 2;
    attr.upload_state = UploadState::Ready;
    let slice = |id, start, object_id| {
        SliceRecord::new(
            SliceId(id),
            SliceOrder(0),
            SliceRange::new(start, start + block).expect("slice range"),
            PayloadRef::new_full(object_id, block),
        )
    };
    let batch = vec![
        MetaEvent::PublishRegularFileBaseSlices {
            ino: INO,
            chunk_slices: vec![(
                ChunkId(0),
                vec![
                    slice(1, 0, 83_001),
                    slice(2, block, 83_002),
                    slice(3, 2 * block, 83_003),
                ],
            )],
        },
        MetaEvent::PublishRegularFileBaseSlices {
            ino: INO,
            chunk_slices: vec![(ChunkId(0), vec![slice(4, block, 83_004)])],
        },
        MetaEvent::SetAttr { attr },
    ];
    let mut fold = SharedRetainedStateFold::for_local_events(&[MetaEvent::SetAttr {
        attr: crate::schema::InodeAttr::new_file(INO, crate::types::ROOT_INO, 0, 0, 0o644),
    }]);
    fold.apply_batch(batch, true)
        .expect("fold complete then partial batch");
    let states = fold.finish();
    let graph = states
        .get(&INO)
        .and_then(|state| state.base_graph.as_ref())
        .expect("reconstructed base graph");
    let spans = graph
        .chunks
        .iter()
        .flat_map(|(chunk_id, slices)| {
            let mut state = crate::schema::RegularFileChunkState::default();
            for slice in slices {
                state.slices.insert(slice.slice_id, slice.clone());
            }
            crate::schema::resolve_chunk_slice_spans(
                *chunk_id,
                SliceRange::new(0, file_size as u32).expect("query range"),
                None,
                Some(&state),
            )
        })
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect::<Vec<_>>();
    assert_eq!(spans, vec![83_001, 83_002, 83_003]);
}

#[test]
fn shared_retained_fold_pairs_each_publish_with_its_ready_size() {
    use crate::schema::{
        ChunkId, DEFAULT_BLOCK_SIZE, PayloadRef, SliceId, SliceOrder, SliceRange, SliceRecord,
        UploadState,
    };
    use crate::shared_metadata::replication::retained::SharedRetainedStateFold;

    const INO: Ino = 502;
    let block = DEFAULT_BLOCK_SIZE;
    let full_size = 4 * u64::from(block);
    let attr = |size, epoch| {
        let mut attr = crate::schema::InodeAttr::new_file(INO, crate::types::ROOT_INO, 0, 0, 0o644);
        attr.size = size;
        attr.committed_size = size;
        attr.content_epoch = epoch;
        attr.committed_content_epoch = epoch;
        attr.upload_state = UploadState::Ready;
        attr
    };
    let slice = |id, index, object_id| {
        SliceRecord::new(
            SliceId(id),
            SliceOrder(0),
            SliceRange::new(index * block, (index + 1) * block).expect("slice range"),
            PayloadRef::new_full(object_id, block),
        )
    };
    let incoming = vec![
        MetaEvent::PublishRegularFileBaseSlices {
            ino: INO,
            chunk_slices: vec![(ChunkId(0), vec![slice(10, 0, 84_001), slice(11, 1, 84_002)])],
        },
        MetaEvent::SetAttr {
            attr: attr(2 * u64::from(block), 2),
        },
        MetaEvent::PublishRegularFileBaseSlices {
            ino: INO,
            chunk_slices: vec![(ChunkId(0), vec![slice(13, 3, 84_004)])],
        },
        MetaEvent::SetAttr {
            attr: attr(full_size, 3),
        },
    ];
    let mut fold = SharedRetainedStateFold::for_local_events(&incoming);
    fold.apply_batch(
        vec![
            MetaEvent::PublishRegularFileBaseSlices {
                ino: INO,
                chunk_slices: vec![(
                    ChunkId(0),
                    (0_u32..4)
                        .map(|index| slice(u64::from(index), index, 85_000 + u64::from(index)))
                        .collect(),
                )],
            },
            MetaEvent::SetAttr {
                attr: attr(full_size, 1),
            },
        ],
        true,
    )
    .expect("seed stale retained base");
    fold.apply_batch(incoming, true)
        .expect("fold complete short publish and sparse extension");

    let states = fold.finish();
    let graph = states
        .get(&INO)
        .and_then(|state| state.base_graph.as_ref())
        .expect("reconstructed base graph");
    let spans = graph
        .chunks
        .iter()
        .flat_map(|(chunk_id, slices)| {
            let mut state = crate::schema::RegularFileChunkState::default();
            for slice in slices {
                state.slices.insert(slice.slice_id, slice.clone());
            }
            crate::schema::resolve_chunk_slice_spans(
                *chunk_id,
                SliceRange::new(0, full_size as u32).expect("query range"),
                None,
                Some(&state),
            )
        })
        .filter_map(|span| span.payload.map(|payload| payload.object_id))
        .collect::<Vec<_>>();
    assert_eq!(spans, vec![84_001, 84_002, 84_004]);
}

#[test]
fn apply_shared_s3_format_info_updates_local_and_notifies_observer() {
    use crate::engine::MetaFormat;
    use crate::redb_engine::RedbMetaEngine;
    use crate::schema::FormatInfoDataStore;
    use crate::shared_metadata::replication::s3_credentials::apply_shared_s3_format_info;
    use std::sync::{Arc, Mutex as StdMutex};

    let dir = tempfile::tempdir().expect("tempdir");
    let local = RedbMetaEngine::open(dir.path().join("meta.redb")).expect("open redb");
    let initial = FormatInfo::new(
        "vol-s3-test".to_owned(),
        "00000000-0000-0000-0000-000000000002".to_owned(),
        FormatInfoDataStore {
            endpoint: "http://old.example:9000".to_owned(),
            bucket: "old-bucket".to_owned(),
            access_key: "old-ak".to_owned(),
            secret_key: "old-sk".to_owned(),
            region: "us-east-1".to_owned(),
        },
        4,
    )
    .expect("format info");
    local.set_format_info(&initial).expect("set initial format");

    let observed = Arc::new(StdMutex::new(Vec::<(String, String)>::new()));
    let observed_clone = Arc::clone(&observed);
    let observer: StdMutex<Option<crate::engine::SharedS3CredentialsObserver>> =
        StdMutex::new(Some(Arc::new(move |ak: &str, sk: &str| {
            observed_clone
                .lock()
                .expect("observed lock")
                .push((ak.to_owned(), sk.to_owned()));
        })));

    // 1. None is a no-op.
    apply_shared_s3_format_info(&local, None, &observer).expect("none is no-op");
    assert!(observed.lock().expect("lock").is_empty());

    // 2. Endpoint-only change persists locally without notifying credentials observer.
    let mut endpoint_only = initial.clone();
    endpoint_only.endpoint = "http://new.example:9000".to_owned();
    apply_shared_s3_format_info(&local, Some(endpoint_only.clone()), &observer)
        .expect("endpoint update");
    assert_eq!(
        local.get_format_info().expect("get format").endpoint,
        "http://new.example:9000"
    );
    assert!(observed.lock().expect("lock").is_empty());

    // 3. Credential rotation persists locally and fires observer once.
    let mut rotated = endpoint_only;
    rotated.access_key = "new-ak".to_owned();
    rotated.secret_key = "new-sk".to_owned();
    apply_shared_s3_format_info(&local, Some(rotated), &observer).expect("credential rotation");
    let after = local.get_format_info().expect("get format");
    assert_eq!(after.access_key, "new-ak");
    assert_eq!(after.secret_key, "new-sk");
    assert_eq!(
        *observed.lock().expect("lock"),
        vec![("new-ak".to_owned(), "new-sk".to_owned())]
    );
}

// ---------------------------------------------------------------------------
// backend-neutral checkpoint generation, pruning, and recovery.
// ---------------------------------------------------------------------------

mod checkpoint_state_machine {
    use std::sync::Arc;
    use std::sync::atomic::{AtomicU64, Ordering};

    use super::*;
    use crate::shared_metadata::checkpoints::generation::{
        CheckpointGeneration, publish_checkpoint_fenced, run_under_checkpoint_lease,
    };
    use crate::shared_metadata::checkpoints::pruning::{
        UNKNOWN_MAINTENANCE_EPOCH, prune_event_log_fenced,
    };
    use crate::shared_metadata::replication::sessions::{ManagedSessionLease, SessionOwner};

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new())
    }

    fn block_on<T>(future: impl std::future::Future<Output = T>) -> T {
        futures::executor::block_on(future)
    }

    fn current_epoch(adapter: &InMemorySharedMetadataAdapter) -> u64 {
        adapter
            .state
            .lock()
            .expect("state lock")
            .policy
            .as_ref()
            .expect("policy")
            .epoch
    }

    /// Registers a session and wraps it as the managed lease the coordinators use.
    fn managed_session(adapter: &InMemorySharedMetadataAdapter) -> ManagedSessionLease {
        let owner = SessionOwner::new();
        let epoch = current_epoch(adapter);
        let lease = block_on(adapter.register_session(
            &SessionRegistrationRequest {
                volume_id: 1,
                session_id: owner.uuid(),
                owner: owner.owner().to_owned(),
                build: "0.2.6".to_owned(),
                capabilities: SessionCapabilities {
                    volume_format_min: 7,
                    volume_format_max: 7,
                    write_requirement_max: 1,
                    read: vec![],
                    write: vec![],
                    maintain: vec![],
                },
                policy_epoch: epoch,
                ttl: Duration::from_secs(60),
            },
            &ctx(),
        ))
        .expect("register session");
        let epoch = i64::try_from(epoch).expect("epoch");
        ManagedSessionLease::from_parts(
            owner,
            lease,
            epoch,
            Arc::new(VolumeProtocol::baseline()),
            epoch,
        )
    }

    /// Re-reads the backend's current token for `stale`, as a forced refresh would.
    fn refreshed(
        adapter: &InMemorySharedMetadataAdapter,
        stale: &ManagedSessionLease,
    ) -> ManagedSessionLease {
        let token = adapter
            .state
            .lock()
            .expect("state lock")
            .sessions
            .get(&stale.owner().uuid())
            .expect("session")
            .0
            .fencing_token;
        let mut lease = stale.port_lease().clone();
        lease.fencing_token = token;
        ManagedSessionLease::from_parts(
            stale.owner().clone(),
            lease,
            stale.validated_epoch(),
            Arc::new(stale.protocol().clone()),
            stale.validated_epoch(),
        )
    }

    fn bump_session_token(adapter: &InMemorySharedMetadataAdapter, session: &ManagedSessionLease) {
        adapter
            .state
            .lock()
            .expect("state lock")
            .sessions
            .get_mut(&session.owner().uuid())
            .expect("session")
            .0
            .fencing_token += 1;
    }

    fn publish_batches(
        adapter: &InMemorySharedMetadataAdapter,
        session: &ManagedSessionLease,
        count: usize,
    ) {
        let event = MetaEvent::SetVolumeSettings {
            settings: VolumeSettings::default(),
        };
        let payload = encode_event(&event).expect("encode event");
        for _ in 0..count {
            block_on(
                adapter.publish_event_batch(
                    &PublishEventBatchRequest {
                        volume_id: 1,
                        client_id: "client-slot:1".to_owned(),
                        client_timestamp_ms: 1,
                        fence: session
                            .to_publication_fence(crate::version::SHARED_VOLUME_FORMAT.current, 1)
                            .expect("fence"),
                        batches: vec![EncodedEventBatch {
                            payload_bytes: payload.len() as i64,
                            events: vec![EncodedEvent {
                                event: event.clone(),
                                payload: payload.clone(),
                            }],
                        }],
                        retained_publication_digest: None,
                        attachment_cut: None,
                        payload_watermark: None,
                    },
                    &ctx(),
                ),
            )
            .expect("publish batch");
        }
    }

    fn checkpoint_request(
        version: i64,
        lease: &LeaseToken,
        fence: PublicationFence,
    ) -> CheckpointPublishRequest {
        CheckpointPublishRequest {
            volume_id: 1,
            metadata_format_version: crate::version::SHARED_VOLUME_FORMAT.current,
            head_version: version,
            checkpoint_version: version,
            total_event_payload_bytes: 0,
            checkpoint_bytes: Arc::new(vec![1, 2, 3]),
            checkpoint_sha256: [0; 32],
            format_info_bytes: Vec::new(),
            encoding: CheckpointEncoding {
                format: 4,
                schema: 1,
            },
            fence,
            lease: lease.clone(),
        }
    }

    /// Runs one full generation attempt for `owner` at `version`.
    fn generate(
        adapter: &Arc<InMemorySharedMetadataAdapter>,
        session: &ManagedSessionLease,
        owner: &str,
        version: i64,
        refreshes: &std::cell::Cell<u32>,
    ) -> SharedMetadataResult<CheckpointGeneration<Option<CheckpointPublishResponse>>> {
        run_under_checkpoint_lease(
            || {
                block_on(adapter.claim_checkpoint_lease(1, owner, Duration::from_secs(60), &ctx()))
                    .map_err(SharedMetadataError::into_meta_error)
            },
            |lease: &LeaseToken| {
                publish_checkpoint_fenced(
                    Arc::clone(adapter) as Arc<dyn SharedCheckpointPort>,
                    |fence| checkpoint_request(version, lease, fence),
                    Duration::from_secs(5),
                    || Ok(session.clone()),
                    |stale| {
                        refreshes.set(refreshes.get() + 1);
                        Ok(refreshed(adapter, stale))
                    },
                    block_on,
                )
            },
            |lease| {
                block_on(adapter.release_checkpoint_lease(1, lease, &ctx()))
                    .map_err(SharedMetadataError::into_meta_error)
            },
            || false,
        )
        .map_err(|error| SharedMetadataError::Integrity {
            operation: "generate",
            detail: RedactedBackendMessage::new(error.to_string()),
        })
    }

    #[test]
    fn checkpoint_generation_is_single_flight_and_never_reports_a_superseded_cut_as_published() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        publish_batches(&adapter, &session, 3);
        let refreshes = std::cell::Cell::new(0);

        // A live lease held by another owner defers generation without building.
        let other =
            block_on(adapter.claim_checkpoint_lease(1, "other", Duration::from_secs(60), &ctx()))
                .expect("claim")
                .expect("free lease");
        assert_eq!(
            generate(&adapter, &session, "writer", 3, &refreshes).expect("contention"),
            CheckpointGeneration::LeaseHeld
        );
        block_on(adapter.release_checkpoint_lease(1, &other, &ctx())).expect("release");

        let published = generate(&adapter, &session, "writer", 3, &refreshes).expect("publish");
        let CheckpointGeneration::Ran(Some(response)) = published else {
            panic!("expected a published checkpoint, got {published:?}");
        };
        assert_eq!(response.checkpoint_version, 3);
        assert_eq!(response.publication_generation, 1);

        // The same cut again is superseded: no success and no new generation.
        assert_eq!(
            generate(&adapter, &session, "writer", 3, &refreshes).expect("superseded"),
            CheckpointGeneration::Ran(None)
        );
        assert_eq!(
            adapter.state.lock().expect("state").checkpoint_generation,
            1
        );
        assert!(
            adapter
                .state
                .lock()
                .expect("state")
                .checkpoint_lease
                .is_none()
        );
        assert_eq!(refreshes.get(), 0);
    }

    #[test]
    fn fenced_checkpoint_publication_refreshes_the_session_exactly_once() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        publish_batches(&adapter, &session, 2);

        // The cached lease lost its token; one refresh recovers it.
        bump_session_token(&adapter, &session);
        let refreshes = std::cell::Cell::new(0);
        let outcome = generate(&adapter, &session, "writer", 2, &refreshes).expect("publish");
        assert!(matches!(outcome, CheckpointGeneration::Ran(Some(_))));
        assert_eq!(refreshes.get(), 1);

        // A refresh that cannot restore authority fails after exactly one retry.
        publish_batches(&adapter, &refreshed(&adapter, &session), 1);
        let lease =
            block_on(adapter.claim_checkpoint_lease(1, "writer", Duration::from_secs(60), &ctx()))
                .expect("claim")
                .expect("lease");
        let refreshes = std::cell::Cell::new(0);
        let error = publish_checkpoint_fenced(
            Arc::clone(&adapter) as Arc<dyn SharedCheckpointPort>,
            |fence| checkpoint_request(3, &lease, fence),
            Duration::from_secs(5),
            || Ok(session.clone()),
            |stale| {
                refreshes.set(refreshes.get() + 1);
                Ok(stale.clone())
            },
            block_on,
        )
        .expect_err("stale authority must not publish");
        assert!(
            error
                .to_string()
                .contains("publication client session is inactive"),
            "{error}"
        );
        assert_eq!(refreshes.get(), 1);
        assert_eq!(adapter.state.lock().expect("state").checkpoint_version, 2);
    }

    #[test]
    fn expired_checkpoint_lease_publication_is_a_coordination_miss() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        publish_batches(&adapter, &session, 1);
        let mut lease =
            block_on(adapter.claim_checkpoint_lease(1, "writer", Duration::from_secs(60), &ctx()))
                .expect("claim")
                .expect("lease");
        lease.fencing_token -= 1;
        let outcome = publish_checkpoint_fenced(
            Arc::clone(&adapter) as Arc<dyn SharedCheckpointPort>,
            |fence| checkpoint_request(1, &lease, fence),
            Duration::from_secs(5),
            || Ok(session.clone()),
            |_| panic!("lease loss is not a session fence"),
            block_on,
        )
        .expect("lease loss is not an error");
        assert_eq!(outcome, None);
        assert_eq!(
            adapter.state.lock().expect("state").checkpoint_generation,
            0
        );
    }

    #[test]
    fn non_checkpoint_lease_loss_propagates_from_publication() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        let lease =
            block_on(adapter.claim_checkpoint_lease(1, "writer", Duration::from_secs(60), &ctx()))
                .expect("claim")
                .expect("lease");
        let error = publish_checkpoint_fenced(
            Arc::clone(&adapter) as Arc<dyn SharedCheckpointPort>,
            |fence| checkpoint_request(1, &lease, fence),
            Duration::from_secs(5),
            || Ok(session.clone()),
            |_| panic!("session lease loss is not a session fence"),
            |_publication| {
                Ok(Err(SharedMetadataError::LeaseLost {
                    lease_kind: "client_session",
                    detail: RedactedBackendMessage::new("session expired"),
                }))
            },
        )
        .expect_err("a lost client session lease is not a missed checkpoint turn");
        assert!(error.to_string().contains("client_session"), "{error}");
    }

    /// Publishes a checkpoint at the current head through the shared state machine.
    fn checkpoint_at_head(
        adapter: &Arc<InMemorySharedMetadataAdapter>,
        session: &ManagedSessionLease,
    ) {
        let head = adapter.state.lock().expect("state").head_version;
        let outcome = generate(adapter, session, "writer", head, &std::cell::Cell::new(0))
            .expect("checkpoint");
        assert!(matches!(outcome, CheckpointGeneration::Ran(Some(_))));
    }

    #[test]
    fn replay_cursor_below_prune_floor_surfaces_rebootstrap_not_a_short_page() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        publish_batches(&adapter, &session, 4);

        // A replay reader freezes its target, then a peer checkpoints and prunes.
        let target = block_on(adapter.read_head_state(1, &ctx()))
            .expect("head")
            .head_version;
        checkpoint_at_head(&adapter, &session);
        let epoch = AtomicU64::new(UNKNOWN_MAINTENANCE_EPOCH);
        let pruned = block_on(prune_event_log_fenced(
            adapter.as_ref(),
            adapter.as_ref(),
            1,
            16,
            &ClientCapabilities::current(),
            &epoch,
            ctx,
        ))
        .expect("prune")
        .expect("eligible");
        assert_eq!(pruned.new_prune_floor, 4);
        assert_eq!(pruned.total_pruned_rows, 4);
        assert_eq!(epoch.load(Ordering::Acquire), current_epoch(&adapter));

        // The reader's cursor is now below the floor: typed rebootstrap, no rows.
        let error = block_on(adapter.read_event_page(
            &ReplayPageRequest {
                volume_id: 1,
                after_version: 1,
                target_version: target,
                max_batches: 16,
                max_response_bytes: 1 << 20,
            },
            &ctx(),
        ))
        .expect_err("pruned history must not replay");
        assert!(matches!(
            error,
            SharedMetadataError::RebootstrapRequired {
                local_version: 1,
                retained_floor: 4,
                checkpoint_version: 4,
                ..
            }
        ));
        assert!(matches!(
            crate::shared_metadata::replication::coordinator::validate_replay_cursor_against_floor(
                "shared", 1, 4, 4, target,
            ),
            Err(crate::engine::MetaError::RebootstrapRequired { .. })
        ));

        // Nothing is left to prune: no fabricated progress.
        assert_eq!(
            block_on(prune_event_log_fenced(
                adapter.as_ref(),
                adapter.as_ref(),
                1,
                16,
                &ClientCapabilities::current(),
                &epoch,
                ctx,
            ))
            .expect("idle prune"),
            None
        );
    }

    #[test]
    fn prune_respects_retained_snapshot_sources_and_partial_steps() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        publish_batches(&adapter, &session, 5);
        checkpoint_at_head(&adapter, &session);
        adapter.state.lock().expect("state").snapshot_source_floor = Some(3);
        let epoch = AtomicU64::new(UNKNOWN_MAINTENANCE_EPOCH);
        let prune = |max_batches| {
            block_on(prune_event_log_fenced(
                adapter.as_ref(),
                adapter.as_ref(),
                1,
                max_batches,
                &ClientCapabilities::current(),
                &epoch,
                ctx,
            ))
        };

        let first = prune(2).expect("first step").expect("eligible");
        assert_eq!(first.safe_target_floor, 3);
        assert_eq!(first.new_prune_floor, 2);
        assert!(first.more_remaining);
        let second = prune(2).expect("second step").expect("eligible");
        assert_eq!(second.new_prune_floor, 3);
        assert!(!second.more_remaining);
        assert_eq!(
            prune(2).expect("retained source blocks further pruning"),
            None
        );

        // The snapshot-retained batches stay replayable from the floor.
        let page = block_on(adapter.read_event_page(
            &ReplayPageRequest {
                volume_id: 1,
                after_version: 3,
                target_version: 5,
                max_batches: 16,
                max_response_bytes: 1 << 20,
            },
            &ctx(),
        ))
        .expect("retained tail replays");
        assert_eq!(page.first_batch_version, Some(4));
        assert_eq!(page.last_batch_version, Some(5));
    }

    #[test]
    fn stale_maintenance_epoch_refreshes_once_and_refusals_delete_nothing() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        publish_batches(&adapter, &session, 2);
        checkpoint_at_head(&adapter, &session);
        let current = current_epoch(&adapter);

        // A cached epoch from before a cutover is refreshed once, then succeeds.
        let epoch = AtomicU64::new(current - 1);
        let pruned = block_on(prune_event_log_fenced(
            adapter.as_ref(),
            adapter.as_ref(),
            1,
            16,
            &ClientCapabilities::current(),
            &epoch,
            ctx,
        ))
        .expect("refreshed fence")
        .expect("eligible");
        assert_eq!(pruned.new_prune_floor, 2);
        assert_eq!(epoch.load(Ordering::Acquire), current);

        // A policy requiring a capability this actor lacks refuses pruning.
        publish_batches(&adapter, &session, 2);
        checkpoint_at_head(&adapter, &session);
        adapter
            .state
            .lock()
            .expect("state")
            .policy
            .as_mut()
            .expect("policy")
            .requirements
            .maintain
            .insert("future_gc_v9".to_owned());
        let events_before = adapter.state.lock().expect("state").events.len();
        let error = block_on(prune_event_log_fenced(
            adapter.as_ref(),
            adapter.as_ref(),
            1,
            16,
            &ClientCapabilities::current(),
            &epoch,
            ctx,
        ))
        .expect_err("missing capability must refuse");
        assert!(matches!(
            error,
            SharedMetadataError::MaintenanceFenced(
                MaintenanceFenceReason::CapabilityMissing { .. }
            )
        ));
        let state = adapter.state.lock().expect("state");
        assert_eq!(state.events.len(), events_before);
        assert_eq!(state.prune_floor, 2);
    }

    #[test]
    fn persistent_stale_maintenance_epoch_retries_once_then_fails_typed() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        publish_batches(&adapter, &session, 2);
        checkpoint_at_head(&adapter, &session);
        {
            let mut state = adapter.state.lock().expect("state");
            state.force_stale_prune = true;
            state.prune_calls = 0;
            state.protocol_reads = 0;
        }
        let epoch = AtomicU64::new(current_epoch(&adapter));
        let error = block_on(prune_event_log_fenced(
            adapter.as_ref(),
            adapter.as_ref(),
            1,
            16,
            &ClientCapabilities::current(),
            &epoch,
            ctx,
        ))
        .expect_err("a persistently stale epoch must fail");
        assert!(matches!(
            error,
            SharedMetadataError::MaintenanceFenced(MaintenanceFenceReason::PolicyEpochStale { .. })
        ));
        let state = adapter.state.lock().expect("state");
        assert_eq!(state.prune_calls, 2, "one retry after the stale epoch");
        assert_eq!(state.protocol_reads, 1, "one policy re-read");
        assert_eq!(state.prune_floor, 0, "nothing deleted");
    }

    #[test]
    fn missing_volume_protocol_is_quiet_when_idle_and_refuses_deletion() {
        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let session = managed_session(&adapter);
        publish_batches(&adapter, &session, 2);
        adapter.state.lock().expect("state").policy = None;
        let epoch = AtomicU64::new(UNKNOWN_MAINTENANCE_EPOCH);
        let prune = || {
            block_on(prune_event_log_fenced(
                adapter.as_ref(),
                adapter.as_ref(),
                1,
                16,
                &ClientCapabilities::current(),
                &epoch,
                ctx,
            ))
        };

        // No checkpoint yet: nothing to prune, so no policy error.
        assert_eq!(prune().expect("idle prune is quiet"), None);
        // Restore the policy only to publish the checkpoint, then remove it.
        adapter.state.lock().expect("state").policy = Some(VolumeProtocol::baseline());
        checkpoint_at_head(&adapter, &session);
        adapter.state.lock().expect("state").policy = None;
        let events_before = adapter.state.lock().expect("state").events.len();
        let error = prune().expect_err("deletion without a policy row must refuse");
        assert!(matches!(
            error,
            SharedMetadataError::ProtocolRejected(ProtocolRejection::Missing)
        ));
        assert_eq!(epoch.load(Ordering::Acquire), UNKNOWN_MAINTENANCE_EPOCH);
        let state = adapter.state.lock().expect("state");
        assert_eq!(state.events.len(), events_before);
        assert_eq!(state.prune_floor, 0);
    }

    #[test]
    fn backend_without_maintenance_fencing_fails_closed() {
        let profile = SharedBackendProfile::new(
            "partial",
            SharedBackendPrimitive::ALL_REQUIRED_FOR_RW
                .into_iter()
                .filter(|primitive| {
                    *primitive != SharedBackendPrimitive::ServerSideMaintenanceFencing
                }),
        );
        let adapter = InMemorySharedMetadataAdapter::new(profile);
        adapter.state.lock().expect("state").policy = Some(VolumeProtocol::baseline());
        let epoch = AtomicU64::new(UNKNOWN_MAINTENANCE_EPOCH);
        let error = block_on(prune_event_log_fenced(
            &adapter,
            &adapter,
            1,
            16,
            &ClientCapabilities::current(),
            &epoch,
            ctx,
        ))
        .expect_err("unsupported primitive");
        assert!(matches!(
            error,
            SharedMetadataError::UnsupportedCapability { .. }
        ));
    }
}

mod coordination_tests {
    use std::collections::VecDeque;
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
    use std::sync::{Arc, Mutex as StdMutex};
    use std::time::{Duration, Instant};

    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::engine::{MetaFormat, SharedS3CredentialsObserver};
    use crate::redb_engine::RedbMetaEngine;
    use crate::shared_metadata::coordination::file_locks::{
        FileLockLeaseCoordinator, is_file_lock_owner_fenced,
    };
    use crate::shared_metadata::coordination::notifications::{
        FileLockNotificationHooks, FileLockNotificationLoopConfig, MetadataNotificationHooks,
        MetadataNotificationLoopConfig, NotificationBackoffPolicy, NotificationControl,
        run_file_lock_notification_loop, run_metadata_notification_loop,
    };
    use crate::shared_metadata::coordination::workers::{
        BackgroundWorkerKind, BackgroundWorkerRegistry,
    };
    use crate::shared_metadata::replication::s3_credentials::apply_shared_s3_format_info;
    use crate::trash::MetaVolumeSettings;

    fn ctx() -> RemoteCallContext {
        RemoteCallContext::with_timeout(Duration::from_secs(5), CancellationToken::new())
    }

    fn block_on<F: std::future::Future>(future: F) -> F::Output {
        tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("build test tokio runtime")
            .block_on(future)
    }

    #[test]
    fn file_lock_contention_expiry_takeover_and_stale_owner_fencing_across_two_clients() {
        let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
        let client_a = FileLockLeaseCoordinator::new();
        let client_b = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(10);
        let ino = 77;

        block_on(async {
            // Client A acquires exclusive lock -> generation 1.
            let acq_a = client_a
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-a",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("client A acquire");
            let lease_a1 = match acq_a {
                FileLockLeaseAcquireOutcome::Acquired(lease) => lease,
                other => panic!("expected Acquired, got {other:?}"),
            };
            assert_eq!(lease_a1.generation, 1);

            // Client B is blocked while Client A's lease is live and caches the conflict.
            let blocked_b = client_b
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-b",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("client B acquire");
            assert!(matches!(
                blocked_b,
                FileLockLeaseAcquireOutcome::Blocked(ref lease) if lease.generation == 1
            ));
            assert!(client_b.cache().cached_inodes().contains(&ino));

            // Client A renews -> generation 2.
            let renew_a = client_a
                .renew(&adapter, 1, ino, "client-a", ttl, &ctx())
                .await
                .expect("client A renew");
            let lease_a2 = match renew_a {
                FileLockLeaseRenewOutcome::Renewed(lease) => lease,
                other => panic!("expected Renewed, got {other:?}"),
            };
            assert_eq!(lease_a2.generation, 2);

            // Advance virtual clock past Client A's expiry; Client B takes over with generation 3.
            adapter.state.lock().expect("state").clock_offset_ms += 15_000;
            let takeover_b = client_b
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-b",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("client B takeover");
            let lease_b = match takeover_b {
                FileLockLeaseAcquireOutcome::Acquired(lease) => lease,
                other => panic!("expected Acquired after expiry, got {other:?}"),
            };
            assert_eq!(lease_b.generation, 3);
            assert!(
                lease_b.generation > lease_a2.generation,
                "generation must be strictly monotonic across expiry takeover"
            );

            // Stale Client A is fenced and rejected on renew and release.
            let now_ms = Timestamp::now().as_millisecond()
                + adapter.state.lock().expect("state").clock_offset_ms;
            assert!(is_file_lock_owner_fenced(
                Some(&lease_b),
                "client-a",
                lease_a2.generation,
                now_ms
            ));
            let stale_renew = client_a
                .renew(&adapter, 1, ino, "client-a", ttl, &ctx())
                .await
                .expect("stale client A renew");
            assert!(matches!(
                stale_renew,
                FileLockLeaseRenewOutcome::Lost(Some(ref current))
                    if current.exclusive_owner.as_deref() == Some("client-b")
                        && current.generation == 3
            ));
            assert_eq!(
                client_a.held().generation(ino),
                0,
                "lost lease must be removed from Client A's held tracker"
            );

            // Stale Client A cannot release Client B's lease.
            let stale_release = client_a
                .release(&adapter, 1, ino, "client-a", &ctx())
                .await
                .expect("stale client A release");
            assert!(matches!(
                stale_release,
                FileLockLeaseReleaseOutcome::NotHeld(Some(ref current))
                    if current.exclusive_owner.as_deref() == Some("client-b")
            ));

            // Client B still owns the lease and can release it cleanly.
            let release_b = client_b
                .release(&adapter, 1, ino, "client-b", &ctx())
                .await
                .expect("client B release");
            assert!(matches!(
                release_b,
                FileLockLeaseReleaseOutcome::Released(None)
            ));
        });
    }

    #[test]
    fn file_lock_shared_coexistence_upgrade_downgrade_and_partial_release() {
        let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
        let client_a = FileLockLeaseCoordinator::new();
        let client_b = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(10);
        let ino = 88;

        block_on(async {
            // Both clients acquire Shared locks concurrently.
            let a_shared = match client_a
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-a",
                    HardLockKind::Shared,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("a shared")
            {
                FileLockLeaseAcquireOutcome::Acquired(lease) => lease,
                other => panic!("expected Acquired, got {other:?}"),
            };
            let b_shared = match client_b
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-b",
                    HardLockKind::Shared,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("b shared")
            {
                FileLockLeaseAcquireOutcome::Acquired(lease) => lease,
                other => panic!("expected Acquired, got {other:?}"),
            };
            assert_eq!(a_shared.generation, 1);
            assert_eq!(b_shared.generation, 2);
            assert_eq!(b_shared.shared_owners.len(), 2);

            // Client A can still renew its shared lock even after Client B bumped generation.
            let a_renew = client_a
                .renew(&adapter, 1, ino, "client-a", ttl, &ctx())
                .await
                .expect("a shared renew");
            assert!(matches!(
                a_renew,
                FileLockLeaseRenewOutcome::Renewed(ref lease) if lease.generation == 3
            ));

            // Upgrade to Exclusive is blocked while Client B still holds Shared.
            let blocked = client_a
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-a",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("a exclusive upgrade attempt");
            assert!(matches!(blocked, FileLockLeaseAcquireOutcome::Blocked(_)));

            // Client B releases -> Client A remains sole shared holder.
            let b_rel = client_b
                .release(&adapter, 1, ino, "client-b", &ctx())
                .await
                .expect("b release");
            assert!(matches!(
                b_rel,
                FileLockLeaseReleaseOutcome::Released(Some(ref lease))
                    if lease.shared_owners == BTreeSet::from(["client-a".to_owned()])
            ));

            // Sole holder upgrades to Exclusive, then downgrades back to Shared.
            let upgraded = client_a
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-a",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("a exclusive upgrade");
            assert!(matches!(
                upgraded,
                FileLockLeaseAcquireOutcome::Acquired(ref lease)
                    if lease.kind == HardLockKind::Exclusive
            ));
            let downgraded = client_a
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-a",
                    HardLockKind::Shared,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("a shared downgrade");
            assert!(matches!(
                downgraded,
                FileLockLeaseAcquireOutcome::Acquired(ref lease)
                    if lease.kind == HardLockKind::Shared
            ));
        });
    }

    #[test]
    fn file_lock_failed_release_stops_renewal_and_allows_peer_after_expiry() {
        let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
        let client = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(100);
        let ino = 93;
        block_on(async {
            let kind = HardLockKind::Exclusive;
            assert!(matches!(
                client
                    .acquire(&adapter, 1, ino, "a", kind, ttl, &ctx())
                    .await,
                Ok(FileLockLeaseAcquireOutcome::Acquired(_))
            ));
            let cancel = CancellationToken::new();
            cancel.cancel();
            let cancelled = RemoteCallContext::with_timeout(ttl, cancel);
            assert!(matches!(
                client.release(&adapter, 1, ino, "a", &cancelled).await,
                Err(SharedMetadataError::Cancelled { .. })
            ));
            assert!(matches!(
                adapter
                    .acquire_file_lock(1, ino, "b", kind, ttl, &ctx())
                    .await,
                Ok(FileLockLeaseAcquireOutcome::Blocked(_))
            ));

            // Run the renewal sweep before expiry, then cross the original TTL.
            adapter.state.lock().expect("state").clock_offset_ms = 60_000;
            let due = client
                .held()
                .due_renewals(Instant::now() + Duration::from_secs(60));
            for &(inode, lease_ttl, _) in &due {
                client
                    .renew(&adapter, 1, inode, "a", lease_ttl, &ctx())
                    .await
                    .expect("renew");
            }
            adapter.state.lock().expect("state").clock_offset_ms = 110_000;
            assert!(matches!(
                adapter
                    .acquire_file_lock(1, ino, "b", kind, ttl, &ctx())
                    .await,
                Ok(FileLockLeaseAcquireOutcome::Acquired(_))
            ));
            assert!(due.is_empty());
        });
    }

    #[test]
    fn file_lock_due_renewal_sweep_updates_generation_and_forgets_lost_lease() {
        let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
        let client_a = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(10);
        let ino_kept = 91;
        let ino_lost = 92;

        block_on(async {
            client_a
                .acquire(
                    &adapter,
                    1,
                    ino_kept,
                    "client-a",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("acquire kept");
            client_a
                .acquire(
                    &adapter,
                    1,
                    ino_lost,
                    "client-a",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("acquire lost");

            // Simulate peer takeover of `ino_lost` on the backend.
            adapter
                .state
                .lock()
                .expect("state")
                .file_locks
                .remove(&ino_lost);

            let future_now = Instant::now() + Duration::from_secs(6);
            for (ino, lease_ttl, _) in client_a.held().due_renewals(future_now) {
                client_a
                    .renew(&adapter, 1, ino, "client-a", lease_ttl, &ctx())
                    .await
                    .expect("renew");
            }

            assert_eq!(client_a.held().generation(ino_kept), 2);
            assert_eq!(client_a.held().generation(ino_lost), 0);
        });
    }

    #[test]
    fn stale_lost_renew_does_not_forget_newer_same_client_generation() {
        let client_a = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(10);
        let ino = 93;
        let now = Instant::now();

        // The renew worker read generation 1, then a same-client upgrade advanced to 2
        // before the stale renew came back as `Lost`.
        client_a.held().remember(ino, ttl, 1, now);
        client_a.held().remember(ino, ttl, 2, now);
        client_a.record_renew(ino, &FileLockLeaseRenewOutcome::Lost(None), ttl, 1, now);
        assert_eq!(client_a.held().generation(ino), 2);

        client_a.record_renew(ino, &FileLockLeaseRenewOutcome::Lost(None), ttl, 2, now);
        assert_eq!(client_a.held().generation(ino), 0);
    }

    #[test]
    fn exclusive_renew_retry_after_committed_timeout_stays_idempotent() {
        let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
        let client_a = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(10);
        let ino = 94;

        block_on(async {
            client_a
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-a",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("acquire");
            let stale_generation = client_a.held().generation(ino);
            // The backend committed a renew whose reply never reached the client.
            adapter
                .renew_file_lock(1, ino, "client-a", stale_generation, ttl, &ctx())
                .await
                .expect("committed renew");

            let retried = client_a
                .renew(&adapter, 1, ino, "client-a", ttl, &ctx())
                .await
                .expect("retried renew");
            assert!(matches!(retried, FileLockLeaseRenewOutcome::Renewed(_)));
            assert!(client_a.held().generation(ino) > stale_generation);

            // A peer still cannot renew with any generation.
            let peer = adapter
                .renew_file_lock(1, ino, "client-b", u64::MAX, ttl, &ctx())
                .await
                .expect("peer renew");
            assert!(matches!(peer, FileLockLeaseRenewOutcome::Lost(_)));
        });
    }

    #[test]
    fn late_renewed_reply_does_not_rewind_or_resurrect_held_lease() {
        let client_a = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(10);
        let ino = 95;
        let now = Instant::now();
        let lease = |generation| FileLockLease {
            ino,
            kind: HardLockKind::Exclusive,
            exclusive_owner: Some("client-a".to_string()),
            shared_owners: Default::default(),
            lease_expires_at_unix_ms: i64::MAX,
            generation,
        };

        client_a.held().remember(ino, ttl, 3, now);
        client_a.record_renew(
            ino,
            &FileLockLeaseRenewOutcome::Renewed(lease(2)),
            ttl,
            1,
            now,
        );
        assert_eq!(client_a.held().generation(ino), 3);

        client_a.held().forget(ino);
        client_a.record_renew(
            ino,
            &FileLockLeaseRenewOutcome::Renewed(lease(4)),
            ttl,
            3,
            now,
        );
        assert_eq!(client_a.held().generation(ino), 0);
    }

    /// Scripted notification port that can inject stream errors, silent drops,
    /// and reconnect events deterministically.
    enum ScriptedStep {
        Yield(ChangeNotification),
        IdleThenError,
        AccessDenied,
        WaitCancelled,
    }

    struct ScriptedNotificationPort {
        sessions: StdMutex<VecDeque<VecDeque<ScriptedStep>>>,
        subscribe_calls: AtomicUsize,
    }

    impl ScriptedNotificationPort {
        fn new(sessions: Vec<Vec<ScriptedStep>>) -> Self {
            Self {
                sessions: StdMutex::new(sessions.into_iter().map(VecDeque::from).collect()),
                subscribe_calls: AtomicUsize::new(0),
            }
        }
    }

    struct ScriptedSubscription {
        steps: VecDeque<ScriptedStep>,
    }

    impl SharedChangeSubscription for ScriptedSubscription {
        fn next_notification<'a>(
            &'a mut self,
            ctx: &'a RemoteCallContext,
        ) -> SharedMetadataFuture<'a, ChangeNotification> {
            Box::pin(async move {
                ctx.check("next_notification")?;
                match self.steps.pop_front() {
                    Some(ScriptedStep::Yield(notification)) => Ok(notification),
                    Some(ScriptedStep::AccessDenied) => {
                        Err(SharedMetadataError::ControllerAccessDenied)
                    }
                    Some(ScriptedStep::IdleThenError) => Err(SharedMetadataError::Unavailable {
                        operation: "next_notification",
                        detail: RedactedBackendMessage::new("simulated connection drop"),
                    }),
                    Some(ScriptedStep::WaitCancelled) | None => {
                        tokio::select! {
                            biased;
                            () = ctx.cancel.cancelled() => Err(SharedMetadataError::Cancelled {
                                operation: "next_notification",
                                cause: ctx.cancel_cause,
                            }),
                            () = tokio::time::sleep_until(ctx.deadline.into()) => Err(SharedMetadataError::DeadlineExceeded {
                                operation: "next_notification",
                                detail: RedactedBackendMessage::new("idle poll elapsed"),
                            }),
                        }
                    }
                }
            })
        }
    }

    impl SharedChangeNotificationPort for ScriptedNotificationPort {
        fn subscribe<'a>(
            &'a self,
            _volume_id: i64,
            _scope: ChangeNotificationScope,
            ctx: &'a RemoteCallContext,
        ) -> SharedMetadataFuture<'a, Box<dyn SharedChangeSubscription>> {
            Box::pin(async move {
                ctx.check("subscribe")?;
                self.subscribe_calls.fetch_add(1, Ordering::AcqRel);
                let steps = self
                    .sessions
                    .lock()
                    .expect("sessions")
                    .pop_front()
                    .unwrap_or_default();
                if matches!(steps.front(), Some(ScriptedStep::AccessDenied)) {
                    return Err(SharedMetadataError::ControllerAccessDenied);
                }
                Ok(Box::new(ScriptedSubscription { steps }) as Box<dyn SharedChangeSubscription>)
            })
        }
    }

    #[test]
    fn mount_access_notifications_retry_after_denied_subscription() {
        #[derive(Default)]
        struct Hooks {
            reconnects: AtomicUsize,
        }

        impl MetadataNotificationHooks for Hooks {
            fn is_alive(&self) -> bool {
                true
            }
            fn on_reconnect_attempt(&self) {
                self.reconnects.fetch_add(1, Ordering::Relaxed);
            }
            fn on_notification_received(&self) {
                unreachable!()
            }
            fn reconcile_metadata(&self, _: bool) -> Result<NotificationControl, ()> {
                Ok(if self.reconnects.load(Ordering::Relaxed) == 0 {
                    NotificationControl::Continue
                } else {
                    NotificationControl::Stop
                })
            }
        }

        for step in [ScriptedStep::IdleThenError, ScriptedStep::AccessDenied] {
            let port = ScriptedNotificationPort::new(vec![vec![step], vec![]]);
            let hooks = Hooks::default();
            block_on(run_metadata_notification_loop(
                &port,
                MetadataNotificationLoopConfig {
                    volume_id: 1,
                    connect_timeout: Duration::from_secs(1),
                    idle_poll_interval: Duration::from_secs(1),
                    backoff: NotificationBackoffPolicy {
                        min_delay: Duration::ZERO,
                        max_delay: Duration::ZERO,
                    },
                },
                &AtomicBool::new(false),
                &CancellationToken::new(),
                &hooks,
            ));
            assert_eq!(hooks.reconnects.load(Ordering::Relaxed), 1);
            assert_eq!(port.subscribe_calls.load(Ordering::Relaxed), 2);
        }
    }

    #[test]
    fn file_lock_notification_loss_reconciled_by_safety_refresh_poll() {
        let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
        let client_b = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(30);
        let ino = 101;

        block_on(async {
            // Client A holds the lock; Client B observes conflict and caches it.
            adapter
                .acquire_file_lock(1, ino, "client-a", HardLockKind::Exclusive, ttl, &ctx())
                .await
                .expect("a acquire");
            let blocked = client_b
                .acquire(
                    &adapter,
                    1,
                    ino,
                    "client-b",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("b blocked");
            assert!(matches!(blocked, FileLockLeaseAcquireOutcome::Blocked(_)));
            assert!(
                client_b
                    .cache()
                    .get_live(ino, Timestamp::now().as_millisecond())
                    .is_some()
            );

            // Client A releases, but the notification hint is silently lost (scripted stream yields nothing).
            adapter
                .release_file_lock(1, ino, "client-a", &ctx())
                .await
                .expect("a release");

            let notify_port =
                ScriptedNotificationPort::new(vec![vec![ScriptedStep::WaitCancelled]]);
            let shutdown = Arc::new(AtomicBool::new(false));
            let cancel = CancellationToken::new();

            struct SimpleHooks;
            impl FileLockNotificationHooks for SimpleHooks {
                fn is_alive(&self) -> bool {
                    true
                }
                fn can_refresh(&self) -> bool {
                    true
                }
            }

            let cancel_stop = cancel.clone();
            let cache_ref = client_b.cache();
            let config = FileLockNotificationLoopConfig {
                volume_id: 1,
                connect_timeout: Duration::from_secs(1),
                read_timeout: Duration::from_secs(1),
                idle_poll_interval: Duration::from_millis(5),
                safety_refresh_interval: Duration::from_millis(10),
                backoff: NotificationBackoffPolicy {
                    min_delay: Duration::from_millis(5),
                    max_delay: Duration::from_millis(20),
                },
            };

            tokio::join!(
                run_file_lock_notification_loop(
                    &notify_port,
                    &adapter,
                    cache_ref,
                    config,
                    shutdown.as_ref(),
                    &cancel,
                    &SimpleHooks,
                ),
                async move {
                    let deadline = Instant::now() + Duration::from_secs(2);
                    while cache_ref
                        .get_live(ino, Timestamp::now().as_millisecond())
                        .is_some()
                    {
                        assert!(
                            Instant::now() < deadline,
                            "periodic safety refresh must clear stale cached lock after dropped notification"
                        );
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    cancel_stop.cancel();
                }
            );

            assert!(
                client_b
                    .cache()
                    .get_live(ino, Timestamp::now().as_millisecond())
                    .is_none(),
                "fallback safety refresh must reconcile lost release notification"
            );
        });
    }

    #[test]
    fn targeted_file_lock_hints_do_not_starve_safety_sweep() {
        let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
        let client_b = FileLockLeaseCoordinator::new();
        let ttl = Duration::from_secs(30);
        let (stale_ino, hinted_ino) = (111, 112);

        block_on(async {
            adapter
                .acquire_file_lock(
                    1,
                    stale_ino,
                    "client-a",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("a acquire");
            client_b
                .acquire(
                    &adapter,
                    1,
                    stale_ino,
                    "client-b",
                    HardLockKind::Exclusive,
                    ttl,
                    &ctx(),
                )
                .await
                .expect("b blocked");
            // The release hint for `stale_ino` is lost; only a hint for another inode arrives.
            adapter
                .release_file_lock(1, stale_ino, "client-a", &ctx())
                .await
                .expect("a release");

            let notify_port = ScriptedNotificationPort::new(vec![vec![
                ScriptedStep::Yield(ChangeNotification {
                    volume_id: 1,
                    kind: ChangeNotificationKind::FileLockChanged {
                        ino: Some(hinted_ino),
                    },
                }),
                ScriptedStep::WaitCancelled,
            ]]);
            let shutdown = AtomicBool::new(false);
            let cancel = CancellationToken::new();

            struct SimpleHooks;
            impl FileLockNotificationHooks for SimpleHooks {
                fn is_alive(&self) -> bool {
                    true
                }
                fn can_refresh(&self) -> bool {
                    true
                }
            }

            let cancel_stop = cancel.clone();
            let cache_ref = client_b.cache();
            let config = FileLockNotificationLoopConfig {
                volume_id: 1,
                connect_timeout: Duration::from_secs(1),
                read_timeout: Duration::from_secs(1),
                // Idle polls never elapse during the test: only the hint path can sweep.
                idle_poll_interval: Duration::from_secs(60),
                safety_refresh_interval: Duration::ZERO,
                backoff: NotificationBackoffPolicy {
                    min_delay: Duration::from_millis(5),
                    max_delay: Duration::from_millis(20),
                },
            };

            tokio::join!(
                run_file_lock_notification_loop(
                    &notify_port,
                    &adapter,
                    cache_ref,
                    config,
                    &shutdown,
                    &cancel,
                    &SimpleHooks,
                ),
                async move {
                    let deadline = Instant::now() + Duration::from_secs(2);
                    while cache_ref
                        .get_live(stale_ino, Timestamp::now().as_millisecond())
                        .is_some()
                    {
                        assert!(
                            Instant::now() < deadline,
                            "a due safety sweep must run after a targeted hint"
                        );
                        tokio::time::sleep(Duration::from_millis(5)).await;
                    }
                    cancel_stop.cancel();
                }
            );
        });
    }

    #[test]
    fn metadata_notification_reconnect_triggers_safety_refresh_and_converges_volume_settings_and_s3_observer()
     {
        let dir = studiofs_test_support::workspace_target_tempdir("lease-notify-");
        let local = RedbMetaEngine::open(dir.path().join("meta.redb")).expect("open local redb");
        let initial_format = FormatInfo::new(
            "vol-lease-notify".to_owned(),
            "00000000-0000-0000-0000-000000001037".to_owned(),
            crate::schema::FormatInfoDataStore {
                endpoint: "http://old.example:9000".to_owned(),
                bucket: "bucket".to_owned(),
                access_key: "ak-old".to_owned(),
                secret_key: "sk-old".to_owned(),
                region: "us-east-1".to_owned(),
            },
            4,
        )
        .expect("build initial format");
        local
            .set_format_info(&initial_format)
            .expect("seed initial format");

        let observed_creds: Arc<StdMutex<Vec<(String, String)>>> =
            Arc::new(StdMutex::new(Vec::new()));
        let observed_clone = Arc::clone(&observed_creds);
        let observer: StdMutex<Option<SharedS3CredentialsObserver>> =
            StdMutex::new(Some(Arc::new(move |ak: &str, sk: &str| {
                observed_clone
                    .lock()
                    .expect("creds")
                    .push((ak.to_owned(), sk.to_owned()));
            })));

        // Session 1: drops immediately with stream error (triggers reconnect).
        // Session 2: delivers one MetadataChanged hint and one explicit Reconnected hint.
        let notify_port = ScriptedNotificationPort::new(vec![
            vec![ScriptedStep::IdleThenError],
            vec![
                ScriptedStep::Yield(ChangeNotification {
                    volume_id: 1,
                    kind: ChangeNotificationKind::MetadataChanged {
                        observed_version: Some(2),
                    },
                }),
                ScriptedStep::Yield(ChangeNotification {
                    volume_id: 1,
                    kind: ChangeNotificationKind::Reconnected,
                }),
                ScriptedStep::WaitCancelled,
            ],
        ]);

        let shutdown = Arc::new(AtomicBool::new(false));
        let cancel = CancellationToken::new();
        let reconnect_attempts = Arc::new(AtomicUsize::new(0));
        let notifications_received = Arc::new(AtomicUsize::new(0));
        let safety_refreshes = Arc::new(AtomicUsize::new(0));

        struct TestMetaHooks<'a> {
            local: &'a RedbMetaEngine,
            observer: &'a StdMutex<Option<SharedS3CredentialsObserver>>,
            rotated_format: FormatInfo,
            reconnect_attempts: Arc<AtomicUsize>,
            notifications_received: Arc<AtomicUsize>,
            safety_refreshes: Arc<AtomicUsize>,
            cancel: CancellationToken,
        }

        impl MetadataNotificationHooks for TestMetaHooks<'_> {
            fn is_alive(&self) -> bool {
                true
            }
            fn on_reconnect_attempt(&self) {
                self.reconnect_attempts.fetch_add(1, Ordering::AcqRel);
            }
            fn on_notification_received(&self) {
                self.notifications_received.fetch_add(1, Ordering::AcqRel);
            }
            fn reconcile_metadata(
                &self,
                from_notification: bool,
            ) -> Result<NotificationControl, ()> {
                if from_notification {
                    // Notification-driven replay converges VolumeSettings (trash_days / quota).
                    self.local
                        .compare_and_set_trash_days(0, 14)
                        .map_err(|_| ())?;
                } else {
                    let count = self.safety_refreshes.fetch_add(1, Ordering::AcqRel) + 1;
                    // Fallback / safety refresh converges umeta S3 credentials via observer.
                    apply_shared_s3_format_info(
                        self.local,
                        Some(self.rotated_format.clone()),
                        self.observer,
                    )
                    .map_err(|_| ())?;
                    // Stop once the explicit Reconnected safety refresh (3rd safety refresh) runs.
                    if count >= 3 {
                        self.cancel.cancel();
                        return Ok(NotificationControl::Stop);
                    }
                }
                Ok(NotificationControl::Continue)
            }
        }

        let mut rotated_format = initial_format.clone();
        rotated_format.access_key = "ak-new".to_owned();
        rotated_format.secret_key = "sk-new".to_owned();

        let hooks = TestMetaHooks {
            local: &local,
            observer: &observer,
            rotated_format,
            reconnect_attempts: Arc::clone(&reconnect_attempts),
            notifications_received: Arc::clone(&notifications_received),
            safety_refreshes: Arc::clone(&safety_refreshes),
            cancel: cancel.clone(),
        };

        let config = MetadataNotificationLoopConfig {
            volume_id: 1,
            connect_timeout: Duration::from_secs(1),
            idle_poll_interval: Duration::from_millis(5),
            backoff: NotificationBackoffPolicy {
                min_delay: Duration::from_millis(5),
                max_delay: Duration::from_millis(20),
            },
        };

        block_on(run_metadata_notification_loop(
            &notify_port,
            config,
            shutdown.as_ref(),
            &cancel,
            &hooks,
        ));

        assert_eq!(notify_port.subscribe_calls.load(Ordering::Acquire), 2);
        assert_eq!(reconnect_attempts.load(Ordering::Acquire), 1);
        assert_eq!(notifications_received.load(Ordering::Acquire), 1);
        assert_eq!(safety_refreshes.load(Ordering::Acquire), 3);
        assert_eq!(local.volume_settings().expect("settings").trash.days(), 14);
        assert_eq!(
            *observed_creds.lock().expect("creds"),
            vec![("ak-new".to_owned(), "sk-new".to_owned())]
        );
    }

    #[test]
    fn janitor_lock_port_enforces_single_flight_fencing_and_fails_closed_without_capability() {
        let adapter = InMemorySharedMetadataAdapter::new(SharedBackendProfile::postgres_baseline());
        let ttl = Duration::from_secs(30);

        block_on(async {
            let lease_a = adapter
                .try_acquire_janitor_lock(1, "janitor-a", ttl, &ctx())
                .await
                .expect("acquire a")
                .expect("janitor a gets lock");
            assert_eq!(lease_a.fencing_token, 1);

            // Contention while live.
            assert!(
                adapter
                    .try_acquire_janitor_lock(1, "janitor-b", ttl, &ctx())
                    .await
                    .expect("contend b")
                    .is_none()
            );

            // Advance clock past TTL; janitor-b takes over with monotonic fencing token 2.
            adapter.state.lock().expect("state").clock_offset_ms += 40_000;
            let lease_b = adapter
                .try_acquire_janitor_lock(1, "janitor-b", ttl, &ctx())
                .await
                .expect("takeover b")
                .expect("janitor b takes over");
            assert_eq!(lease_b.fencing_token, 2);

            // Stale janitor-a cannot renew or release janitor-b's lease.
            assert!(
                adapter
                    .renew_janitor_lock(1, &lease_a, ttl, &ctx())
                    .await
                    .expect("stale renew")
                    .is_none()
            );
            assert!(
                !adapter
                    .release_janitor_lock(1, &lease_a, &ctx())
                    .await
                    .expect("stale release")
            );

            // Active janitor-b renews and releases cleanly.
            let renewed_b = adapter
                .renew_janitor_lock(1, &lease_b, ttl, &ctx())
                .await
                .expect("renew b")
                .expect("active b renews");
            assert_eq!(renewed_b.fencing_token, 2);
            assert!(
                adapter
                    .release_janitor_lock(1, &renewed_b, &ctx())
                    .await
                    .expect("release b")
            );
        });

        // Fail closed when LeaseTtlWithFencingTokens primitive is absent.
        let no_lease_profile = SharedBackendProfile::new(
            "no-leases",
            SharedBackendPrimitive::ALL_REQUIRED_FOR_RW
                .into_iter()
                .filter(|p| *p != SharedBackendPrimitive::LeaseTtlWithFencingTokens),
        );
        let limited = InMemorySharedMetadataAdapter::new(no_lease_profile);
        let err = block_on(limited.try_acquire_janitor_lock(1, "janitor-a", ttl, &ctx()))
            .expect_err("must fail closed without LeaseTtlWithFencingTokens");
        assert!(matches!(
            err,
            SharedMetadataError::UnsupportedCapability {
                primitive: SharedBackendPrimitive::LeaseTtlWithFencingTokens,
                ..
            }
        ));
    }

    #[test]
    fn background_worker_registry_lifecycle_start_idempotency_and_bounded_shutdown() {
        let registry = BackgroundWorkerRegistry::new();
        let shutdown = registry.poll_shutdown();
        let cancel = registry.lock_notify_cancel();
        let exited = Arc::new(AtomicBool::new(false));
        let exited_worker = Arc::clone(&exited);

        let handle = std::thread::spawn(move || {
            while !shutdown.load(Ordering::Acquire) && !cancel.is_cancelled() {
                std::thread::sleep(Duration::from_millis(2));
            }
            exited_worker.store(true, Ordering::Release);
        });
        registry
            .install_handle(BackgroundWorkerKind::LockNotify, handle)
            .expect("install first handle");
        assert!(registry.has_handle(BackgroundWorkerKind::LockNotify));

        // Duplicate install for same slot is rejected and does not leak the handle.
        let dup = std::thread::spawn(|| {});
        assert!(
            registry
                .install_handle(BackgroundWorkerKind::LockNotify, dup)
                .is_err()
        );

        // Bounded shutdown signals cancellation and joins the worker.
        registry
            .shutdown(Duration::from_secs(2))
            .expect("bounded shutdown joins cleanly");
        assert!(exited.load(Ordering::Acquire));
        assert!(!registry.has_handle(BackgroundWorkerKind::LockNotify));

        // Installing after shutdown is rejected.
        let late = std::thread::spawn(|| {});
        assert!(
            registry
                .install_handle(BackgroundWorkerKind::LockRenew, late)
                .is_err()
        );
    }

    #[test]
    fn coordination_modules_contain_no_postgres_or_sql() {
        let sources = [
            ("coordination.rs", include_str!("coordination.rs")),
            (
                "coordination/leases.rs",
                include_str!("coordination/leases.rs"),
            ),
            (
                "coordination/file_locks.rs",
                include_str!("coordination/file_locks.rs"),
            ),
            (
                "coordination/notifications.rs",
                include_str!("coordination/notifications.rs"),
            ),
            (
                "coordination/workers.rs",
                include_str!("coordination/workers.rs"),
            ),
        ];
        let forbidden = [
            "tokio_postgres",
            "pg_notify",
            "SELECT ",
            "INSERT INTO ",
            "UPDATE ",
            "DELETE FROM ",
            "LISTEN ",
            "FOR UPDATE",
        ];
        for (file, source) in sources {
            for needle in forbidden {
                assert!(
                    !source.contains(needle),
                    "{file} must remain backend-neutral and must not contain `{needle}`"
                );
            }
        }
    }

    #[test]
    fn lifecycle_modules_contain_no_postgres_or_sql() {
        let sources = [
            ("lifecycle.rs", include_str!("lifecycle.rs")),
            ("lifecycle/acl.rs", include_str!("lifecycle/acl.rs")),
            ("lifecycle/crypto.rs", include_str!("lifecycle/crypto.rs")),
            (
                "lifecycle/janitor_policy.rs",
                include_str!("lifecycle/janitor_policy.rs"),
            ),
            (
                "lifecycle/snapshot_policy.rs",
                include_str!("lifecycle/snapshot_policy.rs"),
            ),
            (
                "lifecycle/trash_authority.rs",
                include_str!("lifecycle/trash_authority.rs"),
            ),
            (
                "lifecycle/volume_settings.rs",
                include_str!("lifecycle/volume_settings.rs"),
            ),
        ];
        let forbidden = [
            "tokio_postgres",
            "pg_notify",
            "SELECT ",
            "INSERT INTO ",
            "UPDATE ",
            "DELETE FROM ",
            "LISTEN ",
            "FOR UPDATE",
        ];
        for (file, source) in sources {
            for needle in forbidden {
                assert!(
                    !source.contains(needle),
                    "{file} must remain backend-neutral and must not contain `{needle}`"
                );
            }
        }
    }

    fn setup_rebased_base_replacement_local_engine(
        path: &std::path::Path,
    ) -> (crate::redb_engine::RedbMetaEngine, u64, u64) {
        use crate::engine::{MetaEngine, MetaFsOps, MetaInodes, MetaPayloadObjects};
        use crate::redb_engine::RedbMetaEngine;
        use crate::redb_engine::retained::tests::RestoreTestEntry;
        use crate::schema::{
            ChunkId, PayloadRef, PayloadRefState, ROOT_INO, SliceId, SliceOrder, SliceRange,
            SliceRecord, counters::NEXT_EVENT_SEQ,
        };
        use crate::trash::MetaVolumeSettings;

        let local = RedbMetaEngine::open(path).expect("open redb");
        local.init_root(0, 0).unwrap();
        let format = crate::FormatInfo::new(
            "retained-test".into(),
            "test".into(),
            crate::FormatInfoDataStore {
                endpoint: "http://127.0.0.1:9".into(),
                bucket: "test".into(),
                access_key: "test".into(),
                secret_key: "test".into(),
                region: "test".into(),
            },
            4,
        )
        .unwrap();
        local.set_format_info(&format).unwrap();
        local.compare_and_set_trash_days(0, 7).unwrap().unwrap();
        let store = local.create_dir(ROOT_INO, b"private", 0, 0, 0o700).unwrap();
        let winner_parent = local
            .create_dir(ROOT_INO, b"winner-p", 0, 0, 0o755)
            .unwrap();
        let loser_parent = local.create_dir(ROOT_INO, b"loser-p", 0, 0, 0o755).unwrap();
        let source = local.create_dir(ROOT_INO, b"src", 0, 0, 0o755).unwrap();
        let file = local.create_file(source.ino, b"f", 0, 0, 0o644).unwrap();

        let mut base_attr = local.get_attr(file.ino).unwrap();
        base_attr.size = 64;
        base_attr.content_epoch = 1;
        let mut base_slice = SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(0, 64).unwrap(),
            PayloadRef::new_partial(91_001, 64),
        );
        base_slice.payload_state = PayloadRefState::LocalOnly;
        local
            .flush_regular_file_overlay_slices_with_attr(
                file.ino,
                &[(ChunkId(0), vec![base_slice])],
                Some(&base_attr),
            )
            .unwrap();
        assert_eq!(
            local
                .mark_regular_file_overlay_objects_uploaded_if_match(file.ino, 1, &[91_001])
                .unwrap(),
            vec![91_001]
        );
        assert!(
            local
                .publish_regular_file_overlay_to_base_if_matches(file.ino, 1)
                .unwrap()
        );

        let receipt = local.next_inode().unwrap();
        let retained = local
            .retain_namespace_entry(ROOT_INO, b"src", store.ino, receipt)
            .unwrap();
        let setup_end = local.get_counter(NEXT_EVENT_SEQ).unwrap();
        local
            .set_counter(
                crate::schema::counters::LOCAL_PG_FLUSHED_EVENT_SEQ,
                setup_end,
            )
            .unwrap();

        let stage = local.create_dir(receipt, b"stage", 0, 0, 0o755).unwrap();
        let stage_file = local.create_file(stage.ino, b"f", 0, 0, 0o644).unwrap();
        let mut stage_attr = local.get_attr(stage_file.ino).unwrap();
        stage_attr.size = 64;
        stage_attr.content_epoch = 1;
        let mut stage_slice = SliceRecord::new(
            SliceId(0),
            SliceOrder(0),
            SliceRange::new(0, 64).unwrap(),
            PayloadRef::new_partial(93_001, 64),
        );
        stage_slice.payload_state = PayloadRefState::LocalOnly;
        local
            .flush_regular_file_overlay_slices_with_attr(
                stage_file.ino,
                &[(ChunkId(0), vec![stage_slice])],
                Some(&stage_attr),
            )
            .unwrap();

        let loser = local
            .restore_test_entry(receipt, loser_parent.ino, b"loser", b"stage", &[])
            .unwrap();
        let restore_ep = local.get_attr(file.ino).unwrap().content_epoch;
        let mut later_attr = local.get_attr(file.ino).unwrap();
        later_attr.size = 64;
        later_attr.content_epoch = restore_ep + 1;
        let mut later_slice = SliceRecord::new(
            SliceId(1),
            SliceOrder(1),
            SliceRange::new(0, 64).unwrap(),
            PayloadRef::new_partial(94_001, 64),
        );
        later_slice.payload_state = PayloadRefState::LocalOnly;
        local
            .flush_regular_file_overlay_slices_with_attr(
                file.ino,
                &[(ChunkId(0), vec![later_slice])],
                Some(&later_attr),
            )
            .unwrap();

        let mut winner_attr = local.get_attr(file.ino).unwrap();
        winner_attr.content_epoch = restore_ep + 2;
        winner_attr.committed_content_epoch = restore_ep + 2;
        winner_attr.size = 31;
        winner_attr.committed_size = 31;
        winner_attr.upload_state = crate::schema::UploadState::Ready;
        local
            .apply_replica_events_to_base(&[
                MetaEvent::AddEntry {
                    parent: winner_parent.ino,
                    name: b"winner".to_vec(),
                    entry: crate::schema::DirEntryValue {
                        ino: source.ino,
                        kind: crate::schema::FileType::Directory,
                    },
                },
                MetaEvent::PublishRegularFileBaseSlices {
                    ino: file.ino,
                    chunk_slices: vec![(
                        ChunkId(0),
                        vec![SliceRecord::new(
                            SliceId(9),
                            SliceOrder(0),
                            SliceRange::new(0, 31).unwrap(),
                            PayloadRef::new_partial(99_001, 31),
                        )],
                    )],
                },
                MetaEvent::SetAttr { attr: winner_attr },
            ])
            .unwrap();

        let winner = crate::trash::RetainedEntry {
            state: crate::trash::RetainedEntryState::Restored {
                parent: winner_parent.ino,
                name: b"winner".to_vec(),
            },
            revision: 1,
            ..retained
        };
        local
            .reconcile_losing_retained_restore(
                &loser,
                &winner,
                setup_end,
                &std::collections::HashMap::new(),
            )
            .unwrap();

        let rebased = local.get_attr(file.ino).unwrap();
        assert_eq!(
            local
                .mark_regular_file_overlay_objects_uploaded_if_match(
                    file.ino,
                    rebased.content_epoch,
                    &[94_001],
                )
                .unwrap(),
            vec![94_001]
        );
        assert!(
            local
                .publish_regular_file_overlay_to_base_if_matches(file.ino, rebased.content_epoch)
                .unwrap()
        );
        (local, file.ino, setup_end)
    }

    #[test]
    fn base_replacement_producer_upgrades_only_bound_seq_when_active_and_clears_on_ack() {
        use crate::compat::CAP_EVENT_REPLACE_BASE_SLICES_V1;
        use crate::engine::{MetaEngine, MetaInodes, MetaPayloadObjects};
        use crate::schema::{
            ChunkId, PayloadRef, PayloadRefState, SliceId, SliceOrder, SliceRange, SliceRecord,
            counters::NEXT_EVENT_SEQ,
        };
        use crate::shared_metadata::replication::coordinator::publish_projected_event_batches_via_port;
        use crate::shared_metadata::replication::local_state::write_replay_position_in_txn;
        use crate::shared_metadata::replication::remote_apply::RemoteReplayApplyOutcome;
        use crate::shared_metadata::replication::sessions::{ClientSessionManager, RefreshMode};
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime");

        for active_capability in [true, false] {
            let dir = tempfile::tempdir().expect("tempdir");
            let (local, ino, setup_end) =
                setup_rebased_base_replacement_local_engine(&dir.path().join("meta.redb"));

            // An unmarked ordinary publish of the same inode, authored after the bound one.
            let mut unmarked_attr = local.get_attr(ino).unwrap();
            unmarked_attr.content_epoch += 1;
            let mut unmarked_slice = SliceRecord::new(
                SliceId(3),
                SliceOrder(0),
                SliceRange::new(0, 64).unwrap(),
                PayloadRef::new_partial(96_001, 64),
            );
            unmarked_slice.payload_state = PayloadRefState::LocalOnly;
            local
                .flush_regular_file_overlay_slices_with_attr(
                    ino,
                    &[(ChunkId(0), vec![unmarked_slice])],
                    Some(&unmarked_attr),
                )
                .unwrap();
            assert_eq!(
                local
                    .mark_regular_file_overlay_objects_uploaded_if_match(
                        ino,
                        unmarked_attr.content_epoch,
                        &[96_001],
                    )
                    .unwrap(),
                vec![96_001]
            );
            assert!(
                local
                    .publish_regular_file_overlay_to_base_if_matches(
                        ino,
                        unmarked_attr.content_epoch
                    )
                    .unwrap()
            );

            // Journal always stores tag 8; marker is bound to the first Publish seq only.
            let pending_end = local.get_counter(NEXT_EVENT_SEQ).unwrap();
            let pending_events = local.read_events_range(setup_end, pending_end).unwrap();
            let seqs: Vec<u64> = (setup_end..pending_end).collect();
            let bound = local.pending_base_replacement_seqs().unwrap();
            assert_eq!(bound.len(), 1);
            let &(bound_ino, bound_seq) = bound.iter().next().unwrap();
            assert_eq!(bound_ino, ino);
            assert!(
                matches!(
                    &pending_events[(bound_seq - setup_end) as usize],
                    MetaEvent::PublishRegularFileBaseSlices { ino: ev_ino, .. } if *ev_ino == ino
                ),
                "local journal must store tag 8 PublishRegularFileBaseSlices"
            );

            let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
                SharedBackendProfile::postgres_baseline(),
            ));
            if active_capability {
                let mut guard = adapter.state.lock().unwrap();
                let policy = guard.policy.as_mut().unwrap();
                policy
                    .requirements
                    .read
                    .insert(CAP_EVENT_REPLACE_BASE_SLICES_V1.to_owned());
                policy.requirements.features.insert(
                    CAP_EVENT_REPLACE_BASE_SLICES_V1.to_owned(),
                    crate::volume_protocol::FeatureState::Required,
                );
            }
            let manager = ClientSessionManager::new(crate::schema::MetadataBackend::Postgres);
            let shutdown = AtomicBool::new(false);
            let session = manager
                .refresh_session(
                    Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
                    Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
                    adapter.volume_id,
                    Duration::from_secs(5),
                    &shutdown,
                    RefreshMode::Publication,
                    |fut| rt.block_on(fut),
                )
                .expect("session");

            publish_projected_event_batches_via_port(
                &local,
                Arc::clone(&adapter) as Arc<dyn SharedEventLogPort>,
                adapter.volume_id,
                "client-slot:1",
                1_000,
                1024 * 1024,
                Duration::from_secs(5),
                pending_events,
                Some(&seqs),
                None,
                None,
                &mut None,
                || Ok(session.clone()),
                |stale| {
                    manager.refresh_session(
                        Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
                        Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
                        adapter.volume_id,
                        Duration::from_secs(5),
                        &shutdown,
                        RefreshMode::ForcePublication(stale),
                        |fut| rt.block_on(fut),
                    )
                },
                |fut| rt.block_on(fut),
                |res| res,
            )
            .expect("publish");

            // Only the seq-bound record is upgraded; the unmarked publish stays tag 8.
            let expected: &[&str] = if active_capability {
                &[
                    "replace_regular_file_base_slices",
                    "publish_regular_file_base_slices",
                ]
            } else {
                &[
                    "publish_regular_file_base_slices",
                    "publish_regular_file_base_slices",
                ]
            };
            {
                let guard = adapter.state.lock().unwrap();
                let base_kinds: Vec<&str> = guard
                    .events
                    .iter()
                    .map(|ev| ev.event_type.as_str())
                    .filter(|kind| {
                        matches!(
                            *kind,
                            "publish_regular_file_base_slices" | "replace_regular_file_base_slices"
                        )
                    })
                    .collect();
                assert_eq!(
                    base_kinds, expected,
                    "active_capability={active_capability}"
                );
            }

            // Acknowledge through the replay cursor, the production path that advances
            // `flushed_event_seq` and prunes bound markers in one write transaction.
            let txn = local.begin_write_txn().unwrap();
            write_replay_position_in_txn(
                &txn,
                &RemoteReplayApplyOutcome {
                    changed: false,
                    max_version: -1,
                    max_namespace_version: -1,
                    flushed_event_seq: Some(pending_end),
                    serving_reconciled: false,
                    scratch_reconciliation: Default::default(),
                },
            )
            .unwrap();
            txn.commit().unwrap();
            assert!(local.pending_base_replacement_seqs().unwrap().is_empty());

            // A subsequent ordinary write/publish on the same inode sends tag 8 even when active.
            let mut next_attr = local.get_attr(ino).unwrap();
            next_attr.content_epoch += 1;
            let mut next_slice = SliceRecord::new(
                SliceId(2),
                SliceOrder(0),
                SliceRange::new(0, 64).unwrap(),
                PayloadRef::new_partial(95_001, 64),
            );
            next_slice.payload_state = PayloadRefState::LocalOnly;
            local
                .flush_regular_file_overlay_slices_with_attr(
                    ino,
                    &[(ChunkId(0), vec![next_slice])],
                    Some(&next_attr),
                )
                .unwrap();
            assert_eq!(
                local
                    .mark_regular_file_overlay_objects_uploaded_if_match(
                        ino,
                        next_attr.content_epoch,
                        &[95_001],
                    )
                    .unwrap(),
                vec![95_001]
            );
            assert!(
                local
                    .publish_regular_file_overlay_to_base_if_matches(ino, next_attr.content_epoch)
                    .unwrap()
            );
            let next_end = local.get_counter(NEXT_EVENT_SEQ).unwrap();
            let next_events = local.read_events_range(pending_end, next_end).unwrap();
            let next_seqs: Vec<u64> = (pending_end..next_end).collect();
            publish_projected_event_batches_via_port(
                &local,
                Arc::clone(&adapter) as Arc<dyn SharedEventLogPort>,
                adapter.volume_id,
                "client-slot:1",
                2_000,
                1024 * 1024,
                Duration::from_secs(5),
                next_events,
                Some(&next_seqs),
                None,
                None,
                &mut None,
                || Ok(session.clone()),
                |stale| {
                    manager.refresh_session(
                        Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
                        Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
                        adapter.volume_id,
                        Duration::from_secs(5),
                        &shutdown,
                        RefreshMode::ForcePublication(stale),
                        |fut| rt.block_on(fut),
                    )
                },
                |fut| rt.block_on(fut),
                |res| res,
            )
            .expect("ordinary publish");

            let guard = adapter.state.lock().unwrap();
            assert_eq!(
                guard
                    .events
                    .iter()
                    .filter(|ev| ev.event_type == "replace_regular_file_base_slices")
                    .count(),
                usize::from(active_capability),
                "ordinary publish must never upgrade to tag 23"
            );
        }
    }

    /// The journal's production ack (`complete_local_event_ranges`) prunes a marker that sits
    /// below the advanced cursor, even though no completed range covers it.
    #[test]
    fn base_replacement_marker_clears_through_journal_ack_cursor_advance() {
        use crate::engine::{MetaFsOps, MetaInodes};
        use crate::schema::ROOT_INO;
        use crate::schema::counters::NEXT_EVENT_SEQ;
        use crate::shared_metadata::replication::journal::LocalJournal;
        use crate::shared_metadata::replication::local_state::{
            LocalEventProgress, LocalEventRange, PendingReplicationState,
        };
        use std::collections::HashMap;
        use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU32, AtomicU64, Ordering};

        let dir = tempfile::tempdir().expect("tempdir");
        let (local, _ino, _setup_end) =
            setup_rebased_base_replacement_local_engine(&dir.path().join("meta.redb"));
        let pending_end = local.get_counter(NEXT_EVENT_SEQ).unwrap();
        assert!(!local.pending_base_replacement_seqs().unwrap().is_empty());
        // Journal one real event at `pending_end` so the acked range below names an existing seq.
        local
            .create_dir(ROOT_INO, b"ack-probe", 0, 0, 0o755)
            .unwrap();
        assert_eq!(
            local
                .read_events_range(pending_end, pending_end + 1)
                .unwrap()
                .len(),
            1,
            "the acked range must cover a journaled event"
        );

        // The cursor already sits past the bound seq, so that marker is stale.
        let version = AtomicI64::new(-1);
        let namespace = AtomicI64::new(-1);
        let flushed = AtomicU64::new(pending_end);
        let replay_before_publish = AtomicBool::new(false);
        let progress = Mutex::new(LocalEventProgress::default());
        let position = Mutex::new(());
        let pending = Mutex::new(PendingReplicationState::default());
        let hidden = Mutex::new(None);
        let visible = Mutex::new(None);
        let open = Mutex::new(HashMap::new());
        let inflight = AtomicU32::new(0);
        let hook = Mutex::new(None);
        let journal = LocalJournal {
            local: &local,
            local_version: &version,
            namespace_version: &namespace,
            flushed_event_seq: &flushed,
            replay_before_publish: &replay_before_publish,
            local_event_progress: &progress,
            local_position_lock: &position,
            pending_state: &pending,
            pending_hidden_window: &hidden,
            pending_visible_window: &visible,
            active_open_inodes: &open,
            inflight_replication_ops: &inflight,
            volume_id: 1,
            flush_interval: Duration::from_secs(1),
            flush_idle_grace: Duration::from_secs(1),
            flush_ops_threshold: 1,
            catch_up_fault_hook: &hook,
        };

        // Ack one event past the cursor. That range does not cover the stale marker.
        journal
            .complete_local_event_ranges(&[LocalEventRange {
                start: pending_end,
                end: pending_end + 1,
            }])
            .unwrap();
        assert_eq!(
            flushed.load(Ordering::SeqCst),
            pending_end + 1,
            "the cursor must advance so the cursor prune path runs"
        );
        assert!(local.pending_base_replacement_seqs().unwrap().is_empty());
    }

    /// Documented limitation (persisted-format-compatibility §5): activation between a
    /// lost tag-8 response and its retry dedups the retry against the tag-8 receipt.
    #[test]
    fn base_replacement_retry_deduplicated_after_activation_stays_tag8_and_clears_marker() {
        use crate::compat::CAP_EVENT_REPLACE_BASE_SLICES_V1;
        use crate::engine::MetaInodes;
        use crate::schema::counters::NEXT_EVENT_SEQ;
        use crate::shared_metadata::replication::coordinator::publish_projected_event_batches_via_port;
        use crate::shared_metadata::replication::local_state::write_replay_position_in_txn;
        use crate::shared_metadata::replication::remote_apply::RemoteReplayApplyOutcome;
        use crate::shared_metadata::replication::sessions::{
            ClientSessionManager, ManagedSessionLease, RefreshMode,
        };
        use std::sync::Arc;
        use std::sync::atomic::AtomicBool;

        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .expect("tokio runtime");
        let dir = tempfile::tempdir().expect("tempdir");
        let (local, _ino, setup_end) =
            setup_rebased_base_replacement_local_engine(&dir.path().join("meta.redb"));
        // Retained-receipt publications are the only digest-bearing batches. The fixture's
        // retain step journaled the receipt SetXattr before `setup_end`, so the batch starts at
        // that real seq and every seq it names exists in the local journal.
        let first_seq = local
            .first_event_seq()
            .unwrap()
            .expect("journal has events");
        let window = local.read_events_range(first_seq, setup_end).unwrap();
        assert_eq!(
            window.len() as u64,
            setup_end - first_seq,
            "journal seqs must be contiguous"
        );
        let receipt_offset = window
            .iter()
            .position(|ev| {
                matches!(ev, MetaEvent::SetXattr { name, .. } if name == crate::trash::RETAINED_RECEIPT_XATTR)
            })
            .expect("fixture retain step journals the receipt");
        let batch_start = first_seq + receipt_offset as u64;
        let acked_end = local.get_counter(NEXT_EVENT_SEQ).unwrap();
        let pending_events = local.read_events_range(batch_start, acked_end).unwrap();
        let seqs: Vec<u64> = (batch_start..acked_end).collect();

        let adapter = Arc::new(InMemorySharedMetadataAdapter::new(
            SharedBackendProfile::postgres_baseline(),
        ));
        let manager = ClientSessionManager::new(crate::schema::MetadataBackend::Postgres);
        let shutdown = AtomicBool::new(false);
        let refresh = |mode: RefreshMode| {
            manager.refresh_session(
                Arc::clone(&adapter) as Arc<dyn SharedSessionPort>,
                Arc::clone(&adapter) as Arc<dyn SharedVolumeBootstrapPort>,
                adapter.volume_id,
                Duration::from_secs(5),
                &shutdown,
                mode,
                |fut| rt.block_on(fut),
            )
        };
        let publish = |session: ManagedSessionLease| {
            publish_projected_event_batches_via_port(
                &local,
                Arc::clone(&adapter) as Arc<dyn SharedEventLogPort>,
                adapter.volume_id,
                "client-slot:1",
                1_000,
                1024 * 1024,
                Duration::from_secs(5),
                pending_events.clone(),
                Some(&seqs),
                None,
                None,
                &mut None,
                || Ok(session.clone()),
                |stale| refresh(RefreshMode::ForcePublication(stale)),
                |fut| rt.block_on(fut),
                |res| res,
            )
        };

        // First attempt is stored as tag 8 because the capability is still inactive.
        let first_session = refresh(RefreshMode::Publication).expect("session");
        publish(first_session.clone()).expect("first publish");
        {
            let guard = adapter.state.lock().unwrap();
            assert!(
                guard
                    .last_publish_event_kinds
                    .contains(&"publish_regular_file_base_slices"),
                "inactive capability sends the journaled tag 8"
            );
        }
        let stored_after_first = adapter.state.lock().unwrap().events.len();

        // Activation lands before the retry of the same batch.
        {
            let mut guard = adapter.state.lock().unwrap();
            let policy = guard.policy.as_mut().unwrap();
            policy
                .requirements
                .read
                .insert(CAP_EVENT_REPLACE_BASE_SLICES_V1.to_owned());
            policy.requirements.features.insert(
                CAP_EVENT_REPLACE_BASE_SLICES_V1.to_owned(),
                crate::volume_protocol::FeatureState::Required,
            );
        }
        // Cached leases keep their captured policy until a heartbeat, so force one past the
        // lost attempt's lease. This is the production stale-publication refresh path.
        let retry_session = refresh(RefreshMode::ForcePublication(&first_session))
            .expect("session after activation");
        assert!(
            retry_session
                .protocol()
                .requirements
                .read
                .contains(CAP_EVENT_REPLACE_BASE_SLICES_V1),
            "forced refresh must carry the activated read capability"
        );
        let retry = publish(retry_session).expect("retry deduplicated against the tag-8 receipt");
        assert!(retry.deduplicated, "retry must hit the tag-8 receipt");
        {
            let guard = adapter.state.lock().unwrap();
            assert_eq!(
                guard
                    .last_publish_event_kinds
                    .iter()
                    .filter(|kind| **kind == "replace_regular_file_base_slices")
                    .count(),
                1,
                "the retry must choose tag 23 for the bound record"
            );
            assert_eq!(
                guard.events.len(),
                stored_after_first,
                "deduplicated retry must not store a second copy"
            );
            assert!(
                guard
                    .events
                    .iter()
                    .all(|ev| ev.event_type != "replace_regular_file_base_slices"),
                "the stored batch stays tag 8"
            );
        }

        // Nothing is stuck: the marker remains until replay acknowledges the bound seq.
        assert!(!local.pending_base_replacement_seqs().unwrap().is_empty());
        let txn = local.begin_write_txn().unwrap();
        write_replay_position_in_txn(
            &txn,
            &RemoteReplayApplyOutcome {
                changed: false,
                max_version: -1,
                max_namespace_version: -1,
                flushed_event_seq: Some(acked_end),
                serving_reconciled: false,
                scratch_reconciliation: Default::default(),
            },
        )
        .unwrap();
        txn.commit().unwrap();
        assert!(local.pending_base_replacement_seqs().unwrap().is_empty());
    }

    #[test]
    fn base_replacement_same_cache_rollback_keeps_026_decodable_journal() {
        use crate::engine::MetaInodes;
        use crate::events::decode_event;
        use crate::redb_engine::RedbMetaEngine;
        use crate::schema::counters::NEXT_EVENT_SEQ;

        let dir = tempfile::tempdir().expect("tempdir");
        let db_path = dir.path().join("meta.redb");
        let (local, _ino, setup_end) = setup_rebased_base_replacement_local_engine(&db_path);
        assert!(
            !local.pending_base_replacement_seqs().unwrap().is_empty(),
            "rebase marker must be bound before publication"
        );
        drop(local);

        // Reopen the same cache (simulating a 0.2.6 binary opening it before publication).
        let reopened = RedbMetaEngine::open(&db_path).expect("reopen redb");
        let pending_end = reopened.get_counter(NEXT_EVENT_SEQ).unwrap();
        let events = reopened.read_events_range(setup_end, pending_end).unwrap();
        assert!(!events.is_empty());
        for event in &events {
            let encoded = encode_event(event).unwrap();
            assert_ne!(
                encoded[8], 23,
                "tag 23 must never sit in the local redb journal"
            );
            assert!(
                encoded[8] <= 21,
                "every local journal record must use the 0.2.6 codec set (got tag {})",
                encoded[8]
            );
            assert_eq!(decode_event(&encoded).unwrap(), *event);
        }
    }
}
