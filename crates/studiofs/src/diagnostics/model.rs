//! Point-in-time mount evidence shared by status and Doctor.
use super::DiagnosticsHealthSnapshot;
use serde::{Deserialize, Serialize};
use studiofs_meta::{PgSyncLifecycle, schema::MetadataBackend};
use studiofs_vfs::{VfsSyncSafetyReason as Reason, VfsSyncSafetyState as State};

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Source {
    Live,
    Retained,
    Missing,
}

/// The collector checks session identity, protocol and counter continuity.
pub(crate) struct Sample<'a> {
    pub health: Option<&'a DiagnosticsHealthSnapshot>,
    pub source: Source,
    pub selected_backend: Option<MetadataBackend>,
    pub compatible: bool,
    pub restarted: bool,
    pub counters_reset: bool,
    pub previous_generation: Option<u64>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Validity {
    Missing,
    Incompatible,
    Restarted,
    Reset,
    Future,
    Stale,
    Retained,
    Conflict,
    Fresh,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Outbound {
    Unknown,
    Synchronized,
    Pending,
    Failed,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Inbound {
    Unknown,
    CatchingUp,
    CaughtUp,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Service {
    Unknown,
    Connected,
    Disconnected,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Action {
    Refresh,
    WaitForPublication,
    InvestigateFailure,
    CheckConnection,
    WaitForCatchUp,
}

#[derive(Clone, Copy, Debug, Default, Eq, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Phase {
    #[default]
    Unknown,
    Pending,
    Observed,
}

#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Phases {
    pub accepted_writes: Phase,
    pub local_durability: Phase,
    pub staging: Phase,
    pub upload: Phase,
    pub s3_completion: Phase,
    pub metadata_publication: Phase,
}

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct SyncHealth {
    pub schema_version: u32,
    pub source: Source,
    pub generated_unix_ms: Option<u64>,
    pub age_ms: Option<u64>,
    pub validity: Validity,
    pub backend: Option<MetadataBackend>,
    pub generation: Option<u64>,
    pub verdict: State,
    pub reasons: Vec<Reason>,
    pub outbound: Outbound,
    pub phases: Phases,
    pub inbound: Inbound,
    pub metadata_service: Service,
    pub actions: Vec<Action>,
}

pub(super) const MAX_AGE_MS: u64 = 2_000;

impl Phases {
    fn from_health(h: &DiagnosticsHealthSnapshot) -> Self {
        let reasons = &h.sync_safety.reasons;
        let dirty = &h.write_path.dirty_pressure;
        let sync = &h.synchronization.state;
        let writer = h.ingress.dirty_mem_bytes != 0
            || h.ingress.dirty_mem_blocks != 0
            || dirty.writer_stack_dirty_bytes != 0;
        let mut phases = Self::default();
        if writer || h.write_path.vfs_write_path.write_bytes != 0 {
            phases.accepted_writes = Phase::Observed;
        }
        if h.write_path.drain_lag.local_sync_unsynced_bytes != 0 {
            phases.local_durability = Phase::Pending;
        } else if h.write_path.payload_store_sync_data.synced_bytes != 0 {
            phases.local_durability = Phase::Observed;
        }
        if writer
            || h.write_path.fuse_async_write.pending_writes != 0
            || h.write_path.fuse_async_write.pending_bytes != 0
            || dirty.total_dirty_bytes != 0
            || dirty.pending_local_dirty_bytes != 0
            || dirty.pending_persisted_slice_bytes != 0
            || dirty.dirty_slice_count != 0
            || dirty.frozen_slice_count != 0
            || reasons.contains(&Reason::PendingWrites)
        {
            phases.staging = Phase::Pending;
        }
        // Older producers sampled the queue twice. Either observation can
        // contradict an otherwise clean verdict during a handoff.
        let uploads = [&h.upload.stats, &h.write_path.upload];
        if uploads.iter().any(|stats| {
            stats.pending_uploads != 0
                || stats.pending_upload_bytes != 0
                || stats.active_uploads != 0
                || stats.active_upload_workers != 0
                || stats.pending_retry_count != 0
        }) || h.write_path.pending_uploads != 0
            || dirty.pending_upload_bytes != 0
            || reasons.contains(&Reason::Uploading)
        {
            phases.upload = Phase::Pending;
        }
        let publishing = reasons.contains(&Reason::PublishingMetadata);
        // Replay can queue finalization while sibling uploads are still pending.
        if uploads.iter().any(|stats| stats.completed_uploads != 0) {
            phases.s3_completion = Phase::Observed;
        }
        if publishing
            || reasons.contains(&Reason::MetadataSyncPending)
            || sync.pending_metadata_ops != 0
            || sync.inflight_metadata_ops != 0
        {
            phases.metadata_publication = Phase::Pending;
        }
        phases
    }

    fn outbound_pending(&self) -> bool {
        // A local disk sync is independent of the remote acknowledgement.
        [self.staging, self.upload, self.metadata_publication].contains(&Phase::Pending)
    }
}

impl Sample<'_> {
    fn validity(&self, generation: Option<u64>, age_ms: Option<u64>, conflict: bool) -> Validity {
        let Some(h) = self.health else {
            return Validity::Missing;
        };
        if !self.compatible {
            Validity::Incompatible
        } else if self.restarted {
            Validity::Restarted
        } else if self.counters_reset
            || generation
                .zip(self.previous_generation)
                .is_some_and(|(now, prev)| now < prev)
        {
            Validity::Reset
        } else if h.generated_unix_ms == 0 {
            Validity::Missing
        } else if age_ms.is_none() {
            Validity::Future
        } else if age_ms.is_some_and(|age| age > MAX_AGE_MS) {
            Validity::Stale
        } else if self.source == Source::Retained {
            Validity::Retained
        } else if conflict {
            Validity::Conflict
        } else {
            Validity::Fresh
        }
    }
}

fn inbound(pg: &studiofs_meta::PgSyncDiagnostics) -> Inbound {
    let versions = pg.local_applied_version.zip(pg.remote_head_version);
    if pg.lifecycle == PgSyncLifecycle::CatchingUp
        || pg.remaining_version_distance.is_some_and(|n| n > 0)
        || versions.is_some_and(|(local, head)| local < head)
    {
        Inbound::CatchingUp
    } else if versions.is_some()
        && pg.lifecycle == PgSyncLifecycle::Live
        && pg.source_connected
        && !pg.rebootstrap_required
        && pg.last_sync_error.is_none()
    {
        Inbound::CaughtUp
    } else {
        Inbound::Unknown
    }
}

pub(crate) fn classify(mut sample: Sample<'_>, now_unix_ms: u64) -> SyncHealth {
    let h = sample.health;
    sample.source = match (h, sample.source) {
        (None, _) => Source::Missing,
        (Some(_), Source::Missing) => Source::Retained,
        (_, source) => source,
    };
    let generated_unix_ms = h.map(|h| h.generated_unix_ms).filter(|time| *time != 0);
    let age_ms = generated_unix_ms.and_then(|time| now_unix_ms.checked_sub(time));
    let proof = h.map(|h| &h.sync_safety);
    let verdict = proof.map(|p| p.state).unwrap_or_default();
    let generation = proof.and_then(|p| p.generation);
    let reasons = proof.map(|p| p.reasons.clone()).unwrap_or_default();
    let phases = h.map(Phases::from_health).unwrap_or_default();
    let pg = h.map(|h| &h.synchronization.state.pg_sync);
    let reported = pg.and_then(|pg| pg.backend);
    let backend = sample.selected_backend.or(reported);
    let conflict = h.is_some_and(|h| {
        h.write_path.fuse_async_write_available == Some(false)
            || h.upload.pending_upload_bytes_complete == Some(false)
            || h.write_path.pending_upload_bytes_complete == Some(false)
    }) || reported.is_some() && backend != reported
        || verdict == State::Safe && (!reasons.is_empty() || phases.outbound_pending());
    let validity = sample.validity(generation, age_ms, conflict);
    let fresh = validity == Validity::Fresh;
    let outbound = if reasons.contains(&Reason::SyncFailed) {
        Outbound::Failed
    } else if verdict == State::Syncing || phases.outbound_pending() {
        Outbound::Pending
    } else if fresh
        && verdict == State::Safe
        && generation.is_some()
        && backend.is_some_and(MetadataBackend::is_shared_remote)
    {
        Outbound::Synchronized
    } else {
        Outbound::Unknown
    };

    let (inbound, metadata_service) = match pg {
        Some(pg)
            if fresh
                && backend.is_some_and(MetadataBackend::is_shared_remote)
                && pg != &studiofs_meta::PgSyncDiagnostics::default() =>
        {
            (
                inbound(pg),
                if pg.source_connected {
                    Service::Connected
                } else {
                    Service::Disconnected
                },
            )
        }
        _ => (Inbound::Unknown, Service::Unknown),
    };
    let mut actions = Vec::new();
    match outbound {
        Outbound::Failed => actions.push(Action::InvestigateFailure),
        Outbound::Pending => actions.push(Action::WaitForPublication),
        Outbound::Synchronized | Outbound::Unknown => {}
    }
    if !fresh || outbound == Outbound::Unknown || reasons.contains(&Reason::StatusUnavailable) {
        actions.push(Action::Refresh);
    }
    if metadata_service == Service::Disconnected {
        actions.push(Action::CheckConnection);
    }
    if let Some(pg) = pg.filter(|_| metadata_service != Service::Unknown) {
        if pg.rebootstrap_required
            || pg.last_sync_error.is_some()
            || matches!(
                pg.lifecycle,
                PgSyncLifecycle::Fatal | PgSyncLifecycle::Degraded
            )
        {
            if !actions.contains(&Action::InvestigateFailure) {
                actions.push(Action::InvestigateFailure);
            }
        } else if pg.source_connected {
            match inbound {
                Inbound::CatchingUp => actions.push(Action::WaitForCatchUp),
                Inbound::Unknown if !actions.contains(&Action::Refresh) => {
                    actions.push(Action::Refresh)
                }
                _ => {}
            }
        }
    }
    SyncHealth {
        schema_version: 1,
        source: sample.source,
        generated_unix_ms,
        age_ms,
        validity,
        backend,
        generation,
        verdict,
        reasons,
        outbound,
        phases,
        inbound,
        metadata_service,
        actions,
    }
}

#[cfg(test)]
mod tests;
