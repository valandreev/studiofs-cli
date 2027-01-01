//! Status contract v1. See docs/local-status-api.md before changing a field.
use super::inventory::{self, Owner, Presence};
use crate::{
    cli::utils::MountRecordStatus,
    diagnostics::{
        EventHeader,
        collector::{DiscoveryCycle, LiveSample, LocalEvidenceReader},
        model::{Action, SyncHealth, Validity},
        now_unix_millis,
    },
};
use serde::Serialize;
use serde_json::Value;
use std::{
    path::{Path, PathBuf},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Semaphore, task::JoinSet, time::Instant};

pub(super) const API_VERSION: u32 = 1;
const DISCOVERY_DEADLINE: Duration = Duration::from_secs(1);
/// Covers every mount. Each one also has the collector's own deadline.
const LIVE_DEADLINE: Duration = Duration::from_secs(2);
const LIVE_CONCURRENCY: usize = 16;
const SPACE_DEADLINE: Duration = Duration::from_millis(250);

type Space = (u64, u64);

#[derive(Serialize)]
pub(super) struct Report {
    api_version: u32,
    generated_unix_ms: u64,
    discovery_complete: bool,
    volumes: Vec<Volume>,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum State {
    Mounted,
    Starting,
    Degraded,
    Failed,
    Disconnected,
    Unknown,
}

#[derive(Clone, Copy, Serialize)]
#[serde(rename_all = "snake_case")]
enum Reason {
    MountStarting,
    MountFailed,
    ReportedDegraded,
    AttentionRequired,
    StaleRecord,
    MultipleMounts,
    UnrecognizedStatus,
    DiagnosticsUnavailable,
    SampleNotFresh,
    DiscoveryIncomplete,
}

#[derive(Serialize)]
struct Volume {
    name: String,
    uuid: Option<String>,
    state: State,
    reason: Option<Reason>,
    mount: Option<Mount>,
    #[serde(skip_serializing_if = "Option::is_none")]
    tier: Option<crate::tier_status::View>,
    sync: Option<SyncHealth>,
    metadata: Option<Metadata>,
    cache: Option<Cache>,
    transfer: Option<Transfer>,
    recent_events: Option<Vec<EventHeader>>,
}

#[derive(Serialize)]
struct Mount {
    mount_point: String,
    bridge: Option<String>,
    read_only: Option<bool>,
    started_unix_ms: Option<u64>,
}

// Measurements come from the wire value, before serde defaults can turn a
// field that the mount never sent into a measured zero.
#[derive(Serialize)]
struct Metadata {
    lifecycle: Option<String>,
    local_applied_version: Option<u64>,
    remote_head_version: Option<u64>,
    remaining_version_distance: Option<u64>,
    pending_ops: Option<u64>,
    inflight_ops: Option<u64>,
    rebootstrap_required: Option<bool>,
    sync_errors: Option<u64>,
    last_error: Option<String>,
    last_successful_sync_unix_ms: Option<u64>,
}

#[derive(Serialize)]
struct Cache {
    used_bytes: Option<u64>,
    stored_dirty_bytes: Option<u64>,
    evictable_bytes: Option<u64>,
    pinned_bytes: Option<u64>,
    dirty_bytes: Option<u64>,
    dirty_limit_bytes: Option<u64>,
    hits: Option<u64>,
    hit_bytes: Option<u64>,
    disk_available_bytes: Option<u64>,
    disk_total_bytes: Option<u64>,
}

#[derive(Serialize)]
struct Transfer {
    pending_uploads: Option<u64>,
    pending_upload_bytes: Option<u64>,
    pending_upload_bytes_complete: Option<bool>,
    oldest_pending_upload_age_ms: Option<u64>,
    active_uploads: Option<u64>,
    pending_retries: Option<u64>,
    completed_uploads: Option<u64>,
    completed_upload_bytes: Option<u64>,
    downloads: Option<u64>,
    downloaded_bytes: Option<u64>,
    download_errors: Option<u64>,
    download_retries: Option<u64>,
    download_attempts: Option<u64>,
    download_attempt_ms: Option<f64>,
    queued_prefetches: Option<u64>,
}

impl Volume {
    fn new(name: String, state: State, reason: Option<Reason>) -> Self {
        Self {
            name,
            uuid: None,
            state,
            reason,
            mount: None,
            tier: None,
            sync: None,
            metadata: None,
            cache: None,
            transfer: None,
            recent_events: None,
        }
    }

    fn unverified(name: String, state: State, reason: Reason, owner: Owner) -> Self {
        Self {
            mount: Some(Mount {
                mount_point: owner.mount_point,
                bridge: None,
                read_only: None,
                started_unix_ms: None,
            }),
            ..Self::new(name, state, Some(reason))
        }
    }

    fn live(
        name: String,
        recorded: MountRecordStatus,
        sample: LiveSample,
        space: Option<Space>,
    ) -> Self {
        let LiveSample {
            session,
            health,
            gauges,
            value,
            events,
        } = sample;
        let can_report_failure = gauges.can_report_failure(health.validity);
        let attention = gauges.rebootstrap
            || gauges.blocked
            || (health.validity == Validity::Conflict
                && health
                    .backend
                    .is_some_and(|backend| backend.is_shared_remote())
                && gauges.degraded_or_offline)
            || health
                .actions
                .iter()
                .any(|a| matches!(a, Action::InvestigateFailure | Action::CheckConnection));
        let (state, reason) = if !can_report_failure {
            (State::Unknown, Some(Reason::SampleNotFresh))
        } else if recorded == MountRecordStatus::Degraded {
            (State::Degraded, Some(Reason::ReportedDegraded))
        } else if attention {
            (State::Degraded, Some(Reason::AttentionRequired))
        } else if health.validity == Validity::Fresh {
            (State::Mounted, None)
        } else {
            (State::Unknown, Some(Reason::SampleNotFresh))
        };
        Self {
            uuid: Some(session.volume_uuid),
            mount: Some(Mount {
                mount_point: session.mount_point,
                bridge: Some(session.bridge).filter(|bridge| !bridge.is_empty()),
                read_only: Some(session.read_only),
                started_unix_ms: Some(session.started_unix_ms),
            }),
            metadata: Some(Metadata::read(&value["synchronization"]["state"])),
            cache: Some(Cache::read(&value["write_path"], space)),
            transfer: Some(Transfer::read(&value)),
            tier: value.get("tier").filter(|v| v.is_object()).map(|v| {
                crate::tier_status::Tier::read(v)
                    .view(health.validity == Validity::Fresh, now_unix_millis())
            }),
            sync: Some(health),
            recent_events: events,
            ..Self::new(name, state, reason)
        }
    }
}

impl Metadata {
    fn read(state: &Value) -> Self {
        let pg = &state["pg_sync"];
        // Failures are typed codes. Omit the version details of tagged variants.
        let error = &pg["last_sync_error"];
        let code = error
            .as_str()
            .or_else(|| error.as_object()?.keys().next().map(String::as_str));
        Self {
            lifecycle: pg["lifecycle"].as_str().map(str::to_owned),
            local_applied_version: pg["local_applied_version"].as_u64(),
            remote_head_version: pg["remote_head_version"].as_u64(),
            remaining_version_distance: pg["remaining_version_distance"].as_u64(),
            pending_ops: state["pending_metadata_ops"].as_u64(),
            inflight_ops: state["inflight_metadata_ops"].as_u64(),
            rebootstrap_required: pg["rebootstrap_required"].as_bool(),
            sync_errors: pg["sync_errors"].as_u64(),
            last_error: code.map(str::to_owned),
            last_successful_sync_unix_ms: pg["last_successful_sync_unix_ms"].as_u64(),
        }
    }
}

impl Cache {
    fn read(write_path: &Value, space: Option<Space>) -> Self {
        let pressure = &write_path["dirty_pressure"];
        let fetch = &write_path["fetch"];
        let stored = &write_path["local_cache"];
        let used = stored["used_bytes"].as_u64();
        let evictable = stored["evictable_bytes"].as_u64();
        Self {
            used_bytes: used,
            stored_dirty_bytes: stored["dirty_bytes"].as_u64(),
            evictable_bytes: evictable,
            pinned_bytes: used
                .zip(evictable)
                .map(|(used, evictable)| used.saturating_sub(evictable)),
            dirty_bytes: pressure["total_dirty_bytes"].as_u64(),
            dirty_limit_bytes: pressure["dirty_limit_bytes"].as_u64(),
            hits: fetch["cache_hits"].as_u64(),
            hit_bytes: fetch["cache_hit_bytes"].as_u64(),
            disk_available_bytes: space.map(|(available, _)| available),
            disk_total_bytes: space.map(|(_, total)| total),
        }
    }
}

impl Transfer {
    fn read(value: &Value) -> Self {
        let upload = &value["upload"];
        let fetch = &value["write_path"]["fetch"];
        Self {
            pending_uploads: upload["pending_uploads"].as_u64(),
            pending_upload_bytes: upload["pending_upload_bytes"].as_u64(),
            pending_upload_bytes_complete: upload["pending_upload_bytes_complete"].as_bool(),
            oldest_pending_upload_age_ms: upload["oldest_pending_upload_age_ms"].as_u64(),
            active_uploads: upload["active_uploads"].as_u64(),
            pending_retries: upload["pending_retry_count"].as_u64(),
            completed_uploads: upload["completed_uploads"].as_u64(),
            completed_upload_bytes: upload["completed_upload_bytes"].as_u64(),
            downloads: fetch["s3_fetches"].as_u64(),
            downloaded_bytes: fetch["bytes_downloaded"].as_u64(),
            download_errors: fetch["s3_errors"].as_u64(),
            download_retries: fetch["retries"].as_u64(),
            download_attempts: fetch["s3_get_calls"].as_u64(),
            download_attempt_ms: fetch["s3_get_total_ms"].as_f64(),
            queued_prefetches: value["ingress"]["prefetch_queue_depth"].as_u64(),
        }
    }
}

pub(super) struct Collector {
    root: PathBuf,
    /// Held by the blocking scan itself, so a stalled client root can occupy
    /// one blocking thread at most.
    scan: Arc<Semaphore>,
    /// The same bound for filesystem capacity probes.
    space: Arc<Semaphore>,
}

impl Collector {
    pub(super) fn new(root: PathBuf) -> Self {
        Self {
            root,
            scan: Arc::new(Semaphore::new(1)),
            space: Arc::new(Semaphore::new(LIVE_CONCURRENCY)),
        }
    }

    /// None means that local discovery failed, which is not an empty list.
    pub(super) async fn collect(&self) -> Option<Report> {
        let permit = self.scan.clone().try_acquire_owned().ok()?;
        let root = self.root.clone();
        let scan = tokio::task::spawn_blocking(move || {
            let _permit = permit;
            inventory::scan(&root)
        });
        let inventory = tokio::time::timeout(DISCOVERY_DEADLINE, scan)
            .await
            .ok()?
            .ok()?
            .ok()?;
        let end = Instant::now() + LIVE_DEADLINE;
        let permits = Arc::new(Semaphore::new(LIVE_CONCURRENCY));
        let mut volumes = Vec::with_capacity(inventory.volumes.len());
        let mut live = JoinSet::new();
        let cycle = Arc::new(DiscoveryCycle::default());
        for (name, presence) in inventory.volumes {
            let volume = match presence {
                Presence::Absent => Volume::new(name, State::Disconnected, None),
                Presence::Stale => {
                    Volume::new(name, State::Disconnected, Some(Reason::StaleRecord))
                }
                Presence::Multiple => {
                    Volume::new(name, State::Unknown, Some(Reason::MultipleMounts))
                }
                Presence::Uncertain => {
                    Volume::new(name, State::Unknown, Some(Reason::DiscoveryIncomplete))
                }
                Presence::Active(owner) => match owner.status {
                    Some(MountRecordStatus::Starting) => {
                        Volume::unverified(name, State::Starting, Reason::MountStarting, owner)
                    }
                    Some(MountRecordStatus::Failed) => {
                        Volume::unverified(name, State::Failed, Reason::MountFailed, owner)
                    }
                    None => {
                        Volume::unverified(name, State::Unknown, Reason::UnrecognizedStatus, owner)
                    }
                    Some(status) => {
                        let root = self.root.clone();
                        let permits = permits.clone();
                        let cycle = cycle.clone();
                        let probes = self.space.clone();
                        live.spawn(async move {
                            let sample = tokio::time::timeout_at(end, async {
                                let _permit = permits.acquire().await.ok()?;
                                sample(&root, &name, owner.uuid.as_deref()?, probes, &cycle).await
                            })
                            .await
                            .ok()
                            .flatten();
                            match sample {
                                Some((sample, space)) => Volume::live(name, status, sample, space),
                                None => Volume::unverified(
                                    name,
                                    State::Unknown,
                                    Reason::DiagnosticsUnavailable,
                                    owner,
                                ),
                            }
                        });
                        continue;
                    }
                },
            };
            volumes.push(volume);
        }
        while let Some(volume) = live.join_next().await {
            volumes.push(volume.ok()?);
        }
        volumes.sort_by(|a, b| a.name.cmp(&b.name));
        Some(Report {
            api_version: API_VERSION,
            generated_unix_ms: now_unix_millis(),
            discovery_complete: inventory.complete,
            volumes,
        })
    }
}

async fn sample(
    root: &Path,
    name: &str,
    uuid: &str,
    probes: Arc<Semaphore>,
    cycle: &DiscoveryCycle,
) -> Option<(LiveSample, Option<Space>)> {
    let sample = LocalEvidenceReader::new(root, name, uuid, None)
        .live_sample(cycle)
        .await?;
    let space = space(root, name, uuid, &sample.gauges.cache_path, probes).await;
    Some((sample, space))
}

/// Capacity of the default cache location. As in Doctor, a path supplied over
/// IPC is never followed.
async fn space(
    root: &Path,
    name: &str,
    uuid: &str,
    reported: &Path,
    probes: Arc<Semaphore>,
) -> Option<Space> {
    let uuid = uuid::Uuid::parse_str(uuid).ok().map(|_| uuid)?;
    let path = root.join("meta").join(name).join("cache").join(uuid);
    if path != reported {
        return None;
    }
    let permit = probes.try_acquire_owned().ok()?;
    let probe = tokio::task::spawn_blocking(move || {
        let _permit = permit;
        studiofs_cache::runtime::filesystem_space(&path)
    });
    tokio::time::timeout(SPACE_DEADLINE, probe)
        .await
        .ok()?
        .ok()?
        .ok()
}
