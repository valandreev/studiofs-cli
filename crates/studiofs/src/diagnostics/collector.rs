//! Read-only mount telemetry. Keep the reader across polls of one volume.
use super::*;
use model::{Sample, Source, SyncHealth, Validity};
use serde_json::Value;
use studiofs_meta::schema::MetadataBackend;
use studiofs_vfs::RuntimeStatsSnapshot;
pub(crate) mod records;
mod transport;

#[cfg(all(test, unix))]
thread_local! {
    // Current-thread aggregate tests count directory passes and locked JSON reads.
    pub(crate) static DISCOVERY_WORK: std::cell::Cell<(usize, usize)> = const { std::cell::Cell::new((0, 0)) };
}
pub(crate) use transport::{DiscoveryCycle, is_snapshot};
#[cfg(test)]
use transport::{exchange, frame};

pub(crate) const DEADLINE: Duration = Duration::from_secs(1);
pub(super) const FRAME_LIMIT: usize = 256 * 1024;
pub(super) const EVENT_LIMIT: usize = 16;
pub(crate) const RECORD_LIMIT: u64 = 64 * 1024;
pub(crate) const ENTRY_LIMIT: usize = 256;

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct Counters {
    pub accepted_bytes: Option<u64>,
    pub completed_uploads: Option<u64>,
    pub completed_bytes: Option<u64>,
}

impl Counters {
    fn read(value: &Value) -> Self {
        Self {
            accepted_bytes: value
                .pointer("/write_path/vfs_write_path/write_bytes")
                .and_then(Value::as_u64),
            completed_uploads: value
                .pointer("/upload/completed_uploads")
                .and_then(Value::as_u64),
            completed_bytes: value
                .pointer("/upload/completed_upload_bytes")
                .and_then(Value::as_u64),
        }
    }

    /// Missing readings break only their own interval. A reset breaks all three.
    pub(crate) fn difference(self, prior: Self) -> Option<Self> {
        fn subtract(current: Option<u64>, previous: Option<u64>) -> Option<Option<u64>> {
            match current.zip(previous) {
                Some((current, previous)) => current.checked_sub(previous).map(Some),
                None => Some(None),
            }
        }
        Some(Self {
            accepted_bytes: subtract(self.accepted_bytes, prior.accepted_bytes)?,
            completed_uploads: subtract(self.completed_uploads, prior.completed_uploads)?,
            completed_bytes: subtract(self.completed_bytes, prior.completed_bytes)?,
        })
    }
}

/// Optional gauges from the same authenticated Health frame. Read before
/// serde defaults can turn an absent field into a measured zero.
pub(crate) struct HealthGauges {
    pub pid: u32,
    pub cache_path: PathBuf,
    pub pending_uploads: Option<u64>,
    pub pending_bytes: Option<u64>,
    pub complete: Option<bool>,
    pub retrying: bool,
    pub dirty_bytes: Option<u64>,
    backend_matches: bool,
    pub degraded_or_offline: bool,
    pub rebootstrap: bool,
    pub blocked: bool,
}

impl HealthGauges {
    // Age, identity and protocol checks precede Conflict in the classifier.
    // Partial measurements can establish failures, never a healthy mount.
    pub(crate) fn can_report_failure(&self, validity: Validity) -> bool {
        validity == Validity::Fresh || (validity == Validity::Conflict && self.backend_matches)
    }

    pub(crate) fn read(
        d: &LocalDiagnosticsDiscovery,
        value: &Value,
        selected: Option<MetadataBackend>,
    ) -> Self {
        let upload = &value["upload"];
        let pg = &value["synchronization"]["state"]["pg_sync"];
        let retries = |stats: &Value| stats["pending_retry_count"].as_u64().unwrap_or(0) > 0;
        Self {
            pid: d.pid,
            cache_path: PathBuf::from(&d.cache_path),
            pending_uploads: upload["pending_uploads"].as_u64(),
            pending_bytes: upload["pending_upload_bytes"].as_u64(),
            complete: upload["pending_upload_bytes_complete"].as_bool(),
            retrying: retries(upload) || retries(&value["write_path"]["upload"]),
            dirty_bytes: value["write_path"]["dirty_pressure"]["total_dirty_bytes"].as_u64(),
            backend_matches: selected.is_none_or(|selected| {
                pg["backend"].is_null() || pg["backend"] == serde_json::json!(selected)
            }),
            rebootstrap: pg["rebootstrap_required"] == true,
            degraded_or_offline: pg["lifecycle"] == "degraded"
                || pg["source_connected"] == false
                || !pg["last_sync_error"].is_null(),
            blocked: pg["lifecycle"] == "fatal",
        }
    }
}

/// One verified sample for local consumers that also need raw measurements.
/// `value` is the bounded wire snapshot; publish only selected fields from it.
pub(crate) struct LiveSample {
    pub session: LocalDiagnosticsDiscovery,
    pub health: SyncHealth,
    pub gauges: HealthGauges,
    pub value: Value,
    /// None when the mount predates bounded event headers.
    pub events: Option<Vec<EventHeader>>,
}

pub(crate) struct Observation {
    pub health: SyncHealth,
    pub counters: Counters,
    pub delta: Counters,
}

#[cfg(all(test, unix))]
pub(crate) struct Details {
    pub observation: Observation,
    pub events: Vec<Timed<EventHeader>>,
}

#[derive(Debug, PartialEq, Eq)]
pub(crate) struct Timed<T> {
    pub source: Source,
    pub generated_unix_ms: u64,
    pub age_ms: Option<u64>,
    pub value: T,
}

struct Baseline {
    session: String,
    started: u64,
    pid: u32,
    generated: u64,
    generation: Option<u64>,
    counters: Counters,
}

pub(crate) struct LocalEvidenceReader {
    mounts: PathBuf,
    volume: String,
    uuid: String,
    backend: Option<MetadataBackend>,
    prior: Option<Baseline>,
}

impl LocalEvidenceReader {
    pub(crate) fn new(
        root: &Path,
        volume: &str,
        uuid: &str,
        backend: Option<MetadataBackend>,
    ) -> Self {
        Self {
            mounts: root.join("mounts"),
            volume: volume.into(),
            uuid: uuid.into(),
            backend,
            prior: None,
        }
    }

    #[cfg(all(test, unix))]
    pub(crate) async fn health(&mut self) -> SyncHealth {
        self.poll().await.health
    }

    pub(crate) async fn health_with_gauges(&mut self) -> Option<(SyncHealth, HealthGauges)> {
        self.read_health(None, None).await
    }

    pub(crate) async fn tray_health(
        &mut self,
        pid: u32,
        cycle: &DiscoveryCycle,
    ) -> Option<(SyncHealth, HealthGauges)> {
        self.read_health(Some(pid), Some(cycle)).await
    }

    async fn read_health(
        &mut self,
        tray_pid: Option<u32>,
        cycle: Option<&DiscoveryCycle>,
    ) -> Option<(SyncHealth, HealthGauges)> {
        let (d, value) = self.request_for(None, tray_pid, cycle).await?;
        let gauges = HealthGauges::read(&d, &value, self.backend);
        let health = self.observe(&d, value, now_unix_millis()).health;
        if health.source != Source::Live
            && !(tray_pid.is_some() && health.source == Source::Retained)
        {
            return None;
        }
        // Pin only after successful authentication. A partial startup record
        // leaves discovery retryable on the next bounded poll.
        if self.uuid.is_empty() {
            self.uuid = d.volume_uuid;
        }
        Some((health, gauges))
    }

    /// The bounded summary, or plain Health from a mount that predates it.
    /// Both attempts share one deadline.
    pub(crate) async fn live_sample(&mut self, cycle: &DiscoveryCycle) -> Option<LiveSample> {
        tokio::time::timeout(DEADLINE, async {
            let (session, value, events) = match self.summary(EVENT_LIMIT, Some(cycle)).await {
                Some((d, value, events, _)) => {
                    let events = events.into_iter().map(|event| event.value).collect();
                    (d, value, Some(events))
                }
                None => {
                    let (d, value) = self.request(None).await?;
                    (d, value, None)
                }
            };
            let gauges = HealthGauges::read(&session, &value, self.backend);
            let health = self
                .observe(&session, value.clone(), now_unix_millis())
                .health;
            (health.source == Source::Live).then_some(LiveSample {
                session,
                health,
                gauges,
                value,
                events,
            })
        })
        .await
        .ok()
        .flatten()
    }

    #[cfg(all(test, unix))]
    pub(crate) async fn poll(&mut self) -> Observation {
        if let Some((d, reply)) = self.request(None).await {
            return self.observe(&d, reply, now_unix_millis());
        }
        self.missing()
    }

    fn missing(&self) -> Observation {
        Observation {
            health: model::classify(
                Sample {
                    health: None,
                    source: Source::Missing,
                    selected_backend: self.backend,
                    compatible: false,
                    restarted: false,
                    counters_reset: false,
                    previous_generation: None,
                },
                now_unix_millis(),
            ),
            counters: Counters::default(),
            delta: Counters::default(),
        }
    }

    #[cfg(all(test, unix))]
    pub(crate) async fn details(&mut self, limit: usize) -> Option<Details> {
        let (d, snapshot, events, now) = self.summary(limit, None).await?;
        let observation = self.observe(&d, snapshot, now);
        if observation.health.validity == Validity::Missing {
            return None;
        }
        Some(Details {
            observation,
            events,
        })
    }

    async fn summary(
        &self,
        limit: usize,
        cycle: Option<&DiscoveryCycle>,
    ) -> Option<(
        LocalDiagnosticsDiscovery,
        Value,
        Vec<Timed<EventHeader>>,
        u64,
    )> {
        let limit = limit.min(EVENT_LIMIT);
        let (d, mut reply) = self.request_for(Some(limit), None, cycle).await?;
        let now = now_unix_millis();
        let snapshot = reply.get_mut("snapshot")?.take();
        if snapshot.get("schema_version")?.as_u64()?
            != u64::from(DIAGNOSTICS_RUNTIME_SNAPSHOT_SCHEMA_VERSION)
        {
            return None;
        }
        let generated = snapshot.get("generated_unix_ms")?.as_u64()?;
        if generated < d.started_unix_ms
            || generated > now
            || snapshot["write_path"]["publisher_pid"].as_u64()? != u64::from(d.pid)
        {
            return None;
        }
        let events = event_headers(
            reply.get("events")?,
            limit,
            d.started_unix_ms,
            Source::Live,
            now,
        )?;
        Some((d, snapshot, events, now))
    }

    fn observe(&mut self, d: &LocalDiagnosticsDiscovery, value: Value, now: u64) -> Observation {
        let counters = Counters::read(&value);
        let Ok(h) = serde_json::from_value::<DiagnosticsHealthSnapshot>(value) else {
            return self.missing();
        };
        if h.generated_unix_ms < d.started_unix_ms
            || h.write_path.publisher_pid != 0 && h.write_path.publisher_pid != d.pid
        {
            return self.missing();
        }
        let prior = self.prior.as_ref();
        let restarted = prior.is_some_and(|p| {
            p.session != d.session_id || p.started != d.started_unix_ms || p.pid != d.pid
        });
        let previous = prior.filter(|_| !restarted);
        let delta = counters.difference(previous.map(|p| p.counters).unwrap_or_default());
        let reordered = previous.is_some_and(|p| h.generated_unix_ms < p.generated);
        let health = model::classify(
            Sample {
                health: Some(&h),
                source: if reordered {
                    Source::Retained
                } else {
                    Source::Live
                },
                selected_backend: self.backend,
                compatible: d.protocol_version == DIAGNOSTICS_DISCOVERY_VERSION,
                restarted,
                counters_reset: delta.is_none(),
                previous_generation: previous.and_then(|p| p.generation),
            },
            now,
        );
        if !reordered
            && health.age_ms.is_some_and(|age| age <= model::MAX_AGE_MS)
            && matches!(
                health.validity,
                Validity::Fresh | Validity::Reset | Validity::Restarted
            )
        {
            self.prior = Some(Baseline {
                session: d.session_id.clone(),
                started: d.started_unix_ms,
                pid: d.pid,
                generated: h.generated_unix_ms,
                generation: health.generation.or(previous.and_then(|p| p.generation)),
                counters,
            });
        }
        let delta = if health.validity == Validity::Fresh {
            delta.unwrap_or_default()
        } else {
            Counters::default()
        };
        Observation {
            health,
            counters,
            delta,
        }
    }
}

impl<T> Timed<T> {
    fn new(source: Source, generated_unix_ms: u64, now: u64, value: T) -> Option<Self> {
        (generated_unix_ms != 0).then(|| Self {
            source,
            generated_unix_ms,
            age_ms: now.checked_sub(generated_unix_ms),
            value,
        })
    }
}

/// Decode already supplied runtime v2 JSON without using serde defaults as counters.
/// No file or mount access, and no retained result is used as a live baseline.
pub(crate) fn retained_runtime(input: &[u8], now: u64) -> Option<Timed<Counters>> {
    if input.len() > FRAME_LIMIT {
        return None;
    }
    let snapshot: Value = serde_json::from_slice(input).ok()?;
    if snapshot["schema_version"] != DIAGNOSTICS_RUNTIME_SNAPSHOT_SCHEMA_VERSION {
        return None;
    }
    Timed::new(
        Source::Retained,
        snapshot["generated_unix_ms"].as_u64()?,
        now,
        Counters::read(&snapshot),
    )
}

pub(crate) fn retained_events(input: &[u8], now: u64) -> Option<Vec<Timed<EventHeader>>> {
    if input.len() > FRAME_LIMIT {
        return None;
    }
    let events: Value = serde_json::from_slice(input).ok()?;
    event_headers(&events, EVENT_LIMIT, 0, Source::Retained, now)
}

fn event_headers(
    events: &Value,
    limit: usize,
    started: u64,
    source: Source,
    now: u64,
) -> Option<Vec<Timed<EventHeader>>> {
    let events = events.as_array()?;
    if events.len() > limit {
        return None;
    }
    let mut headers = Vec::with_capacity(events.len());
    for value in events {
        let header = EventHeader::deserialize(value).ok()?;
        let time = header.generated_unix_ms;
        if time != 0 && time < started {
            continue;
        }
        if header.kind.len() > 128 || header.subsystem.len() > 128 {
            return None;
        }
        headers.push(Timed::new(source, time, now, header)?);
    }
    Some(headers)
}

/// Runtime stats v1 supplied by the caller, never read through a mounted path.
pub(crate) fn retained_stats(input: &str, now: u64) -> Option<Timed<Counters>> {
    if input.len() > FRAME_LIMIT
        || !input.lines().any(|l| {
            l.split_whitespace()
                .take(2)
                .eq(["gauge", "system.schema_version"])
        })
    {
        return None;
    }
    let s = RuntimeStatsSnapshot::parse_text(input).ok()?;
    if s.schema_version != studiofs_vfs::RUNTIME_STATS_SCHEMA_VERSION || s.generated_unix_ms == 0 {
        return None;
    }
    let read = |section: &studiofs_vfs::RuntimeStatsSection, key: &str, unit: &str| {
        section
            .counters
            .get(key)
            .filter(|m| m.unit == unit)
            .map(|m| m.value)
    };
    Timed::new(
        Source::Retained,
        s.generated_unix_ms,
        now,
        Counters {
            accepted_bytes: read(&s.vfs_write, "accepted_bytes", "bytes"),
            completed_uploads: read(&s.upload_queue, "completed", "count"),
            completed_bytes: read(&s.upload_queue, "completed_bytes", "bytes"),
        },
    )
}

#[cfg(test)]
mod tests;
