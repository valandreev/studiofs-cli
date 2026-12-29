use super::*;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "transport", rename_all = "snake_case")]
pub(crate) enum LocalDiagnosticsEndpoint {
    #[cfg(unix)]
    UnixSocket { path: String },
    #[cfg(windows)]
    WindowsNamedPipe { name: String },
}

#[derive(Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct LocalDiagnosticsDiscovery {
    pub protocol_version: u32,
    pub session_id: String,
    pub volume: String,
    pub volume_uuid: String,
    #[serde(default)]
    pub bridge: String,
    pub mount_point: String,
    pub pid: u32,
    pub cache_path: String,
    pub read_only: bool,
    pub started_unix_ms: u64,
    pub endpoint: LocalDiagnosticsEndpoint,
    pub auth_token: String,
}

impl LocalDiagnosticsDiscovery {
    pub(super) fn matches_session(&self, session: &DiagnosticsSessionInfo) -> bool {
        self.session_id == session.session_id
            && self.volume == session.volume
            && self.volume_uuid == session.volume_uuid
            && self.pid == session.pid
            && self.started_unix_ms == session.started_unix_ms
            && self.mount_point == session.mount_point
            && self.cache_path == session.cache_path
            && self.read_only == session.read_only
            && self.bridge == session.bridge
    }
}

impl std::fmt::Debug for LocalDiagnosticsDiscovery {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("LocalDiagnosticsDiscovery")
            .field("protocol_version", &self.protocol_version)
            .field("pid", &self.pid)
            .field("read_only", &self.read_only)
            .field("auth_token", &"<redacted>")
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct ControllerLease {
    pub lease_id: String,
    pub client_name: String,
    pub ttl_ms: u64,
    pub expires_unix_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsSessionInfo {
    pub protocol_version: u32,
    pub session_id: String,
    pub volume: String,
    pub volume_uuid: String,
    #[serde(default)]
    pub bridge: String,
    pub mount_point: String,
    pub pid: u32,
    pub cache_path: String,
    pub read_only: bool,
    pub started_unix_ms: u64,
    pub controller: Option<ControllerLease>,
}

#[derive(Debug, Clone, Default, Serialize)]
pub(crate) struct DiagnosticsSyncSafety {
    pub state: studiofs_vfs::VfsSyncSafetyState,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub generation: Option<u64>,
    pub reasons: Vec<studiofs_vfs::VfsSyncSafetyReason>,
}

impl From<studiofs_vfs::VfsSyncSafetySnapshot> for DiagnosticsSyncSafety {
    fn from(proof: studiofs_vfs::VfsSyncSafetySnapshot) -> Self {
        Self {
            state: proof.state,
            generation: Some(proof.generation),
            reasons: proof.reasons,
        }
    }
}

// The VFS wire defaults conflate an absent generation with an explicit zero.
// Require all three fields for a positive verdict, retaining negative evidence.
fn decode_sync_safety<'de, D: serde::Deserializer<'de>>(
    deserializer: D,
) -> Result<DiagnosticsSyncSafety, D::Error> {
    use studiofs_vfs::{VfsSyncSafetyReason, VfsSyncSafetyState};

    #[derive(Deserialize)]
    struct Proof {
        state: Option<VfsSyncSafetyState>,
        generation: Option<u64>,
        reasons: Option<Vec<VfsSyncSafetyReason>>,
    }

    let proof = Proof::deserialize(deserializer)?;
    let mut state = proof.state.unwrap_or_default();
    if state == VfsSyncSafetyState::Safe && (proof.generation.is_none() || proof.reasons.is_none())
    {
        state = VfsSyncSafetyState::Unknown;
    }
    Ok(DiagnosticsSyncSafety {
        state,
        generation: proof.generation,
        reasons: proof.reasons.unwrap_or_default(),
    })
}

/// Coverage belongs to diagnostics. Older producers omit the marker.
#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsUpload {
    #[serde(flatten)]
    pub stats: VfsUploadStats,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub pending_upload_bytes_complete: Option<bool>,
}

impl std::ops::Deref for DiagnosticsUpload {
    type Target = VfsUploadStats;
    fn deref(&self) -> &Self::Target {
        &self.stats
    }
}

impl std::ops::DerefMut for DiagnosticsUpload {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.stats
    }
}

#[derive(Debug, Clone, Default)]
pub(crate) struct DiagnosticsWritePath {
    pub snapshot: VfsWritePathObservabilitySnapshot,
    pub fuse_async_write_available: Option<bool>,
    pub pending_upload_bytes_complete: Option<bool>,
}

impl std::ops::Deref for DiagnosticsWritePath {
    type Target = VfsWritePathObservabilitySnapshot;
    fn deref(&self) -> &Self::Target {
        &self.snapshot
    }
}

impl std::ops::DerefMut for DiagnosticsWritePath {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.snapshot
    }
}

// The VFS snapshot already owns the upload key. Flattening a second upload
// object would emit duplicate keys and lose either counters or coverage.
impl Serialize for DiagnosticsWritePath {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let mut value = serde_json::to_value(&self.snapshot).map_err(serde::ser::Error::custom)?;
        if let Some(available) = self.fuse_async_write_available {
            value["fuse_async_write_available"] = available.into();
        }
        if let Some(complete) = self.pending_upload_bytes_complete {
            value["upload"]["pending_upload_bytes_complete"] = complete.into();
        }
        value.serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for DiagnosticsWritePath {
    fn deserialize<D: serde::Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let value = serde_json::Value::deserialize(deserializer)?;
        let fuse_async_write_available =
            Option::<bool>::deserialize(&value["fuse_async_write_available"])
                .map_err(serde::de::Error::custom)?;
        let pending_upload_bytes_complete =
            Option::<bool>::deserialize(&value["upload"]["pending_upload_bytes_complete"])
                .map_err(serde::de::Error::custom)?;
        let snapshot = VfsWritePathObservabilitySnapshot::deserialize(value)
            .map_err(serde::de::Error::custom)?;
        Ok(Self {
            snapshot,
            fuse_async_write_available,
            pending_upload_bytes_complete,
        })
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsHealthSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<crate::tier_status::Tier>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub byos: Vec<ByosAttachmentStatus>,
    pub generated_unix_ms: u64,
    pub ingress: VfsIngressStats,
    pub upload: DiagnosticsUpload,
    pub file_sessions: VfsFileSessionStats,
    pub foreground_reads: VfsForegroundReadProtectionStats,
    pub write_path: DiagnosticsWritePath,
    /// Mount-local replication backlog and file-session telemetry.
    #[serde(default)]
    pub synchronization: DiagnosticsSynchronizationSnapshot,
    /// Missing legacy telemetry cannot certify synchronization completion.
    #[serde(default, deserialize_with = "decode_sync_safety")]
    pub sync_safety: DiagnosticsSyncSafety,
    /// Mount-local replication and invalidation coherence health.
    #[serde(default)]
    pub coherence: CoherenceHealthSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsCacheSnapshot {
    pub state: VfsCacheStateSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsSynchronizationSnapshot {
    pub state: VfsSynchronizationStateSnapshot,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsProcessSnapshot {
    pub cpu_percent: f64,
    pub rss_bytes: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsRuntimeSnapshot {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tier: Option<crate::tier_status::Tier>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub byos: Vec<ByosAttachmentStatus>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cache_scrub: Option<studiofs_vfs::VfsCacheScrubSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scratch_auto_promote: Option<studiofs_vfs::VfsScratchAutoPromoteSnapshot>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scratch_status: Option<studiofs_vfs::VfsScratchStatusSnapshot>,
    #[serde(default)]
    pub logical_quota: Option<studiofs_vfs::LogicalQuotaStatus>,
    pub schema_version: u32,
    pub generated_unix_ms: u64,
    #[serde(default)]
    pub process: DiagnosticsProcessSnapshot,
    pub ingress: VfsIngressStats,
    pub write_path: DiagnosticsWritePath,
    pub upload: DiagnosticsUpload,
    #[serde(default)]
    pub zeroio: VfsZeroIoRuntimeSnapshot,
    pub cache: DiagnosticsCacheSnapshot,
    pub synchronization: DiagnosticsSynchronizationSnapshot,
    /// Mount-owned proof of outbound remote durability; absent legacy telemetry is unknown.
    #[serde(default, deserialize_with = "decode_sync_safety")]
    pub sync_safety: DiagnosticsSyncSafety,
    /// Canonical mount-local replication and invalidation coherence health.
    ///
    /// `synchronization.state.coherence` is retained as a compatibility mirror
    /// for consumers that already read synchronization state.
    #[serde(default)]
    pub coherence: CoherenceHealthSnapshot,
}

impl DiagnosticsRuntimeSnapshot {
    #[cfg(test)]
    pub(super) fn from_health(health: DiagnosticsHealthSnapshot) -> Self {
        Self {
            cache_scrub: None,
            scratch_auto_promote: None,
            scratch_status: None,
            logical_quota: None,
            schema_version: DIAGNOSTICS_RUNTIME_SNAPSHOT_SCHEMA_VERSION,
            tier: health.tier,
            byos: health.byos,
            generated_unix_ms: health.generated_unix_ms,
            sync_safety: health.sync_safety,
            process: DiagnosticsProcessSnapshot::default(),
            ingress: health.ingress,
            write_path: health.write_path,
            cache: DiagnosticsCacheSnapshot::default(),
            synchronization: health.synchronization,
            coherence: health.coherence,
            upload: health.upload,
            zeroio: VfsZeroIoRuntimeSnapshot::default(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsRecentEvent {
    pub sequence: u64,
    pub generated_unix_ms: u64,
    pub subsystem: String,
    pub kind: String,
    pub title: String,
    #[serde(default)]
    pub fields: serde_json::Value,
}

impl From<VfsRuntimeEvent> for DiagnosticsRecentEvent {
    fn from(value: VfsRuntimeEvent) -> Self {
        Self {
            sequence: value.sequence,
            generated_unix_ms: value.generated_unix_ms,
            subsystem: value.subsystem,
            kind: value.kind,
            title: value.title,
            fields: value.fields,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct EventHeader {
    pub sequence: u64,
    pub generated_unix_ms: u64,
    pub subsystem: String,
    pub kind: String,
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct RuntimeSummary {
    pub schema_version: u32,
    #[serde(flatten)]
    pub health: DiagnosticsHealthSnapshot,
}

pub(crate) trait DiagnosticsDataSource: Send + Sync + 'static {
    fn session_info(&self) -> DiagnosticsSessionInfo;
    fn path_diagnostics(&self) -> Option<&paths::PathDiagnostics> {
        None
    }
    fn snapshot_format_info(&self) -> Result<FormatInfo> {
        Err(anyhow!(
            "snapshot metadata is unavailable for this diagnostics session"
        ))
    }
    fn health_snapshot(&self) -> DiagnosticsHealthSnapshot;
    fn runtime_snapshot(&self) -> DiagnosticsRuntimeSnapshot;
    fn event_headers(&self, _limit: usize) -> Vec<EventHeader> {
        Vec::new()
    }
    fn set_payload_limits(
        &self,
        _upload_mbps: Option<u64>,
        _download_mbps: Option<u64>,
    ) -> Result<(u64, u64)> {
        Err(anyhow!(
            "payload limit control is unavailable for this diagnostics session"
        ))
    }
    fn recent_events(&self, limit: usize) -> Vec<DiagnosticsRecentEvent>;
    fn environment_fingerprint(
        &self,
        case_workload_identity: Option<&str>,
        run_workload_identity: Option<&str>,
    ) -> EnvironmentFingerprint;

    fn reset_observability_counters(&self) -> std::result::Result<(), DiagnosticsActionError> {
        Err(DiagnosticsActionError::ResetUnavailable)
    }

    fn promote_scratch_path(&self, _path: &str) -> Result<studiofs_vfs::ScratchPromotePathOutcome> {
        Err(anyhow!(
            "scratch promote control is unavailable for this diagnostics session"
        ))
    }

    fn list_scratch_entries(
        &self,
        _path: Option<&str>,
    ) -> Result<Vec<studiofs_vfs::ScratchListEntry>> {
        Err(anyhow!(
            "scratch list control is unavailable for this diagnostics session"
        ))
    }

    fn list_scratch_orphans(
        &self,
        _path: Option<&str>,
    ) -> Result<Vec<studiofs_vfs::ScratchOrphanSummary>> {
        Err(anyhow!(
            "scratch orphan list control is unavailable for this diagnostics session"
        ))
    }

    fn clean_scratch_entries(
        &self,
        _path: Option<&str>,
        _older_than_secs: Option<u64>,
    ) -> Result<studiofs_vfs::ScratchCleanOutcome> {
        Err(anyhow!(
            "scratch clean control is unavailable for this diagnostics session"
        ))
    }

    fn restore_scratch_orphan(
        &self,
        _orphan: &str,
        _target_path: Option<&str>,
    ) -> Result<studiofs_vfs::ScratchRestoreOutcome> {
        Err(anyhow!(
            "scratch restore control is unavailable for this diagnostics session"
        ))
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct ProfilingBudget {
    pub duration_ms: u64,
    pub sample_rate_hz: Option<u32>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct StartProfilingWindowRequest {
    pub capture_mode: ProfilingCaptureMode,
    pub preset: DiagnosticsPreset,
    pub budget: ProfilingBudget,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsProfilingStatus {
    pub supported_presets: Vec<DiagnosticsPreset>,
    pub supported_capture_modes: Vec<ProfilingCaptureMode>,
    pub default_duration_ms: u64,
    pub max_duration_ms: u64,
    pub default_sample_rate_hz: u32,
    pub max_sample_rate_hz: u32,
    pub active_window: Option<ProfilingWindowRecord>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub(crate) struct DiagnosticsObjectIdentity {
    pub inode: Option<u64>,
    pub path: Option<String>,
    pub file_handle: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsMarkerSpan {
    pub start_sequence: u64,
    pub end_sequence: Option<u64>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub(crate) struct DiagnosticsEvidenceScope {
    pub subsystem: Option<String>,
    pub operation_type: Option<String>,
    pub object_identity: Option<DiagnosticsObjectIdentity>,
    pub marker_span: Option<DiagnosticsMarkerSpan>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsEvidenceBudget {
    pub max_recent_events: usize,
    pub max_timeline_entries: usize,
    pub max_profiling_windows: usize,
    pub max_derived_items_per_kind: usize,
}

impl Default for DiagnosticsEvidenceBudget {
    fn default() -> Self {
        Self {
            max_recent_events: DEFAULT_EVIDENCE_RECENT_EVENTS_LIMIT,
            max_timeline_entries: DEFAULT_EVIDENCE_TIMELINE_ENTRIES_LIMIT,
            max_profiling_windows: DEFAULT_EVIDENCE_PROFILING_WINDOWS_LIMIT,
            max_derived_items_per_kind: DEFAULT_EVIDENCE_DERIVED_ITEMS_PER_KIND,
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsEvidenceRequest {
    pub scope: DiagnosticsEvidenceScope,
    pub budget: DiagnosticsEvidenceBudget,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsResolvedMarkerSpan {
    pub start_sequence: u64,
    pub end_sequence: u64,
    pub start_unix_ms: u64,
    pub end_unix_ms: u64,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub(crate) struct DiagnosticsEvidenceScopeResolution {
    pub subsystem: Option<String>,
    pub operation_type: Option<String>,
    pub object_identity: Option<DiagnosticsObjectIdentity>,
    pub marker_span: Option<DiagnosticsResolvedMarkerSpan>,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq, Default)]
pub(crate) struct DiagnosticsEvidenceTruncation {
    pub recent_events: bool,
    pub timeline_entries: bool,
    pub profiling_windows: bool,
    pub queue_growth: bool,
    pub blocking_intervals: bool,
    pub hotspots: bool,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsEvidenceBudgetReport {
    pub requested: DiagnosticsEvidenceBudget,
    pub applied: DiagnosticsEvidenceBudget,
    pub truncation: DiagnosticsEvidenceTruncation,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum DiagnosticsEvidenceReferenceSource {
    RuntimeSnapshot,
    RecentEvent,
    TimelineEntry,
    ProfilingWindow,
    ProfilingArtifact,
    MarkerSnapshot,
    InvestigationSpanComparison,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsEvidenceReference {
    pub source: DiagnosticsEvidenceReferenceSource,
    pub id: String,
    pub field: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DiagnosticsEvidenceProfilingWindow {
    pub window: ProfilingWindowRecord,
    pub summary: Option<serde_json::Value>,
    pub load_error: Option<String>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsEvidenceRawView {
    #[serde(default)]
    pub snapshot_sections: serde_json::Map<String, serde_json::Value>,
    #[serde(default)]
    pub recent_events: Vec<DiagnosticsRecentEvent>,
    #[serde(default)]
    pub timeline_entries: Vec<TimelineEntry>,
    #[serde(default)]
    pub profiling_windows: Vec<DiagnosticsEvidenceProfilingWindow>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DiagnosticsQueueGrowthEpisode {
    pub subsystem: String,
    pub operation_type: String,
    pub start_event_sequence: u64,
    pub end_event_sequence: u64,
    pub start_pending_uploads: u64,
    pub end_pending_uploads: u64,
    pub delta_pending_uploads: i64,
    #[serde(default)]
    pub supporting_evidence: Vec<DiagnosticsEvidenceReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DiagnosticsBlockingInterval {
    pub subsystem: String,
    pub operation_type: String,
    pub total_blocked_ms: f64,
    pub max_blocked_ms: f64,
    #[serde(default)]
    pub supporting_evidence: Vec<DiagnosticsEvidenceReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DiagnosticsHotspotSummary {
    pub subsystem: String,
    pub operation_type: String,
    pub metric: String,
    pub score: f64,
    #[serde(default)]
    pub supporting_evidence: Vec<DiagnosticsEvidenceReference>,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub(crate) struct DiagnosticsDerivedEvidenceView {
    #[serde(default)]
    pub queue_growth: Vec<DiagnosticsQueueGrowthEpisode>,
    #[serde(default)]
    pub blocking_intervals: Vec<DiagnosticsBlockingInterval>,
    #[serde(default)]
    pub hotspots: Vec<DiagnosticsHotspotSummary>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct DiagnosticsEvidenceView {
    pub generated_unix_ms: u64,
    pub run_id: String,
    pub scope: DiagnosticsEvidenceScopeResolution,
    pub budget: DiagnosticsEvidenceBudgetReport,
    pub raw: DiagnosticsEvidenceRawView,
    pub derived: DiagnosticsDerivedEvidenceView,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct DiagnosticsCompareRunSpanRequest {
    pub baseline_run_id: String,
    pub candidate_run_id: String,
    pub start_marker_title: String,
    pub end_marker_title: String,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SafeLogVerbosity {
    Info,
    Debug,
    Trace,
}

impl SafeLogVerbosity {
    pub(crate) fn as_directive(self) -> &'static str {
        match self {
            Self::Info => "info",
            Self::Debug => "debug",
            Self::Trace => "trace",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SafeDebugActionKind {
    SetLogVerbosity,
    CaptureBundle,
    ResetObservabilityCounters,
    LightweightSelfCheck,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum SafeDebugActionStatus {
    Succeeded,
    Failed,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
#[serde(tag = "action", rename_all = "snake_case")]
pub(crate) enum SafeDebugActionRequest {
    SetLogVerbosity {
        level: SafeLogVerbosity,
    },
    CaptureBundle {
        actor: Option<String>,
        reason: Option<String>,
        recent_events_limit: Option<usize>,
    },
    ResetObservabilityCounters {
        actor: Option<String>,
        reason: Option<String>,
    },
    LightweightSelfCheck {
        actor: Option<String>,
        reason: Option<String>,
    },
}

impl SafeDebugActionRequest {
    pub(super) fn actor(&self) -> Option<&str> {
        match self {
            Self::SetLogVerbosity { .. } => None,
            Self::CaptureBundle { actor, .. }
            | Self::ResetObservabilityCounters { actor, .. }
            | Self::LightweightSelfCheck { actor, .. } => actor.as_deref(),
        }
    }

    pub(super) fn reason(&self) -> Option<&str> {
        match self {
            Self::SetLogVerbosity { .. } => None,
            Self::CaptureBundle { reason, .. }
            | Self::ResetObservabilityCounters { reason, .. }
            | Self::LightweightSelfCheck { reason, .. } => reason.as_deref(),
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct SafeDebugActionOutcome {
    pub action: SafeDebugActionKind,
    pub loud: bool,
    pub status: SafeDebugActionStatus,
    #[serde(default)]
    pub summary: serde_json::Value,
    pub artifact: Option<ProfileArtifactRecord>,
    pub error: Option<String>,
    pub audit_error: Option<String>,
}

#[derive(Debug, Clone, thiserror::Error, PartialEq, Eq)]
pub(crate) enum DiagnosticsActionError {
    #[error("observability counter reset is unavailable for this session")]
    ResetUnavailable,
}

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(super) struct SafeActionAuditBody {
    pub(super) status: SafeDebugActionStatus,
    pub(super) summary: serde_json::Value,
    pub(super) artifact: Option<ProfileArtifactRecord>,
    pub(super) error: Option<String>,
    pub(super) audit_error: Option<String>,
}

#[derive(Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ByosOperation {
    Connect,
    Disconnect,
}

pub(crate) fn byos_unavailable() -> DiagnosticsClientError {
    DiagnosticsClientError {
        code: "feature_unavailable".into(),
        message: "BYOS is disabled until all supported writers can protect attachment paths (ADR 0024). Wait for a compatible release. Do not supply credentials.".into(),
    }
}

/// Only public attachment metadata. Never include provider errors or credential references.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub(crate) struct ByosAttachmentStatus {
    pub path: String,
    pub attachment_id: Uuid,
    pub generation: u64,
    pub bucket: String,
    pub prefix: String,
    pub credential_state: ByosCredentialState,
    pub health: ByosHealth,
    pub skipped_incompatible_names: u64,
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ByosCredentialState {
    Present,
    Missing,
    Revoked,
}

impl ByosCredentialState {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Present => "present",
            Self::Missing => "missing",
            Self::Revoked => "revoked",
        }
    }
}

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum ByosHealth {
    Healthy,
    Unavailable,
}

impl ByosHealth {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::Healthy => "healthy",
            Self::Unavailable => "unavailable",
        }
    }
}
