use super::*;

#[derive(Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum DiagnosticsRequest {
    Byos(ByosRequest),
    Tier {
        auth_token: String,
        query: studiofs_vfs::vfs::tier::TierQuery,
    },
    Find(Box<find::FindRequest>),
    SessionInfo {
        auth_token: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        max_protocol_version: Option<u32>,
    },
    PathStatus {
        auth_token: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        path: Option<String>,
        #[serde(default)]
        recursive: bool,
        #[serde(skip_serializing_if = "Option::is_none")]
        node_budget: Option<usize>,
        #[serde(skip_serializing_if = "Option::is_none")]
        cursor: Option<String>,
    },
    WaitSynced {
        auth_token: String,
        #[serde(skip_serializing_if = "Option::is_none")]
        path: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        token: Option<String>,
        #[serde(skip_serializing_if = "Option::is_none")]
        node_budget: Option<usize>,
        /// Milliseconds. The server also caps an explicit timeout.
        #[serde(skip_serializing_if = "Option::is_none")]
        step_timeout: Option<u64>,
    },
    SnapshotFormatInfo {
        auth_token: String,
    },
    ListWorkflows {
        auth_token: String,
    },
    Health {
        auth_token: String,
    },
    // A distinct tag makes old v5 hosts fail closed instead of ignoring a
    // projection flag and starting the expert RuntimeSnapshot scans.
    RuntimeSummary {
        auth_token: String,
        limit: usize,
    },
    RuntimeSnapshot {
        auth_token: String,
    },
    RecentEvents {
        auth_token: String,
        limit: Option<usize>,
    },
    EvidenceView {
        auth_token: String,
        lease_id: String,
        run_id: String,
        request: DiagnosticsEvidenceRequest,
    },
    MaterializeReport {
        auth_token: String,
        lease_id: String,
        run_id: String,
    },
    CompareRunSpan {
        auth_token: String,
        lease_id: String,
        request: DiagnosticsCompareRunSpanRequest,
    },
    AcquireController {
        auth_token: String,
        client_name: String,
        ttl_ms: Option<u64>,
    },
    RenewController {
        auth_token: String,
        lease_id: String,
        ttl_ms: Option<u64>,
    },
    SetPayloadLimits {
        auth_token: String,
        lease_id: String,
        upload_mbps: Option<u64>,
        download_mbps: Option<u64>,
    },
    CreateCase {
        auth_token: String,
        lease_id: String,
        title: String,
        problem_statement: Option<String>,
        workload_identity: Option<String>,
        target_environment: Option<String>,
    },
    CreateRun {
        auth_token: String,
        lease_id: String,
        case_id: String,
        run_workload_identity: Option<String>,
    },
    StartWorkflow {
        auth_token: String,
        lease_id: String,
        run_id: String,
        workflow_id: String,
    },
    GetWorkflowRun {
        auth_token: String,
        lease_id: String,
        workflow_run_id: String,
    },
    AdvanceWorkflowStep {
        auth_token: String,
        lease_id: String,
        workflow_run_id: String,
        step_id: String,
    },
    AcknowledgeManualStep {
        auth_token: String,
        lease_id: String,
        workflow_run_id: String,
        step_id: String,
        actor: Option<String>,
        note: Option<String>,
    },
    AbortWorkflow {
        auth_token: String,
        lease_id: String,
        workflow_run_id: String,
        reason: Option<String>,
    },
    CompleteWorkflow {
        auth_token: String,
        lease_id: String,
        workflow_run_id: String,
    },
    CreateHypothesis {
        auth_token: String,
        lease_id: String,
        case_id: String,
        statement: String,
        expected_signal: String,
        supporting_evidence: Vec<DiagnosticsEvidenceReference>,
    },
    UpdateHypothesisStatus {
        auth_token: String,
        lease_id: String,
        hypothesis_id: String,
        status: InvestigationHypothesisStatus,
        actor: Option<String>,
        reason: Option<String>,
        supporting_evidence: Vec<DiagnosticsEvidenceReference>,
    },
    StartProfilingWindow {
        auth_token: String,
        lease_id: String,
        run_id: String,
        request: StartProfilingWindowRequest,
    },
    StopProfilingWindow {
        auth_token: String,
        lease_id: String,
        window_id: String,
    },
    ProfilingStatus {
        auth_token: String,
    },
    InvokeSafeAction {
        auth_token: String,
        lease_id: String,
        run_id: String,
        action: SafeDebugActionRequest,
    },
    AppendTimelineEntry {
        auth_token: String,
        lease_id: String,
        run_id: String,
        source: TimelineEntrySource,
        kind: TimelineEntryKind,
        title: String,
        body: Option<String>,
        actor: Option<String>,
        reason: Option<String>,
    },
    ScratchPromote {
        auth_token: String,
        path: String,
    },
    ScratchList {
        auth_token: String,
        path: Option<String>,
    },
    ScratchListOrphans {
        auth_token: String,
        path: Option<String>,
    },
    ScratchClean {
        auth_token: String,
        path: Option<String>,
        older_than_secs: Option<u64>,
    },
    ScratchRestore {
        auth_token: String,
        orphan: String,
        target_path: Option<String>,
    },
}

#[derive(Debug, Serialize, Deserialize)]
#[serde(tag = "type", rename_all = "snake_case")]
pub(super) enum DiagnosticsResponse {
    Tier {
        report: Box<studiofs_vfs::vfs::tier::TierReport>,
    },
    FindBatch {
        entries: Vec<find::FindEntry>,
    },
    FindDone(find::FindStats),
    PathStatus(paths::PathPage),
    WaitSynced(paths::WaitStep),
    SessionInfo {
        session: DiagnosticsSessionInfo,
    },
    SnapshotFormatInfo {
        format_info: Box<FormatInfo>,
    },
    WorkflowPresets {
        workflows: Vec<InvestigationWorkflowPreset>,
    },
    Health {
        health: Box<DiagnosticsHealthSnapshot>,
    },
    RuntimeSummary {
        snapshot: Box<RuntimeSummary>,
        events: Vec<EventHeader>,
    },
    RuntimeSnapshot {
        snapshot: Box<DiagnosticsRuntimeSnapshot>,
    },
    RecentEvents {
        events: Vec<DiagnosticsRecentEvent>,
    },
    EvidenceView {
        view: Box<DiagnosticsEvidenceView>,
    },
    InvestigationReport {
        report: Box<InvestigationReport>,
    },
    InvestigationSpanComparison {
        comparison: Box<InvestigationSpanComparison>,
    },
    ControllerLease {
        lease: ControllerLease,
    },
    PayloadLimits {
        upload_mbps: u64,
        download_mbps: u64,
    },
    InvestigationCase {
        case: Box<InvestigationCase>,
    },
    InvestigationRun {
        run: Box<InvestigationRun>,
    },
    WorkflowRun {
        workflow: Box<InvestigationWorkflowRun>,
    },
    InvestigationHypothesis {
        hypothesis: Box<InvestigationHypothesis>,
    },
    ProfilingWindow {
        window: Box<ProfilingWindowRecord>,
    },
    ProfilingStatus {
        status: Box<DiagnosticsProfilingStatus>,
    },
    SafeDebugAction {
        outcome: Box<SafeDebugActionOutcome>,
    },
    TimelineEntry {
        entry: TimelineEntry,
    },
    ScratchPromote {
        outcome: studiofs_vfs::ScratchPromotePathOutcome,
    },
    ScratchList {
        entries: Vec<studiofs_vfs::ScratchListEntry>,
    },
    ScratchListOrphans {
        orphans: Vec<studiofs_vfs::ScratchOrphanSummary>,
    },
    ScratchClean {
        outcome: studiofs_vfs::ScratchCleanOutcome,
    },
    ScratchRestore {
        outcome: studiofs_vfs::ScratchRestoreOutcome,
    },
    /// The affected attachment; absent for a successful check.
    Byos {
        #[serde(default, skip_serializing_if = "Option::is_none")]
        attachment: Option<ByosAttachmentStatus>,
    },
    Error {
        code: String,
        message: String,
    },
}

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct ByosRequest {
    pub auth_token: String,
    pub request: ByosOperation,
}
