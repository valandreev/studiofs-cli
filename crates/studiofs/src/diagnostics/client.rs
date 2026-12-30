use super::*;
use studiofs_vfs::find::{FilterError, FindFilters};

/// Validate once before discovery, even when there is no running mount.
pub(crate) struct FindQuery {
    filters: FindFilters,
    node_budget: Option<usize>,
}

impl FindQuery {
    pub(crate) fn new(
        filters: FindFilters,
        node_budget: Option<usize>,
    ) -> Result<Self, FilterError> {
        filters.compile()?;
        Ok(Self {
            filters,
            node_budget,
        })
    }
}

#[derive(Debug, Clone)]
pub(crate) struct LocalDiagnosticsClient {
    discovery: LocalDiagnosticsDiscovery,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct DiagnosticsClientError {
    pub code: String,
    pub message: String,
}

impl std::fmt::Display for DiagnosticsClientError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}: {}", self.code, self.message)
    }
}

impl std::error::Error for DiagnosticsClientError {}

impl LocalDiagnosticsClient {
    pub(crate) fn new(discovery: LocalDiagnosticsDiscovery) -> Self {
        Self { discovery }
    }

    pub(crate) async fn session_info(&self) -> Result<DiagnosticsSessionInfo> {
        match self
            .send(DiagnosticsRequest::SessionInfo {
                auth_token: self.discovery.auth_token.clone(),
                max_protocol_version: None,
            })
            .await?
        {
            DiagnosticsResponse::SessionInfo { session } => Ok(session),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn snapshot_format_info(&self) -> Result<FormatInfo> {
        match self
            .send(DiagnosticsRequest::SnapshotFormatInfo {
                auth_token: self.discovery.auth_token.clone(),
            })
            .await?
        {
            DiagnosticsResponse::SnapshotFormatInfo { format_info } => Ok(*format_info),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn list_workflows(&self) -> Result<Vec<InvestigationWorkflowPreset>> {
        match self
            .send(DiagnosticsRequest::ListWorkflows {
                auth_token: self.discovery.auth_token.clone(),
            })
            .await?
        {
            DiagnosticsResponse::WorkflowPresets { workflows } => Ok(workflows),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn health(&self) -> Result<DiagnosticsHealthSnapshot> {
        match self
            .send(DiagnosticsRequest::Health {
                auth_token: self.discovery.auth_token.clone(),
            })
            .await?
        {
            DiagnosticsResponse::Health { health } => Ok(*health),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn runtime_snapshot(&self) -> Result<DiagnosticsRuntimeSnapshot> {
        match self
            .send(DiagnosticsRequest::RuntimeSnapshot {
                auth_token: self.discovery.auth_token.clone(),
            })
            .await?
        {
            DiagnosticsResponse::RuntimeSnapshot { snapshot } => Ok(*snapshot),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn recent_events(
        &self,
        limit: Option<usize>,
    ) -> Result<Vec<DiagnosticsRecentEvent>> {
        match self
            .send(DiagnosticsRequest::RecentEvents {
                auth_token: self.discovery.auth_token.clone(),
                limit,
            })
            .await?
        {
            DiagnosticsResponse::RecentEvents { events } => Ok(events),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn evidence_view(
        &self,
        lease_id: &str,
        run_id: &str,
        request: DiagnosticsEvidenceRequest,
    ) -> Result<DiagnosticsEvidenceView> {
        match self
            .send(DiagnosticsRequest::EvidenceView {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                run_id: run_id.to_string(),
                request,
            })
            .await?
        {
            DiagnosticsResponse::EvidenceView { view } => Ok(*view),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn acquire_controller(
        &self,
        client_name: &str,
        ttl: Duration,
    ) -> Result<ControllerLease> {
        self.try_acquire_controller(client_name, ttl)
            .await
            .map_err(anyhow::Error::from)
    }

    pub(crate) async fn try_acquire_controller(
        &self,
        client_name: &str,
        ttl: Duration,
    ) -> std::result::Result<ControllerLease, DiagnosticsClientError> {
        match self
            .send(DiagnosticsRequest::AcquireController {
                auth_token: self.discovery.auth_token.clone(),
                client_name: client_name.to_string(),
                ttl_ms: Some(ttl.as_millis().try_into().unwrap_or(MAX_LEASE_TTL_MS)),
            })
            .await
        {
            Ok(DiagnosticsResponse::ControllerLease { lease }) => Ok(lease),
            Ok(DiagnosticsResponse::Error { code, message }) => {
                Err(DiagnosticsClientError { code, message })
            }
            Ok(other) => Err(DiagnosticsClientError {
                code: "unexpected_response".to_string(),
                message: format!("unexpected diagnostics response: {other:?}"),
            }),
            Err(error) => Err(DiagnosticsClientError {
                code: "transport".to_string(),
                message: error.to_string(),
            }),
        }
    }

    pub(crate) async fn renew_controller(
        &self,
        lease_id: &str,
        ttl: Duration,
    ) -> Result<ControllerLease> {
        match self
            .send(DiagnosticsRequest::RenewController {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                ttl_ms: Some(ttl.as_millis().try_into().unwrap_or(MAX_LEASE_TTL_MS)),
            })
            .await?
        {
            DiagnosticsResponse::ControllerLease { lease } => Ok(lease),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn set_payload_limits(
        &self,
        lease_id: &str,
        upload_mbps: Option<u64>,
        download_mbps: Option<u64>,
    ) -> Result<(u64, u64)> {
        match self
            .send(DiagnosticsRequest::SetPayloadLimits {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                upload_mbps,
                download_mbps,
            })
            .await?
        {
            DiagnosticsResponse::PayloadLimits {
                upload_mbps,
                download_mbps,
            } => Ok((upload_mbps, download_mbps)),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn materialize_report(
        &self,
        lease_id: &str,
        run_id: &str,
    ) -> Result<InvestigationReport> {
        match self
            .send(DiagnosticsRequest::MaterializeReport {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                run_id: run_id.to_string(),
            })
            .await?
        {
            DiagnosticsResponse::InvestigationReport { report } => Ok(*report),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn compare_run_span(
        &self,
        lease_id: &str,
        request: DiagnosticsCompareRunSpanRequest,
    ) -> Result<InvestigationSpanComparison> {
        match self
            .send(DiagnosticsRequest::CompareRunSpan {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                request,
            })
            .await?
        {
            DiagnosticsResponse::InvestigationSpanComparison { comparison } => Ok(*comparison),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn create_case(
        &self,
        lease_id: &str,
        title: &str,
        problem_statement: Option<String>,
        workload_identity: Option<String>,
        target_environment: Option<String>,
    ) -> Result<InvestigationCase> {
        match self
            .send(DiagnosticsRequest::CreateCase {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                title: title.to_string(),
                problem_statement,
                workload_identity,
                target_environment,
            })
            .await?
        {
            DiagnosticsResponse::InvestigationCase { case } => Ok(*case),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn create_run(
        &self,
        lease_id: &str,
        case_id: &str,
        run_workload_identity: Option<String>,
    ) -> Result<InvestigationRun> {
        match self
            .send(DiagnosticsRequest::CreateRun {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                case_id: case_id.to_string(),
                run_workload_identity,
            })
            .await?
        {
            DiagnosticsResponse::InvestigationRun { run } => Ok(*run),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn start_workflow(
        &self,
        lease_id: &str,
        run_id: &str,
        workflow_id: &str,
    ) -> Result<InvestigationWorkflowRun> {
        match self
            .send(DiagnosticsRequest::StartWorkflow {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                run_id: run_id.to_string(),
                workflow_id: workflow_id.to_string(),
            })
            .await?
        {
            DiagnosticsResponse::WorkflowRun { workflow } => Ok(*workflow),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn workflow_run(
        &self,
        lease_id: &str,
        workflow_run_id: &str,
    ) -> Result<InvestigationWorkflowRun> {
        match self
            .send(DiagnosticsRequest::GetWorkflowRun {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                workflow_run_id: workflow_run_id.to_string(),
            })
            .await?
        {
            DiagnosticsResponse::WorkflowRun { workflow } => Ok(*workflow),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn advance_workflow_step(
        &self,
        lease_id: &str,
        workflow_run_id: &str,
        step_id: &str,
    ) -> Result<InvestigationWorkflowRun> {
        match self
            .send(DiagnosticsRequest::AdvanceWorkflowStep {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                workflow_run_id: workflow_run_id.to_string(),
                step_id: step_id.to_string(),
            })
            .await?
        {
            DiagnosticsResponse::WorkflowRun { workflow } => Ok(*workflow),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn acknowledge_manual_step(
        &self,
        lease_id: &str,
        workflow_run_id: &str,
        step_id: &str,
        actor: Option<String>,
        note: Option<String>,
    ) -> Result<InvestigationWorkflowRun> {
        match self
            .send(DiagnosticsRequest::AcknowledgeManualStep {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                workflow_run_id: workflow_run_id.to_string(),
                step_id: step_id.to_string(),
                actor,
                note,
            })
            .await?
        {
            DiagnosticsResponse::WorkflowRun { workflow } => Ok(*workflow),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn abort_workflow(
        &self,
        lease_id: &str,
        workflow_run_id: &str,
        reason: Option<String>,
    ) -> Result<InvestigationWorkflowRun> {
        match self
            .send(DiagnosticsRequest::AbortWorkflow {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                workflow_run_id: workflow_run_id.to_string(),
                reason,
            })
            .await?
        {
            DiagnosticsResponse::WorkflowRun { workflow } => Ok(*workflow),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn complete_workflow(
        &self,
        lease_id: &str,
        workflow_run_id: &str,
    ) -> Result<InvestigationWorkflowRun> {
        match self
            .send(DiagnosticsRequest::CompleteWorkflow {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                workflow_run_id: workflow_run_id.to_string(),
            })
            .await?
        {
            DiagnosticsResponse::WorkflowRun { workflow } => Ok(*workflow),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn create_hypothesis(
        &self,
        lease_id: &str,
        case_id: &str,
        statement: String,
        expected_signal: String,
        supporting_evidence: Vec<DiagnosticsEvidenceReference>,
    ) -> Result<InvestigationHypothesis> {
        match self
            .send(DiagnosticsRequest::CreateHypothesis {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                case_id: case_id.to_string(),
                statement,
                expected_signal,
                supporting_evidence,
            })
            .await?
        {
            DiagnosticsResponse::InvestigationHypothesis { hypothesis } => Ok(*hypothesis),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn update_hypothesis_status(
        &self,
        lease_id: &str,
        hypothesis_id: &str,
        status: InvestigationHypothesisStatus,
        actor: Option<String>,
        reason: Option<String>,
        supporting_evidence: Vec<DiagnosticsEvidenceReference>,
    ) -> Result<InvestigationHypothesis> {
        match self
            .send(DiagnosticsRequest::UpdateHypothesisStatus {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                hypothesis_id: hypothesis_id.to_string(),
                status,
                actor,
                reason,
                supporting_evidence,
            })
            .await?
        {
            DiagnosticsResponse::InvestigationHypothesis { hypothesis } => Ok(*hypothesis),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn profiling_status(&self) -> Result<DiagnosticsProfilingStatus> {
        match self
            .send(DiagnosticsRequest::ProfilingStatus {
                auth_token: self.discovery.auth_token.clone(),
            })
            .await?
        {
            DiagnosticsResponse::ProfilingStatus { status } => Ok(*status),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn start_profiling_window(
        &self,
        lease_id: &str,
        run_id: &str,
        request: StartProfilingWindowRequest,
    ) -> Result<ProfilingWindowRecord> {
        match self
            .send(DiagnosticsRequest::StartProfilingWindow {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                run_id: run_id.to_string(),
                request,
            })
            .await?
        {
            DiagnosticsResponse::ProfilingWindow { window } => Ok(*window),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    #[allow(dead_code)]
    pub(crate) async fn stop_profiling_window(
        &self,
        lease_id: &str,
        window_id: &str,
    ) -> Result<ProfilingWindowRecord> {
        match self
            .send(DiagnosticsRequest::StopProfilingWindow {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                window_id: window_id.to_string(),
            })
            .await?
        {
            DiagnosticsResponse::ProfilingWindow { window } => Ok(*window),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) async fn invoke_safe_action(
        &self,
        lease_id: &str,
        run_id: &str,
        action: SafeDebugActionRequest,
    ) -> Result<SafeDebugActionOutcome> {
        if self.discovery.protocol_version < DIAGNOSTICS_SAFE_ACTIONS_PROTOCOL_VERSION {
            return Err(anyhow!(
                "safe debug actions require diagnostics protocol version {} or newer",
                DIAGNOSTICS_SAFE_ACTIONS_PROTOCOL_VERSION
            ));
        }
        match self
            .send(DiagnosticsRequest::InvokeSafeAction {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                run_id: run_id.to_string(),
                action,
            })
            .await?
        {
            DiagnosticsResponse::SafeDebugAction { outcome } => Ok(*outcome),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn append_timeline_entry(
        &self,
        lease_id: &str,
        run_id: &str,
        entry: NewTimelineEntry,
    ) -> Result<TimelineEntry> {
        match self
            .send(DiagnosticsRequest::AppendTimelineEntry {
                auth_token: self.discovery.auth_token.clone(),
                lease_id: lease_id.to_string(),
                run_id: run_id.to_string(),
                source: entry.source,
                kind: entry.kind,
                title: entry.title,
                body: entry.body,
                actor: entry.actor,
                reason: entry.reason,
            })
            .await?
        {
            DiagnosticsResponse::TimelineEntry { entry } => Ok(entry),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn promote_scratch_path(
        &self,
        path: &str,
    ) -> Result<studiofs_vfs::ScratchPromotePathOutcome> {
        match self
            .send(DiagnosticsRequest::ScratchPromote {
                auth_token: self.discovery.auth_token.clone(),
                path: path.to_string(),
            })
            .await?
        {
            DiagnosticsResponse::ScratchPromote { outcome } => Ok(outcome),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn list_scratch_entries(
        &self,
        path: Option<&str>,
    ) -> Result<Vec<studiofs_vfs::ScratchListEntry>> {
        match self
            .send(DiagnosticsRequest::ScratchList {
                auth_token: self.discovery.auth_token.clone(),
                path: path.map(str::to_string),
            })
            .await?
        {
            DiagnosticsResponse::ScratchList { entries } => Ok(entries),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn list_scratch_orphans(
        &self,
        path: Option<&str>,
    ) -> Result<Vec<studiofs_vfs::ScratchOrphanSummary>> {
        match self
            .send(DiagnosticsRequest::ScratchListOrphans {
                auth_token: self.discovery.auth_token.clone(),
                path: path.map(str::to_string),
            })
            .await?
        {
            DiagnosticsResponse::ScratchListOrphans { orphans } => Ok(orphans),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn clean_scratch_entries(
        &self,
        path: Option<&str>,
        older_than_secs: Option<u64>,
    ) -> Result<studiofs_vfs::ScratchCleanOutcome> {
        match self
            .send(DiagnosticsRequest::ScratchClean {
                auth_token: self.discovery.auth_token.clone(),
                path: path.map(str::to_string),
                older_than_secs,
            })
            .await?
        {
            DiagnosticsResponse::ScratchClean { outcome } => Ok(outcome),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(crate) async fn restore_scratch_orphan(
        &self,
        orphan: &str,
        target_path: Option<&str>,
    ) -> Result<studiofs_vfs::ScratchRestoreOutcome> {
        match self
            .send(DiagnosticsRequest::ScratchRestore {
                auth_token: self.discovery.auth_token.clone(),
                orphan: orphan.to_string(),
                target_path: target_path.map(str::to_string),
            })
            .await?
        {
            DiagnosticsResponse::ScratchRestore { outcome } => Ok(outcome),
            DiagnosticsResponse::Error { message, .. } => Err(anyhow!(message)),
            other => Err(anyhow!("unexpected diagnostics response: {other:?}")),
        }
    }

    pub(super) async fn send(&self, request: DiagnosticsRequest) -> Result<DiagnosticsResponse> {
        let path_request = matches!(
            request,
            DiagnosticsRequest::PathStatus { .. } | DiagnosticsRequest::WaitSynced { .. }
        );
        if matches!(request, DiagnosticsRequest::Find(_)) {
            anyhow::bail!("find requires a streaming connection");
        }
        let result = async {
            let stream = self
                .connect(path_request.then_some(PATH_PROTOCOL_VERSION))
                .await?;
            send_request(stream, request).await
        }
        .await;
        if path_request && let Err(error) = &result {
            if let Some(err) = error.downcast_ref::<DiagnosticsClientError>() {
                return Ok(DiagnosticsResponse::Error {
                    code: err.code.clone(),
                    message: err.message.clone(),
                });
            }
            if error.is::<std::io::Error>() {
                return Ok(paths::PathError::MountGone.response());
            }
        }
        result
    }

    async fn connect(
        &self,
        required: Option<u32>,
    ) -> Result<impl tokio::io::AsyncRead + tokio::io::AsyncWrite + Unpin> {
        let d = &self.discovery;
        #[cfg(unix)]
        let mut stream = {
            let LocalDiagnosticsEndpoint::UnixSocket { path } = &d.endpoint;
            let stream = connect_unix_with_retry(path).await?;
            if required.is_some()
                && stream
                    .peer_cred()?
                    .pid()
                    .is_some_and(|pid| u32::try_from(pid).ok() != Some(d.pid))
            {
                return Err(paths::PathError::MountGone.client_error().into());
            }
            stream
        };
        #[cfg(windows)]
        let mut stream = {
            let LocalDiagnosticsEndpoint::WindowsNamedPipe { name } = &d.endpoint;
            connect_named_pipe_with_retry(name).await?
        };

        if let Some(min) = required {
            // A deployed v5 server ignores the offer and returns a normal v5
            // session. Never send an unrecognized tag to that server.
            let offer = DiagnosticsRequest::SessionInfo {
                auth_token: d.auth_token.clone(),
                // Preserve the deployed offer for path, find and tier clients.
                max_protocol_version: Some(min.max(FIND_PROTOCOL_VERSION)),
            };
            let reply = tokio::time::timeout(collector::DEADLINE, send_request(&mut stream, offer))
                .await??;
            match reply {
                DiagnosticsResponse::SessionInfo { session } => {
                    if !d.matches_session(&session)
                        || d.session_id.is_empty()
                        || d.volume.is_empty()
                        || d.volume_uuid.is_empty()
                    {
                        return Err(paths::PathError::MountGone.client_error().into());
                    }
                    if !(min..=min.max(FIND_PROTOCOL_VERSION)).contains(&session.protocol_version) {
                        if min == BYOS_PROTOCOL_VERSION {
                            return Err(ByosFailure::NotEnabled.error().into());
                        }
                        return Err(DiagnosticsClientError {
                            code: "unsupported".into(),
                            message: format!(
                                "{} requires diagnostics protocol v{min}",
                                if min == FIND_PROTOCOL_VERSION {
                                    "find"
                                } else {
                                    "path diagnostics"
                                }
                            ),
                        }
                        .into());
                    }
                }
                DiagnosticsResponse::Error { code, message } => {
                    return Err(DiagnosticsClientError { code, message }.into());
                }
                _ => return Err(paths::PathError::Unavailable.client_error().into()),
            }
        }
        Ok(stream)
    }

    /// Performs one attachment operation. Errors carry only fixed local text.
    pub(crate) async fn byos(
        &self,
        operation: ByosOperation,
    ) -> Result<Option<ByosAttachmentStatus>> {
        let (limit, unknown) = match &operation {
            ByosOperation::Check | ByosOperation::Refresh { .. } => {
                (collector::DEADLINE, ByosFailure::Unavailable)
            }
            // Bounded source validation, then the shared commit.
            ByosOperation::Connect { .. } => (Duration::from_secs(120), ByosFailure::Unknown),
            ByosOperation::Disconnect { .. } => (Duration::from_secs(60), ByosFailure::Unknown),
        };
        let request = DiagnosticsRequest::Byos(ByosRequest {
            auth_token: self.discovery.auth_token.clone(),
            request: operation,
        });
        if serde_json::to_vec(&request).map_or(usize::MAX, |frame| frame.len())
            >= MAX_DIAGNOSTICS_REQUEST_FRAME_BYTES
        {
            return Err(ByosFailure::InvalidSource.error().into());
        }
        let stream = tokio::time::timeout(
            collector::DEADLINE,
            self.connect(Some(BYOS_PROTOCOL_VERSION)),
        )
        .await;
        let stream = match stream {
            Ok(Ok(stream)) => stream,
            Ok(Err(error)) => {
                let code = error
                    .downcast_ref::<DiagnosticsClientError>()
                    .map_or("", |error| error.code.as_str());
                return Err(ByosFailure::from_code(code).error().into());
            }
            Err(_) => return Err(ByosFailure::Unavailable.error().into()),
        };
        // Once sent, a lost reply leaves the outcome open.
        match tokio::time::timeout(limit, send_request(stream, request)).await {
            Ok(Ok(DiagnosticsResponse::Byos { attachment })) => Ok(attachment),
            Ok(Ok(DiagnosticsResponse::Error { code, .. })) => {
                Err(ByosFailure::from_code(&code).error().into())
            }
            _ => Err(unknown.error().into()),
        }
    }

    pub(crate) async fn tier(
        &self,
        query: studiofs_vfs::vfs::tier::TierQuery,
    ) -> Result<studiofs_vfs::vfs::tier::TierReport> {
        let request = DiagnosticsRequest::Tier {
            auth_token: self.discovery.auth_token.clone(),
            query,
        };
        if serde_json::to_vec(&request)?.len() >= MAX_DIAGNOSTICS_REQUEST_FRAME_BYTES {
            anyhow::bail!("tier request exceeds frame limit")
        }
        let stream = self.connect(Some(FIND_PROTOCOL_VERSION)).await?;
        match send_request(stream, request).await? {
            DiagnosticsResponse::Tier { report } => Ok(*report),
            DiagnosticsResponse::Error { code, .. } if code == "busy" => {
                anyhow::bail!("mount busy")
            }
            DiagnosticsResponse::Error { code, .. } if code == "tier_unavailable" => {
                anyhow::bail!("tier scope unavailable or changed")
            }
            _ => anyhow::bail!("tier request unsupported"),
        }
    }

    pub(crate) async fn find(
        &self,
        root: Vec<u8>,
        query: FindQuery,
        mut sink: impl AsyncFnMut(Vec<find::FindEntry>) -> Result<()>,
    ) -> Result<find::FindStats> {
        let request = DiagnosticsRequest::Find(Box::new(find::FindRequest {
            auth_token: self.discovery.auth_token.clone(),
            root,
            filters: query.filters,
            node_budget: query.node_budget,
        }));
        let mut scratch = vec![0; MAX_DIAGNOSTICS_REQUEST_FRAME_BYTES];
        let frame = find::encode(&request, &mut scratch).ok_or_else(|| DiagnosticsClientError {
            code: "request_too_large".into(),
            message: "find request exceeds 64 KiB".into(),
        })?;
        let mut stream = self.connect(Some(FIND_PROTOCOL_VERSION)).await?;
        stream.write_all(frame).await?;
        stream.flush().await?;
        let mut reader = BufReader::new(stream);
        let mut count = 0usize;
        loop {
            match read_response(&mut reader).await? {
                DiagnosticsResponse::FindBatch { entries } if !entries.is_empty() => {
                    count = count
                        .checked_add(entries.len())
                        .context("invalid find count")?;
                    sink(entries).await?;
                }
                DiagnosticsResponse::FindDone(stats)
                    if stats.matched == count && count <= stats.visited =>
                {
                    return Ok(stats);
                }
                DiagnosticsResponse::Error { code, message } => {
                    return Err(DiagnosticsClientError { code, message }.into());
                }
                _ => anyhow::bail!("invalid find response"),
            }
        }
    }
}

/// A continuation always resumes the original scope and node budget.
pub(crate) enum PathTarget<'a> {
    Start {
        path: &'a str,
        node_budget: Option<usize>,
    },
    Resume(&'a str),
}

impl LocalDiagnosticsClient {
    pub(crate) async fn path_status(
        &self,
        target: PathTarget<'_>,
        recursive: bool,
    ) -> Result<paths::PathPage, DiagnosticsClientError> {
        let (path, node_budget, cursor) = match target {
            PathTarget::Start { path, node_budget } => (Some(path.to_owned()), node_budget, None),
            PathTarget::Resume(cursor) => (None, None, Some(cursor.to_owned())),
        };
        // Only the first recursive page walks the tree (up to a million
        // entries). Single inodes and retained pages use the normal IPC budget.
        let recursive = recursive && cursor.is_none();
        let deadline = if recursive {
            Duration::from_secs(60)
        } else {
            collector::DEADLINE
        };
        let request = DiagnosticsRequest::PathStatus {
            auth_token: self.discovery.auth_token.clone(),
            path,
            node_budget,
            recursive,
            cursor,
        };
        let reply = tokio::time::timeout(deadline, self.path_reply(request))
            .await
            .map_err(|_| paths::PathError::Unavailable.client_error())??;
        match reply {
            DiagnosticsResponse::PathStatus(page) => Ok(page),
            _ => Err(paths::PathError::Unavailable.client_error()),
        }
    }

    pub(crate) async fn wait_synced(
        &self,
        target: PathTarget<'_>,
        step_timeout: Option<Duration>,
    ) -> Result<paths::WaitStep, DiagnosticsClientError> {
        let (path, node_budget, token) = match target {
            PathTarget::Start { path, node_budget } => (Some(path.to_owned()), node_budget, None),
            PathTarget::Resume(token) => (None, None, Some(token.to_owned())),
        };
        let request = DiagnosticsRequest::WaitSynced {
            auth_token: self.discovery.auth_token.clone(),
            path,
            token,
            node_budget,
            step_timeout: step_timeout.map(|t| u64::try_from(t.as_millis()).unwrap_or(u64::MAX)),
        };
        match self.path_reply(request).await? {
            DiagnosticsResponse::WaitSynced(step) => Ok(step),
            _ => Err(paths::PathError::Unavailable.client_error()),
        }
    }

    async fn path_reply(
        &self,
        request: DiagnosticsRequest,
    ) -> Result<DiagnosticsResponse, DiagnosticsClientError> {
        match self.send(request).await {
            Ok(DiagnosticsResponse::Error { code, message }) => {
                Err(DiagnosticsClientError { code, message })
            }
            Ok(reply) => Ok(reply),
            Err(_) => Err(paths::PathError::Unavailable.client_error()),
        }
    }
}
