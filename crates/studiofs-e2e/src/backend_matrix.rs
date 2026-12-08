//! Shared PostgreSQL/Valkey backend matrix (SFS-1050).
//!
//! Runs one scenario selection once per metadata backend, each in its own
//! sandbox and Compose project, and writes `backend-matrix.json` next to the
//! per-backend run directories. The matrix passes only when every backend run
//! passes, every backend ran at least one mounted scenario, and no required
//! scenario was skipped or omitted on any backend.

use std::collections::BTreeMap;
use std::fs;
use std::path::PathBuf;

use anyhow::{Context as _, Result, bail};
use serde::{Deserialize, Serialize};

use crate::infra::{CommandExecutor, InfraMode, MetaBackend, SystemCommandExecutor};
use crate::runner::{
    self, PlatformSelection, RetentionPolicy, RunRequest, RunStatus, ScenarioStatus,
};

/// Schema version of `backend-matrix.json`.
pub const BACKEND_MATRIX_SCHEMA_VERSION: u32 = 1;
/// File name of the matrix summary under the run root.
pub const BACKEND_MATRIX_REPORT_SUFFIX: &str = "backend-matrix.json";

/// Input of one backend matrix execution.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BackendMatrixRequest {
    /// Parent directory of the per-backend run sandboxes.
    pub root: PathBuf,
    /// Run id prefix; each backend runs as `<prefix>-<backend>`.
    pub run_id_prefix: String,
    /// Backends to run, in order.
    pub backends: Vec<MetaBackend>,
    /// Scenario names, already expanded from selectors.
    pub scenarios: Vec<String>,
    /// Scenarios allowed to be skipped without failing the matrix verdict.
    pub optional_scenarios: Vec<String>,
    /// Deterministic seed shared by every backend run.
    pub seed: u64,
    /// StudioFS binary under test.
    pub studiofs_bin: PathBuf,
    /// Mount platform.
    pub platform: PlatformSelection,
    /// Sandbox retention policy.
    pub retention: RetentionPolicy,
    /// Optional per-backend host port range.
    pub port_range: Option<String>,
    /// Optional per-scenario timeout.
    pub timeout: Option<String>,
    /// Infrastructure mode; `compose` owns disposable PostgreSQL and Valkey.
    pub infra: InfraMode,
}

/// Outcome of one backend inside the matrix.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendMatrixEntry {
    /// Backend label.
    pub backend: MetaBackend,
    /// Run id of this backend's run.
    pub run_id: String,
    /// Run status, or `None` when the runner could not produce a report.
    pub status: Option<RunStatus>,
    /// Report path of this backend's run.
    pub report: Option<String>,
    /// Runner error when the run aborted before writing its report.
    pub error: Option<String>,
    /// Scenario name to status.
    pub scenarios: BTreeMap<String, ScenarioStatus>,
    /// Number of scenarios that ran (passed or failed) rather than skipped.
    pub executed: usize,
}

/// Aggregate matrix summary written to `backend-matrix.json`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BackendMatrixReport {
    /// Report schema version.
    pub schema_version: u32,
    /// Run id prefix shared by the backend runs.
    pub run_id_prefix: String,
    /// Overall status.
    pub status: RunStatus,
    /// Scenario selection.
    pub scenarios: Vec<String>,
    /// Scenarios explicitly marked optional for this matrix run.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub optional_scenarios: Vec<String>,
    /// One entry per backend.
    pub backends: Vec<BackendMatrixEntry>,
    /// Scenarios that passed on one backend and failed or timed out on another.
    pub parity_failures: Vec<String>,
    /// Human-readable reasons the matrix failed.
    pub failures: Vec<String>,
}

impl BackendMatrixReport {
    /// Process exit code for this report.
    pub fn exit_code(&self) -> i32 {
        i32::from(self.status != RunStatus::Passed)
    }
}

/// Runs the matrix with the system command executor.
pub fn run(request: BackendMatrixRequest) -> Result<(BackendMatrixReport, PathBuf)> {
    run_with_executor(request, &SystemCommandExecutor)
}

/// Runs the matrix with an explicit command executor.
pub fn run_with_executor(
    request: BackendMatrixRequest,
    executor: &dyn CommandExecutor,
) -> Result<(BackendMatrixReport, PathBuf)> {
    runner::validate_run_id(&request.run_id_prefix)?;
    if request.backends.is_empty() {
        bail!("the backend matrix needs at least one --backend");
    }
    if request.scenarios.is_empty() {
        bail!("the backend matrix needs at least one scenario");
    }
    let mut seen = Vec::new();
    for backend in &request.backends {
        if seen.contains(backend) {
            bail!("backend {backend} is listed twice");
        }
        seen.push(*backend);
    }

    let mut entries = Vec::with_capacity(request.backends.len());
    for backend in &request.backends {
        let run_id = format!("{}-{}", request.run_id_prefix, backend.label());
        let result = runner::run_with_executor(
            RunRequest {
                root: request.root.clone(),
                run_id: Some(run_id.clone()),
                scenarios: request.scenarios.clone(),
                seed: request.seed,
                studiofs_bin: Some(request.studiofs_bin.clone()),
                platform: request.platform,
                retention: request.retention,
                report: None,
                port_range: request.port_range.clone(),
                timeout: request.timeout.clone(),
                infra: request.infra,
                meta_backend: *backend,
            },
            executor,
        );
        entries.push(match result {
            Ok(outcome) => {
                let scenarios: BTreeMap<_, _> = outcome
                    .scenarios
                    .iter()
                    .map(|scenario| (scenario.name.clone(), scenario.status))
                    .collect();
                BackendMatrixEntry {
                    backend: *backend,
                    run_id,
                    status: Some(outcome.status),
                    report: Some(outcome.report_path.display().to_string()),
                    error: None,
                    executed: count_executed(&scenarios),
                    scenarios,
                }
            }
            Err(error) => BackendMatrixEntry {
                backend: *backend,
                run_id,
                status: None,
                report: None,
                error: Some(format!("{error:#}")),
                scenarios: BTreeMap::new(),
                executed: 0,
            },
        });
    }

    let report = summarize_with_optional(
        &request.run_id_prefix,
        &request.scenarios,
        &request.optional_scenarios,
        entries,
    );
    let root = if request.root.is_absolute() {
        request.root.clone()
    } else {
        std::env::current_dir()?.join(&request.root)
    };
    fs::create_dir_all(&root)?;
    let path = root.join(format!(
        "{}-{BACKEND_MATRIX_REPORT_SUFFIX}",
        request.run_id_prefix
    ));
    fs::write(&path, serde_json::to_vec_pretty(&report)?)
        .with_context(|| format!("failed to write {}", path.display()))?;
    Ok((report, path))
}

fn count_executed(scenarios: &BTreeMap<String, ScenarioStatus>) -> usize {
    scenarios
        .values()
        .filter(|status| **status != ScenarioStatus::Skipped)
        .count()
}

/// Builds the matrix verdict from per-backend entries, treating every
/// selected scenario as required on every backend.
pub fn summarize(
    run_id_prefix: &str,
    scenarios: &[String],
    backends: Vec<BackendMatrixEntry>,
) -> BackendMatrixReport {
    summarize_with_optional(run_id_prefix, scenarios, &[], backends)
}

/// Builds the matrix verdict from per-backend entries, rejecting skipped or
/// missing required scenarios while allowing explicitly listed optional
/// scenarios to skip without failing the matrix.
pub fn summarize_with_optional(
    run_id_prefix: &str,
    scenarios: &[String],
    optional_scenarios: &[String],
    backends: Vec<BackendMatrixEntry>,
) -> BackendMatrixReport {
    let mut failures = Vec::new();
    for entry in &backends {
        match (&entry.status, &entry.error) {
            (_, Some(error)) => failures.push(format!("{}: runner error: {error}", entry.backend)),
            (Some(RunStatus::Passed), None) => {}
            (Some(status), None) => failures.push(format!("{}: run {status:?}", entry.backend)),
            (None, None) => failures.push(format!("{}: no run status", entry.backend)),
        }
        if entry.error.is_none() {
            if entry.executed == 0 {
                failures.push(format!(
                    "{}: no scenario ran; a backend that skipped every scenario is not evidence",
                    entry.backend
                ));
            }
            for scenario in scenarios {
                if optional_scenarios.contains(scenario) {
                    continue;
                }
                match entry.scenarios.get(scenario) {
                    Some(ScenarioStatus::Passed) => {}
                    Some(ScenarioStatus::Skipped) => failures.push(format!(
                        "{}: required scenario {scenario} was skipped",
                        entry.backend
                    )),
                    None => failures.push(format!(
                        "{}: required scenario {scenario} is missing from report",
                        entry.backend
                    )),
                    Some(ScenarioStatus::Failed | ScenarioStatus::TimedOut) => {}
                }
            }
        }
    }
    let mut parity_failures = Vec::new();
    for scenario in scenarios {
        let is_optional = optional_scenarios.contains(scenario);
        let passed = backends
            .iter()
            .any(|entry| entry.scenarios.get(scenario) == Some(&ScenarioStatus::Passed));
        let broken = backends
            .iter()
            .any(|entry| match entry.scenarios.get(scenario) {
                Some(ScenarioStatus::Failed | ScenarioStatus::TimedOut) => true,
                Some(ScenarioStatus::Skipped) | None => !is_optional && entry.error.is_none(),
                Some(ScenarioStatus::Passed) => false,
            });
        if passed && broken && !parity_failures.contains(scenario) {
            parity_failures.push(scenario.clone());
        }
    }
    BackendMatrixReport {
        schema_version: BACKEND_MATRIX_SCHEMA_VERSION,
        run_id_prefix: run_id_prefix.to_string(),
        status: if failures.is_empty() {
            RunStatus::Passed
        } else {
            RunStatus::Failed
        },
        scenarios: scenarios.to_vec(),
        optional_scenarios: optional_scenarios.to_vec(),
        backends,
        parity_failures,
        failures,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(
        backend: MetaBackend,
        status: RunStatus,
        scenarios: &[(&str, ScenarioStatus)],
    ) -> BackendMatrixEntry {
        let scenarios: BTreeMap<_, _> = scenarios
            .iter()
            .map(|(name, status)| ((*name).to_string(), *status))
            .collect();
        BackendMatrixEntry {
            backend,
            run_id: format!("m-{backend}"),
            status: Some(status),
            report: None,
            error: None,
            executed: count_executed(&scenarios),
            scenarios,
        }
    }

    #[test]
    fn matrix_passes_only_when_every_backend_runs_and_passes() {
        let names = vec!["a".to_string()];
        let report = summarize(
            "m",
            &names,
            vec![
                entry(
                    MetaBackend::Postgres,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Passed)],
                ),
                entry(
                    MetaBackend::Valkey,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Passed)],
                ),
            ],
        );
        assert_eq!(report.status, RunStatus::Passed);
        assert_eq!(report.exit_code(), 0);
        assert!(report.parity_failures.is_empty());
    }

    #[test]
    fn matrix_reports_a_scenario_that_passes_on_one_backend_only() {
        let names = vec!["a".to_string()];
        let report = summarize(
            "m",
            &names,
            vec![
                entry(
                    MetaBackend::Postgres,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Passed)],
                ),
                entry(
                    MetaBackend::Valkey,
                    RunStatus::Failed,
                    &[("a", ScenarioStatus::Failed)],
                ),
            ],
        );
        assert_eq!(report.status, RunStatus::Failed);
        assert_eq!(report.parity_failures, vec!["a".to_string()]);
        assert_eq!(report.exit_code(), 1);
    }

    #[test]
    fn matrix_rejects_a_backend_that_skipped_every_scenario() {
        let names = vec!["a".to_string()];
        let report = summarize(
            "m",
            &names,
            vec![
                entry(
                    MetaBackend::Postgres,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Passed)],
                ),
                entry(
                    MetaBackend::Valkey,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Skipped)],
                ),
            ],
        );
        assert_eq!(report.status, RunStatus::Failed);
        assert!(
            report
                .failures
                .iter()
                .any(|failure| failure.contains("no scenario ran"))
        );
    }

    #[test]
    fn matrix_records_a_runner_error_without_a_report() {
        let names = vec!["a".to_string()];
        let mut failed = entry(MetaBackend::Valkey, RunStatus::Failed, &[]);
        failed.status = None;
        failed.error = Some("preflight failed".to_string());
        let report = summarize(
            "m",
            &names,
            vec![
                entry(
                    MetaBackend::Postgres,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Passed)],
                ),
                failed,
            ],
        );
        assert_eq!(report.status, RunStatus::Failed);
        assert!(report.failures[0].contains("runner error: preflight failed"));
    }

    #[test]
    fn matrix_rejects_a_skipped_or_missing_required_scenario_even_when_another_passes() {
        let names = vec!["a".to_string(), "b".to_string()];
        let skipped = summarize(
            "m",
            &names,
            vec![
                entry(
                    MetaBackend::Postgres,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Passed), ("b", ScenarioStatus::Passed)],
                ),
                entry(
                    MetaBackend::Valkey,
                    RunStatus::Passed,
                    &[
                        ("a", ScenarioStatus::Passed),
                        ("b", ScenarioStatus::Skipped),
                    ],
                ),
            ],
        );
        assert_eq!(skipped.status, RunStatus::Failed);
        assert_eq!(skipped.parity_failures, vec!["b".to_string()]);
        assert!(
            skipped
                .failures
                .iter()
                .any(|failure| failure.contains("required scenario b was skipped")),
            "{:?}",
            skipped.failures
        );

        let missing = summarize(
            "m",
            &names,
            vec![
                entry(
                    MetaBackend::Postgres,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Passed), ("b", ScenarioStatus::Passed)],
                ),
                entry(
                    MetaBackend::Valkey,
                    RunStatus::Passed,
                    &[("a", ScenarioStatus::Passed)],
                ),
            ],
        );
        assert_eq!(missing.status, RunStatus::Failed);
        assert_eq!(missing.parity_failures, vec!["b".to_string()]);
        assert!(
            missing
                .failures
                .iter()
                .any(|failure| failure.contains("required scenario b is missing")),
            "{:?}",
            missing.failures
        );
    }

    #[test]
    fn matrix_allows_explicitly_optional_scenario_to_skip_while_requiring_others() {
        let names = vec!["a".to_string(), "opt".to_string()];
        let optional = vec!["opt".to_string()];
        let report = summarize_with_optional(
            "m",
            &names,
            &optional,
            vec![
                entry(
                    MetaBackend::Postgres,
                    RunStatus::Passed,
                    &[
                        ("a", ScenarioStatus::Passed),
                        ("opt", ScenarioStatus::Passed),
                    ],
                ),
                entry(
                    MetaBackend::Valkey,
                    RunStatus::Passed,
                    &[
                        ("a", ScenarioStatus::Passed),
                        ("opt", ScenarioStatus::Skipped),
                    ],
                ),
            ],
        );
        assert_eq!(report.status, RunStatus::Passed);
        assert!(report.parity_failures.is_empty());
        assert!(report.failures.is_empty());
        assert_eq!(report.optional_scenarios, optional);
    }

    #[test]
    fn matrix_refuses_unsafe_run_id_prefix_before_writing_outside_root() {
        let temp = studiofs_test_support::workspace_target_tempdir("matrix-prefix-");
        let root = temp.path().join("runs");
        let outside = temp.path().join("escaped-backend-matrix.json");
        for bad_prefix in [
            "../escaped",
            "/tmp/escaped",
            ".hidden",
            "..",
            "",
            "a/b",
            "a\\b",
        ] {
            let request = BackendMatrixRequest {
                root: root.clone(),
                run_id_prefix: bad_prefix.to_string(),
                backends: vec![MetaBackend::Postgres],
                scenarios: vec!["basic-multi-client-smoke".to_string()],
                optional_scenarios: Vec::new(),
                seed: 0,
                studiofs_bin: PathBuf::from("studiofs"),
                platform: PlatformSelection::Auto,
                retention: RetentionPolicy::OnFailure,
                port_range: None,
                timeout: None,
                infra: InfraMode::Disabled,
            };
            assert!(
                run(request).is_err(),
                "expected unsafe prefix {bad_prefix:?} to be rejected"
            );
        }
        assert!(!outside.exists(), "unsafe prefix wrote outside run root");
    }

    #[test]
    fn matrix_refuses_duplicate_or_empty_backends() {
        let request = BackendMatrixRequest {
            root: PathBuf::from("target/e2e-runs"),
            run_id_prefix: "m".to_string(),
            backends: vec![MetaBackend::Valkey, MetaBackend::Valkey],
            scenarios: vec!["a".to_string()],
            optional_scenarios: Vec::new(),
            seed: 0,
            studiofs_bin: PathBuf::from("studiofs"),
            platform: PlatformSelection::Auto,
            retention: RetentionPolicy::OnFailure,
            port_range: None,
            timeout: None,
            infra: InfraMode::Compose,
        };
        assert!(run(request.clone()).is_err());
        assert!(
            run(BackendMatrixRequest {
                backends: Vec::new(),
                ..request
            })
            .is_err()
        );
    }
}
