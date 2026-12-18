//! Read-only checks. Keep all probes lazy, cancellation-safe and free of detached tasks.
use crate::diagnostics::model::SyncHealth;
use serde::Serialize;
use std::{
    future::Future,
    io::{self, Write},
    pin::Pin,
    time::Duration,
};
use tokio::time::{Instant, sleep_until};

mod local;
mod network;
mod platform;
mod report;
mod support;
#[cfg(test)]
mod tests;

#[derive(clap::Args)]
pub(super) struct DoctorArgs {
    /// Local volume name
    volume: String,
    /// Skip all network checks, including DNS
    #[arg(long)]
    local_only: bool,
    /// Stopped cache base directory (the volume UUID is appended)
    #[arg(long)]
    cache_dir: Option<std::path::PathBuf>,
    /// Scan stopped metadata and payload consistency without repair
    #[arg(long)]
    deep: bool,
    /// Save sanitized support JSON locally to a new file. Nothing is sent.
    #[arg(long, value_name = "PATH")]
    report: Option<std::path::PathBuf>,
    /// Print a versioned JSON report to stdout
    #[arg(long)]
    json: bool,
}

impl std::fmt::Debug for DoctorArgs {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DoctorArgs")
            .field("local_only", &self.local_only)
            .field("json", &self.json)
            .finish_non_exhaustive()
    }
}

impl DoctorArgs {
    pub(super) fn execute(&self) -> i32 {
        if super::utils::validate_volume_name(&self.volume).is_err() {
            let _ = writeln!(io::stderr(), "doctor: invalid volume name");
            return 2;
        }
        let Ok(runtime) = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
        else {
            let _ = writeln!(io::stderr(), "doctor: cannot start runtime");
            return 2;
        };
        let local = local::Checks::default();
        let config = network::Config::new(&self.volume);
        let checks = vec![
            Check::local(
                "local.volume_directory",
                local.directory(&self.volume, self.local_only),
            ),
            Check::local(
                "sync.outbound",
                local.sample(&self.volume, self.cache_dir.as_deref()),
            ),
            Check::network("network.metadata", config.metadata()),
            Check::network("network.s3", config.s3()),
            Check::local("platform.driver", platform::driver()),
            Check::local("local.storage", local.storage()),
            Check::local("local.space", local.space()),
            Check::timed("local.consistency", |end| {
                local.consistency(&self.volume, self.deep, end.into_std())
            }),
        ];
        let report = runtime.block_on(run(
            checks,
            self.local_only,
            DEFAULT_LIMITS,
            interrupt(tokio::signal::ctrl_c()),
        ));
        shutdown(runtime);
        let mut out = io::stdout().lock();
        if report
            .write(&mut out, self.json)
            .and_then(|()| out.flush())
            .is_err()
        {
            let _ = writeln!(io::stderr(), "doctor: cannot write results");
            return 2;
        }
        if let Some(path) = &self.report {
            if support::destination(path, &local, self.cache_dir.as_deref())
                .and_then(|destination| report.save(&destination))
                .is_err()
            {
                let _ = writeln!(
                    io::stderr(),
                    "doctor: cannot save report. Check the original directory for a complete report before retrying. Choose a new file in a writable directory outside mounts, the client root and caches. Check free space."
                );
                return 2;
            }
            let notice = if self.json {
                report.notice(&mut io::stderr())
            } else {
                report.notice(&mut out).and_then(|()| out.flush())
            };
            if notice.is_err() {
                return 2;
            }
        }
        report.exit()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize)]
#[serde(rename_all = "snake_case")]
enum Status {
    Pass,
    Warning,
    Fail,
    Unknown,
    Skipped,
}

#[derive(Serialize)]
struct Finding {
    status: Status,
    severity: &'static str,
    reason: &'static str,
    evidence: &'static str,
    action: &'static str,
    #[serde(skip_serializing_if = "Option::is_none")]
    sync_health: Option<SyncHealth>,
    #[serde(skip_serializing_if = "Option::is_none")]
    storage: Option<local::Storage>,
    #[serde(skip_serializing_if = "Option::is_none")]
    space: Option<local::Space>,
    #[serde(skip_serializing_if = "Option::is_none")]
    scan: Option<super::fsck::check::CheckReport>,
}

impl Finding {
    // Never accept arbitrary error strings, paths or configuration as output.
    fn new(
        status: Status,
        reason: &'static str,
        evidence: &'static str,
        action: &'static str,
    ) -> Self {
        let severity = match status {
            Status::Fail => "error",
            Status::Warning | Status::Unknown => "warning",
            Status::Pass | Status::Skipped => "info",
        };
        Self {
            status,
            severity,
            reason,
            evidence,
            action,
            sync_health: None,
            storage: None,
            space: None,
            scan: None,
        }
    }

    fn unavailable(evidence: &'static str) -> Self {
        Self::new(
            Status::Unknown,
            "unavailable",
            evidence,
            "Check manually before relying on this service.",
        )
    }
}

type Probe<'a> = Pin<Box<dyn Future<Output = Finding> + 'a>>;

struct Check<'a> {
    id: &'static str,
    network: bool,
    probe: Box<dyn FnOnce(Instant) -> Probe<'a> + 'a>,
}

impl<'a> Check<'a> {
    fn local(id: &'static str, probe: impl Future<Output = Finding> + 'a) -> Self {
        Self::timed(id, move |_| probe)
    }

    fn timed<F: Future<Output = Finding> + 'a>(
        id: &'static str,
        probe: impl FnOnce(Instant) -> F + 'a,
    ) -> Self {
        Self {
            id,
            network: false,
            probe: Box::new(move |end| Box::pin(probe(end))),
        }
    }
    fn network(id: &'static str, probe: impl Future<Output = Finding> + 'a) -> Self {
        Self {
            network: true,
            ..Self::local(id, probe)
        }
    }
}

#[derive(Serialize)]
struct Row {
    id: &'static str,
    elapsed_ms: u128,
    #[serde(flatten)]
    finding: Finding,
}

#[derive(Serialize)]
struct Report {
    schema_version: u32,
    observed_at_unix_ms: u128,
    local_only: bool,
    elapsed_ms: u128,
    result: Status,
    checks: Vec<Row>,
}

struct Limits {
    per_check: Duration,
    overall: Duration,
}
const DEFAULT_LIMITS: Limits = Limits {
    per_check: Duration::from_secs(2),
    overall: Duration::from_secs(10),
};

async fn run(
    checks: Vec<Check<'_>>,
    local_only: bool,
    limits: Limits,
    cancel: impl Future<Output = ()>,
) -> Report {
    let start = Instant::now();
    let deadline = start + limits.overall;
    tokio::pin!(cancel);
    let mut cancelled = false;
    let mut rows = Vec::with_capacity(checks.len());
    for check in checks {
        let began = Instant::now();
        let stopped = |reason| {
            Finding::new(
                Status::Unknown,
                reason,
                "Check incomplete.",
                "Run doctor again.",
            )
        };
        let finding = if local_only && check.network {
            Finding::new(
                Status::Skipped,
                "local_only",
                "Network checks disabled.",
                "Omit --local-only to include network checks.",
            )
        } else if cancelled {
            stopped("cancelled")
        } else if began >= deadline {
            stopped("overall_timeout")
        } else {
            // Reserve the last tenth of the remaining budget for the scanner
            // to return partial findings before either hard timeout wins.
            let budget = limits.per_check.min(deadline - began);
            let cooperative_end = began + (budget - budget / 10);
            // Poll in place. Blocking filesystem calls may survive cancellation.
            tokio::select! {
                biased;
                () = &mut cancel => {
                    cancelled = true;
                    stopped("cancelled")
                }
                () = sleep_until(deadline) => stopped("overall_timeout"),
                () = sleep_until(began + limits.per_check) => stopped("check_timeout"),
                finding = (check.probe)(cooperative_end) => finding,
            }
        };
        rows.push(Row {
            id: check.id,
            elapsed_ms: began.elapsed().as_millis(),
            finding,
        });
    }
    let result = [Status::Fail, Status::Unknown, Status::Warning, Status::Pass]
        .into_iter()
        .find(|status| rows.iter().any(|row| row.finding.status == *status))
        .unwrap_or(Status::Unknown);
    Report {
        schema_version: 1,
        observed_at_unix_ms: std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_millis(),
        local_only,
        elapsed_ms: start.elapsed().as_millis(),
        result,
        checks: rows,
    }
}

fn shutdown(runtime: tokio::runtime::Runtime) {
    // CLI only: main exits immediately after report output. An in-flight
    // metadata syscall owns its path and can outlive the probe until exit.
    runtime.shutdown_timeout(Duration::from_millis(100));
}

async fn interrupt(signal: impl Future<Output = io::Result<()>>) {
    if signal.await.is_err() {
        std::future::pending::<()>().await;
    }
}
