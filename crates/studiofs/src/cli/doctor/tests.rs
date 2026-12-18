use super::*;
use std::{cell::Cell, future::pending};
use tokio_util::sync::CancellationToken;

fn pass() -> Finding {
    Finding::new(Status::Pass, "observed", "Available", "None")
}

#[tokio::test]
async fn offline_never_polls_network_even_for_dns() {
    let calls = Cell::new(0);
    let mut checks = vec![Check::local("local", async { pass() })];
    for id in ["dns", "metadata", "s3"] {
        checks.push(Check::network(id, async {
            calls.set(calls.get() + 1);
            pass()
        }));
    }
    let report = run(checks, true, DEFAULT_LIMITS, pending()).await;
    assert_eq!(calls.get(), 0);
    assert_eq!(report.exit(), 0);
    for row in &report.checks[1..] {
        assert_eq!(row.finding.status, Status::Skipped);
        assert_eq!(row.finding.reason, "local_only");
    }
}

#[tokio::test]
async fn timeouts_drop_pending_work_and_preserve_results() {
    for overall in [false, true] {
        let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
        let checks = vec![
            Check::local("before", async { pass() }),
            Check::network("slow", async move {
                let _ = receiver.await;
                pass()
            }),
            Check::local("after", async { pass() }),
        ];
        let short = Duration::from_millis(20);
        let long = Duration::from_secs(2);
        let limits = if overall {
            Limits {
                per_check: long,
                overall: short,
            }
        } else {
            Limits {
                per_check: short,
                overall: long,
            }
        };
        let report = run(checks, false, limits, pending()).await;
        assert!(sender.is_closed());
        assert_eq!(report.exit(), 3);
        assert_eq!(report.checks[0].finding.status, Status::Pass);
        assert_eq!(
            report.checks[1].finding.reason,
            if overall {
                "overall_timeout"
            } else {
                "check_timeout"
            }
        );
        if !overall {
            assert_eq!(report.checks[2].finding.status, Status::Pass);
        }
    }
}

#[tokio::test]
async fn cancellation_preserves_failures_and_drops_work() {
    let token = CancellationToken::new();
    let (sender, receiver) = tokio::sync::oneshot::channel::<()>();
    let checks = vec![
        Check::local("failed", async {
            Finding::new(Status::Fail, "broken", "Unavailable", "Retry")
        }),
        Check::local("cancel", async {
            token.cancel();
            let _ = receiver.await;
            pass()
        }),
        Check::network("later", pending()),
    ];
    let report = tokio::time::timeout(
        Duration::from_secs(1),
        run(checks, false, DEFAULT_LIMITS, token.cancelled()),
    )
    .await
    .unwrap();
    assert!(sender.is_closed());
    assert_eq!(report.exit(), 1);
    assert_eq!(report.checks[0].finding.status, Status::Fail);
    assert_eq!(report.checks[1].finding.reason, "cancelled");
    assert_eq!(report.checks[2].finding.reason, "cancelled");
}

#[tokio::test]
async fn shared_evidence_keeps_pending_and_unknown_distinct() {
    let sample: SyncHealth = serde_json::from_str(include_str!(
        "../../diagnostics/model/fixtures/publishing.json"
    ))
    .unwrap();
    let report = run(
        vec![Check::local("sync.outbound", async {
            local::sync(Some(sample))
        })],
        false,
        DEFAULT_LIMITS,
        pending(),
    )
    .await;
    assert_eq!(report.exit(), 0);
    let json = serde_json::to_value(&report).unwrap();
    assert_eq!(json["result"], "warning");
    let mut text = Vec::new();
    report.write(&mut text, false).unwrap();
    assert!(String::from_utf8(text).unwrap().contains("Sample fresh,"));
    assert_eq!(json["checks"][0]["sync_health"]["outbound"], "pending");
    let mixed = run(
        vec![
            Check::local("warn", async {
                Finding::new(Status::Warning, "pending", "Pending", "Wait")
            }),
            Check::local("unknown", async { local::sync(None) }),
        ],
        false,
        DEFAULT_LIMITS,
        pending(),
    )
    .await;
    assert_eq!(mixed.exit(), 3);
}

#[tokio::test]
async fn signal_error_does_not_cancel() {
    let report = run(
        vec![Check::local("ready", async { pass() })],
        true,
        DEFAULT_LIMITS,
        interrupt(async { Err(io::Error::other("signal unavailable")) }),
    )
    .await;
    assert_eq!(report.exit(), 0);
}

#[test]
fn shutdown_returns_while_read_is_blocked() {
    use std::sync::mpsc;
    let (release, blocked) = mpsc::channel();
    let (started, ready) = mpsc::channel();
    let (finished, done) = mpsc::channel();
    let bound = Duration::from_secs(2);
    let worker = std::thread::spawn(move || {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let handle = runtime.spawn_blocking(move || {
            started.send(()).unwrap();
            blocked.recv_timeout(Duration::from_secs(6)).unwrap();
        });
        ready.recv_timeout(bound).unwrap();
        shutdown(runtime);
        finished.send(handle).unwrap();
    });
    let result = done.recv_timeout(bound);
    release.send(()).unwrap();
    worker.join().unwrap();
    let handle = result.unwrap();
    tokio::runtime::Builder::new_current_thread()
        .build()
        .unwrap()
        .block_on(handle)
        .unwrap();
}

#[tokio::test]
async fn blocked_resolver_respects_directory_deadline() {
    let (release, blocked) = std::sync::mpsc::channel();
    let (started, ready) = tokio::sync::oneshot::channel();
    let (finished, done) = tokio::sync::oneshot::channel();
    let bound = Duration::from_secs(3);
    let checks = local::Checks::default();
    let probe = checks.directory_with(move || {
        started.send(()).unwrap();
        let released = blocked.recv_timeout(bound).is_ok();
        finished.send(released).unwrap();
        anyhow::bail!("unavailable")
    });
    // Start the check budget only once the resolver is waiting for release.
    tokio::pin!(probe);
    tokio::select! {
        started = tokio::time::timeout(bound, ready) => started.unwrap().unwrap(),
        _ = &mut probe => panic!("resolver completed before release"),
    }
    let limits = Limits {
        per_check: Duration::from_millis(200),
        overall: bound,
    };
    let report = run(
        vec![Check::local("directory", probe)],
        true,
        limits,
        pending(),
    )
    .await;
    let _ = release.send(());

    let released = tokio::time::timeout(bound, done).await.unwrap().unwrap();
    assert_eq!(report.checks[0].finding.reason, "check_timeout");
    assert!(released);
}

#[tokio::test]
async fn cooperative_deadline_precedes_both_hard_limits() {
    for (per_check, overall) in [(1, 4), (4, 1)] {
        let start = Instant::now();
        let limits = Limits {
            per_check: Duration::from_secs(per_check),
            overall: Duration::from_secs(overall),
        };
        let check = Check::timed("scan", |end| async move {
            assert!(end > start && end < start + Duration::from_secs(1));
            pass()
        });
        let report = run(vec![check], true, limits, pending()).await;
        assert_eq!(report.result, Status::Pass);
    }
}

#[tokio::test]
async fn support_report_keeps_age_and_counts_without_identifiers() {
    use crate::cli::fsck::check;
    let mut sample: SyncHealth = serde_json::from_str(include_str!(
        "../../diagnostics/model/fixtures/publishing.json"
    ))
    .unwrap();
    sample.generation = Some(987654321);
    let calls = Cell::new(0);
    let report = run(
        vec![
            Check::local("sync.outbound", async {
                calls.set(calls.get() + 1);
                local::sync(Some(sample))
            }),
            Check::local("local.consistency", async {
                let mut f =
                    Finding::new(Status::Unknown, "scan_incomplete", "Incomplete.", "Retry.");
                f.scan = Some(check::CheckReport {
                    version: 1,
                    outcome: check::Outcome::Incomplete,
                    coverage: check::Coverage {
                        metadata: true,
                        ..Default::default()
                    },
                    findings: vec![check::Finding {
                        kind: "orphan_inode",
                        count: 1,
                        sample_ids: vec![876543210],
                    }],
                    reason: Some("deadline"),
                });
                f
            }),
        ],
        false,
        DEFAULT_LIMITS,
        pending(),
    )
    .await;
    let bytes = serde_json::to_vec(&report.support_json()).unwrap();
    let mut readable = Vec::new();
    report.write(&mut readable, false).unwrap();
    for stream in [&bytes, &readable] {
        let text = String::from_utf8_lossy(stream);
        for marker in ["sample_ids", "generation", "987654321", "876543210"] {
            assert!(!text.contains(marker));
        }
    }
    let doc: serde_json::Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(doc["coverage"], "incomplete");
    assert_eq!(doc["checks"][0]["sync_health"]["age_ms"], 250);
    let scan = &doc["checks"][1]["scan"];
    assert_eq!(scan["coverage"]["metadata"], true);
    assert_eq!(scan["reason"], "deadline");
    assert_eq!(scan["findings"][0]["count"], 1);
    assert_eq!(calls.get(), 1);
}
