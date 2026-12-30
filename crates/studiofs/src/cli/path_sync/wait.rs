use super::*;
use crate::diagnostics::paths::{WaitOutcome, WaitStep};
use tokio::time::Instant;

const TIMEOUT: Failure = Failure {
    code: "timeout",
    message: "publication wait timed out",
    exit: 2,
};

fn reasons(step: &WaitStep) -> Vec<String> {
    step.reasons
        .iter()
        .map(|reason| {
            json!(reason)
                .as_str()
                .unwrap_or("status_unavailable")
                .to_owned()
        })
        .collect()
}

async fn poll(
    root: &Path,
    args: &WaitArgs,
    last: &mut Option<WaitStep>,
    err: &mut impl Write,
) -> Result<(), Failure> {
    let started = Instant::now();
    let path = std::path::absolute(&args.path).map_err(|_| INVALID)?;
    let session = Session::open(root, None, &path).await?;
    loop {
        let target = match last.as_ref() {
            None => PathTarget::Start {
                path: &session.path,
                node_budget: args.node_budget,
            },
            Some(step) => PathTarget::Resume(&step.token),
        };
        let remaining = args
            .timeout
            .map(|limit| limit.saturating_sub(started.elapsed()));
        if remaining.is_some_and(|duration| duration.is_zero()) {
            return Err(TIMEOUT);
        }
        // A pending snapshot reports progress only at the server step deadline.
        // Leave room for the first reply (including excluded handles) on short
        // waits. The outer timeout still bounds discovery and every exchange.
        let step_timeout = remaining.map(|budget| {
            if last.is_none() {
                budget - (budget / 4).min(Duration::from_millis(100))
            } else {
                budget
            }
        });
        let step = session.client.wait_synced(target, step_timeout).await?;
        if step.token.is_empty() || last.as_ref().is_some_and(|old| old.token != step.token) {
            return Err(UNAVAILABLE);
        }
        session.confirm().await?;
        if step.unflushed_handles > 0 && last.is_none() {
            writeln!(
                err,
                "warning: {} open handle{} with unflushed data excluded from the snapshot",
                step.unflushed_handles,
                if step.unflushed_handles == 1 { "" } else { "s" }
            )
            .map_err(|_| UNAVAILABLE)?;
        }
        let done = step.outcome != WaitOutcome::Progress;
        if !done {
            writeln!(
                err,
                "waiting: {} file{}, {} bytes remaining, metadata gap {}, skipped {} ({})",
                step.remaining_inodes,
                if step.remaining_inodes == 1 { "" } else { "s" },
                count(step.remaining_bytes),
                count(step.metadata_gap),
                step.skipped,
                reasons(&step).join(", ")
            )
            .map_err(|_| UNAVAILABLE)?;
        }
        *last = Some(step);
        if done {
            return Ok(());
        }
    }
}

pub(super) async fn run(
    root: &Path,
    args: &WaitArgs,
    out: &mut impl Write,
    err: &mut impl Write,
) -> io::Result<i32> {
    let mut last = None;
    let wait = poll(root, args, &mut last, err);
    let result = match args.timeout {
        Some(limit) => tokio::time::timeout(limit, wait)
            .await
            .unwrap_or(Err(TIMEOUT)),
        None => wait.await,
    };
    finish(args.json, result, last.as_ref(), out, err)
}

pub(super) fn finish(
    json: bool,
    result: Result<(), Failure>,
    step: Option<&WaitStep>,
    out: &mut impl Write,
    err: &mut impl Write,
) -> io::Result<i32> {
    let mut reasons = step.map(reasons).unwrap_or_default();
    let (result, exit, message) = match result {
        Err(failure) => {
            reasons.push(failure.code.into());
            (
                match failure.exit {
                    2 => "timeout",
                    3 => "not_mounted",
                    _ => "error",
                },
                failure.exit,
                failure.message,
            )
        }
        Ok(()) => match step.map(|s| &s.outcome) {
            Some(WaitOutcome::Synced) => ("synced", 0, "synced"),
            Some(WaitOutcome::Error)
                if reasons.iter().any(|reason| reason == "byos_quarantine") =>
            {
                (
                    "error",
                    4,
                    "BYOS conflict holds unpublished work. Preserve the local metadata and payload cache for recovery.",
                )
            }
            Some(WaitOutcome::Error) => ("error", 4, "sticky upload error"),
            Some(WaitOutcome::Truncated) => ("truncated", 5, "node budget exceeded"),
            _ => return Err(io::Error::other("missing final wait result")),
        },
    };
    if json {
        write_json(
            out,
            &json!({
                "schema_version":1,"result":result,"remaining_inodes":step.map(|s|s.remaining_inodes),
                "remaining_bytes":step.and_then(|s|s.remaining_bytes),"metadata_gap":step.and_then(|s|s.metadata_gap),
                "skipped":step.map(|s|s.skipped),"unflushed_handles":step.map(|s|s.unflushed_handles),"reasons":reasons
            }),
        )?;
    } else if exit == 0 {
        writeln!(out, "synced (skipped {})", step.map_or(0, |s| s.skipped))?;
    } else {
        writeln!(err, "studiofs: {message}")?;
    }
    Ok(exit)
}
