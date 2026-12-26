//! Observe the real CLI. Private output files separate concurrent commands from mount logs.
use super::*;
use crate::client::{ClientProcess, ClientProcessExecutor, force_kill_process_and_wait};
use crate::infra::CommandSpec;

pub(super) fn tree_matches(v: &Value, expected: &[(&str, usize)], state: &str) -> bool {
    let Some(entries) = v["entries"].as_array() else {
        return false;
    };
    let size = expected.iter().map(|(_, len)| len).sum::<usize>();
    v["schema_version"] == 1
        && v["path"] == TREE
        && v["state"] == state
        && v["logical_bytes"] == size
        && v["truncated"] == false
        && v["skipped"] == 0
        && v["visible_entries"] == expected.len()
        && v["unique_inodes"] == expected.len()
        && v["omitted"] == 0
        && entries.len() == expected.len()
        && v["counts"]["error"] == 0
        && v["counts"]["unknown"] == 0
        && v["counts"][state] == entries.iter().filter(|e| e["state"] == state).count()
        && expected.iter().all(|(path, len)| {
            entries.iter().any(|e| {
                e["path"] == *path
                    && e["logical_bytes"] == *len
                    && if state == "synced" {
                        e["state"] == "synced" && e["pending_bytes"] == 0
                    } else if *len == 0 {
                        e["state"] == "local" || e["state"] == "synced"
                    } else {
                        e["state"] == "local" && e["detail"] == "uploading"
                    }
            })
        })
}

pub(super) fn status(
    f: &Fixture<'_>,
    path: &str,
    recursive: bool,
    phase: &str,
    ready: impl Fn(&Value) -> bool,
) -> Check {
    let absolute = std::path::absolute(f.clients.client_at(0)?.mount_point.join(path))?;
    let mut args = vec![
        "status".into(),
        "--path".into(),
        absolute.display().to_string(),
        "--json".into(),
    ];
    if recursive {
        args.extend(["--recursive".into(), "--all".into()]);
    }
    let cmd = f.clients.command(0, "status", args)?;
    let spec = CommandSpec {
        program: cmd.program,
        args: cmd.args,
        env: cmd.env,
        cwd: None,
        timeout: Some(Duration::from_secs(15)),
    };
    let deadline = Instant::now() + LIMIT;
    loop {
        let out = SystemCommandExecutor.run(&spec)?;
        let v: Value = serde_json::from_str(&out.stdout)?;
        let matched = out.status == 0
            && v["schema_version"] == 1
            && v["path"] == path
            && v["truncated"] == false
            && v["skipped"] == 0
            && ready(&v);
        if matched || out.status != 0 || Instant::now() >= deadline {
            record(
                f.ctx,
                phase,
                json!({"path":path,"exit":out.status,"matched":matched,
                "local":v["state"]=="local","synced":v["state"]=="synced",
                "entries":v["visible_entries"].as_u64(),"logical_bytes":v["logical_bytes"].as_u64(),
                "pending_bytes":v["pending_bytes"].as_u64()}),
            )?;
            return if matched {
                Ok(())
            } else {
                Err(fail(format!("{phase} status mismatch")))
            };
        }
        thread::sleep(POLL);
    }
}

#[derive(Clone, Copy)]
pub(super) enum Phase {
    Upload(usize, usize),
    Metadata(usize, usize),
}

impl Phase {
    // Only a complete progress record from this child proves capture. A
    // running process or the absence of a final JSON object proves nothing.
    pub(super) fn gap(self, line: &str) -> Option<u64> {
        let (files, bytes) = match self {
            Self::Upload(n, b) | Self::Metadata(n, b) => (n, b),
        };
        let plural = if files == 1 { "" } else { "s" };
        let rest = line.strip_prefix(&format!(
            "waiting: {files} file{plural}, {bytes} bytes remaining, metadata gap "
        ))?;
        let (gap, reasons) = rest.split_once(", skipped 0 (")?;
        let gap = gap.parse::<u64>().ok()?;
        let reasons = reasons.strip_suffix(')')?;
        match self {
            Self::Upload(..) if gap == 0 && reasons == "uploading" => Some(gap),
            Self::Metadata(..)
                if gap > 0
                    && matches!(
                        reasons,
                        "metadata_sync_pending" | "status_unavailable, metadata_sync_pending"
                    ) =>
            {
                Some(gap)
            }
            _ => None,
        }
    }
}

pub(super) fn valid_result(v: &Value, code: i32) -> bool {
    let Some(reasons) = v["reasons"].as_array() else {
        return false;
    };
    let has = |reason: &str| reasons.iter().any(|s| s == reason);
    v["schema_version"] == 1
        && v["skipped"] == 0
        && v["unflushed_handles"] == 0
        && match code {
            0 => {
                v["result"] == "synced"
                    && reasons.is_empty()
                    && v["remaining_inodes"] == 0
                    && v["remaining_bytes"] == 0
                    && v["metadata_gap"] == 0
            }
            2 => {
                v["result"] == "timeout"
                    && has("timeout")
                    && has("uploading")
                    && v["remaining_inodes"].as_u64().is_some_and(|n| n > 0)
                    && v["remaining_bytes"].as_u64().is_some_and(|n| n > 0)
            }
            3 => v["result"] == "not_mounted" && has("not_mounted"),
            _ => false,
        }
}

pub(super) struct Wait<'a> {
    ctx: &'a ScenarioContext,
    child: Box<dyn ClientProcess>,
    output: tempfile::TempDir,
    deadline: Instant,
}

impl<'a> Wait<'a> {
    pub(super) fn spawn(f: &Fixture<'a>, path: &str, seconds: u64) -> Check<Self> {
        let absolute = std::path::absolute(f.clients.client_at(0)?.mount_point.join(path))?;
        let mut cmd = f.clients.command(
            0,
            "wait-synced",
            vec![
                "wait-synced".into(),
                absolute.display().to_string(),
                "--json".into(),
                "--timeout".into(),
                format!("{seconds}s"),
            ],
        )?;
        let output = tempfile::tempdir_in(&f.ctx.scenario_dir)?;
        cmd.stdout_log = output.path().join("result");
        cmd.stderr_log = output.path().join("progress");
        let child = SystemClientProcessExecutor.spawn(&cmd)?;
        Ok(Self {
            ctx: f.ctx,
            child,
            output,
            deadline: Instant::now() + Duration::from_secs(seconds + 10),
        })
    }

    pub(super) fn observe(&mut self, label: &str, phase: Phase) -> Check {
        // Compare only new progress. Reusing a line printed before a later
        // write would make the snapshot exclusion check vacuous.
        let progress = self.output.path().join("progress");
        let offset = fs::metadata(&progress)?.len() as usize;
        let until = self.deadline.min(Instant::now() + LIMIT);
        loop {
            if let Some(code) = self.child.try_wait()? {
                return Err(fail(format!("wait exited {code} before {label}")));
            }
            let stderr = fs::read_to_string(&progress)?;
            let fresh = stderr.get(offset..).unwrap_or_default();
            if let Some(gap) = fresh.lines().find_map(|line| phase.gap(line)) {
                if self.child.try_wait()?.is_some() {
                    return Err(fail(format!("wait already finished at {label}")));
                }
                let (files, bytes) = match phase {
                    Phase::Upload(n, b) | Phase::Metadata(n, b) => (n, b),
                };
                return record(
                    self.ctx,
                    label,
                    json!({"metadata_gap":gap, "remaining_inodes":files,"remaining_bytes":bytes,
                        "uploading":matches!(phase,Phase::Upload(..))}),
                );
            }
            if Instant::now() >= until {
                return Err(fail(format!("no matching progress for {label}")));
            }
            thread::sleep(POLL);
        }
    }

    pub(super) fn finish(mut self, label: &str, expected: i32) -> Check {
        let code = loop {
            if let Some(code) = self.child.try_wait()? {
                break code;
            }
            if Instant::now() >= self.deadline {
                return Err(fail(format!("wait child timed out at {label}")));
            }
            thread::sleep(POLL);
        };
        let v: Value = serde_json::from_slice(&fs::read(self.output.path().join("result"))?)?;
        let matched = code == expected && valid_result(&v, code);
        record(
            self.ctx,
            label,
            json!({"exit":code,"matched":matched,
            "remaining_inodes":v["remaining_inodes"].as_u64(),"remaining_bytes":v["remaining_bytes"].as_u64(),
            "metadata_gap":v["metadata_gap"].as_u64(),
            "uploading":v["reasons"].as_array().is_some_and(|r| r.iter().any(|s| s=="uploading"))}),
        )?;
        if !matched {
            return Err(fail(format!(
                "invalid wait result at {label}, exit {code}, expected {expected}"
            )));
        }
        Ok(())
    }
}

impl Drop for Wait<'_> {
    fn drop(&mut self) {
        if !matches!(self.child.try_wait(), Ok(Some(_))) {
            let _ = force_kill_process_and_wait(
                self.child.as_mut(),
                "path sync wait",
                CHILD_TERMINATION_GRACE,
                POLL,
            );
        }
    }
}
