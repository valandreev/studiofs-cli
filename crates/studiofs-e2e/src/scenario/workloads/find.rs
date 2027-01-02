//! ADR 0021 through a real mount and an external owner CLI.
use super::*;
use crate::client::ClientCommand;
use crate::infra::CommandSpec;
use serde_json::Value;

mod live;
mod pipes;
#[cfg(test)]
mod tests;
mod tree;

pub(in crate::scenario) const NAME: &str = "mounted-find";
const PHASES: &[&str] = &[
    "retention",
    "volume",
    "tree",
    "name",
    "iname",
    "regex",
    "link",
    "dirs",
    "size",
    "newer",
    "older",
    "depth",
    "scratch",
    "budget",
    "print0",
    "published",
    "synced",
    "dirty-child",
    "synced-parent",
    "writers",
    "settled",
    "no-false-synced",
    #[cfg(not(target_os = "macos"))]
    "deferred",
    #[cfg(target_os = "macos")]
    "open-drafts",
    "busy",
    "rename",
    "reclaimed",
    "stopped",
    "sticky",
    "error",
    "error-excluded",
    "restored",
    "unmounted",
];
const EVIDENCE: &str = "find.ndjson";
const OPEN_DRAFTS: &str = "open-drafts.json";
const LIMIT: Duration = Duration::from_secs(90);
type Check<T = ()> = Result<T, ScenarioError>;

pub(in crate::scenario) struct MountedFind;

impl Scenario for MountedFind {
    fn definition(&self) -> ScenarioDefinition {
        ScenarioDefinition {
            name: NAME,
            description: "mounted Find serving view, native paths, concurrent rename and publication states",
            requires_studiofs_bin: true,
        }
    }

    fn supported_meta_backends(&self) -> &'static [MetaBackend] {
        ALL_META_BACKENDS
    }

    fn setup(&self, ctx: &ScenarioContext) -> Check {
        fs::create_dir_all(&ctx.scenario_dir)?;
        fs::File::create(ctx.scenario_dir.join(EVIDENCE))?;
        Ok(())
    }

    fn run(&self, ctx: &ScenarioContext) -> Check {
        let compose = compose_control_from_manifest(ctx)?;
        scratch_e2e::run_with_controller(ctx, NAME, |_, clients| {
            clients.bootstrap_volume(VolumeBootstrapOptions {
                client_names: vec!["client-a".into()],
                clean_existing_local_metadata: true,
            })?;
            let mut env = vec![("STUDIOFS_UPLOAD_MAX_ATTEMPTS", "2")];
            if cfg!(target_os = "macos") {
                env.push(("STUDIOFS_MOUNT_BACKEND", "macfuse"));
            }
            clients.set_client_env_overrides("client-a", env)?;
            let client = clients.client_at(0)?;
            let p = Probe {
                cli: clients.command(0, "find", vec![])?,
                volume: client.volume_name.clone(),
                mount: std::path::absolute(&client.mount_point)?,
                dir: ctx.scenario_dir.clone(),
            };
            p.command("retention", &["trash-days", &p.volume, "7"], 0)?;
            clients.mount_all()?;
            tree::exercise(&p)?;
            live::writers(&p)?;
            pipes::concurrent(&p)?;
            live::failure(&p, &compose)?;
            clients.unmount("client-a")?;
            p.find("unmounted", ".", &[], 3)?;
            Ok(())
        })
    }

    fn validate(&self, ctx: &ScenarioContext) -> Check<Vec<String>> {
        let log = fs::read_to_string(ctx.scenario_dir.join(EVIDENCE))?;
        let mut next = 0;
        for line in log.lines() {
            let event: Value = serde_json::from_str(line)?;
            let phase = event["phase"]
                .as_str()
                .ok_or_else(|| fail("missing Find phase"))?;
            let data = &event["evidence"];
            let result = &data["result"];
            let valid = match phase {
                "retention" => data["exit"] == 0,
                #[cfg(windows)]
                "link" => {
                    tree::validate_links(&ctx.scenario_dir, result)?;
                    data["exit"] == 0
                }
                "print0" => {
                    let paths = fs::read(ctx.scenario_dir.join("paths.nul"))?;
                    let count = if cfg!(unix) { 6 } else { 5 };
                    data["files"] == count
                        && data["raw_unix"] == cfg!(unix)
                        && paths.ends_with(&[0])
                        && paths.iter().filter(|&&b| b == 0).count() == count
                }
                "published" => data["exit"] == 0 && result["result"] == "synced",
                "budget" => data["exit"] == 5 && result["stats"]["truncated"] == true,
                "open-drafts" => {
                    data["exit"] == 0
                        && result["stats"]["truncated"] == false
                        && result["entries"].as_array().is_some_and(|entries| {
                            entries.len() == live::DRAFT_COUNT + 1
                                && entries[1..].iter().all(live::local_draft)
                        })
                }
                "deferred" => data["admitted_ns"]
                    .as_u64()
                    .zip(data["committed_ns"].as_u64())
                    .is_some_and(|(start, end)| start < end),
                "busy" => data["exit"] == 6,
                "rename" => data["completed"] == 2 && data["paths_each"] == pipes::COUNT + 2,
                "stopped" | "restored" => data == RUSTFS_SERVICE_NAME,
                "sticky" => data["exit"] == 4 && result["reasons"] == json!(["sync_failed"]),
                "unmounted" => data["exit"] == 3,
                _ => data["exit"] == 0 && result["stats"]["truncated"] == false,
            };
            if !valid || !accept_phase(&mut next, phase) {
                return Err(fail(format!("bad or unordered Find evidence at {phase}")));
            }
        }
        if let Some(missing) = PHASES.get(next) {
            return Err(fail(format!("missing Find evidence at {missing}")));
        }
        Ok(vec![
            format!("artifacts/scenarios/{NAME}/{EVIDENCE}"),
            format!("artifacts/scenarios/{NAME}/paths.nul"),
            #[cfg(windows)]
            format!("artifacts/scenarios/{NAME}/{}", tree::LINK_EVIDENCE),
            #[cfg(target_os = "macos")]
            format!("artifacts/scenarios/{NAME}/{OPEN_DRAFTS}"),
        ])
    }

    fn cleanup(&self, _: &ScenarioContext) -> Check {
        // run_with_controller owns the mount even if a probe fails.
        Ok(())
    }
}

// Each additional live observation must be followed by its own barrier snapshot.
fn accept_phase(next: &mut usize, phase: &str) -> bool {
    if !cfg!(target_os = "macos")
        && phase == "writers"
        && PHASES.get(*next) == Some(&"no-false-synced")
    {
        *next -= 2;
    }
    if PHASES.get(*next) != Some(&phase) {
        return false;
    }
    *next += 1;
    true
}

fn fail(message: impl Into<String>) -> ScenarioError {
    io::Error::other(message.into()).into()
}

struct Probe {
    cli: ClientCommand,
    volume: String,
    mount: PathBuf,
    dir: PathBuf,
}

impl Probe {
    fn record(&self, phase: &str, evidence: Value) -> Check {
        let mut log = OpenOptions::new()
            .append(true)
            .open(self.dir.join(EVIDENCE))?;
        writeln!(log, "{}", json!({"phase":phase,"evidence":evidence}))?;
        Ok(())
    }

    fn command(&self, phase: &str, args: &[&str], exit: i32) -> Check<Value> {
        let out = SystemCommandExecutor.run(&CommandSpec {
            program: self.cli.program.clone(),
            args: args.iter().map(|s| s.to_string()).collect(),
            env: self.cli.env.clone(),
            cwd: None,
            timeout: Some(if args[0] == "wait-synced" {
                LIMIT
            } else {
                Duration::from_secs(15)
            }),
        })?;
        let result = if matches!(args[0], "find" | "wait-synced") {
            serde_json::from_str::<Value>(&out.stdout).ok()
        } else {
            None
        };
        self.record(phase, json!({"exit":out.status,"result":result}))?;
        if out.status != exit {
            return Err(fail(format!(
                "{phase}: exit {}, expected {exit}",
                out.status
            )));
        }
        if exit == 5 && !out.stderr.contains("truncated") {
            return Err(fail("budget warning missing"));
        }
        if matches!(exit, 3 | 6) && !out.stdout.is_empty() {
            return Err(fail("unexpected output after mount loss or rejection"));
        }
        Ok(result.unwrap_or(Value::Null))
    }

    fn barrier(&self, phase: &str, path: &str, exit: i32) -> Check {
        let path = self.mount.join(path);
        let v = self.command(
            phase,
            &[
                "wait-synced",
                &path.display().to_string(),
                "--json",
                "--timeout",
                "75s",
            ],
            exit,
        )?;
        if v["result"] != if exit == 4 { "error" } else { "synced" } || v["unflushed_handles"] != 0
        {
            return Err(fail(format!("{phase}: invalid publication evidence")));
        }
        Ok(())
    }

    fn find(&self, phase: &str, root: &str, flags: &[&str], exit: i32) -> Check<Value> {
        let mut args = vec!["find", &self.volume, root, "--json"];
        args.extend_from_slice(flags);
        self.command(phase, &args, exit)
    }

    fn query(
        &self,
        phase: &str,
        root: &str,
        flags: &[&str],
        expected: &[&str],
        visited: usize,
    ) -> Check<Vec<Value>> {
        let mut doc = self.find(phase, root, flags, 0)?;
        check_rows(&doc, expected, visited, false).map_err(|e| fail(format!("{phase}: {e}")))?;
        doc["entries"]
            .as_array_mut()
            .map(std::mem::take)
            .ok_or_else(|| fail("missing entries"))
    }
}

fn check_rows(doc: &Value, expected: &[&str], visited: usize, truncated: bool) -> Check {
    let rows = doc["entries"]
        .as_array()
        .ok_or_else(|| fail("missing Find entries"))?;
    if doc["schema_version"] != 1
        || doc["stats"] != json!({"visited":visited,"matched":expected.len(),"truncated":truncated})
        || !rows
            .iter()
            .map(|r| r["rel_path"].as_str())
            .eq(expected.iter().copied().map(Some))
    {
        return Err(fail("wrong Find paths, order or counts"));
    }
    Ok(())
}

fn native_time(ns: u64) -> u64 {
    // WinFSP timestamps are in 100 ns units.
    if cfg!(windows) { ns / 100 * 100 } else { ns }
}

fn modified(stat: &fs::Metadata) -> Check<u64> {
    Ok(stat
        .modified()?
        .duration_since(UNIX_EPOCH)
        .map_err(io::Error::other)?
        .as_nanos() as u64)
}

fn check_file(row: &Value, stat: &fs::Metadata, len: usize) -> Check {
    let stat_mtime = modified(stat)?;
    if !stat.is_file()
        || stat.len() != len as u64
        || row["type"] != "f"
        || row["size"] != len
        || row["mtime"]["ns"].as_u64().map(native_time) != Some(stat_mtime)
    {
        return Err(fail(format!(
            "Find attributes differ from stat for {} (expected size {len}): Find type={} size={} mtime_ns={}, stat type={:?} size={} mtime_ns={stat_mtime}",
            row["rel_path"],
            row["type"],
            row["size"],
            row["mtime"]["ns"],
            stat.file_type(),
            stat.len()
        )));
    }
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        if row["inode"] != stat.ino() {
            return Err(fail("Find inode differs from stat"));
        }
    }
    Ok(())
}
