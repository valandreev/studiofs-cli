//! ADR 0016 acceptance through the mounted CLI and native FUSE tools.
use super::*;
use serde_json::Value;

mod cli;
use cli::{Phase, Wait, status, tree_matches};
#[cfg(test)]
mod tests;
#[cfg(any(target_os = "linux", target_os = "macos"))]
mod xattrs;

pub(in crate::scenario) const PATH_SYNC: &str = "mounted-path-sync";
pub(in crate::scenario) const SYNC_XATTRS: &str = "mounted-sync-xattrs";
const EVIDENCE: &str = "path-sync.ndjson";
const TREE: &str = "shot";
const FRAME: &str = "shot/frames/frame.bin";
const NOTE: &str = "shot/note.txt";
const RENAMED: &str = "shot/renamed.txt";
const LATER: &str = "shot/later.bin";
const POLL: Duration = Duration::from_millis(200);
const LIMIT: Duration = Duration::from_secs(90);
type Controller = MultiClientController<SystemClientProcessExecutor>;
type Check<T = ()> = Result<T, ScenarioError>;

pub(in crate::scenario) enum PathSync {
    Publication,
    Xattrs,
}

impl Scenario for PathSync {
    fn definition(&self) -> ScenarioDefinition {
        let (name, description) = match self {
            Self::Publication => (
                PATH_SYNC,
                "mounted recursive status, snapshot publication, peer bytes and mount loss",
            ),
            Self::Xattrs => (
                SYNC_XATTRS,
                "FUSE virtual sync xattrs and ordinary attribute copies",
            ),
        };
        ScenarioDefinition {
            name,
            description,
            requires_studiofs_bin: true,
        }
    }

    fn supported_meta_backends(&self) -> &'static [MetaBackend] {
        match self {
            Self::Publication => ALL_META_BACKENDS,
            Self::Xattrs => &[MetaBackend::Postgres],
        }
    }

    fn unsupported_platform(&self) -> Option<&'static str> {
        (matches!(self, Self::Xattrs) && !cfg!(any(target_os = "linux", target_os = "macos")))
            .then_some("virtual xattrs require Linux FUSE or macFUSE")
    }

    fn setup(&self, ctx: &ScenarioContext) -> Check {
        fs::create_dir_all(&ctx.scenario_dir)?;
        fs::File::create(ctx.scenario_dir.join(EVIDENCE))?;
        Ok(())
    }

    fn run(&self, ctx: &ScenarioContext) -> Check {
        let config = ctx
            .client_controller_config
            .as_ref()
            .ok_or(ScenarioError::MissingComposeInfrastructure)?;
        let mut fixture = Fixture {
            ctx,
            compose: compose_control_from_manifest(ctx)?,
            stopped: Vec::new(),
            clients: Controller::new(config.clone(), SystemClientProcessExecutor),
        };
        let result = (|| {
            let mut client_names = vec!["client-a".into()];
            if matches!(self, Self::Publication) {
                client_names.push("client-b".into());
            }
            fixture.clients.bootstrap_volume(VolumeBootstrapOptions {
                client_names,
                clean_existing_local_metadata: true,
            })?;
            for index in 0..fixture.clients.clients().len() {
                let name = fixture.clients.client_at(index)?.name.clone();
                let mut env = Vec::new();
                #[cfg(target_os = "macos")]
                env.push(("STUDIOFS_MOUNT_BACKEND", "macfuse"));
                if matches!(self, Self::Publication) && name == "client-a" {
                    // Four attempts exhaust after 1.4 s of backoff and correctly
                    // cause exit 4. Keep retryable PUTs pending through both
                    // outages (over 5 minutes at the default capped backoff).
                    env.push(("STUDIOFS_UPLOAD_MAX_ATTEMPTS", "70"));
                }
                if !env.is_empty() {
                    fixture.clients.set_client_env_overrides(&name, env)?;
                }
            }
            fixture.clients.mount_all()?;
            match self {
                Self::Publication => publication(&mut fixture),
                #[cfg(any(target_os = "linux", target_os = "macos"))]
                Self::Xattrs => xattrs::probe(&mut fixture),
                #[cfg(not(any(target_os = "linux", target_os = "macos")))]
                Self::Xattrs => Err(fail("virtual xattrs require FUSE")),
            }
        })();
        fixture.finish(result)
    }

    fn validate(&self, ctx: &ScenarioContext) -> Check<Vec<String>> {
        let log = fs::read_to_string(ctx.scenario_dir.join(EVIDENCE))?;
        // Restoration can append service events even after the last CLI exit.
        let expected: &[&str] = match self {
            Self::Publication => &[
                "local-tree",
                "outage-timeout",
                "capture",
                "late-finalization",
                "published",
                "synced-tree",
                "peer-read",
                "peer-read",
                "rename-local",
                "rename-captured",
                "after-later-write",
                "rename-acknowledged",
                "rename-synced",
                "later-excluded",
                "before-unmount",
                "mount-lost",
                "peer-read",
            ],
            Self::Xattrs => &[
                "reserved-mutations-denied",
                "xattrs",
                "xattrs",
                "xattr-barrier",
                "xattrs",
                "xattrs",
                "copy",
                "copy",
                "copies-verified",
            ],
        };
        let mut phases = expected.iter();
        let mut rename_gap = None;
        for line in log.lines() {
            let event: Value = serde_json::from_str(line)?;
            let phase = event["phase"]
                .as_str()
                .ok_or_else(|| fail("missing phase"))?;
            if matches!(phase, "started" | "stopped") {
                continue;
            }
            let gap = event["evidence"]["metadata_gap"].as_u64();
            if phase == "rename-captured" {
                rename_gap = gap.filter(|n| *n > 0);
            } else if phase == "after-later-write" && (gap.is_none() || gap != rename_gap) {
                return Err(fail(
                    "independent write moved the captured metadata watermark",
                ));
            }
            if phases.next().copied() != Some(phase) || event["evidence"]["matched"] == false {
                return Err(fail("unexpected or failed path sync phase"));
            }
        }
        if phases.next().is_some() {
            return Err(fail("incomplete path sync evidence"));
        }
        Ok(vec![format!(
            "artifacts/scenarios/{}/{EVIDENCE}",
            self.definition().name
        )])
    }

    fn cleanup(&self, _: &ScenarioContext) -> Check {
        // The controller and Compose restoration are owned by run, including on errors.
        Ok(())
    }
}

fn fail(message: impl Into<String>) -> ScenarioError {
    io::Error::other(message.into()).into()
}

fn record(ctx: &ScenarioContext, phase: &str, evidence: Value) -> Check {
    let mut file = OpenOptions::new()
        .append(true)
        .open(ctx.scenario_dir.join(EVIDENCE))?;
    writeln!(file, "{}", json!({"phase":phase,"evidence":evidence}))?;
    Ok(())
}

struct Fixture<'a> {
    ctx: &'a ScenarioContext,
    compose: ComposeServiceControl,
    stopped: Vec<&'static str>,
    clients: Controller,
}

impl Fixture<'_> {
    fn stop(&mut self, service: &'static str) -> Check {
        // A failed stop probe can still leave the service down.
        self.stopped.push(service);
        self.compose.stop_service(service, &SystemCommandExecutor)?;
        record(self.ctx, "stopped", json!(service))
    }

    fn start(&mut self, service: &'static str) -> Check {
        self.compose
            .start_service(service, &SystemCommandExecutor)?;
        self.stopped.retain(|s| *s != service);
        record(self.ctx, "started", json!(service))
    }

    fn finish(mut self, mut result: Check) -> Check {
        let blocked = matches!(
            result,
            Err(ScenarioError::MountedIoTimeout { .. } | ScenarioError::MountedIoWorkerLimit { .. })
        );
        for service in self.stopped.clone() {
            result = with_cleanup(result, self.start(service));
        }
        let cleanup = if blocked {
            self.clients
                .emergency_kill_all_no_wait("path sync mounted I/O timeout")
        } else {
            self.clients.unmount_all()
        };
        with_cleanup(result, cleanup.map_err(Into::into))
    }
}

fn with_cleanup(result: Check, cleanup: Check) -> Check {
    match (result, cleanup) {
        (Err(primary), Err(cleanup)) => Err(ScenarioError::CleanupAfterFailure {
            context: "path sync".into(),
            primary: Box::new(primary),
            cleanup: Box::new(cleanup),
        }),
        (result, Ok(())) => result,
        (Ok(()), cleanup) => cleanup,
    }
}

// Unpublished file events at the journal tail stay replayable while S3 is
// down. Append a publishable directory outside the tree so the shared cursor
// can acknowledge that prefix. The wait must still prove the gap reached zero.
fn append_metadata_marker(path: PathBuf) -> Check {
    run_bounded_mounted_io(
        "create metadata marker",
        MOUNTED_WRITE_READBACK_TIMEOUT,
        move || fs::create_dir(path),
    )
}

fn publication(f: &mut Fixture<'_>) -> Check {
    let writer = f.clients.client_at(0)?.mount_point.clone();
    let peer = f.clients.client_at(1)?.clone();
    let metadata = metadata_service_name(f.ctx);
    // Deliberately odd EOF and binary content. Neither oracle comes from the writer.
    let frame: Vec<u8> = (0..=250u8).cycle().take(131_089).collect();
    let note = b"publication snapshot\n";
    let files = [(FRAME, frame.as_slice()), (NOTE, note.as_slice())];
    let expected = [
        (TREE, 0),
        ("shot/frames", 0),
        (FRAME, frame.len()),
        (NOTE, note.len()),
    ];
    let bytes = frame.len() + note.len();
    f.stop(RUSTFS_SERVICE_NAME)?;
    for (path, payload) in files {
        write_mounted_file_with_readback(writer.join(path), payload, "captured write", true)?;
    }
    status(f, TREE, true, "local-tree", |v| {
        tree_matches(v, &expected, "local")
    })?;
    Wait::spawn(f, TREE, 9)?.finish("outage-timeout", 2)?;

    // The same child must see the original watermark acknowledged, then incur
    // a fresh gap for finalization while shared metadata is still unavailable.
    append_metadata_marker(writer.join("capture-marker"))?;
    let mut wait = Wait::spawn(f, TREE, 180)?;
    wait.observe("capture", Phase::Upload(2, bytes))?;
    f.stop(metadata)?;
    f.start(RUSTFS_SERVICE_NAME)?;
    wait.observe("late-finalization", Phase::Metadata(2, bytes))?;
    f.start(metadata)?;
    wait.finish("published", 0)?;
    status(f, TREE, true, "synced-tree", |v| {
        tree_matches(v, &expected, "synced")
    })?;
    verify_peer(f.ctx, &peer, &files)?;

    // A second snapshot covers only the rename. Its later sibling cannot
    // publish while S3 stays stopped, even after metadata comes back.
    f.stop(RUSTFS_SERVICE_NAME)?;
    f.stop(metadata)?;
    let from = writer.join(NOTE);
    let to = writer.join(RENAMED);
    run_bounded_mounted_io(
        "rename published note",
        MOUNTED_WRITE_READBACK_TIMEOUT,
        move || fs::rename(from, to),
    )?;
    status(f, RENAMED, false, "rename-local", |v| {
        v["state"] == "local" && v["detail"] == "metadata_sync_pending" && v["pending_bytes"] == 0
    })?;
    let mut rename = Wait::spawn(f, TREE, 180)?;
    rename.observe("rename-captured", Phase::Metadata(2, bytes))?;
    let later = b"not in the rename snapshot";
    write_mounted_file_with_readback(writer.join(LATER), later, "independent later write", true)?;
    // Neither the cursor nor the captured obligations can change here.
    rename.observe("after-later-write", Phase::Metadata(2, bytes))?;
    f.start(metadata)?;
    rename.finish("rename-acknowledged", 0)?;
    status(f, RENAMED, false, "rename-synced", |v| {
        v["state"] == "synced"
    })?;
    status(f, LATER, false, "later-excluded", |v| {
        v["state"] == "local" && v["logical_bytes"] == later.len()
    })?;
    wait_for_mounted_paths_absent_until(
        std::slice::from_ref(&peer),
        &[NOTE],
        Instant::now() + LIMIT,
        POLL,
        "peer rename",
    )?;
    // Check namespace and EOF while S3 is still offline for the mount-loss test.
    wait_for_required_paths_visible_until(
        std::slice::from_ref(&peer),
        &[RENAMED],
        Instant::now() + LIMIT,
        POLL,
        "peer rename",
    )?;
    let renamed = bounded_mounted_metadata(
        peer.mount_point.join(RENAMED),
        "peer rename EOF",
        MOUNTED_WRITE_READBACK_TIMEOUT,
    )?;
    if !renamed.is_file() || renamed.len() != note.len() as u64 {
        return Err(fail("renamed peer file has wrong EOF"));
    }
    append_metadata_marker(writer.join("mount-loss-marker"))?;
    let mut lost = Wait::spawn(f, LATER, 180)?;
    lost.observe("before-unmount", Phase::Upload(1, later.len()))?;
    f.clients.unmount("client-a")?;
    lost.finish("mount-lost", 3)?;
    // A peer cache miss can now fetch the renamed payload without letting
    // the independent write publish before the mount-loss assertion.
    f.start(RUSTFS_SERVICE_NAME)?;
    verify_peer(f.ctx, &peer, &[(RENAMED, note)])
}

fn verify_peer(ctx: &ScenarioContext, peer: &ClientSpec, files: &[(&str, &[u8])]) -> Check {
    wait_for_mounted_initial_payloads_until(
        std::slice::from_ref(peer),
        files,
        Instant::now() + LIMIT,
        POLL,
        "captured bytes",
    )?;
    for &(path, expected) in files {
        let actual = bounded_mounted_read(
            peer.mount_point.join(path),
            "peer exact bytes and EOF",
            MOUNTED_WRITE_READBACK_TIMEOUT,
        )?;
        record(
            ctx,
            "peer-read",
            json!({"path":path,"expected_bytes":expected.len(), "actual_bytes":actual.len(),
            "expected_sha256":bytes_sha256(expected),"actual_sha256":bytes_sha256(&actual)}),
        )?;
        if actual != expected {
            return Err(fail("peer bytes or EOF differ from captured generation"));
        }
    }
    Ok(())
}
