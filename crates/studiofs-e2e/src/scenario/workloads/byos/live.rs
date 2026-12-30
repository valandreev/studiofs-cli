//! Drive the contract through two isolated mount processes and a third
//! metadata client reserved for snapshot and maintenance commands.
#[path = "maintenance.rs"]
mod maintenance;
use super::super::{run_bounded_mounted_io, scratch_e2e, snapshot_v2};
use super::{NAME, contract::*, fixture};
use crate::client::{ClientControllerConfig, MultiClientController, SystemClientProcessExecutor};
use crate::infra::{CommandExecutor, CommandSpec, SystemCommandExecutor};
use crate::scenario::{ScenarioContext, ScenarioError};
use serde_json::{Value, json};
use std::time::{Duration, Instant};
use std::{
    fs::{self, File},
    io::{self, Read as _, Seek as _, Write as _},
    path::PathBuf,
};
use studiofs_meta::{RedbMetaEngine, contract_harness::attachments, engine::MetaFormat};

type Clients = MultiClientController<SystemClientProcessExecutor>;
type ResultOf<T = ()> = Result<T, ScenarioError>;
const A: &str = "client-a";
const B: &str = "client-b";
const ADMIN: &str = "snapshot";
const LIMIT: Duration = Duration::from_secs(90);
const FILE: &str = "shared/media/clip.mov";
const SLOT: &str = "shared/media";
const COPY: &str = "shared/copy.mov";
const PROXY: &str = "shared/proxy.mov";
const EVIDENCE: &str = "byos.ndjson";

fn fail(message: impl Into<String>) -> ScenarioError {
    io::Error::other(message.into()).into()
}

struct Run<'a> {
    ctx: &'a ScenarioContext,
    config: &'a ClientControllerConfig,
    clients: &'a mut Clients,
    fixture: fixture::Fixture,
    retained: Option<File>,
    deadline: Instant,
    connected: bool,
    version: u8,
}

pub(super) fn run(ctx: &ScenarioContext) -> ResultOf {
    scratch_e2e::run_with_controller(ctx, NAME, |config, clients| {
        let fixture = fixture::Fixture::start()?;
        let mut run = Run {
            ctx,
            config,
            clients,
            fixture,
            retained: None,
            deadline: Instant::now() + LIMIT,
            connected: false,
            version: 1,
        };
        let mut primary = None;
        let result = exercise(run.fixture.address, LIMIT, |step, deadline| {
            run.deadline = deadline;
            let result = run.step(step);
            let detail = match &result {
                Ok(observation) => format!("{observation:?}"),
                Err(_) => "error".into(),
            };
            let record = run.record(json!({"step":format!("{step:?}"),"outcome":detail,
                "elapsed_ms":LIMIT.saturating_sub(deadline.saturating_duration_since(Instant::now())).as_millis(),"source":run.fixture.counts()}));
            result
                .and_then(|value| record.map(|()| value))
                .map_err(|error| {
                    if primary.is_none() {
                        primary = Some(error);
                    }
                    "failed"
                })
        });
        if let Err(error) = result {
            run.record(json!({"failure":error}))?;
            return Err(primary.unwrap_or_else(|| fail(error)));
        }
        run.record(json!({"complete":true,"inventory":run.fixture.inventory(),"source":run.fixture.counts()}))
    })
}

pub(super) fn validate(ctx: &ScenarioContext) -> ResultOf<Vec<String>> {
    let log = fs::read_to_string(ctx.scenario_dir.join(EVIDENCE))?;
    validate_evidence(&log)?;
    Ok(vec![format!("artifacts/scenarios/{NAME}/{EVIDENCE}")])
}

fn validate_evidence(log: &str) -> ResultOf {
    let last: Value = serde_json::from_str(
        log.lines()
            .last()
            .ok_or_else(|| fail("missing BYOS evidence"))?,
    )?;
    let mut phases = Vec::new();
    for line in log.lines() {
        let event: Value = serde_json::from_str(line)?;
        if let Some(phase) = event["maintenance"].as_str() {
            if event["source"] != last["source"] || event["inventory"] != last["inventory"] {
                return Err(fail(format!(
                    "source activity during maintenance at {phase}"
                )));
            }
            phases.push(phase.to_owned());
        }
    }
    if phases
        != [
            "baseline", "quota", "tier", "backup", "snapshot", "smount", "cleanup", "hot", "fsck",
            "janitor", "destroy",
        ]
        || ["lists", "heads", "gets"]
            .iter()
            .any(|op| last["source"][op].as_u64().unwrap_or_default() == 0)
        || last["complete"] != true
        || last["source"]["reads"].as_u64().unwrap_or_default() == 0
        || ["copies", "writes", "deletes"]
            .iter()
            .any(|k| last["source"][k] != 0)
        || last["inventory"] != expected(3)
    {
        return Err(fail("incomplete BYOS evidence or changed source"));
    }
    Ok(())
}

#[test]
fn byos_maintenance_requires_coverage_before_and_after_quota() {
    let complete = json!({"complete":true,"inventory":expected(3),
        "source":{"reads":17,"gets":7,"heads":4,"lists":6,"copies":0,"writes":0,"deletes":0}});
    assert!(
        validate_evidence(&complete.to_string()).is_err(),
        "missing tier, backup and hot-accounting evidence"
    );
    let mut rows = ["baseline", "quota", "tier", "backup", "snapshot", "smount", "cleanup", "hot", "fsck", "janitor", "destroy"].map(|phase| {
        json!({"maintenance":phase, "source":complete["source"], "inventory":complete["inventory"]})
    });
    let log = |rows: &[Value]| {
        rows.iter()
            .chain([&complete])
            .map(Value::to_string)
            .collect::<Vec<_>>()
            .join("\n")
    };
    validate_evidence(&log(&rows)).unwrap();
    rows[1]["source"]["heads"] = json!(5);
    assert!(validate_evidence(&log(&rows)).is_err());
}

fn expected(version: u8) -> Value {
    json!({"first/clip.mov":digest(&source(version)),"second/clip.mov":digest(&source(2))})
}

impl Run<'_> {
    fn record(&self, event: Value) -> ResultOf {
        let mut log = fs::OpenOptions::new()
            .append(true)
            .create(true)
            .open(self.ctx.scenario_dir.join(EVIDENCE))?;
        writeln!(log, "{event}")?;
        Ok(())
    }

    fn remaining(&self) -> ResultOf<Duration> {
        self.deadline
            .checked_duration_since(Instant::now())
            .ok_or_else(|| fail("BYOS operation deadline expired"))
    }

    fn path(&self, index: usize, path: &str) -> ResultOf<PathBuf> {
        Ok(std::path::absolute(
            self.clients.client_at(index)?.mount_point.join(path),
        )?)
    }

    fn cli(&self, index: usize, args: &[&str]) -> ResultOf<String> {
        let cmd =
            self.clients
                .command(index, args[0], args.iter().map(|s| s.to_string()).collect())?;
        let mut env = cmd.env;
        if args[0] == "byos-connect" {
            env.push((
                "STUDIOFS_BYOS_ACCESS_KEY".into(),
                uuid::Uuid::new_v4().simple().to_string(),
            ));
            env.push((
                "STUDIOFS_BYOS_SECRET_KEY".into(),
                uuid::Uuid::new_v4().simple().to_string(),
            ));
        }
        let out = SystemCommandExecutor.run(&CommandSpec {
            program: cmd.program,
            args: cmd.args,
            env,
            cwd: None,
            timeout: Some(self.remaining()?),
        })?;
        self.record(json!({"command":args[0],"client":index,"exit":out.status}))?;
        if out.status != 0 {
            return Err(fail(format!(
                "BYOS {} failed on client {index} (exit {})",
                args[0], out.status
            )));
        }
        Ok(out.stdout)
    }

    fn bootstrap(&mut self) -> ResultOf {
        self.clients.create_clients([A, B, ADMIN])?;
        self.clients.init_first_client()?;
        for name in [A, B, ADMIN] {
            let mut env = vec![("STUDIOFS_PG_CHECKPOINT_MAX_VERSION_LAG", "1")];
            if cfg!(target_os = "macos") {
                env.push(("STUDIOFS_MOUNT_BACKEND", "macfuse"));
            }
            self.clients.set_client_env_overrides(name, env)?;
        }
        let db = &self.clients.client_at(0)?.local_metadata_db;
        let format = RedbMetaEngine::open(db)
            .and_then(|engine| engine.get_format_info())
            .map_err(|_| fail("read disposable metadata identity"))?;
        if format.name != self.config.volume_name {
            return Err(fail("unexpected BYOS fixture volume"));
        }
        self.cli(0, &["quota", &format.name, "64M"])?;
        self.clients.mount(A)?;
        let parent = self.path(0, "shared")?;
        run_bounded_mounted_io("publish ordinary parent", self.remaining()?, move || {
            fs::create_dir(parent)
        })?;
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()?;
        let dsn = &self.config.meta_dsn;
        runtime.block_on(async {
            tokio::time::timeout(self.remaining()?, async {
                loop {
                    if attachments::attachment_checkpoint_published(dsn, &format)
                        .await
                        .map_err(|_| fail("query BYOS checkpoint"))?
                    {
                        return Ok::<_, ScenarioError>(());
                    }
                    tokio::time::sleep(self.config.poll_interval).await;
                }
            })
            .await
            .map_err(|_| fail("no activation checkpoint"))?
        })?;
        self.clients.unmount(A)?;
        runtime.block_on(async {
            tokio::time::timeout(
                self.remaining()?,
                attachments::activate_attachments(dsn, &format),
            )
            .await
            .map_err(|_| fail("BYOS activation timeout"))?
            .map_err(|_| fail("BYOS activation refused"))
        })?;
        self.clients.mount(A)?;
        let parent = self.path(0, "shared")?;
        run_bounded_mounted_io("warm absent slot", self.remaining()?, move || {
            if has_entry(&parent, "media")? || parent.join("media").try_exists()? {
                return Err(io::Error::other("occupied BYOS slot"));
            }
            Ok(())
        })?;
        self.fixture.seed(1);
        self.check_source()
    }

    fn check_source(&self) -> ResultOf {
        let counts = self.fixture.counts();
        let inventory = self.fixture.inventory();
        self.record(json!({"inventory":inventory,"source":counts}))?;
        if counts.copies + counts.writes + counts.deletes != 0
            || json!(inventory) != expected(self.version)
        {
            return Err(fail("external mutation or source inventory mismatch"));
        }
        Ok(())
    }

    fn connect(&mut self, prefix: &str) -> ResultOf {
        self.cli(
            0,
            &[
                "byos-connect",
                &self.path(0, SLOT)?.display().to_string(),
                "--endpoint",
                &format!("http://{}", self.fixture.address),
                "--bucket",
                "media",
                "--prefix",
                prefix,
            ],
        )?;
        self.connected = true;
        Ok(())
    }

    fn disconnect(&mut self) -> ResultOf {
        self.connected = false;
        self.cli(
            0,
            &[
                "byos-disconnect",
                &self.path(0, SLOT)?.display().to_string(),
            ],
        )?;
        self.check_source()
    }

    fn peers(&self, step: Step) -> ResultOf<Observation> {
        let mut bindings = vec![];
        for (i, client) in [A, B].into_iter().enumerate() {
            let snapshot = self
                .clients
                .runtime_snapshot_with_timeout(client, self.remaining()?)?;
            let rows = snapshot["byos"].as_array().map_or(&[][..], Vec::as_slice);
            let parent = self.path(i, "shared")?;
            let visible =
                run_bounded_mounted_io("peer membership", self.remaining()?, move || {
                    let listed = has_entry(&parent, "media")?;
                    let path = parent.join("media/clip.mov");
                    if step == Detached {
                        return Ok(!listed
                            && File::open(path)
                                .is_err_and(|e| e.kind() == io::ErrorKind::NotFound));
                    }
                    if !listed {
                        return Ok(false);
                    }
                    match has_entry(&parent.join("media"), "clip.mov") {
                        Ok(true) => Ok(path.metadata()?.len() == 131_103),
                        Ok(false) => Ok(false),
                        Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(false),
                        Err(e) => Err(e),
                    }
                })?;
            if !visible {
                return Ok(Observation::Pending);
            }
            if step == Detached {
                if !rows.is_empty() {
                    return Ok(Observation::Pending);
                }
                continue;
            }
            let [row] = rows else {
                return Ok(Observation::Pending);
            };
            if row["path"] != SLOT
                || row["prefix"] != if step == Attached { "first" } else { "second" }
                || row["credential_state"] != "present"
                || row["health"] != "healthy"
            {
                return Ok(Observation::Pending);
            }
            bindings.push(Binding {
                id: row["attachment_id"]
                    .as_str()
                    .and_then(|s| uuid::Uuid::parse_str(s).ok())
                    .ok_or_else(|| fail("missing attachment id"))?
                    .as_u128(),
                generation: row["generation"]
                    .as_u64()
                    .ok_or_else(|| fail("missing generation"))?,
            });
        }
        if step == Detached {
            Ok(Observation::AbsentOnBoth)
        } else {
            Ok(Observation::Peers(bindings[0], bindings[1]))
        }
    }

    fn file_io(&mut self, step: Step) -> ResultOf<Observation> {
        let path = self.path(1, FILE)?;
        let dest = self.path(1, if step == Copy { COPY } else { PROXY })?;
        let old = self.retained.take();
        let (retained, observation) =
            run_bounded_mounted_io("BYOS retained handle", self.remaining()?, move || {
                if matches!(step, FreshRead | Replace) {
                    return Ok((
                        old,
                        read_and_export(&mut File::open(path)?, FreshRead, io::sink())?,
                    ));
                }
                let mut file = if step == Read {
                    File::open(path)?
                } else {
                    old.ok_or_else(|| io::Error::other("lost open handle"))?
                };
                let observation = match step {
                    OldHandle => {
                        file.seek(io::SeekFrom::Start(0))?;
                        match file.read(&mut [0]) {
                            Err(e) if e.kind() == io::ErrorKind::NotFound => Observation::Denied,
                            Err(e) => return Err(e),
                            Ok(_) => {
                                return Err(io::Error::other("stale read returned data or EOF"));
                            }
                        }
                    }
                    Copy | Proxy => {
                        let mut output = File::create_new(dest)?;
                        let result = read_and_export(&mut file, step, &mut output)?;
                        output.sync_all()?;
                        result
                    }
                    _ => read_and_export(&mut file, step, io::sink())?,
                };
                Ok((Some(file), observation))
            })?;
        self.retained = retained;
        Ok(observation)
    }

    fn copies(&self, step: Step) -> ResultOf<Observation> {
        for path in [COPY, PROXY] {
            let status = self.cli(
                1,
                &[
                    "status",
                    "--path",
                    &self.path(1, path)?.display().to_string(),
                    "--json",
                ],
            )?;
            let value: Value = serde_json::from_str(&status)?;
            if value["path"] != path || value["state"] != "synced" {
                return Ok(Observation::Pending);
            }
        }
        let copy = self.path(0, COPY)?;
        let proxy = self.path(0, PROXY)?;
        run_bounded_mounted_io("read ordinary peer outputs", self.remaining()?, move || {
            let read = |path| fs::read(path).map(|data| digest(&data));
            match read(copy).and_then(|a| Ok(Observation::Ordinary(a, read(proxy)?))) {
                Err(e) if step == Published && e.kind() == io::ErrorKind::NotFound => {
                    Ok(Observation::Pending)
                }
                result => result,
            }
        })
    }

    fn step(&mut self, step: Step) -> ResultOf<Observation> {
        match step {
            Seed => self.bootstrap()?,
            Connect => self.connect("first")?,
            DiscoverPeer => {
                self.clients.discover(B)?;
                self.clients.mount(B)?;
            }
            Attached | Reattached | Detached => return self.peers(step),
            Read | Seek | Copy | Proxy | OldHandle | FreshRead => return self.file_io(step),
            Published | Copies => return self.copies(step),
            Replace => {
                self.check_source()?;
                self.fixture.seed(3);
                self.version = 3;
                self.cli(
                    1,
                    &["byos-refresh", &self.path(1, SLOT)?.display().to_string()],
                )?;
                return self.file_io(step);
            }
            Disconnect => self.disconnect()?,
            Reconnect => self.connect("second")?,
            Maintenance => {
                self.retained.take();
                self.maintenance()?;
            }
            Cleanup => {
                self.retained.take();
                let cleanup = if self.connected {
                    self.disconnect()
                } else {
                    Ok(())
                };
                self.check_source()?;
                cleanup?;
            }
        }
        Ok(Observation::Done)
    }

    fn verify(&self, baseline: fixture::Counts, phase: &str) -> ResultOf {
        let counts = self.fixture.counts();
        let inventory = self.fixture.inventory();
        self.record(json!({"maintenance":phase,"source":counts,"inventory":inventory}))?;
        if counts != baseline || json!(inventory) != expected(self.version) {
            return Err(fail(format!("external source changed during {phase}")));
        }
        Ok(())
    }

    fn maintenance(&mut self) -> ResultOf {
        let baseline = self.fixture.counts();
        self.verify(baseline, "baseline")?;
        let volume = &self.config.volume_name;
        let quota = self
            .clients
            .runtime_snapshot_with_timeout(A, self.remaining()?)?;
        let usage = &quota["logical_quota"]["used_bytes"];
        self.record(json!({"logical_bytes":usage}))?;
        if *usage != 131_103 + 4096 || quota["logical_quota"]["limit_bytes"] != 64 * 1024 * 1024 {
            return Err(fail(
                "logical quota must count only the ordinary copy and proxy",
            ));
        }
        if !quota["byos"].as_array().is_some_and(|rows| matches!(rows.as_slice(), [row] if row["prefix"] == "second" && row["path"] == SLOT)) {
            return Err(fail("missing active second attachment before maintenance"));
        }
        self.verify(baseline, "quota")?;
        let report: Value = serde_json::from_str(&self.cli(
            0,
            &[
                "tier",
                "show",
                &self.path(0, "shared")?.display().to_string(),
                "--recursive",
                "--observe",
            ],
        )?)?;
        let encoded = report["encoded_bytes"].as_u64().unwrap_or_default();
        self.record(json!({"tier_objects":report["objects"],"tier_visited":report["visited"],"encoded":encoded, "tier_observation": report["observation"]}))?;
        if report["observation"] != "verified_payloads"
            || report["objects"] != 2
            || report["visited"] != 3
            || encoded == 0
        {
            return Err(fail(
                "tier observation must cover exactly the copy and proxy",
            ));
        }
        self.verify(baseline, "tier")?;
        self.clients.discover(ADMIN)?;
        self.backup()?;
        self.verify(baseline, "backup")?;
        let snapshot = self.cli(2, &snapshot_v2::snapshot_create_args(volume))?;
        let id =
            snapshot_v2::parse_snapshot_id(&snapshot).ok_or_else(|| fail("missing snapshot id"))?;
        self.verify(baseline, "snapshot")?;
        let admin = self.clients.client_at(2)?;
        let path = snapshot_v2::snapshot_mount_path(self.ctx, volume)?;
        let mut mount_config = self.config.clone();
        if cfg!(target_os = "macos") {
            mount_config
                .client_env_overrides
                .entry(ADMIN.into())
                .or_default()
                .push(("STUDIOFS_MOUNT_BACKEND".into(), "macfuse".into()));
        }
        let mut process =
            snapshot_v2::spawn_snapshot_mount(&mount_config, admin, self.ctx, &id, &path)?;
        let check = (|| {
            snapshot_v2::wait_for_snapshot_mount(&mut process, &path, self.remaining()?)?;
            let root = path.clone();
            run_bounded_mounted_io(
                "snapshot unavailable placeholder",
                self.remaining()?,
                move || {
                    if !has_entry(&root.join("shared"), "media")?
                        || !root.join(SLOT).is_dir()
                        || fs::read_dir(root.join(SLOT))
                            .and_then(|mut entries| entries.next().transpose())
                            .is_ok()
                        || File::open(root.join(FILE)).is_ok()
                        || digest(&fs::read(root.join(COPY))?) != digest(&source(1))
                    {
                        return Err(io::Error::other(
                            "snapshot placeholder or ordinary control mismatch",
                        ));
                    }
                    Ok(())
                },
            )?;
            self.record(json!({"snapshot_placeholder":"unavailable"}))?;
            self.verify(baseline, "smount")
        })();
        snapshot_v2::finish_snapshot_with_cleanup(
            admin,
            self.ctx,
            &mount_config,
            &path,
            &mut process,
            check,
        )?;
        self.cli(2, &["snapshot", volume, "delete", &id])?;
        loop {
            let list = self.cli(2, &["snapshot", volume, "list"])?;
            if !list
                .lines()
                .any(|line| line.starts_with(&id) && !line.contains("state=Deleted"))
            {
                break;
            }
            std::thread::park_timeout(self.remaining()?.min(self.config.poll_interval));
        }
        self.verify(baseline, "cleanup")?;
        self.clients.unmount_all()?;
        // No live control socket remains for disconnect during error cleanup.
        self.connected = false;
        self.hot_usage(encoded)?;
        self.verify(baseline, "hot")?;
        let cache = self.clients.client_at(0)?.cache_dir.display().to_string();
        let fsck: Value = serde_json::from_str(&self.cli(
            0,
            &[
                "fsck",
                volume,
                "--cache-dir",
                &cache,
                "--check-only",
                "--json",
            ],
        )?)?;
        let coverage = &fsck["coverage"];
        self.record(json!({"fsck":fsck["outcome"],"coverage":coverage}))?;
        if fsck["outcome"] != "clean"
            || ["metadata", "scratch", "payload"]
                .iter()
                .any(|key| coverage[key] != true)
        {
            return Err(fail("incomplete volume inspection"));
        }
        self.verify(baseline, "fsck")?;
        let scan = self.cli(
            0,
            &[
                "janitor",
                volume,
                "--cache-dir",
                &cache,
                "--full-scan",
                "--output",
                "jsonl",
            ],
        )?;
        let cycle = scan
            .lines()
            .filter_map(|s| serde_json::from_str::<Value>(s).ok())
            .find(|v| v["event"] == "cycle")
            .ok_or_else(|| fail("missing janitor cycle"))?;
        self.record(
            json!({"janitor_coverage":cycle["coverage"],"listed_entries":cycle["listed_entries"],
            "partial":cycle["partial"], "delete_attempted":cycle["delete_attempted"]}),
        )?;
        if cycle["coverage"] != "complete"
            || cycle["partial"] != false
            || cycle["listed_entries"].as_u64().unwrap_or_default() < 2
        {
            return Err(fail("incomplete janitor scan"));
        }
        self.verify(baseline, "janitor")?;
        self.destroy()?;
        self.verify(baseline, "destroy")
    }

    fn destroy(&self) -> ResultOf {
        // Scope both confirmations to the disposable volume initialized above.
        let client = self.clients.client_at(0)?;
        let volume = &self.config.volume_name;
        let mut confirm = tempfile::tempfile_in(&self.ctx.scenario_dir)?;
        writeln!(confirm, "y\n{volume}")?;
        confirm.rewind()?;
        let mut command = snapshot_v2::cli_command(self.config, client, ["destroy", volume]);
        use std::process::Stdio;
        command
            .stdin(confirm)
            .stdout(Stdio::piped())
            .stderr(Stdio::piped());
        let out = crate::infra::run_command(
            command,
            Some(self.remaining()?),
            false,
            "BYOS full destroy".into(),
        )?;
        self.record(json!({"command":"destroy","exit":out.status}))?;
        if out.status != 0
            || !out.stdout.contains("Remote metadata and data deleted")
            || client.local_metadata_db.try_exists()?
        {
            return Err(fail("full disposable destroy did not complete"));
        }
        Ok(())
    }
}

fn has_entry(parent: &std::path::Path, name: &str) -> io::Result<bool> {
    for entry in fs::read_dir(parent)? {
        if entry?.file_name() == name {
            return Ok(true);
        }
    }
    Ok(false)
}
