//! Multi-client metadata-server chaos for the shared PostgreSQL/Valkey matrix
//! (SFS-1050).
//!
//! Three clients mount one volume through a Toxiproxy listener that fronts the
//! run's metadata server, PostgreSQL or Valkey. They run parallel creates,
//! renames, deletes and directory creates while the harness:
//!
//! - kills the metadata server with `SIGKILL` before, during and after a batch
//!   of operations, and restarts it;
//! - stalls every metadata connection (Toxiproxy `timeout` toxic, timeout 0);
//! - kills one mounted client process right after an `fsync`ed write.
//!
//! Each client changes only its own subtree plus uniquely named files in a
//! shared directory, so the final namespace is a deterministic model. The
//! three clients and a cold observer that mounts last must all show exactly
//! that model. A lost acknowledged batch, a replayed rename, or a partial batch
//! shows up as a missing, extra, or different file on some client.

use super::*;

/// Registered scenario name.
pub const MOUNTED_METADATA_CHAOS_MULTI_CLIENT: &str = "mounted-metadata-chaos-multi-client";

const SUMMARY_FILE: &str = "metadata-chaos-summary.json";
const ROOT: &str = "chaos";
const SHARED: &str = "chaos/shared";
const WRITERS: [&str; 3] = ["client-a", "client-b", "client-c"];
const OBSERVER: &str = "client-d";
const PROXY: &str = "studiofs-meta";
const STALL_TOXIC: &str = "metadata-stall";
const LATENCY_TOXIC: &str = "metadata-kill-during-latency";
/// Downstream latency applied during `kill-during` so in-flight metadata
/// publication stays observable while `SIGKILL` strikes. The `kill-before`
/// restart leaves writers reconnecting, and a TLS PostgreSQL connect takes
/// about five server round trips (SSLRequest, TLS handshake, three SCRAM
/// steps), so 5 x latency must stay under the clients' 5 s connect timeout.
const KILL_DURING_LATENCY_MS: u64 = 600;
/// Operations every writer finishes before the in-flight server kill.
const KILL_DURING_TRIGGER: usize = 3;
const TRIGGER_TIMEOUT: Duration = Duration::from_secs(60);
const TRIGGER_POLL: Duration = Duration::from_millis(20);
const CHAOS_CONVERGENCE_TIMEOUT: Duration = Duration::from_secs(240);
const CHAOS_CONVERGENCE_POLL: Duration = Duration::from_millis(250);
/// Bound for a stalled writer to report metadata publication as blocked.
const STALL_WAIT_TIMEOUT: Duration = Duration::from_secs(90);
const STALL_WAIT_POLL: Duration = Duration::from_millis(250);

#[derive(Debug, Clone, Copy)]
pub(in crate::scenario) struct MountedMetadataChaosMultiClient;

impl Scenario for MountedMetadataChaosMultiClient {
    fn definition(&self) -> ScenarioDefinition {
        ScenarioDefinition {
            name: MOUNTED_METADATA_CHAOS_MULTI_CLIENT,
            description: "three clients run parallel namespace changes while the metadata server is SIGKILLed before/during/after operations, its connections stall, and a client process is killed",
            requires_studiofs_bin: true,
        }
    }

    fn setup(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        fs::create_dir_all(&context.scenario_dir)?;
        Ok(())
    }

    fn run(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        let Some(config) = &context.client_controller_config else {
            return Err(ScenarioError::MissingComposeInfrastructure);
        };
        let manifest = read_manifest(context)?;
        let compose = compose_control_from_manifest(context)?;
        let backend = config.meta_backend();
        let service = backend.service_name();
        let api_port = manifest_port(&manifest, crate::infra::TOXIPROXY_API_SERVICE_NAME)?;
        let proxy_port = manifest_port(&manifest, crate::infra::TOXIPROXY_META_SERVICE_NAME)?;
        let toxiproxy = crate::infra::ToxiproxyApi::new("127.0.0.1", api_port);
        toxiproxy.create_proxy(
            PROXY,
            &format!("0.0.0.0:{}", crate::infra::TOXIPROXY_META_LISTEN_PORT),
            &format!("{service}:{}", backend.container_port()),
        )?;
        let mut proxied = config.clone();
        proxied.meta_dsn = redirect_dsn(&config.meta_dsn, proxy_port)?;
        let mut controller = MultiClientController::new(proxied, SystemClientProcessExecutor);

        let mut server_down = false;
        let mut stalled = false;
        let mut latency_active = false;
        let result = run_chaos(
            context,
            &mut controller,
            &compose,
            &toxiproxy,
            service,
            &mut server_down,
            &mut stalled,
            &mut latency_active,
        );

        let mut recovery = Vec::new();
        if stalled && let Err(error) = toxiproxy.remove_toxic(PROXY, STALL_TOXIC) {
            recovery.push(format!("remove stall: {error}"));
        }
        if latency_active && let Err(error) = toxiproxy.remove_toxic(PROXY, LATENCY_TOXIC) {
            recovery.push(format!("remove latency: {error}"));
        }
        if server_down && let Err(error) = compose.start_service(service, &SystemCommandExecutor) {
            recovery.push(format!("restart {service}: {error}"));
        }
        if let Err(error) = controller.unmount_all() {
            recovery.push(format!("unmount clients: {error}"));
        }
        if let Err(error) = toxiproxy.delete_proxy(PROXY) {
            recovery.push(format!("delete proxy: {error}"));
        }
        match (result, recovery.is_empty()) {
            (Ok(()), true) => Ok(()),
            (Err(primary), true) => Err(primary),
            (Ok(()), false) => Err(io::Error::other(recovery.join("; ")).into()),
            (Err(primary), false) => Err(ScenarioError::CleanupAfterFailure {
                context: "metadata chaos".into(),
                primary: Box::new(primary),
                cleanup: Box::new(io::Error::other(recovery.join("; ")).into()),
            }),
        }
    }

    fn validate(&self, context: &ScenarioContext) -> Result<Vec<String>, ScenarioError> {
        let summary: serde_json::Value =
            serde_json::from_slice(&fs::read(context.scenario_dir.join(SUMMARY_FILE))?)?;
        let inflight_before_kill = summary["kill_during_evidence"]["inflight_metadata_ops"]
            .as_u64()
            .unwrap_or(0);
        if summary["passed"].as_bool() != Some(true)
            || summary["durability_after_sigkill"]["passed"].as_bool() != Some(true)
            || inflight_before_kill == 0
        {
            return Err(io::Error::other(format!(
                "metadata chaos did not satisfy durability, in-flight kill-during, and convergence assertions: mismatches={} durability={} kill_during={}",
                summary["mismatches"],
                summary["durability_after_sigkill"],
                summary["kill_during_evidence"]
            ))
            .into());
        }
        Ok(vec![format!(
            "artifacts/scenarios/{MOUNTED_METADATA_CHAOS_MULTI_CLIENT}/{SUMMARY_FILE}"
        )])
    }

    fn cleanup(&self, _context: &ScenarioContext) -> Result<(), ScenarioError> {
        Ok(())
    }

    fn supported_meta_backends(&self) -> &'static [MetaBackend] {
        ALL_META_BACKENDS
    }
}

/// One mounted namespace change.
#[derive(Debug, Clone, PartialEq, Eq)]
enum ChaosOp {
    Mkdir(String),
    Write(String, Vec<u8>),
    Rename(String, String),
    Delete(String),
}

impl ChaosOp {
    fn label(&self) -> String {
        match self {
            Self::Mkdir(path) => format!("mkdir {path}"),
            Self::Write(path, _) => format!("write {path}"),
            Self::Rename(from, to) => format!("rename {from} -> {to}"),
            Self::Delete(path) => format!("delete {path}"),
        }
    }

    fn apply(&self, mount: &Path) -> Result<(), ScenarioError> {
        let label = format!("metadata chaos {} on {}", self.label(), mount.display());
        let op = self.clone();
        let mount = mount.to_path_buf();
        chaos_io_pool().run(label, MOUNTED_WRITE_READBACK_TIMEOUT, move || match op {
            ChaosOp::Mkdir(path) => fs::create_dir_all(mount.join(path)),
            ChaosOp::Write(path, payload) => write_parented(mount.join(path), &payload),
            ChaosOp::Rename(from, to) => fs::rename(mount.join(from), mount.join(to)),
            ChaosOp::Delete(path) => fs::remove_file(mount.join(path)),
        })
    }
}

/// Bounded mounted-I/O pool with one worker per writer. The shared default
/// pool allows a single worker, which would serialize the parallel phases. A
/// timed-out operation keeps its permit, so a wedged mount still fails fast.
fn chaos_io_pool() -> &'static BoundedMountedIoPool {
    static POOL: OnceLock<BoundedMountedIoPool> = OnceLock::new();
    POOL.get_or_init(|| BoundedMountedIoPool::new(WRITERS.len()))
}

/// Expected namespace below [`ROOT`]: directories and file contents.
#[derive(Debug, Default)]
struct NamespaceModel {
    dirs: std::collections::BTreeSet<String>,
    files: std::collections::BTreeMap<String, Vec<u8>>,
}

impl NamespaceModel {
    fn record(&mut self, op: &ChaosOp) {
        match op {
            ChaosOp::Mkdir(path) => self.add_dirs(path),
            ChaosOp::Write(path, payload) => {
                if let Some((parent, _)) = path.rsplit_once('/') {
                    self.add_dirs(parent);
                }
                self.files.insert(path.clone(), payload.clone());
            }
            ChaosOp::Rename(from, to) => {
                if let Some(payload) = self.files.remove(from) {
                    self.files.insert(to.clone(), payload);
                }
            }
            ChaosOp::Delete(path) => {
                self.files.remove(path);
            }
        }
    }

    fn add_dirs(&mut self, path: &str) {
        let mut current = String::new();
        for part in path.split('/') {
            if !current.is_empty() {
                current.push('/');
            }
            current.push_str(part);
            self.dirs.insert(current.clone());
        }
    }

    /// Differences between this model and one client's final snapshot.
    fn mismatches(&self, snapshot: &crate::mounted_tree::MountedTreeSnapshot) -> Vec<String> {
        use crate::mounted_tree::TreeEntryKind;
        let in_root = |path: &str| path == ROOT || path.starts_with(&format!("{ROOT}/"));
        let mut problems = Vec::new();
        let mut seen_files = std::collections::BTreeSet::new();
        let mut seen_dirs = std::collections::BTreeSet::new();
        for entry in snapshot.entries.iter().filter(|entry| in_root(&entry.path)) {
            match entry.entry_type {
                TreeEntryKind::Directory => {
                    seen_dirs.insert(entry.path.clone());
                    if !self.dirs.contains(&entry.path) {
                        problems.push(format!("unexpected directory {}", entry.path));
                    }
                }
                TreeEntryKind::File => {
                    seen_files.insert(entry.path.clone());
                    match self.files.get(&entry.path) {
                        None => problems.push(format!("unexpected file {}", entry.path)),
                        Some(payload) => {
                            let expected = bytes_sha256(payload);
                            if entry.checksum_sha256.as_deref() != Some(expected.as_str()) {
                                problems.push(format!(
                                    "content of {} is {:?}, expected {expected}",
                                    entry.path, entry.checksum_sha256
                                ));
                            }
                        }
                    }
                }
                other => problems.push(format!("unexpected {other:?} {}", entry.path)),
            }
        }
        problems.extend(
            self.files
                .keys()
                .filter(|path| !seen_files.contains(*path))
                .map(|path| format!("missing file {path}")),
        );
        problems.extend(
            self.dirs
                .iter()
                .filter(|path| !seen_dirs.contains(*path))
                .map(|path| format!("missing directory {path}")),
        );
        problems
    }
}

#[derive(Debug, Serialize)]
struct PhaseRecord {
    phase: &'static str,
    started_ms: u128,
    finished_ms: u128,
    operations: usize,
    detail: String,
}

fn payload(client: &str, name: &str) -> Vec<u8> {
    format!("metadata chaos {client} {name}\n").into_bytes()
}

fn client_dir(client: &str) -> String {
    format!("{ROOT}/{client}")
}

/// Per-client operations of one phase; every client gets its own list.
fn phase_ops(phase: &str, client: &str) -> Vec<ChaosOp> {
    let dir = client_dir(client);
    let file = |name: &str| format!("{dir}/{name}");
    let write = |name: &str| ChaosOp::Write(file(name), payload(client, name));
    match phase {
        "base" => vec![
            ChaosOp::Mkdir(dir.clone()),
            write("base-0.txt"),
            write("base-1.txt"),
            write("base-2.txt"),
            write("base-3.txt"),
            ChaosOp::Write(
                format!("{SHARED}/{client}-base.txt"),
                payload(client, "shared-base"),
            ),
        ],
        "kill-before" => vec![
            write("kill-before-0.txt"),
            write("kill-before-1.txt"),
            ChaosOp::Rename(file("base-0.txt"), file("kill-before-renamed.txt")),
            ChaosOp::Delete(file("base-1.txt")),
        ],
        "kill-during" => vec![
            write("kill-during-0.txt"),
            write("kill-during-1.txt"),
            write("kill-during-2.txt"),
            ChaosOp::Rename(file("kill-during-0.txt"), file("kill-during-moved.txt")),
            ChaosOp::Delete(file("kill-during-1.txt")),
            ChaosOp::Mkdir(file("kill-during-dir")),
            write("kill-during-dir/nested.txt"),
            ChaosOp::Write(
                format!("{SHARED}/{client}-kill-during.txt"),
                payload(client, "shared-kill-during"),
            ),
        ],
        "stall" => vec![
            write("stall-0.txt"),
            write("stall-1.txt"),
            ChaosOp::Rename(file("base-2.txt"), file("stall-renamed.txt")),
            ChaosOp::Delete(file("kill-before-0.txt")),
        ],
        "kill-after" => vec![
            write("kill-after-0.txt"),
            ChaosOp::Rename(file("kill-during-2.txt"), file("kill-after-renamed.txt")),
            ChaosOp::Delete(file("base-3.txt")),
        ],
        _ => Vec::new(),
    }
}

/// An action that runs once every writer finished the given number of
/// operations and is paused at the wave-2 gate. Calling the provided callback
/// unblocks the remaining operations concurrently with the fault action.
type PhaseTrigger<'a> = (
    usize,
    &'a mut dyn FnMut(&[usize], &dyn Fn()) -> Result<(), ScenarioError>,
);

/// Runs one phase on every writer in parallel. When `trigger` is supplied,
/// every writer pauses after finishing `count` operations so the caller can
/// observe an in-flight publication stage and release the remaining operations
/// concurrently with the fault.
fn run_parallel_phase(
    clients: &[ClientSpec],
    phase: &'static str,
    model: &mut NamespaceModel,
    trigger: Option<PhaseTrigger<'_>>,
) -> Result<usize, ScenarioError> {
    let progress: Vec<Arc<AtomicUsize>> = clients
        .iter()
        .map(|_| Arc::new(AtomicUsize::new(0)))
        .collect();
    let gate_count = trigger.as_ref().map(|(count, _)| *count);
    let release_rest = Arc::new(AtomicBool::new(gate_count.is_none()));
    let plans: Vec<Vec<ChaosOp>> = clients
        .iter()
        .map(|client| phase_ops(phase, &client.name))
        .collect();
    let workers: Vec<_> = clients
        .iter()
        .zip(&plans)
        .zip(&progress)
        .map(|((client, plan), done)| {
            let (mount, plan, done, release_rest) = (
                client.mount_point.clone(),
                plan.clone(),
                done.clone(),
                release_rest.clone(),
            );
            thread::spawn(move || {
                for (index, op) in plan.iter().enumerate() {
                    if gate_count.is_some_and(|count| index == count) {
                        let deadline = Instant::now() + TRIGGER_TIMEOUT;
                        while !release_rest.load(Ordering::Acquire) && Instant::now() < deadline {
                            thread::sleep(TRIGGER_POLL);
                        }
                    }
                    op.apply(&mount)?;
                    done.fetch_add(1, Ordering::Release);
                }
                Ok::<_, ScenarioError>(())
            })
        })
        .collect();

    let mut trigger_error = None;
    if let Some((count, action)) = trigger {
        let deadline = Instant::now() + TRIGGER_TIMEOUT;
        let reached = || {
            progress
                .iter()
                .zip(&plans)
                .all(|(done, plan)| done.load(Ordering::Acquire) >= count.min(plan.len()))
        };
        while !reached() && Instant::now() < deadline {
            thread::sleep(TRIGGER_POLL);
        }
        let release = || release_rest.store(true, Ordering::Release);
        trigger_error = if reached() {
            let counts: Vec<usize> = progress
                .iter()
                .map(|done| done.load(Ordering::Acquire))
                .collect();
            let err = action(&counts, &release).err();
            release();
            err
        } else {
            release();
            Some(
                io::Error::other(format!("{phase}: writers did not reach {count} operations"))
                    .into(),
            )
        };
    }

    let mut first_error = trigger_error;
    for worker in workers {
        let outcome = worker
            .join()
            .unwrap_or_else(|_| Err(io::Error::other(format!("{phase} worker panicked")).into()));
        if let Err(error) = outcome
            && first_error.is_none()
        {
            first_error = Some(error);
        }
    }
    if let Some(error) = first_error {
        return Err(error);
    }
    let mut applied = 0;
    for plan in &plans {
        for op in plan {
            model.record(op);
            applied += 1;
        }
    }
    Ok(applied)
}

#[expect(
    clippy::too_many_arguments,
    clippy::too_many_lines,
    reason = "the scenario reads best as one ordered fault schedule"
)]
fn run_chaos(
    context: &ScenarioContext,
    controller: &mut MultiClientController<SystemClientProcessExecutor>,
    compose: &ComposeServiceControl,
    toxiproxy: &crate::infra::ToxiproxyApi,
    service: &'static str,
    server_down: &mut bool,
    stalled: &mut bool,
    latency_active: &mut bool,
) -> Result<(), ScenarioError> {
    let executor = SystemCommandExecutor;
    let started = Instant::now();
    let since = |instant: Instant| instant.duration_since(started).as_millis();
    let mut phases = Vec::new();
    let mut model = NamespaceModel::default();

    controller.bootstrap_volume(VolumeBootstrapOptions {
        client_names: WRITERS
            .iter()
            .chain(std::iter::once(&OBSERVER))
            .map(|name| (*name).to_string())
            .collect(),
        clean_existing_local_metadata: true,
    })?;
    for writer in WRITERS {
        controller.mount(writer)?;
    }
    let writers: Vec<ClientSpec> = WRITERS
        .iter()
        .map(|name| controller.client_by_name(name).cloned())
        .collect::<Result<_, _>>()?;
    let writer_mounts: Vec<ClientMount> = writers
        .iter()
        .map(|client| ClientMount::new(client.name.clone(), client.mount_point.clone()))
        .collect();

    // One client creates the shared directory first, so the parallel phases
    // never race on creating the same parent directory.
    let phase_start = Instant::now();
    let seed = ChaosOp::Mkdir(SHARED.to_string());
    seed.apply(&writers[0].mount_point)?;
    model.record(&seed);
    wait_for_convergence(
        &writer_mounts,
        context.scenario_dir.join("validation-seed"),
        CHAOS_CONVERGENCE_TIMEOUT,
        CHAOS_CONVERGENCE_POLL,
    )?;

    // Baseline, converged and durably acknowledged before any fault.
    let applied = run_parallel_phase(&writers, "base", &mut model, None)?;
    wait_for_convergence(
        &writer_mounts,
        context.scenario_dir.join("validation-base"),
        CHAOS_CONVERGENCE_TIMEOUT,
        CHAOS_CONVERGENCE_POLL,
    )?;
    for writer in &writers {
        wait_for_sync_safe(controller, &writer.name)?;
    }
    phases.push(PhaseRecord {
        phase: "base",
        started_ms: since(phase_start),
        finished_ms: since(Instant::now()),
        operations: applied,
        detail: "parallel creates on three clients, converged and acknowledged safe".into(),
    });

    // Post-acknowledgment crash durability: unmount every writer so nothing can
    // republish, SIGKILL and restart the metadata server, then boot the cold
    // observer alone and confirm every acknowledged base entry survived.
    let phase_start = Instant::now();
    for writer in WRITERS {
        controller.unmount(writer)?;
    }
    *server_down = true;
    compose.kill_service(service, &executor)?;
    compose.start_service(service, &executor)?;
    *server_down = false;
    controller.mount(OBSERVER)?;
    let observer_spec = controller.client_by_name(OBSERVER)?.clone();
    let observer_mount = ClientMount::new(
        observer_spec.name.clone(),
        observer_spec.mount_point.clone(),
    );
    let durability_elapsed_ms = wait_for_client_model(&observer_mount, &model)?;
    let durability_after_sigkill = json!({
        "observer": OBSERVER,
        "writers_unmounted": true,
        "expected_files": model.files.len(),
        "expected_dirs": model.dirs.len(),
        "elapsed_ms": durability_elapsed_ms,
        "passed": true,
    });
    controller.unmount(OBSERVER)?;
    for writer in WRITERS {
        controller.remount(writer)?;
    }
    phases.push(PhaseRecord {
        phase: "durability-after-sigkill",
        started_ms: since(phase_start),
        finished_ms: since(Instant::now()),
        operations: 0,
        detail: format!(
            "unmounted writers, SIGKILL {service}, restarted, and verified acknowledged base state on cold observer {OBSERVER}"
        ),
    });

    // SIGKILL before the batch: every operation runs against a dead server.
    let phase_start = Instant::now();
    *server_down = true;
    compose.kill_service(service, &executor)?;
    let applied = run_parallel_phase(&writers, "kill-before", &mut model, None)?;
    compose.start_service(service, &executor)?;
    *server_down = false;
    phases.push(PhaseRecord {
        phase: "kill-before",
        started_ms: since(phase_start),
        finished_ms: since(Instant::now()),
        operations: applied,
        detail: format!("SIGKILL {service}, then parallel operations, then restart"),
    });

    // SIGKILL during the batch: slow metadata RPCs through Toxiproxy, wait
    // until wave 1 finishes and a writer observably enters metadata
    // publication, then release wave 2 and SIGKILL the metadata server.
    let phase_start = Instant::now();
    *latency_active = true;
    toxiproxy.add_latency(PROXY, LATENCY_TOXIC, KILL_DURING_LATENCY_MS)?;
    let mut kill_during_evidence = serde_json::Value::Null;
    let total_ops_per_writer: Vec<usize> = writers
        .iter()
        .map(|writer| phase_ops("kill-during", &writer.name).len())
        .collect();
    let mut kill_during = |completed: &[usize], release: &dyn Fn()| {
        let (observed_writer, inflight_ops, snapshot) =
            wait_for_any_inflight_publication(controller, &writers)?;
        kill_during_evidence = json!({
            "writer": observed_writer,
            "inflight_metadata_ops": inflight_ops,
            "pending_metadata_ops": snapshot["synchronization"]["state"]["pending_metadata_ops"],
            "sync_safety": snapshot["sync_safety"],
            "completed_before_kill": completed,
            "total_ops_per_writer": total_ops_per_writer,
            "latency_ms": KILL_DURING_LATENCY_MS,
        });
        release();
        *server_down = true;
        compose
            .kill_service(service, &executor)
            .map_err(ScenarioError::from)
    };
    let applied = run_parallel_phase(
        &writers,
        "kill-during",
        &mut model,
        Some((KILL_DURING_TRIGGER, &mut kill_during)),
    )?;
    toxiproxy.remove_toxic(PROXY, LATENCY_TOXIC)?;
    *latency_active = false;
    compose.start_service(service, &executor)?;
    *server_down = false;
    phases.push(PhaseRecord {
        phase: "kill-during",
        started_ms: since(phase_start),
        finished_ms: since(Instant::now()),
        operations: applied,
        detail: format!(
            "added {KILL_DURING_LATENCY_MS}ms latency, observed active metadata publication after {KILL_DURING_TRIGGER} ops/writer, released wave 2 and SIGKILLed {service}"
        ),
    });

    // Connection stall: the proxy holds every byte until the toxic is removed.
    let phase_start = Instant::now();
    *stalled = true;
    toxiproxy.add_stall(PROXY, STALL_TOXIC)?;
    let applied = run_parallel_phase(&writers, "stall", &mut model, None)?;
    // The stall must bite: every writer reports metadata publication as the
    // blocked step, and no peer sees another writer's stalled file yet.
    let mut stall_evidence = Vec::new();
    for writer in &writers {
        let snapshot = wait_for_metadata_wait(controller, &writer.name)?;
        let stalled_file = format!("{}/stall-0.txt", client_dir(&writer.name));
        let peer = writers
            .iter()
            .find(|peer| peer.name != writer.name)
            .ok_or_else(|| io::Error::other("metadata chaos needs two writers"))?;
        let probe = peer.mount_point.join(&stalled_file);
        let visible_to_peer = chaos_io_pool().run(
            format!(
                "metadata chaos stalled visibility probe {}",
                probe.display()
            ),
            MOUNTED_WRITE_READBACK_TIMEOUT,
            move || Ok(probe.exists()),
        )?;
        if visible_to_peer {
            return Err(io::Error::other(format!(
                "{} saw {stalled_file} while every metadata connection was stalled",
                peer.name
            ))
            .into());
        }
        stall_evidence.push(json!({
            "writer": writer.name,
            "sync_safety": snapshot["sync_safety"],
            "peer": peer.name,
            "peer_saw_stalled_file": visible_to_peer,
        }));
    }
    toxiproxy.remove_toxic(PROXY, STALL_TOXIC)?;
    *stalled = false;
    phases.push(PhaseRecord {
        phase: "stall",
        started_ms: since(phase_start),
        finished_ms: since(Instant::now()),
        operations: applied,
        detail: "Toxiproxy timeout toxic (timeout 0) on every metadata connection until every writer reported a metadata wait".into(),
    });

    // SIGKILL right after the batch, before publication can settle.
    let phase_start = Instant::now();
    let applied = run_parallel_phase(&writers, "kill-after", &mut model, None)?;
    *server_down = true;
    compose.kill_service(service, &executor)?;
    compose.start_service(service, &executor)?;
    *server_down = false;
    phases.push(PhaseRecord {
        phase: "kill-after",
        started_ms: since(phase_start),
        finished_ms: since(Instant::now()),
        operations: applied,
        detail: format!("parallel operations, then SIGKILL {service} and restart"),
    });

    // A mounted client dies right after an fsynced write and remounts.
    let phase_start = Instant::now();
    let crash_client = &writers[2];
    let crash_path = format!("{}/crash.txt", client_dir(&crash_client.name));
    let crash_payload = payload(&crash_client.name, "crash");
    let crash_op = ChaosOp::Write(crash_path.clone(), crash_payload.clone());
    let crash_path = crash_client.mount_point.join(crash_path);
    chaos_io_pool().run(
        format!(
            "metadata chaos durable crash write on {}",
            crash_path.display()
        ),
        MOUNTED_WRITE_READBACK_TIMEOUT,
        move || {
            write_parented_with_barrier_sync_progress(
                &crash_path,
                &crash_payload,
                None,
                "metadata-chaos-client-crash",
                None,
                BarrierWriteMode::Overwrite,
            )
        },
    )?;
    model.record(&crash_op);
    controller.force_kill(&crash_client.name)?;
    controller.remount(&crash_client.name)?;
    phases.push(PhaseRecord {
        phase: "client-kill",
        started_ms: since(phase_start),
        finished_ms: since(Instant::now()),
        operations: 1,
        detail: format!(
            "force-kill {} after an fsynced write, remount",
            crash_client.name
        ),
    });

    let writer_convergence = wait_for_convergence(
        &writer_mounts,
        context.scenario_dir.join("validation-writers"),
        CHAOS_CONVERGENCE_TIMEOUT,
        CHAOS_CONVERGENCE_POLL,
    )?;
    controller.remount(OBSERVER)?;
    let observer = controller.client_by_name(OBSERVER)?.clone();
    let mut all_mounts = writer_mounts.clone();
    all_mounts.push(ClientMount::new(
        observer.name.clone(),
        observer.mount_point,
    ));
    let final_convergence = wait_for_convergence(
        &all_mounts,
        context.scenario_dir.join("validation-final"),
        CHAOS_CONVERGENCE_TIMEOUT,
        CHAOS_CONVERGENCE_POLL,
    )?;

    let mismatches: BTreeMapAlias = final_convergence
        .snapshots
        .iter()
        .map(|snapshot| (snapshot.client.clone(), model.mismatches(snapshot)))
        .filter(|(_, problems)| !problems.is_empty())
        .collect();
    let passed = mismatches.is_empty()
        && final_convergence.comparison.converged
        && final_convergence.snapshots.len() == WRITERS.len() + 1;
    fs::write(
        context.scenario_dir.join(SUMMARY_FILE),
        serde_json::to_vec_pretty(&json!({
            "scenario": MOUNTED_METADATA_CHAOS_MULTI_CLIENT,
            "run_id": context.run_id,
            "metadata_service": service,
            "writers": WRITERS,
            "observer": OBSERVER,
            "phases": phases,
            "durability_after_sigkill": durability_after_sigkill,
            "kill_during_evidence": kill_during_evidence,
            "stall_evidence": stall_evidence,
            "expected_files": model.files.len(),
            "expected_dirs": model.dirs.len(),
            "writer_convergence_ms": writer_convergence.elapsed_ms,
            "final_convergence_ms": final_convergence.elapsed_ms,
            "compared_clients": final_convergence.comparison.compared_clients,
            "mismatches": mismatches,
            "passed": passed,
        }))?,
    )?;
    Ok(())
}

type BTreeMapAlias = std::collections::BTreeMap<String, Vec<String>>;

/// Waits, bounded, until `client` reports `sync_safety.state == "safe"`.
fn wait_for_sync_safe(
    controller: &MultiClientController<SystemClientProcessExecutor>,
    client: &str,
) -> Result<serde_json::Value, ScenarioError> {
    let deadline = Instant::now() + STALL_WAIT_TIMEOUT;
    loop {
        let snapshot = controller.runtime_snapshot(client)?;
        if snapshot["sync_safety"]["state"] == "safe" {
            return Ok(snapshot);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "{client} never reached sync_safety=safe; last sync_safety={}",
                snapshot["sync_safety"]
            ))
            .into());
        }
        thread::sleep(STALL_WAIT_POLL);
    }
}

/// Waits, bounded, until any writer has at least one metadata publication
/// batch actively claimed and in flight (`inflight_metadata_ops > 0`), rather
/// than merely queued locally.
fn wait_for_any_inflight_publication(
    controller: &MultiClientController<SystemClientProcessExecutor>,
    writers: &[ClientSpec],
) -> Result<(String, u64, serde_json::Value), ScenarioError> {
    let deadline = Instant::now() + STALL_WAIT_TIMEOUT;
    let mut last_states = Vec::new();
    loop {
        last_states.clear();
        for writer in writers {
            let snapshot = controller.runtime_snapshot(&writer.name)?;
            let state = &snapshot["synchronization"]["state"];
            let inflight = state["inflight_metadata_ops"].as_u64().unwrap_or(0);
            if inflight > 0 {
                return Ok((writer.name.clone(), inflight, snapshot));
            }
            last_states.push(format!(
                "{}(inflight={},pending={},sync_safety={})",
                writer.name,
                inflight,
                state["pending_metadata_ops"].as_u64().unwrap_or(0),
                snapshot["sync_safety"]
            ));
        }
        if Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "no writer reported inflight_metadata_ops > 0 during kill-during; last states: {}",
                last_states.join(", ")
            ))
            .into());
        }
        thread::sleep(TRIGGER_POLL);
    }
}

/// Waits, bounded, until one mounted client's tree matches `model` exactly.
fn wait_for_client_model(
    mount: &ClientMount,
    model: &NamespaceModel,
) -> Result<u128, ScenarioError> {
    let started = Instant::now();
    let deadline = started + CHAOS_CONVERGENCE_TIMEOUT;
    loop {
        let last_detail = match crate::mounted_tree::snapshot_client_tree(
            mount.client.clone(),
            &mount.mount_point,
        ) {
            Ok(snapshot) => {
                let mismatches = model.mismatches(&snapshot);
                if mismatches.is_empty() {
                    return Ok(started.elapsed().as_millis());
                }
                mismatches.join("; ")
            }
            Err(error) => error.to_string(),
        };
        if Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "cold observer {} did not match acknowledged model after SIGKILL: {last_detail}",
                mount.client
            ))
            .into());
        }
        thread::sleep(CHAOS_CONVERGENCE_POLL);
    }
}

/// Waits, bounded, until `client` reports metadata publication as blocked.
fn wait_for_metadata_wait(
    controller: &MultiClientController<SystemClientProcessExecutor>,
    client: &str,
) -> Result<serde_json::Value, ScenarioError> {
    let deadline = Instant::now() + STALL_WAIT_TIMEOUT;
    loop {
        let snapshot = controller.runtime_snapshot(client)?;
        if super::sync_safety::is_metadata_wait(&snapshot["sync_safety"]) {
            return Ok(snapshot);
        }
        if Instant::now() >= deadline {
            return Err(io::Error::other(format!(
                "{client} never reported a metadata wait during the stall; last sync_safety={}",
                snapshot["sync_safety"]
            ))
            .into());
        }
        thread::sleep(STALL_WAIT_POLL);
    }
}

pub(super) fn read_manifest(context: &ScenarioContext) -> Result<RunManifest, ScenarioError> {
    let path = context.sandbox.join("run.json");
    if !path.exists() {
        return Err(ScenarioError::MissingRunManifest { path });
    }
    Ok(serde_json::from_slice(&fs::read(&path)?)?)
}

pub(super) fn manifest_port(manifest: &RunManifest, service: &str) -> Result<u16, ScenarioError> {
    manifest
        .allocated_ports
        .iter()
        .find(|port| port.service == service)
        .map(|port| port.host_port)
        .ok_or(ScenarioError::MissingComposeInfrastructure)
}

/// Points a metadata DSN at the loopback Toxiproxy listener. The DSN carries
/// credentials, so errors never echo it.
fn redirect_dsn(dsn: &str, port: u16) -> Result<String, ScenarioError> {
    let invalid = || io::Error::other("metadata DSN cannot be redirected to the proxy");
    let mut url = url::Url::parse(dsn).map_err(|_| invalid())?;
    url.set_host(Some("127.0.0.1")).map_err(|_| invalid())?;
    url.set_port(Some(port)).map_err(|()| invalid())?;
    Ok(url.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mounted_tree::{MountedTreeSnapshot, TreeEntry, TreeEntryKind};

    fn snapshot(model: &NamespaceModel) -> MountedTreeSnapshot {
        let mut entries: Vec<TreeEntry> = model
            .dirs
            .iter()
            .map(|path| TreeEntry {
                path: path.clone(),
                entry_type: TreeEntryKind::Directory,
                size: None,
                modified_unix_ms: None,
                checksum_sha256: None,
                symlink_target: None,
            })
            .collect();
        entries.extend(model.files.iter().map(|(path, payload)| TreeEntry {
            path: path.clone(),
            entry_type: TreeEntryKind::File,
            size: Some(payload.len() as u64),
            modified_unix_ms: None,
            checksum_sha256: Some(bytes_sha256(payload)),
            symlink_target: None,
        }));
        MountedTreeSnapshot {
            schema_version: 1,
            client: "client-a".into(),
            mount_point: "/m".into(),
            entries,
        }
    }

    fn full_model() -> NamespaceModel {
        let mut model = NamespaceModel::default();
        model.add_dirs(SHARED);
        for phase in ["base", "kill-before", "kill-during", "stall", "kill-after"] {
            for client in WRITERS {
                for op in phase_ops(phase, client) {
                    model.record(&op);
                }
            }
        }
        model
    }

    #[test]
    fn phase_plans_only_touch_paths_that_exist_when_they_run() {
        let model = full_model();
        for client in WRITERS {
            let dir = client_dir(client);
            assert!(
                model
                    .files
                    .contains_key(&format!("{dir}/kill-before-renamed.txt"))
            );
            assert!(
                model
                    .files
                    .contains_key(&format!("{dir}/kill-during-moved.txt"))
            );
            assert!(
                model
                    .files
                    .contains_key(&format!("{dir}/stall-renamed.txt"))
            );
            assert!(
                model
                    .files
                    .contains_key(&format!("{dir}/kill-after-renamed.txt"))
            );
            for gone in [
                "base-0.txt",
                "base-1.txt",
                "base-2.txt",
                "base-3.txt",
                "kill-before-0.txt",
                "kill-during-0.txt",
                "kill-during-1.txt",
                "kill-during-2.txt",
            ] {
                assert!(
                    !model.files.contains_key(&format!("{dir}/{gone}")),
                    "{dir}/{gone} must be renamed or deleted"
                );
            }
            assert!(model.dirs.contains(&format!("{dir}/kill-during-dir")));
        }
        // Per writer: 9 files in its own directory plus 2 in the shared one.
        assert_eq!(model.files.len(), WRITERS.len() * 11);
    }

    #[test]
    fn model_matches_its_own_snapshot() {
        let model = full_model();
        assert!(model.mismatches(&snapshot(&model)).is_empty());
    }

    #[test]
    fn model_reports_missing_extra_and_changed_files() {
        let model = full_model();
        let mut tampered = snapshot(&model);
        let removed = tampered
            .entries
            .iter()
            .position(|entry| entry.path.ends_with("client-a/stall-0.txt"))
            .unwrap();
        tampered.entries.remove(removed);
        tampered.entries.push(TreeEntry {
            path: "chaos/client-b/base-0.txt".into(),
            entry_type: TreeEntryKind::File,
            size: Some(1),
            modified_unix_ms: None,
            checksum_sha256: Some("00".into()),
            symlink_target: None,
        });
        let changed = tampered
            .entries
            .iter_mut()
            .find(|entry| entry.path.ends_with("client-c/stall-1.txt"))
            .unwrap();
        changed.checksum_sha256 = Some("ff".into());
        let problems = model.mismatches(&tampered);
        assert!(
            problems
                .iter()
                .any(|p| p == "missing file chaos/client-a/stall-0.txt")
        );
        assert!(
            problems
                .iter()
                .any(|p| p == "unexpected file chaos/client-b/base-0.txt")
        );
        assert!(
            problems
                .iter()
                .any(|p| p.starts_with("content of chaos/client-c/stall-1.txt"))
        );
    }

    #[test]
    fn redirect_keeps_credentials_and_swaps_the_endpoint() {
        assert_eq!(
            redirect_dsn("redis://studiofs:studiofs@127.0.0.1:26379/0", 28475).unwrap(),
            "redis://studiofs:studiofs@127.0.0.1:28475/0"
        );
        assert_eq!(
            redirect_dsn("postgres://studiofs:studiofs@127.0.0.1:25432", 28475).unwrap(),
            "postgres://studiofs:studiofs@127.0.0.1:28475"
        );
        let error = redirect_dsn("not a url with secret-pass", 1).unwrap_err();
        assert!(!error.to_string().contains("secret-pass"));
    }
}
