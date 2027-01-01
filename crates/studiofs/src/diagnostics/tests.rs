use super::*;
use tempfile::TempDir;

// Max TTL: multi-step workflow tests fsync heavily and can exceed a short lease under suite load.
const DIAGNOSTICS_TEST_LEASE_TTL_MS: u64 = MAX_LEASE_TTL_MS;

#[test]
fn live_health_omits_inode_details_while_explicit_runtime_retains_them() {
    use studiofs_meta::schema::ROOT_INO;
    use studiofs_vfs::contract_harness::ContractVfsFixture;

    let fixture = ContractVfsFixture::new("cache-stats-health").expect("local VFS fixture");
    let file = fixture
        .vfs()
        .create(ROOT_INO, b"unpublished.txt", 0, 0, 0o644)
        .expect("create local-only lifecycle");
    let source = LiveMountDiagnosticsSource::new(
        fixture.core().format_info(),
        "/cache-stats",
        fixture.cache_dir(),
        std::process::id(),
        false,
        LiveMountRuntimeFingerprint {
            bridge: "test".to_string(),
            cache_size: None,
            endpoint_override: None,
            snapshot_id: None,
            vfs_config: serde_json::Value::Null,
        },
        fixture.vfs(),
    );

    use std::sync::atomic::{AtomicUsize, Ordering};
    use studiofs_meta::{MetaEngineCore, schema::InodeAttr};
    let bridge_scans = Arc::new(AtomicUsize::new(0));
    let calls = bridge_scans.clone();
    let vfs = fixture.vfs();
    vfs.set_fuse_async_write_snapshot_source(move || {
        calls.fetch_add(1, Ordering::Relaxed);
        None
    });
    let queue_scans = || {
        vfs.cached_store()
            .cache_pipeline_metrics()
            .upload_queue
            .snapshot_pending_calls
    };
    let snapshots_before = queue_scans();
    for range in [0..1, 1..128] {
        let size = range.end;
        for i in range {
            let ino = if i == 0 {
                file.ino
            } else {
                vfs.create(ROOT_INO, format!("file-{i}").as_bytes(), 0, 0, 0o644)
                    .unwrap()
                    .ino
            };
            fixture
                .meta()
                .create_scratch_entry(
                    ROOT_INO,
                    format!("scratch-{i}").as_bytes(),
                    &InodeAttr::new_file(100000 + i, ROOT_INO, 0, 0, 0o644),
                )
                .unwrap();
            vfs.cached_store().submit_upload(ino, 0, 10000 + i, 1);
        }
        let before = vfs.diagnostics_scan_counts();
        for _ in 0..3 {
            let health = source.health_snapshot();
            assert_eq!(health.upload.pending_uploads, size as usize);
            let wire = serde_json::to_value(&health).unwrap();
            assert_eq!(wire["upload"]["pending_upload_bytes_complete"], false);
            assert_eq!(wire["write_path"]["upload"], wire["upload"]);
            assert_eq!(
                wire["write_path"]["foreground_reads"],
                wire["foreground_reads"]
            );
            serde_json::from_value::<VfsWritePathObservabilitySnapshot>(wire["write_path"].clone())
                .unwrap();
            assert_eq!(wire["write_path"]["fuse_async_write_available"], false);
            assert_eq!(
                health.upload.pending_upload_snapshot_calls,
                snapshots_before
            );
        }
        for _ in 0..20 {
            vfs.record_runtime_event(
                "upload",
                "queued",
                &"large".repeat(500),
                serde_json::json!({"payload":"x".repeat(4096)}),
            );
        }
        let reply = execute_request(
            DiagnosticsRequest::RuntimeSummary {
                auth_token: "fixture".into(),
                limit: usize::MAX,
            },
            "fixture",
            &source,
            &ControllerLeaseManager::default(),
            None,
            None,
        );
        let DiagnosticsResponse::RuntimeSummary { events, snapshot } = reply else {
            panic!("expected summary")
        };
        assert_eq!(events.len(), collector::EVENT_LIMIT);
        assert_eq!(snapshot.health.upload.pending_uploads, size as usize);
        assert_eq!(queue_scans(), snapshots_before);
        assert_eq!(vfs.diagnostics_scan_counts(), before);
        assert_eq!(bridge_scans.load(Ordering::Relaxed), 0);
    }
    for _ in 0..3 {
        source.health_snapshot();
    }
    assert_eq!(
        queue_scans(),
        snapshots_before,
        "Health must not enter the full ZeroIO lifecycle scan, even if its result is discarded"
    );
    let health = serde_json::to_value(source.health_snapshot()).expect("serialize health");
    assert!(
        health.get("zeroio").is_none(),
        "polling Health must not compute or return lifecycle diagnostics"
    );
    let runtime = source.runtime_snapshot();
    assert_eq!(runtime.scratch_status.as_ref().unwrap().entry_count, 128);
    assert_eq!(vfs.diagnostics_scan_counts().0, 1);
    assert_eq!(vfs.diagnostics_scan_counts().1, 128);
    assert_eq!(runtime.upload.pending_upload_bytes_complete, Some(false));
    assert_eq!(
        runtime.upload.pending_upload_bytes,
        runtime.write_path.upload.pending_upload_bytes
    );
    let scratch = runtime.scratch_status.as_ref().unwrap();
    let promotion = runtime.scratch_auto_promote.as_ref().unwrap();
    assert_eq!(
        scratch.over_limit_directories,
        promotion.over_limit_directories
    );
    assert_eq!(runtime.write_path.publisher_pid, std::process::id());
    assert_eq!(runtime.zeroio.drilldown.len(), 32);
    assert_eq!(runtime.zeroio.drilldown_truncated, 96);
    assert!(runtime.zeroio.drilldown.windows(2).all(|pair| {
        pair[0].oldest_pending_upload_age_ms > pair[1].oldest_pending_upload_age_ms
            || (pair[0].oldest_pending_upload_age_ms == pair[1].oldest_pending_upload_age_ms
                && pair[0].ino < pair[1].ino)
    }));
    assert_eq!(bridge_scans.load(Ordering::Relaxed), 1);
    assert_eq!(
        queue_scans(),
        snapshots_before + 1,
        "only an explicit RuntimeSnapshot should collect the full ZeroIO view"
    );
    assert!(
        runtime
            .zeroio
            .drilldown
            .iter()
            .any(|entry| entry.ino == file.ino)
    );
    assert_eq!(runtime.zeroio.unpublished_files, 128);
    vfs.cached_store()
        .submit_upload_with_payload(file.ino, 1, None, 20000, 1, 17);
    let fresh = source.health_snapshot();
    assert_eq!(fresh.upload.pending_uploads, 129);
    assert_eq!(fresh.upload.pending_upload_bytes, 17);
    assert_eq!(fresh.upload.pending_upload_bytes_complete, Some(false));
    assert_eq!(fresh.write_path.upload.pending_upload_bytes, 17);
    assert_eq!(queue_scans(), snapshots_before + 1);
    assert_eq!(vfs.diagnostics_scan_counts(), (1, 128));
}

#[test]
fn legacy_health_cannot_certify_sync_completion() {
    let mut legacy = serde_json::to_value(DiagnosticsHealthSnapshot::default()).unwrap();
    let fields = legacy.as_object_mut().unwrap();
    fields.remove("synchronization");
    fields.remove("sync_safety");
    fields.insert("zeroio".to_string(), serde_json::json!({}));

    let health: DiagnosticsHealthSnapshot = serde_json::from_value(legacy).unwrap();
    assert_eq!(
        health.sync_safety.state,
        studiofs_vfs::VfsSyncSafetyState::Unknown
    );
}

#[derive(Clone)]
pub(super) struct StaticDiagnosticsSource {
    pub(super) session: DiagnosticsSessionInfo,
    health: DiagnosticsHealthSnapshot,
    recent_events: Vec<DiagnosticsRecentEvent>,
    fingerprint: EnvironmentFingerprint,
    reset_calls: std::sync::Arc<std::sync::atomic::AtomicUsize>,
    payload_limits: std::sync::Arc<std::sync::Mutex<(u64, u64)>>,
}

impl DiagnosticsDataSource for StaticDiagnosticsSource {
    fn session_info(&self) -> DiagnosticsSessionInfo {
        self.session.clone()
    }

    fn health_snapshot(&self) -> DiagnosticsHealthSnapshot {
        self.health.clone()
    }

    fn runtime_snapshot(&self) -> DiagnosticsRuntimeSnapshot {
        DiagnosticsRuntimeSnapshot::from_health(self.health.clone())
    }

    fn set_payload_limits(
        &self,
        upload_mbps: Option<u64>,
        download_mbps: Option<u64>,
    ) -> Result<(u64, u64)> {
        let mut limits = self.payload_limits.lock().expect("payload limit mutex");
        if let Some(upload_mbps) = upload_mbps {
            limits.0 = upload_mbps;
        }
        if let Some(download_mbps) = download_mbps {
            limits.1 = download_mbps;
        }
        Ok(*limits)
    }

    fn recent_events(&self, limit: usize) -> Vec<DiagnosticsRecentEvent> {
        let keep = limit.min(self.recent_events.len());
        self.recent_events[self.recent_events.len().saturating_sub(keep)..].to_vec()
    }

    fn environment_fingerprint(
        &self,
        case_workload_identity: Option<&str>,
        run_workload_identity: Option<&str>,
    ) -> EnvironmentFingerprint {
        let mut fingerprint = self.fingerprint.clone();
        fingerprint.workload_identity.case_workload = case_workload_identity.map(str::to_string);
        fingerprint.workload_identity.run_workload = run_workload_identity.map(str::to_string);
        fingerprint
    }

    fn reset_observability_counters(&self) -> std::result::Result<(), DiagnosticsActionError> {
        self.reset_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        Ok(())
    }
}

struct SuccessfulProfilingBackend;

impl RuntimeProfilingBackend for SuccessfulProfilingBackend {
    fn supported_capture_modes(&self) -> Vec<ProfilingCaptureMode> {
        vec![
            ProfilingCaptureMode::WallBlocking,
            ProfilingCaptureMode::Cpu,
        ]
    }

    fn start_window(&self, request: &StartProfilingWindowRequest) -> ProfilingBackendStartResult {
        let sample_rate_hz = request
            .budget
            .sample_rate_hz
            .or(Some(DEFAULT_PROFILE_SAMPLE_RATE_HZ));
        ProfilingBackendStartResult::Active(ActiveRuntimeProfilingWindow {
            sample_rate_hz,
            stopper: Box::new(SuccessfulProfilingStopper),
        })
    }
}

struct SuccessfulProfilingStopper;

impl RuntimeProfilingStopper for SuccessfulProfilingStopper {
    fn stop(self: Box<Self>) -> Result<ProfilingBackendStopResult> {
        Ok(ProfilingBackendStopResult {
            actual_duration_ms: Some(250),
            status: ProfilingWindowStatus::Completed,
            artifact: Some(ProfileArtifactRecord {
                kind: "pprof".to_string(),
                path: "profiles/window.pb.gz".to_string(),
                bytes: 2_048,
            }),
            error: None,
        })
    }
}

struct UnsupportedProfilingBackend(String);

impl RuntimeProfilingBackend for UnsupportedProfilingBackend {
    fn supported_capture_modes(&self) -> Vec<ProfilingCaptureMode> {
        vec![
            ProfilingCaptureMode::WallBlocking,
            ProfilingCaptureMode::Cpu,
        ]
    }

    fn start_window(&self, _request: &StartProfilingWindowRequest) -> ProfilingBackendStartResult {
        ProfilingBackendStartResult::Unsupported {
            error: self.0.clone(),
        }
    }
}

struct AdjustingProfilingBackend;

impl RuntimeProfilingBackend for AdjustingProfilingBackend {
    fn supported_capture_modes(&self) -> Vec<ProfilingCaptureMode> {
        vec![ProfilingCaptureMode::Cpu]
    }

    fn start_window(&self, _request: &StartProfilingWindowRequest) -> ProfilingBackendStartResult {
        ProfilingBackendStartResult::Active(ActiveRuntimeProfilingWindow {
            sample_rate_hz: Some(77),
            stopper: Box::new(SuccessfulProfilingStopper),
        })
    }
}

struct BlockingProfilingBackend {
    entered_tx: std::sync::mpsc::Sender<()>,
    release_rx: std::sync::Mutex<Option<std::sync::mpsc::Receiver<()>>>,
}

impl RuntimeProfilingBackend for BlockingProfilingBackend {
    fn supported_capture_modes(&self) -> Vec<ProfilingCaptureMode> {
        vec![ProfilingCaptureMode::Cpu]
    }

    fn start_window(&self, _request: &StartProfilingWindowRequest) -> ProfilingBackendStartResult {
        self.entered_tx
            .send(())
            .expect("notify backend start entered");
        self.release_rx
            .lock()
            .expect("lock release receiver")
            .take()
            .expect("single release receiver")
            .recv()
            .expect("release backend start");
        ProfilingBackendStartResult::Active(ActiveRuntimeProfilingWindow {
            sample_rate_hz: Some(100),
            stopper: Box::new(SuccessfulProfilingStopper),
        })
    }
}

/// Serve `health` over real local transport as this process's locked "demo" mount.
pub(crate) fn serve_live_mount(
    runtime: &Handle,
    root: &Path,
    health: DiagnosticsHealthSnapshot,
    status: utils::MountRecordStatus,
    lifecycle: Option<&str>,
) -> (fs::File, LocalDiagnosticsHost) {
    let mounts = root.join("mounts");
    let mut source = static_source();
    source.session.pid = std::process::id();
    // Windows pipe names include the mount point and PID, but not the client root.
    source.session.mount_point = root.file_name().unwrap().to_string_lossy().into_owned();
    source.health = health;
    let mount_point = source.session.mount_point.clone();
    let path = |extension| utils::mount_record_path_in_mounts_dir(&mounts, &mount_point, extension);
    let (host, discovery) = LocalDiagnosticsHost::start_for_test(
        runtime,
        &mounts,
        &utils::sanitize_mount_point(&mount_point),
        Arc::new(source),
    )
    .expect("start diagnostics host");
    // The host binds its socket in a task, and the reader does not retry.
    #[cfg(unix)]
    {
        let LocalDiagnosticsEndpoint::UnixSocket { path } = &discovery.endpoint;
        let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
        while std::os::unix::net::UnixStream::connect(path).is_err() {
            assert!(std::time::Instant::now() < deadline, "bind {path}");
            std::thread::sleep(std::time::Duration::from_millis(1));
        }
    }
    let record = utils::MountRecordInfo {
        pid: discovery.pid,
        volume: discovery.volume.clone(),
        mount_point: mount_point.clone(),
        cache_path: Some(discovery.cache_path.clone()),
        status,
        sync_lifecycle: lifecycle.map(str::to_owned),
        diagnostics: Some(discovery),
        ..Default::default()
    };
    let lock = fs::File::create(path("lock")).expect("create mount lock");
    lock.lock().expect("hold mount lock");
    fs::write(
        path("json"),
        serde_json::to_vec(&record).expect("encode mount record"),
    )
    .expect("write mount record");
    (lock, host)
}

pub(super) fn static_source() -> StaticDiagnosticsSource {
    StaticDiagnosticsSource {
        session: DiagnosticsSessionInfo {
            protocol_version: DIAGNOSTICS_PROTOCOL_VERSION,
            session_id: "session-123".to_string(),
            volume: "demo".to_string(),
            volume_uuid: "uuid".to_string(),
            bridge: "WinFSP".to_string(),
            mount_point: "Q:".to_string(),
            pid: 42,
            cache_path: "C:/cache".to_string(),
            read_only: false,
            started_unix_ms: 123,
            controller: None,
        },
        health: DiagnosticsHealthSnapshot::default(),
        recent_events: Vec::new(),
        fingerprint: EnvironmentFingerprint {
            platform: PlatformFingerprint {
                os: "windows".to_string(),
                family: "windows".to_string(),
                arch: "x86_64".to_string(),
            },
            bridge: "WinFSP".to_string(),
            build: BuildIdentity {
                package_name: "studiofs".to_string(),
                package_version: "0.1.1".to_string(),
                executable_path: Some("C:/studiofs.exe".to_string()),
                debug_build: true,
            },
            runtime_configuration: RuntimeConfigurationFingerprint {
                volume: "demo".to_string(),
                volume_uuid: "uuid".to_string(),
                mount_point: "Q:".to_string(),
                cache_path: "C:/cache".to_string(),
                read_only: false,
                cache_size: Some("64GB".to_string()),
                endpoint_override: Some("http://127.0.0.1:9000".to_string()),
                snapshot_id: None,
                vfs_config: serde_json::json!({"principal":"*"}),
            },
            workload_identity: WorkloadIdentityFingerprint {
                case_workload: None,
                run_workload: None,
            },
            machine: MachineFingerprint {
                host_name: Some("workstation".to_string()),
                system_name: Some("Windows".to_string()),
                kernel_version: Some("10.0".to_string()),
                os_version: Some("11".to_string()),
                total_memory_bytes: 64 * 1024 * 1024 * 1024,
                cpu_count: 24,
            },
            diagnostics: DiagnosticsSettingsFingerprint {
                protocol_version: DIAGNOSTICS_PROTOCOL_VERSION,
                default_lease_ttl_ms: DEFAULT_LEASE_TTL_MS,
                max_lease_ttl_ms: MAX_LEASE_TTL_MS,
                max_connections: MAX_DIAGNOSTICS_CONNECTIONS,
            },
        },
        reset_calls: std::sync::Arc::new(std::sync::atomic::AtomicUsize::new(0)),
        payload_limits: std::sync::Arc::new(std::sync::Mutex::new((5, 200))),
    }
}

fn set_test_workflow_attach_snapshot_output(value: Option<&str>) {
    *TEST_WORKFLOW_ATTACH_SNAPSHOT_OUTPUT
        .get_or_init(|| Mutex::new(None))
        .lock() = value.map(str::to_string);
}

struct ResetWorkflowAttachSnapshotOutput;

impl Drop for ResetWorkflowAttachSnapshotOutput {
    fn drop(&mut self) {
        set_test_workflow_attach_snapshot_output(None);
    }
}

fn sample_scoped_recent_event(
    sequence: u64,
    generated_unix_ms: u64,
    subsystem: &str,
    kind: &str,
    fields: serde_json::Value,
) -> DiagnosticsRecentEvent {
    DiagnosticsRecentEvent {
        sequence,
        generated_unix_ms,
        subsystem: subsystem.to_string(),
        kind: kind.to_string(),
        title: format!("{subsystem}:{kind}"),
        fields,
    }
}

fn test_case_and_run(store: &InvestigationStore) -> (InvestigationCase, InvestigationRun) {
    let case = store
        .create_case(NewInvestigationCase {
            title: "Benchmark slowdown".to_string(),
            problem_statement: Some("Copy stalls after warmup".to_string()),
            workload_identity: Some("benchmark".to_string()),
            target_environment: Some("artist workstation".to_string()),
        })
        .expect("create case");
    let run = store
        .create_run(NewInvestigationRun {
            case_id: case.id.clone(),
            session_id: "session-123".to_string(),
            fingerprint: static_source().fingerprint,
        })
        .expect("create run");
    (case, run)
}

fn test_session_service<'a>(
    source: &'a dyn DiagnosticsDataSource,
    lease_manager: &'a ControllerLeaseManager,
    store: Option<&'a InvestigationStore>,
    profiling: Option<&'a DiagnosticsProfilingCoordinator>,
) -> DiagnosticsSessionService<'a> {
    DiagnosticsSessionService::new(DiagnosticsSessionDeps {
        source,
        leases: lease_manager,
        store,
        profiling,
    })
}

fn write_wall_blocking_artifact_fixture(
    dir: &TempDir,
    file_name: &str,
    start_snapshot: DiagnosticsRuntimeSnapshot,
    end_snapshot: DiagnosticsRuntimeSnapshot,
    start_events: Vec<DiagnosticsRecentEvent>,
    end_events: Vec<DiagnosticsRecentEvent>,
) -> ProfileArtifactRecord {
    let path = dir.path().join(file_name);
    let payload = serde_json::json!({
        "schema_version": 1,
        "capture_mode": "wall_blocking",
        "started_unix_ms": 2_000,
        "finished_unix_ms": 4_000,
        "requested_duration_ms": 2_000,
        "actual_duration_ms": 1_750,
        "sampling_hint_hz": 50,
        "start_snapshot": start_snapshot,
        "end_snapshot": end_snapshot,
        "start_events": start_events,
        "end_events": end_events,
    });
    fs::write(
        &path,
        serde_json::to_vec_pretty(&payload).expect("serialize artifact"),
    )
    .expect("write artifact");
    ProfileArtifactRecord {
        kind: "wall_blocking_summary".to_string(),
        path: path.to_string_lossy().into_owned(),
        bytes: fs::metadata(&path).expect("artifact metadata").len(),
    }
}

fn mounts_dir_temp() -> TempDir {
    studiofs_test_support::workspace_target_tempdir("test-")
}

#[test]
fn discovery_debug_hides_token() {
    let mut discovery = sample_discovery(1);
    discovery.auth_token = "marker-token".into();
    assert!(!format!("{discovery:?}{discovery:#?}").contains("marker"));
}

#[test]
fn record_debug_hides_nested_secrets() {
    let mut discovery = sample_discovery(1);
    discovery.auth_token = "marker-token".into();
    let mut record = MountRecord {
        info: utils::MountRecordInfo {
            diagnostics: Some(discovery),
            ..Default::default()
        },
        ..Default::default()
    };
    record.extra.insert(
        "unknown".into(),
        serde_json::json!({"nested": "marker-secret"}),
    );
    assert!(!format!("{record:?}{record:#?}").contains("marker"));
}

pub(crate) fn sample_discovery(protocol_version: u32) -> LocalDiagnosticsDiscovery {
    LocalDiagnosticsDiscovery {
        protocol_version,
        session_id: "session-123".to_string(),
        volume: "demo".to_string(),
        volume_uuid: "uuid".to_string(),
        bridge: "WinFSP".to_string(),
        mount_point: "Q:".to_string(),
        pid: 42,
        cache_path: "C:/cache".to_string(),
        read_only: false,
        started_unix_ms: 123,
        endpoint: {
            #[cfg(unix)]
            {
                LocalDiagnosticsEndpoint::UnixSocket {
                    path: "/tmp/studiofs-test.sock".to_string(),
                }
            }
            #[cfg(windows)]
            {
                LocalDiagnosticsEndpoint::WindowsNamedPipe {
                    name: r"\\.\pipe\studiofs-test".to_string(),
                }
            }
        },
        auth_token: "secret".to_string(),
    }
}

fn sample_recent_event(title: &str, sequence: u64) -> DiagnosticsRecentEvent {
    DiagnosticsRecentEvent {
        sequence,
        generated_unix_ms: 1_000 + sequence,
        subsystem: "upload_pipeline".to_string(),
        kind: "sample".to_string(),
        title: title.to_string(),
        fields: serde_json::json!({ "pending_uploads": sequence }),
    }
}

fn write_mount_record(
    dir: &Path,
    mount_point: &str,
    discovery: Option<LocalDiagnosticsDiscovery>,
    pid: u32,
) {
    let path = dir.join(format!("{}.json", utils::sanitize_mount_point(mount_point)));
    let record = MountRecord {
        info: utils::MountRecordInfo {
            record_version: 2,
            pid,
            mount_point: mount_point.to_string(),
            volume: "demo".to_string(),
            cache_path: Some("cache".to_string()),
            instance_id: Some(format!("instance-{pid}")),
            diagnostics: discovery,
            ..Default::default()
        },
        ..Default::default()
    };
    fs::write(
        path,
        serde_json::to_vec_pretty(&record).expect("serialize record"),
    )
    .expect("write record");
}

#[test]
fn discover_sessions_filters_to_live_diagnostics_records() {
    let dir = mounts_dir_temp();
    let discovery = LocalDiagnosticsDiscovery {
        protocol_version: DIAGNOSTICS_PROTOCOL_VERSION,
        session_id: "s1".to_string(),
        volume: "demo".to_string(),
        volume_uuid: "uuid".to_string(),
        bridge: "WinFSP".to_string(),
        mount_point: "X:".to_string(),
        pid: 123,
        cache_path: "cache".to_string(),
        read_only: false,
        started_unix_ms: 1,
        endpoint: endpoint_for(dir.path(), "x", 123),
        auth_token: "secret".to_string(),
    };
    write_mount_record(dir.path(), "X:", Some(discovery.clone()), 123);
    write_mount_record(dir.path(), "Y:", None, 456);

    let sessions =
        discover_sessions_in(dir.path(), |mount_point| Ok(mount_point == "X:")).expect("discover");

    assert_eq!(sessions, vec![discovery]);
}

#[test]
fn discover_sessions_accepts_newer_mount_status_without_rewriting_it() {
    let dir = mounts_dir_temp();
    let discovery = sample_discovery(DIAGNOSTICS_PROTOCOL_VERSION);
    let path = dir.path().join("future.json");
    let bytes = serde_json::to_vec(&serde_json::json!({
        "pid": discovery.pid,
        "mount_point": discovery.mount_point,
        "volume": discovery.volume,
        "status": "future_status",
        "diagnostics": discovery,
    }))
    .unwrap();
    fs::write(&path, &bytes).unwrap();
    let sessions = discover_sessions_in(dir.path(), |_| Ok(true)).unwrap();
    assert_eq!(sessions, vec![discovery]);
    assert_eq!(fs::read(path).unwrap(), bytes);
    assert!(serde_json::from_slice::<MountRecord>(&bytes).is_err());
}

#[test]
fn discover_sessions_skips_malformed_records() {
    let dir = mounts_dir_temp();
    fs::write(dir.path().join("broken.json"), b"{not-json").expect("write malformed record");
    write_mount_record(dir.path(), "X:", None, 123);

    let sessions = discover_sessions_in(dir.path(), |_| Ok(true)).expect("discover");

    assert!(sessions.is_empty());
}

#[cfg(unix)]
#[test]
fn endpoint_for_shortens_long_unix_socket_paths() {
    let dir = mounts_dir_temp();
    let base_name = "a".repeat(256);
    let LocalDiagnosticsEndpoint::UnixSocket { path } = endpoint_for(dir.path(), &base_name, 42);

    assert!(
        path.len()
            < dir
                .path()
                .join(format!("{base_name}.42.sock"))
                .to_string_lossy()
                .len()
    );
    // The hashed name stays in the mounts directory only when that directory is
    // short enough; long CI workspace paths fall back to the shared temp root.
    let hashed_name_bytes = "sfsdiag-42-0000000000000000.sock".len();
    if dir.path().as_os_str().as_bytes().len() + 1 + hashed_name_bytes <= MAX_UNIX_SOCKET_PATH_BYTES
    {
        assert_eq!(Path::new(&path).parent(), Some(dir.path()));
    }
    assert!(Path::new(&path).as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_BYTES);
}

#[cfg(unix)]
#[test]
fn endpoint_for_shortens_socket_path_when_mounts_directory_is_long() {
    let root = mounts_dir_temp();
    let mounts_dir = root.path().join("a".repeat(MAX_UNIX_SOCKET_PATH_BYTES));
    fs::create_dir_all(&mounts_dir).expect("create long mounts directory");

    let LocalDiagnosticsEndpoint::UnixSocket { path } = endpoint_for(&mounts_dir, "volume", 42);

    assert!(Path::new(&path).as_os_str().as_bytes().len() <= MAX_UNIX_SOCKET_PATH_BYTES);
}

#[test]
fn mutating_requests_require_current_controller_lease() {
    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let service = test_session_service(&source, &lease_manager, Some(&store), None);

    let response = service.create_case(
        "lease-1",
        "Benchmark slowdown".to_string(),
        None,
        Some("benchmark".to_string()),
        None,
    );

    assert!(matches!(
        response,
        Err(DiagnosticsServiceError::LeaseInvalid(_))
    ));
}

#[test]
fn mutating_safe_action_requests_require_current_controller_lease() {
    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let service = test_session_service(&source, &lease_manager, Some(&store), None);

    let response = service.invoke_safe_action(
        "lease-1",
        "run-1",
        SafeDebugActionRequest::ResetObservabilityCounters {
            actor: Some("studiofs-dev-mcp".to_string()),
            reason: Some("baseline".to_string()),
        },
    );

    assert!(matches!(
        response,
        Err(DiagnosticsServiceError::LeaseInvalid(_))
    ));
}

#[test]
fn runtime_snapshot_request_returns_structured_sections() {
    let mut source = static_source();
    source.health.synchronization.state.pending_metadata_ops = 7;
    source.health.synchronization.state.inflight_metadata_ops = 3;
    source
        .health
        .synchronization
        .state
        .file_sessions
        .open_handles = 11;
    source
        .health
        .synchronization
        .state
        .foreground_reads
        .speedometer_samples = 13;
    let lease_manager = ControllerLeaseManager::default();
    let service = test_session_service(&source, &lease_manager, None, None);
    let snapshot = service.runtime_snapshot().expect("runtime snapshot");

    assert_eq!(snapshot.schema_version, 2);
    assert_eq!(
        snapshot.upload.pending_uploads,
        source.health.upload.pending_uploads
    );
    assert_eq!(
        serde_json::to_value(&snapshot.synchronization).expect("runtime synchronization"),
        serde_json::to_value(&source.health.synchronization).expect("health synchronization")
    );
}

#[test]
fn legacy_runtime_snapshot_cannot_certify_sync_completion() {
    let mut encoded = serde_json::to_value(DiagnosticsRuntimeSnapshot::default())
        .expect("serialize runtime snapshot");
    encoded
        .as_object_mut()
        .expect("snapshot object")
        .remove("sync_safety");
    let decoded: DiagnosticsRuntimeSnapshot =
        serde_json::from_value(encoded).expect("legacy runtime snapshot remains readable");
    assert_eq!(
        decoded.sync_safety.state,
        studiofs_vfs::VfsSyncSafetyState::Unknown
    );
}

#[test]
fn diagnostics_runtime_snapshot_cache_scrub_is_additive_in_v5() {
    #[derive(Deserialize, Serialize)]
    struct V5RuntimeSnapshot {
        logical_quota: Option<studiofs_vfs::LogicalQuotaStatus>,
        schema_version: u32,
        generated_unix_ms: u64,
        process: DiagnosticsProcessSnapshot,
        ingress: VfsIngressStats,
        write_path: VfsWritePathObservabilitySnapshot,
        upload: VfsUploadStats,
        zeroio: VfsZeroIoRuntimeSnapshot,
        cache: DiagnosticsCacheSnapshot,
        synchronization: DiagnosticsSynchronizationSnapshot,
        sync_safety: studiofs_vfs::VfsSyncSafetySnapshot,
        coherence: CoherenceHealthSnapshot,
    }

    let mut snapshot = DiagnosticsRuntimeSnapshot {
        schema_version: DIAGNOSTICS_RUNTIME_SNAPSHOT_SCHEMA_VERSION,
        generated_unix_ms: 42,
        // A v5 producer always emits a numeric generation, including zero.
        sync_safety: studiofs_vfs::VfsSyncSafetySnapshot::default().into(),
        ..DiagnosticsRuntimeSnapshot::default()
    };
    let old = serde_json::to_value(&snapshot).unwrap();
    assert!(old.get("cache_scrub").is_none());
    assert!(
        serde_json::from_value::<DiagnosticsRuntimeSnapshot>(old.clone())
            .unwrap()
            .cache_scrub
            .is_none()
    );

    snapshot.cache_scrub = Some(studiofs_vfs::VfsCacheScrubSnapshot {
        cache_scrub_checked: 3,
        cache_scrub_corrupt: studiofs_vfs::VfsCacheScrubCorruption {
            checksum: 1,
            missing: 1,
            size: 1,
            io: 0,
        },
        cache_scrub_refetched: 3,
        cache_scrub_pass_completed_at: Some(40),
        ..Default::default()
    });
    let new = serde_json::to_value(&snapshot).unwrap();
    let v5: V5RuntimeSnapshot = serde_json::from_value(new.clone()).unwrap();
    assert_eq!(serde_json::to_value(v5).unwrap(), old);
    assert_eq!(DIAGNOSTICS_DISCOVERY_VERSION, 5);
    assert_eq!(
        serde_json::from_value::<DiagnosticsRuntimeSnapshot>(new)
            .unwrap()
            .cache_scrub,
        snapshot.cache_scrub
    );
}

#[test]
fn diagnostics_runtime_snapshot_scratch_auto_promote_is_additive_in_v5() {
    let mut snapshot = DiagnosticsRuntimeSnapshot {
        schema_version: DIAGNOSTICS_RUNTIME_SNAPSHOT_SCHEMA_VERSION,
        generated_unix_ms: 42,
        ..DiagnosticsRuntimeSnapshot::default()
    };
    let encoded_none = serde_json::to_value(&snapshot).unwrap();
    assert!(encoded_none.get("scratch_auto_promote").is_none());

    snapshot.scratch_auto_promote = Some(studiofs_vfs::VfsScratchAutoPromoteSnapshot {
        entry_limit: 100_000,
        passes_completed: 2,
        last_rule_generation: 2,
        promoted_entries: 5,
        conflict_renames: 1,
        failed_entries: 0,
        rate_limit_per_sec: 64,
        over_limit_directories: vec![studiofs_vfs::ScratchPromoteOverLimitEntry {
            dir_ino: 42,
            relative_path: "big-cache".to_string(),
            path_is_lossy: false,
            entry_count: 100_001,
            entry_limit: 100_000,
        }],
    });
    let encoded_some = serde_json::to_value(&snapshot).unwrap();
    let decoded: DiagnosticsRuntimeSnapshot = serde_json::from_value(encoded_some).unwrap();
    assert_eq!(decoded.scratch_auto_promote, snapshot.scratch_auto_promote);
}

#[test]
fn diagnostics_runtime_snapshot_round_trips_coherence_health() {
    let snapshot = DiagnosticsRuntimeSnapshot {
        coherence: CoherenceHealthSnapshot {
            state: studiofs_vfs::CoherenceHealthState::Degraded,
            reason: studiofs_vfs::CoherenceHealthReason::ExcessiveLag,
            policy: studiofs_vfs::CoherenceCachePolicy::Conservative,
            applied_boundary: Some(4),
            covered_boundary: Some(3),
            apply_lag: Some(7),
            pending_delivery_age_ms: Some(12),
            delivery_failure_count: 2,
            last_progress_unix_ms: Some(10_000),
            budget: studiofs_vfs::CoherenceHealthBudget {
                max_apply_lag: 6,
                max_delivery_age_ms: 100,
            },
        },
        ..DiagnosticsRuntimeSnapshot::default()
    };

    let encoded = serde_json::to_vec(&snapshot).expect("serialize diagnostics snapshot");
    let decoded: DiagnosticsRuntimeSnapshot =
        serde_json::from_slice(&encoded).expect("deserialize diagnostics snapshot");
    assert_eq!(decoded.coherence, snapshot.coherence);
}

#[test]
fn snapshot_sections_for_scope_includes_zeroio_section() {
    let snapshot = DiagnosticsRuntimeSnapshot {
        zeroio: VfsZeroIoRuntimeSnapshot {
            unpublished_files: 3,
            ..VfsZeroIoRuntimeSnapshot::default()
        },
        ..DiagnosticsRuntimeSnapshot::default()
    };
    let scope = DiagnosticsEvidenceScope {
        subsystem: Some("zeroio".to_string()),
        ..DiagnosticsEvidenceScope::default()
    };

    let sections = snapshot_sections_for_scope(&snapshot, &scope, None);

    assert_eq!(sections.len(), 1);
    assert_eq!(
        sections
            .get("zeroio")
            .and_then(|value| value.get("unpublished_files"))
            .and_then(|value| value.as_u64()),
        Some(3)
    );
}

#[test]
fn evidence_view_filters_by_scope_object_identity_and_marker_span() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let (_case, run) = test_case_and_run(&store);
    let start = store
        .append_timeline_entry(
            &run.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Cli,
                kind: TimelineEntryKind::Marker,
                title: "warmup start".to_string(),
                body: None,
                actor: Some("developer".to_string()),
                reason: Some("begin".to_string()),
            },
        )
        .expect("append start marker");
    let end = store
        .append_timeline_entry(
            &run.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Cli,
                kind: TimelineEntryKind::Marker,
                title: "warmup end".to_string(),
                body: None,
                actor: Some("developer".to_string()),
                reason: Some("end".to_string()),
            },
        )
        .expect("append end marker");
    // Markers can share a millisecond, so in-span events sit on the inclusive span bounds.
    let source = StaticDiagnosticsSource {
        recent_events: vec![
            sample_scoped_recent_event(
                1,
                start.occurred_unix_ms.saturating_sub(10),
                SUBSYSTEM_UPLOAD_PIPELINE,
                "sample",
                serde_json::json!({"pending_uploads": 1, "path": "Q:/clips/reel.mov"}),
            ),
            sample_scoped_recent_event(
                2,
                start.occurred_unix_ms,
                SUBSYSTEM_UPLOAD_PIPELINE,
                "sample",
                serde_json::json!({"pending_uploads": 2, "path": "Q:/clips/reel.mov"}),
            ),
            sample_scoped_recent_event(
                3,
                start.occurred_unix_ms,
                SUBSYSTEM_CACHE,
                "sample",
                serde_json::json!({"pending_uploads": 99, "path": "Q:/clips/reel.mov"}),
            ),
            sample_scoped_recent_event(
                4,
                end.occurred_unix_ms,
                SUBSYSTEM_UPLOAD_PIPELINE,
                "sample",
                serde_json::json!({"pending_uploads": 5, "path": "Q:/clips/reel.mov"}),
            ),
            sample_scoped_recent_event(
                5,
                end.occurred_unix_ms.saturating_add(1),
                SUBSYSTEM_UPLOAD_PIPELINE,
                "sample",
                serde_json::json!({"pending_uploads": 7, "path": "Q:/clips/reel.mov"}),
            ),
        ],
        ..static_source()
    };
    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");
    let service = test_session_service(&source, &lease_manager, Some(&store), None);
    let view = service
        .evidence_view(
            &lease.lease_id,
            &run.id,
            DiagnosticsEvidenceRequest {
                scope: DiagnosticsEvidenceScope {
                    subsystem: Some(SUBSYSTEM_UPLOAD_PIPELINE.to_string()),
                    operation_type: None,
                    object_identity: Some(DiagnosticsObjectIdentity {
                        path: Some("Q:/clips/reel.mov".to_string()),
                        ..DiagnosticsObjectIdentity::default()
                    }),
                    marker_span: Some(DiagnosticsMarkerSpan {
                        start_sequence: start.sequence,
                        end_sequence: Some(end.sequence),
                    }),
                },
                budget: DiagnosticsEvidenceBudget {
                    max_recent_events: 8,
                    max_timeline_entries: 8,
                    max_profiling_windows: 4,
                    max_derived_items_per_kind: 4,
                },
            },
        )
        .expect("evidence view");

    assert_eq!(
        view.raw
            .recent_events
            .iter()
            .map(|event| event.sequence)
            .collect::<Vec<_>>(),
        vec![2, 4]
    );
    let resolved_span = view.scope.marker_span.expect("resolved marker span");
    assert_eq!(resolved_span.start_sequence, start.sequence);
    assert_eq!(resolved_span.end_sequence, end.sequence);
    assert_eq!(view.derived.queue_growth.len(), 1);
    assert_eq!(
        view.derived.queue_growth[0].operation_type,
        OPERATION_QUEUE_GROWTH
    );
    assert_eq!(view.derived.queue_growth[0].delta_pending_uploads, 3);
    assert_eq!(
        view.derived.queue_growth[0]
            .supporting_evidence
            .iter()
            .map(|evidence| evidence.id.as_str())
            .collect::<Vec<_>>(),
        vec!["2", "4"]
    );
}

#[test]
fn evidence_view_clamps_requested_budget_and_reports_truncation() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let (_case, run) = test_case_and_run(&store);
    let source = StaticDiagnosticsSource {
        recent_events: (1..=80)
            .map(|sequence| {
                sample_scoped_recent_event(
                    sequence,
                    10_000 + sequence,
                    SUBSYSTEM_UPLOAD_PIPELINE,
                    "sample",
                    serde_json::json!({"pending_uploads": sequence}),
                )
            })
            .collect(),
        ..static_source()
    };
    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");
    let service = test_session_service(&source, &lease_manager, Some(&store), None);
    let view = service
        .evidence_view(
            &lease.lease_id,
            &run.id,
            DiagnosticsEvidenceRequest {
                scope: DiagnosticsEvidenceScope::default(),
                budget: DiagnosticsEvidenceBudget {
                    max_recent_events: 10_000,
                    max_timeline_entries: 10_000,
                    max_profiling_windows: 10_000,
                    max_derived_items_per_kind: 10_000,
                },
            },
        )
        .expect("evidence view");

    assert_eq!(
        view.budget.applied.max_recent_events,
        MAX_EVIDENCE_RECENT_EVENTS_LIMIT
    );
    assert!(view.budget.truncation.recent_events);
    assert!(view.budget.truncation.queue_growth);
    assert!(view.budget.truncation.blocking_intervals);
    assert!(view.budget.truncation.hotspots);
    assert_eq!(
        view.raw.recent_events.len(),
        MAX_EVIDENCE_RECENT_EVENTS_LIMIT
    );
}

#[test]
fn evidence_view_derives_blocking_intervals_and_hotspots_from_profile_artifacts() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let (_case, run) = test_case_and_run(&store);
    let mut start_health = DiagnosticsHealthSnapshot::default();
    start_health
        .write_path
        .payload_store_sync_data
        .queue_wait_total_ms = 10.0;
    start_health
        .write_path
        .payload_store_sync_data
        .queue_wait_max_ms = 4.0;
    start_health.write_path.write_backpressure.wait_total_ms = 20;
    let mut end_health = DiagnosticsHealthSnapshot::default();
    end_health
        .write_path
        .payload_store_sync_data
        .queue_wait_total_ms = 70.0;
    end_health
        .write_path
        .payload_store_sync_data
        .queue_wait_max_ms = 25.0;
    end_health.write_path.write_backpressure.wait_total_ms = 65;
    end_health.upload.pending_uploads = 9;
    let artifact = write_wall_blocking_artifact_fixture(
        &temp,
        "wall-blocking.json",
        DiagnosticsRuntimeSnapshot::from_health(start_health),
        DiagnosticsRuntimeSnapshot::from_health(end_health),
        vec![sample_scoped_recent_event(
            1,
            2_100,
            SUBSYSTEM_UPLOAD_PIPELINE,
            "sample",
            serde_json::json!({"pending_uploads": 2}),
        )],
        vec![sample_scoped_recent_event(
            2,
            3_900,
            SUBSYSTEM_UPLOAD_PIPELINE,
            "sample",
            serde_json::json!({"pending_uploads": 9}),
        )],
    );
    store
        .append_profiling_window(
            &run.id,
            NewProfilingWindow {
                window_id: "window-1".to_string(),
                occurred_unix_ms: 2_000,
                capture_mode: ProfilingCaptureMode::WallBlocking,
                preset: DiagnosticsPreset::Balanced,
                requested_duration_ms: 2_000,
                actual_duration_ms: Some(1_750),
                sample_rate_hz: Some(50),
                estimated_cost: ProfilingCostEstimate {
                    score: 2,
                    label: "balanced".to_string(),
                },
                status: ProfilingWindowStatus::Completed,
                artifact: Some(artifact),
                error: None,
            },
        )
        .expect("append profiling window");

    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");
    let source = static_source();
    let service = test_session_service(&source, &lease_manager, Some(&store), None);
    let view = service
        .evidence_view(
            &lease.lease_id,
            &run.id,
            DiagnosticsEvidenceRequest {
                scope: DiagnosticsEvidenceScope {
                    subsystem: Some("write_path".to_string()),
                    ..DiagnosticsEvidenceScope::default()
                },
                budget: DiagnosticsEvidenceBudget {
                    max_recent_events: 8,
                    max_timeline_entries: 8,
                    max_profiling_windows: 4,
                    max_derived_items_per_kind: 4,
                },
            },
        )
        .expect("evidence view");

    assert_eq!(view.raw.profiling_windows.len(), 1);
    assert!(view.raw.profiling_windows[0].summary.is_some());
    assert!(view.raw.profiling_windows[0].load_error.is_none());
    assert!(view.derived.blocking_intervals.iter().any(|interval| {
        interval.operation_type == OPERATION_SYNC_DATA_QUEUE_WAIT
            && interval.total_blocked_ms == 60.0
    }));
    assert!(view.derived.hotspots.iter().any(|hotspot| {
        hotspot.metric == "payload_store_sync_data.queue_wait_total_ms_delta"
            && hotspot.subsystem == SUBSYSTEM_WRITE_PATH
    }));
    assert!(
        view.derived.blocking_intervals[0]
            .supporting_evidence
            .iter()
            .any(|evidence| {
                evidence.source == DiagnosticsEvidenceReferenceSource::ProfilingArtifact
            })
    );
}

#[test]
fn evidence_view_returns_empty_collections_for_empty_slices() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let (_case, run) = test_case_and_run(&store);
    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");
    let source = static_source();
    let service = test_session_service(&source, &lease_manager, Some(&store), None);
    let view = service
        .evidence_view(
            &lease.lease_id,
            &run.id,
            DiagnosticsEvidenceRequest {
                scope: DiagnosticsEvidenceScope {
                    subsystem: Some(SUBSYSTEM_UPLOAD_PIPELINE.to_string()),
                    object_identity: Some(DiagnosticsObjectIdentity {
                        path: Some("Q:/missing/file.mov".to_string()),
                        ..DiagnosticsObjectIdentity::default()
                    }),
                    ..DiagnosticsEvidenceScope::default()
                },
                budget: DiagnosticsEvidenceBudget {
                    max_recent_events: 8,
                    max_timeline_entries: 8,
                    max_profiling_windows: 4,
                    max_derived_items_per_kind: 4,
                },
            },
        )
        .expect("evidence view");

    assert!(view.raw.recent_events.is_empty());
    assert!(view.raw.timeline_entries.is_empty());
    assert!(view.raw.profiling_windows.is_empty());
    assert!(view.derived.queue_growth.is_empty());
    assert!(view.derived.blocking_intervals.is_empty());
    assert!(view.derived.hotspots.is_empty());
    assert!(
        !view.raw.snapshot_sections.is_empty(),
        "empty slices should still return the scoped snapshot surface"
    );
}

#[test]
fn evidence_view_surfaces_profile_artifact_load_errors() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let (_case, run) = test_case_and_run(&store);
    store
        .append_profiling_window(
            &run.id,
            NewProfilingWindow {
                window_id: "window-bad".to_string(),
                occurred_unix_ms: 2_000,
                capture_mode: ProfilingCaptureMode::WallBlocking,
                preset: DiagnosticsPreset::Balanced,
                requested_duration_ms: 2_000,
                actual_duration_ms: Some(1_750),
                sample_rate_hz: Some(50),
                estimated_cost: ProfilingCostEstimate {
                    score: 2,
                    label: "balanced".to_string(),
                },
                status: ProfilingWindowStatus::Completed,
                artifact: Some(ProfileArtifactRecord {
                    kind: "wall_blocking_summary".to_string(),
                    path: temp
                        .path()
                        .join("missing-wall-blocking.json")
                        .to_string_lossy()
                        .into_owned(),
                    bytes: 0,
                }),
                error: None,
            },
        )
        .expect("append profiling window");

    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");
    let source = static_source();
    let service = test_session_service(&source, &lease_manager, Some(&store), None);
    let view = service
        .evidence_view(
            &lease.lease_id,
            &run.id,
            DiagnosticsEvidenceRequest {
                scope: DiagnosticsEvidenceScope::default(),
                budget: DiagnosticsEvidenceBudget {
                    max_recent_events: 8,
                    max_timeline_entries: 8,
                    max_profiling_windows: 4,
                    max_derived_items_per_kind: 4,
                },
            },
        )
        .expect("evidence view");

    assert_eq!(view.raw.profiling_windows.len(), 1);
    assert!(view.raw.profiling_windows[0].summary.is_none());
    assert!(view.raw.profiling_windows[0].load_error.is_some());
}

#[test]
fn materialize_report_persists_reloadable_run_artifact_with_findings() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let (_case, run) = test_case_and_run(&store);
    store
        .append_timeline_entry(
            &run.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Cli,
                kind: TimelineEntryKind::Marker,
                title: "start copy".to_string(),
                body: Some("Begin workload".to_string()),
                actor: Some("developer".to_string()),
                reason: Some("baseline".to_string()),
            },
        )
        .expect("append marker");
    store
        .append_timeline_entry(
            &run.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Mcp,
                kind: TimelineEntryKind::Anomaly,
                title: "queue growth".to_string(),
                body: Some("Pending uploads spiked during the copy.".to_string()),
                actor: Some("studiofs-dev-mcp".to_string()),
                reason: Some("operator observation".to_string()),
            },
        )
        .expect("append note");

    let mut health = DiagnosticsHealthSnapshot::default();
    health.upload.pending_uploads = 9;
    health
        .write_path
        .payload_store_sync_data
        .queue_wait_total_ms = 75.0;
    health.write_path.payload_store_sync_data.queue_wait_max_ms = 30.0;
    let source = StaticDiagnosticsSource {
        health,
        recent_events: vec![
            sample_scoped_recent_event(
                1,
                2_000,
                SUBSYSTEM_UPLOAD_PIPELINE,
                "sample",
                serde_json::json!({"pending_uploads": 2, "path": "Q:/clips/reel.mov"}),
            ),
            sample_scoped_recent_event(
                2,
                2_500,
                SUBSYSTEM_UPLOAD_PIPELINE,
                "sample",
                serde_json::json!({"pending_uploads": 9, "path": "Q:/clips/reel.mov"}),
            ),
        ],
        ..static_source()
    };
    let artifact = write_wall_blocking_artifact_fixture(
        &temp,
        "report-window.json",
        DiagnosticsRuntimeSnapshot::default(),
        source.runtime_snapshot(),
        vec![],
        vec![],
    );
    store
        .append_profiling_window(
            &run.id,
            NewProfilingWindow {
                window_id: "window-1".to_string(),
                occurred_unix_ms: 2_400,
                capture_mode: ProfilingCaptureMode::WallBlocking,
                preset: DiagnosticsPreset::Balanced,
                requested_duration_ms: 1_000,
                actual_duration_ms: Some(950),
                sample_rate_hz: Some(99),
                estimated_cost: ProfilingCostEstimate {
                    score: 2,
                    label: "balanced".to_string(),
                },
                status: ProfilingWindowStatus::Completed,
                artifact: Some(artifact),
                error: None,
            },
        )
        .expect("append profiling window");

    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");
    let service = test_session_service(&source, &lease_manager, Some(&store), None);
    let report = service
        .materialize_report(&lease.lease_id, &run.id)
        .expect("materialize report");

    assert_eq!(report.run_id, run.id);
    assert_eq!(report.marker_timeline.len(), 1);
    assert!(!report.anomalies.is_empty());
    assert!(!report.candidate_bottlenecks.is_empty());
    assert!(!report.recommended_next_actions.is_empty());
    assert_eq!(report.references.derived_view.run_id, run.id);
    assert_eq!(report.references.profiling_windows.len(), 1);

    let persisted = store
        .load_report(&report.id)
        .expect("load persisted report");
    assert_eq!(persisted.id, report.id);
    assert_eq!(persisted.references.profiling_windows.len(), 1);
    assert_eq!(persisted.truncation.anomalies.truncated_count, 0);
    assert_eq!(
        persisted.truncation.candidate_bottlenecks.truncated_count,
        0
    );
}

#[test]
fn materialize_report_records_truncation_metadata_for_condensed_sections() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let (_case, run) = test_case_and_run(&store);

    for index in 0..10 {
        store
            .append_timeline_entry(
                &run.id,
                NewTimelineEntry {
                    source: TimelineEntrySource::Mcp,
                    kind: TimelineEntryKind::Anomaly,
                    title: format!("anomaly {index}"),
                    body: Some(format!("Anomaly body {index}")),
                    actor: Some("studiofs-dev-mcp".to_string()),
                    reason: Some("operator observation".to_string()),
                },
            )
            .expect("append anomaly note");
    }

    let mut health = DiagnosticsHealthSnapshot::default();
    health.upload.pending_uploads = 12;
    health
        .write_path
        .payload_store_sync_data
        .queue_wait_total_ms = 100.0;
    health.write_path.payload_store_sync_data.queue_wait_max_ms = 50.0;
    health.write_path.write_backpressure.wait_total_ms = 80;

    let source = StaticDiagnosticsSource {
        health,
        recent_events: (1..=8)
            .map(|sequence| {
                sample_scoped_recent_event(
                    sequence,
                    3_000 + sequence,
                    SUBSYSTEM_UPLOAD_PIPELINE,
                    "sample",
                    serde_json::json!({
                        "pending_uploads": sequence + 1,
                        "path": format!("Q:/clips/reel-{sequence}.mov")
                    }),
                )
            })
            .collect(),
        ..static_source()
    };

    for index in 0..6 {
        let artifact = write_wall_blocking_artifact_fixture(
            &temp,
            &format!("report-window-{index}.json"),
            DiagnosticsRuntimeSnapshot::default(),
            source.runtime_snapshot(),
            vec![],
            vec![],
        );
        store
            .append_profiling_window(
                &run.id,
                NewProfilingWindow {
                    window_id: format!("window-{index}"),
                    occurred_unix_ms: 4_000 + index,
                    capture_mode: ProfilingCaptureMode::WallBlocking,
                    preset: DiagnosticsPreset::Balanced,
                    requested_duration_ms: 1_000,
                    actual_duration_ms: Some(950),
                    sample_rate_hz: Some(99),
                    estimated_cost: ProfilingCostEstimate {
                        score: 2,
                        label: "balanced".to_string(),
                    },
                    status: ProfilingWindowStatus::Completed,
                    artifact: Some(artifact),
                    error: None,
                },
            )
            .expect("append profiling window");
    }

    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");
    let service = test_session_service(&source, &lease_manager, Some(&store), None);
    let report = service
        .materialize_report(&lease.lease_id, &run.id)
        .expect("materialize report");

    assert_eq!(
        report.truncation.anomalies.included_count,
        report.anomalies.len()
    );
    assert!(report.truncation.anomalies.truncated_count > 0);
    assert!(report.truncation.candidate_bottlenecks.truncated_count > 0);
    assert!(report.truncation.selected_evidence.truncated_count > 0);
}

#[test]
fn build_report_next_action_candidates_uses_largest_blocking_interval() {
    let run = InvestigationRun {
        id: "run-1".to_string(),
        case_id: "case-1".to_string(),
        session_id: "session-1".to_string(),
        created_unix_ms: 1,
        fingerprint: static_source().fingerprint,
        profiling_windows: Vec::new(),
        report_ids: Vec::new(),
        workflow_run_ids: Vec::new(),
        marker_snapshots: Vec::new(),
        timeline: Vec::new(),
    };
    let derived_view = DiagnosticsEvidenceView {
        generated_unix_ms: 1,
        run_id: run.id.clone(),
        scope: DiagnosticsEvidenceScopeResolution::default(),
        budget: DiagnosticsEvidenceBudgetReport {
            requested: DiagnosticsEvidenceBudget::default(),
            applied: DiagnosticsEvidenceBudget::default(),
            truncation: DiagnosticsEvidenceTruncation::default(),
        },
        raw: DiagnosticsEvidenceRawView::default(),
        derived: DiagnosticsDerivedEvidenceView {
            queue_growth: Vec::new(),
            blocking_intervals: vec![
                DiagnosticsBlockingInterval {
                    subsystem: SUBSYSTEM_WRITE_PATH.to_string(),
                    operation_type: OPERATION_SYNC_DATA_QUEUE_WAIT.to_string(),
                    total_blocked_ms: 20.0,
                    max_blocked_ms: 10.0,
                    supporting_evidence: Vec::new(),
                },
                DiagnosticsBlockingInterval {
                    subsystem: SUBSYSTEM_UPLOAD_PIPELINE.to_string(),
                    operation_type: OPERATION_UPLOAD_FALLBACK_WAIT.to_string(),
                    total_blocked_ms: 50.0,
                    max_blocked_ms: 25.0,
                    supporting_evidence: Vec::new(),
                },
            ],
            hotspots: Vec::new(),
        },
    };

    let actions = build_report_next_action_candidates(&run, &[], &derived_view);
    let drill_down = actions
        .iter()
        .find(|action| action.title.contains("drill into"))
        .expect("drill-down action");

    assert!(drill_down.title.contains("upload pipeline"));
    assert!(drill_down.rationale.contains("50.0 ms"));
}

#[test]
fn materialize_report_reuses_single_runtime_snapshot_for_report_and_view() {
    #[derive(Clone)]
    struct CountingSnapshotSource {
        session: DiagnosticsSessionInfo,
        fingerprint: EnvironmentFingerprint,
        counter: std::sync::Arc<std::sync::atomic::AtomicU64>,
    }

    impl DiagnosticsDataSource for CountingSnapshotSource {
        fn session_info(&self) -> DiagnosticsSessionInfo {
            self.session.clone()
        }

        fn health_snapshot(&self) -> DiagnosticsHealthSnapshot {
            DiagnosticsHealthSnapshot::default()
        }

        fn runtime_snapshot(&self) -> DiagnosticsRuntimeSnapshot {
            let sequence = self
                .counter
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                + 1;
            DiagnosticsRuntimeSnapshot {
                generated_unix_ms: 10_000 + sequence,
                upload: DiagnosticsUpload {
                    stats: VfsUploadStats {
                        pending_uploads: sequence as usize,
                        ..VfsUploadStats::default()
                    },
                    ..Default::default()
                },
                ..DiagnosticsRuntimeSnapshot::default()
            }
        }

        fn recent_events(&self, _limit: usize) -> Vec<DiagnosticsRecentEvent> {
            Vec::new()
        }

        fn environment_fingerprint(
            &self,
            case_workload_identity: Option<&str>,
            run_workload_identity: Option<&str>,
        ) -> EnvironmentFingerprint {
            let mut fingerprint = self.fingerprint.clone();
            fingerprint.workload_identity.case_workload =
                case_workload_identity.map(str::to_string);
            fingerprint.workload_identity.run_workload = run_workload_identity.map(str::to_string);
            fingerprint
        }
    }

    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let (_case, run) = test_case_and_run(&store);
    let static_source = static_source();
    let source = CountingSnapshotSource {
        session: static_source.session,
        fingerprint: static_source.fingerprint,
        counter: std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0)),
    };
    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");
    let service = test_session_service(&source, &lease_manager, Some(&store), None);
    let report = service
        .materialize_report(&lease.lease_id, &run.id)
        .expect("materialize report");

    let upload_pending_in_view =
        report.references.derived_view.raw.snapshot_sections["upload"]["pending_uploads"]
            .as_u64()
            .expect("pending uploads in derived view snapshot");
    assert_eq!(report.references.runtime_snapshot.upload.pending_uploads, 1);
    assert_eq!(upload_pending_in_view, 1);
}

#[test]
fn silent_log_verbosity_action_returns_updated_level_without_timeline_entry() {
    let _guard = lock_diagnostics_test_mutex();
    crate::ensure_test_diagnostics_log_filter();

    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));

    let lease = match execute_request(
        DiagnosticsRequest::AcquireController {
            auth_token: "secret".to_string(),
            client_name: "tester".to_string(),
            ttl_ms: Some(DIAGNOSTICS_TEST_LEASE_TTL_MS),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::ControllerLease { lease } => lease,
        other => panic!("unexpected lease response: {other:?}"),
    };

    let case = match execute_request(
        DiagnosticsRequest::CreateCase {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            title: "Benchmark slowdown".to_string(),
            problem_statement: Some("Copy stalls after warmup".to_string()),
            workload_identity: Some("benchmark".to_string()),
            target_environment: Some("artist workstation".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationCase { case } => *case,
        other => panic!("unexpected case response: {other:?}"),
    };

    let run = match execute_request(
        DiagnosticsRequest::CreateRun {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            case_id: case.id,
            run_workload_identity: Some("copy-pass-1".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationRun { run } => *run,
        other => panic!("unexpected run response: {other:?}"),
    };

    let response = execute_request(
        DiagnosticsRequest::InvokeSafeAction {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id,
            run_id: run.id.clone(),
            action: SafeDebugActionRequest::SetLogVerbosity {
                level: SafeLogVerbosity::Debug,
            },
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    );

    let DiagnosticsResponse::SafeDebugAction { outcome } = response else {
        panic!("expected safe debug action response");
    };
    assert_eq!(outcome.action, SafeDebugActionKind::SetLogVerbosity);
    assert_eq!(outcome.status, SafeDebugActionStatus::Succeeded);
    assert_eq!(outcome.summary["level"], serde_json::json!("debug"));
    assert!(
        store
            .load_run(&run.id)
            .expect("load run")
            .timeline
            .is_empty(),
        "silent safe actions should not append audit entries"
    );
}

#[test]
fn loud_safe_action_appends_audited_timeline_entry() {
    let _guard = lock_diagnostics_test_mutex();
    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));

    let lease = match execute_request(
        DiagnosticsRequest::AcquireController {
            auth_token: "secret".to_string(),
            client_name: "tester".to_string(),
            ttl_ms: Some(DIAGNOSTICS_TEST_LEASE_TTL_MS),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::ControllerLease { lease } => lease,
        other => panic!("unexpected lease response: {other:?}"),
    };

    let case = match execute_request(
        DiagnosticsRequest::CreateCase {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            title: "Benchmark slowdown".to_string(),
            problem_statement: Some("Copy stalls after warmup".to_string()),
            workload_identity: Some("benchmark".to_string()),
            target_environment: Some("artist workstation".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationCase { case } => *case,
        other => panic!("unexpected case response: {other:?}"),
    };

    let run = match execute_request(
        DiagnosticsRequest::CreateRun {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            case_id: case.id,
            run_workload_identity: Some("copy-pass-1".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationRun { run } => *run,
        other => panic!("unexpected run response: {other:?}"),
    };

    let response = execute_request(
        DiagnosticsRequest::InvokeSafeAction {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id,
            run_id: run.id.clone(),
            action: SafeDebugActionRequest::LightweightSelfCheck {
                actor: Some("studiofs-dev-mcp".to_string()),
                reason: Some("sanity check after attach".to_string()),
            },
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    );

    let DiagnosticsResponse::SafeDebugAction { outcome } = response else {
        panic!("expected safe debug action response");
    };
    assert!(outcome.loud);
    assert_eq!(outcome.status, SafeDebugActionStatus::Succeeded);
    let persisted = store.load_run(&run.id).expect("load run");
    assert_eq!(persisted.timeline.len(), 1);
    assert_eq!(persisted.timeline[0].kind, TimelineEntryKind::Action);
    assert_eq!(
        persisted.timeline[0].actor.as_deref(),
        Some("studiofs-dev-mcp")
    );
    assert_eq!(
        persisted.timeline[0].reason.as_deref(),
        Some("sanity check after attach")
    );
}

#[test]
fn loud_safe_action_failures_remain_audited_and_fail_open() {
    let _guard = lock_diagnostics_test_mutex();
    let temp = mounts_dir_temp();
    let cache_file = temp.path().join("cache-file");
    fs::write(&cache_file, b"not-a-directory").expect("write cache file");
    let source = StaticDiagnosticsSource {
        session: DiagnosticsSessionInfo {
            cache_path: cache_file.to_string_lossy().into_owned(),
            ..static_source().session
        },
        ..static_source()
    };
    let lease_manager = ControllerLeaseManager::default();
    let store = InvestigationStore::new(temp.path().join("investigations"));

    let lease = match execute_request(
        DiagnosticsRequest::AcquireController {
            auth_token: "secret".to_string(),
            client_name: "tester".to_string(),
            ttl_ms: Some(DIAGNOSTICS_TEST_LEASE_TTL_MS),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::ControllerLease { lease } => lease,
        other => panic!("unexpected lease response: {other:?}"),
    };

    let case = match execute_request(
        DiagnosticsRequest::CreateCase {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            title: "Benchmark slowdown".to_string(),
            problem_statement: Some("Copy stalls after warmup".to_string()),
            workload_identity: Some("benchmark".to_string()),
            target_environment: Some("artist workstation".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationCase { case } => *case,
        other => panic!("unexpected case response: {other:?}"),
    };

    let run = match execute_request(
        DiagnosticsRequest::CreateRun {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            case_id: case.id,
            run_workload_identity: Some("copy-pass-1".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationRun { run } => *run,
        other => panic!("unexpected run response: {other:?}"),
    };

    let response = execute_request(
        DiagnosticsRequest::InvokeSafeAction {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id,
            run_id: run.id.clone(),
            action: SafeDebugActionRequest::CaptureBundle {
                actor: Some("studiofs-dev-mcp".to_string()),
                reason: Some("capture evidence".to_string()),
                recent_events_limit: Some(8),
            },
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    );

    let DiagnosticsResponse::SafeDebugAction { outcome } = response else {
        panic!("expected safe debug action response");
    };
    assert_eq!(outcome.status, SafeDebugActionStatus::Failed);
    assert!(outcome.error.is_some());
    let persisted = store.load_run(&run.id).expect("load run");
    assert_eq!(persisted.timeline.len(), 1);
    assert_eq!(persisted.timeline[0].kind, TimelineEntryKind::Action);
    assert_eq!(
        persisted.timeline[0].reason.as_deref(),
        Some("capture evidence")
    );
}

#[test]
fn reset_counters_action_calls_data_source_and_is_audited() {
    let _guard = lock_diagnostics_test_mutex();
    let source = static_source();
    let reset_calls = source.reset_calls.clone();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));

    let lease = match execute_request(
        DiagnosticsRequest::AcquireController {
            auth_token: "secret".to_string(),
            client_name: "tester".to_string(),
            ttl_ms: Some(DIAGNOSTICS_TEST_LEASE_TTL_MS),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::ControllerLease { lease } => lease,
        other => panic!("unexpected lease response: {other:?}"),
    };

    let case = match execute_request(
        DiagnosticsRequest::CreateCase {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            title: "Benchmark slowdown".to_string(),
            problem_statement: Some("Copy stalls after warmup".to_string()),
            workload_identity: Some("benchmark".to_string()),
            target_environment: Some("artist workstation".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationCase { case } => *case,
        other => panic!("unexpected case response: {other:?}"),
    };

    let run = match execute_request(
        DiagnosticsRequest::CreateRun {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            case_id: case.id,
            run_workload_identity: Some("copy-pass-1".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationRun { run } => *run,
        other => panic!("unexpected run response: {other:?}"),
    };

    let response = execute_request(
        DiagnosticsRequest::InvokeSafeAction {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id,
            run_id: run.id.clone(),
            action: SafeDebugActionRequest::ResetObservabilityCounters {
                actor: Some("studiofs-dev-mcp".to_string()),
                reason: Some("baseline before rerun".to_string()),
            },
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    );

    let DiagnosticsResponse::SafeDebugAction { outcome } = response else {
        panic!("expected safe debug action response");
    };
    assert_eq!(outcome.status, SafeDebugActionStatus::Succeeded);
    assert_eq!(
        reset_calls.load(std::sync::atomic::Ordering::Relaxed),
        1,
        "reset action should invoke the data source exactly once"
    );
    assert_eq!(store.load_run(&run.id).expect("load run").timeline.len(), 1);
}

#[test]
fn loud_safe_action_audit_failures_are_reported_in_outcome() {
    let _guard = lock_diagnostics_test_mutex();
    struct ResetAuditFailure;
    impl Drop for ResetAuditFailure {
        fn drop(&mut self) {
            set_test_safe_action_audit_failure(None);
        }
    }

    let _reset = ResetAuditFailure;
    set_test_safe_action_audit_failure(Some("synthetic audit append failure"));

    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));

    let lease = match execute_request(
        DiagnosticsRequest::AcquireController {
            auth_token: "secret".to_string(),
            client_name: "tester".to_string(),
            ttl_ms: Some(DIAGNOSTICS_TEST_LEASE_TTL_MS),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::ControllerLease { lease } => lease,
        other => panic!("unexpected lease response: {other:?}"),
    };

    let case = match execute_request(
        DiagnosticsRequest::CreateCase {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            title: "Benchmark slowdown".to_string(),
            problem_statement: Some("Copy stalls after warmup".to_string()),
            workload_identity: Some("benchmark".to_string()),
            target_environment: Some("artist workstation".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationCase { case } => *case,
        other => panic!("unexpected case response: {other:?}"),
    };

    let run = match execute_request(
        DiagnosticsRequest::CreateRun {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            case_id: case.id,
            run_workload_identity: Some("copy-pass-1".to_string()),
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    ) {
        DiagnosticsResponse::InvestigationRun { run } => *run,
        other => panic!("unexpected run response: {other:?}"),
    };

    let response = execute_request(
        DiagnosticsRequest::InvokeSafeAction {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id,
            run_id: run.id.clone(),
            action: SafeDebugActionRequest::LightweightSelfCheck {
                actor: Some("studiofs-dev-mcp".to_string()),
                reason: Some("audit failure coverage".to_string()),
            },
        },
        "secret",
        &source,
        &lease_manager,
        Some(&store),
        None,
    );

    let DiagnosticsResponse::SafeDebugAction { outcome } = response else {
        panic!("expected safe debug action response");
    };
    assert_eq!(outcome.status, SafeDebugActionStatus::Succeeded);
    assert_eq!(
        outcome.audit_error.as_deref(),
        Some("synthetic audit append failure")
    );
    assert!(
        store
            .load_run(&run.id)
            .expect("load run")
            .timeline
            .is_empty(),
        "failed audit append should not persist timeline entries"
    );
}

#[test]
fn invoke_safe_action_rejects_older_protocol_versions_before_connect() {
    let client = LocalDiagnosticsClient::new(sample_discovery(
        DIAGNOSTICS_SAFE_ACTIONS_PROTOCOL_VERSION - 1,
    ));

    let error = crate::runtime_bridge::block_on(async move {
        client
            .invoke_safe_action(
                "lease-1",
                "run-1",
                SafeDebugActionRequest::LightweightSelfCheck {
                    actor: Some("studiofs-dev-mcp".to_string()),
                    reason: Some("gate coverage".to_string()),
                },
            )
            .await
    })
    .expect_err("older protocol versions should be gated");

    assert!(
        error
            .to_string()
            .contains("safe debug actions require diagnostics protocol version"),
        "unexpected protocol gate error: {error:#}"
    );
}

#[test]
fn recent_events_request_is_bounded_and_keeps_newest_entries() {
    let source = StaticDiagnosticsSource {
        recent_events: vec![
            sample_recent_event("older", 1),
            sample_recent_event("middle", 2),
            sample_recent_event("newest", 3),
        ],
        ..static_source()
    };

    let response = execute_request(
        DiagnosticsRequest::RecentEvents {
            auth_token: "secret".to_string(),
            limit: Some(2),
        },
        "secret",
        &source,
        &ControllerLeaseManager::default(),
        None,
        None,
    );

    let DiagnosticsResponse::RecentEvents { events } = response else {
        panic!("expected recent events response");
    };

    assert_eq!(events.len(), 2);
    assert_eq!(events[0].title, "middle");
    assert_eq!(events[1].title, "newest");
}

#[test]
fn list_workflows_includes_hybrid_preset() {
    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let service = test_session_service(&source, &lease_manager, None, None);
    let workflows = service.list_workflows().expect("list workflows");
    assert_eq!(workflows.len(), 1);
    assert_eq!(workflows[0].workflow_id, "aja_hybrid_v1");
    assert_eq!(workflows[0].steps[0].step_id, "capture_attach_snapshot");
}

#[test]
fn mutating_requests_persist_run_fingerprint_and_timeline() {
    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let service = test_session_service(&source, &lease_manager, Some(&store), None);

    let lease = service
        .acquire_controller("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire controller");
    let case = service
        .create_case(
            &lease.lease_id,
            "Benchmark slowdown".to_string(),
            Some("Copy stalls after warmup".to_string()),
            Some("benchmark".to_string()),
            Some("artist workstation".to_string()),
        )
        .expect("create case");
    let run = service
        .create_run(
            &lease.lease_id,
            case.id.clone(),
            Some("copy-pass-1".to_string()),
        )
        .expect("create run");

    service
        .append_timeline_entry(
            &lease.lease_id,
            &run.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Cli,
                kind: TimelineEntryKind::Marker,
                title: "start copy".to_string(),
                body: Some("Started the manual copy workload".to_string()),
                actor: Some("developer".to_string()),
                reason: Some("begin workload".to_string()),
            },
        )
        .expect("append marker timeline entry");
    service
        .append_timeline_entry(
            &lease.lease_id,
            &run.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Mcp,
                kind: TimelineEntryKind::Anomaly,
                title: "cache miss burst".to_string(),
                body: Some("MCP adapter observed a foreground read spike".to_string()),
                actor: Some("studiofs-dev-mcp".to_string()),
                reason: Some("operator observation".to_string()),
            },
        )
        .expect("append anomaly timeline entry");

    let persisted_run = store.load_run(&run.id).expect("load run");

    assert_eq!(persisted_run.case_id, case.id);
    assert_eq!(persisted_run.session_id, "session-123");
    assert_eq!(persisted_run.fingerprint.bridge, "WinFSP");
    assert_eq!(
        persisted_run
            .fingerprint
            .workload_identity
            .case_workload
            .as_deref(),
        Some("benchmark")
    );
    assert_eq!(
        persisted_run
            .fingerprint
            .workload_identity
            .run_workload
            .as_deref(),
        Some("copy-pass-1")
    );
    assert_eq!(persisted_run.timeline.len(), 2);
    assert_eq!(persisted_run.timeline[0].source, TimelineEntrySource::Cli);
    assert_eq!(persisted_run.timeline[1].source, TimelineEntrySource::Mcp);
}

#[test]
fn workflow_requests_execute_hybrid_preset_and_persist_progress() {
    let _guard = lock_diagnostics_test_mutex();
    let _reset_workflow_attach_snapshot_output = ResetWorkflowAttachSnapshotOutput;
    set_test_workflow_attach_snapshot_output(Some(
        "{\"session\":{\"mount_point\":\"Q:\"},\"health\":{},\"runtime_snapshot\":null}",
    ));

    let mut source = static_source();
    let temp = mounts_dir_temp();
    source.session.cache_path = temp.path().to_string_lossy().into_owned();
    source.fingerprint.runtime_configuration.cache_path = source.session.cache_path.clone();

    let lease_manager = ControllerLeaseManager::default();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let profiling = DiagnosticsProfilingCoordinator::new(Arc::new(SuccessfulProfilingBackend));
    let service = test_session_service(&source, &lease_manager, Some(&store), Some(&profiling));

    let lease = service
        .acquire_controller("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire controller");
    let case = service
        .create_case(
            &lease.lease_id,
            "Benchmark workflow".to_string(),
            None,
            Some("benchmark".to_string()),
            None,
        )
        .expect("create case");
    let run = service
        .create_run(
            &lease.lease_id,
            case.id,
            Some("sequential-pass-1".to_string()),
        )
        .expect("create run");

    let mut workflow = service
        .start_workflow(&lease.lease_id, &run.id, "aja_hybrid_v1".to_string())
        .expect("start workflow");
    assert_eq!(
        workflow.current_step_id.as_deref(),
        Some("capture_attach_snapshot")
    );

    workflow = service
        .advance_workflow_step(&lease.lease_id, &workflow.id, "capture_attach_snapshot")
        .expect("advance capture snapshot");
    assert_eq!(
        workflow.steps[0].status,
        InvestigationWorkflowStepStatus::Completed
    );
    assert_eq!(workflow.steps[0].artifacts.len(), 1);
    assert_eq!(
        workflow.steps[0]
            .tool_invocation
            .as_ref()
            .and_then(|invocation| invocation.arguments.get("recent_events_limit"))
            .and_then(serde_json::Value::as_u64),
        Some(24)
    );
    assert_eq!(
        workflow.current_step_id.as_deref(),
        Some("start_balanced_profiling")
    );

    workflow = service
        .advance_workflow_step(&lease.lease_id, &workflow.id, "start_balanced_profiling")
        .expect("advance profiling step");
    assert_eq!(
        workflow.steps[1].status,
        InvestigationWorkflowStepStatus::Completed
    );
    assert_eq!(
        workflow.current_step_id.as_deref(),
        Some("run_manual_aja_phase")
    );

    workflow = service
        .advance_workflow_step(&lease.lease_id, &workflow.id, "run_manual_aja_phase")
        .expect("advance manual step");
    assert_eq!(
        workflow.status,
        InvestigationWorkflowStatus::WaitingForOperator
    );
    assert_eq!(
        workflow.steps[2].status,
        InvestigationWorkflowStepStatus::WaitingForOperator
    );

    workflow = service
        .acknowledge_manual_step(
            &lease.lease_id,
            &workflow.id,
            "run_manual_aja_phase",
            Some("operator".to_string()),
            Some("Benchmark phase complete".to_string()),
        )
        .expect("acknowledge manual step");
    assert_eq!(
        workflow.steps[2].status,
        InvestigationWorkflowStepStatus::Completed
    );
    assert_eq!(
        workflow.current_step_id.as_deref(),
        Some("stop_active_profiling")
    );

    workflow = service
        .advance_workflow_step(&lease.lease_id, &workflow.id, "stop_active_profiling")
        .expect("advance stop profiling");
    assert_eq!(
        workflow.steps[3].status,
        InvestigationWorkflowStepStatus::Completed
    );
    assert_eq!(workflow.steps[3].artifacts.len(), 1);
    assert_eq!(
        workflow.current_step_id.as_deref(),
        Some("materialize_report")
    );

    workflow = service
        .advance_workflow_step(&lease.lease_id, &workflow.id, "materialize_report")
        .expect("advance report step");
    assert_eq!(workflow.status, InvestigationWorkflowStatus::Completed);
    assert!(workflow.current_step_id.is_none());

    let persisted_run = store.load_run(&run.id).expect("load run");
    let persisted_workflow = store
        .load_workflow_run(&workflow.id)
        .expect("load workflow run");
    assert_eq!(persisted_run.workflow_run_ids, vec![workflow.id.clone()]);
    assert_eq!(persisted_run.report_ids.len(), 1);
    assert_eq!(persisted_run.profiling_windows.len(), 1);
    assert_eq!(
        persisted_run.profiling_windows[0].requested_duration_ms,
        4_000
    );
    assert_eq!(persisted_run.profiling_windows[0].sample_rate_hz, Some(80));
    assert_eq!(persisted_workflow.steps[0].artifacts.len(), 1);
    assert_eq!(
        persisted_workflow.steps[2]
            .operator_acknowledged_by
            .as_deref(),
        Some("operator")
    );
    assert!(
        persisted_run
            .timeline
            .iter()
            .any(|entry| entry.title == "AJA workload start")
    );
    assert!(
        persisted_run
            .timeline
            .iter()
            .any(|entry| entry.title == "AJA workload done")
    );
}

#[test]
fn workflow_progress_fails_when_pending_steps_are_blocked() {
    let now = now_unix_millis();
    let mut workflow = InvestigationWorkflowRun {
        schema_version: crate::investigation::INVESTIGATION_WORKFLOW_RUN_SCHEMA_VERSION,
        id: "workflow-blocked".to_string(),
        case_id: "case-1".to_string(),
        run_id: "run-1".to_string(),
        created_unix_ms: now,
        updated_unix_ms: now,
        workflow_id: "blocked".to_string(),
        workflow_version: 1,
        workflow_title: "Blocked workflow".to_string(),
        supported_workload: "generic".to_string(),
        description: "test".to_string(),
        status: InvestigationWorkflowStatus::InProgress,
        current_step_id: Some("completed".to_string()),
        tools: Vec::new(),
        steps: vec![
            crate::investigation::InvestigationWorkflowStepState {
                step_id: "completed".to_string(),
                title: "Completed".to_string(),
                instructions: String::new(),
                kind: InvestigationWorkflowStepKind::Note,
                requires_controller: true,
                allowed_after: Vec::new(),
                expected_artifacts: Vec::new(),
                failure_policy: InvestigationWorkflowFailurePolicy::Retryable,
                on_enter_marker: None,
                on_exit_marker: None,
                operator_ack_text: None,
                tool: None,
                tool_arguments: None,
                status: InvestigationWorkflowStepStatus::Completed,
                started_unix_ms: Some(now),
                completed_unix_ms: Some(now),
                last_error: None,
                output_summary: None,
                artifacts: Vec::new(),
                operator_acknowledged_by: None,
                operator_acknowledgement_note: None,
                tool_invocation: None,
            },
            crate::investigation::InvestigationWorkflowStepState {
                step_id: "blocked".to_string(),
                title: "Blocked".to_string(),
                instructions: String::new(),
                kind: InvestigationWorkflowStepKind::ToolStep,
                requires_controller: true,
                allowed_after: vec!["missing-step".to_string()],
                expected_artifacts: Vec::new(),
                failure_policy: InvestigationWorkflowFailurePolicy::Retryable,
                on_enter_marker: None,
                on_exit_marker: None,
                operator_ack_text: None,
                tool: None,
                tool_arguments: None,
                status: InvestigationWorkflowStepStatus::Pending,
                started_unix_ms: None,
                completed_unix_ms: None,
                last_error: None,
                output_summary: None,
                artifacts: Vec::new(),
                operator_acknowledged_by: None,
                operator_acknowledgement_note: None,
                tool_invocation: None,
            },
        ],
    };

    complete_workflow_progress(&mut workflow);

    assert_eq!(workflow.status, InvestigationWorkflowStatus::Failed);
    assert!(workflow.current_step_id.is_none());
    assert_eq!(
        workflow.steps[1].last_error.as_deref(),
        Some(
            "workflow run 'workflow-blocked' has pending steps with unsatisfiable dependencies: blocked"
        )
    );
}

#[test]
fn profiling_requests_start_stop_and_persist_window() {
    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let profiling = DiagnosticsProfilingCoordinator::new(Arc::new(SuccessfulProfilingBackend));
    let service = test_session_service(&source, &lease_manager, Some(&store), Some(&profiling));

    let lease = service
        .acquire_controller("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire controller");
    let case = service
        .create_case(
            &lease.lease_id,
            "Benchmark slowdown".to_string(),
            Some("Copy stalls after warmup".to_string()),
            Some("benchmark".to_string()),
            Some("artist workstation".to_string()),
        )
        .expect("create case");
    let run = service
        .create_run(
            &lease.lease_id,
            case.id.clone(),
            Some("copy-pass-1".to_string()),
        )
        .expect("create run");

    let started = service
        .start_profiling_window(
            &lease.lease_id,
            &run.id,
            StartProfilingWindowRequest {
                capture_mode: ProfilingCaptureMode::WallBlocking,
                preset: DiagnosticsPreset::Balanced,
                budget: ProfilingBudget {
                    duration_ms: 500,
                    sample_rate_hz: Some(99),
                },
            },
        )
        .expect("start profiling window");

    assert_eq!(started.status, ProfilingWindowStatus::Running);

    let stopped = service
        .stop_profiling_window(&lease.lease_id, &started.window_id)
        .expect("stop profiling window");

    assert_eq!(stopped.status, ProfilingWindowStatus::Completed);
    assert_eq!(stopped.sample_rate_hz, Some(99));
    assert_eq!(stopped.preset, DiagnosticsPreset::Balanced);

    let persisted_run = store.load_run(&run.id).expect("load run");
    assert_eq!(persisted_run.profiling_windows.len(), 1);
    assert_eq!(
        persisted_run.profiling_windows[0]
            .artifact
            .as_ref()
            .map(|artifact| artifact.kind.as_str()),
        Some("pprof")
    );
}

#[test]
fn profiling_requests_reject_budget_above_limit() {
    let source = static_source();
    let lease_manager = ControllerLeaseManager::default();
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let profiling = DiagnosticsProfilingCoordinator::new(Arc::new(SuccessfulProfilingBackend));
    let service = test_session_service(&source, &lease_manager, Some(&store), Some(&profiling));

    let lease = service
        .acquire_controller("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire controller");

    let response = service.start_profiling_window(
        &lease.lease_id,
        "run-1",
        StartProfilingWindowRequest {
            capture_mode: ProfilingCaptureMode::Cpu,
            preset: DiagnosticsPreset::Minimal,
            budget: ProfilingBudget {
                duration_ms: MAX_PROFILE_WINDOW_DURATION_MS + 1,
                sample_rate_hz: Some(100),
            },
        },
    );

    assert!(matches!(
        response,
        Err(DiagnosticsServiceError::ProfilingStart(
            ProfilingWindowStartError::Budget(_)
        ))
    ));
}

#[test]
fn profiling_coordinator_returns_unsupported_window_without_crashing() {
    let profiling = DiagnosticsProfilingCoordinator::new(Arc::new(UnsupportedProfilingBackend(
        "profiling backend unavailable".to_string(),
    )));

    let window = profiling
        .start_window(
            "run-1",
            StartProfilingWindowRequest {
                capture_mode: ProfilingCaptureMode::Cpu,
                preset: DiagnosticsPreset::Minimal,
                budget: ProfilingBudget {
                    duration_ms: 500,
                    sample_rate_hz: Some(100),
                },
            },
            None,
        )
        .expect("unsupported backend should fail open");

    assert_eq!(window.status, ProfilingWindowStatus::Unsupported);
    assert_eq!(
        window.error.as_deref(),
        Some("profiling backend unavailable")
    );
}

#[test]
fn profiling_start_reports_backend_resolved_sample_rate() {
    let profiling = DiagnosticsProfilingCoordinator::new(Arc::new(AdjustingProfilingBackend));

    let started = profiling
        .start_window(
            "run-1",
            StartProfilingWindowRequest {
                capture_mode: ProfilingCaptureMode::Cpu,
                preset: DiagnosticsPreset::Balanced,
                budget: ProfilingBudget {
                    duration_ms: 500,
                    sample_rate_hz: Some(99),
                },
            },
            None,
        )
        .expect("start profiling window");

    assert_eq!(started.sample_rate_hz, Some(77));
}

#[test]
fn profiling_status_does_not_block_while_backend_is_starting() {
    let (entered_tx, entered_rx) = std::sync::mpsc::channel();
    let (release_tx, release_rx) = std::sync::mpsc::channel();
    let profiling = Arc::new(DiagnosticsProfilingCoordinator::new(Arc::new(
        BlockingProfilingBackend {
            entered_tx,
            release_rx: std::sync::Mutex::new(Some(release_rx)),
        },
    )));

    let worker = {
        let profiling = profiling.clone();
        std::thread::spawn(move || {
            profiling
                .start_window(
                    "run-1",
                    StartProfilingWindowRequest {
                        capture_mode: ProfilingCaptureMode::Cpu,
                        preset: DiagnosticsPreset::Balanced,
                        budget: ProfilingBudget {
                            duration_ms: 500,
                            sample_rate_hz: Some(100),
                        },
                    },
                    None,
                )
                .expect("start profiling window");
        })
    };

    entered_rx
        .recv_timeout(std::time::Duration::from_secs(1))
        .expect("backend entered start");

    let status_worker = {
        let profiling = profiling.clone();
        std::thread::spawn(move || profiling.status())
    };

    let status = status_worker
        .join()
        .expect("status thread should not block indefinitely");
    assert!(status.active_window.is_none());

    release_tx.send(()).expect("release backend start");
    worker.join().expect("worker thread");
}

#[test]
fn wall_blocking_profiling_writes_summary_artifact() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let mut source = static_source();
    source.session.cache_path = temp.path().to_string_lossy().into_owned();
    let profiling =
        DiagnosticsProfilingCoordinator::new(Arc::new(CompositeRuntimeProfilingBackend::new(
            Arc::new(source),
            Arc::new(UnsupportedProfilingBackend("cpu unavailable".to_string())),
        )));

    let started = profiling
        .start_window(
            "run-1",
            StartProfilingWindowRequest {
                capture_mode: ProfilingCaptureMode::WallBlocking,
                preset: DiagnosticsPreset::Balanced,
                budget: ProfilingBudget {
                    duration_ms: 500,
                    sample_rate_hz: Some(25),
                },
            },
            None,
        )
        .expect("start wall blocking profiling");
    let stopped = profiling
        .stop_window(&started.window_id, None)
        .expect("stop wall blocking profiling");

    assert_eq!(stopped.status, ProfilingWindowStatus::Completed);
    assert_eq!(
        stopped
            .artifact
            .as_ref()
            .map(|artifact| artifact.kind.as_str()),
        Some("wall_blocking_summary")
    );
}

#[test]
fn compare_run_span_matches_markers_and_persists_delta_summary() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let case = store
        .create_case(NewInvestigationCase {
            title: "compare".to_string(),
            problem_statement: None,
            workload_identity: None,
            target_environment: None,
        })
        .expect("create case");
    let baseline = store
        .create_run(NewInvestigationRun {
            case_id: case.id.clone(),
            session_id: "session-a".to_string(),
            fingerprint: static_source().fingerprint.clone(),
        })
        .expect("create baseline run");
    let candidate = store
        .create_run(NewInvestigationRun {
            case_id: case.id.clone(),
            session_id: "session-b".to_string(),
            fingerprint: static_source().fingerprint.clone(),
        })
        .expect("create candidate run");

    let baseline_start = store
        .append_timeline_entry(
            &baseline.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Cli,
                kind: TimelineEntryKind::Marker,
                title: "warm copy".to_string(),
                body: None,
                actor: None,
                reason: None,
            },
        )
        .expect("baseline start marker");
    store
        .append_timeline_entry(
            &baseline.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Mcp,
                kind: TimelineEntryKind::Anomaly,
                title: "queue growth".to_string(),
                body: Some("Pending uploads climbed during warm copy.".to_string()),
                actor: Some("studiofs-dev-mcp".to_string()),
                reason: Some("annotate anomaly".to_string()),
            },
        )
        .expect("baseline anomaly");
    let baseline_end = store
        .append_timeline_entry(
            &baseline.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Cli,
                kind: TimelineEntryKind::Marker,
                title: "warm copy done".to_string(),
                body: None,
                actor: None,
                reason: None,
            },
        )
        .expect("baseline end marker");
    let candidate_start = store
        .append_timeline_entry(
            &candidate.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Cli,
                kind: TimelineEntryKind::Marker,
                title: "warm copy".to_string(),
                body: None,
                actor: None,
                reason: None,
            },
        )
        .expect("candidate start marker");
    store
        .append_timeline_entry(
            &candidate.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Mcp,
                kind: TimelineEntryKind::Anomaly,
                title: "queue growth".to_string(),
                body: Some("Pending uploads still climbed, but less sharply.".to_string()),
                actor: Some("studiofs-dev-mcp".to_string()),
                reason: Some("annotate anomaly".to_string()),
            },
        )
        .expect("candidate anomaly");
    let candidate_end = store
        .append_timeline_entry(
            &candidate.id,
            NewTimelineEntry {
                source: TimelineEntrySource::Cli,
                kind: TimelineEntryKind::Marker,
                title: "warm copy done".to_string(),
                body: None,
                actor: None,
                reason: None,
            },
        )
        .expect("candidate end marker");

    let mut baseline_start_snapshot = DiagnosticsRuntimeSnapshot::default();
    baseline_start_snapshot.upload.pending_uploads = 2;
    let mut baseline_end_snapshot = DiagnosticsRuntimeSnapshot::default();
    baseline_end_snapshot.upload.pending_uploads = 9;
    baseline_end_snapshot
        .write_path
        .payload_store_sync_data
        .queue_wait_total_ms = 40.0;
    let mut candidate_start_snapshot = DiagnosticsRuntimeSnapshot::default();
    candidate_start_snapshot.upload.pending_uploads = 1;
    let mut candidate_end_snapshot = DiagnosticsRuntimeSnapshot::default();
    candidate_end_snapshot.upload.pending_uploads = 4;
    candidate_end_snapshot
        .write_path
        .payload_store_sync_data
        .queue_wait_total_ms = 10.0;

    store
        .append_marker_snapshot(
            &baseline.id,
            NewInvestigationMarkerSnapshot {
                marker_sequence: baseline_start.sequence,
                marker_title: baseline_start.title.clone(),
                runtime_snapshot: baseline_start_snapshot.clone(),
            },
        )
        .expect("baseline start snapshot");
    store
        .append_marker_snapshot(
            &baseline.id,
            NewInvestigationMarkerSnapshot {
                marker_sequence: baseline_end.sequence,
                marker_title: baseline_end.title.clone(),
                runtime_snapshot: baseline_end_snapshot.clone(),
            },
        )
        .expect("baseline end snapshot");
    store
        .append_marker_snapshot(
            &candidate.id,
            NewInvestigationMarkerSnapshot {
                marker_sequence: candidate_start.sequence,
                marker_title: candidate_start.title.clone(),
                runtime_snapshot: candidate_start_snapshot.clone(),
            },
        )
        .expect("candidate start snapshot");
    store
        .append_marker_snapshot(
            &candidate.id,
            NewInvestigationMarkerSnapshot {
                marker_sequence: candidate_end.sequence,
                marker_title: candidate_end.title.clone(),
                runtime_snapshot: candidate_end_snapshot.clone(),
            },
        )
        .expect("candidate end snapshot");

    let baseline_artifact = write_wall_blocking_artifact_fixture(
        &temp,
        "baseline-compare-window.json",
        baseline_start_snapshot,
        baseline_end_snapshot,
        Vec::new(),
        Vec::new(),
    );
    store
        .append_profiling_window(
            &baseline.id,
            NewProfilingWindow {
                window_id: "baseline-window".to_string(),
                occurred_unix_ms: baseline_end.occurred_unix_ms,
                capture_mode: ProfilingCaptureMode::WallBlocking,
                preset: DiagnosticsPreset::Balanced,
                requested_duration_ms: 1_000,
                actual_duration_ms: Some(950),
                sample_rate_hz: Some(99),
                estimated_cost: ProfilingCostEstimate {
                    score: 2,
                    label: "balanced".to_string(),
                },
                status: ProfilingWindowStatus::Completed,
                artifact: Some(baseline_artifact),
                error: None,
            },
        )
        .expect("baseline profiling window");
    let candidate_artifact = write_wall_blocking_artifact_fixture(
        &temp,
        "candidate-compare-window.json",
        candidate_start_snapshot,
        candidate_end_snapshot,
        Vec::new(),
        Vec::new(),
    );
    store
        .append_profiling_window(
            &candidate.id,
            NewProfilingWindow {
                window_id: "candidate-window".to_string(),
                occurred_unix_ms: candidate_end.occurred_unix_ms,
                capture_mode: ProfilingCaptureMode::WallBlocking,
                preset: DiagnosticsPreset::Balanced,
                requested_duration_ms: 1_000,
                actual_duration_ms: Some(950),
                sample_rate_hz: Some(99),
                estimated_cost: ProfilingCostEstimate {
                    score: 2,
                    label: "balanced".to_string(),
                },
                status: ProfilingWindowStatus::Completed,
                artifact: Some(candidate_artifact),
                error: None,
            },
        )
        .expect("candidate profiling window");

    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");

    let response = execute_request(
        DiagnosticsRequest::CompareRunSpan {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            request: DiagnosticsCompareRunSpanRequest {
                baseline_run_id: baseline.id.clone(),
                candidate_run_id: candidate.id.clone(),
                start_marker_title: "warm copy".to_string(),
                end_marker_title: "warm copy done".to_string(),
            },
        },
        "secret",
        &static_source(),
        &lease_manager,
        Some(&store),
        None,
    );

    let DiagnosticsResponse::InvestigationSpanComparison { comparison } = response else {
        panic!("expected comparison response");
    };
    assert_eq!(comparison.baseline_run_id, baseline.id);
    assert_eq!(comparison.candidate_run_id, candidate.id);
    assert!(
        comparison.summary.metric_deltas.iter().any(|metric| {
            metric.metric == "upload.pending_uploads_delta" && metric.delta < 0.0
        })
    );
    assert!(comparison.summary.anomaly_deltas.iter().any(|anomaly| {
        anomaly.title == "queue growth"
            && anomaly.baseline_count == 1
            && anomaly.candidate_count == 1
    }));
    assert!(comparison.summary.hotspot_deltas.iter().any(|hotspot| {
        hotspot.metric == "payload_store_sync_data.queue_wait_total_ms_delta" && hotspot.delta < 0.0
    }));
    assert!(
        comparison
            .supporting_evidence
            .iter()
            .any(|reference| reference.id.starts_with(&format!("{}:", baseline.id)))
    );
    assert!(
        comparison
            .supporting_evidence
            .iter()
            .any(|reference| reference.id.starts_with(&format!("{}:", candidate.id)))
    );
}

#[test]
fn compare_run_span_rejects_ambiguous_marker_titles() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let case = store
        .create_case(NewInvestigationCase {
            title: "ambiguous markers".to_string(),
            problem_statement: None,
            workload_identity: None,
            target_environment: None,
        })
        .expect("create case");
    let baseline = store
        .create_run(NewInvestigationRun {
            case_id: case.id.clone(),
            session_id: "session-a".to_string(),
            fingerprint: static_source().fingerprint.clone(),
        })
        .expect("create baseline run");
    let candidate = store
        .create_run(NewInvestigationRun {
            case_id: case.id.clone(),
            session_id: "session-b".to_string(),
            fingerprint: static_source().fingerprint.clone(),
        })
        .expect("create candidate run");

    for run_id in [&baseline.id, &candidate.id] {
        let first = store
            .append_timeline_entry(
                run_id,
                NewTimelineEntry {
                    source: TimelineEntrySource::Cli,
                    kind: TimelineEntryKind::Marker,
                    title: "warm copy".to_string(),
                    body: None,
                    actor: None,
                    reason: None,
                },
            )
            .expect("first marker");
        let second = store
            .append_timeline_entry(
                run_id,
                NewTimelineEntry {
                    source: TimelineEntrySource::Cli,
                    kind: TimelineEntryKind::Marker,
                    title: "warm copy".to_string(),
                    body: None,
                    actor: None,
                    reason: None,
                },
            )
            .expect("second marker");
        store
            .append_marker_snapshot(
                run_id,
                NewInvestigationMarkerSnapshot {
                    marker_sequence: first.sequence,
                    marker_title: "warm copy".to_string(),
                    runtime_snapshot: DiagnosticsRuntimeSnapshot::default(),
                },
            )
            .expect("first marker snapshot");
        store
            .append_marker_snapshot(
                run_id,
                NewInvestigationMarkerSnapshot {
                    marker_sequence: second.sequence,
                    marker_title: "warm copy".to_string(),
                    runtime_snapshot: DiagnosticsRuntimeSnapshot::default(),
                },
            )
            .expect("second marker snapshot");
    }

    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");

    let response = execute_request(
        DiagnosticsRequest::CompareRunSpan {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id,
            request: DiagnosticsCompareRunSpanRequest {
                baseline_run_id: baseline.id,
                candidate_run_id: candidate.id,
                start_marker_title: "warm copy".to_string(),
                end_marker_title: "warm copy".to_string(),
            },
        },
        "secret",
        &static_source(),
        &lease_manager,
        Some(&store),
        None,
    );

    assert!(matches!(
        response,
        DiagnosticsResponse::Error { code, message }
            if code == "investigation_store_error" && message.contains("ambiguous")
    ));
}

#[test]
fn hypothesis_status_updates_remain_traceable_to_comparison_evidence() {
    let temp = mounts_dir_temp();
    let store = InvestigationStore::new(temp.path().join("investigations"));
    let case = store
        .create_case(NewInvestigationCase {
            title: "hypothesis".to_string(),
            problem_statement: None,
            workload_identity: None,
            target_environment: None,
        })
        .expect("create case");

    let lease_manager = ControllerLeaseManager::default();
    let lease = lease_manager
        .acquire("tester".to_string(), Some(DIAGNOSTICS_TEST_LEASE_TTL_MS))
        .expect("acquire lease");

    let create_response = execute_request(
        DiagnosticsRequest::CreateHypothesis {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id.clone(),
            case_id: case.id.clone(),
            statement: "queue wait should fall".to_string(),
            expected_signal: "candidate comparison should show a negative queue wait delta"
                .to_string(),
            supporting_evidence: Vec::new(),
        },
        "secret",
        &static_source(),
        &lease_manager,
        Some(&store),
        None,
    );

    let DiagnosticsResponse::InvestigationHypothesis { hypothesis } = create_response else {
        panic!("expected hypothesis response");
    };

    let update_response = execute_request(
        DiagnosticsRequest::UpdateHypothesisStatus {
            auth_token: "secret".to_string(),
            lease_id: lease.lease_id,
            hypothesis_id: hypothesis.id.clone(),
            status: InvestigationHypothesisStatus::Supported,
            actor: Some("studiofs-dev-mcp".to_string()),
            reason: Some("matched comparison improved the hotspot".to_string()),
            supporting_evidence: vec![DiagnosticsEvidenceReference {
                source: DiagnosticsEvidenceReferenceSource::InvestigationSpanComparison,
                id: "comparison-1".to_string(),
                field: None,
            }],
        },
        "secret",
        &static_source(),
        &lease_manager,
        Some(&store),
        None,
    );

    let DiagnosticsResponse::InvestigationHypothesis { hypothesis } = update_response else {
        panic!("expected updated hypothesis response");
    };
    assert_eq!(hypothesis.status, InvestigationHypothesisStatus::Supported);
    assert_eq!(hypothesis.status_history.len(), 2);
    assert_eq!(
        hypothesis.status_history[1].supporting_evidence[0].source,
        DiagnosticsEvidenceReferenceSource::InvestigationSpanComparison
    );
}

#[test]
fn client_accepts_large_response_frames() {
    let mut source = static_source();
    source.session.cache_path = "C:/".to_string() + &"a".repeat(96 * 1024);

    crate::runtime_bridge::block_on(async move {
        let (client, server) = tokio::io::duplex(256 * 1024);
        let permit = Arc::new(Semaphore::new(1))
            .acquire_owned()
            .await
            .map_err(anyhow::Error::from)?;
        let server_task = tokio::spawn(handle_client(
            server,
            "secret".to_string(),
            Arc::new(source),
            Arc::new(ControllerLeaseManager::default()),
            None,
            None,
            permit,
        ));

        let response = send_request(
            client,
            DiagnosticsRequest::SessionInfo {
                auth_token: "secret".to_string(),
                max_protocol_version: None,
            },
        )
        .await?;

        match response {
            DiagnosticsResponse::SessionInfo { session } => {
                assert!(session.cache_path.len() > MAX_DIAGNOSTICS_REQUEST_FRAME_BYTES);
            }
            other => panic!("unexpected response: {other:?}"),
        }

        server_task.await.map_err(anyhow::Error::from)??;
        Ok::<(), anyhow::Error>(())
    })
    .expect("large response exchange succeeds");
}

#[test]
fn payload_limit_updates_require_auth_and_lease_over_ipc() {
    async fn roundtrip(
        request: DiagnosticsRequest,
        source: Arc<dyn DiagnosticsDataSource>,
        leases: Arc<ControllerLeaseManager>,
    ) -> anyhow::Result<DiagnosticsResponse> {
        let (client, server) = tokio::io::duplex(16 * 1024);
        let permit = Arc::new(Semaphore::new(1))
            .acquire_owned()
            .await
            .map_err(anyhow::Error::from)?;
        let server_task = tokio::spawn(handle_client(
            server,
            "secret".to_string(),
            source,
            leases,
            None,
            None,
            permit,
        ));
        let response = send_request(client, request).await?;
        server_task.await.map_err(anyhow::Error::from)??;
        Ok(response)
    }

    let source = Arc::new(static_source());
    let limits = Arc::clone(&source.payload_limits);
    let leases = Arc::new(ControllerLeaseManager::default());
    crate::runtime_bridge::block_on(async move {
        let lease = match roundtrip(
            DiagnosticsRequest::AcquireController {
                auth_token: "secret".to_string(),
                client_name: "settings-test".to_string(),
                ttl_ms: Some(10_000),
            },
            source.clone(),
            leases.clone(),
        )
        .await?
        {
            DiagnosticsResponse::ControllerLease { lease } => lease,
            other => anyhow::bail!("expected controller lease, got {other:?}"),
        };

        let update = roundtrip(
            DiagnosticsRequest::SetPayloadLimits {
                auth_token: "secret".to_string(),
                lease_id: lease.lease_id.clone(),
                upload_mbps: Some(17),
                download_mbps: None,
            },
            source.clone(),
            leases.clone(),
        )
        .await?;
        assert!(matches!(
            update,
            DiagnosticsResponse::PayloadLimits {
                upload_mbps: 17,
                download_mbps: 200
            }
        ));

        let unauthorized = roundtrip(
            DiagnosticsRequest::SetPayloadLimits {
                auth_token: "wrong-token".to_string(),
                lease_id: lease.lease_id.clone(),
                upload_mbps: None,
                download_mbps: Some(9),
            },
            source.clone(),
            leases.clone(),
        )
        .await?;
        assert!(matches!(
            unauthorized,
            DiagnosticsResponse::Error { code, .. } if code == "unauthorized"
        ));

        let invalid_lease = roundtrip(
            DiagnosticsRequest::SetPayloadLimits {
                auth_token: "secret".to_string(),
                lease_id: "stale-lease".to_string(),
                upload_mbps: None,
                download_mbps: Some(9),
            },
            source,
            leases,
        )
        .await?;
        assert!(matches!(
            invalid_lease,
            DiagnosticsResponse::Error { code, .. } if code == "lease_invalid"
        ));
        assert_eq!(*limits.lock().expect("payload limit mutex"), (17, 200));
        Ok::<(), anyhow::Error>(())
    })
    .expect("payload limit IPC updates enforce auth and lease");
}

#[test]
fn scratch_promote_ipc_enforces_auth_read_only_and_promotes_scratch_path() {
    use studiofs_meta::schema::ROOT_INO;
    use studiofs_vfs::contract_harness::ContractVfsFixture;

    let fixture = ContractVfsFixture::new("promotion-promote-ipc").expect("local VFS fixture");
    let vfs = fixture.vfs();

    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()
        .expect("tokio runtime");

    rt.block_on(async {
        // `._*` matches the built-in scratch rule so `._big ` and its subtree start in scratch.
        let big = vfs
            .mkdir(ROOT_INO, b"._big ", 0, 0, 0o755)
            .expect("mkdir ._big ");
        assert!(vfs.is_scratch_inode(big.ino).expect("._big  scratch"));
        let file = vfs
            .create(big.ino, b"shot.exr", 0, 0, 0o644)
            .expect("create shot.exr");
        vfs.write(file.ino, 0, b"frame-data")
            .await
            .expect("write shot.exr");
        vfs.flush(file.ino).await.expect("flush shot.exr");
        assert!(vfs.is_scratch_inode(file.ino).expect("file scratch"));

        let source: Arc<dyn DiagnosticsDataSource> = Arc::new(LiveMountDiagnosticsSource::new(
            fixture.core().format_info(),
            "/promotion",
            fixture.cache_dir(),
            std::process::id(),
            false,
            LiveMountRuntimeFingerprint {
                bridge: "test".to_string(),
                cache_size: None,
                endpoint_override: None,
                snapshot_id: None,
                vfs_config: serde_json::Value::Null,
            },
            vfs.clone(),
        ));
        let leases = Arc::new(ControllerLeaseManager::default());

        async fn roundtrip(
            request: DiagnosticsRequest,
            source: Arc<dyn DiagnosticsDataSource>,
            leases: Arc<ControllerLeaseManager>,
        ) -> Result<DiagnosticsResponse> {
            let (client_stream, server_stream) = tokio::io::duplex(16 * 1024);
            let semaphore = Arc::new(Semaphore::new(1));
            let permit = semaphore.acquire_owned().await?;
            let server = tokio::spawn(handle_client(
                server_stream,
                "secret".to_string(),
                source,
                leases,
                None,
                None,
                permit,
            ));
            let response = send_request(client_stream, request).await?;
            server.await??;
            Ok(response)
        }

        let unauthorized = roundtrip(
            DiagnosticsRequest::ScratchPromote {
                auth_token: "wrong-token".to_string(),
                path: "._big ".to_string(),
            },
            source.clone(),
            leases.clone(),
        )
        .await?;
        assert!(matches!(
            unauthorized,
            DiagnosticsResponse::Error { code, .. } if code == "unauthorized"
        ));

        let promoted = roundtrip(
            DiagnosticsRequest::ScratchPromote {
                auth_token: "secret".to_string(),
                path: "._big ".to_string(),
            },
            source.clone(),
            leases.clone(),
        )
        .await?;
        match promoted {
            DiagnosticsResponse::ScratchPromote { outcome } => {
                assert_eq!(outcome.relative_path, "._big ");
                assert_eq!(outcome.promoted_inodes, 2);
            }
            other => anyhow::bail!("expected ScratchPromote response, got {other:?}"),
        }
        assert!(!vfs.is_scratch_inode(big.ino)?);
        assert!(!vfs.is_scratch_inode(file.ino)?);

        let snapshot = roundtrip(
            DiagnosticsRequest::RuntimeSnapshot {
                auth_token: "secret".to_string(),
            },
            source,
            leases.clone(),
        )
        .await?;
        match snapshot {
            DiagnosticsResponse::RuntimeSnapshot { snapshot } => {
                let auto = snapshot
                    .scratch_auto_promote
                    .expect("scratch_auto_promote snapshot");
                assert!(auto.over_limit_directories.is_empty());
            }
            other => anyhow::bail!("expected RuntimeSnapshot response, got {other:?}"),
        }

        // Read-only mount rejects scratch promotion.
        let ro_source: Arc<dyn DiagnosticsDataSource> = Arc::new(LiveMountDiagnosticsSource::new(
            fixture.core().format_info(),
            "/promotion-ro",
            fixture.cache_dir(),
            std::process::id(),
            true,
            LiveMountRuntimeFingerprint {
                bridge: "test".to_string(),
                cache_size: None,
                endpoint_override: None,
                snapshot_id: None,
                vfs_config: serde_json::Value::Null,
            },
            vfs,
        ));
        let ro_response = roundtrip(
            DiagnosticsRequest::ScratchPromote {
                auth_token: "secret".to_string(),
                path: "._big ".to_string(),
            },
            ro_source,
            leases,
        )
        .await?;
        assert!(matches!(
            ro_response,
            DiagnosticsResponse::Error { code, message }
                if code == "scratch_promote_failed" && message.contains("read-only")
        ));

        Ok::<(), anyhow::Error>(())
    })
    .expect("scratch promote IPC promotes scratch directory and updates snapshot");
}

#[tokio::test]
async fn collector_summary_server_limits_encoded_response() {
    let mut source = static_source();
    source.health.write_path.backend_tag = "x".repeat(collector::FRAME_LIMIT);
    let (client, server) = tokio::io::duplex(4096);
    let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
    let serve = handle_client(
        server,
        "fixture".into(),
        Arc::new(source),
        Arc::new(ControllerLeaseManager::default()),
        None,
        None,
        permit,
    );
    let request = send_request(
        client,
        DiagnosticsRequest::RuntimeSummary {
            auth_token: "fixture".into(),
            limit: 0,
        },
    );
    let (served, reply) = tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(serve, request)
    })
    .await
    .unwrap();
    served.unwrap();
    assert!(
        matches!(reply.unwrap(),DiagnosticsResponse::Error{code,..} if code=="response_too_large")
    );
}
#[tokio::test]
async fn collector_summary_pipeline_half_close() {
    let (client, server) = tokio::io::duplex(65536);
    let permit = Arc::new(Semaphore::new(1)).acquire_owned().await.unwrap();
    let serve = handle_client(
        server,
        "fixture".into(),
        Arc::new(static_source()),
        Arc::new(ControllerLeaseManager::default()),
        None,
        None,
        permit,
    );
    let request = async {
        let mut client = BufReader::new(client);
        client.get_mut().write_all(b"{\"type\":\"runtime_summary\",\"auth_token\":\"fixture\",\"limit\":0}\n{\"type\":\"health\",\"auth_token\":\"fixture\"}\n").await.unwrap();
        client.get_mut().shutdown().await.unwrap();
        for expected in ["runtime_summary", "health"] {
            let line = read_frame_line(&mut client, collector::FRAME_LIMIT)
                .await
                .ok()
                .unwrap()
                .unwrap();
            assert_eq!(
                serde_json::from_str::<serde_json::Value>(&line).unwrap()["type"],
                expected
            );
        }
    };
    tokio::time::timeout(Duration::from_secs(2), async {
        tokio::join!(serve, request).0.unwrap()
    })
    .await
    .unwrap();
}

#[test]
fn ipc_v6_golden_requests() {
    for golden in [
        r#"{"type":"path_status","auth_token":"fixture","path":"shot","recursive":true,"node_budget":12}"#,
        r#"{"type":"wait_synced","auth_token":"fixture","path":"shot","node_budget":12,"step_timeout":50}"#,
        r#"{"type":"wait_synced","auth_token":"fixture","token":"sample","step_timeout":5}"#,
    ] {
        let request: DiagnosticsRequest = serde_json::from_str(golden).unwrap();
        assert_eq!(serde_json::to_string(&request).unwrap(), golden);
    }
}

#[test]
fn ipc_v6_negotiation_preserves_v5_discovery_and_session() {
    let source = static_source();
    let discovery = discovery_from_source(source.session_info(), sample_discovery(5).endpoint);
    assert_eq!(discovery.protocol_version, 5);
    for (wire, version) in [
        (r#"{"type":"session_info","auth_token":"fixture"}"#, 5),
        (
            r#"{"type":"session_info","auth_token":"fixture","max_protocol_version":6}"#,
            6,
        ),
    ] {
        let response = execute_request(
            serde_json::from_str(wire).unwrap(),
            "fixture",
            &source,
            &ControllerLeaseManager::default(),
            None,
            None,
        );
        let DiagnosticsResponse::SessionInfo { session } = response else {
            panic!("session expected")
        };
        assert_eq!(session.protocol_version, version);
        assert_eq!(session.session_id, discovery.session_id);
    }
}

pub(super) fn ipc_v6_source(
    fixture: &studiofs_vfs::contract_harness::ContractVfsFixture,
) -> Arc<LiveMountDiagnosticsSource> {
    Arc::new(LiveMountDiagnosticsSource::new(
        fixture.core().format_info(),
        "/shot",
        fixture.cache_dir(),
        std::process::id(),
        false,
        LiveMountRuntimeFingerprint {
            bridge: "test".into(),
            cache_size: None,
            endpoint_override: None,
            snapshot_id: None,
            vfs_config: serde_json::Value::Null,
        },
        fixture.vfs(),
    ))
}

#[test]
fn ipc_v6_validates_before_lookup_and_preserves_vfs_results() {
    use serde_json::{Value, json};
    use studiofs_meta::schema::ROOT_INO;
    use studiofs_vfs::contract_harness::ContractVfsFixture;
    let fixture = ContractVfsFixture::new("ipc-v6-status").unwrap();
    let vfs = fixture.vfs();
    let file = vfs.create(ROOT_INO, b"file", 0, 0, 0o644).unwrap();
    let link = vfs.symlink(ROOT_INO, b"link", b"file", 0, 0).unwrap();
    let source = ipc_v6_source(&fixture);
    let exchange = |mut wire: Value| {
        if wire.get("auth_token").is_none() {
            wire["auth_token"] = json!("fixture");
        }
        let request = serde_json::from_value(wire).unwrap();
        let source = source.clone();
        let reply = fixture
            .runtime()
            .block_on(fixture.runtime().spawn_blocking(move || {
                execute_request(
                    request,
                    "fixture",
                    source.as_ref(),
                    &ControllerLeaseManager::default(),
                    None,
                    None,
                )
            }))
            .unwrap();
        serde_json::to_value(reply).unwrap()
    };
    for tag in ["path_status", "wait_synced"] {
        let bad = exchange(json!({"type":tag, "auth_token":"wrong", "path":"."}));
        assert_eq!(bad["code"], "unauthorized");
        for path in [
            "",
            "../file",
            "/file",
            "a/../../b",
            "C:\\outside",
            "\\outside",
            "bad\0name",
        ] {
            assert_eq!(
                exchange(json!({"type":tag,"path":path}))["code"],
                "invalid_path"
            );
        }
    }
    let entry = exchange(json!({"type":"path_status","path":"link"}));
    assert_eq!(entry["entries"][0]["ino"], link.ino);
    assert_eq!(
        entry["entries"][0]["status"],
        json!(vfs.inode_sync_status(link.ino))
    );
    let root = exchange(json!({"type":"path_status","path":"."}));
    assert_eq!(root["entries"].as_array().unwrap().len(), 1);
    assert_eq!(root["aggregate"]["truncated"], false);
    let tree = exchange(json!({"type":"path_status","path":".","recursive":true}));
    assert!(
        tree["entries"]
            .as_array()
            .unwrap()
            .iter()
            .any(|e| e["ino"] == file.ino)
    );
    let partial =
        exchange(json!({"type":"path_status","path":".","recursive":true,"node_budget":1}));
    assert_eq!(partial["aggregate"]["truncated"], true);
    assert_eq!(partial["aggregate"]["state"], "unknown");
    let partial =
        exchange(json!({"type":"wait_synced","path":".","node_budget":1,"step_timeout":10}));
    assert_eq!(partial["outcome"], "truncated");
    assert!(partial["token"].is_string());
    for token in [json!("missing"), partial["token"].clone()] {
        assert_eq!(
            exchange(json!({"type":"wait_synced","token":token}))["code"],
            "unknown_or_expired_token"
        );
    }
    assert_eq!(
        exchange(json!({"type":"wait_synced","path":".","token":"both"}))["code"],
        "invalid_request"
    );
    let first = exchange(json!({"type":"wait_synced","path":"file","step_timeout":10}));
    assert_eq!(first["outcome"], "progress");
    assert!(first["remaining_inodes"].is_number());
    assert!(first.get("metadata_gap").is_some());
    assert!(first["reasons"].as_array().is_some_and(|r| !r.is_empty()));
    assert_eq!(first["skipped"], 0);
    assert_eq!(first["unflushed_handles"], 0);
    let next = exchange(json!({"type":"wait_synced","token":first["token"],"step_timeout":1}));
    assert!(next["token"] == first["token"]);
    assert_eq!(next["outcome"], "progress");
}

#[cfg(unix)]
#[tokio::test]
async fn ipc_v6_legacy_peer_gets_only_v5_tags() {
    #[derive(Deserialize)]
    #[serde(tag = "type", rename_all = "snake_case")]
    enum LegacyRequest {
        SessionInfo { auth_token: String },
        Health { auth_token: String },
    }
    let mut source = static_source();
    source.session.protocol_version = 5;
    source.session.pid = std::process::id();
    let dir = mounts_dir_temp();
    let discovery = discovery_from_source(
        source.session_info(),
        endpoint_for(dir.path(), "legacy", source.session.pid),
    );
    let LocalDiagnosticsEndpoint::UnixSocket { path } = &discovery.endpoint;
    let listener = UnixListener::bind(path).unwrap();
    let server = async {
        for _ in 0..3 {
            let (stream, _) = listener.accept().await.unwrap();
            let mut stream = BufReader::new(stream);
            let mut line = String::new();
            stream.read_line(&mut line).await.unwrap();
            let response =
                match serde_json::from_str::<LegacyRequest>(&line).expect("only legacy requests") {
                    LegacyRequest::SessionInfo { auth_token } => {
                        assert!(auth_token == discovery.auth_token);
                        DiagnosticsResponse::SessionInfo {
                            session: source.session_info(),
                        }
                    }
                    LegacyRequest::Health { auth_token } => {
                        assert!(auth_token == discovery.auth_token);
                        DiagnosticsResponse::Health {
                            health: Box::new(source.health_snapshot()),
                        }
                    }
                };
            let mut frame = serde_json::to_vec(&response).unwrap();
            frame.push(b'\n');
            stream.get_mut().write_all(&frame).await.unwrap();
            assert!(stream.fill_buf().await.unwrap().is_empty());
        }
    };
    let requests = async {
        let client = LocalDiagnosticsClient::new(discovery.clone());
        client.health().await.unwrap();
        for request in [
            DiagnosticsRequest::PathStatus {
                auth_token: discovery.auth_token.clone(),
                path: Some(".".into()),
                recursive: false,
                node_budget: None,
                cursor: None,
            },
            DiagnosticsRequest::WaitSynced {
                auth_token: discovery.auth_token.clone(),
                path: Some(".".into()),
                token: None,
                node_budget: None,
                step_timeout: None,
            },
        ] {
            assert!(
                matches!(client.send(request).await, Ok(DiagnosticsResponse::Error{code,..}) if code=="unsupported")
            );
        }
    };
    tokio::time::timeout(Duration::from_secs(3), async {
        tokio::join!(server, requests)
    })
    .await
    .unwrap();
}

#[test]
fn ipc_v6_golden_replies_preserve_unknown_counts_and_typed_outcomes() {
    for golden in [
        r#"{"type":"path_status","offset":0,"entries":[],"aggregate":{"state":"unknown","truncated":true},"next_cursor":null}"#,
        r#"{"type":"wait_synced","token":"sample","outcome":"progress","remaining_inodes":1,"remaining_bytes":null,"metadata_gap":0,"skipped":2,"unflushed_handles":1,"reasons":["status_unavailable"]}"#,
        r#"{"type":"wait_synced","token":"sample","outcome":"error","remaining_inodes":1,"remaining_bytes":12,"metadata_gap":null,"skipped":0,"unflushed_handles":0,"reasons":["sync_failed"]}"#,
        r#"{"type":"wait_synced","token":"sample","outcome":"synced","remaining_inodes":0,"remaining_bytes":0,"metadata_gap":0,"skipped":0,"unflushed_handles":0,"reasons":[]}"#,
    ] {
        let reply: DiagnosticsResponse = serde_json::from_str(golden).unwrap();
        assert!(!format!("{reply:?}").contains("sample"));
        assert_eq!(serde_json::to_string(&reply).unwrap(), golden);
    }
}

#[cfg(unix)]
mod ipc_v7;

#[test]
fn tier_presentation_optional_wire() {
    for tier in [
        serde_json::Value::Null,
        serde_json::json!({"observed":"mixed","hot_bytes":0,"remote_bytes":null,"private":"secret-fixture"}),
    ] {
        let mut wire = serde_json::to_value(DiagnosticsHealthSnapshot::default()).unwrap();
        assert!(wire.get("tier").is_none());
        wire["tier"] = tier.clone();
        let h: DiagnosticsHealthSnapshot = serde_json::from_value(wire).unwrap();
        let r = DiagnosticsRuntimeSnapshot::from_health(h);
        let output = serde_json::to_value(r).unwrap();
        if tier.is_null() {
            assert!(output.get("tier").is_none());
        } else {
            assert_eq!(output["tier"]["hot_bytes"], 0);
            assert!(output["tier"]["remote_bytes"].is_null());
            assert!(output["tier"].get("private").is_none());
        }
    }
}
