use super::*;

#[test]
fn crash_restart_recovery_runs_both_modes_reuses_client_root_and_converges() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-1");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let original_client_root = clients[0].client_root.clone();
    let mut driver =
        RecordingCrashRestartDriver::new(clients).publish_current_file_before_convergence();
    driver.lose_unfsynced_write = true;
    let context = ScenarioContext {
        run_id: "run-1".to_string(),
        seed: 327,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let summary = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap();

    assert_eq!(summary.bootstrap.init_client, "client-a");
    assert_eq!(summary.modes.len(), 2);
    assert_eq!(
        summary.modes[0].mode,
        CrashRestartMode::BeforeRemotePublicationCompletes
    );
    assert_eq!(
        summary.modes[1].mode,
        CrashRestartMode::AfterLocalDurabilityBoundary
    );
    assert!(summary.modes.iter().all(|mode| {
        mode.restart_client_root == original_client_root.display().to_string()
            && mode.local_read_checksum_sha256 == mode.final_checksum_sha256
            && mode.final_validator.converged
    }));
    assert!(summary.modes[0].peer_visible_before_convergence.is_none());
    assert!(summary.modes[1].peer_visible_before_convergence.is_none());
    assert_eq!(
        driver.actions.borrow().as_slice(),
        [
            "bootstrap",
            "mount_all",
            "snapshot_online",
            &format!("{RUSTFS_SERVICE_NAME}_stop"),
            &format!("{POSTGRES_SERVICE_NAME}_stop"),
            "snapshot_offline",
            "force_kill_client-a",
            "remount_client-a",
            "snapshot_offline",
            &format!("{RUSTFS_SERVICE_NAME}_start"),
            &format!("{POSTGRES_SERVICE_NAME}_start"),
            "snapshot_online",
            "force_kill_client-a",
            "remount_client-a",
            "unmount_all",
        ]
    );

    let summary_json: serde_json::Value = serde_json::from_slice(
        &std::fs::read(
            context
                .scenario_dir
                .join("crash-restart-recovery-summary.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(summary_json["modes"].as_array().unwrap().len(), 2);
    let pre_fsync: serde_json::Value = serde_json::from_slice(
        &std::fs::read(
            context
                .scenario_dir
                .join("validation-after-local-durability-boundary/before-fsync-observation.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(pre_fsync["operation"], "write_and_close_without_fsync");
    assert!(pre_fsync["recovered_checksum_sha256"].is_null());
    assert!(pre_fsync["read_error"].is_null());
    let operations_log =
        std::fs::read_to_string(context.scenario_dir.join("operations.ndjson")).unwrap();
    assert!(operations_log.contains("after_local_durability_boundary"));
    assert!(operations_log.contains("before_remote_publication_completes"));
}

#[test]
fn crash_restart_rejects_peer_visible_while_services_are_offline() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-peer-visible");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver = RecordingCrashRestartDriver::new(clients).publish_current_file_on_remount();
    let context = ScenarioContext {
        run_id: "run-peer-visible".to_string(),
        seed: 327,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let error = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(
        error
            .to_string()
            .contains("unexpected offline namespace entry")
    );
    assert!(driver.actions.borrow().ends_with(&[
        format!("{RUSTFS_SERVICE_NAME}_start"),
        format!("{POSTGRES_SERVICE_NAME}_start"),
        "unmount_all".to_string()
    ]));
}

#[test]
fn crash_restart_before_convergence_publish_reports_missing_source() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-missing-source");
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver =
        RecordingCrashRestartDriver::new(clients).publish_current_file_before_convergence();

    let err = driver
        .before_peer_convergence_wait(CRASH_RESTART_CLIENT_NAMES[0], "missing.txt")
        .unwrap_err();

    assert!(matches!(
        err,
        ScenarioError::Io(error) if error.kind() == std::io::ErrorKind::NotFound
    ));
}

#[test]
fn crash_restart_rejects_corruption_even_when_peer_matches() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-recovered-writer");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver = RecordingCrashRestartDriver::new(clients)
        .corrupt_local_on_remount()
        .publish_current_file_on_remount();
    let context = ScenarioContext {
        run_id: "run-recovered-writer".to_string(),
        seed: 404,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let error = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(error.to_string().contains("recovered writer"), "{error}");
}

#[test]
fn crash_restart_before_publication_requires_final_peer_convergence() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-before-publication-writer-only");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    std::fs::create_dir_all(&scenario_dir).unwrap();
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver =
        RecordingCrashRestartDriver::new(clients.clone()).publish_current_file_before_convergence();
    let context = ScenarioContext {
        run_id: "run-before-publication-writer-only".to_string(),
        seed: 405,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let summary = run_crash_restart_mode(
        &context,
        &mut driver,
        &clients,
        CrashRestartMode::BeforeRemotePublicationCompletes,
        CRASH_RESTART_BEFORE_PUBLICATION_FILE_NAME,
        b"writer-only before publication\n",
        Duration::from_millis(100),
        Duration::from_millis(10),
    )
    .unwrap();

    assert_eq!(
        summary.final_validator.compared_clients,
        CRASH_RESTART_CLIENT_NAMES
            .iter()
            .copied()
            .map(str::to_string)
            .collect::<Vec<_>>()
    );
    assert_eq!(
        summary.local_read_checksum_sha256,
        summary.final_checksum_sha256
    );
}

#[test]
fn crash_restart_before_publication_fails_when_recovered_state_never_converges() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-before-publication-missing-peer");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    std::fs::create_dir_all(&scenario_dir).unwrap();
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver = RecordingCrashRestartDriver::new(clients.clone());
    let context = ScenarioContext {
        run_id: "run-before-publication-missing-peer".to_string(),
        seed: 405,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let err = run_crash_restart_mode(
        &context,
        &mut driver,
        &clients,
        CrashRestartMode::BeforeRemotePublicationCompletes,
        CRASH_RESTART_BEFORE_PUBLICATION_FILE_NAME,
        b"writer-only before publication\n",
        Duration::from_millis(100),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(matches!(
        err,
        ScenarioError::CrashRestartPeerConvergenceFailed { .. }
    ));
}

#[test]
fn crash_restart_reports_peer_convergence_failure_when_writer_state_is_not_published() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-1");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver = RecordingCrashRestartDriver::new(clients);
    let context = ScenarioContext {
        run_id: "run-1".to_string(),
        seed: 327,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let err = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_millis(100),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(matches!(
        err,
        ScenarioError::CrashRestartPeerConvergenceFailed { .. }
    ));
}

#[test]
fn crash_restart_fails_when_writer_loses_acknowledged_payload() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-unrecoverable");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver = RecordingCrashRestartDriver::new(clients).remove_local_on_remount();
    let context = ScenarioContext {
        run_id: "run-unrecoverable".to_string(),
        seed: 404,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let error = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_millis(100),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(error.to_string().contains("recovered writer"), "{error}");
}

#[test]
fn crash_restart_rejects_wrong_payload_even_when_trees_converge() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-1");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver =
        RecordingCrashRestartDriver::new(clients).corrupt_converged_payload_after_remount();
    driver.lose_unfsynced_write = true;
    let context = ScenarioContext {
        run_id: "run-1".to_string(),
        seed: 327,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let error = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(error.to_string().contains("final peer"), "{error}");
}

#[test]
fn crash_restart_convergence_includes_every_available_client() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-1");
    let scenario_dir = sandbox
        .join("artifacts")
        .join("scenarios")
        .join(MOUNTED_CLIENT_CRASH_RESTART_RECOVERY);
    let client_names = ["client-a", "client-b", "client-c"];
    let clients = client_names
        .iter()
        .copied()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver =
        RecordingCrashRestartDriver::new(clients).publish_current_file_before_convergence();
    let context = ScenarioContext {
        run_id: "run-1".to_string(),
        seed: 327,
        sandbox,
        scenario_dir,
        client_controller_config: None,
    };

    let summary = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap();

    assert_eq!(
        summary.modes[0].final_validator.compared_clients,
        client_names
            .iter()
            .map(|name| (*name).to_string())
            .collect::<Vec<_>>()
    );
    assert_eq!(
        summary.modes[1].final_validator.compared_clients,
        client_names
            .iter()
            .map(|name| (*name).to_string())
            .collect::<Vec<_>>()
    );
}

#[test]
fn crash_restart_rejects_changed_replayed_upload_accounting() {
    assert_crash_restart_accounting_failure(
        |driver| driver.change_replayed_upload_bytes = true,
        "offline-after-remount: client-a did not reach expected upload state",
        "offline-after-remount",
    );
}

#[test]
fn crash_restart_rejects_duplicate_upload_completion() {
    assert_crash_restart_accounting_failure(
        |driver| driver.duplicate_replayed_upload_completion = true,
        "publication accounting did not settle the recovered uploads",
        "after-convergence",
    );
}

fn assert_crash_restart_accounting_failure(
    fault: impl FnOnce(&mut RecordingCrashRestartDriver),
    expected_error: &str,
    evidence_phase: &str,
) {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-changed-upload-accounting");
    let context = ScenarioContext {
        run_id: "run-changed-upload-accounting".to_string(),
        seed: 1141,
        scenario_dir: sandbox.join("artifacts"),
        sandbox: sandbox.clone(),
        client_controller_config: None,
    };
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let mut driver =
        RecordingCrashRestartDriver::new(clients.clone()).publish_current_file_before_convergence();
    fault(&mut driver);

    let error = run_crash_restart_mode(
        &context,
        &mut driver,
        &clients,
        CrashRestartMode::BeforeRemotePublicationCompletes,
        CRASH_RESTART_BEFORE_PUBLICATION_FILE_NAME,
        b"durable unpublished bytes",
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(error.to_string().contains(expected_error), "{error}");
    assert!(
        context
            .scenario_dir
            .join(format!(
                "validation-before-remote-publication-completes/{evidence_phase}-runtime.json"
            ))
            .is_file()
    );
}

#[test]
fn crash_restart_restores_both_services_after_offline_remount_failure() {
    let (context, mut driver, _temp) = crash_restart_fault_fixture();
    driver.offline_remount_fails = true;

    let error = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(
        error
            .to_string()
            .contains("injected offline remount failure")
    );
    assert!(driver.actions.borrow().ends_with(&[
        format!("{RUSTFS_SERVICE_NAME}_start"),
        format!("{POSTGRES_SERVICE_NAME}_start"),
        "unmount_all".to_string(),
    ]));
}

#[test]
fn crash_restart_restores_rustfs_after_postgres_stop_failure() {
    let (context, mut driver, _temp) = crash_restart_fault_fixture();
    driver.postgres_stop_fails = true;

    let error = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(
        error
            .to_string()
            .contains("injected PostgreSQL stop failure")
    );
    assert!(driver.actions.borrow().ends_with(&[
        format!("{RUSTFS_SERVICE_NAME}_stop"),
        format!("{POSTGRES_SERVICE_NAME}_stop"),
        format!("{RUSTFS_SERVICE_NAME}_start"),
        format!("{POSTGRES_SERVICE_NAME}_start"),
        "unmount_all".to_string(),
    ]));
}

#[test]
fn crash_restart_reports_primary_and_all_service_restore_errors() {
    let (context, mut driver, _temp) = crash_restart_fault_fixture();
    driver.offline_remount_fails = true;
    driver.publication_start_fails = true;

    let error = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap_err();

    let ScenarioError::CrashRestartRestoreAfterFailure { primary, restore } = error else {
        panic!("expected recovery and restore errors, got {error}");
    };
    assert!(primary.contains("injected offline remount failure"));
    assert!(restore.contains(&format!("{RUSTFS_SERVICE_NAME}:")));
    assert!(restore.contains(&format!("{POSTGRES_SERVICE_NAME}:")));
    assert_eq!(driver.actions.borrow().last().unwrap(), "unmount_all");
}

#[test]
fn crash_restart_rejects_missing_pending_object_before_kill() {
    let (context, mut driver, _temp) = crash_restart_fault_fixture();
    driver.drop_pending_object = true;

    let error = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_millis(200),
        Duration::from_millis(10),
    )
    .unwrap_err();

    assert!(error.to_string().contains("before-kill"), "{error}");
    let snapshot: serde_json::Value = serde_json::from_slice(
        &std::fs::read(
            context
                .scenario_dir
                .join("validation-before-remote-publication-completes/before-kill-runtime.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert_eq!(snapshot["upload"]["pending_uploads"], 1);
    assert!(
        !driver
            .actions
            .borrow()
            .iter()
            .any(|action| action.starts_with("force_kill"))
    );
}

#[test]
fn crash_restart_records_unfsynced_read_error_without_failing_convergence() {
    let (context, mut driver, _temp) = crash_restart_fault_fixture();
    driver.unreadable_unfsynced_write = true;

    let summary = run_crash_restart_with_driver(
        &context,
        &mut driver,
        Duration::from_secs(1),
        Duration::from_millis(10),
    )
    .unwrap();

    assert!(
        summary
            .modes
            .iter()
            .all(|mode| mode.final_validator.converged)
    );
    let observation: serde_json::Value = serde_json::from_slice(
        &std::fs::read(
            context
                .scenario_dir
                .join("validation-after-local-durability-boundary/before-fsync-observation.json"),
        )
        .unwrap(),
    )
    .unwrap();
    assert!(observation["read_error"].is_string());
    assert!(observation["recovered_checksum_sha256"].is_null());
}

fn crash_restart_fault_fixture() -> (
    ScenarioContext,
    RecordingCrashRestartDriver,
    tempfile::TempDir,
) {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("run-crash-restart-fault");
    let clients = CRASH_RESTART_CLIENT_NAMES
        .iter()
        .map(|name| {
            let mount = temp.path().join("mounts").join(name);
            std::fs::create_dir_all(&mount).unwrap();
            client_spec_for(&sandbox, "projectfs", name, mount)
        })
        .collect::<Vec<_>>();
    let context = ScenarioContext {
        run_id: "run-crash-restart-fault".to_string(),
        seed: 1141,
        scenario_dir: sandbox.join("artifacts"),
        sandbox,
        client_controller_config: None,
    };
    let driver =
        RecordingCrashRestartDriver::new(clients).publish_current_file_before_convergence();
    (context, driver, temp)
}
