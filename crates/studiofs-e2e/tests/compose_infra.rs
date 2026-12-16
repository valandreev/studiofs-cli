//! Compose infra contract tests.
//!
//! These tests validate the repository `docker/compose.e2e.yml` contract and the
//! command construction behavior of `DockerComposeStack`.
//!
//! The tests are intentionally "dry": they use in-process `CommandExecutor`
//! fakes to record and inspect the generated `CommandSpec`s rather than invoking
//! Docker on the host.

use std::cell::{Cell, RefCell};
use std::path::PathBuf;

use studiofs_e2e::infra::{
    CommandExecutor, CommandOutput, ComposeConfig, ComposeServiceControl, DockerComposeStack,
    InfraError,
};

#[test]
fn compose_file_defines_required_services_healthchecks_and_project_ports() {
    let compose = std::fs::read_to_string(repo_root().join("docker/compose.e2e.yml")).unwrap();

    for service in ["postgres:", "rustfs:", "toxiproxy:"] {
        assert!(compose.contains(service), "missing service {service}");
    }
    assert!(
        compose.contains("postgres:18-alpine"),
        "PostgreSQL image must match the planned production major version"
    );
    assert!(
        compose.contains("pg_isready"),
        "postgres healthcheck must use pg_isready"
    );
    assert!(
        compose.contains("grep -qx postgres /proc/1/comm"),
        "postgres healthcheck must wait for the post-init server process"
    );
    assert!(
        compose.contains("http://localhost:9000/health"),
        "rustfs healthcheck must probe the S3 service health endpoint"
    );
    assert!(
        compose.contains("STUDIOFS_E2E_POSTGRES_PORT")
            && compose.contains("STUDIOFS_E2E_RUSTFS_PORT")
            && compose.contains("STUDIOFS_E2E_TOXIPROXY_API_PORT"),
        "compose file must use runner-provided host port env vars"
    );
    assert!(
        compose.contains("127.0.0.1:${STUDIOFS_E2E_POSTGRES_PORT")
            && compose.contains("127.0.0.1:${STUDIOFS_E2E_RUSTFS_PORT")
            && compose.contains("127.0.0.1:${STUDIOFS_E2E_TOXIPROXY_API_PORT"),
        "compose services must bind to loopback only"
    );
    assert!(
        compose.contains("postgres-data:") && compose.contains("rustfs-data:"),
        "named volumes must be explicit so down --volumes can remove them"
    );
    assert!(
        compose.contains("rustfs/rustfs:latest"),
        "baseline E2E infra must use the latest RustFS image"
    );
    assert!(!compose.contains("rustfs/rustfs:1.0.0-alpha.94"));
    // PostgreSQL serves TLS from the runner's per-run material, with a
    // private copy of the key and the runner's pg_hba.conf.
    for required in [
        "source: ${STUDIOFS_E2E_POSTGRES_TLS_DIR:-./postgres-tls}",
        "install -o postgres -g postgres -m 0600 /tls/server.key /run/studiofs-tls/server.key",
        "exec docker-entrypoint.sh postgres",
        "-c ssl=on",
        "-c ssl_cert_file=/tls/server.pem",
        "-c ssl_key_file=/run/studiofs-tls/server.key",
        "-c ssl_ca_file=/tls/ca.pem",
        "-c hba_file=/tls/pg_hba.conf",
    ] {
        assert!(
            compose.contains(required),
            "postgres TLS wiring lacks {required}"
        );
    }
}

#[test]
fn compose_preflight_reports_baseline_image_contract() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-baseline-contract".to_string(),
        sandbox: temp.path().join("compose-baseline-contract"),
        compose_file: repo_root().join("docker/compose.e2e.yml"),
        port_range: Some("31100-31110".to_string()),
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    let images = stack.compose_images().unwrap();
    assert_eq!(
        images
            .iter()
            .map(|entry| (entry.service.as_str(), entry.image.as_str()))
            .collect::<Vec<_>>(),
        [
            ("postgres", "postgres:18-alpine"),
            ("rustfs", "rustfs/rustfs:latest"),
            ("toxiproxy", "ghcr.io/shopify/toxiproxy:2.12.0"),
            ("valkey", studiofs_e2e::infra::VALKEY_IMAGE),
        ]
    );

    let checks = stack.preflight(&RecordingExecutor::default());
    let baseline = checks
        .iter()
        .find(|check| check.name == "compose baseline contract")
        .expect("baseline contract check");

    assert!(baseline.passed, "{baseline:?}");
    assert!(baseline.detail.contains("Local First baseline"));
}

#[test]
fn compose_preflight_accepts_quoted_baseline_images() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let compose_file = temp.path().join("compose.e2e.yml");
    std::fs::write(
        &compose_file,
        r#"
services:
  postgres:
    image: "postgres:18-alpine"
  rustfs:
    image: 'rustfs/rustfs:latest'
"#,
    )
    .unwrap();
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-quoted-images".to_string(),
        sandbox: temp.path().join("compose-quoted-images"),
        compose_file,
        port_range: Some("31200-31210".to_string()),
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    let checks = stack.preflight(&RecordingExecutor::default());
    let baseline = checks
        .iter()
        .find(|check| check.name == "compose baseline contract")
        .expect("baseline contract check");

    assert!(baseline.passed, "{baseline:?}");
}

#[test]
fn compose_preflight_accepts_yaml_aliases_for_baseline_images() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let compose_file = temp.path().join("compose.e2e.yml");
    std::fs::write(
        &compose_file,
        r#"
x-images:
  postgres: &postgres-image postgres:18-alpine
  rustfs: &rustfs-image rustfs/rustfs:latest

services:
  postgres:
    image: *postgres-image
  rustfs:
    image: *rustfs-image
"#,
    )
    .unwrap();
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-aliased-images".to_string(),
        sandbox: temp.path().join("compose-aliased-images"),
        compose_file,
        port_range: Some("31300-31310".to_string()),
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    let checks = stack.preflight(&RecordingExecutor::default());
    let baseline = checks
        .iter()
        .find(|check| check.name == "compose baseline contract")
        .expect("baseline contract check");

    assert!(baseline.passed, "{baseline:?}");
}

#[test]
fn compose_images_accepts_flow_style_mappings() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let compose_file = temp.path().join("compose.e2e.yml");
    std::fs::write(
        &compose_file,
        "services: {postgres: {image: postgres:18-alpine}, rustfs: {image: rustfs/rustfs:latest}}\n",
    )
    .unwrap();
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-flow-images".to_string(),
        sandbox: temp.path().join("compose-flow-images"),
        compose_file,
        port_range: Some("31500-31510".to_string()),
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    let images = stack.compose_images().unwrap();
    assert_eq!(
        images
            .iter()
            .map(|entry| (entry.service.as_str(), entry.image.as_str()))
            .collect::<Vec<_>>(),
        [
            ("postgres", "postgres:18-alpine"),
            ("rustfs", "rustfs/rustfs:latest"),
        ]
    );
}

#[test]
fn compose_preflight_accepts_escaped_yaml_strings_for_baseline_images() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let compose_file = temp.path().join("compose.e2e.yml");
    std::fs::write(
        &compose_file,
        r#"
services:
  "postgres":
    image: "postgres:18-\u0061lpine"
  "rustfs":
    image: "rustfs/rustfs:latest"
"#,
    )
    .unwrap();
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-escaped-images".to_string(),
        sandbox: temp.path().join("compose-escaped-images"),
        compose_file,
        port_range: Some("31400-31410".to_string()),
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    let checks = stack.preflight(&RecordingExecutor::default());
    let baseline = checks
        .iter()
        .find(|check| check.name == "compose baseline contract")
        .expect("baseline contract check");

    assert!(baseline.passed, "{baseline:?}");
}

#[test]
fn compose_images_reports_invalid_yaml() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let compose_file = temp.path().join("compose.e2e.yml");
    std::fs::write(&compose_file, "services: [\n").unwrap();
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-invalid-yaml".to_string(),
        sandbox: temp.path().join("compose-invalid-yaml"),
        compose_file,
        port_range: None,
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    let error = stack.compose_images().unwrap_err();
    assert!(matches!(error, InfraError::Yaml(_)), "{error:?}");
    assert!(error.to_string().starts_with("infra YAML failed:"));
    let checks = stack.preflight(&RecordingExecutor::default());
    let baseline = checks
        .iter()
        .find(|check| check.name == "compose baseline contract")
        .expect("baseline contract check");
    assert!(!baseline.passed, "{baseline:?}");
    assert!(baseline.detail.starts_with("failed to parse compose YAML:"));
}

#[test]
fn compose_preflight_reports_missing_baseline_images() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let compose_file = temp.path().join("compose.e2e.yml");
    std::fs::write(&compose_file, "services: {}\n").unwrap();
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-missing-images".to_string(),
        sandbox: temp.path().join("compose-missing-images"),
        compose_file,
        port_range: None,
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    let checks = stack.preflight(&RecordingExecutor::default());
    let baseline = checks
        .iter()
        .find(|check| check.name == "compose baseline contract")
        .expect("baseline contract check");
    assert!(!baseline.passed, "{baseline:?}");
    assert!(baseline.detail.contains("postgres:18-alpine"));
    assert!(baseline.detail.contains("rustfs/rustfs:latest"));
}

#[test]
fn compose_stack_reports_missing_file() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let compose_file = temp.path().join("missing-compose.yml");
    let error = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-missing-file".to_string(),
        sandbox: temp.path().join("compose-missing-file"),
        compose_file: compose_file.clone(),
        port_range: None,
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap_err();

    assert!(matches!(error, InfraError::MissingComposeFile(path) if path == compose_file));
}

#[test]
fn compose_stack_allocates_project_scoped_ports_and_builds_waiting_up_command() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "Compose.Run".to_string(),
        sandbox: temp.path().join("compose-infra-run"),
        compose_file: repo_root().join("docker/compose.e2e.yml"),
        port_range: Some("31000-31010".to_string()),
        wait_timeout_secs: 90,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    assert_eq!(stack.project_name(), "studiofs-e2e-compose-run");
    assert_eq!(
        stack
            .ports()
            .iter()
            .map(|port| (port.service.as_str(), port.host_port))
            .collect::<Vec<_>>(),
        vec![
            ("postgres", 31000),
            ("rustfs", 31001),
            ("rustfs-console", 31002),
            ("toxiproxy-api", 31003),
            ("toxiproxy-meta", 31004),
        ]
    );

    let command = stack.up_command();
    assert_eq!(command.program, "docker");
    assert!(
        command
            .args
            .windows(2)
            .any(|pair| pair == ["compose", "--project-name"])
    );
    assert!(command.args.contains(&"up".to_string()));
    assert!(command.args.contains(&"--wait".to_string()));
    assert!(command.args.contains(&"--wait-timeout".to_string()));
    assert!(command.args.contains(&"90".to_string()));
    assert!(
        command
            .env
            .iter()
            .any(|(key, value)| key == "STUDIOFS_E2E_POSTGRES_PORT" && value == "31000")
    );
    assert_eq!(
        command.cwd,
        Some(repo_root().join("docker").canonicalize().unwrap())
    );
}

#[test]
fn compose_stack_lifecycle_collects_logs_and_tears_down_volumes() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-lifecycle".to_string(),
        sandbox: temp.path().join("compose-lifecycle"),
        compose_file: repo_root().join("docker/compose.e2e.yml"),
        port_range: Some("32000-32010".to_string()),
        wait_timeout_secs: 120,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();
    let executor = RecordingExecutor::default();

    stack.prepare_artifacts().unwrap();
    stack.start(&executor).unwrap();
    stack.restart(&executor).unwrap();
    stack.stop_service("postgres", &executor).unwrap();
    stack.start_service("postgres", &executor).unwrap();
    let log_path = stack.collect_logs(&executor).unwrap();
    let diagnostics = stack.collect_optional_diagnostics(&executor).unwrap();
    let postgres_state = stack
        .collect_post_scenario_postgres_state(&executor, "basic-multi-client-smoke", "passed")
        .unwrap();
    stack.stop(&executor).unwrap();
    stack.teardown(&executor).unwrap();

    assert_eq!(
        std::fs::read_to_string(log_path).unwrap(),
        "postgres ready\nrustfs ready\n"
    );
    assert_eq!(
        diagnostics,
        vec![
            "postgres metadata dump".to_string(),
            "rustfs object listing".to_string()
        ]
    );
    assert_eq!(
        std::fs::read_to_string(
            temp.path()
                .join("compose-lifecycle")
                .join("artifacts/docker/postgres-schema.sql")
        )
        .unwrap(),
        "postgres schema\n"
    );
    assert_eq!(
        std::fs::read_to_string(
            temp.path()
                .join("compose-lifecycle")
                .join("artifacts/docker/rustfs-object-listing.txt")
        )
        .unwrap(),
        "/data/studiofs-e2e/object\n"
    );
    let postgres_state_json: serde_json::Value =
        serde_json::from_slice(&std::fs::read(postgres_state).unwrap()).unwrap();
    assert_eq!(postgres_state_json["scenario"], "basic-multi-client-smoke");
    assert_eq!(postgres_state_json["scenario_status"], "passed");
    assert_eq!(postgres_state_json["volumes"][0]["name"], "projectfs");
    assert_eq!(postgres_state_json["volumes"][0]["event_count"], 3);
    let calls = executor.calls.borrow();
    assert!(calls.iter().any(|call| {
        call.args.contains(&"up".to_string()) && call.args.contains(&"--wait".to_string())
    }));
    assert!(
        calls
            .iter()
            .any(|call| call.args.contains(&"restart".to_string()))
    );
    assert!(calls.iter().any(|call| {
        call.args.contains(&"stop".to_string()) && call.args.contains(&"postgres".to_string())
    }));
    assert!(calls.iter().any(|call| {
        call.args.contains(&"stop".to_string())
            && call.args.contains(&"postgres".to_string())
            && call
                .env
                .iter()
                .any(|(key, value)| key == "STUDIOFS_E2E_POSTGRES_PORT" && value == "32000")
    }));
    assert!(calls.iter().any(|call| {
        call.args.contains(&"up".to_string())
            && call.args.contains(&"--detach".to_string())
            && call.args.contains(&"--wait".to_string())
            && call.args.contains(&"postgres".to_string())
    }));
    assert!(calls.iter().any(|call| {
        call.args.contains(&"up".to_string())
            && call.args.contains(&"--detach".to_string())
            && call.args.contains(&"--wait".to_string())
            && call.args.contains(&"postgres".to_string())
            && call
                .env
                .iter()
                .any(|(key, value)| key == "STUDIOFS_E2E_POSTGRES_PORT" && value == "32000")
    }));
    assert!(
        calls
            .iter()
            .any(|call| call.args.contains(&"stop".to_string()))
    );
    assert!(calls.iter().any(|call| {
        call.args.contains(&"down".to_string()) && call.args.contains(&"--volumes".to_string())
    }));
    assert!(
        calls
            .iter()
            .any(|call| call.args.contains(&"down".to_string()) && call.timeout.is_some()),
        "compose cleanup must be bounded so a hung docker compose down cannot hang the runner"
    );
    assert!(calls.iter().any(|call| {
        call.args.contains(&"exec".to_string())
            && call.args.contains(&"-T".to_string())
            && call.args.contains(&"postgres".to_string())
            && call.args.contains(&"pg_dump".to_string())
    }));
    assert!(calls.iter().any(|call| {
        call.args.contains(&"exec".to_string())
            && call.args.contains(&"-T".to_string())
            && call.args.contains(&"rustfs".to_string())
            && call
                .args
                .contains(&"find /data -mindepth 1 -maxdepth 8 -print | sort".to_string())
    }));
}

#[test]
fn optional_diagnostics_preserve_stdout_when_command_fails() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-diagnostic-failure".to_string(),
        sandbox: temp.path().join("compose-diagnostic-failure"),
        compose_file: repo_root().join("docker/compose.e2e.yml"),
        port_range: Some("32200-32210".to_string()),
        wait_timeout_secs: 120,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();
    let executor = FailingDiagnosticsExecutor;

    let diagnostics = stack.collect_optional_diagnostics(&executor).unwrap();

    assert_eq!(diagnostics, vec!["rustfs object listing".to_string()]);
    let artifact_dir = temp
        .path()
        .join("compose-diagnostic-failure")
        .join("artifacts/docker");
    assert_eq!(
        std::fs::read_to_string(artifact_dir.join("postgres-schema.sql")).unwrap(),
        "partial schema stdout before failure\n"
    );
    let status: serde_json::Value = serde_json::from_slice(
        &std::fs::read(artifact_dir.join("postgres-schema.status.json")).unwrap(),
    )
    .unwrap();
    assert_eq!(status["action"], "postgres metadata dump");
    assert_eq!(status["status"], 17);
    assert_eq!(status["collected"], false);
}

#[test]
fn compose_service_start_preserves_both_command_output_streams_on_failure() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-start-diagnostic-failure".to_string(),
        sandbox: temp.path().join("compose-start-diagnostic-failure"),
        compose_file: repo_root().join("docker/compose.e2e.yml"),
        port_range: Some("32300-32310".to_string()),
        wait_timeout_secs: 120,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    let error = stack
        .start_service("postgres", &StartFailureExecutor)
        .unwrap_err();

    match error {
        InfraError::CommandFailed { diagnostics, .. } => {
            assert!(diagnostics.contains("stderr: start stderr"));
            assert!(diagnostics.contains("stdout: start stdout"));
        }
        other => panic!("expected compose command failure, got {other:?}"),
    }
}

/// Docker can list a container as running after `kill`/`stop` returned, and an
/// `up` that reads that list starts nothing.
#[test]
fn compose_service_kill_and_stop_wait_until_the_service_is_not_listed_running() {
    let control = ComposeServiceControl::for_project("studiofs-e2e-stale-list".into()).unwrap();

    for action in ["kill", "stop"] {
        let executor = StaleRunningListExecutor {
            stale_listings: Cell::new(2),
            calls: RefCell::default(),
        };
        match action {
            "kill" => control.kill_service("postgres", &executor).unwrap(),
            _ => control.stop_service("postgres", &executor).unwrap(),
        }
        assert_eq!(*executor.calls.borrow(), [action, "ps", "ps", "ps"]);
    }
}

#[test]
fn compose_stack_rejects_port_ranges_smaller_than_required_service_ports() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let err = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-small-range".to_string(),
        sandbox: temp.path().join("compose-small-range"),
        compose_file: repo_root().join("docker/compose.e2e.yml"),
        port_range: Some("32000-32002".to_string()),
        wait_timeout_secs: 120,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap_err();

    match err {
        InfraError::PortRangeTooSmall {
            available, needed, ..
        } => {
            assert_eq!(available, 3);
            assert_eq!(needed, 5);
        }
        other => panic!("expected small port range error, got {other:?}"),
    }

    let valkey_err = DockerComposeStack::new(
        ComposeConfig {
            run_id: "compose-small-valkey-range".to_string(),
            sandbox: temp.path().join("compose-small-valkey-range"),
            compose_file: repo_root().join("docker/compose.e2e.yml"),
            port_range: Some("32000-32004".to_string()),
            wait_timeout_secs: 120,
            meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
        }
        .with_meta_backend(studiofs_e2e::infra::MetaBackend::Valkey),
    )
    .unwrap_err();
    match valkey_err {
        InfraError::PortRangeTooSmall {
            available, needed, ..
        } => {
            assert_eq!(available, 5);
            assert_eq!(needed, 7);
        }
        other => panic!("expected small valkey port range error, got {other:?}"),
    }
}

#[test]
fn compose_stack_accepts_whitespace_around_port_range_bounds() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let stack = DockerComposeStack::new(ComposeConfig {
        run_id: "compose-whitespace-range".to_string(),
        sandbox: temp.path().join("compose-whitespace-range"),
        compose_file: repo_root().join("docker/compose.e2e.yml"),
        port_range: Some(" 32100 - 32110 ".to_string()),
        wait_timeout_secs: 120,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    })
    .unwrap();

    assert_eq!(stack.ports()[0].host_port, 32100);
    assert_eq!(stack.ports()[3].host_port, 32103);
}

#[test]
fn valkey_stack_enables_its_compose_profile_and_requires_the_pinned_image() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let stack = DockerComposeStack::new(
        ComposeConfig {
            run_id: "compose-valkey".to_string(),
            sandbox: temp.path().join("compose-valkey"),
            compose_file: repo_root().join("docker/compose.e2e.yml"),
            port_range: Some("32400-32410".to_string()),
            wait_timeout_secs: 90,
            meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
        }
        .with_meta_backend(studiofs_e2e::infra::MetaBackend::Valkey),
    )
    .unwrap();

    let command = stack.up_command();
    assert!(
        command
            .env
            .contains(&("COMPOSE_PROFILES".to_string(), "valkey".to_string())),
        "{:?}",
        command.env
    );
    assert!(
        command
            .env
            .contains(&("STUDIOFS_E2E_VALKEY_PORT".to_string(), "32405".to_string()))
    );
    assert!(command.env.contains(&(
        "STUDIOFS_E2E_VALKEY_TLS_PORT".to_string(),
        "32406".to_string()
    )));
    // The TLS listener mounts a fresh per-run CA and server certificate.
    let tls_dir = temp.path().join("compose-valkey").join("valkey-tls");
    assert!(command.env.contains(&(
        "STUDIOFS_E2E_VALKEY_TLS_DIR".to_string(),
        tls_dir.display().to_string()
    )));
    stack.prepare_artifacts().unwrap();
    // PostgreSQL and Valkey share one run CA, so one STUDIOFS_TLS_CA_FILE trusts both.
    let postgres_tls_dir = temp.path().join("compose-valkey").join("postgres-tls");
    for file in ["ca.pem", "server.pem", "server.key"] {
        let pem = std::fs::read_to_string(tls_dir.join(file)).unwrap();
        assert!(pem.starts_with("-----BEGIN "), "{file}");
        assert_eq!(
            pem,
            std::fs::read_to_string(postgres_tls_dir.join(file)).unwrap(),
            "{file}"
        );
    }
    let checks = stack.preflight(&RecordingExecutor::default());
    let baseline = checks
        .iter()
        .find(|check| check.name == "compose baseline contract")
        .expect("baseline contract check");
    assert!(baseline.passed, "{baseline:?}");

    // Teardown deletes both private keys, so the uploaded run root holds none.
    stack.teardown(&RecordingExecutor::default()).unwrap();
    for dir in [&tls_dir, &postgres_tls_dir] {
        assert!(!dir.join("server.key").exists(), "{}", dir.display());
        assert!(dir.join("ca.pem").exists(), "{}", dir.display());
    }
    // A key that cannot be removed does not stop the other removal; both are reported.
    for dir in [&tls_dir, &postgres_tls_dir] {
        std::fs::create_dir(dir.join("server.key")).unwrap();
    }
    let error = stack
        .teardown(&RecordingExecutor::default())
        .unwrap_err()
        .to_string();
    for dir in [&tls_dir, &postgres_tls_dir] {
        assert!(
            error.contains(&dir.join("server.key").display().to_string()),
            "{error}"
        );
    }

    // A compose file without the pinned Valkey image fails the Valkey contract
    // but still satisfies the PostgreSQL baseline.
    let compose_file = temp.path().join("compose.no-valkey.yml");
    std::fs::write(
        &compose_file,
        "services: {postgres: {image: postgres:18-alpine}, rustfs: {image: rustfs/rustfs:latest}, valkey: {image: valkey/valkey:9.2.1}}\n",
    )
    .unwrap();
    for (backend, passes) in [
        (studiofs_e2e::infra::MetaBackend::Postgres, true),
        (studiofs_e2e::infra::MetaBackend::Valkey, false),
    ] {
        let stack = DockerComposeStack::new(ComposeConfig {
            run_id: "compose-unpinned-valkey".to_string(),
            sandbox: temp.path().join("compose-unpinned-valkey"),
            compose_file: compose_file.clone(),
            port_range: Some("32500-32510".to_string()),
            wait_timeout_secs: 90,
            meta_backend: backend,
        })
        .unwrap();
        let checks = stack.preflight(&RecordingExecutor::default());
        let baseline = checks
            .iter()
            .find(|check| check.name == "compose baseline contract")
            .expect("baseline contract check");
        assert_eq!(baseline.passed, passes, "{backend}: {baseline:?}");
    }
}

#[test]
fn postgres_stack_mounts_fresh_tls_material_and_a_tls_only_hba() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let sandbox = temp.path().join("compose-pg-tls");
    let stack =
        DockerComposeStack::new(ComposeConfig::for_run("compose-pg-tls", &sandbox, None)).unwrap();
    let tls_dir = sandbox.join("postgres-tls");
    assert!(stack.up_command().env.contains(&(
        "STUDIOFS_E2E_POSTGRES_TLS_DIR".to_string(),
        tls_dir.display().to_string()
    )));

    stack.prepare_artifacts().unwrap();
    let first_ca = std::fs::read_to_string(tls_dir.join("ca.pem")).unwrap();
    assert!(first_ca.starts_with("-----BEGIN CERTIFICATE-----"));
    assert!(
        std::fs::read_to_string(tls_dir.join("server.key"))
            .unwrap()
            .starts_with("-----BEGIN PRIVATE KEY-----")
    );
    // TCP clients match only `hostssl`: a cleartext client is refused.
    assert_eq!(
        std::fs::read_to_string(tls_dir.join("pg_hba.conf")).unwrap(),
        "local all all trust
hostssl all all all scram-sha-256
"
    );
    // Each preparation generates a new CA; nothing is reused between runs.
    stack.prepare_artifacts().unwrap();
    assert_ne!(
        first_ca,
        std::fs::read_to_string(tls_dir.join("ca.pem")).unwrap()
    );

    // A run with released binaries also accepts cleartext TCP clients.
    let legacy_sandbox = temp.path().join("compose-pg-legacy");
    DockerComposeStack::new(ComposeConfig::for_run(
        "compose-pg-legacy",
        &legacy_sandbox,
        None,
    ))
    .unwrap()
    .with_postgres_cleartext(true)
    .prepare_artifacts()
    .unwrap();
    let hba =
        std::fs::read_to_string(legacy_sandbox.join("postgres-tls").join("pg_hba.conf")).unwrap();
    assert!(
        hba.contains(
            "hostssl all all all scram-sha-256
"
        ),
        "{hba}"
    );
    assert!(
        hba.contains(
            "hostnossl all all all scram-sha-256
"
        ),
        "{hba}"
    );
}

#[test]
fn postgres_stack_does_not_enable_the_valkey_profile_or_probe_valkey_port() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let stack = DockerComposeStack::new(ComposeConfig::for_run(
        "compose-pg-profile",
        &temp.path().join("compose-pg-profile"),
        None,
    ))
    .unwrap();
    assert!(
        stack
            .up_command()
            .env
            .iter()
            .all(|(name, _)| name != "COMPOSE_PROFILES")
    );
    assert!(
        stack
            .ports()
            .iter()
            .all(|port| port.service != studiofs_e2e::infra::VALKEY_SERVICE_NAME)
    );
    // A PostgreSQL run must pass preflight even when Valkey's default host port
    // (26379) is occupied, because the Valkey profile is disabled.
    let executor = RejectPortExecutor {
        blocked_port: 26_379,
    };
    let checks = stack.preflight(&executor);
    assert!(
        checks.iter().all(|check| check.passed),
        "postgres preflight probed unused valkey port: {checks:?}"
    );
    // A 5-port custom range is sufficient for PostgreSQL runs.
    let five_port_stack = DockerComposeStack::new(ComposeConfig::for_run(
        "compose-pg-five-ports",
        &temp.path().join("compose-pg-five-ports"),
        Some("32600-32604".to_string()),
    ))
    .unwrap();
    assert_eq!(five_port_stack.ports().len(), 5);

    // Port 0 is ephemeral rather than a fixed host port and must be rejected.
    let zero_port_err = DockerComposeStack::new(ComposeConfig::for_run(
        "compose-pg-zero-port",
        &temp.path().join("compose-pg-zero-port"),
        Some("0-4".to_string()),
    ))
    .unwrap_err();
    assert!(
        matches!(zero_port_err, InfraError::InvalidPortRange(ref range) if range == "0-4"),
        "expected InvalidPortRange for 0-4, got {zero_port_err:?}"
    );
}

struct RejectPortExecutor {
    blocked_port: u16,
}

impl CommandExecutor for RejectPortExecutor {
    fn run(&self, _command: &studiofs_e2e::infra::CommandSpec) -> std::io::Result<CommandOutput> {
        Ok(CommandOutput {
            status: 0,
            stdout: "ok\n".to_string(),
            stderr: String::new(),
        })
    }

    fn probe_port(&self, _host: &str, port: u16) -> std::io::Result<()> {
        if port == self.blocked_port {
            Err(std::io::Error::new(
                std::io::ErrorKind::AddrInUse,
                format!("port {port} occupied"),
            ))
        } else {
            Ok(())
        }
    }
}

#[derive(Default)]
/// A `CommandExecutor` that records every call for later assertions in tests.
struct RecordingExecutor {
    /// Captured invocations in call order.
    calls: RefCell<Vec<studiofs_e2e::infra::CommandSpec>>,
}

impl CommandExecutor for RecordingExecutor {
    fn run(&self, command: &studiofs_e2e::infra::CommandSpec) -> std::io::Result<CommandOutput> {
        self.calls.borrow_mut().push(command.clone());
        let stdout = if command.args.contains(&"pg_dump".to_string()) {
            "postgres schema\n"
        } else if command.args.contains(&"psql".to_string()) {
            r#"[{"vol":1,"name":"projectfs","uuid":"vol-uuid","metadata_version":2,"event_count":3,"max_seq_id":3,"last_event_created_at":"2026-05-18T00:00:00Z"}]"#
        } else if command
            .args
            .contains(&"find /data -mindepth 1 -maxdepth 8 -print | sort".to_string())
        {
            "/data/studiofs-e2e/object\n"
        } else if command.args.contains(&"ps".to_string()) {
            ""
        } else {
            "postgres ready\nrustfs ready\n"
        };
        Ok(CommandOutput {
            status: 0,
            stdout: stdout.to_string(),
            stderr: String::new(),
        })
    }
}

/// A `CommandExecutor` that forces `pg_dump` to fail while still returning a
/// partial stdout payload, for exercising optional diagnostics behavior.
struct FailingDiagnosticsExecutor;

impl CommandExecutor for FailingDiagnosticsExecutor {
    fn run(&self, command: &studiofs_e2e::infra::CommandSpec) -> std::io::Result<CommandOutput> {
        if command.args.contains(&"pg_dump".to_string()) {
            return Ok(CommandOutput {
                status: 17,
                stdout: "partial schema stdout before failure\n".to_string(),
                stderr: "pg_dump failed\n".to_string(),
            });
        }
        Ok(CommandOutput {
            status: 0,
            stdout: "/data/studiofs-e2e/object\n".to_string(),
            stderr: String::new(),
        })
    }
}

/// Lists the service as running for the first `stale_listings` `ps` calls.
struct StaleRunningListExecutor {
    stale_listings: Cell<usize>,
    calls: RefCell<Vec<&'static str>>,
}

impl CommandExecutor for StaleRunningListExecutor {
    fn run(&self, command: &studiofs_e2e::infra::CommandSpec) -> std::io::Result<CommandOutput> {
        let action = ["kill", "stop", "ps"]
            .into_iter()
            .find(|action| command.args.iter().any(|arg| arg == action))
            .expect("only kill, stop and ps are expected");
        self.calls.borrow_mut().push(action);
        let mut stdout = String::new();
        if action == "ps" && self.stale_listings.get() > 0 {
            self.stale_listings.set(self.stale_listings.get() - 1);
            stdout.push_str("0123456789ab\n");
        }
        Ok(CommandOutput {
            status: 0,
            stdout,
            stderr: String::new(),
        })
    }
}

struct StartFailureExecutor;

impl CommandExecutor for StartFailureExecutor {
    fn run(&self, command: &studiofs_e2e::infra::CommandSpec) -> std::io::Result<CommandOutput> {
        assert!(command.args.contains(&"up".to_string()));
        Ok(CommandOutput {
            status: 17,
            stdout: "start stdout".to_string(),
            stderr: "start stderr".to_string(),
        })
    }
}

/// Returns the workspace repository root (two ancestors above `studiofs-e2e`).
fn repo_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .ancestors()
        .nth(2)
        .unwrap()
        .to_path_buf()
}
