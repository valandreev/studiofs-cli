//! Runner contract and CLI surface tests for `studiofs-e2e`.
//!
//! These tests are intentionally "contract shaped":
//! - They lock down the public CLI entrypoints and parsing behavior.
//! - They pin scenario list ordering/numbering used by promotion gates.
//! - They assert runner artifact layout and reporting invariants (sandbox files, report links).
//! - They verify runner safety checks (e.g., rejecting path traversal run IDs).
//! - They ensure key documentation phrases remain present in the runner contract docs.

use std::fs;
use std::path::{Path, PathBuf};

use clap::Parser as _;
use serde_json::Value;
use studiofs_e2e::baseline_gate;
use studiofs_e2e::cli::{BaselineGateArgs, CleanArgs, Cli, Commands, RunArgs};
use studiofs_e2e::infra::InfraMode;
use studiofs_e2e::runner::{
    CleanRequest, PlatformSelection, RetentionPolicy, RunRequest, RunStatus, RunnerError,
    ScenarioStatus,
};

#[test]
fn cli_parses_required_runner_entrypoints() {
    let list = Cli::try_parse_from(["studiofs-e2e", "list"]).unwrap();
    assert!(matches!(list.command, Commands::List));

    let run = Cli::try_parse_from([
        "studiofs-e2e",
        "run",
        "basic-multi-client-smoke",
        "--run-id",
        "runner-cli-test",
        "--seed",
        "42",
    ])
    .unwrap();
    match run.command {
        Commands::Run(RunArgs {
            scenario,
            run_id,
            seed,
            platform,
            ..
        }) => {
            assert_eq!(scenario, Some("basic-multi-client-smoke".to_string()));
            assert_eq!(run_id, Some("runner-cli-test".to_string()));
            assert_eq!(seed, 42);
            assert_eq!(platform, PlatformSelection::Auto);
        }
        other => panic!("expected run command, got {other:?}"),
    }

    let clean = Cli::try_parse_from(["studiofs-e2e", "clean"]).unwrap();
    assert!(matches!(clean.command, Commands::Clean(CleanArgs { .. })));
}

#[test]
fn cli_parses_local_first_baseline_gate() {
    let gate = Cli::try_parse_from([
        "studiofs-e2e",
        "local-first-baseline-gate",
        "--studiofs-bin",
        "target/debug/studiofs.exe",
        "--run-id-prefix",
        "mounted-baseline",
        "--iterations",
        "2",
        "--seed",
        "405",
        "--port-range",
        "29700-29800",
    ])
    .unwrap();

    match gate.command {
        Commands::LocalFirstBaselineGate(BaselineGateArgs {
            studiofs_bin,
            run_id_prefix,
            iterations,
            seed,
            platform,
            port_range,
            ..
        }) => {
            assert_eq!(studiofs_bin, PathBuf::from("target/debug/studiofs.exe"));
            assert_eq!(run_id_prefix, "mounted-baseline");
            assert_eq!(iterations, 2);
            assert_eq!(seed, 405);
            assert_eq!(platform, PlatformSelection::WindowsWinfsp);
            assert_eq!(port_range.as_deref(), Some("29700-29800"));
        }
        other => panic!("expected local-first-baseline-gate command, got {other:?}"),
    }
}

#[test]
fn list_scenario_line_omits_slug_name() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let line = studiofs_e2e::cli::format_scenario_list_line(0, &scenarios[0]);

    assert_eq!(line, "1\tmounted multi-client smoke scenario");
    assert!(!line.contains("basic-multi-client-smoke"));
}

#[test]
fn run_scenario_selection_expands_numeric_ranges() {
    let cli = Cli::try_parse_from(["studiofs-e2e", "run", "--scenario", "1-3"]).unwrap();
    let Commands::Run(args) = cli.command else {
        panic!("expected run command");
    };

    assert_eq!(args.scenario_names(), scenario_names_by_index(&[1, 2, 3]));
}

#[test]
fn snapshot_registration_preserves_numbered_scenarios() {
    let cli = Cli::try_parse_from(["studiofs-e2e", "run", "--scenario", "25-28"]).unwrap();
    let Commands::Run(args) = cli.command else {
        panic!("expected run command");
    };
    assert_eq!(
        args.scenario_names(),
        [
            "snapshot-manual-recovery",
            "snapshot-materializer-takeover",
            "mounted-worker-concurrency",
            "mounted-concurrent-mkdir-merge-convergence",
        ]
    );
}

#[test]
fn run_scenario_selection_expands_comma_separated_numbers() {
    let cli = Cli::try_parse_from(["studiofs-e2e", "run", "--scenario", "2,5,10"]).unwrap();
    let Commands::Run(args) = cli.command else {
        panic!("expected run command");
    };

    assert_eq!(args.scenario_names(), scenario_names_by_index(&[2, 5, 10]));
}

#[test]
fn run_scenario_selection_expands_release_gate() {
    let cli = Cli::try_parse_from(["studiofs-e2e", "run", "--scenario", "release-gate"]).unwrap();
    let Commands::Run(args) = cli.command else {
        panic!("expected run command");
    };

    let names = args.scenario_names();
    assert_eq!(names, studiofs_e2e::scenario::release_gate_scenarios());
    assert!(names.contains(&"basic-multi-client-smoke".to_string()));
    assert!(!names.contains(&"mounted-forward-compat-matrix".to_string()));
}

/// Registered scenarios deliberately left out of the full mounted gate.
/// The gate runs on Linux, while `mounted-macos-mmap-exec` covers macFUSE page-ins;
/// `published-volume-fixture-capture` needs a published release binary.
const FULL_E2E_OPT_IN_SCENARIOS: &[&str] = &[
    // Requires debug builds with irreversible fixture activation.
    "mounted-byos",
    "mounted-macos-mmap-exec",
    "janitor-live-benchmark",
    "published-volume-fixture-capture",
    "mounted-forward-compat-matrix",
    // The Linux E2E workflow provisions no Redis-compatible server.
    "redis-multi-client-smoke",
    "redis-transport-failure-handling",
    "mounted-metadata-access-revocation-valkey",
    // Both require a debug policy clock and a separate 0.2.8 writer.
    "snapshot-valkey-daily",
    "snapshot-valkey-mixed",
    "snapshot-tzdb-old-first",
    "snapshot-tzdb-new-first",
];

#[test]
fn snapshot_valkey_scenarios_are_individually_selectable() {
    for name in ["snapshot-valkey-daily", "snapshot-valkey-mixed"] {
        let cli =
            Cli::try_parse_from(["studiofs-e2e", "run", name, "--meta-backend", "valkey"]).unwrap();
        let Commands::Run(args) = cli.command else {
            panic!("expected run command");
        };
        assert_eq!(args.scenario_names(), [name]);
    }
}

#[test]
fn full_e2e_selects_every_registered_scenario() {
    let workflow = fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows/linux-e2e.yml"),
    )
    .unwrap();
    let full_job = workflow
        .split_once(r#"if [[ "${E2E_TARGET}" == "full" ]]; then"#)
        .expect("full E2E target branch must exist")
        .1;
    let tokens = full_job.split_whitespace().collect::<Vec<_>>();
    let mut argv = vec!["studiofs-e2e", "run"];
    for pair in tokens.windows(2).filter(|pair| pair[0] == "--scenario") {
        argv.extend(["--scenario", pair[1]]);
    }
    let cli = Cli::try_parse_from(argv).unwrap();
    let Commands::Run(args) = cli.command else {
        panic!("expected run command");
    };
    let mut selected = args.scenario_names();
    selected.sort();

    let mut expected = studiofs_e2e::scenario::available_scenarios()
        .iter()
        .map(|scenario| scenario.name.to_string())
        .filter(|name| !FULL_E2E_OPT_IN_SCENARIOS.contains(&name.as_str()))
        .collect::<Vec<_>>();
    expected.sort();

    assert_eq!(
        selected, expected,
        "the full E2E target must select each registered scenario exactly once, except the opt-in allowlist"
    );
}

#[test]
fn linux_workflows_keep_tls_keys_and_client_metadata_out_of_uploaded_artifacts() {
    for file in ["linux-e2e.yml", "linux.yml"] {
        let workflow = fs::read_to_string(
            PathBuf::from(env!("CARGO_MANIFEST_DIR"))
                .join("../../.github/workflows")
                .join(file),
        )
        .unwrap();
        // Only the `path` block of the upload step counts, not the whole workflow.
        let upload = workflow
            .split_once("uses: actions/upload-artifact@")
            .expect("upload-artifact step")
            .1;
        // The block scalar is every following line indented deeper than `path:`.
        let mut lines = upload.lines().skip_while(|line| line.trim() != "path: |");
        let key_indent = lines
            .next()
            .map(|line| line.len() - line.trim_start().len())
            .expect("multi-line upload path");
        let paths = lines
            .take_while(|line| {
                line.trim().is_empty() || line.len() - line.trim_start().len() > key_indent
            })
            .map(str::trim)
            .filter(|line| !line.is_empty())
            .collect::<Vec<_>>();
        assert_eq!(
            paths,
            [
                "target/e2e-runs/",
                "!target/e2e-runs/**/postgres-tls/**",
                "!target/e2e-runs/**/valkey-tls/**",
                "!target/e2e-runs/**/client-root/meta/**",
            ],
            "{file}"
        );
    }
}

#[test]
fn linux_workflow_runs_the_backend_matrix_with_one_command() {
    let workflow = fs::read_to_string(
        PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../../.github/workflows/linux-e2e.yml"),
    )
    .unwrap()
    // Windows checkouts with core.autocrlf=true see CRLF.
    .replace("\r\n", "\n");
    assert!(workflow.contains("options: [smoke, full, backend-matrix]"));
    let branch = workflow
        .split_once(r#"if [[ "${E2E_TARGET}" == "backend-matrix" ]]; then"#)
        .expect("backend-matrix target branch must exist")
        .1;
    let branch = branch.split_once("\n          fi\n").expect("branch end").0;
    let tokens = branch
        .split_whitespace()
        .filter(|token| *token != "\\")
        .collect::<Vec<_>>();
    let start = tokens
        .iter()
        .position(|token| *token == "--")
        .expect("cargo run separator");
    let mut argv = vec!["studiofs-e2e"];
    argv.extend(
        tokens[start + 1..]
            .iter()
            .take_while(|token| **token != "STATUS=$?"),
    );
    let argv = argv
        .into_iter()
        .map(|token| token.trim_matches('"'))
        .collect::<Vec<_>>();
    let cli = Cli::try_parse_from(argv).unwrap();
    let Commands::BackendMatrix(args) = cli.command else {
        panic!("expected backend-matrix command");
    };
    let request = args.into_request();
    assert_eq!(
        request.backends,
        studiofs_e2e::infra::MetaBackend::ALL.to_vec()
    );
    assert_eq!(
        request.scenarios,
        studiofs_e2e::scenario::backend_matrix_scenarios()
    );
    assert!(
        request
            .scenarios
            .contains(&"mounted-metadata-chaos-multi-client".to_string())
    );
    assert!(
        request
            .scenarios
            .iter()
            .filter(|name| name.starts_with("mounted-") || name.contains("client"))
            .count()
            >= 3
    );
}

#[test]
fn backend_matrix_selection_excludes_postgres_only_scenarios() {
    let shared = studiofs_e2e::scenario::backend_matrix_scenarios();
    for postgres_only in [
        "mounted-large-history-cold-bootstrap-convergence",
        "snapshot-manual-recovery",
        "redis-multi-client-smoke",
        "mounted-forward-compat-matrix",
    ] {
        assert!(
            !shared.contains(&postgres_only),
            "{postgres_only} must not run on every backend"
        );
    }
    for neutral in [
        "basic-multi-client-smoke",
        "postgres-outage-multi-client-recovery",
        "mounted-metadata-chaos-multi-client",
    ] {
        assert!(
            shared.contains(&neutral),
            "{neutral} must run on every backend"
        );
    }
}

#[test]
fn compression_scenario_is_registered_and_selected_by_name() {
    assert!(
        studiofs_e2e::scenario::available_scenarios()
            .iter()
            .any(
                |scenario| scenario.name == "mounted-compression" && scenario.requires_studiofs_bin
            )
    );
    let cli =
        Cli::try_parse_from(["studiofs-e2e", "run", "--scenario", "mounted-compression"]).unwrap();
    let Commands::Run(args) = cli.command else {
        panic!("expected run command")
    };
    assert_eq!(args.scenario_names(), ["mounted-compression"]);
}

#[test]
fn local_first_baseline_gate_uses_scenarios_1_through_8() {
    assert_eq!(
        baseline_gate::SCENARIOS_1_THROUGH_8,
        [
            "basic-multi-client-smoke",
            "postgres-outage-multi-client-recovery",
            "rustfs-outage-multi-client-recovery",
            "mounted-client-crash-restart-recovery",
            "mounted-crash-before-write-acceptance",
            "mounted-crash-after-partial-write-acceptance",
            "mounted-crash-after-full-write-acceptance",
            "collision-rename-vs-rename",
        ]
    );
}

#[test]
fn scenario_list_order_exposes_accepted_eighteen_scenario_numbering() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    assert_eq!(
        &names[..18],
        [
            "basic-multi-client-smoke",
            "postgres-outage-multi-client-recovery",
            "rustfs-outage-multi-client-recovery",
            "mounted-client-crash-restart-recovery",
            "mounted-crash-before-write-acceptance",
            "mounted-crash-after-partial-write-acceptance",
            "mounted-crash-after-full-write-acceptance",
            "collision-rename-vs-rename",
            "collision-rename-vs-unlink",
            "collision-unlink-vs-append",
            "collision-overwrite-vs-read",
            "collision-mkdir-rmdir-vs-create",
            "collision-readdir-stat-during-mutation",
            "mounted-chaos-convergence",
            "mounted-hotspot-churn-convergence",
            "mounted-fault-chaos-convergence",
            "mounted-lww-reconnect-chaos-convergence",
            "mounted-open-handle-convergence",
        ]
    );
}

#[test]
fn scenario_list_first_eight_matches_local_first_baseline_gate() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let first_eight = scenarios
        .iter()
        .take(8)
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    assert_eq!(first_eight, baseline_gate::SCENARIOS_1_THROUGH_8);
}

#[test]
fn e2e_compose_uses_latest_rustfs_image() {
    let compose_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("docker/compose.e2e.yml");
    let compose = fs::read_to_string(compose_path).unwrap();

    assert!(
        compose.contains("image: rustfs/rustfs:latest"),
        "E2E baseline must use the latest RustFS image"
    );
    assert!(!compose.contains("image: rustfs/rustfs:1.0.0-alpha.94"));
}

#[test]
fn runner_contract_documents_mounted_level_9_promotion_gate() {
    let contract_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("docs/e2e-runner-contract.md");
    let contract = fs::read_to_string(contract_path).unwrap();
    let normalized = contract.split_whitespace().collect::<Vec<_>>().join(" ");

    for expected in [
        "Mounted Levels 9+ Promotion Gate",
        "scenarios 1-8 pass with Local First semantics",
        "product-invariant, harness-invariant, or platform-only behavior",
        "Local First invariant and publication boundary",
        "deterministic simulation first",
        "bridge, OS cache, shutdown, and kernel notification behavior",
        "old post-baseline scenario chain",
    ] {
        assert!(
            normalized.contains(expected),
            "runner contract must document mounted level 9+ gate phrase: {expected}"
        );
    }
}

#[test]
fn runner_contract_documents_adversarial_cleanup_proof() {
    let contract_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("docs/e2e-runner-contract.md");
    let tests_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("docs/tests.md");
    let contract = fs::read_to_string(contract_path).unwrap();
    let tests = fs::read_to_string(tests_path).unwrap();
    let combined = format!("{contract}\n{tests}");
    let normalized = combined.split_whitespace().collect::<Vec<_>>().join(" ");

    for expected in [
        "Adversarial Runner Cleanup Proof",
        "SFS-381",
        "adversarial-cleanup-proof.json",
        "artifacts/runner/failure-boundary.json",
        "compose_partial_launch_failure_writes_adversarial_cleanup_proof",
        "post_start_cleanup_report_errors_do_not_shadow_primary_error",
        "mounted_child_failure_blocks_later_mounted_children",
        "mounted_supervision_error_writes_report_without_post_scenario_cleanup_verifier",
        "does not add or renumber a mounted scenario",
    ] {
        assert!(
            normalized.contains(expected),
            "runner docs must describe adversarial cleanup proof phrase: {expected}"
        );
    }
}

#[test]
fn runner_process_lifecycle_has_dedicated_module_boundary() {
    let source_root = PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("src");
    let lib = fs::read_to_string(source_root.join("lib.rs")).unwrap();
    let runner = fs::read_to_string(source_root.join("runner.rs")).unwrap();
    let lifecycle_path = source_root.join("runner_lifecycle.rs");
    let runner_syntax = syn::parse_file(&runner).unwrap();

    assert!(
        lifecycle_path.exists(),
        "runner process supervision, child timeout, and child report aggregation must live in runner_lifecycle.rs"
    );
    assert!(
        lib.contains("mod runner_lifecycle;"),
        "studiofs-e2e must register the runner_lifecycle module"
    );
    let runner_functions = runner_syntax
        .items
        .iter()
        .filter_map(|item| match item {
            syn::Item::Fn(function) => Some(function.sig.ident.to_string()),
            _ => None,
        })
        .collect::<Vec<_>>();
    for runner_owned_symbol in [
        "run_supervised_scenario",
        "scenario_child_command",
        "scenario_child_timeout",
        "read_scenario_child_report",
        "timed_out_scenario_child",
        "failed_scenario_child",
    ] {
        assert!(
            !runner_functions
                .iter()
                .any(|function| function == runner_owned_symbol),
            "runner.rs should delegate process lifecycle function `{runner_owned_symbol}` to runner_lifecycle.rs"
        );
    }
}

#[test]
fn runner_contract_documents_operator_smoke() {
    let tests_path = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../..")
        .join("docs/tests.md");
    let tests = fs::read_to_string(tests_path).unwrap();
    let normalized = tests.split_whitespace().collect::<Vec<_>>().join(" ");

    for expected in [
        "mounted runner lifecycle smoke",
        "cargo run -p studiofs-e2e -- run basic-multi-client-smoke --studiofs-bin target\\debug\\studiofs.exe",
        "Do not use the full mounted scenario sweep for this local operator check",
    ] {
        assert!(
            normalized.contains(expected),
            "tests guide must document operator smoke phrase: {expected}"
        );
    }
}

#[test]
fn list_scenarios_exposes_initial_basic_smoke_scenario() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();

    assert!(
        scenarios
            .iter()
            .any(|scenario| scenario.name == "basic-multi-client-smoke")
    );
}

#[test]
fn list_scenarios_exposes_namespace_collision_suite() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    for expected in [
        "collision-rename-vs-rename",
        "collision-rename-vs-unlink",
        "collision-unlink-vs-append",
        "collision-overwrite-vs-read",
        "collision-mkdir-rmdir-vs-create",
        "collision-readdir-stat-during-mutation",
    ] {
        assert!(
            names.contains(&expected),
            "expected namespace collision scenario {expected}"
        );
    }
}

#[test]
fn list_scenarios_exposes_restored_advanced_mounted_suite() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    for expected in [
        "mounted-crash-before-write-acceptance",
        "mounted-crash-after-partial-write-acceptance",
        "mounted-crash-after-full-write-acceptance",
        "mounted-chaos-convergence",
        "mounted-hotspot-churn-convergence",
        "mounted-fault-chaos-convergence",
        "mounted-lww-reconnect-chaos-convergence",
        "mounted-open-handle-convergence",
    ] {
        assert!(
            names.contains(&expected),
            "expected restored advanced mounted scenario {expected}"
        );
    }
}

#[test]
fn scenario_list_appends_sparse_range_promotion_after_accepted_eighteen() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    assert_eq!(names[17], "mounted-open-handle-convergence");
    assert_eq!(names[18], "mounted-sparse-file-range-convergence");
}

#[test]
fn scenario_list_appends_cold_observer_promotion_after_sparse_range() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    assert_eq!(names[18], "mounted-sparse-file-range-convergence");
    assert_eq!(names[19], "mounted-cold-observer-long-history-convergence");
}

#[test]
fn scenario_list_appends_stale_remount_cold_discover_after_cold_observer() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    assert_eq!(names[19], "mounted-cold-observer-long-history-convergence");
    assert_eq!(
        names[20],
        "mounted-stale-remount-cold-discover-catchup-convergence"
    );
}

#[test]
fn scenario_list_appends_invalidation_dropout_after_stale_remount_cold_discover() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    assert_eq!(
        names[20],
        "mounted-stale-remount-cold-discover-catchup-convergence"
    );
    assert_eq!(
        names[21],
        "mounted-invalidation-dropout-fallback-convergence"
    );
}

#[test]
fn scenario_list_appends_symlink_attribute_after_invalidation_dropout() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    assert_eq!(
        names[21],
        "mounted-invalidation-dropout-fallback-convergence"
    );
    assert_eq!(names[22], "mounted-symlink-attribute-convergence");
}

#[test]
fn scenario_list_appends_large_history_cold_bootstrap_after_symlink_attribute() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    let names = scenarios
        .iter()
        .map(|scenario| scenario.name)
        .collect::<Vec<_>>();

    assert_eq!(names[22], "mounted-symlink-attribute-convergence");
    assert_eq!(
        names[23],
        "mounted-large-history-cold-bootstrap-convergence"
    );
}

#[test]
fn symlink_attribute_disabled_run_writes_reproducible_artifacts() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("symlink-attribute-contract-run".to_string()),
        scenarios: vec!["mounted-symlink-attribute-convergence".to_string()],
        seed: 380,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();

    assert_eq!(outcome.status, RunStatus::Passed);
    assert_eq!(
        outcome.scenarios[0].name,
        "mounted-symlink-attribute-convergence"
    );
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-symlink-attribute-convergence/symlink-attribute-summary.json".to_string()
    ));
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-symlink-attribute-convergence/validation.json".to_string()
    ));

    let sandbox = temp
        .path()
        .join("e2e-runs")
        .join("symlink-attribute-contract-run");
    let summary = read_json(sandbox.join(
        "artifacts/scenarios/mounted-symlink-attribute-convergence/symlink-attribute-summary.json",
    ));
    assert_eq!(summary["scenario"], "mounted-symlink-attribute-convergence");
    assert_eq!(summary["clients"], 3);
    assert_eq!(summary["symlink_attributes"]["symlink_supported"], true);
    assert_eq!(
        summary["symlink_attributes"]["readonly_attribute_supported"],
        true
    );
    assert_eq!(
        summary["symlink_attributes"]["final_symlink_target"],
        "target-v2.txt"
    );
    assert_eq!(
        summary["symlink_attributes"]["final_validation_result"],
        "mounted_tree_convergence"
    );
    let validation = read_json(
        sandbox.join("artifacts/scenarios/mounted-symlink-attribute-convergence/validation.json"),
    );
    assert_eq!(
        validation["symlink_attributes"],
        summary["symlink_attributes"]
    );

    let operations = fs::read_to_string(
        sandbox.join("artifacts/scenarios/mounted-symlink-attribute-convergence/operations.ndjson"),
    )
    .unwrap();
    for expected in [
        "symlink_create",
        "symlink_rename",
        "symlink_target_update",
        "readonly_attribute_set",
        "near_symlink_write",
    ] {
        assert!(
            operations.contains(expected),
            "expected symlink/attribute operation {expected}"
        );
    }
}

#[test]
fn invalidation_dropout_disabled_run_writes_reproducible_artifacts() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("invalidation-dropout-contract-run".to_string()),
        scenarios: vec!["mounted-invalidation-dropout-fallback-convergence".to_string()],
        seed: 379,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();

    assert_eq!(outcome.status, RunStatus::Passed);
    assert_eq!(
        outcome.scenarios[0].name,
        "mounted-invalidation-dropout-fallback-convergence"
    );
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-invalidation-dropout-fallback-convergence/invalidation-dropout-summary.json".to_string()
    ));
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-invalidation-dropout-fallback-convergence/invalidation-fallback-diagnostics.json".to_string()
    ));

    let sandbox = temp
        .path()
        .join("e2e-runs")
        .join("invalidation-dropout-contract-run");
    let summary = read_json(sandbox.join(
        "artifacts/scenarios/mounted-invalidation-dropout-fallback-convergence/invalidation-dropout-summary.json",
    ));
    assert_eq!(
        summary["scenario"],
        "mounted-invalidation-dropout-fallback-convergence"
    );
    assert_eq!(
        summary["invalidation_dropout"]["observer_client"],
        "client-c"
    );
    assert_eq!(summary["invalidation_dropout"]["notify_suppressed"], true);
    assert_eq!(
        summary["invalidation_dropout"]["stale_window_observed"],
        true
    );
    assert_eq!(
        summary["invalidation_dropout"]["delete_stale_window_observed"],
        true
    );
    assert_eq!(summary["invalidation_dropout"]["fallback_resumed"], true);
    assert_eq!(
        summary["invalidation_dropout"]["final_validation_result"],
        "mounted_tree_convergence"
    );

    let operations = fs::read_to_string(sandbox.join(
        "artifacts/scenarios/mounted-invalidation-dropout-fallback-convergence/operations.ndjson",
    ))
    .unwrap();
    for expected in [
        "observer_dropout_start",
        "writer_create",
        "writer_overwrite",
        "writer_delete",
        "observer_stale_window",
        "observer_delete_stale_window",
        "fallback_sync_resume",
    ] {
        assert!(
            operations.contains(expected),
            "expected invalidation dropout operation {expected}"
        );
    }
}

#[test]
fn stale_remount_cold_discover_disabled_run_writes_reproducible_artifacts() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("stale-remount-cold-discover-contract-run".to_string()),
        scenarios: vec!["mounted-stale-remount-cold-discover-catchup-convergence".to_string()],
        seed: 418,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();

    assert_eq!(outcome.status, RunStatus::Passed);
    assert_eq!(
        outcome.scenarios[0].name,
        "mounted-stale-remount-cold-discover-catchup-convergence"
    );
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-stale-remount-cold-discover-catchup-convergence/stale-remount-cold-discover-summary.json".to_string()
    ));
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-stale-remount-cold-discover-catchup-convergence/catchup-diagnostics.json".to_string()
    ));

    let sandbox = temp
        .path()
        .join("e2e-runs")
        .join("stale-remount-cold-discover-contract-run");
    let validation = read_json(sandbox.join("artifacts/scenarios/mounted-stale-remount-cold-discover-catchup-convergence/validation.json"));
    assert_eq!(validation["performance_evidence"]["execution"], "plan_only");
    assert!(validation["performance_evidence"]["final_validation_ms"].is_null());
    let summary = read_json(sandbox.join(
        "artifacts/scenarios/mounted-stale-remount-cold-discover-catchup-convergence/stale-remount-cold-discover-summary.json",
    ));
    assert_eq!(
        summary["scenario"],
        "mounted-stale-remount-cold-discover-catchup-convergence"
    );
    assert_eq!(summary["clients"], 4);
    assert_eq!(
        summary["catchup"]["warm_writers"].as_array().unwrap(),
        &vec![
            Value::String("client-a".to_string()),
            Value::String("client-b".to_string()),
        ]
    );
    assert_eq!(summary["catchup"]["stale_remount_client"], "client-c");
    assert_eq!(summary["catchup"]["cold_discover_client"], "client-d");
    assert_eq!(summary["catchup"]["stale_remount_after_history"], true);
    assert_eq!(summary["catchup"]["cold_discover_after_history"], true);
    assert_eq!(summary["long_history"]["bounded_operation_count"], 12);

    let operations = fs::read_to_string(sandbox.join(
        "artifacts/scenarios/mounted-stale-remount-cold-discover-catchup-convergence/operations.ndjson",
    ))
    .unwrap();
    for expected in [
        "initial_baseline",
        "initial_media",
        "stale_client_unmount",
        "create",
        "delete",
        "rename",
        "overwrite",
        "append",
        "stale_remount_after_history",
        "cold_discover_after_history",
    ] {
        assert!(
            operations.contains(expected),
            "expected stale/cold catch-up operation {expected}"
        );
    }
}

#[test]
fn cold_observer_long_history_disabled_run_writes_reproducible_artifacts() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("cold-observer-contract-run".to_string()),
        scenarios: vec!["mounted-cold-observer-long-history-convergence".to_string()],
        seed: 378,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();

    assert_eq!(outcome.status, RunStatus::Passed);
    assert_eq!(
        outcome.scenarios[0].name,
        "mounted-cold-observer-long-history-convergence"
    );
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-cold-observer-long-history-convergence/cold-observer-long-history-summary.json".to_string()
    ));
    assert!(
        outcome.scenarios[0].artifacts.contains(
            &"artifacts/scenarios/mounted-cold-observer-long-history-convergence/validation.json"
                .to_string()
        )
    );

    let sandbox = temp
        .path()
        .join("e2e-runs")
        .join("cold-observer-contract-run");
    let validation = read_json(sandbox.join(
        "artifacts/scenarios/mounted-cold-observer-long-history-convergence/validation.json",
    ));
    assert_eq!(validation["performance_evidence"]["execution"], "plan_only");
    assert!(validation["performance_evidence"]["final_validation_ms"].is_null());
    let summary = read_json(sandbox.join(
        "artifacts/scenarios/mounted-cold-observer-long-history-convergence/cold-observer-long-history-summary.json",
    ));
    assert_eq!(
        summary["scenario"],
        "mounted-cold-observer-long-history-convergence"
    );
    assert_eq!(summary["clients"], 4);
    assert_eq!(summary["cold_observer"]["client"], "client-d");
    assert_eq!(summary["cold_observer"]["discovered_after_history"], true);
    assert_eq!(summary["long_history"]["bounded_operation_count"], 11);
    assert!(
        summary["long_history"]["expected_absent_paths"]
            .as_array()
            .unwrap()
            .iter()
            .any(|path| path == "cold-observer/delete-target.txt")
    );

    let operations = fs::read_to_string(sandbox.join(
        "artifacts/scenarios/mounted-cold-observer-long-history-convergence/operations.ndjson",
    ))
    .unwrap();
    for expected in [
        "create",
        "delete",
        "rename",
        "overwrite",
        "mkdir",
        "append",
        "cold_discover_after_history",
        "cold_mount_after_history",
        "cold-observer/nested/child.txt",
        "cold-observer/rename-source.txt -> cold-observer/renamed-final.txt",
    ] {
        assert!(
            operations.contains(expected),
            "expected cold-observer operation {expected}"
        );
    }
}

#[test]
fn large_history_cold_bootstrap_disabled_run_writes_reproducible_artifacts() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("large-history-cold-bootstrap-contract-run".to_string()),
        scenarios: vec!["mounted-large-history-cold-bootstrap-convergence".to_string()],
        seed: 716,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();

    assert_eq!(outcome.status, RunStatus::Passed);
    assert_eq!(
        outcome.scenarios[0].name,
        "mounted-large-history-cold-bootstrap-convergence"
    );

    let sandbox = temp
        .path()
        .join("e2e-runs")
        .join("large-history-cold-bootstrap-contract-run");
    let validation = read_json(sandbox.join(
        "artifacts/scenarios/mounted-large-history-cold-bootstrap-convergence/validation.json",
    ));
    assert_eq!(validation["performance_evidence"]["execution"], "plan_only");
    assert!(validation["performance_evidence"]["final_validation_ms"].is_null());
    let summary = read_json(sandbox.join(
        "artifacts/scenarios/mounted-large-history-cold-bootstrap-convergence/large-history-cold-bootstrap-summary.json",
    ));

    assert_eq!(
        summary["scenario"],
        "mounted-large-history-cold-bootstrap-convergence"
    );
    assert_eq!(summary["clients"], 2);
    assert!(
        summary["large_history"]["mutation_count"]
            .as_u64()
            .is_some_and(|count| count >= 100_000)
    );
    assert_eq!(summary["large_history"]["cold_client"], "client-d");
    assert_eq!(summary["large_history"]["restarted_during_catchup"], true);
    assert_eq!(summary["large_history"]["moving_head_observed"], true);
    assert!(summary["large_history"]["applied_version_progression"].is_array());
    assert!(summary["large_history"]["observed_page_count"].is_number());
    assert!(summary["large_history"]["observed_event_rows"].is_number());
    assert!(summary["large_history"]["observed_event_bytes"].is_number());
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-large-history-cold-bootstrap-convergence/large-history-status.ndjson"
            .to_string()
    ));
}

#[test]
fn sparse_range_scenario_disabled_run_writes_reproducible_artifacts() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("sparse-range-contract-run".to_string()),
        scenarios: vec!["mounted-sparse-file-range-convergence".to_string()],
        seed: 377,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();

    assert_eq!(outcome.status, RunStatus::Passed);
    assert_eq!(
        outcome.scenarios[0].name,
        "mounted-sparse-file-range-convergence"
    );
    assert!(
        outcome.scenarios[0].artifacts.contains(
            &"artifacts/scenarios/mounted-sparse-file-range-convergence/sparse-range-summary.json"
                .to_string()
        )
    );
    assert!(outcome.scenarios[0].artifacts.contains(
        &"artifacts/scenarios/mounted-sparse-file-range-convergence/validation.json".to_string()
    ));

    let sandbox = temp
        .path()
        .join("e2e-runs")
        .join("sparse-range-contract-run");
    let summary = read_json(sandbox.join(
        "artifacts/scenarios/mounted-sparse-file-range-convergence/sparse-range-summary.json",
    ));
    assert_eq!(summary["scenario"], "mounted-sparse-file-range-convergence");
    assert_eq!(summary["clients"], 3);
    assert_eq!(summary["sparse_ranges"]["logical_size"], 3_146_061);
    assert!(
        summary["sparse_ranges"]["expected_byte_ranges"]
            .as_array()
            .unwrap()
            .len()
            >= 3
    );
    let zero_filled_holes = summary["sparse_ranges"]["zero_filled_holes"]
        .as_array()
        .unwrap();
    assert_eq!(zero_filled_holes.len(), 6);
    assert!(
        zero_filled_holes
            .iter()
            .all(|probe| probe["client"].is_string())
    );
    assert!(
        zero_filled_holes
            .iter()
            .all(|probe| probe["all_zero"] == true)
    );

    let operations = fs::read_to_string(
        sandbox.join("artifacts/scenarios/mounted-sparse-file-range-convergence/operations.ndjson"),
    )
    .unwrap();
    for expected in [
        "write_range",
        "truncate_shrink",
        "truncate_extend",
        "read_probe",
    ] {
        assert!(
            operations.contains(expected),
            "expected sparse operation {expected}"
        );
    }
}

#[test]
fn namespace_collision_scenario_disabled_run_writes_reproducible_artifacts() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("collision-contract-run".to_string()),
        scenarios: vec!["collision-rename-vs-unlink".to_string()],
        seed: 328,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();

    assert_eq!(outcome.status, RunStatus::Passed);
    assert_eq!(outcome.scenarios[0].name, "collision-rename-vs-unlink");
    assert!(
        outcome.scenarios[0].artifacts.contains(
            &"artifacts/scenarios/collision-rename-vs-unlink/namespace-collision-summary.json"
                .to_string()
        )
    );
    assert!(
        outcome.scenarios[0].artifacts.contains(
            &"artifacts/scenarios/collision-rename-vs-unlink/validation.json".to_string()
        )
    );

    let sandbox = temp.path().join("e2e-runs").join("collision-contract-run");
    let summary =
        read_json(sandbox.join(
            "artifacts/scenarios/collision-rename-vs-unlink/namespace-collision-summary.json",
        ));
    assert_eq!(summary["scenario"], "collision-rename-vs-unlink");
    assert_eq!(summary["clients"], 3);
    assert!(
        summary["operation_log"]
            .as_str()
            .unwrap()
            .ends_with("operations.ndjson")
    );

    let operations = fs::read_to_string(
        sandbox.join("artifacts/scenarios/collision-rename-vs-unlink/operations.ndjson"),
    )
    .unwrap();
    assert!(operations.contains("\"client\""));
    assert!(operations.contains("\"operation\""));
    assert!(operations.contains("\"order\""));
    assert!(operations.contains("\"result\""));
}

#[test]
fn run_creates_per_run_sandbox_manifest_report_and_validation_artifact() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("runner-contract-run".to_string()),
        scenarios: vec!["basic-multi-client-smoke".to_string()],
        seed: 42,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();

    assert_eq!(outcome.run_id, "runner-contract-run");
    assert_eq!(outcome.status, RunStatus::Passed);
    assert_eq!(outcome.scenarios[0].name, "basic-multi-client-smoke");
    assert_eq!(outcome.scenarios[0].status, ScenarioStatus::Passed);
    assert!(
        outcome.scenarios[0]
            .artifacts
            .contains(&"artifacts/scenarios/basic-multi-client-smoke/validation.json".to_string())
    );

    let sandbox = temp.path().join("e2e-runs").join("runner-contract-run");
    assert_required_sandbox_files(&sandbox);
    assert!(sandbox.join(".studiofs-e2e-runner.json").exists());

    let run_manifest = read_json(sandbox.join("run.json"));
    assert_eq!(run_manifest["run_id"], "runner-contract-run");
    assert_eq!(run_manifest["seed"], 42);
    assert_eq!(run_manifest["scenarios"][0], "basic-multi-client-smoke");

    let report = read_json(sandbox.join("report.json"));
    assert_eq!(report["schema_version"], 1);
    assert_eq!(report["run_id"], "runner-contract-run");
    assert_eq!(report["seed"], 42);
    assert_eq!(report["status"], "passed");
    assert_eq!(report["scenarios"][0]["name"], "basic-multi-client-smoke");
    assert_eq!(report["scenarios"][0]["seed"], 42);
    assert_eq!(report["scenarios"][0]["status"], "passed");
    assert!(report["scenarios"][0]["duration_ms"].is_number());
    let scenario_artifacts = report["scenarios"][0]["artifacts"].as_array().unwrap();
    assert!(scenario_artifacts.iter().any(
        |artifact| artifact == "artifacts/scenarios/basic-multi-client-smoke/operations.ndjson"
    ));
    assert!(
        scenario_artifacts
            .iter()
            .any(|artifact| artifact
                == "artifacts/scenarios/basic-multi-client-smoke/validation.json")
    );
    assert!(
        report["artifacts"]
            .as_array()
            .unwrap()
            .iter()
            .any(|artifact| artifact["path"] == ".studiofs-e2e-runner.json")
    );
    assert_eq!(report["environment"]["run_id"], "runner-contract-run");
    assert!(report["environment"]["studiofs_bin"].is_null());
    assert!(report["environment"]["compose_project"].is_null());
    assert!(report["environment"]["macfuse_version"].is_null());
    assert_eq!(
        report["environment"]["client_roots"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        report["environment"]["mount_roots"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    assert!(
        report["environment"]["compose_images"]
            .as_array()
            .unwrap()
            .is_empty()
    );
    assert!(report["environment"]["compose_images_error"].is_null());
    assert_eq!(
        report["environment"]["client_root_ownership"]
            .as_array()
            .unwrap()
            .len(),
        4
    );
    assert_eq!(
        report["environment"]["mount_root_ownership"]
            .as_array()
            .unwrap()
            .len(),
        4
    );

    let validation =
        read_json(sandbox.join("artifacts/scenarios/basic-multi-client-smoke/validation.json"));
    assert_eq!(validation["scenario"], "basic-multi-client-smoke");
    assert_eq!(validation["seed"], 42);
}

#[test]
fn report_links_runner_scenario_and_client_diagnostic_artifacts() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("diagnostic-artifacts-run".to_string()),
        scenarios: vec!["basic-multi-client-smoke".to_string()],
        seed: 43,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let outcome = studiofs_e2e::runner::run(request).unwrap();
    let report = read_json(outcome.report_path);
    let artifacts = report["artifacts"].as_array().unwrap();

    for expected in [
        "report.json",
        "stdout.log",
        "stderr.log",
        "ports.json",
        "artifacts/scenarios/basic-multi-client-smoke/operations.ndjson",
        "artifacts/scenarios/basic-multi-client-smoke/validation.json",
        "artifacts/clients/client-a/studiofs.stdout.log",
        "artifacts/clients/client-a/studiofs.stderr.log",
        "artifacts/clients/client-a/studiofs-tracing.log",
    ] {
        assert!(
            artifacts
                .iter()
                .any(|artifact| artifact["path"] == expected),
            "expected report artifact {expected}"
        );
    }
    assert_eq!(
        report["scenarios"][0]["artifacts"][0],
        "artifacts/scenarios/basic-multi-client-smoke/operations.ndjson"
    );
}

#[test]
fn explicit_report_path_receives_copy_while_canonical_report_stays_in_sandbox() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let report_copy = temp.path().join("reports").join("latest.json");
    let request = RunRequest {
        root: temp.path().join("e2e-runs"),
        run_id: Some("copy-report-run".to_string()),
        scenarios: vec!["basic-multi-client-smoke".to_string()],
        seed: 7,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: Some(report_copy.clone()),
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    studiofs_e2e::runner::run(request).unwrap();

    let canonical = temp
        .path()
        .join("e2e-runs")
        .join("copy-report-run")
        .join("report.json");
    assert!(canonical.exists());
    assert!(report_copy.exists());
    assert_eq!(read_json(canonical), read_json(report_copy));
}

#[test]
fn clean_removes_only_runner_owned_sandboxes() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let root = temp.path().join("e2e-runs");
    let request = RunRequest {
        root: root.clone(),
        run_id: Some("owned-run".to_string()),
        scenarios: vec!["basic-multi-client-smoke".to_string()],
        seed: 9,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };
    studiofs_e2e::runner::run(request).unwrap();

    let unrelated = root.join("manual-notes");
    fs::create_dir_all(&unrelated).unwrap();
    fs::write(unrelated.join("notes.txt"), "operator-owned").unwrap();

    let removed = studiofs_e2e::runner::clean(CleanRequest { root })
        .unwrap()
        .removed;

    assert_eq!(removed, vec![PathBuf::from("owned-run")]);
    assert!(!temp.path().join("e2e-runs").join("owned-run").exists());
    assert!(unrelated.join("notes.txt").exists());
}

#[test]
fn clean_removes_interrupted_runner_owned_sandbox_without_final_reports() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let root = temp.path().join("e2e-runs");
    let run_id = "interrupted-run";
    let sandbox = root.join(run_id);
    fs::create_dir_all(sandbox.join("artifacts")).unwrap();
    fs::write(
        sandbox.join("run.json"),
        serde_json::json!({
            "runner_crate": "studiofs-e2e",
            "run_id": run_id,
            "sandbox": sandbox.display().to_string()
        })
        .to_string(),
    )
    .unwrap();
    fs::write(
        sandbox.join(".studiofs-e2e-runner.json"),
        serde_json::json!({
            "runner_crate": "studiofs-e2e",
            "run_id": run_id
        })
        .to_string(),
    )
    .unwrap();

    let removed = studiofs_e2e::runner::clean(CleanRequest { root })
        .unwrap()
        .removed;

    assert_eq!(removed, vec![PathBuf::from(run_id)]);
    assert!(!sandbox.exists());
}

#[test]
fn clean_ignores_manifest_only_directories_without_runner_marker_and_layout() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let root = temp.path().join("e2e-runs");
    let fake = root.join("fake-run");
    fs::create_dir_all(&fake).unwrap();
    fs::write(
        fake.join("run.json"),
        r#"{"runner_crate":"studiofs-e2e","run_id":"fake-run"}"#,
    )
    .unwrap();

    let removed = studiofs_e2e::runner::clean(CleanRequest { root })
        .unwrap()
        .removed;

    assert!(removed.is_empty());
    assert!(fake.join("run.json").exists());
}

#[test]
fn run_rejects_run_id_path_traversal_before_creating_sandbox() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let root = temp.path().join("e2e-runs");
    let request = RunRequest {
        root,
        run_id: Some("../escape".to_string()),
        scenarios: vec!["basic-multi-client-smoke".to_string()],
        seed: 1,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let err = studiofs_e2e::runner::run(request).unwrap_err();

    assert!(matches!(err, RunnerError::UnsafeRunId(_)));
    assert!(!temp.path().join("escape").exists());
}

#[test]
fn run_rejects_unknown_scenario_before_creating_sandbox() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let root = temp.path().join("e2e-runs");
    let request = RunRequest {
        root,
        run_id: Some("unknown-scenario-run".to_string()),
        scenarios: vec!["missing-scenario".to_string()],
        seed: 1,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };

    let err = studiofs_e2e::runner::run(request).unwrap_err();

    assert!(matches!(err, RunnerError::UnknownScenario(_)));
    assert!(
        !temp
            .path()
            .join("e2e-runs")
            .join("unknown-scenario-run")
            .exists()
    );
}

#[test]
fn clean_continues_after_malformed_owned_candidate() {
    let temp = studiofs_test_support::workspace_target_tempdir("test-");
    let root = temp.path().join("e2e-runs");
    let valid = RunRequest {
        root: root.clone(),
        run_id: Some("valid-run".to_string()),
        scenarios: vec!["basic-multi-client-smoke".to_string()],
        seed: 11,
        studiofs_bin: None,
        platform: PlatformSelection::Auto,
        retention: RetentionPolicy::Always,
        report: None,
        port_range: None,
        timeout: None,
        infra: InfraMode::Disabled,
        meta_backend: studiofs_e2e::infra::MetaBackend::Postgres,
    };
    studiofs_e2e::runner::run(valid).unwrap();

    let malformed = root.join("malformed-run");
    fs::create_dir_all(&malformed).unwrap();
    fs::write(malformed.join(".studiofs-e2e-runner.json"), "{").unwrap();
    fs::write(
        malformed.join("run.json"),
        r#"{"runner_crate":"studiofs-e2e","run_id":"malformed-run"}"#,
    )
    .unwrap();

    let outcome = studiofs_e2e::runner::clean(CleanRequest { root }).unwrap();

    assert_eq!(outcome.removed, vec![PathBuf::from("valid-run")]);
    assert_eq!(outcome.skipped.len(), 1);
    assert!(malformed.join("run.json").exists());
    assert!(!temp.path().join("e2e-runs").join("valid-run").exists());
}

/// Asserts that a runner sandbox contains the required base files that the report expects.
fn assert_required_sandbox_files(sandbox: &Path) {
    for relative in [
        "run.json",
        "report.json",
        "events.ndjson",
        "stdout.log",
        "stderr.log",
        "preflight.json",
        "ports.json",
        "cleanup.json",
        "environment.json",
    ] {
        assert!(
            sandbox.join(relative).exists(),
            "expected sandbox file {relative}"
        );
    }
}

/// Reads a JSON file into a loosely-typed value for contract assertions.
fn read_json(path: impl AsRef<Path>) -> Value {
    let content = fs::read_to_string(path).unwrap();
    serde_json::from_str(&content).unwrap()
}

/// Maps 1-based scenario indexes to scenario names using the runner's exported scenario list.
fn scenario_names_by_index(indexes: &[usize]) -> Vec<String> {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    indexes
        .iter()
        .map(|index| scenarios[index - 1].name.to_string())
        .collect()
}

#[test]
fn path_sync_uses_the_shared_backend_matrix() {
    assert!(studiofs_e2e::scenario::backend_matrix_scenarios().contains(&"mounted-path-sync"));
}

#[test]
fn path_sync_xattrs_are_registered_for_mounted_runs() {
    assert!(
        studiofs_e2e::scenario::available_scenarios()
            .iter()
            .any(
                |scenario| scenario.name == "mounted-sync-xattrs" && scenario.requires_studiofs_bin
            )
    );
}

#[test]
fn mounted_find_uses_the_native_release_and_backend_gates() {
    let scenarios = studiofs_e2e::scenario::available_scenarios();
    assert_eq!(scenarios.get(65).map(|s| s.name), Some("mounted-find"));
    assert!(scenarios[65].requires_studiofs_bin);
    assert!(studiofs_e2e::scenario::release_gate_scenarios().contains(&"mounted-find"));
    assert!(studiofs_e2e::scenario::backend_matrix_scenarios().contains(&"mounted-find"));
}
