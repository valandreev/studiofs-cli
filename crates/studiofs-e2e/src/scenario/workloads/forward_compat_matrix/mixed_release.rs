//! Published clients and the workspace release on a format-7 volume created by the older client.

use super::super::namespace_collision::bytes_sha256;
use super::*;
mod rolling;
use crate::infra::MetaBackend;
use crate::infra::{ComposeServiceImage, ServicePort, compose_service_images};
use crate::report::RunManifest;
use rolling::rolling_release;
use std::collections::BTreeMap;
use studiofs_meta::{BootstrapCheckpointDescriptor, CheckpointEncoding};

pub(super) const INPUTS_ENV: &str = "STUDIOFS_E2E_MIXED_RELEASE_INPUTS";
#[cfg(test)]
const PAIR_ID: &str = "0.2.5-published-vs-workspace";
const BASE: &str = "release-025";
const CANDIDATE: &str = "workspace";
const COLD_BASE: &str = "cold-025";
const COLD_CANDIDATE: &str = "cold-workspace";
const ALL_CLIENTS: [&str; 4] = [BASE, CANDIDATE, COLD_BASE, COLD_CANDIDATE];
/// Bound for one PostgreSQL observation query.
const PG_OBSERVATION_TIMEOUT: Duration = Duration::from_secs(15);

/// One writer/reader orientation of the pair. `cold` runs the peer's release
/// with a fresh cache and bootstraps from the writer's checkpoint.
#[derive(Debug, Clone, Copy)]
struct Direction {
    writer: &'static str,
    peer: &'static str,
    cold: &'static str,
}

const DIRECTIONS: [Direction; 2] = [
    Direction {
        writer: BASE,
        peer: CANDIDATE,
        cold: COLD_CANDIDATE,
    },
    Direction {
        writer: CANDIDATE,
        peer: BASE,
        cold: COLD_BASE,
    },
];

const PREFLIGHT_CELL: &str = "existing_volume_preflight";
const READ_WRITE_CELL: &str = "two_way_read_write";
const REPLAY_CELL: &str = "checkpoint_and_warm_replay";
const RESTART_CELL: &str = "dirty_restart_and_convergence";
const PREFLIGHT_OP: &str = "existing_volume_both_clients_compatible_rw";
const RW_STEP: &str = "rw";
const CHECKPOINT_STEP: &str = "checkpoint";
const WARM_REPLAY_STEP: &str = "warm_replay";
const DIRTY_RESTART_STEP: &str = "dirty_restart";
const FINAL_OP: &str = "final_tree_policy_and_preflight";

/// Event types the warm-replay gap must carry in the observed set: creation
/// and writes plus the truncate, rename, unlink and rmdir of entries the peer
/// had already seen. Truncate publishes `set_attr` and base slices.
const REQUIRED_GAP_EVENT_TYPES: [&str; 5] = [
    "add_entry",
    "publish_regular_file_base_slices",
    "remove_entry",
    "rename_entry",
    "set_attr",
];

/// Non-secret client environment overrides the report may record. Anything
/// else (DSNs, keys, passwords) is never copied into the report.
const RECORDED_CLIENT_SETTINGS: [&str; 5] = [
    "STUDIOFS_METADATA_INVALIDATION_SYNC_INTERVAL_MS",
    "STUDIOFS_PG_SYNC_POLL_SECS",
    "STUDIOFS_PG_CHECKPOINT_MAX_VERSION_LAG",
    "STUDIOFS_PG_CHECKPOINT_RETRY_MS",
    "STUDIOFS_PG_EVENT_LOG_PRUNE_BATCHES",
];
const MAINTENANCE_FAULT_DESCRIPTION: &str = "AFTER UPDATE triggers on metadata_state raise SQLSTATE 57014 for any checkpoint_generation or event_log_prune_floor advance while the warm-replay gap is written, so the peer must replay retained events";

pub(super) const FINAL_TREE_ARTIFACT: &str = "mixed-release-final-tree.json";

type Controller = MultiClientController<SystemClientProcessExecutor>;

fn op_name(writer: &str, step: &str) -> String {
    format!("{writer}_{step}")
}

/// The single source of truth for cell IDs and their operation names, in order.
fn expected_cells() -> Vec<(&'static str, Vec<String>)> {
    let per_writer = |steps: &[&str]| -> Vec<String> {
        DIRECTIONS
            .iter()
            .flat_map(|direction| steps.iter().map(|step| op_name(direction.writer, step)))
            .collect()
    };
    let mut restart = per_writer(&[DIRTY_RESTART_STEP]);
    restart.push(FINAL_OP.into());
    vec![
        (PREFLIGHT_CELL, vec![PREFLIGHT_OP.into()]),
        (READ_WRITE_CELL, per_writer(&[RW_STEP])),
        (
            REPLAY_CELL,
            per_writer(&[CHECKPOINT_STEP, WARM_REPLAY_STEP]),
        ),
        (RESTART_CELL, restart),
    ]
}

/// Keeps only allowlisted, non-secret settings from a client environment.
fn recorded_client_settings(env: &[(String, String)]) -> BTreeMap<String, String> {
    env.iter()
        .filter(|(name, _)| RECORDED_CLIENT_SETTINGS.contains(&name.as_str()))
        .cloned()
        .collect()
}

/// The PostgreSQL fault held while the warm-replay gap is written.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct FaultRecord {
    name: String,
    description: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BinaryProvenance {
    candidate_path: PathBuf,
    candidate_release: String,
    candidate_sha256: String,
    candidate_commit: String,
    candidate_dirty: bool,
    candidate_redb: String,
    baseline_sha256: String,
    baseline_tag: String,
    baseline_commit: String,
    baseline_archive: String,
    baseline_archive_sha256: String,
    baseline_redb: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(super) struct RunEvidence {
    backend: MetaBackend,
    binaries: BinaryProvenance,
    compose_project: String,
    compose_file_sha256: String,
    service_images: Vec<ComposeServiceImage>,
    allocated_ports: Vec<ServicePort>,
    volume: String,
    bucket: String,
    region: String,
    /// Allowlisted non-default client settings every mount in the run uses.
    client_settings: BTreeMap<String, String>,
    maintenance_fault: FaultRecord,
}

pub(super) fn run(
    context: &ScenarioContext,
    config: &ClientControllerConfig,
    compose: &ComposeServiceControl,
    raw_inputs: &str,
) -> Result<(), ScenarioError> {
    let binaries: BinaryProvenance = serde_json::from_str(raw_inputs)?;
    let baseline = query_version_identities(&config.studiofs_bin, &binaries.baseline_tag)?;
    let successor = query_version_identities(&binaries.candidate_path, "workspace")?;
    let manifest: RunManifest =
        serde_json::from_slice(&fs::read(context.sandbox.join("run.json"))?)?;
    let evidence = RunEvidence {
        backend: config.meta_backend(),
        binaries,
        compose_project: compose.project_name.clone(),
        compose_file_sha256: sha256_file(&compose.compose_file)?,
        service_images: compose_service_images(&fs::read_to_string(&compose.compose_file)?)
            .map_err(io::Error::other)?,
        allocated_ports: manifest.allocated_ports,
        volume: config.volume_name.clone(),
        bucket: config.s3.bucket.clone(),
        region: config.s3.region.clone(),
        client_settings: recorded_client_settings(&fast_sync_env()),
        maintenance_fault: if baseline.client_release != "0.2.5" {
            FaultRecord {
                name: "none".into(),
                description: String::new(),
            }
        } else {
            FaultRecord {
                name: CHECKPOINT_AND_PRUNE_FAULT.name.into(),
                description: MAINTENANCE_FAULT_DESCRIPTION.into(),
            }
        },
    };
    let mut pair = ReleasePairReport {
        pair_id: format!("{}-published-vs-workspace", baseline.client_release),
        baseline,
        successor,
        observed_protocol: ObservedProtocolState::default(),
        cells: Vec::new(),
    };
    let mut controller = Controller::new(config.clone(), SystemClientProcessExecutor);
    let exercised = exercise(
        context,
        config,
        compose,
        &evidence,
        &mut controller,
        &mut pair,
    );
    let cleanup = controller.unmount_all().map_err(ScenarioError::from);
    if let Err(error) = &cleanup
        && let Some(cell) = pair.cells.last_mut()
    {
        cell.status = CellStatus::Failed;
        record_op(
            &mut cell.operations,
            "pair_cleanup",
            CellStatus::Failed,
            matrix_error_detail(config, error),
        );
    }
    let result = finish_cleanup("mixed-release pair", exercised, cleanup);
    let pairs = vec![pair];
    let report = ForwardCompatMatrixReport {
        schema_version: 1,
        scenario: MOUNTED_FORWARD_COMPAT_MATRIX.into(),
        platform: current_platform_label().into(),
        generated_at: generated_at(Timestamp::now()),
        source_commit: Some(evidence.binaries.candidate_commit.clone()),
        source_dirty: Some(evidence.binaries.candidate_dirty),
        summary: MatrixSummary::from_pairs(&pairs),
        pairs,
        future_pairs_slot: "Additional released pairs use the pairs array.".into(),
        passed: result.is_ok(),
        mixed_release: Some(evidence),
    };
    write_matrix_report(&context.scenario_dir.join(MATRIX_ARTIFACT), &report)?;
    result.map_err(|error| io::Error::other(matrix_error_detail(config, &error)).into())
}

fn is_valid_sha256(hash: &str) -> bool {
    hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit())
}

fn missing_gap_event_types(observed: &[String]) -> Vec<&'static str> {
    REQUIRED_GAP_EVENT_TYPES
        .into_iter()
        .filter(|required| !observed.iter().any(|event| event == required))
        .collect()
}

fn release_patch(release: &str, prefix: &str) -> Option<u64> {
    let patch = release.strip_prefix(prefix)?;
    let number = patch.parse::<u64>().ok()?;
    (number.to_string() == patch).then_some(number)
}

/// Ordinary volumes stay at the baseline `shared write requirement` (1), while
/// newer releases such as 0.3.6+ may raise their maximum supported floor (`current`)
/// for explicitly activated volumes without raising `min_supported`.
fn compatible_write_requirement_identity(
    baseline: &serde_json::Value,
    successor: &serde_json::Value,
) -> bool {
    let write_req_name = studiofs_meta::version::SHARED_WRITE_REQUIREMENT.name;
    let (Some(base), Some(succ)) = (baseline.as_object(), successor.as_object()) else {
        return false;
    };
    if base.len() != 3 || succ.len() != 3 {
        return false;
    }
    if base.get("name").and_then(serde_json::Value::as_str) != Some(write_req_name)
        || succ.get("name").and_then(serde_json::Value::as_str) != Some(write_req_name)
    {
        return false;
    }
    let (Some(base_min), Some(base_cur), Some(succ_min), Some(succ_cur)) = (
        base.get("min_supported")
            .and_then(serde_json::Value::as_u64),
        base.get("current").and_then(serde_json::Value::as_u64),
        succ.get("min_supported")
            .and_then(serde_json::Value::as_u64),
        succ.get("current").and_then(serde_json::Value::as_u64),
    ) else {
        return false;
    };
    base_min >= 1
        && base_min <= base_cur
        && succ_min == base_min
        && succ_cur >= base_cur
        && i16::try_from(succ_cur).is_ok()
}

fn compatible_identities(
    baseline: &[serde_json::Value],
    successor: &[serde_json::Value],
    allow_additive_write_requirement: bool,
) -> bool {
    baseline.len() == successor.len()
        && baseline.iter().zip(successor).all(|(base, succ)| {
            base == succ
                || (allow_additive_write_requirement
                    && compatible_write_requirement_identity(base, succ))
        })
}

fn binary_check_failures(
    pair: &ReleasePairReport,
    provenance: &BinaryProvenance,
) -> Vec<&'static str> {
    let release = provenance.candidate_release.as_str();
    let candidate = release_patch(release, "0.3.");
    let supported_successor =
        release_patch(release, "0.2.").is_some_and(|n| n >= 6) || candidate.is_some();
    let tag = provenance.baseline_tag.as_str();
    let allowed = match tag {
        "v0.2.5" => true,
        "v0.2.8" => {
            candidate.is_some()
                && provenance.baseline_commit == "b4e2327c12dae232e92c3f31b35f7f37701fe451"
        }
        _ => release_patch(tag, "v0.3.")
            .zip(candidate)
            .is_some_and(|(base, patch)| patch > 0 && (base == 0 || base == patch - 1)),
    };
    [
        (
            tag.strip_prefix('v') == Some(pair.baseline.client_release.as_str()),
            "baseline client_release does not match the published tag",
        ),
        (
            pair.successor.client_release == provenance.candidate_release,
            "successor client_release does not match the workspace version",
        ),
        (
            supported_successor,
            "workspace version must be a 0.2.x release newer than 0.2.5 or a 0.3.x release",
        ),
        (
            pair.baseline.successor_build.is_none(),
            "baseline reports a synthetic successor build",
        ),
        (
            pair.successor.successor_build.is_none(),
            "successor reports a synthetic successor build",
        ),
        (
            pair.baseline.declared_changes.is_empty(),
            "baseline declares synthetic changes",
        ),
        (
            pair.successor.declared_changes.is_empty(),
            "successor declares synthetic changes",
        ),
        (
            pair.baseline.binary_sha256 != pair.successor.binary_sha256,
            "baseline and successor binaries are identical",
        ),
        (
            pair.baseline.binary_sha256 == provenance.baseline_sha256,
            "baseline binary SHA-256 differs from its provenance",
        ),
        (
            pair.successor.binary_sha256 == provenance.candidate_sha256,
            "successor binary SHA-256 differs from its provenance",
        ),
        (
            is_valid_sha256(&provenance.baseline_sha256),
            "baseline SHA-256 is not 64 hex digits",
        ),
        (
            is_valid_sha256(&provenance.candidate_sha256),
            "candidate SHA-256 is not 64 hex digits",
        ),
        (
            is_valid_sha256(&provenance.baseline_archive_sha256),
            "baseline archive SHA-256 is not 64 hex digits",
        ),
        (
            !provenance.candidate_dirty,
            "candidate is not built from a clean commit",
        ),
        (
            !provenance.candidate_commit.is_empty(),
            "candidate commit is empty",
        ),
        (
            !provenance.baseline_commit.is_empty(),
            "baseline commit is empty",
        ),
        (
            !provenance.baseline_archive.is_empty(),
            "baseline archive name is empty",
        ),
        (
            allowed,
            "unexpected published baseline tag, commit or candidate",
        ),
        (
            match tag {
                "v0.2.5" => provenance.baseline_redb.starts_with("4.4."),
                "v0.2.8" => provenance.baseline_redb == "5.0.0",
                _ => provenance.baseline_redb.starts_with("5."),
            },
            "unexpected published baseline redb version",
        ),
        (
            provenance.candidate_redb.starts_with("5."),
            "candidate redb is not 5.x",
        ),
        (
            !pair.baseline.identities.is_empty(),
            "baseline reports no persisted format identities",
        ),
        (
            compatible_identities(
                &pair.baseline.identities,
                &pair.successor.identities,
                candidate.is_some_and(|patch| patch >= 6),
            ),
            "released clients disagree on persisted format identities",
        ),
    ]
    .into_iter()
    .filter_map(|(passed, failure)| (!passed).then_some(failure))
    .collect()
}

fn verify_binaries(pair: &ReleasePairReport, provenance: &BinaryProvenance) -> io::Result<()> {
    let failures = binary_check_failures(pair, provenance);
    if failures.is_empty() {
        Ok(())
    } else {
        Err(io::Error::other(format!(
            "binary provenance checks failed: {}",
            failures.join("; ")
        )))
    }
}

pub(super) fn validate(
    report: &ForwardCompatMatrixReport,
    evidence: &RunEvidence,
    issues: &mut Vec<String>,
) {
    let [pair] = report.pairs.as_slice() else {
        issues.push("mixed-release mode requires exactly one pair".into());
        return;
    };
    let rolling = evidence.binaries.baseline_tag != "v0.2.5";
    let pg = evidence.backend == MetaBackend::Postgres;
    if (!rolling && !pg)
        || pair.pair_id != format!("{}-published-vs-workspace", pair.baseline.client_release)
    {
        issues.push(format!("unexpected mixed-release pair id {}", pair.pair_id));
    }
    if let Err(error) = verify_binaries(pair, &evidence.binaries) {
        issues.push(format!("invalid mixed-release {error}"));
    }
    if report.source_dirty != Some(false) {
        issues.push("mixed-release candidate must be built from a clean commit".into());
    }
    if report.source_commit.as_deref() != Some(evidence.binaries.candidate_commit.as_str()) {
        issues
            .push("mixed-release source_commit must match the candidate provenance commit".into());
    }
    if !rolling {
        if pair.observed_protocol.checkpoint_formats_observed != [4] {
            issues.push("mixed-release mode requires observed format-4 serving checkpoints".into());
        }
        let missing_events = missing_gap_event_types(&pair.observed_protocol.event_types_observed);
        if !missing_events.is_empty() {
            issues.push(format!(
                "mixed-release mode requires replayed event types {}",
                missing_events.join(", ")
            ));
        }
    }
    if evidence.client_settings.is_empty()
        || !evidence
            .client_settings
            .keys()
            .all(|name| RECORDED_CLIENT_SETTINGS.contains(&name.as_str()))
        || !evidence
            .client_settings
            .contains_key("STUDIOFS_PG_CHECKPOINT_MAX_VERSION_LAG")
    {
        issues.push(
            "mixed-release mode requires the allowlisted client settings, including the checkpoint lag"
                .into(),
        );
    }
    if !rolling
        && (evidence.maintenance_fault.name != CHECKPOINT_AND_PRUNE_FAULT.name
            || evidence.maintenance_fault.description.is_empty())
    {
        issues.push("mixed-release mode requires the checkpoint and prune fault record".into());
    }
    if evidence.compose_project.is_empty()
        || !is_valid_sha256(&evidence.compose_file_sha256)
        || evidence.volume.is_empty()
        || evidence.bucket.is_empty()
        || evidence.region.is_empty()
        || ![evidence.backend.service_name(), RUSTFS_SERVICE_NAME]
            .into_iter()
            .all(|service| {
                evidence.service_images.iter().any(|image| {
                    image.service == service
                        && (service != crate::infra::VALKEY_SERVICE_NAME
                            || image.image == crate::infra::VALKEY_IMAGE)
                }) && evidence
                    .allocated_ports
                    .iter()
                    .any(|port| port.service == service)
            })
    {
        issues.push("mixed-release mode requires PostgreSQL and RustFS Compose evidence".into());
    }
    let cells = if rolling {
        let mut names = vec![
            "rolling_release",
            if pg {
                "successor_expansion"
            } else {
                "pending_restart"
            },
            "writer_refusal",
        ];
        if pg {
            names.insert(0, "old_encrypted_payloads");
        }
        names
            .into_iter()
            .map(|name| (name, vec![name.into()]))
            .collect()
    } else {
        expected_cells()
    };
    if report.summary != MatrixSummary::from_pairs(&report.pairs)
        || pair.cells.len() != cells.len()
        || !cells
            .iter()
            .zip(&pair.cells)
            .all(|((id, operations), cell)| {
                cell.id == *id
                    && cell.status == CellStatus::Passed
                    && cell.operations.len() == operations.len()
                    && operations
                        .iter()
                        .zip(&cell.operations)
                        .all(|(name, op)| op.name == *name && op.status == CellStatus::Passed)
            })
    {
        issues.push("mixed-release mode requires all cells and operations to pass".into());
    }
}

fn exercise(
    context: &ScenarioContext,
    config: &ClientControllerConfig,
    compose: &ComposeServiceControl,
    evidence: &RunEvidence,
    controller: &mut Controller,
    pair: &mut ReleasePairReport,
) -> Result<(), ScenarioError> {
    verify_binaries(pair, &evidence.binaries)?;
    if evidence.binaries.baseline_tag != "v0.2.5" {
        return rolling_release(context, config, compose, evidence, controller, pair);
    }
    if config.meta_backend() != MetaBackend::Postgres {
        return Err(io::Error::other("0.2.5 requires PostgreSQL").into());
    }
    let original_contract = run_cell_with_contract(config, controller, pair, evidence)?;
    let baseline_mount = controller.client_by_name(BASE)?.mount_point.clone();
    let candidate_mount = controller.client_by_name(CANDIDATE)?.mount_point.clone();
    let mut observed = MixedObservations::default();

    run_cell(
        config,
        &mut pair.cells,
        READ_WRITE_CELL,
        "foreign_replay",
        |ops| {
            for Direction { writer, peer, .. } in DIRECTIONS {
                let writer_mount = &controller.client_by_name(writer)?.mount_point;
                let peer_mount = &controller.client_by_name(peer)?.mount_point;
                exercise_rw(writer, writer_mount, peer_mount)?;
                record_op(
                    ops,
                    &op_name(writer, RW_STEP),
                    CellStatus::Passed,
                    format!(
                        "{peer} observed mkdir, create, read, partial overwrite, truncate, rename, unlink and rmdir"
                    ),
                );
            }
            Ok("Both mounted releases verified each other's mutations".into())
        },
    )?;

    run_cell(
        config,
        &mut pair.cells,
        REPLAY_CELL,
        "checkpoint_and_catch_up",
        |ops| {
            for direction in DIRECTIONS {
                exercise_checkpoint_and_replay(config, controller, direction, &mut observed, ops)?;
            }
            Ok("Both releases bootstrapped a fresh cache from the other release's checkpoint and replayed its newer events".into())
        },
    )?;

    run_cell(
        config,
        &mut pair.cells,
        RESTART_CELL,
        "restart_and_publication",
        |ops| {
            for direction in DIRECTIONS {
                exercise_dirty_restart(config, compose, controller, direction, ops)?;
            }
            let converged = wait_for_convergence(
                &[
                    ClientMount::new(BASE, baseline_mount),
                    ClientMount::new(CANDIDATE, candidate_mount),
                ],
                context.scenario_dir.join("mixed-release-final-tree"),
                CONVERGENCE_TIMEOUT,
                POLL_INTERVAL,
            )?;
            fs::write(
                context.scenario_dir.join(FINAL_TREE_ARTIFACT),
                serde_json::to_vec_pretty(&serde_json::json!({
                    "snapshots": converged.snapshots,
                    "comparison": converged.comparison,
                }))?,
            )?;
            controller.unmount_all()?;
            let protocol = observe_protocol_state(config)?;
            let contract = observe_volume_contract(config, &protocol)?;
            if contract != original_contract {
                return Err(io::Error::other(format!(
                    "shared format, schema or policy changed: {original_contract:?} -> {contract:?}"
                ))
                .into());
            }
            let after_publication = observe_shared_state(config)?;
            for name in [BASE, CANDIDATE] {
                preflight(config, controller, name, "after-publication")?;
            }
            assert_shared_state_unchanged(
                config,
                &after_publication,
                "final compatibility and upgrade preflight",
            )?;
            // The final metadata_state no longer holds pruned events and
            // only implies the baseline checkpoint format, so record what
            // each direction observed directly.
            pair.observed_protocol = ObservedProtocolState {
                checkpoint_formats_observed: observed.checkpoint_formats.iter().copied().collect(),
                event_types_observed: observed.event_types.iter().cloned().collect(),
                ..protocol
            };
            record_op(
                ops,
                FINAL_OP,
                CellStatus::Passed,
                serde_json::to_string(&contract)?,
            );
            Ok(
                "Mounted trees converged and both stopped caches still pass upgrade preflight"
                    .into(),
            )
        },
    )
}

fn run_cell_with_contract(
    config: &ClientControllerConfig,
    controller: &mut Controller,
    pair: &mut ReleasePairReport,
    evidence: &RunEvidence,
) -> Result<VolumeContract, ScenarioError> {
    let mut original = None;
    run_cell(
        config,
        &mut pair.cells,
        PREFLIGHT_CELL,
        "compatibility_preflight",
        |ops| {
            controller.create_clients(ALL_CLIENTS)?;
            for name in [CANDIDATE, COLD_CANDIDATE] {
                controller
                    .set_client_bin_override(name, evidence.binaries.candidate_path.clone())?;
            }
            for name in ALL_CLIENTS {
                controller.set_client_env_overrides(name, fast_sync_env())?;
            }
            controller.init_first_client()?;
            controller.mount(BASE)?;
            let seed = b"published by v0.2.5 before the first workspace client mount";
            publish_marker(config, controller, BASE, "existing-volume.txt", seed)?;
            controller.unmount(BASE)?;
            let protocol = observe_protocol_state(config)?;
            let contract = observe_volume_contract(config, &protocol)?;
            let before_preflight = observe_shared_state(config)?;
            controller.discover(CANDIDATE)?;
            let base = controller.client_by_name(BASE)?;
            let candidate = controller.client_by_name(CANDIDATE)?;
            if base.cache_dir.canonicalize()? == candidate.cache_dir.canonicalize()?
                || base.local_metadata_db.canonicalize()?
                    == candidate.local_metadata_db.canonicalize()?
            {
                return Err(io::Error::other(
                    "mixed clients require distinct caches and redb databases",
                )
                .into());
            }
            for name in [BASE, CANDIDATE] {
                preflight(config, controller, name, "before-first-candidate-mount")?;
            }
            // Both clients are stopped. Hide the required component only for
            // this probe, then restore it before the positive remount.
            let fault = SqlFault {
                name: "missing mount schema component",
                install: "UPDATE studiofs_schema_components SET component = 'sfs983_hidden_core' WHERE component = 'core'",
                remove: "UPDATE studiofs_schema_components SET component = 'core' WHERE component = 'sfs983_hidden_core'",
            };
            with_sql_fault(config, &fault, || {
                let output = run_mount_expect_failure(
                    &evidence.binaries.candidate_path,
                    candidate,
                    &config.sandbox,
                    EXPECTED_FAIL_TIMEOUT,
                )?;
                assert_refusal(
                    "candidate mount without core schema",
                    &output,
                    &["schema_component_missing"],
                )
            })?;
            assert_shared_state_unchanged(
                config,
                &before_preflight,
                "0.2.5-created volume discovery and preflight",
            )?;
            controller.mount(BASE)?;
            controller.mount(CANDIDATE)?;
            expect_bytes(
                &controller.client_by_name(CANDIDATE)?.mount_point,
                "existing-volume.txt",
                seed,
            )?;
            record_op(
                ops,
                PREFLIGHT_OP,
                CellStatus::Passed,
                serde_json::to_string(&contract)?,
            );
            original = Some(contract);
            Ok("Published 0.2.5 seeded the volume and the workspace client read it after a no-op dry run".into())
        },
    )?;
    original.ok_or_else(|| io::Error::other("missing initial volume contract").into())
}

#[derive(Debug, PartialEq, Eq, Serialize)]
struct VolumeContract {
    metadata_format: i16,
    write_requirement: i16,
    policy_epoch: i64,
    publication_epoch: i64,
    requirements: serde_json::Value,
    settings_sha256: Option<String>,
    schema_components: Vec<SchemaComponentVersion>,
    encryption_enabled: bool,
    encryption_format: i16,
}

fn observe_volume_contract(
    config: &ClientControllerConfig,
    protocol: &ObservedProtocolState,
) -> Result<VolumeContract, ScenarioError> {
    let volume_name = config.volume_name.clone();
    with_pg_timeout(
        config,
        "read mixed-release volume contract",
        Some(PG_OBSERVATION_TIMEOUT),
        |client| async move {
            let row = client.query_one(
            "SELECT m.metadata_format_version, m.write_requirement, p.policy_epoch,
                    m.publication_epoch, p.requirements::text, encode(sha256(m.volume_settings), 'hex'),
                    v.encryption_enabled, v.encryption_format_version
             FROM volumes v JOIN metadata_state m ON m.vol = v.vol
             JOIN volume_protocol p ON p.vol = v.vol WHERE v.name = $1",
             &[&volume_name],
        ).await.map_err(pg_err("read mixed-release volume contract"))?;
            let decode = pg_err("decode mixed-release volume contract");
            let requirements: &str = row.try_get(4).map_err(&decode)?;
            Ok(VolumeContract {
                metadata_format: row.try_get(0).map_err(&decode)?,
                write_requirement: row.try_get(1).map_err(&decode)?,
                policy_epoch: row.try_get(2).map_err(&decode)?,
                publication_epoch: row.try_get(3).map_err(&decode)?,
                requirements: serde_json::from_str(requirements)?,
                settings_sha256: row.try_get(5).map_err(&decode)?,
                schema_components: protocol.schema_components.clone(),
                encryption_enabled: row.try_get(6).map_err(&decode)?,
                encryption_format: row.try_get(7).map_err(&decode)?,
            })
        },
    )
}

fn preflight(
    config: &ClientControllerConfig,
    controller: &Controller,
    client: &str,
    phase: &str,
) -> Result<(), ScenarioError> {
    let mut args = vec!["compatibility".into(), config.volume_name.clone()];
    if client == CANDIDATE {
        args.extend([
            "--cache-dir".into(),
            controller
                .client_by_name(client)?
                .cache_dir
                .display()
                .to_string(),
        ]);
    }
    let compatibility = controller.run_cli(client, &format!("{phase}-compatibility"), args)?;
    if client == CANDIDATE {
        // Discovery alone has no payload index.
        let report = &compatibility.stdout;
        let expected = if phase == "before-first-candidate-mount" {
            report.contains("Rolling upgrade: unknown\n  reason: cache_counters_unchecked")
        } else {
            report.lines().any(|line| line == "Rolling upgrade: ready")
        };
        if !expected {
            return Err(io::Error::other(format!(
                "{phase}: unexpected rolling upgrade readiness. See retained CLI logs"
            ))
            .into());
        }
    }
    // The published 0.2.5 binary predates the command split.
    let command = if client == BASE { "upgrade" } else { "mupdate" };
    let upgrade = controller.run_cli(
        client,
        &format!("{phase}-upgrade-dry-run"),
        vec![
            command.into(),
            config.volume_name.clone(),
            "--dry-run".into(),
        ],
    )?;
    // A successful CLI exit can also report an unsupported volume.
    let compatible_rw = |stdout: &str| stdout.lines().any(|line| line == "Overall: compatible_rw");
    if !compatible_rw(&compatibility.stdout)
        || !compatible_rw(&upgrade.stdout)
        || !upgrade
            .stdout
            .contains("Schema migrations to apply:\n  none\n")
        || !upgrade.stdout.contains(&format!(
            "Volume format: local 7, shared 7; {command} writes 7."
        ))
    {
        return Err(io::Error::other(format!("{client} {phase}: expected compatible_rw, no schema migrations and format 7 unchanged. See retained CLI logs")).into());
    }
    Ok(())
}

fn expect_bytes(mount: &Path, name: &str, bytes: &[u8]) -> Result<(), ScenarioError> {
    wait_for_matrix_state(
        &format!("{} to read {name}", mount.display()),
        CONVERGENCE_TIMEOUT,
        |deadline| match bounded_mounted_read(
            mount.join(name),
            name,
            remaining_observation_time(deadline),
        ) {
            Ok(observed) => Ok(observed == bytes),
            Err(ScenarioError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        },
    )
}

fn expect_absent(mount: &Path, name: &str) -> Result<(), ScenarioError> {
    wait_for_matrix_state(
        &format!("{} to lose {name}", mount.display()),
        CONVERGENCE_TIMEOUT,
        |deadline| match bounded_mounted_metadata(
            mount.join(name),
            name,
            remaining_observation_time(deadline),
        ) {
            Err(ScenarioError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(true),
            Ok(_) => Ok(false),
            Err(error) => Err(error),
        },
    )
}

fn exercise_rw(writer: &str, mount: &Path, peer: &Path) -> Result<(), ScenarioError> {
    let src = format!("{writer}/original.txt");
    let dst = format!("{writer}/renamed.txt");
    let dir = mount.join(writer);
    let path = mount.join(&src);
    let create_path = path.clone();
    run_bounded_mounted_io("mkdir and create", CONVERGENCE_TIMEOUT, move || {
        fs::create_dir(dir)?;
        write_sync(&create_path, b"original tail")
    })?;
    expect_bytes(peer, &src, b"original tail")?;

    let modify_path = path.clone();
    run_bounded_mounted_io("partial overwrite", CONVERGENCE_TIMEOUT, move || {
        let mut file = mounted_write_barrier_open_options().open(modify_path)?;
        file.write_all(b"updated!")?;
        file.sync_all()
    })?;
    expect_bytes(peer, &src, b"updated! tail")?;

    let truncate_path = path.clone();
    run_bounded_mounted_io("truncate", CONVERGENCE_TIMEOUT, move || {
        let file = mounted_write_barrier_open_options().open(truncate_path)?;
        file.set_len(8)?;
        file.sync_all()
    })?;
    expect_bytes(peer, &src, b"updated!")?;

    let renamed = mount.join(&dst);
    let target = renamed.clone();
    run_bounded_mounted_io("rename", CONVERGENCE_TIMEOUT, move || {
        fs::rename(path, target)
    })?;
    expect_bytes(peer, &dst, b"updated!")?;
    expect_absent(peer, &src)?;

    run_bounded_mounted_io("unlink", CONVERGENCE_TIMEOUT, move || {
        fs::remove_file(renamed)
    })?;
    expect_absent(peer, &dst)?;
    let dir = mount.join(writer);
    run_bounded_mounted_io("rmdir", CONVERGENCE_TIMEOUT, move || fs::remove_dir(dir))?;
    expect_absent(peer, writer)
}

fn publish_marker(
    config: &ClientControllerConfig,
    controller: &Controller,
    writer: &str,
    name: &str,
    bytes: &[u8],
) -> Result<i64, ScenarioError> {
    let before = observe_metadata_version(config, PG_OBSERVATION_TIMEOUT)?;
    write_marker(&controller.client_by_name(writer)?.mount_point, name, bytes)?;
    wait_for_published_write(controller, writer, config, before)?;
    observe_metadata_version(config, PG_OBSERVATION_TIMEOUT)
}

fn write_marker(mount: &Path, name: &str, bytes: &[u8]) -> Result<(), ScenarioError> {
    let path = mount.join(name);
    let payload = bytes.to_vec();
    run_bounded_mounted_io(name, CONVERGENCE_TIMEOUT, move || {
        write_sync(&path, &payload)
    })
}

/// Entries the writer creates before the checkpoint, which the warm peer sees
/// and which the writer then truncates, renames, unlinks and removes while
/// the peer is stopped and no checkpoint may cover the gap.
struct ReplayGapFixture {
    dir: String,
    truncated: String,
    rename_src: String,
    rename_dst: String,
    unlinked: String,
    removed_dir: String,
}

const GAP_TRUNCATE_BYTES: &[u8] = b"truncated in the warm replay gap";
const GAP_TRUNCATED_LEN: usize = 9;
const GAP_RENAME_BYTES: &[u8] = b"renamed in the warm replay gap";
const GAP_UNLINK_BYTES: &[u8] = b"unlinked in the warm replay gap";

impl ReplayGapFixture {
    fn new(writer: &str) -> Self {
        let dir = format!("{writer}-replay-gap");
        Self {
            truncated: format!("{dir}/truncated.txt"),
            rename_src: format!("{dir}/rename-src.txt"),
            rename_dst: format!("{dir}/rename-dst.txt"),
            unlinked: format!("{dir}/unlinked.txt"),
            removed_dir: format!("{dir}/removed-dir"),
            dir,
        }
    }

    fn create(&self, mount: &Path) -> Result<(), ScenarioError> {
        let dir = mount.join(&self.dir);
        let files = [
            (mount.join(&self.truncated), GAP_TRUNCATE_BYTES),
            (mount.join(&self.rename_src), GAP_RENAME_BYTES),
            (mount.join(&self.unlinked), GAP_UNLINK_BYTES),
        ];
        let removed_dir = mount.join(&self.removed_dir);
        run_bounded_mounted_io(
            "create replay-gap fixtures",
            CONVERGENCE_TIMEOUT,
            move || {
                fs::create_dir(dir)?;
                for (path, bytes) in files {
                    write_sync(&path, bytes)?;
                }
                fs::create_dir(removed_dir)
            },
        )
    }

    fn expect_seen(&self, mount: &Path) -> Result<(), ScenarioError> {
        expect_bytes(mount, &self.truncated, GAP_TRUNCATE_BYTES)?;
        expect_bytes(mount, &self.rename_src, GAP_RENAME_BYTES)?;
        expect_bytes(mount, &self.unlinked, GAP_UNLINK_BYTES)?;
        expect_entries(
            mount,
            &self.dir,
            &[
                "removed-dir",
                "rename-src.txt",
                "truncated.txt",
                "unlinked.txt",
            ],
        )
    }

    fn mutate(&self, mount: &Path) -> Result<(), ScenarioError> {
        let truncated = mount.join(&self.truncated);
        let rename_src = mount.join(&self.rename_src);
        let rename_dst = mount.join(&self.rename_dst);
        let unlinked = mount.join(&self.unlinked);
        let removed_dir = mount.join(&self.removed_dir);
        run_bounded_mounted_io(
            "truncate, rename, unlink and rmdir in the replay gap",
            CONVERGENCE_TIMEOUT,
            move || {
                let file = mounted_write_barrier_open_options().open(truncated)?;
                file.set_len(GAP_TRUNCATED_LEN as u64)?;
                file.sync_all()?;
                drop(file);
                fs::rename(rename_src, rename_dst)?;
                fs::remove_file(unlinked)?;
                fs::remove_dir(removed_dir)
            },
        )
    }

    fn expect_mutated(&self, mount: &Path) -> Result<(), ScenarioError> {
        expect_bytes(
            mount,
            &self.truncated,
            &GAP_TRUNCATE_BYTES[..GAP_TRUNCATED_LEN],
        )?;
        expect_bytes(mount, &self.rename_dst, GAP_RENAME_BYTES)?;
        expect_absent(mount, &self.rename_src)?;
        expect_absent(mount, &self.unlinked)?;
        expect_absent(mount, &self.removed_dir)?;
        expect_entries(mount, &self.dir, &["rename-dst.txt", "truncated.txt"])
    }
}

/// Waits until `dir` lists exactly `expected` (sorted names).
fn expect_entries(mount: &Path, dir: &str, expected: &[&str]) -> Result<(), ScenarioError> {
    wait_for_matrix_state(
        &format!("{} to list {dir} as {expected:?}", mount.display()),
        CONVERGENCE_TIMEOUT,
        |deadline| match bounded_mounted_read_dir_names(
            mount.join(dir),
            dir,
            remaining_observation_time(deadline),
        ) {
            Ok(names) => {
                let mut names: Vec<_> = names
                    .iter()
                    .map(|name| name.to_string_lossy().into_owned())
                    .collect();
                names.sort();
                Ok(names == expected)
            }
            Err(ScenarioError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(false),
            Err(error) => Err(error),
        },
    )
}

fn exercise_checkpoint_and_replay(
    config: &ClientControllerConfig,
    controller: &mut Controller,
    Direction { writer, peer, cold }: Direction,
    observed: &mut MixedObservations,
    ops: &mut Vec<OperationRecord>,
) -> Result<(), ScenarioError> {
    controller.unmount(peer)?;
    // Created before the checkpoint marker so the covering checkpoint and the
    // warm peer both hold them before the gap mutates them.
    let gap = ReplayGapFixture::new(writer);
    gap.create(&controller.client_by_name(writer)?.mount_point)?;
    let checkpoint_marker = format!("{writer}-checkpoint.txt");
    let payload = format!("checkpoint payload written by {writer}");
    let version = publish_marker(
        config,
        controller,
        writer,
        &checkpoint_marker,
        payload.as_bytes(),
    )?;
    wait_for_matrix_state(
        "checkpoint and pruning covering the marker",
        SNAPSHOT_TIMEOUT,
        |deadline| {
            let volume = config.volume_name.clone();
            with_pg_timeout(
                config,
                "read serving checkpoint",
                Some(remaining_observation_time(deadline)),
                |client| async move {
                    let row = client
                        .query_one(
                            "SELECT m.checkpoint_version >= $2 AND m.event_log_prune_floor >= $2
                        AND m.checkpoint_publication_state = 'published'
                 FROM metadata_state m JOIN volumes v ON v.vol = m.vol WHERE v.name = $1",
                            &[&volume, &version],
                        )
                        .await
                        .map_err(pg_err("read serving checkpoint"))?;
                    row.try_get(0).map_err(pg_err("decode serving checkpoint"))
                },
            )
        },
    )?;
    // Only the writer is mounted here, so the covering checkpoint is its own.
    let serving = observe_serving_checkpoint(config)?;
    if serving.encoding.format != 4
        || serving.checkpoint_version < version
        || serving.alternative_encodings != 0
    {
        return Err(io::Error::other(format!(
            "expected {writer} to publish a format-4 serving checkpoint covering {version} with no alternative encodings; observed {serving:?}"
        ))
        .into());
    }
    observed.checkpoint_formats.insert(serving.encoding.format);
    verify_cold_files(
        controller,
        cold,
        &[(&checkpoint_marker, payload.as_bytes())],
    )?;
    let database = &controller.client_by_name(cold)?.local_metadata_db;
    inspect_remote_marker(database, &checkpoint_marker, payload.as_bytes())?;
    record_op(
        ops,
        &op_name(writer, CHECKPOINT_STEP),
        CellStatus::Passed,
        format!(
            "{cold} read {writer}'s serving checkpoint {} (format {}, schema {}) after pruning through {version}; raw object validated as uncompressed STFS v2 inside SFEC v1 (volume compression off), sha256={}",
            serving.checkpoint_version,
            serving.encoding.format,
            serving.encoding.schema,
            bytes_sha256(payload.as_bytes())
        ),
    );

    // Bring the warm reader to the checkpoint, then stop it to create a replay gap.
    controller.mount(peer)?;
    let peer_mount = controller.client_by_name(peer)?.mount_point.clone();
    expect_bytes(&peer_mount, &checkpoint_marker, payload.as_bytes())?;
    gap.expect_seen(&peer_mount)?;
    controller.unmount(peer)?;
    let replay_marker = format!("{writer}-warm-replay.txt");
    let replay_payload = format!("event replay payload written by {writer}");
    let (version, count, event_types) =
        with_sql_fault(config, &CHECKPOINT_AND_PRUNE_FAULT, || {
            let before = observe_metadata_version(config, PG_OBSERVATION_TIMEOUT)?;
            gap.mutate(&controller.client_by_name(writer)?.mount_point)?;
            // The marker publishes after the gap mutations, and its publication
            // wait requires every earlier local change to be acknowledged.
            let version = publish_marker(
                config,
                controller,
                writer,
                &replay_marker,
                replay_payload.as_bytes(),
            )?;
            let (count, event_types) = verify_event_wire(config, before, version)?;
            let missing = missing_gap_event_types(&event_types);
            if !missing.is_empty() {
                return Err(io::Error::other(format!(
                    "warm replay gap lacks {missing:?}; retained event types {event_types:?}"
                ))
                .into());
            }
            let protocol = observe_protocol_state(config)?;
            if protocol
                .checkpoint_version
                .is_none_or(|checkpoint| checkpoint > before)
            {
                return Err(
                    io::Error::other("a new checkpoint covered the warm replay gap").into(),
                );
            }
            controller.mount(peer)?;
            expect_bytes(&peer_mount, &replay_marker, replay_payload.as_bytes())?;
            gap.expect_mutated(&peer_mount)?;
            Ok((version, count, event_types))
        })?;
    let event_list = event_types.join(", ");
    observed.event_types.extend(event_types);
    record_op(
        ops,
        &op_name(writer, WARM_REPLAY_STEP),
        CellStatus::Passed,
        format!(
            "{peer} caught up through version {version} without a covering checkpoint and observed the gap's truncate, rename, unlink and rmdir; verified {count} retained event envelopes use SFS-EVT v1 ({event_list})"
        ),
    );
    Ok(())
}

fn verify_event_wire(
    config: &ClientControllerConfig,
    before: i64,
    after: i64,
) -> Result<(i64, Vec<String>), ScenarioError> {
    let volume = config.volume_name.clone();
    with_pg_timeout(
        config,
        "inspect event envelopes",
        Some(PG_OBSERVATION_TIMEOUT),
        |client| async move {
            let row = client.query_one(
            "SELECT count(*), bool_and(substring(e.event_payload FROM 1 FOR 8) = decode('5346532d45565401', 'hex')),
                    array_agg(DISTINCT e.event_type ORDER BY e.event_type)
             FROM event_log e JOIN volumes v ON e.vol = v.vol
             WHERE v.name = $1 AND e.batch_version > $2 AND e.batch_version <= $3",
            &[&volume, &before, &after],
        ).await.map_err(pg_err("inspect event envelopes"))?;
            let decode = pg_err("decode event envelopes");
            let count: i64 = row.try_get(0).map_err(&decode)?;
            if count == 0 || row.try_get::<_, Option<bool>>(1).map_err(&decode)? != Some(true) {
                return Err(io::Error::other(
                    "expected nonzero SFS-EVT v1 rows in the warm replay gap",
                )
                .into());
            }
            let event_types: Option<Vec<String>> = row.try_get(2).map_err(&decode)?;
            Ok((count, event_types.unwrap_or_default()))
        },
    )
}

/// Evidence gathered while each direction's events and checkpoint were live.
#[derive(Debug, Default)]
struct MixedObservations {
    checkpoint_formats: BTreeSet<i16>,
    event_types: BTreeSet<String>,
}

#[derive(Debug)]
struct ServingCheckpointObservation {
    checkpoint_version: i64,
    encoding: CheckpointEncoding,
    alternative_encodings: i64,
}

/// Reads the published `metadata_state` checkpoint slot and decodes its
/// encoding from the checkpoint bytes, after the same descriptor validation a
/// bootstrapping client performs.
fn observe_serving_checkpoint(
    config: &ClientControllerConfig,
) -> Result<ServingCheckpointObservation, ScenarioError> {
    let volume = config.volume_name.clone();
    with_pg_timeout(
        config,
        "read serving checkpoint descriptor",
        Some(PG_OBSERVATION_TIMEOUT),
        |client| async move {
            let row = client
                .query_one(
                    "SELECT v.vol, v.uuid, m.metadata_format_version, m.version,
                            m.checkpoint_version, m.snapshot, m.checkpoint_sha256, m.format_info,
                            m.checkpoint_publication_state, m.checkpoint_generation
                     FROM volumes v JOIN metadata_state m ON m.vol = v.vol WHERE v.name = $1",
                    &[&volume],
                )
                .await
                .map_err(pg_err("read serving checkpoint descriptor"))?;
            let decode = pg_err("decode serving checkpoint descriptor");
            let volume_id: i64 = row.try_get(0).map_err(&decode)?;
            let metadata_format: i16 = row.try_get(2).map_err(&decode)?;
            let descriptor = BootstrapCheckpointDescriptor {
                volume_id,
                volume_uuid: row.try_get(1).map_err(&decode)?,
                metadata_format_version: u16::try_from(metadata_format)
                    .map_err(|_| io::Error::other("negative metadata format version"))?,
                remote_head_version: row.try_get(3).map_err(&decode)?,
                checkpoint_version: row.try_get(4).map_err(&decode)?,
                checkpoint_encoding: None,
                checkpoint_bytes: row
                    .try_get::<_, Option<Vec<u8>>>(5)
                    .map_err(&decode)?
                    .unwrap_or_default(),
                checkpoint_sha256: row
                    .try_get::<_, Option<Vec<u8>>>(6)
                    .map_err(&decode)?
                    .unwrap_or_default(),
                format_info_bytes: row
                    .try_get::<_, Option<Vec<u8>>>(7)
                    .map_err(&decode)?
                    .unwrap_or_default(),
                publication_state: row.try_get(8).map_err(&decode)?,
                publication_generation: row.try_get(9).map_err(&decode)?,
            };
            let encoding = descriptor.validated_encoding().map_err(|error| {
                io::Error::other(format!("serving checkpoint failed validation: {error}"))
            })?;
            let alternative_encodings = optional_pg_observation(
                client
                    .query_one(
                        "SELECT count(*) FROM serving_checkpoint_encodings WHERE vol = $1",
                        &[&volume_id],
                    )
                    .await,
                "count serving checkpoint encodings",
            )?
            .map(|row| row.try_get::<_, i64>(0))
            .transpose()
            .map_err(&decode)?
            .unwrap_or(0);
            Ok(ServingCheckpointObservation {
                checkpoint_version: descriptor.checkpoint_version,
                encoding,
                alternative_encodings,
            })
        },
    )
}

fn raw_operator(format: &studiofs_meta::schema::FormatInfo) -> io::Result<opendal::Operator> {
    let s3 = opendal::services::S3::default()
        .endpoint(&format.endpoint)
        .bucket(&format.bucket)
        .access_key_id(&format.access_key)
        .secret_access_key(&format.secret_key)
        .region(&format.region)
        .disable_config_load()
        .disable_ec2_metadata();
    studiofs_data::http::s3_operator(s3).map_err(io::Error::other)
}

fn inspect_remote_marker(
    database: &Path,
    marker: &str,
    expected: &[u8],
) -> Result<(), ScenarioError> {
    use studiofs_data::compression::decode_object;
    use studiofs_data::crypto::{ObjectCipher, VolumeMasterKey};
    use studiofs_data::envelope::SfecEnvelope;
    use studiofs_data::object::{ObjectHeader, format_object_fragment_keys};
    use studiofs_meta::MetaFormat;

    let (_, slices) = offline_sentinel(database, Path::new(marker), expected.len())?;
    let objects: BTreeSet<_> = slices
        .iter()
        .filter_map(|span| span.payload.as_ref().map(|payload| payload.object_id))
        .collect();
    let Some(id) = objects.first().copied().filter(|_| objects.len() == 1) else {
        return Err(io::Error::other(
            "checkpoint marker should reference one remote payload object",
        )
        .into());
    };
    let format = RedbMetaEngine::open_read_only(database)
        .and_then(|meta| meta.get_format_info())
        .map_err(io::Error::other)?;
    let prefix = if format.data_prefix.is_empty() {
        format!("{}/objects/", format.name)
    } else {
        format.data_prefix.clone()
    };
    let keys = format_object_fragment_keys(&prefix, id);
    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    runtime.block_on(async {
        tokio::time::timeout(CONVERGENCE_TIMEOUT, async {
            let operator = raw_operator(&format)?;
            let cipher = ObjectCipher::new(
                &VolumeMasterKey::from_bytes(format.encryption.volume_master_key),
                &format.uuid,
            )
            .map_err(io::Error::other)?;
            // The tiny marker occupies the first fragment. Each fragment has
            // its own envelope, including the two empty trailing fragments.
            for (index, key) in keys.iter().enumerate() {
                let sealed = operator.read(key).await.map_err(io::Error::other)?;
                let envelope = SfecEnvelope::parse(sealed.clone()).map_err(io::Error::other)?;
                if envelope.header_bytes().get(4..6) != Some(&[1, 0]) {
                    return Err(io::Error::other(
                        "unexpected SFEC version for checkpoint marker",
                    ));
                }
                let stfs = cipher
                    .decrypt_object(sealed, key, 1)
                    .map_err(io::Error::other)?;
                let header = ObjectHeader::from_bytes(&stfs).map_err(io::Error::other)?;
                let expected_fragment = if index == 0 { expected } else { &[] };
                if header.version != 2
                    || decode_object(stfs)
                        .await
                        .map_err(io::Error::other)?
                        .as_ref()
                        != expected_fragment
                {
                    return Err(io::Error::other(
                        "expected checkpoint marker fragments in raw STFS v2",
                    ));
                }
            }
            Ok(())
        })
        .await
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::TimedOut,
                "remote payload inspection timed out",
            )
        })?
    })?;
    Ok(())
}

fn exercise_dirty_restart(
    config: &ClientControllerConfig,
    compose: &ComposeServiceControl,
    controller: &mut Controller,
    Direction { writer, peer, .. }: Direction,
    ops: &mut Vec<OperationRecord>,
) -> Result<(), ScenarioError> {
    wait_for_sync_safe(controller, writer)?;
    wait_for_sync_safe(controller, peer)?;
    let version = observe_metadata_version(config, PG_OBSERVATION_TIMEOUT)?;
    let writer_mount = controller.client_by_name(writer)?.mount_point.clone();
    let peer_mount = controller.client_by_name(peer)?.mount_point.clone();
    let marker = format!("{writer}-dirty-restart.bin");
    let bytes = deterministic_bytes(64 * 1024, if writer == BASE { 23 } else { 29 });
    let mut services = Vec::new();
    let recovery = (|| {
        for service in [RUSTFS_SERVICE_NAME, POSTGRES_SERVICE_NAME] {
            services.push(service);
            compose.stop_service(service, &SystemCommandExecutor)?;
        }
        write_marker(&writer_mount, &marker, &bytes)?;
        expect_bytes(&writer_mount, &marker, &bytes)?;
        wait_for_dirty_marker(controller, writer, bytes.len())?;
        controller.force_kill(writer)?;
        // Require live mount admission on both releases. S3 stays unavailable
        // until the writer has recovered the pending upload.
        compose.start_service(POSTGRES_SERVICE_NAME, &SystemCommandExecutor)?;
        services.retain(|service| *service != POSTGRES_SERVICE_NAME);
        controller.remount_until_lifecycle_ready(writer)?;
        expect_bytes(&writer_mount, &marker, &bytes)?;
        // The pending upload, not the peer's view, proves the bytes
        // were still unpublished across the restart.
        wait_for_dirty_marker(controller, writer, bytes.len())
    })();
    let mut restore = Ok(());
    for service in services {
        let started = compose
            .start_service(service, &SystemCommandExecutor)
            .map_err(Into::into);
        restore = finish_cleanup(service, restore, started);
    }
    finish_cleanup("mixed-release offline restart", recovery, restore)?;
    wait_for_published_write(controller, writer, config, version)?;
    expect_bytes(&peer_mount, &marker, &bytes)?;
    record_op(
        ops,
        &op_name(writer, DIRTY_RESTART_STEP),
        CellStatus::Passed,
        format!(
            "one pending upload survived an S3-offline process restart and published to reconnected {peer}; sha256={}",
            bytes_sha256(&bytes)
        ),
    );
    Ok(())
}

fn wait_for_dirty_marker(
    controller: &Controller,
    writer: &str,
    bytes: usize,
) -> Result<(), ScenarioError> {
    wait_for_matrix_state(
        "unpublished local restart marker",
        CONVERGENCE_TIMEOUT,
        |deadline| {
            let runtime = controller
                .runtime_snapshot_with_timeout(writer, remaining_observation_time(deadline))?;
            Ok(runtime["upload"]["pending_uploads"] == 1
                && runtime["upload"]["pending_upload_bytes"] == bytes)
        },
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mixed_report_requires_real_identities_and_each_operation() {
        let identity = |release: &str, sha: &str| BinaryIdentityRecord {
            label: release.into(),
            client_release: release.into(),
            binary_sha256: sha.repeat(64),
            successor_build: None,
            identities: vec![serde_json::json!({"name": "shared volume format", "current": 7})],
            declared_changes: Vec::new(),
        };
        let pair = ReleasePairReport {
            pair_id: PAIR_ID.into(),
            baseline: identity("0.2.5", "a"),
            successor: identity("0.2.7", "b"),
            observed_protocol: ObservedProtocolState {
                checkpoint_formats_observed: vec![4],
                event_types_observed: REQUIRED_GAP_EVENT_TYPES
                    .iter()
                    .map(|name| (*name).into())
                    .chain(["set_xattr".into()])
                    .collect(),
                ..ObservedProtocolState::default()
            },
            cells: expected_cells()
                .into_iter()
                .map(|(id, operations)| MatrixCellReport {
                    id: id.into(),
                    category: "test".into(),
                    status: CellStatus::Passed,
                    duration_ms: 1,
                    detail: "test".into(),
                    operations: operations
                        .into_iter()
                        .map(|name| OperationRecord {
                            name,
                            status: CellStatus::Passed,
                            detail: "test".into(),
                        })
                        .collect(),
                })
                .collect(),
        };
        let services = [POSTGRES_SERVICE_NAME, RUSTFS_SERVICE_NAME];
        let mut report = ForwardCompatMatrixReport {
            schema_version: 1,
            scenario: MOUNTED_FORWARD_COMPAT_MATRIX.into(),
            platform: "macos-fuse".into(),
            generated_at: String::new(),
            source_commit: Some("candidate-commit".into()),
            source_dirty: Some(false),
            summary: MatrixSummary::from_pairs(std::slice::from_ref(&pair)),
            pairs: vec![pair],
            future_pairs_slot: String::new(),
            passed: true,
            mixed_release: Some(RunEvidence {
                backend: MetaBackend::Postgres,
                binaries: BinaryProvenance {
                    candidate_path: PathBuf::from("target/debug/studiofs"),
                    candidate_release: "0.2.7".into(),
                    candidate_sha256: "b".repeat(64),
                    candidate_commit: "candidate-commit".into(),
                    candidate_dirty: false,
                    candidate_redb: "5.0.0".into(),
                    baseline_sha256: "a".repeat(64),
                    baseline_tag: "v0.2.5".into(),
                    baseline_commit: "baseline-commit".into(),
                    baseline_archive: "published.tar.gz".into(),
                    baseline_archive_sha256: "c".repeat(64),
                    baseline_redb: "4.4.0".into(),
                },
                compose_project: "studiofs-e2e".into(),
                compose_file_sha256: "d".repeat(64),
                service_images: services
                    .iter()
                    .map(|name| ComposeServiceImage {
                        service: (*name).into(),
                        image: (*name).into(),
                    })
                    .collect(),
                allocated_ports: services
                    .iter()
                    .map(|name| ServicePort {
                        service: (*name).into(),
                        host: "127.0.0.1".into(),
                        host_port: 12345,
                        container_port: 12345,
                        env_var: format!("{name}_PORT"),
                    })
                    .collect(),
                volume: "existing-volume".into(),
                bucket: "test-bucket".into(),
                region: "test-region".into(),
                client_settings: recorded_client_settings(&fast_sync_env()),
                maintenance_fault: FaultRecord {
                    name: CHECKPOINT_AND_PRUNE_FAULT.name.into(),
                    description: MAINTENANCE_FAULT_DESCRIPTION.into(),
                },
            }),
        };
        let serialized = serde_json::to_vec(&report).unwrap();
        assert_eq!(
            serde_json::from_slice::<ForwardCompatMatrixReport>(&serialized).unwrap(),
            report
        );
        assert!(validate_matrix_report(&report).is_empty());

        let mut rolling = report.clone();
        let pair = &mut rolling.pairs[0];
        pair.baseline.client_release = "0.2.8".into();
        pair.pair_id = "0.2.8-published-vs-workspace".into();
        pair.successor.client_release = "0.3.1".into();
        let bins = &mut rolling.mixed_release.as_mut().unwrap().binaries;
        bins.baseline_tag = "v0.2.8".into();
        bins.baseline_commit = "b4e2327c12dae232e92c3f31b35f7f37701fe451".into();
        bins.baseline_redb = "5.0.0".into();
        bins.candidate_release = "0.3.1".into();
        for (cell, name) in pair.cells.iter_mut().zip([
            "old_encrypted_payloads",
            "rolling_release",
            "successor_expansion",
            "writer_refusal",
        ]) {
            cell.id = name.into();
            cell.operations.truncate(1);
            cell.operations[0].name = name.into();
        }
        assert!(validate_matrix_report(&rolling).is_empty());
        for (base, candidate, valid) in [
            ("0.3.0", "0.3.1", true),
            ("0.3.0", "0.3.4", true),
            ("0.3.3", "0.3.4", true),
            ("0.3.10", "0.3.11", true),
            ("0.3.2", "0.3.4", false),
            ("0.3.4", "0.3.4", false),
            ("0.3.03", "0.3.4", false),
            ("0.3.0", "0.3.0", false),
        ] {
            let mut patch = rolling.clone();
            let pair = &mut patch.pairs[0];
            pair.baseline.client_release = base.into();
            pair.pair_id = format!("{base}-published-vs-workspace");
            pair.successor.client_release = candidate.into();
            let inputs = &mut patch.mixed_release.as_mut().unwrap().binaries;
            inputs.baseline_tag = format!("v{base}");
            inputs.baseline_redb = "5.0.1".into();
            inputs.candidate_release = candidate.into();
            let issues = validate_matrix_report(&patch);
            assert_eq!(
                issues.is_empty(),
                valid,
                "{base} -> {candidate}: {issues:?}"
            );
            patch.pairs[0].baseline.client_release = "0.2.8".into();
            assert!(!validate_matrix_report(&patch).is_empty());
        }
        let mut altered = rolling.clone();
        altered.mixed_release.as_mut().unwrap().backend = MetaBackend::Valkey;
        assert!(!validate_matrix_report(&altered).is_empty());
        rolling.pairs[0].cells[0].operations[0].status = CellStatus::Skipped;
        assert!(!validate_matrix_report(&rolling).is_empty());
        rolling.pairs[0].cells[0].operations.clear();
        assert!(!validate_matrix_report(&rolling).is_empty());

        let mut pair = report.pairs[0].clone();
        let mut provenance = report.mixed_release.as_ref().unwrap().binaries.clone();
        for release in ["0.2.6", "0.2.5", "0.2.8"] {
            pair.successor.client_release = release.into();
            assert_eq!(
                binary_check_failures(&pair, &provenance),
                ["successor client_release does not match the workspace version"],
                "{release}"
            );
        }
        for release in [
            "0.2.5",
            "0.2.4",
            "0.4.0",
            "0.3.",
            "0.3.01",
            "0.2.7-dev.1",
            "0.2.07",
            "0.2.+7",
        ] {
            pair.successor.client_release = release.into();
            provenance.candidate_release = release.into();
            assert_eq!(
                binary_check_failures(&pair, &provenance),
                ["workspace version must be a 0.2.x release newer than 0.2.5 or a 0.3.x release"],
                "{release}"
            );
        }
        for release in ["0.2.6", "0.2.17", "0.3.0", "0.3.12"] {
            pair.successor.client_release = release.into();
            provenance.candidate_release = release.into();
            assert!(
                binary_check_failures(&pair, &provenance).is_empty(),
                "{release}"
            );
        }

        let mut synthetic = report.clone();
        synthetic.pairs[0].successor.successor_build = Some(EXPECTED_SUCCESSOR_MARKER.into());
        assert!(
            validate_matrix_report(&synthetic)
                .iter()
                .any(|issue| issue.contains("provenance"))
        );
        let mut mismatched_format = report.clone();
        mismatched_format.pairs[0].successor.identities[0]["current"] = 8.into();
        assert!(!validate_matrix_report(&mismatched_format).is_empty());
        let mut dirty = report.clone();
        if let Some(evidence) = dirty.mixed_release.as_mut() {
            evidence.binaries.candidate_dirty = true;
            let error = verify_binaries(&dirty.pairs[0], &evidence.binaries)
                .unwrap_err()
                .to_string();
            assert!(error.contains("clean commit"), "{error}");
        }
        dirty.source_dirty = Some(true);
        assert!(
            validate_matrix_report(&dirty)
                .iter()
                .any(|issue| issue.contains("clean commit"))
        );
        let mut mismatched_commit = report.clone();
        mismatched_commit.source_commit = Some("other-commit".into());
        assert!(
            validate_matrix_report(&mismatched_commit)
                .iter()
                .any(|issue| issue.contains("source_commit"))
        );
        let mut bad_compose_hash = report.clone();
        if let Some(evidence) = bad_compose_hash.mixed_release.as_mut() {
            evidence.compose_file_sha256 = "not-a-sha".into();
        }
        assert!(
            validate_matrix_report(&bad_compose_hash)
                .iter()
                .any(|issue| issue.contains("Compose evidence"))
        );
        let mut vacuous_checkpoint = report.clone();
        vacuous_checkpoint.pairs[0].observed_protocol = ObservedProtocolState::default();
        assert!(
            validate_matrix_report(&vacuous_checkpoint)
                .iter()
                .any(|issue| issue.contains("format-4 serving checkpoints"))
        );
        let mut creation_only = report.clone();
        creation_only.pairs[0]
            .observed_protocol
            .event_types_observed = vec!["add_entry".into(), "set_attr".into()];
        let issues = validate_matrix_report(&creation_only);
        assert!(
            issues.iter().any(|issue| issue
                .contains("publish_regular_file_base_slices, remove_entry, rename_entry")),
            "{issues:?}"
        );
        let mut wrong_release = report.clone();
        wrong_release.pairs[0].baseline.client_release = "0.2.4".into();
        let issues = validate_matrix_report(&wrong_release);
        assert!(
            issues
                .iter()
                .any(|issue| issue
                    .contains("baseline client_release does not match the published tag")),
            "{issues:?}"
        );
        let mut no_settings = report.clone();
        if let Some(evidence) = no_settings.mixed_release.as_mut() {
            evidence.client_settings.clear();
        }
        assert!(
            validate_matrix_report(&no_settings)
                .iter()
                .any(|issue| issue.contains("client settings"))
        );
        let mut unlisted_setting = report.clone();
        if let Some(evidence) = unlisted_setting.mixed_release.as_mut() {
            evidence
                .client_settings
                .insert("STUDIOFS_UNLISTED".into(), "1".into());
        }
        assert!(
            validate_matrix_report(&unlisted_setting)
                .iter()
                .any(|issue| issue.contains("client settings"))
        );
        let mut no_fault = report.clone();
        if let Some(evidence) = no_fault.mixed_release.as_mut() {
            evidence.maintenance_fault.name.clear();
        }
        assert!(
            validate_matrix_report(&no_fault)
                .iter()
                .any(|issue| issue.contains("prune fault"))
        );
        let mut no_provenance = report.clone();
        no_provenance.mixed_release = None;
        assert!(!validate_matrix_report(&no_provenance).is_empty());

        report.pairs[0].cells[3].operations.pop();
        assert!(
            validate_matrix_report(&report)
                .iter()
                .any(|issue| issue.contains("operations"))
        );
    }

    #[test]
    fn recorded_client_settings_cover_fast_sync_env_and_drop_secrets() {
        let env = fast_sync_env();
        let recorded = recorded_client_settings(&env);
        assert_eq!(
            recorded.len(),
            env.len(),
            "every fast-sync override is allowlisted"
        );
        assert_eq!(
            recorded
                .get("STUDIOFS_PG_CHECKPOINT_MAX_VERSION_LAG")
                .map(String::as_str),
            Some("1")
        );
        let mut with_secrets = env.clone();
        with_secrets.extend([
            (
                "STUDIOFS_META_DSN".into(),
                "postgres://user:secret@host/db".into(),
            ),
            ("STUDIOFS_S3_SECRET_KEY".into(), "secret".into()),
            ("AWS_SECRET_ACCESS_KEY".into(), "secret".into()),
        ]);
        let filtered = recorded_client_settings(&with_secrets);
        assert_eq!(filtered, recorded);
        assert!(!serde_json::to_string(&filtered).unwrap().contains("secret"));
    }

    #[test]
    fn binary_checks_allow_additive_shared_write_requirement_only() {
        let base_identities = vec![
            serde_json::json!({"name": "shared volume format", "current": 7, "min_supported": 7}),
            serde_json::json!({"name": "PostgreSQL core schema", "current": 1, "min_supported": 1}),
            serde_json::json!({
                "name": studiofs_meta::version::SHARED_WRITE_REQUIREMENT.name,
                "current": 1,
                "min_supported": 1,
            }),
        ];
        let mut successor_identities = base_identities.clone();
        successor_identities[2]["current"] = 2.into();

        let make_pair = |base_ids: Vec<serde_json::Value>, succ_ids: Vec<serde_json::Value>| {
            let provenance = BinaryProvenance {
                candidate_path: PathBuf::from("target/debug/studiofs"),
                candidate_release: "0.3.6".into(),
                candidate_sha256: "b".repeat(64),
                candidate_commit: "candidate-commit".into(),
                candidate_dirty: false,
                candidate_redb: "5.0.1".into(),
                baseline_sha256: "a".repeat(64),
                baseline_tag: "v0.3.5".into(),
                baseline_commit: "baseline-commit".into(),
                baseline_archive: "published.tar.gz".into(),
                baseline_archive_sha256: "c".repeat(64),
                baseline_redb: "5.0.1".into(),
            };
            let pair = ReleasePairReport {
                pair_id: "0.3.5-published-vs-workspace".into(),
                baseline: BinaryIdentityRecord {
                    label: "v0.3.5".into(),
                    client_release: "0.3.5".into(),
                    binary_sha256: "a".repeat(64),
                    successor_build: None,
                    identities: base_ids,
                    declared_changes: Vec::new(),
                },
                successor: BinaryIdentityRecord {
                    label: "workspace".into(),
                    client_release: "0.3.6".into(),
                    binary_sha256: "b".repeat(64),
                    successor_build: None,
                    identities: succ_ids,
                    declared_changes: Vec::new(),
                },
                observed_protocol: ObservedProtocolState::default(),
                cells: Vec::new(),
            };
            (pair, provenance)
        };

        // 0.3.6 raises shared write requirement current 1 -> 2 while keeping min_supported 1.
        let (pair, provenance) = make_pair(base_identities.clone(), successor_identities.clone());
        assert!(
            binary_check_failures(&pair, &provenance).is_empty(),
            "{:?}",
            binary_check_failures(&pair, &provenance)
        );

        // Raising min_supported breaks compatibility with ordinary baseline volumes.
        let mut raised_min = successor_identities.clone();
        raised_min[2]["min_supported"] = 2.into();
        let (pair, provenance) = make_pair(base_identities.clone(), raised_min);
        assert_eq!(
            binary_check_failures(&pair, &provenance),
            ["released clients disagree on persisted format identities"]
        );

        // Regressing current below baseline is rejected.
        let (pair, provenance) = make_pair(successor_identities.clone(), base_identities.clone());
        assert_eq!(
            binary_check_failures(&pair, &provenance),
            ["released clients disagree on persisted format identities"]
        );

        // Unexpected extra keys on shared write requirement are rejected.
        let mut extra_key = successor_identities.clone();
        extra_key[2]["extra"] = true.into();
        let (pair, provenance) = make_pair(base_identities.clone(), extra_key);
        assert_eq!(
            binary_check_failures(&pair, &provenance),
            ["released clients disagree on persisted format identities"]
        );

        // Any other persisted identity bumping current (even with unchanged min_supported) is rejected.
        let mut core_bumped = successor_identities.clone();
        core_bumped[1]["current"] = 2.into();
        let (pair, provenance) = make_pair(base_identities.clone(), core_bumped);
        assert_eq!(
            binary_check_failures(&pair, &provenance),
            ["released clients disagree on persisted format identities"]
        );

        // Dropped or added identities are rejected.
        let mut truncated = successor_identities.clone();
        truncated.pop();
        let (pair, provenance) = make_pair(base_identities.clone(), truncated);
        assert_eq!(
            binary_check_failures(&pair, &provenance),
            ["released clients disagree on persisted format identities"]
        );

        // Out-of-range write requirement (> i16::MAX) is rejected.
        let mut overflow = successor_identities.clone();
        overflow[2]["current"] = (u64::from(i16::MAX.unsigned_abs()) + 1).into();
        let (pair, provenance) = make_pair(base_identities.clone(), overflow);
        assert_eq!(
            binary_check_failures(&pair, &provenance),
            ["released clients disagree on persisted format identities"]
        );

        // Pre-0.3.6 candidates must not use the 0.3.6+ additive write requirement exception.
        for (base_release, base_redb, cand_release, expected_ok) in [
            ("0.2.5", "4.4.0", "0.2.6", false),
            ("0.3.0", "5.0.0", "0.3.5", false),
            ("0.3.4", "5.0.1", "0.3.5", false),
            ("0.3.0", "5.0.0", "0.3.6", true),
            ("0.3.0", "5.0.0", "0.3.7", true),
        ] {
            let (mut pair, mut provenance) =
                make_pair(base_identities.clone(), successor_identities.clone());
            pair.pair_id = format!("{base_release}-published-vs-workspace");
            pair.baseline.label = format!("v{base_release}");
            pair.baseline.client_release = base_release.into();
            pair.successor.client_release = cand_release.into();
            provenance.baseline_tag = format!("v{base_release}");
            provenance.baseline_redb = base_redb.into();
            provenance.candidate_release = cand_release.into();
            let failures = binary_check_failures(&pair, &provenance);
            if expected_ok {
                assert!(
                    failures.is_empty(),
                    "{base_release} -> {cand_release}: {failures:?}"
                );
            } else {
                assert_eq!(
                    failures,
                    ["released clients disagree on persisted format identities"],
                    "{base_release} -> {cand_release}"
                );
            }
        }
    }

    #[test]
    fn expected_operation_names_follow_directions() {
        let names: Vec<String> = expected_cells()
            .into_iter()
            .flat_map(|(_, operations)| operations)
            .collect();
        assert_eq!(
            names,
            [
                PREFLIGHT_OP,
                "release-025_rw",
                "workspace_rw",
                "release-025_checkpoint",
                "release-025_warm_replay",
                "workspace_checkpoint",
                "workspace_warm_replay",
                "release-025_dirty_restart",
                "workspace_dirty_restart",
                FINAL_OP,
            ]
        );
    }
}
