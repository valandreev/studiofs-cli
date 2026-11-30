//! Released 0.2.5 and workspace 0.2.6 on an existing format-7 volume.

use super::*;
use crate::infra::{ComposeServiceImage, ServicePort, compose_service_images};
use crate::report::RunManifest;
use studiofs_meta::{BootstrapCheckpointDescriptor, CheckpointEncoding};

pub(super) const INPUTS_ENV: &str = "STUDIOFS_E2E_MIXED_RELEASE_INPUTS";
pub(super) const PAIR_ID: &str = "0.2.5-published-vs-0.2.6-workspace";
const BASE: &str = "release-025";
const CANDIDATE: &str = "candidate-026";
const DIRECTIONS: [(&str, &str, &str); 2] =
    [(BASE, CANDIDATE, "cold-026"), (CANDIDATE, BASE, "cold-025")];
const CELLS: [(&str, &[&str]); 4] = [
    (
        "existing_volume_preflight",
        &["existing_volume_both_clients_compatible_rw"],
    ),
    (
        "two_way_read_write",
        &["release-025_rw", "candidate-026_rw"],
    ),
    (
        "checkpoint_and_warm_replay",
        &[
            "release-025_checkpoint",
            "release-025_warm_replay",
            "candidate-026_checkpoint",
            "candidate-026_warm_replay",
        ],
    ),
    (
        "dirty_restart_and_convergence",
        &[
            "release-025_dirty_restart",
            "candidate-026_dirty_restart",
            "final_tree_policy_and_preflight",
        ],
    ),
];
pub(super) const FINAL_TREE_ARTIFACT: &str = "mixed-release-final-tree.json";

type Controller = MultiClientController<SystemClientProcessExecutor>;

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
struct BinaryProvenance {
    candidate_path: PathBuf,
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
    binaries: BinaryProvenance,
    compose_project: String,
    compose_file_sha256: String,
    service_images: Vec<ComposeServiceImage>,
    allocated_ports: Vec<ServicePort>,
    volume: String,
    bucket: String,
    region: String,
}

pub(super) fn run(
    context: &ScenarioContext,
    config: &ClientControllerConfig,
    compose: &ComposeServiceControl,
    raw_inputs: &str,
) -> Result<(), ScenarioError> {
    let binaries: BinaryProvenance = serde_json::from_str(raw_inputs)?;
    let baseline = query_version_identities(&config.studiofs_bin, "published-v0.2.5")?;
    let successor = query_version_identities(&binaries.candidate_path, "workspace-0.2.6")?;
    let manifest: RunManifest =
        serde_json::from_slice(&fs::read(context.sandbox.join("run.json"))?)?;
    let evidence = RunEvidence {
        binaries,
        compose_project: compose.project_name.clone(),
        compose_file_sha256: sha256_file(&compose.compose_file)?,
        service_images: compose_service_images(&fs::read_to_string(&compose.compose_file)?)
            .map_err(io::Error::other)?,
        allocated_ports: manifest.allocated_ports,
        volume: config.volume_name.clone(),
        bucket: config.s3.bucket.clone(),
        region: config.s3.region.clone(),
    };
    let mut pair = ReleasePairReport {
        pair_id: PAIR_ID.into(),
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
        generated_at: Utc::now().to_rfc3339_opts(SecondsFormat::Secs, true),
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

fn verify_binaries(pair: &ReleasePairReport, provenance: &BinaryProvenance) -> io::Result<()> {
    let valid_sha =
        |hash: &str| hash.len() == 64 && hash.bytes().all(|byte| byte.is_ascii_hexdigit());
    if pair.baseline.client_release != "0.2.5"
        || pair.successor.client_release != "0.2.6"
        || pair.baseline.successor_build.is_some()
        || pair.successor.successor_build.is_some()
        || !pair.baseline.declared_changes.is_empty()
        || !pair.successor.declared_changes.is_empty()
        || pair.baseline.binary_sha256 == pair.successor.binary_sha256
        || pair.baseline.binary_sha256 != provenance.baseline_sha256
        || pair.successor.binary_sha256 != provenance.candidate_sha256
        || !valid_sha(&provenance.baseline_sha256)
        || !valid_sha(&provenance.candidate_sha256)
        || !valid_sha(&provenance.baseline_archive_sha256)
        || provenance.baseline_tag != "v0.2.5"
        || !provenance.baseline_redb.starts_with("4.4.")
        || !provenance.candidate_redb.starts_with("5.")
    {
        return Err(io::Error::other(
            "expected distinct published 0.2.5/redb 4.4 and production 0.2.6/redb 5 binaries with matching provenance",
        ));
    }
    if pair.baseline.identities.is_empty() || pair.baseline.identities != pair.successor.identities
    {
        return Err(io::Error::other(
            "released clients disagree on persisted format identities",
        ));
    }
    Ok(())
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
    if pair.pair_id != PAIR_ID || verify_binaries(pair, &evidence.binaries).is_err() {
        issues.push("invalid mixed-release pair identity or provenance".into());
    }
    if evidence.binaries.candidate_dirty || report.source_dirty != Some(false) {
        issues.push("mixed-release candidate must be built from a clean commit".into());
    }
    if pair.observed_protocol.checkpoint_formats_observed != [4]
        || pair.observed_protocol.event_types_observed.is_empty()
    {
        issues.push(
            "mixed-release mode requires observed format-4 serving checkpoints and replayed event types"
                .into(),
        );
    }
    if evidence.compose_project.is_empty()
        || ![POSTGRES_SERVICE_NAME, RUSTFS_SERVICE_NAME]
            .into_iter()
            .all(|service| {
                evidence
                    .service_images
                    .iter()
                    .any(|image| image.service == service)
                    && evidence
                        .allocated_ports
                        .iter()
                        .any(|port| port.service == service)
            })
    {
        issues.push("mixed-release mode requires PostgreSQL and RustFS Compose evidence".into());
    }
    if report.summary != MatrixSummary::from_pairs(&report.pairs)
        || pair.cells.len() != CELLS.len()
        || !CELLS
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
    let original_contract = run_cell_with_contract(config, controller, pair, evidence)?;
    let baseline_mount = controller.client_by_name(BASE)?.mount_point.clone();
    let candidate_mount = controller.client_by_name(CANDIDATE)?.mount_point.clone();
    let mut observed = MixedObservations::default();

    run_cell(
        config,
        &mut pair.cells,
        CELLS[1].0,
        "foreign_replay",
        |ops| {
            for (writer, peer, _) in DIRECTIONS {
                let writer_mount = &controller.client_by_name(writer)?.mount_point;
                let peer_mount = &controller.client_by_name(peer)?.mount_point;
                exercise_rw(writer, writer_mount, peer_mount)?;
                record_op(
                    ops,
                    &format!("{writer}_rw"),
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
        CELLS[2].0,
        "checkpoint_and_catch_up",
        |ops| {
            for (writer, peer, cold) in DIRECTIONS {
                exercise_checkpoint_and_replay(
                    config,
                    controller,
                    writer,
                    peer,
                    cold,
                    &mut observed,
                    ops,
                )?;
            }
            Ok("Both releases bootstrapped a fresh cache from the other release's checkpoint and replayed its newer events".into())
        },
    )?;

    run_cell(
        config,
        &mut pair.cells,
        CELLS[3].0,
        "restart_and_publication",
        |ops| {
            for (writer, peer, _) in DIRECTIONS {
                exercise_dirty_restart(config, compose, controller, writer, peer, ops)?;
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
                "final_tree_policy_and_preflight",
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
        CELLS[0].0,
        "compatibility_preflight",
        |ops| {
            controller.create_clients([BASE, CANDIDATE, "cold-025", "cold-026"])?;
            for name in [CANDIDATE, "cold-026"] {
                controller
                    .set_client_bin_override(name, evidence.binaries.candidate_path.clone())?;
            }
            for name in [BASE, CANDIDATE, "cold-025", "cold-026"] {
                controller.set_client_env_overrides(name, fast_sync_env())?;
            }
            controller.init_first_client()?;
            controller.mount(BASE)?;
            let seed = b"published by v0.2.5 before the first 0.2.6 mount";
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
            assert_shared_state_unchanged(
                config,
                &before_preflight,
                "existing volume discovery and preflight",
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
                "existing_volume_both_clients_compatible_rw",
                CellStatus::Passed,
                serde_json::to_string(&contract)?,
            );
            original = Some(contract);
            Ok("Published 0.2.5 seeded the volume and 0.2.6 read it after a no-op dry run".into())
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
        Some(Duration::from_secs(15)),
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
    let compatibility = controller.run_cli(
        client,
        &format!("{phase}-compatibility"),
        vec!["compatibility".into(), config.volume_name.clone()],
    )?;
    let upgrade = controller.run_cli(
        client,
        &format!("{phase}-upgrade-dry-run"),
        vec![
            "upgrade".into(),
            config.volume_name.clone(),
            "--dry-run".into(),
        ],
    )?;
    // A successful CLI exit can also report an unsupported volume.
    if !compatibility
        .stdout
        .lines()
        .any(|line| line == "Overall: compatible_rw")
        || !upgrade
            .stdout
            .lines()
            .any(|line| line == "Overall: compatible_rw")
        || !upgrade
            .stdout
            .contains("Schema migrations to apply:\n  none\n")
        || !upgrade
            .stdout
            .contains("Volume format: local 7, shared 7; upgrade writes 7.")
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
    let before = observe_metadata_version(config, Duration::from_secs(15))?;
    write_marker(&controller.client_by_name(writer)?.mount_point, name, bytes)?;
    wait_for_published_write(controller, writer, config, before)?;
    observe_metadata_version(config, Duration::from_secs(15))
}

fn write_marker(mount: &Path, name: &str, bytes: &[u8]) -> Result<(), ScenarioError> {
    let path = mount.join(name);
    let payload = bytes.to_vec();
    run_bounded_mounted_io(name, CONVERGENCE_TIMEOUT, move || {
        write_sync(&path, &payload)
    })
}

fn exercise_checkpoint_and_replay(
    config: &ClientControllerConfig,
    controller: &mut Controller,
    writer: &str,
    peer: &str,
    cold: &str,
    observed: &mut MixedObservations,
    ops: &mut Vec<OperationRecord>,
) -> Result<(), ScenarioError> {
    controller.unmount(peer)?;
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
        &format!("{writer}_checkpoint"),
        CellStatus::Passed,
        format!(
            "{cold} read {writer}'s serving checkpoint {} (format {}, schema {}) after pruning through {version}; raw object validated as STFS v2 inside SFEC v1, sha256={}",
            serving.checkpoint_version,
            serving.encoding.format,
            serving.encoding.schema,
            super::super::namespace_collision::bytes_sha256(payload.as_bytes())
        ),
    );

    // Bring the warm reader to the checkpoint, then stop it to create a replay gap.
    controller.mount(peer)?;
    let peer_mount = controller.client_by_name(peer)?.mount_point.clone();
    expect_bytes(&peer_mount, &checkpoint_marker, payload.as_bytes())?;
    controller.unmount(peer)?;
    let replay_marker = format!("{writer}-warm-replay.txt");
    let replay_payload = format!("event replay payload written by {writer}");
    let (version, count, event_types) =
        with_sql_fault(config, &CHECKPOINT_AND_PRUNE_FAULT, || {
            let before = observe_metadata_version(config, Duration::from_secs(15))?;
            let version = publish_marker(
                config,
                controller,
                writer,
                &replay_marker,
                replay_payload.as_bytes(),
            )?;
            let (count, event_types) = verify_event_wire(config, before, version)?;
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
            Ok((version, count, event_types))
        })?;
    let event_list = event_types.join(", ");
    observed.event_types.extend(event_types);
    record_op(
        ops,
        &format!("{writer}_warm_replay"),
        CellStatus::Passed,
        format!(
            "{peer} caught up through version {version}; verified {count} retained event envelopes use SFS-EVT v1 ({event_list})"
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
        Some(Duration::from_secs(15)),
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
        Some(Duration::from_secs(15)),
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
            let s3 = opendal::services::S3::default()
                .endpoint(&format.endpoint)
                .bucket(&format.bucket)
                .access_key_id(&format.access_key)
                .secret_access_key(&format.secret_key)
                .region(&format.region)
                .disable_config_load()
                .disable_ec2_metadata();
            let operator = studiofs_data::http::s3_operator(s3).map_err(io::Error::other)?;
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
    writer: &str,
    peer: &str,
    ops: &mut Vec<OperationRecord>,
) -> Result<(), ScenarioError> {
    wait_for_sync_safe(controller, writer)?;
    wait_for_sync_safe(controller, peer)?;
    let version = observe_metadata_version(config, Duration::from_secs(15))?;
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
        controller.remount_until_lifecycle_ready(writer)?;
        expect_bytes(&writer_mount, &marker, &bytes)?;
        // The pending upload, not the offline peer's view, proves the bytes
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
        &format!("{writer}_dirty_restart"),
        CellStatus::Passed,
        format!(
            "one pending upload survived offline process restart and published to reconnected {peer}; sha256={}",
            super::super::namespace_collision::bytes_sha256(&bytes)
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
            successor: identity("0.2.6", "b"),
            observed_protocol: ObservedProtocolState {
                checkpoint_formats_observed: vec![4],
                event_types_observed: vec!["create".into()],
                ..ObservedProtocolState::default()
            },
            cells: CELLS
                .iter()
                .map(|(id, operations)| MatrixCellReport {
                    id: (*id).into(),
                    category: "test".into(),
                    status: CellStatus::Passed,
                    duration_ms: 1,
                    detail: "test".into(),
                    operations: operations
                        .iter()
                        .map(|name| OperationRecord {
                            name: (*name).into(),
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
                binaries: BinaryProvenance {
                    candidate_path: PathBuf::from("target/debug/studiofs"),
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
            }),
        };
        let serialized = serde_json::to_vec(&report).unwrap();
        assert_eq!(
            serde_json::from_slice::<ForwardCompatMatrixReport>(&serialized).unwrap(),
            report
        );
        assert!(validate_matrix_report(&report).is_empty());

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
        }
        dirty.source_dirty = Some(true);
        assert!(
            validate_matrix_report(&dirty)
                .iter()
                .any(|issue| issue.contains("clean commit"))
        );
        let mut vacuous_checkpoint = report.clone();
        vacuous_checkpoint.pairs[0].observed_protocol = ObservedProtocolState::default();
        assert!(
            validate_matrix_report(&vacuous_checkpoint)
                .iter()
                .any(|issue| issue.contains("format-4 serving checkpoints"))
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
}
