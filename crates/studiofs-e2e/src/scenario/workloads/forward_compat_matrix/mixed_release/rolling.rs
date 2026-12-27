use super::*;
use anyhow::ensure;
use studiofs_meta::redis_engine::{RedisKeyPrefix, VolumeKeys};
use studiofs_meta::{MetaFormat, schema::FormatInfo};

async fn old_encrypted_payloads(format: &FormatInfo) -> anyhow::Result<()> {
    use studiofs_data::{
        DataStore, DataStoreConfig,
        crypto::CryptoError,
        envelope::SfecEnvelope,
        object::{ObjectHeader, V3SeekTable},
        store::DataError,
    };
    let op = raw_operator(format)?;
    let mut cfg = DataStoreConfig::from(format);
    cfg.volume_uuid = "1a4c0fe2-8550-4892-952c-5ec26c0e0d8d".into();
    cfg.crypto.encryption.volume_master_key = [0x42; 32];
    let store = DataStore::new(&cfg)?;
    let dir =
        Path::new(env!("CARGO_MANIFEST_DIR")).join("../studiofs-data/tests/fixtures/cross-release");
    let pins: serde_json::Value = serde_json::from_slice(&fs::read(dir.join("manifest.json"))?)?;
    for (file, boundary, frame) in [
        ("v020.bin", 1048576 - ObjectHeader::SIZE, 1048576),
        ("v024.bin", 12 * 131072, 65536),
    ] {
        let pin = &pins[file];
        let key = pin["key"]
            .as_str()
            .ok_or_else(|| io::Error::other("fixture key"))?;
        let sealed = fs::read(dir.join(file))?;
        ensure!(bytes_sha256(&sealed) == pin["sha256"]);
        let envelope = SfecEnvelope::parse(sealed.clone())?;
        ensure!(
            envelope.header_bytes()[4..6] == [1, 0]
                && envelope.header().frame_size() == frame
                && envelope.header().frame_count() >= 3
        );
        op.write(key, sealed.clone()).await?;
        ensure!(op.read(key).await?.to_bytes() == sealed);
        let (object, _) = store.get_payload_by_key_with_stats(key).await?;
        let buf = object.to_bytes();
        ensure!(ObjectHeader::from_bytes(&buf)?.version as u64 == pin["stfs"]);
        if frame == 65536 {
            let table = V3SeekTable::parse_from_plaintext(&buf)?;
            ensure!(table.entries()[12].is_raw && table.entries().iter().any(|e| !e.is_raw));
        }
        let (plain, _) = store.decode_payload_with_checksum(object).await?;
        ensure!(bytes_sha256(&plain) == pin["plaintext_sha256"]);
        let end = plain.len();
        let tail = (end - 64) as u64..(end + 64) as u64;
        for r in [0..4096, boundary - 64..boundary + 64, end - 64..end + 64] {
            let (bytes, stats) = store
                .get_payload_range_by_key_with_stats(key, r.start as u64..r.end as u64)
                .await?;
            ensure!(bytes == plain[r.start..r.end.min(end)]);
            ensure!(r.end <= end || stats.encrypted_bytes < sealed.len() as u64);
        }
        let check: anyhow::Result<()> = async {
            for offset in [sealed.len() - 1, envelope.header_bytes().len()] {
                let mut corrupt = sealed.clone();
                corrupt[offset] ^= 1;
                op.write(key, corrupt).await?;
                ensure!(matches!(
                    store
                        .get_payload_range_by_key_with_stats(key, tail.clone())
                        .await,
                    Err(DataError::Crypto(CryptoError::AuthenticationFailed))
                ));
                if offset == sealed.len() - 1 {
                    ensure!(matches!(
                        store.get_payload_by_key_with_stats(key).await,
                        Err(DataError::Crypto(CryptoError::AuthenticationFailed))
                    ));
                    ensure!(
                        store
                            .get_payload_range_by_key_with_stats(key, 0..4096)
                            .await?
                            .0
                            == plain[..4096]
                    );
                }
            }
            Ok(())
        }
        .await;
        op.write(key, sealed.clone()).await?;
        ensure!(op.read(key).await?.to_bytes() == sealed);
        check?;
    }
    Ok(())
}

fn require(ok: bool, reason: &str) -> Result<(), ScenarioError> {
    if !ok {
        return Err(io::Error::other(reason).into());
    }
    Ok(())
}

fn mount_during_expansion(
    config: &ClientControllerConfig,
    c: &mut Controller,
    writer: &str,
    peer: &str,
) -> Result<(), ScenarioError> {
    const WAITER: &str = "SELECT l.pid, s.version, m.version
        FROM pg_locks l CROSS JOIN studiofs_schema_components s
        JOIN metadata_state m ON true JOIN volumes v ON v.vol=m.vol
        WHERE l.locktype='advisory' AND l.classid=985 AND l.objid=2 AND l.objsubid=2
          AND NOT l.granted AND pg_backend_pid()=ANY(pg_blocking_pids(l.pid))
          AND s.component='core' AND v.name=$1";
    let peer = c.client_by_name(peer)?.clone();
    let marker = peer.mount_point.join("during");
    with_sql_fault(config, &CORE_EXPANSION_GATE, || {
        std::thread::scope(|scope| {
            let budget = config.mount_ready_timeout / 2;
            let (ready, locked) = std::sync::mpsc::channel();
            // The controller owns non-Send process handles. Run the lock holder
            // and diagnostics on the worker, leaving mount on the owning thread.
            let worker = scope.spawn(move || {
                let deadline = Instant::now() + budget;
                with_pg_timeout(config, "paused expansion", Some(budget), |db| async move {
                    let err = pg_err("paused expansion");
                    db.query_one("SELECT pg_advisory_lock(985, 2)", &[])
                        .await
                        .map_err(&err)?;
                    ready.send(()).map_err(io::Error::other)?;
                    let row = loop {
                        if let Some(row) = db
                            .query_opt(WAITER, &[&config.volume_name])
                            .await
                            .map_err(&err)?
                        {
                            break row;
                        }
                        tokio::time::sleep(POLL_INTERVAL).await;
                    };
                    let pid: i32 = row.get(0);
                    let version: i64 = row.get(2);
                    run_bounded_mounted_io(
                        "during",
                        remaining_observation_time(deadline),
                        move || write_sync(&marker, b"during"),
                    )?;
                    wait_for_matrix_state(
                        "old peer publication during expansion",
                        remaining_observation_time(deadline),
                        |end| {
                            let output = SystemCommandExecutor.run(&CommandSpec {
                                program: config.studiofs_bin.display().to_string(),
                                args: vec![
                                    "internal".into(),
                                    "diagnostics-attach".into(),
                                    peer.mount_point.display().to_string(),
                                ],
                                env: vec![(
                                    "STUDIOFS_CLIENT_ROOT".into(),
                                    peer.client_root.display().to_string(),
                                )],
                                cwd: None,
                                timeout: Some(remaining_observation_time(end)),
                            })?;
                            require(output.status == 0, "old peer diagnostics failed")?;
                            let data: serde_json::Value = serde_json::from_str(&output.stdout)?;
                            Ok(data["runtime_snapshot"]["sync_safety"]["state"] == "safe")
                        },
                    )?;
                    let row = db
                        .query_one(WAITER, &[&config.volume_name])
                        .await
                        .map_err(&err)?;
                    require(
                        row.get::<_, i32>(0) == pid
                            && row.get::<_, i32>(1) == 1
                            && row.get::<_, i64>(2) > version,
                        "old peer did not publish while core expansion was blocked",
                    )
                })
            });
            // with_pg_timeout closes the lock-owning session on every exit.
            let mounted = match locked.recv_timeout(budget) {
                Ok(()) => c.mount(writer).map_err(Into::into),
                Err(error) => Err(io::Error::other(error).into()),
            };
            let check = worker
                .join()
                .map_err(|_| io::Error::other("expansion observer panicked"))?;
            finish_cleanup("successor mount", check, mounted)
        })
    })
}

pub(super) fn rolling_release(
    context: &ScenarioContext,
    config: &ClientControllerConfig,
    compose: &ComposeServiceControl,
    evidence: &RunEvidence,
    c: &mut Controller,
    pair: &mut ReleasePairReport,
) -> Result<(), ScenarioError> {
    const A: &str = "peer";
    const B: &str = "upgrade";
    const C: &str = "successor";
    const D: &str = "cold";
    let pg = config.meta_backend() == MetaBackend::Postgres;
    let bin = &evidence.binaries.candidate_path;
    let vol = &config.volume_name;
    c.create_clients([A, B, C, D])?;
    for name in [A, B, C, D] {
        c.set_client_env_overrides(name, fast_sync_env())?;
    }
    c.init_first_client()?;
    c.discover(B)?;
    let a = c.client_by_name(A)?.mount_point.clone();
    let b = c.client_by_name(B)?.clone();
    let format = RedbMetaEngine::open_read_only(&b.local_metadata_db)
        .and_then(|db| db.get_format_info())
        .map_err(io::Error::other)?;
    let rt = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?;
    let mut cell = |name: &str, job: &mut dyn FnMut() -> Result<String, ScenarioError>| {
        run_cell(config, &mut pair.cells, name, "cross_release", |ops| {
            let detail = job()?;
            record_op(ops, name, CellStatus::Passed, &detail);
            Ok(detail)
        })
    };
    if pg {
        cell("old_encrypted_payloads", &mut || {
            rt.block_on(async {
                tokio::time::timeout(CONVERGENCE_TIMEOUT, old_encrypted_payloads(&format)).await
            })
            .map_err(io::Error::other)?
            .map_err(io::Error::other)?;
            Ok("SFEC v1, STFS v2/v3 full and selective reads, frame authentication and restoration".into())
        })?;
    }
    let mut snap = String::new();
    let mut catalog = String::new();
    let mut object = 0;
    let seed = deterministic_bytes(65536, 17);
    let inspect = |c: &Controller, id: &str| {
        c.run_cli(
            A,
            "inspect",
            vec!["snapshot".into(), vol.clone(), "inspect".into(), id.into()],
        )
        .map(|out| out.stdout)
    };
    let mut pid = None;
    cell("rolling_release", &mut || {
        c.mount(A)?;
        pid = c.client_by_name(A)?.process_id;
        c.mount(B)?;
        write_marker(&a, "seed", &seed)?;
        wait_for_sync_safe(c, A)?;
        expect_bytes(&b.mount_point, "seed", &seed)?;
        let out = c.run_cli(
            A,
            "snapshot-create",
            snapshot_create_args(vol).map(String::from).to_vec(),
        )?;
        snap = parse_snapshot_id(&out.stdout)
            .ok_or_else(|| io::Error::other("missing snapshot id"))?;
        wait_for_matrix_state("snapshot ready", SNAPSHOT_TIMEOUT, |_| {
            catalog = inspect(c, &snap)?;
            Ok(catalog.contains("state=Ready")
                && catalog.contains("cut_version=")
                && catalog
                    .split_whitespace()
                    .any(|s| s.strip_prefix("checksum=").is_some_and(is_valid_sha256)))
        })?;
        // Publish from B as well so its durable outbound cursor covers discovery.
        write_marker(&b.mount_point, "warm", b"warm")?;
        expect_bytes(&a, "warm", b"warm")?;
        wait_for_sync_safe(c, B)?;
        c.unmount(B)?;
        object = offline_sentinel(&b.local_metadata_db, Path::new("seed"), seed.len())?
            .1
            .iter()
            .find_map(|s| s.payload.as_ref().map(|p| p.object_id))
            .ok_or_else(|| io::Error::other("missing seed object"))?;
        let index = b.cache_dir.join(&format.uuid).join("index/cache.redb");
        let fingerprint = || -> Result<_, ScenarioError> {
            Ok((
                b.client_root.canonicalize()?,
                b.local_metadata_db.canonicalize()?,
                index.canonicalize()?,
                sha256_file(&b.local_metadata_db)?,
                sha256_file(&index)?,
            ))
        };
        let before = fingerprint()?;
        write_marker(&a, "seed", b"updated")?;
        write_marker(&a, "post", b"post")?;
        wait_for_sync_safe(c, A)?;
        // From 0.3.0 on, "upgrade" updates the program itself.
        let old_cmd = if evidence.binaries.baseline_tag == "v0.2.8" {
            "upgrade"
        } else {
            "mupdate"
        };
        for (cmd, path) in [(old_cmd, &config.studiofs_bin), ("mupdate", bin)] {
            c.set_client_bin_override(B, path.clone())?;
            let mut args = vec!["compatibility".into(), vol.clone()];
            if cmd == "mupdate" {
                args.extend(["--cache-dir".into(), b.cache_dir.display().to_string()]);
            }
            let report = c.run_cli(B, cmd, args)?.stdout;
            let dry = c
                .run_cli(
                    B,
                    "dry-run",
                    vec![cmd.into(), vol.clone(), "--dry-run".into()],
                )?
                .stdout;
            require(
                report.contains("Overall: compatible_rw")
                    && (cmd == "upgrade" || report.contains("Rolling upgrade: ready"))
                    && dry.contains("Overall: compatible_rw")
                    && dry.contains("Volume format: local 7, shared 7;")
                    && dry.contains("Schema migrations to apply:\n  none")
                    && (pg
                        || dry.contains(if cmd == "upgrade" {
                            "SFS-1048"
                        } else {
                            "already current, no writes"
                        })),
                "unexpected compatibility or migration verdict",
            )?;
        }
        require(
            before == fingerprint()?,
            "preflight changed stopped databases",
        )?;
        c.mount(B)?;
        expect_bytes(&b.mount_point, "seed", b"updated")?;
        expect_bytes(&b.mount_point, "post", b"post")?;
        exercise_rw("old", &a, &b.mount_point)?;
        exercise_rw("new", &b.mount_point, &a)?;
        write_marker(&b.mount_point, "candidate", b"candidate")?;
        expect_bytes(&a, "candidate", b"candidate")?;
        wait_for_sync_safe(c, B)?;
        c.unmount(B)?;
        if evidence.binaries.candidate_release != "0.3.0" {
            return Ok(format!(
                "snapshot {snap}, object {object}, same-cache upgrade"
            ));
        }
        let after = fingerprint()?;
        let report = c.run_cli(
            B,
            "rollback",
            vec![
                "compatibility".into(),
                vol.clone(),
                "--cache-dir".into(),
                b.cache_dir.display().to_string(),
            ],
        )?;
        require(
            report.stdout.contains("Rollback to 0.2.8: ready"),
            "rollback not ready",
        )?;
        c.set_client_bin_override(B, config.studiofs_bin.clone())?;
        require(
            after == fingerprint()?,
            "rollback changed stopped databases",
        )?;
        c.mount(B)?;
        expect_bytes(&b.mount_point, "candidate", b"candidate")?;
        write_marker(&b.mount_point, "rollback", b"rollback")?;
        expect_bytes(&a, "rollback", b"rollback")?;
        c.unmount(B)?;
        Ok(format!(
            "snapshot {snap}, object {object}, same-cache upgrade and rollback"
        ))
    })?;
    let pinned = || -> Result<(), ScenarioError> {
        let ok = if let Some(redis) = &format.metadata.redis {
            use studiofs_meta::{redis_engine::binding, shared_metadata::RemoteCallContext};
            rt.block_on(async {
                let adapter = binding::connect_volume_adapter(redis)
                    .await
                    .map_err(io::Error::other)?;
                let ctx =
                    RemoteCallContext::with_timeout(PG_OBSERVATION_TIMEOUT, Default::default());
                Ok::<_, io::Error>(
                    adapter
                        .read_global_snapshot_pins(redis.volume_id, &ctx)
                        .await
                        .map_err(io::Error::other)?
                        .contains(&object),
                )
            })?
        } else {
            let id = snap.clone();
            let name = vol.clone();
            with_pg_timeout(
                config,
                "snapshot pins",
                Some(PG_OBSERVATION_TIMEOUT),
                |db| async move {
                    Ok(db.query_opt("SELECT 1 FROM snapshot_object_reachability r JOIN snapshot_catalog s USING(vol) JOIN volumes v USING(vol) WHERE v.name=$1 AND s.id=$2 AND r.object_id=$3 AND r.start_version<=s.cut_version AND (r.end_version IS NULL OR s.cut_version<r.end_version)",&[&name,&id,&(object as i64)]).await.map_err(pg_err("pins"))?.is_some())
                },
            )?
        };
        require(ok, "snapshot lost original object")
    };
    let cold = |c: &Controller| {
        pinned()?;
        require(inspect(c, &snap)? == catalog, "snapshot catalog changed")?;
        // D is used only here, and finish_cleanup unmounts it before the next call.
        let mut snapshot_client = c.client_by_name(D)?.clone();
        let scenario = context.scenario_dir.canonicalize()?;
        let cache = scenario.join("snapshot-D-cache");
        if cache.try_exists()? {
            require(cache.canonicalize()? == cache, "unsafe snapshot cache path")?;
            fs::remove_dir_all(&cache)?;
        }
        fs::create_dir(&cache)?;
        snapshot_client.cache_dir = cache;
        let client = &snapshot_client;
        let mount = available_snapshot_mount_point(&context.sandbox)
            .map(|p| crate::client::product_mount_path(vol, p))
            .ok_or_else(|| io::Error::other("no snapshot drive"))?;
        let mut proc =
            spawn_snapshot_mount(bin, client, vol, &snap, &mount, &context.scenario_dir)?;
        let result = (|| {
            wait_for_mount_active(&mount, Duration::from_secs(45))?;
            expect_bytes(&mount, "seed", &seed)?;
            expect_absent(&mount, "post")
        })();
        finish_cleanup(
            "cold snapshot",
            result,
            unmount_snapshot_mount(bin, client, &mount, &mut proc),
        )
    };
    c.discover(D)?;
    cold(c)?;
    let ledger = |version: i32| {
        with_pg_timeout(
            config,
            "core expansion",
            Some(PG_OBSERVATION_TIMEOUT),
            |db| async move {
                let row=db.query_one("SELECT to_jsonb(s)::text, version, encode(checksum,'hex'), to_regclass('studiofs_successor_probe') IS NOT NULL FROM studiofs_schema_components s WHERE component='core'",&[]).await.map_err(pg_err("core"))?;
                require(
                    row.get::<_, i32>(1) == version
                        && row.get::<_, bool>(3) == (version == 2)
                        && (version == 1
                            || row.get::<_, String>(2)
                                == "df917da29964952f9b5207c5015416a1db4540ffd44f937b43406ad08f5aa040"),
                    "unexpected core migration",
                )?;
                Ok(row.get::<_, String>(0))
            },
        )
    };
    cell(
        if pg {
            "successor_expansion"
        } else {
            "pending_restart"
        },
        &mut || {
            let writer = if pg { C } else { B };
            let mut detail = String::from("production candidate");
            if pg {
                c.discover(C)?;
                let successor = resolve_matrix_binaries(bin)?.successor_bin;
                let identity = query_version_identities(&successor, "successor")?;
                verify_successor_contract(&pair.successor, &identity)?;
                detail = identity.binary_sha256;
                c.set_client_bin_override(C, successor.clone())?;
                let before = ledger(1)?;
                let out = with_sql_fault(config, &CORE_MIGRATION_FAULT, || {
                    run_mount_expect_failure(
                        &successor,
                        c.client_by_name(C)?,
                        &context.scenario_dir,
                        CONVERGENCE_TIMEOUT,
                    )
                })?;
                assert_refusal("rolling expansion", &out, &["rolling metadata expansion"])?;
                require(before == ledger(1)?, "cancelled expansion changed core")?;
                pinned()?;
            } else {
                c.set_client_bin_override(B, bin.clone())?;
            }
            let mount = c.client_by_name(writer)?.mount_point.clone();
            write_marker(&a, "before", b"before")?;
            wait_for_sync_safe(c, A)?;
            let committed = if pg {
                mount_during_expansion(config, c, writer, A)?;
                expect_bytes(&mount, "during", b"during")?;
                Some(ledger(2)?)
            } else {
                c.mount(writer)?;
                None
            };
            expect_bytes(&mount, "before", b"before")?;
            write_marker(&a, "after", b"after")?;
            expect_bytes(&mount, "after", b"after")?;
            require(
                pid.is_some()
                    && c.client_by_name(A)?.process_id == pid
                    && c.mount_process_exit(A)?.is_none(),
                "old peer exited",
            )?;
            compose.stop_service(RUSTFS_SERVICE_NAME, &SystemCommandExecutor)?;
            let crash = (|| {
                write_marker(&mount, "dirty", b"dirty")?;
                wait_for_dirty_marker(c, writer, 5)?;
                c.force_kill(writer)?;
                pinned()?;
                c.remount_until_lifecycle_ready(writer)?;
                expect_bytes(&mount, "dirty", b"dirty")?;
                wait_for_dirty_marker(c, writer, 5)
            })();
            finish_cleanup(
                "restore RustFS",
                crash,
                compose
                    .start_service(RUSTFS_SERVICE_NAME, &SystemCommandExecutor)
                    .map_err(Into::into),
            )?;
            if let Some(row) = committed {
                require(ledger(2)? == row, "core reapplied")?;
            }
            expect_bytes(&a, "dirty", b"dirty")?;
            c.unmount(A)?;
            write_marker(&mount, "gap", b"gap")?;
            wait_for_sync_safe(c, writer)?;
            c.mount(A)?;
            expect_bytes(&a, "gap", b"gap")?;
            exercise_rw("remounted", &a, &mount)?;
            let tree = wait_for_convergence(
                &[
                    ClientMount::new(A, a.clone()),
                    ClientMount::new(writer, mount),
                ],
                context.scenario_dir.join("mixed-release-final-tree"),
                CONVERGENCE_TIMEOUT,
                POLL_INTERVAL,
            )?;
            fs::write(
                context.scenario_dir.join(FINAL_TREE_ARTIFACT),
                serde_json::to_vec_pretty(
                    &serde_json::json!({"snapshots":tree.snapshots,"comparison":tree.comparison}),
                )?,
            )?;
            cold(c)?;
            c.unmount_all()?;
            Ok(format!(
                "{detail}, pending upload recovered, old peer caught up, snapshot pinned"
            ))
        },
    )?;
    cell("writer_refusal", &mut || {
        writer_refusal(context, config, c, &b, bin, &format, &rt)
    })
}

fn valkey_error(operation: &str, error: anyhow::Error) -> io::Error {
    // Redis conversion and server messages can echo raw replies or credentials.
    let cause = if let Some(redis) = error.downcast_ref::<redis::RedisError>() {
        format!("{:?}", redis.kind())
    } else if let Some(json) = error.downcast_ref::<serde_json::Error>() {
        format!(
            "session JSON {:?} at {}:{}",
            json.classify(),
            json.line(),
            json.column()
        )
    } else {
        format!("{error:#}")
    };
    io::Error::other(format!("Valkey {operation} failed: {cause}"))
}

fn valkey_connection(format: &FormatInfo) -> anyhow::Result<(VolumeKeys, redis::Connection)> {
    let redis = format
        .metadata
        .redis
        .as_ref()
        .ok_or_else(|| io::Error::other("missing Redis configuration"))?;
    let keys = VolumeKeys::new(
        &RedisKeyPrefix::new(redis.key_prefix.clone())?,
        redis.volume_id,
    )?;
    let conn = redis::Client::open(redis.url.as_str())?
        .get_connection_with_timeout(PG_OBSERVATION_TIMEOUT)?;
    conn.set_read_timeout(Some(PG_OBSERVATION_TIMEOUT))?;
    conn.set_write_timeout(Some(PG_OBSERVATION_TIMEOUT))?;
    Ok((keys, conn))
}

fn writer_refusal(
    context: &ScenarioContext,
    config: &ClientControllerConfig,
    c: &mut Controller,
    b: &ClientSpec,
    bin: &Path,
    format: &FormatInfo,
    rt: &tokio::runtime::Runtime,
) -> Result<String, ScenarioError> {
    use studiofs_meta::volume_protocol::{FeatureState, VolumeProtocol};
    let mut policy = VolumeProtocol::baseline();
    let cap = "metadata.future.v1".to_owned();
    policy
        .requirements
        .features
        .insert(cap.clone(), FeatureState::Required);
    policy.requirements.write.insert(cap.clone());
    c.set_client_bin_override(&b.name, bin.into())?;
    for read in [false, true] {
        if read {
            policy.requirements.read.insert(cap.clone());
        }
        let json = policy.encode_requirements().map_err(io::Error::other)?;
        if format.metadata.redis.is_some() {
            let update = || -> anyhow::Result<()> {
                let (keys, mut conn) = valkey_connection(format)?;
                let epoch: i64 = redis::cmd("HGET")
                    .arg(&keys.meta)
                    .arg("publication_epoch")
                    .query(&mut conn)?;
                redis::pipe()
                    .atomic()
                    .cmd("HSET")
                    .arg(&keys.proto)
                    .arg("policy_epoch")
                    .arg(epoch + 1)
                    .arg("requirements_json")
                    .arg(&json)
                    .arg(("write_requirement", 1))
                    .ignore()
                    .cmd("HSET")
                    .arg(&keys.meta)
                    .arg("publication_epoch")
                    .arg(epoch + 1)
                    .arg(("write_requirement", 1))
                    .ignore()
                    .query::<()>(&mut conn)?;
                Ok(())
            };
            update().map_err(|error| valkey_error("policy update", error))?;
        } else {
            let name = config.volume_name.clone();
            with_pg_timeout(
                config,
                "future policy",
                Some(PG_OBSERVATION_TIMEOUT),
                |db| async move {
                    require(db.execute("UPDATE volume_protocol SET requirements=$2::text::jsonb, policy_epoch=policy_epoch+1 WHERE vol=(SELECT vol FROM volumes WHERE name=$1)",&[&name,&json]).await.map_err(pg_err("future policy"))?==1,"missing policy")
                },
            )?;
        }
        let digest = || -> Result<_, ScenarioError> {
            let op = raw_operator(format)?;
            let result = rt
                .block_on(async {
                    tokio::time::timeout(CONVERGENCE_TIMEOUT, async {
                        let mut objects = BTreeMap::new();
                        for entry in op.list_with("/").recursive(true).await? {
                            if entry.metadata().is_file() {
                                let bytes = op.read(entry.path()).await?.to_bytes();
                                objects.insert(
                                    entry.path().to_owned(),
                                    (bytes.len(), bytes_sha256(&bytes)),
                                );
                            }
                        }
                        Ok::<_, opendal::Error>(objects)
                    })
                    .await
                })
                .map_err(io::Error::other)?
                .map_err(io::Error::other)?;
            require(!result.is_empty(), "empty bucket digest")?;
            Ok((
                bytes_sha256(&serde_json::to_vec(&result)?),
                metadata_digest(config, format, read)?,
            ))
        };
        if read {
            let before = digest()?;
            if format.metadata.redis.is_some() {
                // Only a dynamic snapshot proof changes, outside the old fixed key list.
                let (keys, mut conn) =
                    valkey_connection(format).map_err(|e| valkey_error("probe connection", e))?;
                let key = keys.snapshot_proofs_key("snapshot-digest-probe");
                let inserted: bool = redis::cmd("HSETNX")
                    .arg(&key)
                    .arg("probe")
                    .arg(1)
                    .query(&mut conn)
                    .map_err(|e| valkey_error("insert proof", e.into()))?;
                require(inserted, "snapshot proof probe already exists")?;
                let changed = digest().and_then(|after| {
                    require(
                        before.0 == after.0 && before.1 != after.1,
                        "snapshot proof mutation must change only the metadata digest",
                    )
                });
                let restore = redis::cmd("HDEL")
                    .arg(key)
                    .arg("probe")
                    .query::<bool>(&mut conn)
                    .map_err(|e| valkey_error("restore proof", e.into()).into())
                    .and_then(|removed| require(removed, "snapshot proof probe disappeared"));
                finish_cleanup("snapshot proof", changed, restore)?;
                unchanged("restored proof", before.clone(), digest()?)?;
            }
            let out = run_mount_expect_failure(bin, b, &context.scenario_dir, CONVERGENCE_TIMEOUT)?;
            assert_refusal(
                "missing read capability",
                &out,
                &["read_capability_missing"],
            )?;
            unchanged("refused mount", before, digest()?)?;
        } else {
            c.mount_until_lifecycle_ready(&b.name)?;
            wait_for_matrix_state("read-only admission", CONVERGENCE_TIMEOUT, |deadline| {
                let runtime =
                    c.runtime_snapshot_with_timeout(&b.name, remaining_observation_time(deadline))?;
                Ok(runtime["synchronization"]["state"]["pg_sync"]["lifecycle"]
                    == "read_only_compatible")
            })?;
            expect_bytes(&b.mount_point, "candidate", b"candidate")?;
            let before = digest()?;
            let denied = write_marker(&b.mount_point, "denied", b"denied");
            require(
                matches!(denied,Err(ScenarioError::Io(ref e)) if matches!(e.kind(),io::ErrorKind::PermissionDenied|io::ErrorKind::ReadOnlyFilesystem)),
                "expected read-only write denial",
            )?;
            expect_absent(&b.mount_point, "denied")?;
            unchanged("denied write", before, digest()?)?;
            c.unmount(&b.name)?;
        }
    }
    Ok("read_only_compatible, denied write, read_capability_missing, bucket and metadata unchanged".into())
}

fn unchanged(
    probe: &str,
    before: (String, String),
    after: (String, String),
) -> Result<(), ScenarioError> {
    require(
        before == after,
        &format!("{probe} changed shared state (bucket, metadata): {before:?} -> {after:?}"),
    )
}

fn metadata_digest(
    config: &ClientControllerConfig,
    format: &FormatInfo,
    refused: bool,
) -> Result<String, ScenarioError> {
    if format.metadata.redis.is_some() {
        let digest = || -> anyhow::Result<String> {
            let (keys, mut conn) = valkey_connection(format)?;
            // RedisKeyPrefix rejects glob metacharacters. Keep the volume hash tag.
            let base = keys
                .meta
                .strip_suffix("meta")
                .ok_or_else(|| io::Error::other("invalid volume namespace"))?;
            let pattern = format!("{base}*");
            let mut names = BTreeSet::new();
            let mut cursor = 0_u64;
            loop {
                let (next, page): (u64, Vec<Vec<u8>>) = redis::cmd("SCAN")
                    .arg(cursor)
                    .arg("MATCH")
                    .arg(&pattern)
                    .query(&mut conn)?;
                names.extend(page);
                cursor = next;
                if cursor == 0 {
                    break;
                }
            }
            let mut sessions = BTreeMap::<String, String>::new();
            let mut index = Vec::<String>::new();
            if !refused {
                // Mounted sessions renew only heartbeat and lease timestamps.
                names.remove(keys.sess_data.as_bytes());
                sessions = redis::cmd("HGETALL")
                    .arg(&keys.sess_data)
                    .query(&mut conn)?;
                for data in sessions.values_mut() {
                    let mut row: serde_json::Value = serde_json::from_str(data)?;
                    let fields = row
                        .as_object_mut()
                        .ok_or_else(|| io::Error::other("invalid session"))?;
                    fields.remove("heartbeat_at_ms");
                    fields.remove("lease_expires_at_ms");
                    *data = row.to_string();
                }
                // Lease renewal also moves expiry scores. Preserve membership.
                names.remove(keys.sess_exp.as_bytes());
                index = redis::cmd("ZRANGE")
                    .arg(&keys.sess_exp)
                    .arg(0)
                    .arg(-1)
                    .query(&mut conn)?;
                index.sort();
            }
            let mut pipe = redis::pipe();
            pipe.atomic();
            for name in &names {
                pipe.cmd("DUMP").arg(name);
            }
            let values: Vec<Vec<u8>> = pipe.query(&mut conn)?;
            Ok(bytes_sha256(&serde_json::to_vec(&(
                names, values, sessions, index,
            ))?))
        };
        return digest().map_err(|error| valkey_error("metadata fingerprint", error).into());
    }
    let name = config.volume_name.clone();
    with_pg_timeout(
        config,
        "metadata fingerprint",
        Some(PG_OBSERVATION_TIMEOUT),
        |mut db| async move {
            let err = pg_err("metadata fingerprint");
            let tx = db
                .build_transaction()
                .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
                .read_only(true)
                .start()
                .await
                .map_err(&err)?;
            let vol: i64 = tx
                .query_one("SELECT vol FROM volumes WHERE name=$1", &[&name])
                .await
                .map_err(&err)?
                .get(0);
            // Includes the schema component ledger and unscoped tables.
            let tables = tx
                .query(
                    "SELECT format('%I.%I', t.table_schema, t.table_name),
                        t.table_name = 'client_sessions',
                        EXISTS (SELECT FROM information_schema.columns c
                                WHERE c.table_schema=t.table_schema AND c.table_name=t.table_name
                                  AND c.column_name='vol')
                 FROM information_schema.tables t
                 WHERE table_schema=current_schema() AND table_type='BASE TABLE'
                 ORDER BY table_name",
                    &[],
                )
                .await
                .map_err(&err)?;
            let mut hashes = Vec::new();
            for table in tables {
                let ident: String = table.get(0);
                // The mounted client renews these two lease timestamps during the write probe.
                let strip = if !refused && table.get::<_, bool>(1) {
                    " - 'heartbeat_at' - 'lease_expires_at'"
                } else {
                    ""
                };
                let filter = if table.get::<_, bool>(2) {
                    "WHERE r.vol=$1"
                } else {
                    "WHERE $1::bigint IS NOT NULL"
                };
                let sql = format!(
                    r#"SELECT (to_jsonb(r){strip})::text COLLATE "C" AS body FROM {ident} r {filter} ORDER BY body"#
                );
                let rows = tx.query(&sql, &[&vol]).await.map_err(&err)?;
                let digests: Vec<_> = rows
                    .iter()
                    .map(|row| bytes_sha256(row.get::<_, &str>(0).as_bytes()))
                    .collect();
                hashes.push((ident, digests));
            }
            let sequences = tx
                .query(
                    "SELECT format('%I.%I', schemaname, sequencename) FROM pg_sequences
                 WHERE schemaname=current_schema() ORDER BY sequencename",
                    &[],
                )
                .await
                .map_err(&err)?;
            for seq in sequences {
                let ident: String = seq.get(0);
                let sql = format!(
                    "SELECT jsonb_build_array(last_value, is_called, log_cnt)::text FROM {ident}"
                );
                let row = tx.query_one(&sql, &[]).await.map_err(&err)?;
                hashes.push((ident, vec![bytes_sha256(row.get::<_, &str>(0).as_bytes())]));
            }
            tx.commit().await.map_err(&err)?;
            Ok(bytes_sha256(&serde_json::to_vec(&hashes)?))
        },
    )
}
