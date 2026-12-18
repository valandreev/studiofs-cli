//! Controlled-clock tests on two writable mounts and a separate 0.2.8 writer.
//! The clock marker identifies a completed evaluation by lease token and time.
//! The server clock continues to fence leases and timestamp actual captures.

#[path = "tzdb_handoff.rs"]
pub(super) mod handoff;

use super::*;
use redis::Commands;
use studiofs_meta::{
    MetaFormat, RedbMetaEngine,
    redis_engine::{RedisKeyPrefix, VolumeKeys},
};

fn db(e: redis::RedisError) -> io::Error {
    io::Error::other(format!("Valkey observation failed ({:?})", e.kind()))
}
fn ensure(ok: bool, detail: &str) -> io::Result<()> {
    if ok {
        Ok(())
    } else {
        Err(io::Error::other(detail))
    }
}

const OBSERVATION_TIMEOUT: Duration = Duration::from_secs(85);

const EXPIRY_TTL: Duration = Duration::from_secs(SNAPSHOT_MOUNT_READY_TIMEOUT.as_secs() + 15);
const EXPIRY_TIMEOUT: Duration =
    Duration::from_secs(EXPIRY_TTL.as_secs() + OBSERVATION_TIMEOUT.as_secs());

fn wait(detail: &str, check: impl FnMut() -> io::Result<bool>) -> io::Result<()> {
    wait_with_timeout(OBSERVATION_TIMEOUT, detail, check)
}

fn wait_with_timeout(
    timeout: Duration,
    detail: &str,
    mut check: impl FnMut() -> io::Result<bool>,
) -> io::Result<()> {
    let start = Instant::now();
    while !check()? {
        ensure(start.elapsed() < timeout, detail)?;
        thread::sleep(SNAPSHOT_POLL_INTERVAL);
    }
    Ok(())
}

fn valkey_connection(client: &ClientSpec) -> io::Result<(VolumeKeys, redis::Connection)> {
    let info = RedbMetaEngine::open_read_only(&client.local_metadata_db)
        .and_then(|db| db.get_format_info())
        .map_err(|_| io::Error::other("read test volume"))?;
    let redis = info
        .metadata
        .redis
        .ok_or_else(|| io::Error::other("missing Valkey configuration"))?;
    let keys = VolumeKeys::new(
        &RedisKeyPrefix::new(redis.key_prefix).map_err(io::Error::other)?,
        redis.volume_id,
    )
    .map_err(io::Error::other)?;
    let timeout = Duration::from_secs(15);
    let conn = redis::Client::open(redis.url)
        .map_err(db)?
        .get_connection_with_timeout(timeout)
        .map_err(db)?;
    conn.set_read_timeout(Some(timeout)).map_err(db)?;
    conn.set_write_timeout(Some(timeout)).map_err(db)?;
    Ok((keys, conn))
}

pub(super) fn run(
    context: &ScenarioContext,
    config: &ClientControllerConfig,
    c: &mut MultiClientController<SystemClientProcessExecutor>,
    kind: SnapshotV2Kind,
) -> Result<(), ScenarioError> {
    c.bootstrap_volume(VolumeBootstrapOptions {
        client_names: SNAPSHOT_CLIENT_NAMES
            .iter()
            .map(|s| s.to_string())
            .collect(),
        clean_existing_local_metadata: true,
    })?;
    let a = c.client_at(0)?.clone();
    let b = c.client_at(1)?.clone();
    let legacy = c.client_at(2)?.clone();
    let (keys, mut conn) = valkey_connection(&a)?;
    let clock = context.scenario_dir.canonicalize()?.join("policy-clock");
    let mut config = config.clone();
    for client in [&a, &b] {
        let env = vec![(
            "STUDIOFS_SNAPSHOT_TEST_CLOCK".to_owned(),
            clock.display().to_string(),
        )];
        c.set_client_env_overrides(&client.name, env.clone())?;
        config.client_env_overrides.insert(client.name.clone(), env);
    }
    let mut old = config.clone();
    old.studiofs_bin = std::env::var_os("STUDIOFS_E2E_LEGACY_028")
        .ok_or_else(|| io::Error::other("set STUDIOFS_E2E_LEGACY_028 to the 0.2.8 CLI"))?
        .into();
    let version = run_cli_command(&old, &legacy, context, "legacy-version", &["--version"])?;
    ensure(
        version.trim() == "studiofs 0.2.8",
        "expected studiofs 0.2.8",
    )?;
    let volume = config.volume_name.as_str();
    let set = [
        "snapshot",
        volume,
        "policy",
        "set",
        "--daily-at",
        "09:00",
        "--timezone",
        "UTC",
        "--retention",
        "14d",
    ];
    let show = ["snapshot", volume, "policy", "show"];
    let mixed = kind == SnapshotV2Kind::Mixed;
    let key = &keys.snap_policy;
    let mut evidence = Vec::new();
    let time = |s: &str| -> io::Result<i64> {
        s.parse::<jiff::Timestamp>()
            .map(|t| t.as_millisecond())
            .map_err(io::Error::other)
    };
    let write_time = |s: &str| -> io::Result<()> {
        let tmp = clock.with_extension("new");
        fs::write(&tmp, s)?;
        fs::rename(tmp, &clock)
    };
    let policy = |conn: &mut redis::Connection| -> io::Result<(i64, Option<i64>)> {
        let (generation, confirmed, cutoff): (i64, Option<i64>, Option<i64>) = conn
            .hmget(
                key,
                &["generation", "activation_generation", "activation_ms"],
            )
            .map_err(db)?;
        Ok((generation, cutoff.filter(|_| confirmed == Some(generation))))
    };
    let tick = |conn: &mut redis::Connection, instant: &str, previous: i64| -> io::Result<i64> {
        write_time(instant)?;
        let mut token = 0;
        wait(
            "missing evaluator clock marker (debug CLI required)",
            || {
                token = conn
                    .hget::<_, _, Option<i64>>(key, "fencing_token")
                    .map_err(db)?
                    .unwrap_or_default();
                Ok(token > previous
                    && clock
                        .with_extension(format!("{token}-{}", time(instant)?))
                        .is_file())
            },
        )?;
        Ok(token)
    };
    let mut empty = |conn: &mut redis::Connection,
                     instant: &str,
                     previous: i64,
                     generation: i64,
                     activation: Option<i64>|
     -> io::Result<i64> {
        let token = tick(conn, instant, previous)?;
        ensure(
            policy(conn)? == (generation, activation),
            "unexpected generation or activation",
        )?;
        for hash in [&keys.snap_jobs, &keys.snap_cat, &keys.snap_policy_slots] {
            ensure(
                conn.hlen::<_, usize>(hash).map_err(db)? == 0,
                "unexpected automatic work",
            )?;
        }
        ensure(
            !conn
                .hexists::<_, _, bool>(key, "latest_completed_ms")
                .map_err(db)?,
            "activation polluted completion history",
        )?;
        evidence.push(json!({
            "time":instant, "token":token, "generation":generation,
            "cutoff":activation, "jobs":0, "snapshots":0
        }));
        Ok(token)
    };
    let start = "2026-12-16T12:00:00Z";
    write_time(start)?;
    c.mount(&a.name)?;
    let mut generation = 1;
    if mixed {
        run_cli_command(&config, &a, context, "first-set", &set)?;
        ensure(
            policy(&mut conn)? == (1, Some(time(start)?)),
            "initial confirmation missing",
        )?;
        empty(&mut conn, "2026-12-16T12:00:01Z", 0, 1, Some(time(start)?))?;
        generation = 2;
    }
    run_cli_command(&old, &legacy, context, "legacy-set", &set)?;
    ensure(
        policy(&mut conn)? == (generation, None),
        "legacy set inherited confirmation",
    )?;
    let first = empty(&mut conn, "2026-12-16T12:00:02Z", 0, generation, None)?;
    c.mount(&b.name)?;
    for client in [&a, &b] {
        let output = run_cli_command(
            &config,
            client,
            context,
            &format!("inactive-{}", client.name),
            &show,
        )?;
        ensure(
            output.contains("inactive")
                && output.contains("policy set")
                && output.contains(&format!("Generation: {generation}")),
            "missing inactive policy warning",
        )?;
    }
    // A legacy schedule must be cancellable without first activating it.
    if !mixed {
        run_cli_command(
            &config,
            &b,
            context,
            "cancel-inactive",
            &["snapshot", volume, "policy", "cancel"],
        )?;
        let disabled = run_cli_command(&config, &a, context, "inactive-cancelled", &show)?;
        ensure(
            disabled.contains("disabled"),
            "inactive cancellation did not reach peer",
        )?;
        run_cli_command(&old, &legacy, context, "legacy-replacement", &set)?;
        generation += 1;
        empty(&mut conn, "2026-12-16T12:00:03Z", 0, generation, None)?;
    }
    let mut cutoff = None;
    if mixed {
        let owner: String = conn.hget(key, "owner").map_err(db)?;
        use studiofs_meta::redis_engine::snapshot_policy::{EvaluateRequest, evaluate_cmd};
        for (request_generation, failure) in [
            (1, "stale work was admitted"),
            (generation, "unconfirmed work was admitted"),
        ] {
            let command = evaluate_cmd(
                keys.snapshot_policy_evaluate_keys(),
                &EvaluateRequest {
                    owner: &owner,
                    token: first,
                    generation: request_generation,
                    slot_field: &format!("{request_generation}:2026-12-17:09:00:00"),
                    kind: "due",
                    due_ms: &time("2026-12-17T09:00:00Z")?.to_string(),
                    candidate: &format!("{volume}.2026-12-17T09-00-00.000Z"),
                    retention_secs: 14 * 86400,
                },
            );
            let rejected: Vec<String> = command.query(&mut conn).map_err(db)?;
            ensure(rejected == ["err", "SNAP_POLICY_STALE"], failure)?;
        }
    } else {
        write_time("2026-12-17T12:00:00Z")?;
        run_cli_command(&config, &a, context, "confirm", &set)?;
        generation += 1;
        cutoff = Some(time("2026-12-17T12:00:00Z")?);
    }
    empty(&mut conn, "2026-12-17T12:00:01Z", 0, generation, cutoff)?;
    c.unmount(&b.name)?;
    c.restart(&a.name)?;
    let second = empty(&mut conn, "2026-12-17T12:00:02Z", first, generation, cutoff)?;
    c.mount(&b.name)?;
    c.unmount(&a.name)?;
    let third = empty(
        &mut conn,
        "2026-12-17T12:00:03Z",
        second,
        generation,
        cutoff,
    )?;
    c.remount(&a.name)?;
    if mixed {
        write_time("2026-12-17T12:01:00Z")?;
        run_cli_command(&config, &b, context, "reconfirm", &set)?;
        generation += 1;
        cutoff = Some(time("2026-12-17T12:01:00Z")?);
    }
    empty(&mut conn, "2026-12-17T12:01:01Z", 0, generation, cutoff)?;
    empty(&mut conn, "2026-12-18T08:59:59Z", 0, generation, cutoff)?;
    let due = "2026-12-18T09:00:00Z";
    tick(&mut conn, due, 0)?;
    wait("daily snapshot did not become Ready", || {
        Ok(conn
            .hget::<_, _, Option<i64>>(key, "latest_completed_ms")
            .map_err(db)?
            == Some(time(due)?))
    })?;
    tick(&mut conn, "2026-12-18T09:00:01Z", 0)?;
    let records: Vec<(String, String)> = conn.hgetall(&keys.snap_cat).map_err(db)?;
    ensure(
        records.len() == 1
            && conn.hlen::<_, usize>(&keys.snap_jobs).map_err(db)? == 1
            && conn.hlen::<_, usize>(&keys.snap_policy_slots).map_err(db)? == 1,
        "expected one job, slot and snapshot",
    )?;
    let record: serde_json::Value = serde_json::from_str(&records[0].1)?;
    let number = |field: &str| record[field].as_str().and_then(|s| s.parse::<i64>().ok());
    ensure(
        record["lifecycle"] == "ready"
            && record["origin"] == "automatic"
            && number("due_ms") == Some(time(due)?)
            && number("policy_generation") == Some(generation),
        "unexpected Ready snapshot",
    )?;
    for client in [&a, &b] {
        let list = run_cli_command(
            &config,
            client,
            context,
            &format!("ready-{}", client.name),
            &["snapshot", volume, "list"],
        )?;
        ensure(list.contains(&records[0].0), "peer missing snapshot")?;
    }
    let mut expected = 1;
    if !mixed {
        // Replace with identical settings at the due instant. The new
        // generation cannot inherit either confirmation or completion.
        run_cli_command(
            &config,
            &a,
            context,
            "cancel-first",
            &["snapshot", volume, "policy", "cancel"],
        )?;
        let equal = "2026-12-19T09:00:00Z";
        write_time(equal)?;
        run_cli_command(&config, &a, context, "confirm-at-slot", &set)?;
        ensure(
            policy(&mut conn)? == (generation + 1, Some(time(equal)?)),
            "incorrect equality cutoff",
        )?;
        tick(&mut conn, "2026-12-19T09:00:01Z", 0)?;
        ensure(
            conn.hlen::<_, usize>(&keys.snap_jobs).map_err(db)? == 1,
            "confirmation backfilled equal slot",
        )?;
        let before = "2026-12-20T08:59:00Z";
        write_time(before)?;
        run_cli_command(&config, &b, context, "confirm-before-slot", &set)?;
        ensure(
            policy(&mut conn)? == (generation + 2, Some(time(before)?)),
            "identical replacement inherited confirmation",
        )?;
        tick(&mut conn, "2026-12-20T08:59:01Z", 0)?;
        ensure(
            conn.hlen::<_, usize>(&keys.snap_jobs).map_err(db)? == 1,
            "confirmation backfilled yesterday",
        )?;
        c.unmount(&a.name)?;
        c.unmount(&b.name)?;
        write_time("2026-12-21T08:00:00Z")?;
        c.remount(&a.name)?;
        c.remount(&b.name)?;
        tick(&mut conn, "2026-12-21T08:00:01Z", third)?;
        let recovered = time("2026-12-20T09:00:00Z")?;
        wait("outage catch-up did not become Ready", || {
            Ok(conn
                .hget::<_, _, Option<i64>>(key, "latest_completed_ms")
                .map_err(db)?
                == Some(recovered))
        })?;
        tick(&mut conn, "2026-12-21T08:00:02Z", third)?;
        expected = 2;
        for hash in [&keys.snap_jobs, &keys.snap_cat, &keys.snap_policy_slots] {
            ensure(
                conn.hlen::<_, usize>(hash).map_err(db)? == expected,
                "duplicate or missing outage slot",
            )?;
        }
    }
    run_cli_command(
        &config,
        &a,
        context,
        "cancel",
        &["snapshot", volume, "policy", "cancel"],
    )?;
    let disabled = run_cli_command(&config, &b, context, "disabled", &show)?;
    ensure(
        disabled.contains("disabled"),
        "cancellation was not visible to peer",
    )?;
    tick(&mut conn, "2026-12-22T09:00:00Z", 0)?;
    ensure(
        conn.hlen::<_, usize>(&keys.snap_jobs).map_err(db)? == expected,
        "cancelled policy created a job",
    )?;
    let mut summary = json!({
        "scenario":kind.name(),
        "legacy":version.trim(),
        "legacy_sha256":bytes_sha256(&fs::read(&old.studiofs_bin)?),
        "client_sha256":bytes_sha256(&fs::read(&config.studiofs_bin)?),
        "observations":evidence,
        "token":third, "generation":generation, "cutoff":cutoff,
        "due":due, "jobs":expected, "ready":expected, "snapshot":records[0].0,
        "outage_slot":(!mixed).then_some("2026-12-20T09:00:00Z"),
        "stale_request_rejected":mixed,
        "unconfirmed_request_rejected":mixed,
    });
    if kind == SnapshotV2Kind::Daily {
        summary["expiry"] = mounted_expiry(context, &config, c, &keys, &mut conn)?;
    }
    fs::write(
        context.scenario_dir.join("validation.json"),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    Ok(())
}

fn expiry_create_args(volume: &str) -> [String; 5] {
    [
        "snapshot",
        volume,
        "create",
        "--ttl",
        &format!("{}s", EXPIRY_TTL.as_secs()),
    ]
    .map(String::from)
}

fn mounted_expiry(
    context: &ScenarioContext,
    config: &ClientControllerConfig,
    controller: &MultiClientController<SystemClientProcessExecutor>,
    keys: &VolumeKeys,
    conn: &mut redis::Connection,
) -> Result<serde_json::Value, ScenarioError> {
    let writer = controller.client_at(0)?;
    let peer = controller.client_at(1)?;
    let client = snapshot_mount_client(controller)?;
    let marker = b"daily snapshot expiry probe\n";
    write_file_sync(&writer.mount_point.join(RECOVERY_FILE), marker)?;
    wait_for_checksum(
        &peer.mount_point.join(RECOVERY_FILE),
        &bytes_sha256(marker),
        SNAPSHOT_STATE_TIMEOUT,
    )?;
    let output = run_cli_command(
        config,
        writer,
        context,
        "expiry-create",
        &expiry_create_args(&config.volume_name)
            .each_ref()
            .map(String::as_str),
    )?;
    let id =
        parse_snapshot_id(&output).ok_or_else(|| io::Error::other("missing expiry snapshot id"))?;
    let mount = snapshot_mount_path(context, &config.volume_name)?;
    cleanup_stale_mount_before_remount(&mount)?;
    let mut process = spawn_snapshot_mount(config, client, context, &id, &mount)?;
    let mut evidence = json!({"id":id});
    let path = context.scenario_dir.join("expiry.json");
    let mut token = String::new();
    let result = (|| {
        wait_for_snapshot_mount(&mut process, &mount, SNAPSHOT_MOUNT_READY_TIMEOUT)?;
        // This isolated volume has only one smount. Bind its token to this
        // snapshot and sample all expiry predicates in one Valkey transaction.
        token = conn.hget(&keys.snap_mounts, "seq").map_err(db)?;
        wait_with_timeout(
            EXPIRY_TIMEOUT,
            "snapshot did not expire under its mount lease",
            || {
                let (raw, lease, (seconds, micros), artifact, cut): (
                    String,
                    String,
                    (i64, i64),
                    bool,
                    Option<i64>,
                ) = redis::pipe()
                    .atomic()
                    .hget(&keys.snap_cat, &id)
                    .hget(&keys.snap_mounts, &token)
                    .cmd("TIME")
                    .hexists(&keys.snap_art, &id)
                    .zscore(&keys.snap_cuts, &id)
                    .query(conn)
                    .map_err(db)?;
                let cat: serde_json::Value = serde_json::from_str(&raw)?;
                let lease: serde_json::Value = serde_json::from_str(&lease)?;
                let ms = |v: &serde_json::Value| {
                    v["expires_ms"]
                        .as_str()
                        .and_then(|s| s.parse::<i64>().ok())
                        .ok_or_else(|| io::Error::other("missing expiry"))
                };
                let now = seconds * 1000 + micros / 1000;
                let expires = ms(&cat)?;
                let until = ms(&lease)?;
                evidence = json!({"id":id,"lease_token":token,"held":cat["lifecycle"], "expires_ms":expires,
                "server_ms":now,"lease_until_ms":until,"artifact":artifact,"pinned":cut.is_some()});
                fs::write(&path, serde_json::to_vec_pretty(&evidence)?)?;
                ensure(
                    lease["snapshot_id"] == id && until > now && artifact && cut.is_some(),
                    "lost live snapshot lease, artifact or cut",
                )?;
                if cat["lifecycle"] == "ready" {
                    return Ok(false);
                }
                ensure(
                    cat["lifecycle"] == "deleting" && now >= expires,
                    "unexpected lifecycle before expiry",
                )?;
                Ok(true)
            },
        )?;
        ensure(
            fs::read(mount.join(RECOVERY_FILE))? == marker,
            "expired snapshot payload changed",
        )?;
        evidence["readable"] = json!(true);
        Ok(())
    })();
    finish_snapshot_with_cleanup(client, context, config, &mount, &mut process, result)?;
    wait("expired snapshot cleanup incomplete", || {
        let raw: String = conn.hget(&keys.snap_cat, &id).map_err(db)?;
        let cat: serde_json::Value = serde_json::from_str(&raw)?;
        let artifact: bool = conn.hexists(&keys.snap_art, &id).map_err(db)?;
        let cut: Option<i64> = conn.zscore(&keys.snap_cuts, &id).map_err(db)?;
        let lease_exists: bool = conn.hexists(&keys.snap_mounts, &token).map_err(db)?;
        let score: Option<i64> = conn.zscore(&keys.snap_mounts_exp, &token).map_err(db)?;
        let removed = !lease_exists && score.is_none();
        evidence["released"] = cat["lifecycle"].clone();
        evidence["artifact_removed"] = json!(!artifact);
        evidence["pin_removed"] = json!(cut.is_none());
        evidence["lease_removed"] = json!(removed);
        fs::write(&path, serde_json::to_vec_pretty(&evidence)?)?;
        Ok(cat["lifecycle"] == "deleted" && !artifact && cut.is_none() && removed)
    })?;
    Ok(evidence)
}

pub(super) fn validate(
    context: &ScenarioContext,
    kind: SnapshotV2Kind,
) -> Result<Vec<String>, ScenarioError> {
    let summary: serde_json::Value =
        serde_json::from_slice(&fs::read(context.scenario_dir.join("validation.json"))?)?;
    validate_summary(&summary, kind)?;
    Ok(vec![format!(
        "artifacts/scenarios/{}/validation.json",
        kind.name()
    )])
}

fn validate_summary(summary: &serde_json::Value, kind: SnapshotV2Kind) -> io::Result<()> {
    if kind == SnapshotV2Kind::Mixed {
        ensure(
            summary["stale_request_rejected"] == true
                && summary["unconfirmed_request_rejected"] == true,
            "missing mixed policy rejection evidence",
        )?;
        let mut previous = 0;
        let mut leases = 0;
        for row in summary["observations"]
            .as_array()
            .into_iter()
            .flatten()
            .filter(|row| row["generation"] == 2)
        {
            let token = row["token"].as_i64().unwrap_or_default();
            ensure(
                row.get("cutoff").is_some_and(serde_json::Value::is_null)
                    && token > 0
                    && token >= previous,
                "invalid inactive generation observation",
            )?;
            if token > previous {
                leases += 1;
                previous = token;
            }
        }
        ensure(leases >= 3, "missing inactive generation handoffs")?;
    }
    if kind == SnapshotV2Kind::Daily {
        let e = &summary["expiry"];
        let times = (
            e["expires_ms"].as_i64(),
            e["server_ms"].as_i64(),
            e["lease_until_ms"].as_i64(),
        );
        ensure(
            e["id"].as_str().is_some_and(|id| !id.is_empty())
                && matches!(times, (Some(exp),Some(now),Some(until)) if exp > 0 && exp <= now && now < until)
                && e["held"] == "deleting"
                && e["released"] == "deleted"
                && [
                    "artifact",
                    "pinned",
                    "readable",
                    "artifact_removed",
                    "pin_removed",
                    "lease_removed",
                ]
                .iter()
                .all(|field| e[*field] == true),
            "invalid mounted expiry evidence",
        )?;
    }
    let expected = if kind == SnapshotV2Kind::Mixed { 1 } else { 2 };
    ensure(
        summary["scenario"] == kind.name()
            && summary["ready"] == expected
            && summary["jobs"] == expected
            && summary["observations"]
                .as_array()
                .is_some_and(|rows| rows.len() >= 5),
        "invalid policy evidence",
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn expiry_create_covers_slow_mount_and_cleanup() {
        let args = expiry_create_args("probe");
        assert_eq!(&args[..4], ["snapshot", "probe", "create", "--ttl"]);
        let ttl = Duration::from_secs(args[4].strip_suffix('s').unwrap().parse().unwrap());
        let slow_start = SNAPSHOT_MOUNT_READY_TIMEOUT - Duration::from_secs(1);
        assert!(
            ttl > slow_start,
            "{ttl:?} expires before readiness at {slow_start:?}"
        );
        assert!(ttl >= SNAPSHOT_MOUNT_READY_TIMEOUT + Duration::from_secs(15));
        assert!(EXPIRY_TIMEOUT >= ttl + OBSERVATION_TIMEOUT);
    }

    #[test]
    fn daily_requires_live_expiry_and_cleanup() {
        let mut summary = json!({
            "scenario": SnapshotV2Kind::Daily.name(), "ready":2, "jobs":2,
            "observations":[1,2,3,4,5],
            "expiry":{"id":"manual", "expires_ms":10, "server_ms":11,
                "lease_until_ms":12, "held":"deleting", "artifact":true,
                "pinned":true, "readable":true, "released":"deleted",
                "artifact_removed":true, "pin_removed":true, "lease_removed":true}
        });
        let validate = |s: &serde_json::Value| validate_summary(s, SnapshotV2Kind::Daily);
        validate(&summary).unwrap();
        for field in summary["expiry"].as_object().unwrap().keys() {
            let mut broken = summary.clone();
            broken["expiry"][field] = json!(null);
            assert!(validate(&broken).is_err(), "{field}");
        }
        summary["expiry"]["lease_until_ms"] = json!(11);
        assert!(validate(&summary).is_err());
        summary["expiry"]["server_ms"] = json!(9);
        assert!(validate(&summary).is_err());
    }

    fn mixed_summary() -> serde_json::Value {
        json!({"scenario":SnapshotV2Kind::Mixed.name(), "ready":1,"jobs":1,
            "stale_request_rejected":true,"unconfirmed_request_rejected":true,
            "observations":[{"generation":1,"token":1},
                {"generation":2,"token":1,"cutoff":null},
                {"generation":2,"token":1,"cutoff":null},
                {"generation":2,"token":2,"cutoff":null},
                {"generation":2,"token":3,"cutoff":null}]})
    }

    #[test]
    fn mixed_requires_both_rejections() {
        let mut summary = mixed_summary();
        validate_summary(&summary, SnapshotV2Kind::Mixed).unwrap();
        for field in ["unconfirmed_request_rejected", "stale_request_rejected"] {
            summary[field] = json!(false);
            assert!(
                validate_summary(&summary, SnapshotV2Kind::Mixed).is_err(),
                "{field}"
            );
            summary[field] = json!(true);
        }
    }

    #[test]
    fn mixed_requires_advancing_inactive_tokens() {
        for (field, value) in [
            ("token", 2),
            ("token", 1),
            ("generation", 3),
            ("cutoff", 42),
        ] {
            let mut summary = mixed_summary();
            summary["observations"][4][field] = json!(value);
            assert!(
                validate_summary(&summary, SnapshotV2Kind::Mixed).is_err(),
                "{field} {value}"
            );
        }
    }
}
