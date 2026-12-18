//! Controlled-clock tests on two writable mounts and a separate 0.2.8 writer.
//! The clock marker identifies a completed evaluation by lease token and time.
//! The server clock continues to fence leases and timestamp actual captures.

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
fn wait(detail: &str, mut check: impl FnMut() -> io::Result<bool>) -> io::Result<()> {
    let start = Instant::now();
    while !check()? {
        ensure(start.elapsed() < Duration::from_secs(85), detail)?;
        thread::sleep(SNAPSHOT_POLL_INTERVAL);
    }
    Ok(())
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
    let info = RedbMetaEngine::open_read_only(&a.local_metadata_db)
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
    let mut conn = redis::Client::open(redis.url)
        .map_err(db)?
        .get_connection_with_timeout(timeout)
        .map_err(db)?;
    conn.set_read_timeout(Some(timeout)).map_err(db)?;
    conn.set_write_timeout(Some(timeout)).map_err(db)?;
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
    fs::write(
        context.scenario_dir.join("validation.json"),
        serde_json::to_vec_pretty(&json!({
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
        }))?,
    )?;
    Ok(())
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
