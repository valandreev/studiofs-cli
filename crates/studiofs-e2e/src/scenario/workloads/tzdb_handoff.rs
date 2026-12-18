//! One fresh Compose run per binary order and backend. Only policy time moves.
use super::*;
use std::collections::BTreeMap;

const ACTIVATION: &str = "2026-12-14T12:00:00Z";

fn millis(time: &str) -> io::Result<i64> {
    time.parse::<jiff::Timestamp>()
        .map(|t| t.as_millisecond())
        .map_err(io::Error::other)
}

#[derive(Serialize, Deserialize)]
struct Slot {
    local_key: String,
    due_ms: i64,
    id: String,
    job: Option<String>,
    lifecycle: Option<String>,
}

#[derive(Serialize, Deserialize)]
struct State {
    generation: i64,
    owner: String,
    fencing_token: i64,
    latest: Option<i64>,
    slots: Vec<Slot>,
    jobs: usize,
    catalog: usize,
}

const QUERY: &str = r#"
SELECT json_build_object(
  'generation',p.generation,'owner',l.owner,'fencing_token',l.fencing_token,
  'latest',(extract(epoch FROM p.latest_completed_slot)*1000)::bigint,
  'slots',COALESCE((SELECT json_agg(json_build_object(
    'local_key',s.generation||':'||s.local_date||':'||s.daily_at,
    'due_ms',(extract(epoch FROM s.due_at)*1000)::bigint,
    'id',s.snapshot_id,'job',j.state,'lifecycle',c.lifecycle) ORDER BY s.local_date)
    FROM snapshot_policy_slots s
    LEFT JOIN snapshot_creation_jobs j USING (vol,snapshot_id)
    LEFT JOIN snapshot_catalog c ON c.vol=s.vol AND c.id=s.snapshot_id
    WHERE s.vol=p.vol),'[]'::json),
  'jobs',(SELECT count(*) FROM snapshot_creation_jobs WHERE vol=p.vol),
  'catalog',(SELECT count(*) FROM snapshot_catalog WHERE vol=p.vol))::text
FROM snapshot_policies p JOIN snapshot_policy_evaluator_leases l USING (vol)
JOIN volumes v USING (vol)
WHERE v.name=$1 AND p.enabled AND p.timezone='America/Vancouver'
  AND l.lease_expires_at > clock_timestamp()
"#;

fn postgres(config: &ClientControllerConfig) -> io::Result<Option<State>> {
    let tls = config.postgres_tls()?;
    tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()?
        .block_on(async {
            tokio::time::timeout(Duration::from_secs(15), async {
                let conn = connect_snapshot_state(&config.meta_dsn, &tls)
                    .await
                    .map_err(|_| io::Error::other("PostgreSQL policy connection failed"))?;
                let row = conn
                    .client
                    .query_opt(QUERY, &[&config.volume_name])
                    .await
                    .map_err(|_| io::Error::other("PostgreSQL policy query failed"))?;
                row.map(|r| serde_json::from_str(r.get::<_, &str>(0)).map_err(io::Error::other))
                    .transpose()
            })
            .await
            .map_err(io::Error::other)?
        })
}

fn valkey(keys: &VolumeKeys, c: &mut redis::Connection) -> io::Result<Option<State>> {
    let policy: BTreeMap<String, String> = c.hgetall(&keys.snap_policy).map_err(db)?;
    let number = |key: &str| policy.get(key).and_then(|v| v.parse::<i64>().ok());
    ensure(
        number("activation_generation") == Some(1)
            && number("activation_ms") == Some(millis(ACTIVATION)?),
        "Valkey activation changed",
    )?;
    let (sec, micro): (i64, i64) = redis::cmd("TIME").query(c).map_err(db)?;
    if number("expires_at_ms").unwrap_or_default() <= sec * 1000 + micro / 1000 {
        return Ok(None);
    }
    let mut hash = |key: &str| -> io::Result<BTreeMap<String, serde_json::Value>> {
        let entries: Vec<(String, String)> = c.hgetall(key).map_err(db)?;
        entries
            .into_iter()
            .map(|(k, v)| Ok((k, serde_json::from_str(&v)?)))
            .collect()
    };
    let rows = hash(&keys.snap_policy_slots)?;
    let jobs = hash(&keys.snap_jobs)?;
    let catalog = hash(&keys.snap_cat)?;
    let mut slots = Vec::new();
    for (local_key, row) in rows {
        let id = row["snapshot_id"]
            .as_str()
            .ok_or_else(|| io::Error::other("missing slot ID"))?
            .to_owned();
        slots.push(Slot {
            local_key,
            due_ms: row["due_ms"]
                .as_str()
                .and_then(|s| s.parse().ok())
                .or_else(|| row["due_ms"].as_i64())
                .ok_or_else(|| io::Error::other("missing due time"))?,
            job: jobs
                .get(&id)
                .and_then(|j| j["state"].as_str())
                .map(str::to_owned),
            lifecycle: catalog
                .get(&id)
                .and_then(|s| s["lifecycle"].as_str())
                .map(str::to_owned),
            id,
        });
    }
    Ok(Some(State {
        generation: number("generation").unwrap_or_default(),
        owner: policy.get("owner").cloned().unwrap_or_default(),
        fencing_token: number("fencing_token").unwrap_or_default(),
        latest: number("latest_completed_ms"),
        slots,
        jobs: jobs.len(),
        catalog: catalog.len(),
    }))
}

#[derive(Serialize, Deserialize)]
struct Observation {
    instant: String,
    pid: u32,
    state: State,
}

#[derive(Serialize, Deserialize)]
struct Evidence {
    first_sha256: String,
    second_sha256: String,
    observations: Vec<Observation>,
}

fn ticks(kind: SnapshotV2Kind) -> [&'static str; 4] {
    if kind == SnapshotV2Kind::OldFirst {
        [
            "2026-12-15T09:01:00Z",
            "2026-12-15T09:02:00Z",
            "2026-12-16T08:00:00Z",
            "2026-12-16T08:01:00Z",
        ]
    } else {
        [
            "2026-12-15T08:01:00Z",
            "2026-12-15T09:02:00Z",
            "2026-12-16T09:00:00Z",
            "2026-12-16T09:01:00Z",
        ]
    }
}

fn check(e: &Evidence, kind: SnapshotV2Kind, clock: &Path) -> io::Result<()> {
    ensure(
        e.first_sha256 != e.second_sha256
            && [&e.first_sha256, &e.second_sha256]
                .iter()
                .all(|h| h.len() == 64 && h.bytes().all(|b| b.is_ascii_hexdigit())),
        "expected distinct debug binaries",
    )?;
    let times = ticks(kind);
    for (i, o) in e.observations.iter().enumerate() {
        let s = &o.state;
        let first = &e.observations[0].state;
        ensure(
            times.get(i) == Some(&o.instant.as_str())
                && s.generation == 1
                && s.owner.starts_with(&format!("vfs-policy-{}-", o.pid))
                && s.fencing_token > 0
                && clock
                    .with_extension(format!("{}-{}", s.fencing_token, millis(&o.instant)?))
                    .is_file(),
            "missing evaluation proof",
        )?;
        ensure(
            i == 0 || (s.fencing_token > first.fencing_token && s.owner != first.owner),
            "lease did not transfer",
        )?;
        let n = if i == 3 { 2 } else { 1 };
        ensure(
            s.slots.len() == n
                && s.jobs == n
                && s.catalog == n
                && s.latest == Some(millis(times[if i == 3 { 3 } else { 0 }])?),
            "wrong slot, job or catalog count or latest completion",
        )?;
        for (slot, due) in s.slots.iter().zip([times[0], times[3]]) {
            ensure(
                slot.local_key == format!("1:{}:01:01:00", &due[..10])
                    && slot.due_ms == millis(due)?
                    && !slot.id.is_empty()
                    && slot.job.as_deref() == Some("completed")
                    && slot.lifecycle.as_deref() == Some("ready"),
                "incorrect daily slot or completion",
            )?;
        }
        ensure(
            s.slots[0].id == first.slots[0].id && (n == 1 || s.slots[1].id != s.slots[0].id),
            "snapshot identity changed or reused",
        )?;
    }
    Ok(())
}

pub(in crate::scenario::workloads::snapshot_v2) fn run(
    context: &ScenarioContext,
    config: &ClientControllerConfig,
    c: &mut MultiClientController<SystemClientProcessExecutor>,
    kind: SnapshotV2Kind,
) -> Result<(), ScenarioError> {
    let old = std::env::var_os("STUDIOFS_E2E_TZDB_BASELINE").ok_or_else(|| {
        io::Error::other("set STUDIOFS_E2E_TZDB_BASELINE to the pre-update debug CLI")
    })?;
    let mut bins = [
        PathBuf::from(old).canonicalize()?,
        config.studiofs_bin.canonicalize()?,
    ];
    if kind == SnapshotV2Kind::NewFirst {
        bins.reverse();
    }
    let clock = context.scenario_dir.canonicalize()?.join("policy-clock");
    let mut evidence = Evidence {
        first_sha256: bytes_sha256(&fs::read(&bins[0])?),
        second_sha256: bytes_sha256(&fs::read(&bins[1])?),
        observations: vec![],
    };
    check(&evidence, kind, &clock)?;
    let report = context.scenario_dir.join("validation.json");
    fs::write(&report, serde_json::to_vec_pretty(&evidence)?)?;
    let [a, b] = ["client-a", "client-b"];
    c.create_clients([a, b])?;
    for (name, bin) in [a, b].into_iter().zip(bins) {
        c.set_client_bin_override(name, bin)?;
        c.set_client_env_overrides(
            name,
            [("STUDIOFS_SNAPSHOT_TEST_CLOCK", clock.display().to_string())],
        )?;
    }
    fs::write(&clock, ACTIVATION)?;
    c.init_first_client()?;
    c.discover_additional_clients()?;
    let mut redis = match config.meta_backend() {
        MetaBackend::Postgres => None,
        MetaBackend::Valkey => Some(valkey_connection(c.client_at(0)?)?),
    };
    c.run_cli(
        a,
        "policy-set",
        [
            "snapshot",
            &config.volume_name,
            "policy",
            "set",
            "--daily-at",
            "01:01",
            "--timezone",
            "America/Vancouver",
            "--retention",
            "14d",
        ]
        .map(String::from)
        .into(),
    )?;
    let times = ticks(kind);
    for (i, instant) in times.into_iter().enumerate() {
        let tmp = clock.with_extension("new");
        fs::write(&tmp, instant)?;
        fs::rename(tmp, &clock)?;
        let client = if i == 0 { a } else { b };
        if i < 2 {
            c.mount(client)?;
        }
        let pid = c
            .client_by_name(client)?
            .process_id
            .ok_or_else(|| io::Error::other("missing mount PID"))?;
        let suffix = format!("-{}", millis(instant)?);
        wait(
            "missing evaluator marker or completion (both CLIs must be debug builds)",
            || {
                // Observe durable state only after this tick was evaluated.
                if !fs::read_dir(&context.scenario_dir)?.any(|entry| {
                    entry.is_ok_and(|f| f.file_name().to_string_lossy().ends_with(&suffix))
                }) {
                    return Ok(false);
                }
                let Some(state) = (match &mut redis {
                    Some((keys, conn)) => valkey(keys, conn)?,
                    None => postgres(config)?,
                }) else {
                    return Ok(false);
                };
                if !clock
                    .with_extension(format!("{}{suffix}", state.fencing_token))
                    .is_file()
                {
                    return Ok(false);
                }
                ensure(
                    state.slots.len() == if i == 3 { 2 } else { 1 },
                    "missing or early slot after evaluation",
                )?;
                if state.latest != Some(millis(times[if i == 3 { 3 } else { 0 }])?) {
                    return Ok(false);
                }
                evidence.observations.push(Observation {
                    instant: instant.into(),
                    pid,
                    state,
                });
                fs::write(&report, serde_json::to_vec_pretty(&evidence)?)?;
                check(&evidence, kind, &clock)?;
                Ok(true)
            },
        )?;
        if i == 0 {
            c.unmount(a)?;
        }
    }
    Ok(())
}

pub(in crate::scenario::workloads::snapshot_v2) fn validate(
    context: &ScenarioContext,
    kind: SnapshotV2Kind,
) -> Result<Vec<String>, ScenarioError> {
    let e: Evidence =
        serde_json::from_slice(&fs::read(context.scenario_dir.join("validation.json"))?)?;
    ensure(e.observations.len() == 4, "incomplete handoff")?;
    check(&e, kind, &context.scenario_dir.join("policy-clock"))?;
    Ok(vec![format!(
        "artifacts/scenarios/{}/validation.json",
        kind.name()
    )])
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn tzdb_handoff_checks_both_orders_and_rejects_invalid_proofs() -> io::Result<()> {
        for kind in [SnapshotV2Kind::OldFirst, SnapshotV2Kind::NewFirst] {
            let dir = tempfile::tempdir()?;
            let clock = dir.path().join("policy-clock");
            let mut e = Evidence {
                first_sha256: "a".repeat(64),
                second_sha256: "b".repeat(64),
                observations: vec![],
            };
            let times = ticks(kind);
            for (i, instant) in times.into_iter().enumerate() {
                let pid = if i == 0 { 1 } else { 2 };
                fs::write(
                    clock.with_extension(format!("{pid}-{}", millis(instant)?)),
                    [],
                )?;
                let jobs = if i == 3 { 2 } else { 1 };
                let slots = [times[0], times[3]]
                    .into_iter()
                    .take(jobs)
                    .map(|due| {
                        Ok(Slot {
                            local_key: format!("1:{}:01:01:00", &due[..10]),
                            due_ms: millis(due)?,
                            id: due.to_owned(),
                            job: Some("completed".into()),
                            lifecycle: Some("ready".into()),
                        })
                    })
                    .collect::<io::Result<Vec<_>>>()?;
                e.observations.push(Observation {
                    instant: instant.into(),
                    pid,
                    state: State {
                        generation: 1,
                        owner: format!("vfs-policy-{pid}-mount"),
                        fencing_token: i64::from(pid),
                        latest: Some(slots[jobs - 1].due_ms),
                        slots,
                        jobs,
                        catalog: jobs,
                    },
                });
            }
            check(&e, kind, &clock)?;
            e.observations[1].state.slots[0].id = "replacement".into();
            assert!(check(&e, kind, &clock).is_err());
            e.observations[1].state.slots[0].id = times[0].into();
            e.observations[2].state.jobs = 2;
            assert!(check(&e, kind, &clock).is_err());
            e.observations[2].state.jobs = 1;
            check(&e, kind, &clock)?;
            fs::remove_file(clock.with_extension(format!("2-{}", millis(times[1])?)))?;
            assert!(check(&e, kind, &clock).is_err());
        }
        Ok(())
    }
}
