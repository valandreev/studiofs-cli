//! Distinguish admission from local commit and publication through public observations.
use super::*;

pub(super) const DRAFT_COUNT: usize = 64;
const MAX_OPEN_DRAFTS: usize = 256;
const MAX_ATTEMPTS: usize = 4;
const DIRTY: &[u8] = b"published plus an unflushed tail";

fn observe_until_witness(mut observe: impl FnMut(usize) -> Check<bool>) -> Check {
    for attempt in 1..=MAX_ATTEMPTS {
        if observe(attempt)? {
            return Ok(());
        }
    }
    Err(fail(format!(
        "no pending namespace create observed after {MAX_ATTEMPTS} attempts"
    )))
}

fn stop_mac_drafts(stop: &mpsc::Receiver<bool>, succeeded: &mut bool) -> bool {
    // A successful observer can exit before macOS has all 64 open drafts.
    match stop.try_recv() {
        Ok(ok) => {
            *succeeded = ok;
            !ok
        }
        Err(mpsc::TryRecvError::Disconnected) => !*succeeded,
        Err(mpsc::TryRecvError::Empty) => false,
    }
}

#[test]
fn mac_drafts_stop_on_disconnect_unless_find_succeeded() {
    for outcome in [None, Some(false), Some(true)] {
        let (tx, rx) = mpsc::sync_channel(1);
        let mut succeeded = false;
        assert!(!stop_mac_drafts(&rx, &mut succeeded));
        if let Some(ok) = outcome {
            tx.send(ok).unwrap();
        }
        drop(tx);
        assert_eq!(stop_mac_drafts(&rx, &mut succeeded), outcome != Some(true));
        assert_eq!(stop_mac_drafts(&rx, &mut succeeded), outcome != Some(true));
    }
}

pub(super) fn local_draft(row: &Value) -> bool {
    row["type"] == "f"
        && row["size"] == 0
        && row["sync_state"] == "local"
        && row["detail"] == "pending_writes"
}

pub(super) fn deferred(row: &Value, admitted: u64, committed: u64) -> bool {
    row["type"] == "f"
        && row["size"] == 0
        && row["sync_state"] == "local"
        && row["mtime"]["ns"]
            .as_u64()
            .is_some_and(|ns| native_time(ns) == admitted)
        && committed > admitted
}

pub(super) fn writers(p: &Probe) -> Check {
    const BASE: &[u8] = b"published";
    let live = p.mount.join("live");
    let dirty = live.join("comp/dirty.exr");
    write_mounted_file_with_readback(dirty.clone(), BASE, "writer baseline", true)?;
    p.barrier("published", "live", 0)?;
    let rows = p.query(
        "synced",
        "live",
        &["--sync-state", "synced"],
        &[".", "comp", "comp/dirty.exr"],
        3,
    )?;
    if rows.iter().any(|r| r["sync_state"] != "synced") || rows[2]["size"] != BASE.len() {
        return Err(fail("published baseline did not match"));
    }

    // No namespace changes. A synced directory must not prune a dirty child.
    let path = dirty.clone();
    let writer = run_bounded_mounted_io(
        "dirty published child",
        MOUNTED_WRITE_READBACK_TIMEOUT,
        move || {
            let mut file = OpenOptions::new().append(true).open(path)?;
            file.write_all(&DIRTY[BASE.len()..])?;
            Ok(file)
        },
    )?;
    let local = p.query(
        "dirty-child",
        "live",
        &["--sync-state", "local", "--type", "f"],
        &["comp/dirty.exr"],
        3,
    )?;
    let parents = p.query(
        "synced-parent",
        "live",
        &["--sync-state", "synced", "--type", "d"],
        &[".", "comp"],
        3,
    )?;
    if local[0]["inode"] != rows[2]["inode"]
        || local[0]["size"] != DIRTY.len()
        || local[0]["sync_state"] != "local"
        || local[0]["detail"] != "pending_writes"
        || parents[1]["inode"] != rows[1]["inode"]
        || parents[1]["sync_state"] != "synced"
    {
        return Err(fail(
            "dirty child did not remain visible beneath the synced parent",
        ));
    }

    let deadline = Instant::now() + LIMIT;
    observe_until_witness(|attempt| {
        if cfg!(target_os = "macos") {
            return observe_drafts(p, attempt, deadline);
        }
        if Instant::now() >= deadline {
            return Err(fail(format!(
                "no pending namespace create observed after {} attempts (timeout)",
                attempt - 1
            )));
        }
        // Preserve each observation independently. Only a witnessed pair belongs
        // in the ordered scenario log, even when earlier batches fully committed.
        let probe = Probe {
            dir: p.dir.join(format!("attempt-{attempt}")),
            ..p.clone()
        };
        fs::create_dir(&probe.dir)?;
        let log = probe.dir.join(EVIDENCE);
        fs::File::create(&log)?;
        if !observe_drafts(&probe, attempt, deadline)? {
            probe.record("miss", json!({"attempt":attempt}))?;
            eprintln!("mounted-find attempt {attempt}: all observed drafts committed");
            return Ok(false);
        }
        OpenOptions::new()
            .append(true)
            .open(p.dir.join(EVIDENCE))?
            .write_all(&fs::read(log)?)?;
        Ok(true)
    })?;
    run_bounded_mounted_io("close dirty writer", LIMIT, move || {
        drop(writer);
        Ok(())
    })
}

fn observe_drafts(p: &Probe, attempt: usize, deadline: Instant) -> Check<bool> {
    let live = p.mount.join("live");
    let dirty = live.join("comp/dirty.exr");
    let remaining = || deadline.saturating_duration_since(Instant::now());
    // Start the CLI on the first successful admission and keep creating.
    // Process startup can exceed the namespace worker's whole batch window.
    // A live walk may see a prefix. Check every observed name against the
    // generator. A post-open stat on macFUSE may already see the commit.
    let root = live.clone();
    let (doc, files) = thread::scope(|scope| -> Check<_> {
        let (admitted, ready) = mpsc::sync_channel(1);
        let (finished, stop) = mpsc::sync_channel(1);
        let search = scope.spawn(move || {
            ready
                .recv_timeout(remaining())
                .map_err(|_| fail("missing first admission"))?;
            let result = p.find(
                "writers",
                "live",
                &["--type", "f", "--sync-state", "local"],
                0,
            );
            let _ = finished.send(result.is_ok());
            result
        });
        let files = run_bounded_mounted_io("admit empty drafts", remaining(), move || {
            let mut succeeded = false;
            let mut files = Vec::new();
            loop {
                let i = files.len();
                let name = if attempt == 1 {
                    format!("new-{i:03}.exr")
                } else {
                    format!("new-{attempt}-{i:03}.exr")
                };
                let file = fs::File::create_new(root.join(&name))?;
                let stat = file.metadata()?;
                if i == 0 {
                    admitted.send(()).map_err(io::Error::other)?;
                }
                files.push((name, file, stat));
                if cfg!(target_os = "macos") {
                    if files.len() == DRAFT_COUNT || stop_mac_drafts(&stop, &mut succeeded) {
                        break;
                    }
                    continue;
                }
                if files.len() == MAX_OPEN_DRAFTS
                    || !matches!(stop.try_recv(), Err(mpsc::TryRecvError::Empty))
                {
                    break;
                }
            }
            Ok(files)
        })?;
        Ok((
            search
                .join()
                .map_err(|_| fail("Find observer panicked"))??,
            files,
        ))
    })?;
    let rows = doc["entries"]
        .as_array()
        .ok_or_else(|| fail("missing writer results"))?;
    if rows.len() < 2 {
        return Err(fail("Find omitted the first admitted draft"));
    }
    let mut expected = vec!["comp/dirty.exr"];
    expected.extend(
        files
            .iter()
            .map(|f| f.0.as_str())
            .take(rows.len().saturating_sub(1)),
    );
    check_rows(&doc, &expected, expected.len() + 2, false)?;
    check_file(
        &rows[0],
        &bounded_mounted_metadata(dirty.clone(), "stat writer", MOUNTED_WRITE_READBACK_TIMEOUT)?,
        DIRTY.len(),
    )?;
    if rows[0]["sync_state"] != "local" || rows[0]["detail"] != "pending_writes" {
        return Err(fail("missing dirty writer evidence"));
    }
    // Both an admitted create and a committed empty draft can report
    // pending_writes. No write, rename or setattr touches these files.
    let files = run_bounded_mounted_io("drain namespace creates", remaining(), move || {
        let Some((_, last, _)) = files.last() else {
            return Err(io::Error::other("empty draft fixture"));
        };
        last.sync_all()?;
        let mut files = files;
        if cfg!(target_os = "macos") {
            // Measure the open handles after the barrier, independently of
            // whether their first stat preceded the namespace commit.
            for (_, file, stat) in &mut files {
                *stat = file.metadata()?;
            }
        }
        Ok(files)
    })?;
    let all: Vec<_> = std::iter::once("comp/dirty.exr")
        .chain(files.iter().map(|f| f.0.as_str()))
        .collect();
    let settled = p.query("settled", "live", &["--type", "f"], &all, all.len() + 2)?;
    if rows[0]["inode"] != settled[0]["inode"] || settled[0]["size"] != DIRTY.len() {
        return Err(fail("dirty writer changed during settlement"));
    }
    let mut witness = None;
    for ((row, after), (name, _, initial)) in rows[1..].iter().zip(&settled[1..]).zip(&files) {
        if !local_draft(row)
            || row["inode"].as_u64().is_none()
            || row["inode"] != after["inode"]
            || after["type"] != "f"
            || after["size"] != 0
        {
            return Err(fail("live draft changed identity or state"));
        }
        if cfg!(target_os = "macos") {
            continue;
        }
        let admitted = modified(initial)?;
        let committed = after["mtime"]["ns"]
            .as_u64()
            .map(native_time)
            .ok_or_else(|| fail("missing committed mtime"))?;
        if deferred(row, admitted, committed) {
            check_file(row, initial, 0)?;
            witness.get_or_insert((name.clone(), after, admitted, committed));
        } else {
            let seen = row["mtime"]["ns"].as_u64().map(native_time);
            // The first stat can run after the commit. Find may then still show
            // the earlier admission time, which is valid but cannot be proven.
            let late_stat = admitted == committed && seen.is_some_and(|ns| ns < committed);
            if committed < admitted || (seen != Some(committed) && !late_stat) {
                return Err(fail("draft mtime matches neither admission nor commit"));
            }
        }
    }
    p.query(
        "no-false-synced",
        "live",
        &["--type", "f", "--sync-state", "synced"],
        &[],
        files.len() + 3,
    )?;
    let mut checked_open = 0;
    if cfg!(target_os = "macos") {
        // Check every open draft against the native handle. This is a separate
        // claim from the pre-commit visibility exercised by the VFS tests.
        let open = p.query(
            "open-drafts",
            "live",
            &["--type", "f", "--sync-state", "local"],
            &all,
            all.len() + 2,
        )?;
        for ((row, after), (_, _, stat)) in open[1..].iter().zip(&settled[1..]).zip(&files) {
            if !local_draft(row) || row["inode"] != after["inode"] {
                return Err(fail("missing open draft evidence"));
            }
            check_file(row, stat, 0)?;
            checked_open += 1;
        }
    }
    let missed = !cfg!(target_os = "macos") && witness.is_none();
    let root = live.clone();
    run_bounded_mounted_io("verify live bytes and close", remaining(), move || {
        if fs::read(dirty)? != DIRTY {
            return Err(io::Error::other("wrong live bytes or EOF"));
        }
        for (name, file, _) in files {
            drop(file);
            if missed {
                fs::remove_file(root.join(name))?;
            }
        }
        Ok(())
    })?;
    if missed {
        return Ok(false);
    }
    let Some((name, after, admitted, committed)) = witness else {
        for (i, row) in settled[1..].iter().enumerate() {
            let stat = bounded_mounted_metadata(
                live.join(format!("new-{i:03}.exr")),
                "stat released draft",
                MOUNTED_WRITE_READBACK_TIMEOUT,
            )?;
            check_file(row, &stat, 0)?;
        }
        fs::write(
            p.dir.join(OPEN_DRAFTS),
            serde_json::to_vec_pretty(&json!({
                "phase": "open-drafts",
                "checked_open": checked_open,
                "checked_released": settled.len() - 1,
                "deferred_verified": false,
            }))?,
        )?;
        return Ok(true);
    };
    // The open handle can still cache the create reply. Require the mounted
    // path to confirm the second timestamp after release, too.
    let path = live.join(&name);
    let until = deadline.min(Instant::now() + MOUNTED_WRITE_READBACK_TIMEOUT);
    loop {
        let stat = bounded_mounted_metadata(
            path.clone(),
            "stat settled draft",
            until.saturating_duration_since(Instant::now()),
        )?;
        if modified(&stat)? == committed {
            check_file(after, &stat, 0)?;
            break;
        }
        if Instant::now() >= until {
            return Err(fail("stat did not confirm the namespace commit"));
        }
    }
    p.record(
        "deferred",
        json!({"attempt":attempt,"path":name,"admitted_ns":admitted,"committed_ns":committed}),
    )?;
    Ok(true)
}

pub(super) fn failure(p: &Probe, compose: &ComposeServiceControl) -> Check {
    let probe = (|| {
        compose.stop_service(RUSTFS_SERVICE_NAME, &SystemCommandExecutor)?;
        p.record("stopped", json!(RUSTFS_SERVICE_NAME))?;
        const FAILED: &str = "failed.exr";
        let payload: Vec<_> = (0..=250u8).cycle().take(131_089).collect();
        write_mounted_file_with_readback(
            p.mount.join(FAILED),
            &payload,
            "unpublishable take",
            true,
        )?;
        // The independent publication barrier distinguishes a sticky upload
        // failure from an outage with retries still in progress.
        p.barrier("sticky", FAILED, 4)?;
        let rows = p.query("error", FAILED, &["--sync-state", "error"], &["."], 1)?;
        if rows[0]["sync_state"] != "error"
            || rows[0]["detail"] != "sync_failed"
            || rows[0]["size"] != payload.len()
        {
            return Err(fail("wrong sticky failure annotation"));
        }
        p.query(
            "error-excluded",
            FAILED,
            &["--sync-state", "synced"],
            &[],
            1,
        )?;
        Ok(())
    })();
    // A failing stop probe can still have stopped the service.
    let restore = compose
        .start_service(RUSTFS_SERVICE_NAME, &SystemCommandExecutor)
        .map_err(ScenarioError::from)
        .and_then(|_| p.record("restored", json!(RUSTFS_SERVICE_NAME)));
    match (probe, restore) {
        (Err(primary), Err(cleanup)) => Err(ScenarioError::CleanupAfterFailure {
            context: NAME.into(),
            primary: Box::new(primary),
            cleanup: Box::new(cleanup),
        }),
        (result, Ok(())) | (Ok(()), result) => result,
    }
}

#[test]
fn only_consistent_misses_can_repeat_and_never_pass_at_the_bound() {
    let mut count = 0;
    let error = observe_until_witness(|attempt| {
        count = attempt;
        Ok(false)
    })
    .unwrap_err();
    assert_eq!(count, MAX_ATTEMPTS);
    assert!(error.to_string().contains(&format!("{count} attempts")));
    observe_until_witness(|attempt| Ok(attempt == MAX_ATTEMPTS)).unwrap();
    assert!(
        observe_until_witness(|attempt| {
            assert_eq!(attempt, 1);
            Err(fail("inconsistent row"))
        })
        .is_err()
    );
}
