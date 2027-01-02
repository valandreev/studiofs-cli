//! Distinguish admission from local commit and publication through public observations.
use super::*;

pub(super) const DRAFT_COUNT: usize = 64;
const MAX_OPEN_DRAFTS: usize = 512;
// A timed wait immediately after 64 creates can outlast a whole namespace
// batch on Windows. Keep admitting at full speed through typical CLI startup.
const INITIAL_BURST: usize = 128;
// Allow about 3.1 s of paced admissions after the initial burst, keeping
// the interval below the namespace worker's 10 ms batch linger.
const ADMISSION_INTERVAL: Duration = Duration::from_millis(8);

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
fn draft_pacing_covers_multi_second_startup() {
    let window = ADMISSION_INTERVAL * (MAX_OPEN_DRAFTS - INITIAL_BURST) as u32;
    assert!(window >= Duration::from_secs(3));
    assert!(ADMISSION_INTERVAL < Duration::from_millis(10));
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
    const DIRTY: &[u8] = b"published plus an unflushed tail";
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
                .recv_timeout(LIMIT)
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
        let files = run_bounded_mounted_io("admit empty drafts", LIMIT, move || {
            let mut succeeded = false;
            let mut files = Vec::new();
            loop {
                let i = files.len();
                let name = format!("new-{i:03}.exr");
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
                // Keep the first burst fast. Then pace admissions while waiting for
                // Find to finish, leaving headroom under a 1024-descriptor limit.
                let interval = if files.len() < INITIAL_BURST {
                    Duration::ZERO
                } else {
                    ADMISSION_INTERVAL
                };
                if !matches!(
                    stop.recv_timeout(interval),
                    Err(mpsc::RecvTimeoutError::Timeout)
                ) {
                    break;
                }
                if files.len() == MAX_OPEN_DRAFTS {
                    return Err(io::Error::other("Find still running at 512 open drafts"));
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
    let files = run_bounded_mounted_io("drain namespace creates", LIMIT, move || {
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
    let mut witness = None;
    for ((row, after), (name, _, initial)) in rows[1..].iter().zip(&settled[1..]).zip(&files) {
        if cfg!(target_os = "macos") {
            if !local_draft(row) || row["inode"] != after["inode"] {
                return Err(fail("live draft changed identity or state"));
            }
            continue;
        }
        let admitted = modified(initial)?;
        let committed = after["mtime"]["ns"]
            .as_u64()
            .map(native_time)
            .ok_or_else(|| fail("missing committed mtime"))?;
        if row["inode"] == after["inode"] && deferred(row, admitted, committed) {
            check_file(row, initial, 0)?;
            witness = Some((name.clone(), after, admitted, committed));
            break;
        }
    }
    if !cfg!(target_os = "macos") && witness.is_none() {
        return Err(fail("no pending namespace create observed"));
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
    run_bounded_mounted_io("verify live bytes and close", LIMIT, move || {
        if fs::read(dirty)? != DIRTY {
            return Err(io::Error::other("wrong live bytes or EOF"));
        }
        drop((writer, files));
        Ok(())
    })?;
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
        return Ok(());
    };
    // The open handle can still cache the create reply. Require the mounted
    // path to confirm the second timestamp after release, too.
    let path = live.join(&name);
    let until = Instant::now() + MOUNTED_WRITE_READBACK_TIMEOUT;
    loop {
        let stat = bounded_mounted_metadata(
            path.clone(),
            "stat settled draft",
            MOUNTED_WRITE_READBACK_TIMEOUT,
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
        json!({"path":name,"admitted_ns":admitted,"committed_ns":committed}),
    )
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
