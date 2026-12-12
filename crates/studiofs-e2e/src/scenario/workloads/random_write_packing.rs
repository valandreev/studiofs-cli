//! Mounted random-write packing and upload-progress acceptance.

use super::*;
use std::collections::BTreeSet;
use std::ffi::OsString;
use studiofs_vfs::{RUNTIME_STATS_FILE_REPORTED_SIZE, RuntimeStatsSnapshot};

const SUMMARY: &str = "random-write-packing.json";
const FILE_BYTES: usize = 256 * 1024 * 1024;
const WRITE_BYTES: usize = 4096;
const PACK_BYTES: usize = 4 * 1024 * 1024;
const IO_TIMEOUT: Duration = Duration::from_secs(120);
const SAMPLE_INTERVAL: Duration = Duration::from_millis(100);
// Only a stuck fsync fails: loaded hosts spend seconds sealing the writer tail and committing.
const FSYNC_MAX_MS: f64 = 60_000.0;
// WinFSP may bound reads by the reported size, so live snapshots must stay well below it.
const RUNTIME_STATS_MAX_BYTES: usize = RUNTIME_STATS_FILE_REPORTED_SIZE as usize / 2;

pub(in crate::scenario) struct RandomWritePacking;

impl Scenario for RandomWritePacking {
    fn definition(&self) -> ScenarioDefinition {
        ScenarioDefinition {
            name: "mounted-random-write-packing",
            description: "random 4 KiB writes pack payloads and upload before fsync",
            requires_studiofs_bin: true,
        }
    }

    fn setup(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        fs::create_dir_all(&context.scenario_dir)?;
        Ok(())
    }

    fn run(&self, context: &ScenarioContext) -> Result<(), ScenarioError> {
        let config = context
            .client_controller_config
            .clone()
            .ok_or(ScenarioError::MissingComposeInfrastructure)?;
        let mut controller = MultiClientController::new(config, SystemClientProcessExecutor);
        let result = measure(context, &mut controller);
        let cleanup = if matches!(
            result,
            Err(ScenarioError::MountedIoTimeout { .. } | ScenarioError::MountedIoWorkerLimit { .. })
        ) {
            controller.emergency_kill_all_no_wait("random-write packing timeout")
        } else {
            controller.unmount_all()
        };
        match (result, cleanup) {
            (Ok(()), Ok(())) => Ok(()),
            (Err(primary), Ok(())) => Err(primary),
            (Ok(()), Err(cleanup)) => Err(cleanup.into()),
            (Err(primary), Err(cleanup)) => Err(ScenarioError::CleanupAfterFailure {
                context: "random-write packing".into(),
                primary: Box::new(primary),
                cleanup: Box::new(cleanup.into()),
            }),
        }
    }

    fn validate(&self, context: &ScenarioContext) -> Result<Vec<String>, ScenarioError> {
        let summary: serde_json::Value =
            serde_json::from_slice(&fs::read(context.scenario_dir.join(SUMMARY))?)?;
        let writes = summary["writes"].as_u64().unwrap_or(0);
        let objects = summary["payload_objects"].as_u64().unwrap_or(u64::MAX);
        let fsync_ms = summary["fsync_ms"].as_f64().unwrap_or(f64::INFINITY);
        let stats_bytes = summary["after_fsync"].as_str().map_or(usize::MAX, str::len);
        let requested_bytes = writes.saturating_mul(WRITE_BYTES as u64);
        let accepted_bytes = accepted_write_bytes(summary["after_fsync"].as_str().unwrap_or(""))?;
        let bound = payload_object_bound(accepted_bytes);
        if writes == 0
            || accepted_bytes < requested_bytes
            || objects == 0
            || objects > bound
            || summary["upload_during_writes"].as_bool() != Some(true)
            || fsync_ms > FSYNC_MAX_MS
            || summary["readback_matches"].as_bool() != Some(true)
            || stats_bytes > RUNTIME_STATS_MAX_BYTES
        {
            return Err(io::Error::other(format!(
                "random-write packing acceptance failed (object bound {bound} for \
                 {accepted_bytes} accepted bytes, {requested_bytes} requested, \
                 fsync bound {FSYNC_MAX_MS} ms, \
                 runtime stats {stats_bytes}/{RUNTIME_STATS_MAX_BYTES} bytes): {summary}"
            ))
            .into());
        }
        Ok(Vec::new())
    }

    fn cleanup(&self, _context: &ScenarioContext) -> Result<(), ScenarioError> {
        Ok(())
    }
    fn supported_meta_backends(&self) -> &'static [MetaBackend] {
        ALL_META_BACKENDS
    }
}

fn measure(
    context: &ScenarioContext,
    controller: &mut MultiClientController<SystemClientProcessExecutor>,
) -> Result<(), ScenarioError> {
    let preexisting_caches = cache_entries(&crate::client::client_cache_dir(
        &context.sandbox,
        "client-a",
    ))?;
    controller.bootstrap_volume(VolumeBootstrapOptions {
        client_names: vec!["client-a".into()],
        clean_existing_local_metadata: true,
    })?;
    controller.mount_all()?;
    let client = controller.clients()[0].clone();
    let mount = client.mount_point.clone();
    let mut summary = run_bounded_mounted_io(
        "random-write packing workload",
        IO_TIMEOUT,
        move || {
            let mut file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(mount.join("random.bin"))?;
            file.set_len(FILE_BYTES as u64)?;
            let mut expected = vec![0; FILE_BYTES];
            // Per 4 KiB block: (last write sequence, byte written before it) for mismatch triage.
            let mut history = vec![(0_u64, 0_u8); FILE_BYTES / WRITE_BYTES];
            let mut state = 900_u64;
            let mut writes = 0_u64;
            let mut upload_during_writes = false;
            let mut first_upload_ms = None;
            let mut samples = Vec::new();
            let baseline = fs::read_to_string(mount.join(".studiofs-runtime-stats"))?;
            let completed_before_writes = UploadSample::parse(&baseline)?.completed;
            let started = Instant::now();
            let mut last_sample = started;
            while started.elapsed() < Duration::from_secs(15) {
                state = state.wrapping_mul(6364136223846793005).wrapping_add(1);
                let offset = ((state >> 32) as usize % (FILE_BYTES / WRITE_BYTES)) * WRITE_BYTES;
                let payload = [state as u8; WRITE_BYTES];
                file.seek(SeekFrom::Start(offset as u64))?;
                file.write_all(&payload)?;
                writes += 1;
                history[offset / WRITE_BYTES] = (writes, expected[offset]);
                expected[offset..offset + WRITE_BYTES].copy_from_slice(&payload);
                if last_sample.elapsed() >= SAMPLE_INTERVAL {
                    last_sample = Instant::now();
                    let text = fs::read_to_string(mount.join(".studiofs-runtime-stats"))?;
                    let sample = UploadSample::parse(&text)?;
                    let elapsed_ms = started.elapsed().as_millis() as u64;
                    if sample.shows_upload_progress(completed_before_writes) {
                        upload_during_writes = true;
                        first_upload_ms.get_or_insert(elapsed_ms);
                    }
                    samples.push(json!({
                        "elapsed_ms": elapsed_ms, "pending": sample.pending,
                        "active": sample.active, "completed": sample.completed,
                    }));
                }
            }
            let before_fsync = fs::read_to_string(mount.join(".studiofs-runtime-stats"))?;
            // Uploads completed after the last sample but before fsync still count.
            if UploadSample::parse(&before_fsync)?.shows_upload_progress(completed_before_writes) {
                upload_during_writes = true;
                first_upload_ms.get_or_insert(started.elapsed().as_millis() as u64);
            }
            let fsync_started = Instant::now();
            file.sync_all()?;
            let fsync_ms = fsync_started.elapsed().as_secs_f64() * 1000.0;
            let after_fsync = fs::read_to_string(mount.join(".studiofs-runtime-stats"))?;
            let fsync_commit_ms =
                metadata_commit_ms(&after_fsync)? - metadata_commit_ms(&before_fsync)?;
            file.seek(SeekFrom::Start(0))?;
            let mut actual = Vec::new();
            file.read_to_end(&mut actual)?;
            let mismatch = readback_mismatch(&expected, &actual, &history, writes);
            let after_readback = fs::read_to_string(mount.join(".studiofs-runtime-stats"))?;
            Ok(
                json!({"readback_mismatch": mismatch,"writes": writes, "file_bytes": FILE_BYTES, "write_bytes": WRITE_BYTES,
            "fsync_ms": fsync_ms, "fsync_commit_ms": fsync_commit_ms,
            "upload_during_writes": upload_during_writes, "first_upload_ms": first_upload_ms,
            "readback_matches": actual == expected, "upload_samples": samples, "before_fsync": before_fsync, "after_fsync": after_fsync, "after_readback": after_readback}),
            )
        },
    )?;
    summary["payload_objects"] = json!(count_new_volume_payload_objects(
        &client.cache_dir,
        &preexisting_caches
    )?);
    fs::write(
        context.scenario_dir.join(SUMMARY),
        serde_json::to_vec_pretty(&summary)?,
    )?;
    Ok(())
}

/// Locates readback corruption without changing acceptance: which blocks differ and how.
fn readback_mismatch(
    expected: &[u8],
    actual: &[u8],
    history: &[(u64, u8)],
    writes: u64,
) -> serde_json::Value {
    let mut blocks = 0_u64;
    let mut samples = Vec::new();
    for (index, want) in expected.chunks(WRITE_BYTES).enumerate() {
        let start = index * WRITE_BYTES;
        let got = actual.get(start..).unwrap_or_default();
        let got = &got[..got.len().min(WRITE_BYTES)];
        if got == want {
            continue;
        }
        blocks += 1;
        if samples.len() < 16 {
            let differing = want.iter().zip(got).filter(|(a, b)| a != b).count()
                + WRITE_BYTES.saturating_sub(got.len());
            let first = want.iter().zip(got).position(|(a, b)| a != b);
            let (last_write, previous) = history[index];
            samples.push(json!({
                "offset": start, "expected": want[0], "actual_first": got.first(),
                "actual_uniform": got.windows(2).all(|pair| pair[0] == pair[1]),
                "actual_len": got.len(), "differing_bytes": differing,
                "first_differing_byte": first, "last_write_seq": last_write,
                "writes_after_last": writes - last_write, "previous_byte": previous,
            }));
        }
    }
    json!({"actual_len": actual.len(), "mismatching_blocks": blocks, "samples": samples})
}

/// One upload-queue observation taken while the random writes are still running.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct UploadSample {
    pending: u64,
    active: u64,
    completed: u64,
}

impl UploadSample {
    fn parse(stats_text: &str) -> io::Result<Self> {
        let stats = RuntimeStatsSnapshot::parse_text(stats_text).map_err(io::Error::other)?;
        // A renamed metric must fail instead of silently disabling one progress signal.
        let missing =
            |name: &str| io::Error::other(format!("runtime stats lack upload_queue.{name}"));
        let section = &stats.upload_queue;
        let gauge = |name: &str| {
            section
                .gauges
                .get(name)
                .map(|metric| metric.value)
                .ok_or_else(|| missing(name))
        };
        Ok(Self {
            pending: gauge("pending_depth")?,
            active: gauge("active_uploads")?,
            completed: section
                .counters
                .get("completed")
                .map(|metric| metric.value)
                .ok_or_else(|| missing("completed"))?,
        })
    }

    /// Uploads progress during writes when one is caught in flight behind a backlog, or when
    /// the monotonic completed counter rose: a fast store can finish every upload between
    /// 100 ms samples, so the in-flight gauges alone can miss all of them.
    fn shows_upload_progress(self, completed_before_writes: u64) -> bool {
        (self.pending > 0 && self.active > 0) || self.completed > completed_before_writes
    }
}

/// Cumulative local metadata commit time; the delta across fsync covers its final overlay commit.
fn metadata_commit_ms(stats_text: &str) -> io::Result<f64> {
    let stats = RuntimeStatsSnapshot::parse_text(stats_text).map_err(io::Error::other)?;
    let histogram = stats
        .metadata
        .latencies
        .get("commit")
        .ok_or_else(|| io::Error::other("runtime stats lack the metadata.commit histogram"))?;
    Ok(histogram.sum as f64 / 1_000_000.0)
}

/// Bytes the VFS accepted from write callbacks; macFUSE rounds UBC writes up to whole pages.
fn accepted_write_bytes(stats_text: &str) -> io::Result<u64> {
    let stats = RuntimeStatsSnapshot::parse_text(stats_text).map_err(io::Error::other)?;
    stats
        .vfs_write
        .counters
        .get("accepted_bytes")
        .map(|metric| metric.value)
        .ok_or_else(|| io::Error::other("runtime stats lack the vfs_write.accepted_bytes counter"))
}

/// Each drain can add a partial pack; 32 exceeds the number of aged drains in 15 seconds.
fn payload_object_bound(accepted_bytes: u64) -> u64 {
    accepted_bytes.div_ceil(PACK_BYTES as u64) + 32
}

fn cache_entries(cache_dir: &Path) -> io::Result<BTreeSet<OsString>> {
    fs::read_dir(cache_dir)?
        .map(|entry| entry.map(|entry| entry.file_name()))
        .collect()
}

/// A full run shares the client cache dir across scenarios; earlier volumes stay retained there.
fn count_new_volume_payload_objects(
    cache_dir: &Path,
    preexisting: &BTreeSet<OsString>,
) -> io::Result<u64> {
    let mut count = 0;
    for entry in fs::read_dir(cache_dir)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() && !preexisting.contains(&entry.file_name()) {
            count += count_payload_objects(&entry.path())?;
        }
    }
    Ok(count)
}

fn count_payload_objects(root: &Path) -> io::Result<u64> {
    let mut count = 0;
    for entry in fs::read_dir(root)? {
        let entry = entry?;
        if entry.file_type()?.is_dir() {
            count += count_payload_objects(&entry.path())?;
        } else if entry.path().extension().is_some_and(|ext| ext == "object") {
            count += 1;
        }
    }
    Ok(count)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn counts_only_payload_objects_in_nested_directories() {
        let tmp = studiofs_test_support::workspace_target_tempdir("packing-count-");
        fs::create_dir(tmp.path().join("ab")).unwrap();
        fs::write(tmp.path().join("ab/1.object"), b"payload").unwrap();
        fs::write(tmp.path().join("ab/2.stage"), b"stage").unwrap();
        assert_eq!(count_payload_objects(tmp.path()).unwrap(), 1);
    }

    #[test]
    fn counts_only_volume_caches_created_after_the_snapshot() {
        let tmp = studiofs_test_support::workspace_target_tempdir("packing-count-");
        fs::create_dir_all(tmp.path().join("earlier-volume/ab")).unwrap();
        fs::write(tmp.path().join("earlier-volume/ab/1.object"), b"old").unwrap();
        let preexisting = cache_entries(tmp.path()).unwrap();
        fs::create_dir_all(tmp.path().join("scenario-volume/cd")).unwrap();
        fs::write(tmp.path().join("scenario-volume/cd/2.object"), b"new").unwrap();
        fs::write(tmp.path().join("scenario-volume/cd/3.object"), b"new").unwrap();
        assert_eq!(
            count_new_volume_payload_objects(tmp.path(), &preexisting).unwrap(),
            2
        );
    }

    #[test]
    fn object_bound_follows_bytes_accepted_after_kernel_page_rounding() {
        // A retained macOS run: 50,682 random 4 KiB writes reached the VFS as 16 KiB pages and
        // packed into 170 objects, which is about 4 MiB per object.
        let text = "# studiofs_runtime_stats schema_version=1\n\
                    counter vfs_write.accepted_bytes bytes 830373888\n";
        assert_eq!(
            payload_object_bound(accepted_write_bytes(text).unwrap()),
            230
        );
        assert_eq!(payload_object_bound(50_682 * WRITE_BYTES as u64), 82);
        assert!(
            accepted_write_bytes("# studiofs_runtime_stats schema_version=1\n").is_err(),
            "a renamed counter must not turn into a zero object bound"
        );
    }

    #[test]
    fn upload_progress_counts_uploads_completed_between_samples() {
        // A retained macOS run: 159 uploads completed during the writes, yet no 100 ms sample
        // caught an active upload because each one finished between samples.
        let text = "# studiofs_runtime_stats schema_version=1\n\
                    counter upload_queue.completed count 159\n\
                    gauge upload_queue.active_uploads count 0\n\
                    gauge upload_queue.pending_depth count 0\n";
        let sample = UploadSample::parse(text).unwrap();
        assert_eq!(
            sample,
            UploadSample {
                pending: 0,
                active: 0,
                completed: 159
            }
        );
        assert!(sample.shows_upload_progress(0));
        assert!(
            !sample.shows_upload_progress(159),
            "no upload since the baseline"
        );
        let in_flight = UploadSample {
            pending: 3,
            active: 1,
            completed: 0,
        };
        assert!(in_flight.shows_upload_progress(0));
        for missing in ["completed", "active_uploads", "pending_depth"] {
            let partial: String = text
                .lines()
                .filter(|line| !line.contains(missing))
                .map(|line| format!("{line}\n"))
                .collect();
            assert!(
                UploadSample::parse(&partial).is_err(),
                "a renamed {missing} metric must not silently disable a progress signal"
            );
        }
    }

    #[test]
    fn reads_cumulative_metadata_commit_time_in_milliseconds() {
        let text = "# studiofs_runtime_stats schema_version=1\n\
                    histogram_count metadata.commit ns 3\n\
                    histogram_sum metadata.commit ns 2490462652\n";
        assert_eq!(metadata_commit_ms(text).unwrap(), 2_490.462_652);
        assert!(
            metadata_commit_ms("# studiofs_runtime_stats schema_version=1\n").is_err(),
            "a renamed commit metric must fail, not record a zero commit diagnostic"
        );
    }
}
