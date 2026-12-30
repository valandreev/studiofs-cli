//! Observe ordinary data on the disposable volume while the second prefix
//! remains attached. No provider settings pass through the evidence log.
use super::*;
use std::process::Stdio;
use studiofs_data::{
    DataStore, DataStoreConfig,
    store::tier::{Capabilities, ExclusiveTag, RustFs},
};
use studiofs_meta::tier::{TierChange, TierTarget};
use studiofs_vfs::vfs::tier::dispatch::Worker;

impl Run<'_> {
    pub(super) fn backup(&self) -> ResultOf {
        let admin = self.clients.client_at(2)?;
        let dest = self.ctx.scenario_dir.join("mirror");
        #[cfg(unix)]
        {
            use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
            // The controller provisioned this dedicated client in our sandbox.
            fs::set_permissions(&admin.client_root, fs::Permissions::from_mode(0o700))?;
            fs::DirBuilder::new().mode(0o700).create(&dest)?;
        }
        #[cfg(windows)]
        studiofs_data::backup_target::private_child(&self.ctx.scenario_dir, "mirror")?;
        let progress = self.ctx.scenario_dir.join("backup.ndjson");
        let mut cmd =
            snapshot_v2::cli_command(self.config, admin, ["backup", &self.config.volume_name]);
        cmd.arg(&dest)
            .stdout(File::create(&progress)?)
            .stderr(Stdio::null());
        let (mut child, job) = snapshot_v2::spawn_isolated_command(cmd)?;
        let result = (|| {
            loop {
                if let Some(exit) = child.try_wait()? {
                    return Err(fail(format!("backup exited before convergence ({exit})")));
                }
                // The ongoing mirror emits a current receipt only after the
                // authorized source cut and delivered cut agree.
                for line in fs::read_to_string(&progress)?.lines() {
                    let Ok(row) = serde_json::from_str::<Value>(line) else {
                        continue;
                    };
                    if row["status"] == "current"
                        && row["source_cut"].is_number()
                        && row["delivered_cut"] == row["source_cut"]
                        && row["pending_jobs"] == 0
                    {
                        let copy = digest(&fs::read(dest.join(COPY))?);
                        let proxy = digest(&fs::read(dest.join(PROXY))?);
                        if copy != digest(&source(1))
                            || proxy != digest(&source(1)[..4096])
                            || dest.join(SLOT).try_exists()?
                        {
                            return Err(fail(
                                "backup included external data or lost ordinary files",
                            ));
                        }
                        return self.record(
                            json!({"command":"backup","delivered_cut":row["delivered_cut"],
                            "copy":copy,"proxy":proxy,"external_absent":true}),
                        );
                    }
                }
                std::thread::park_timeout(self.remaining()?.min(self.config.poll_interval));
            }
        })();
        // Backup is a continuous service, not a one-shot command.
        if child.try_wait()?.is_none()
            && (!job.terminate().unwrap_or(false)
                || !crate::process_job::wait_for_child_exit(&mut child, Duration::from_secs(5))?)
        {
            snapshot_v2::kill_snapshot_process(&mut child, &job)?;
        }
        result
    }

    pub(super) fn hot_usage(&self, encoded: u64) -> ResultOf {
        // The fixture has no remote lifecycle rule. Run the accounting pass
        // directly on the unmounted volume, with no cold selection and a
        // target larger than the entire payload. No automatic placement.
        let meta = studiofs_meta::open_meta_engine(&self.clients.client_at(0)?.local_metadata_db)
            .map_err(|_| fail("open volume for tier accounting"))?;
        let info = meta.get_format_info().map_err(|_| fail("tier binding"))?;
        if info.name != self.config.volume_name
            || info.bucket != self.config.s3.bucket
            || info.endpoint != self.config.s3.endpoint
        {
            return Err(fail("unexpected tier fixture binding"));
        }
        let port = meta
            .tier_policy_store()
            .ok_or_else(|| fail("tier store unavailable"))?;
        let change = |op| {
            let sample = port
                .sample(TierTarget::Volume)
                .map_err(|_| fail("tier sample"))?;
            port.compare_and_set(&sample, op)
                .map_err(|_| fail("tier update"))
        };
        let mapping = "BYOSCHECK";
        change(TierChange::Configure(Some(mapping.into())))?;
        change(TierChange::HotQuota(std::num::NonZeroU64::new(64 << 20)))?;
        if !port
            .acquire_coordinator()
            .map_err(|_| fail("tier election"))?
        {
            return Err(fail("tier coordinator busy"));
        }
        let result = (|| {
            let token = change(TierChange::Claim)?
                .claimed
                .ok_or_else(|| fail("tier lease"))?;
            let rt = tokio::runtime::Builder::new_multi_thread()
                .worker_threads(2)
                .enable_all()
                .build()?;
            let store = rt
                .block_on(async { DataStore::new(&DataStoreConfig::from(&info)) })
                .map_err(|_| fail("tier data store"))?;
            let worker = Worker {
                port,
                token,
                store: &store,
                capabilities: Capabilities {
                    tag: Some(ExclusiveTag {
                        key: "byoscheck".into(),
                        value: "cold".into(),
                    }),
                    rustfs: Some(RustFs {
                        version: "1.1.0".into(),
                        tier: mapping.into(),
                        restore: true,
                    }),
                    ..Default::default()
                },
            };
            let stop = tokio_util::sync::CancellationToken::new();
            let report = rt.block_on(async {
                tokio::time::timeout(self.remaining()?, worker.run_batch(&stop))
                    .await
                    .map_err(|_| fail("tier batch timeout"))?
                    .map_err(|_| fail("tier batch failed"))
            })?;
            self.record(
                json!({"tier_batch_cut":report.cut,"keys":report.keys,"hot_bytes":report.hot,
               "unknown":report.unknown,"pending":report.pending,"remote":report.remote}),
            )?;
            if report.keys != 2
                || report.hot != encoded
                || report.unknown != 0
                || report.remote != 0
                || report.pending != 0
            {
                return Err(fail("hot usage differs from observed ordinary payloads"));
            }
            Ok(())
        })();
        port.release_coordinator()
            .map_err(|_| fail("release tier coordinator"))?;
        meta.prepare_for_close()
            .map_err(|_| fail("close tier client"))?;
        result
    }
}
