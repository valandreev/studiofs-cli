//! Headless service entry point. Keep stdout machine-readable and never render
//! backend errors, discovered configuration, principal or file names.
use super::utils;
use anyhow::{Result, anyhow, ensure};
use std::{
    num::NonZeroU64,
    path::PathBuf,
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use studiofs_data::{
    backup_source::CopyError,
    backup_target::{Metrics, PublishError, Target},
};
use studiofs_meta::backup_source::{BackupSource, principal};
#[cfg(unix)]
use tokio::signal::unix::{SignalKind, signal};

/// Continuously mirror published files to a dedicated existing local directory.
/// Run discover first with a private persistent STUDIOFS_CLIENT_ROOT.
/// Writes plaintext. Confirmed source deletes propagate. Emits JSON lines.
#[derive(Debug, clap::Args)]
pub(super) struct BackupArgs {
    volume: String,
    #[arg(value_name = "PATH-TO-BACKUP")]
    target: PathBuf,
    /// ACL principal (defaults to STUDIOFS_PRINCIPAL or *).
    #[arg(long)]
    principal: Option<String>,
    /// Shared download limit in Mbit/s.
    #[arg(long, default_value = "100")]
    download_mbps: NonZeroU64,
}

fn reason(error: &PublishError) -> (&'static str, &'static str) {
    match error {
        PublishError::Copy(CopyError::Full) => ("full", "free target space"),
        PublishError::Copy(CopyError::ReadOnly) => ("read_only", "restore target write access"),
        PublishError::Copy(CopyError::Sink) | PublishError::Target(_) => (
            "unavailable",
            "check target availability, identity, ownership, state and free space",
        ),
        PublishError::Copy(CopyError::Missing) => ("ok", "published payload missing"),
        PublishError::Copy(CopyError::Corrupt) => ("ok", "published payload failed verification"),
        PublishError::Copy(CopyError::Busy) => ("ok", "published file changed during copy"),
        PublishError::Copy(CopyError::Unavailable) => ("ok", "check object service access"),
        PublishError::Copy(CopyError::Source) => (
            "unknown",
            "check controller, source identity and ACL access",
        ),
    }
}

fn emit(m: &Metrics, status: &str, retries: u64, error: Option<&PublishError>) {
    let (target, message) = error.map(reason).unwrap_or((
        if m.source_cut.is_some() {
            "ok"
        } else {
            "unknown"
        },
        if status == "degraded" {
            "coverage incomplete, check access and source changes"
        } else {
            ""
        },
    ));
    let lag = m
        .source_cut
        .zip(m.delivered_cut)
        .and_then(|(h, d)| h.checked_sub(d));
    println!(
        "{}",
        serde_json::json!({
            "phase":if m.initial{"initial"}else if m.scanned{"reconcile"}else{"incremental"},
            "status":status,"source_cut":m.source_cut,"received_cut":m.received_cut,
            "delivered_cut":m.delivered_cut,"lag_versions":lag,
            "current_files":u8::from(m.current_bytes.is_some()),"current_bytes":m.current_bytes,
            "written_bytes":m.written_bytes,"pending_jobs":m.pending.0,
            "pending_files":m.pending.1,"pending_bytes":m.pending.2,
            "attribute_loss":m.attribute_loss,
            "retries":retries,"target":target,"error":message
        })
    );
}

impl BackupArgs {
    pub(super) fn dispatch(self) -> Result<()> {
        let result = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()?
            .block_on(self.run());
        if result.is_err() {
            println!(
                "{}",
                serde_json::json!({"phase":"startup","status":"degraded","target":"unknown","error":"backup startup refused, see stderr"})
            )
        }
        result
    }
    async fn run(self) -> Result<()> {
        #[cfg(unix)]
        let (mut term, mut interrupt) = (
            signal(SignalKind::terminate())?,
            signal(SignalKind::interrupt())?,
        );
        #[cfg(windows)]
        let (mut term, mut interrupt) = (
            tokio::signal::windows::ctrl_break()?,
            tokio::signal::windows::ctrl_c()?,
        );
        let meta = utils::get_default_meta_dir(&self.volume)?;
        let discovered = meta.join(format!("{}.db", self.volume));
        ensure!(
            discovered.is_file(),
            "run studiofs discover first in a dedicated persistent client root"
        );
        let client = utils::get_client_root()?;
        #[cfg(target_os = "macos")]
        studiofs_data::backup_target::preflight(&client, &self.target).map_err(|_| {
            anyhow!(
                "backup requires separate owner-only local APFS directories with ownership enabled"
            )
        })?;
        #[cfg(windows)]
        let root = client;
        #[cfg(unix)]
        let root = client.canonicalize()?;
        #[cfg(unix)]
        let out = self.target.canonicalize().map_err(|_| {
            anyhow!("backup target unavailable. Restore the existing dedicated directory")
        })?;
        #[cfg(unix)]
        ensure!(
            out.is_dir() && !out.starts_with(&root) && !root.starts_with(&out),
            "backup target must be an existing directory separate from the client root"
        );
        #[cfg(windows)]
        let prepared = studiofs_data::backup_target::prepare(&root, &self.target, &self.volume)
            .map_err(|_| anyhow!("backup requires disjoint private local NTFS directories"))?;
        #[cfg(windows)]
        let (role, state) = (prepared.source, prepared.inventory);
        #[cfg(unix)]
        let (role, state) = {
            let private = |path: PathBuf| -> Result<PathBuf> {
                utils::create_private_dir_all(&path)?;
                ensure!(
                    !path.symlink_metadata()?.is_symlink(),
                    "unsafe backup state directory"
                );
                #[cfg(target_os = "macos")]
                studiofs_data::backup_target::preflight(&path, &self.target)
                    .map_err(|_| anyhow!("unsafe backup state directory"))?;
                Ok(path)
            };
            let backups = private(root.join("backup"))?;
            let session = private(backups.join(&self.volume))?;
            let role = private(session.join("source"))?;
            let state = private(session.join("inventory"))?;
            (role, state)
        };
        let env = std::env::var_os("STUDIOFS_PRINCIPAL")
            .map(|v| {
                v.into_string()
                    .map_err(|_| anyhow!("invalid backup principal"))
            })
            .transpose()?;
        let who = principal(self.principal.as_deref(), env.as_deref());
        let mut source=BackupSource::open(&discovered,&role,who).await.map_err(|_| {
            anyhow!("backup source unavailable. Check discovery, controller access, principal, volume identity and exclusive backup ownership")
        })?;
        let info = source
            .settings()
            .map_err(|_| anyhow!("backup source unavailable"))?;
        utils::validate_local_volume(&self.volume, info)?;
        let mut target=Target::open_for_client(&root,&state,&self.target,&info.uuid,who).map_err(|_| {
            anyhow!("backup target refused. Check the original target identity, exclusive ownership, write access and free space. First use requires an empty directory")
        })?;
        target.set_download_mbps(self.download_mbps);
        let metrics = target.metrics();
        let cancel = Arc::new(AtomicBool::new(false));
        let flag = cancel.clone();
        let mut shutdown = tokio::spawn(async move {
            tokio::select! {_=term.recv()=>{},_=interrupt.recv()=>{}}
            flag.store(true, Ordering::Release);
        });
        let retries = std::cell::Cell::new(0u64);
        emit(&metrics.borrow(), "working", 0, None);
        let mut timer = tokio::time::interval(Duration::from_secs(5));
        timer.tick().await;
        {
            let service = target.follow(&mut source, &cancel, |result| {
                let m = *metrics.borrow();
                let error = match &result {
                    Err(e) => Some(e),
                    Ok(p) => p.failure.as_ref(),
                };
                let status = match &result {
                    Ok(p)
                        if p.complete
                            && p.deferred == 0
                            && m.pending.0 == 0
                            && m.source_cut == m.delivered_cut =>
                    {
                        "current"
                    }
                    Ok(p) if p.complete && p.deferred == 0 => "working",
                    _ => "degraded",
                };
                retries.set(
                    retries
                        .get()
                        .saturating_add(result.as_ref().map_or(1, |p| p.deferred as u64)),
                );
                emit(&m, status, retries.get(), error);
            });
            tokio::pin!(service);
            loop {
                tokio::select! {
                    result=&mut shutdown=>{result?;break},
                    _=&mut service=>{shutdown.await?;break},
                    _=timer.tick()=>{let m=*metrics.borrow();if m.active{emit(&m,"working",retries.get(),None)}}
                }
            }
        }
        // Dropping an in-flight poll drops its private staging writer. The
        // pending job survives, but the final record must show no active copy.
        let stopped = Metrics {
            current_bytes: None,
            written_bytes: 0,
            active: false,
            ..*metrics.borrow()
        };
        emit(&stopped, "stopped", retries.get(), None);
        Ok(())
    }
}
