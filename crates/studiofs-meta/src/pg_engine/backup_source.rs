//! Isolated, read-only consumer of the shared publication log.
use super::PgMetaEngine;
use crate::engine::{MetaAcl, MetaError, MetaFormat, MetaInodes, MetaResult};
use crate::redb_engine::RedbMetaEngine;
use crate::schema::{AccessLevel, FormatInfo};
use crate::shared_metadata::checkpoints::selection::read_serving_checkpoint_via_port;
use crate::shared_metadata::replication::{
    local_state::write_replay_position_in_txn,
    remote_apply::{RemoteApplyCoordinator, RemoteReplayApplyContext, RemoteReplayExecution},
};
use crate::shared_metadata::{RemoteCallContext, ReplayPageRequest, SharedMetadataError};
use crate::types::{FileType, ROOT_INO};
use std::{fs::File, io::Write, path::Path, time::Duration};

/// Resolve the explicit override and environment value with mount precedence.
pub fn principal<'a>(flag: Option<&'a str>, env: Option<&'a str>) -> &'a str {
    flag.or(env)
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .unwrap_or("*")
}

fn refused() -> MetaError {
    MetaError::Storage("backup source identity or access refused".into())
}

fn bind(root: &Path, info: &FormatInfo, who: &str) -> MetaResult<File> {
    let path = root.join("backup-role");
    let key = postcard::to_stdvec(&(
        "backup-v1",
        &info.uuid,
        &info.bucket,
        &info.data_prefix,
        who,
    ))
    .map_err(|_| refused())?;
    let mut file = File::options()
        .read(true)
        .write(true)
        .create(true)
        .truncate(false)
        .open(path)
        .map_err(|_| refused())?;
    file.try_lock().map_err(|_| refused())?;
    if file.metadata().map_err(|_| refused())?.len() == 0 {
        file.write_all(&key)
            .and_then(|()| file.sync_all())
            .map_err(|_| refused())?;
    } else {
        use std::io::Read;
        let mut actual = Vec::new();
        (&file)
            .take(key.len() as u64 + 1)
            .read_to_end(&mut actual)
            .map_err(|_| refused())?;
        if actual != key {
            return Err(refused());
        }
    }
    Ok(file)
}

struct Replica {
    local: RedbMetaEngine,
    _dir: tempfile::TempDir,
    version: i64,
}

/// Owns the only local replica handle. No mount runtime or writable ports escape.
pub struct BackupSource {
    replica: Option<Replica>,
    root: std::path::PathBuf,
    info: FormatInfo,
    who: String,
    valid: bool,
    _owner: File,
}
impl BackupSource {
    /// Read only the discovered binding. Never replay into a writer database.
    pub async fn open(discovered: &Path, root: &Path, who: &str) -> MetaResult<Self> {
        let info = RedbMetaEngine::open_read_only(discovered)?.get_format_info()?;
        Self::from_binding(info, root, who).await
    }

    /// Start from an already resolved local discovery binding and private state directory.
    pub async fn from_binding(info: FormatInfo, root: &Path, who: &str) -> MetaResult<Self> {
        let who = principal(Some(who), None).to_owned();
        let owner = bind(root, &info, &who)?;
        let mut session = Self {
            replica: None,
            root: root.into(),
            info,
            who,
            valid: false,
            _owner: owner,
        };
        session.reconcile().await?;
        Ok(session)
    }

    /// Current authorized object settings. Refresh on transport/authentication failure.
    pub fn settings(&self) -> MetaResult<&FormatInfo> {
        self.valid.then_some(&self.info).ok_or_else(refused)
    }

    /// Reauthenticate, refresh silent configuration changes and replay a frozen head.
    pub async fn reconcile(&mut self) -> MetaResult<i64> {
        self.valid = false;
        let timeout = Duration::from_secs(30);
        let (backend, id) = PgMetaEngine::shared_backend(&self.info, 1, timeout, timeout)?;
        let ctx = RemoteCallContext::with_timeout(timeout, Default::default());
        backend.revalidate_remote_layout(&ctx, false).await?;
        let ports = backend.ports();
        let identity = ports
            .resolve_volume(id, &ctx)
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        let mut fresh = identity.format_info;
        crate::ensure_supported_format_version(&fresh)?;
        if identity.volume_uuid != self.info.uuid
            || fresh.uuid != self.info.uuid
            || fresh.name != self.info.name
            || fresh.bucket != self.info.bucket
            || fresh.data_prefix != self.info.data_prefix
            || fresh.block_size != self.info.block_size
            || fresh.encryption != self.info.encryption
            || fresh.endpoint.trim().is_empty()
        {
            return Err(refused());
        }
        fresh.metadata = self.info.metadata.clone();
        let head = ports
            .read_head_state(id, &ctx)
            .await
            .map_err(SharedMetadataError::into_meta_error)?;
        crate::check_volume_format(head.metadata_format_version)?;
        head.policy
            .ok_or_else(refused)?
            .check_mount_reads(backend.backend_kind())?;
        let mut replacement = None;
        if self
            .replica
            .as_ref()
            .is_none_or(|r| r.version < head.event_log_prune_floor)
        {
            let (desc, checkpoint) =
                read_serving_checkpoint_via_port(ports.as_ref(), id, &ctx).await?;
            if desc.volume_uuid != fresh.uuid || desc.volume_id != id {
                return Err(refused());
            }
            let dir = tempfile::tempdir_in(&self.root).map_err(|_| refused())?;
            let local = RedbMetaEngine::open(dir.path().join("published.redb"))?;
            local.import_serving_checkpoint(&checkpoint)?;
            local.set_format_info(&fresh)?;
            replacement = Some(Replica {
                local,
                _dir: dir,
                version: desc.checkpoint_version,
            });
        }
        let replica = replacement
            .as_mut()
            .or(self.replica.as_mut())
            .ok_or_else(refused)?;
        if replica.version > head.head_version {
            return Err(refused());
        }
        while replica.version < head.head_version {
            let request = ReplayPageRequest {
                volume_id: id,
                after_version: replica.version,
                target_version: head.head_version,
                max_batches: 64,
                max_response_bytes: 8 * 1024 * 1024,
            };
            let page = ports
                .read_event_page(&request, &ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error)?;
            if page.rows.is_empty() {
                return Err(refused());
            }
            let mut batches = RemoteApplyCoordinator::decode_replayed_rows(&page.rows, "")?;
            RemoteApplyCoordinator::validate_decoded_batch_continuity(
                replica.version,
                &batches,
                head.head_version,
            )?;
            for batch in &mut batches {
                batch.is_self_batch = false;
            }
            let txn = replica.local.begin_write_txn()?;
            let execution = RemoteReplayExecution::new(ctx.deadline, &|| false);
            let outcome = RemoteApplyCoordinator::new(&replica.local)
                .apply_decoded_batches_in_txn(
                    &txn,
                    batches,
                    None,
                    RemoteReplayApplyContext {
                        last_seq: replica.version,
                        current_namespace_version: replica.version,
                        flushed_event_seq: 0,
                        next_event_seq: 0,
                        initial_overlay: Default::default(),
                    },
                    Some(&execution),
                )?;
            write_replay_position_in_txn(&txn, &outcome)?;
            txn.commit().map_err(|_| refused())?;
            replica.version = outcome.max_version;
        }
        if replica.local.get_attr(ROOT_INO)?.kind != FileType::Directory {
            return Err(refused());
        }
        if replica
            .local
            .get_acl_rules_batch(&[ROOT_INO], &self.who)?
            .get(&ROOT_INO)
            == Some(&AccessLevel::NoAccess)
        {
            return Err(MetaError::Storage("backup root ACL denied".into()));
        }
        if replacement.is_some() {
            self.replica = replacement;
        }
        self.info = fresh;
        self.valid = true;
        Ok(head.head_version)
    }
}
#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn backup_source_principal() {
        assert_eq!(principal(None, None), "*");
        assert_eq!(principal(None, Some(" env ")), "env");
        assert_eq!(principal(Some(" alice "), Some("env")), "alice");
        assert_eq!(principal(Some(" "), Some("env")), "*");
    }
}
