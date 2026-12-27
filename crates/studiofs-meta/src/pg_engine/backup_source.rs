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

pub(super) fn bind(root: &Path, info: &FormatInfo, who: &str) -> MetaResult<File> {
    bind_with(
        root,
        info,
        who,
        || {},
        |from, to| std::fs::hard_link(from, to),
    )
}

// Only resume a singly linked reservation. Once published, both names must
// refer to the locked file. Never infer ownership from a filename prefix.
fn role_links(file: &File) -> MetaResult<(u64, u64, u64)> {
    #[cfg(unix)]
    {
        use std::os::unix::fs::MetadataExt;
        let m = file.metadata().map_err(|_| refused())?;
        Ok((m.dev(), m.ino(), m.nlink()))
    }
    #[cfg(windows)]
    {
        let m = winapi_util::file::information(file).map_err(|_| refused())?;
        Ok((
            m.volume_serial_number(),
            m.file_index(),
            m.number_of_links(),
        ))
    }
    #[cfg(not(any(unix, windows)))]
    {
        let _ = file;
        Err(refused())
    }
}

pub(super) fn bind_with(
    root: &Path,
    info: &FormatInfo,
    who: &str,
    before_lock: impl FnOnce(),
    publish: impl FnOnce(&Path, &Path) -> std::io::Result<()>,
) -> MetaResult<File> {
    use std::io::Read;
    let path = root.join("backup-role");
    let staging = root.join("backup-role.init");
    let existing = path.try_exists().map_err(|_| refused())?;
    let mut reserved = false;
    for entry in root.read_dir().map_err(|_| refused())? {
        let entry = entry.map_err(|_| refused())?;
        let kind = entry.file_type().map_err(|_| refused())?;
        if entry.file_name() == "backup-role.init" && kind.is_file() {
            reserved = true;
            continue;
        }
        // Never open or remove an old replica.
        if existing
            && ((entry.file_name() == "backup-role" && kind.is_file())
                || (kind.is_dir()
                    && entry
                        .file_name()
                        .as_encoded_bytes()
                        .starts_with(b"backup-replica-")))
        {
            continue;
        }
        return Err(refused());
    }
    let key = postcard::to_stdvec(&(
        "backup-v1",
        &info.uuid,
        &info.bucket,
        &info.data_prefix,
        who,
    ))
    .map_err(|_| refused())?;

    // A fixed reservation serializes creators even across process exit.
    // Never truncate, replace or delete either name.
    let mut options = File::options();
    options
        .read(true)
        .write(true)
        .create_new(!existing && !reserved);
    #[cfg(unix)]
    {
        use std::os::unix::fs::OpenOptionsExt;
        options.mode(0o600);
    }
    let mut file = options
        .open(if existing { &path } else { &staging })
        .map_err(|_| refused())?;
    before_lock();
    file.try_lock().map_err(|_| refused())?;
    let links = role_links(&file)?;
    if existing && reserved {
        let init = File::open(&staging).map_err(|_| refused())?;
        if links.2 != 2 || role_links(&init)? != links {
            return Err(refused());
        }
    } else if links.2 != 1 {
        return Err(refused());
    }
    let mut actual = Vec::new();
    (&file)
        .take(key.len() as u64 + 1)
        .read_to_end(&mut actual)
        .map_err(|_| refused())?;
    if existing {
        return if actual == key {
            Ok(file)
        } else {
            Err(refused())
        };
    }
    // Interrupted writes can leave only a prefix. A complete serialized
    // identity cannot be a proper prefix of another length-delimited key.
    let remaining = key.strip_prefix(actual.as_slice()).ok_or_else(refused)?;
    file.write_all(remaining)
        .and_then(|()| file.sync_all())
        .map_err(|_| refused())?;
    publish(&staging, &path).map_err(|_| refused())?;
    Ok(file)
}

struct Replica {
    local: RedbMetaEngine,
    version: i64,
}

/// Owns the only local replica handle. No mount runtime or writable ports escape.
pub struct BackupSource {
    replica: Option<Replica>,
    root: std::path::PathBuf,
    info: FormatInfo,
    who: String,
    valid: bool,
    changed: Option<(i64, std::collections::BTreeSet<u64>)>,
    _owner: File,
}
impl BackupSource {
    /// Read only the discovered binding. Never replay into a writer database.
    pub async fn open(discovered: &Path, root: &Path, who: &str) -> MetaResult<Self> {
        let db = RedbMetaEngine::open_read_only(discovered)?;
        if db.get_counter(super::LOCAL_PG_FRESH_CLIENT_PENDING_COUNTER)? != 1 {
            return Err(refused());
        }
        let info = db.get_format_info()?;
        drop(db);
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
            changed: None,
            _owner: owner,
        };
        session.reconcile().await?;
        Ok(session)
    }

    /// Current authorized object settings. Refresh on transport/authentication failure.
    pub fn settings(&self) -> MetaResult<&FormatInfo> {
        self.valid.then_some(&self.info).ok_or_else(refused)
    }

    /// Exact set of affected file inodes for the last successful refresh.
    /// Any namespace, permission, unknown event, lost range or rebootstrap
    /// invalidates this optimization and requires complete local coverage.
    pub fn changed_files(&self, after: i64) -> Option<&std::collections::BTreeSet<u64>> {
        self.settings().ok()?;
        self.changed
            .as_ref()
            .filter(|(base, _)| *base == after)
            .map(|(_, set)| set)
    }

    /// Reauthenticate, refresh silent configuration changes and replay a frozen head.
    pub async fn reconcile(&mut self) -> MetaResult<i64> {
        let was_valid = self.valid;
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
            || crate::s3_endpoint::normalize_s3_endpoint_transport(&fresh.endpoint).is_err()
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
            let local = RedbMetaEngine::open_private_replica(&self.root)?;
            local.import_serving_checkpoint(&checkpoint)?;
            local.set_format_info(&fresh)?;
            replacement = Some(Replica {
                local,
                version: desc.checkpoint_version,
            });
        }
        let mut changed = if replacement.is_none() && was_valid {
            self.replica
                .as_ref()
                .map(|r| (r.version, std::collections::BTreeSet::new()))
        } else {
            None
        };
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
                for event in &batch.events {
                    use crate::events::MetaEvent;
                    let Some((_, set)) = &mut changed else { break };
                    let ino = match event {
                        MetaEvent::SetAttr { attr } if attr.kind == FileType::RegularFile => {
                            attr.ino
                        }
                        MetaEvent::PublishRegularFileBaseSlices { ino, .. }
                        | MetaEvent::ReplaceRegularFileBaseSlices { ino, .. } => *ino,
                        MetaEvent::AddPendingDeletion { .. }
                        | MetaEvent::RemovePendingDeletion { .. } => continue,
                        _ => {
                            changed = None;
                            break;
                        }
                    };
                    set.insert(ino);
                    if set.len() > 4096 {
                        changed = None;
                        break;
                    }
                }
            }
            let txn = replica.local.begin_write_txn()?;
            let execution = RemoteReplayExecution::new(ctx.deadline, &|| false);
            let outcome = RemoteApplyCoordinator::for_published_replica(&replica.local)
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
        self.changed = changed;
        self.info = fresh;
        self.valid = true;
        Ok(head.head_version)
    }
}

use crate::schema::{
    ChunkId, DEFAULT_CHUNK_SIZE, InodeAttr, PayloadRefState, ResolvedSliceSpan, SliceRange,
    resolve_chunk_slice_spans,
};
use sha2::{Digest, Sha256};

fn eligible(parent: u64, name: &[u8]) -> bool {
    if matches!(name, b".DS_Store" | b"Thumbs.db" | b"desktop.ini") {
        return false;
    }
    if parent != ROOT_INO {
        return true;
    }
    let reserved: &[&[u8]] = &[
        b".Trashes",
        b".Spotlight-V100",
        b".fseventsd",
        b".Trash",
        b".studiofs",
        b".studiofs-retained",
        b"$RECYCLE.BIN",
        b".studiofs-runtime-stats",
    ];
    !reserved.iter().any(|r| name.eq_ignore_ascii_case(r))
        && !name
            .get(..7)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b".Trash-"))
}

fn unpublished(attr: &InodeAttr) -> bool {
    attr.kind == FileType::RegularFile
        && attr.committed_size == 0
        && attr.committed_content_epoch == 0
}

/// Raw relative components, with the inode observed at each step.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Binding {
    /// Immutable source UUID.
    pub volume: String,
    /// Raw names and inode identities from the root.
    pub chain: Vec<(Vec<u8>, u64)>,
    /// Kind at the final component.
    pub kind: FileType,
}

/// Identity independent of unrelated changes to the replay cursor.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
pub struct Generation {
    /// Published path identity.
    pub binding: Binding,
    /// Committed content epoch.
    pub epoch: u64,
    /// Published logical EOF.
    pub length: u64,
    /// Digest of ordered resolved spans.
    pub mapping: [u8; 32],
}

/// Accumulate incomplete coverage across all pages of a directory.
/// A missing resume key means only that the cursor reached the end.
pub struct Page {
    /// True if a denied or unresolved row prevents proving absence.
    pub incomplete: bool,
    /// Eligible children in raw name order.
    pub entries: Vec<Binding>,
    /// Last scanned key if another page is required.
    pub resume: Option<Vec<u8>>,
}

fn checked(row: crate::engine::OrderedChild) -> MetaResult<Option<InodeAttr>> {
    if row.access == Some(AccessLevel::NoAccess) {
        return Err(MetaError::Storage("backup subtree ACL denied".into()));
    }
    if row.scratch {
        return Err(refused());
    }
    Ok(row.attr.filter(|attr| !unpublished(attr)))
}

impl BackupSource {
    fn view(&self) -> MetaResult<&Replica> {
        self.settings()?;
        self.replica.as_ref().ok_or_else(refused)
    }

    fn resolve(&self, path: &[Vec<u8>]) -> MetaResult<(Binding, InodeAttr)> {
        let replica = self.view()?;
        let snap = replica.local.open_path_snapshot(true)?;
        let mut attr = replica.local.get_attr(ROOT_INO)?;
        let mut chain = Vec::new();
        for name in path {
            if attr.kind != FileType::Directory || !eligible(attr.ino, name) || !valid_name(name) {
                return Err(refused());
            }
            attr =
                checked(snap.walk_lookup(attr.ino, name, &self.who, true)?)?.ok_or_else(refused)?;
            if attr.ino == ROOT_INO || chain.iter().any(|(_, ino)| *ino == attr.ino) {
                return Err(refused());
            }
            chain.push((name.clone(), attr.ino));
        }
        Ok((
            Binding {
                volume: self.info.uuid.clone(),
                chain,
                kind: attr.kind,
            },
            attr,
        ))
    }

    /// Effective principal used by this replica and its destination.
    pub fn principal(&self) -> &str {
        &self.who
    }

    /// Resolve an exact published binding and its portable attributes.
    pub fn attributes(&self, path: &[Vec<u8>]) -> MetaResult<(Binding, InodeAttr)> {
        self.resolve(path)
    }

    /// Prove absence at the first missing raw component. An inaccessible
    /// ancestor cannot authorize removal. Walk the currently authorized
    /// ancestors after recreation and require absence beneath the new parent.
    pub fn vacated(&self, old: &Binding) -> MetaResult<bool> {
        let replica = self.view()?;
        if old.volume != self.info.uuid || old.chain.is_empty() {
            return Err(refused());
        }
        let snap = replica.local.open_path_snapshot(true)?;
        let mut parent = ROOT_INO;
        for (i, (name, _)) in old.chain.iter().enumerate() {
            if !valid_name(name) || !eligible(parent, name) {
                return Err(refused());
            }
            if replica.local.backup_name_absent(parent, name)? {
                return Ok(true);
            }
            if i + 1 == old.chain.len() {
                return Ok(false);
            }
            let Some(attr) = checked(snap.walk_lookup(parent, name, &self.who, true)?)? else {
                return Ok(false);
            };
            if attr.kind != FileType::Directory {
                return Ok(false);
            }
            parent = attr.ino;
        }
        Ok(false)
    }

    /// Page one directory locally. Restart coverage if a reconcile changed the cut.
    pub fn children(
        &self,
        cut: i64,
        path: &[Vec<u8>],
        after: &[u8],
        limit: usize,
    ) -> MetaResult<Page> {
        let replica = self.view()?;
        if cut != replica.version || !(1..=4096).contains(&limit) {
            return Err(refused());
        }
        let (parent, attr) = self.resolve(path)?;
        if attr.kind != FileType::Directory {
            return Err(refused());
        }
        let snap = replica.local.open_path_snapshot(true)?;
        let mut rows = snap.ordered_children(attr.ino, after, &self.who)?;
        let mut entries = Vec::new();
        let mut incomplete = false;
        let mut resume = None;
        for _ in 0..limit {
            let Some(row) = rows.next() else {
                return Ok(Page {
                    incomplete,
                    entries,
                    resume: None,
                });
            };
            let row = row?;
            if !valid_name(&row.name) {
                return Err(refused());
            }
            let name = row.name.clone();
            resume = Some(name.clone());
            if !eligible(attr.ino, &name) || row.scratch {
                continue;
            }
            if row.access == Some(AccessLevel::NoAccess) {
                incomplete = true;
                continue;
            }
            let Some(child) = checked(row)? else {
                // The serving cursor cannot distinguish filtered rows
                // from dangling inode references. Never infer absence.
                incomplete = true;
                continue;
            };
            if child.ino == ROOT_INO || parent.chain.iter().any(|(_, ino)| *ino == child.ino) {
                return Err(refused());
            }
            let mut chain = parent.chain.clone();
            chain.push((name, child.ino));
            entries.push(Binding {
                volume: parent.volume.clone(),
                chain,
                kind: child.kind,
            });
        }
        Ok(Page {
            incomplete,
            entries,
            resume,
        })
    }

    /// Borrow the immutable replica for the duration of one copy attempt.
    /// The mutable reconcile operation cannot run while this view is in use.
    pub fn file(&self, path: &[Vec<u8>]) -> MetaResult<PublishedFile<'_>> {
        let (binding, attr) = self.resolve(path)?;
        if attr.kind != FileType::RegularFile {
            return Err(refused());
        }
        let mut file = PublishedFile {
            local: &self.view()?.local,
            ino: attr.ino,
            generation: Generation {
                binding,
                epoch: attr.committed_content_epoch,
                length: attr.committed_size,
                mapping: [0; 32],
            },
        };
        let mut digest = Sha256::new();
        for index in 0..file.chunk_count() {
            for span in file.chunk(index)? {
                digest.update(index.to_le_bytes());
                digest.update(span.range.start.to_le_bytes());
                digest.update(span.range.end.to_le_bytes());
                if let Some(payload) = span.payload {
                    digest.update([1]);
                    digest.update(payload.object_id.to_le_bytes());
                    digest.update(payload.offset.to_le_bytes());
                } else {
                    digest.update([0]);
                }
            }
        }
        file.generation.mapping = digest.finalize().into();
        Ok(file)
    }
}

fn valid_name(name: &[u8]) -> bool {
    !matches!(name, b"" | b"." | b"..") && !name.contains(&0) && !name.contains(&b'/')
}

/// Read-only handle tied to one validated cut.
pub struct PublishedFile<'a> {
    local: &'a RedbMetaEngine,
    ino: u64,
    generation: Generation,
}
impl PublishedFile<'_> {
    /// Stable content and namespace identity.
    pub fn generation(&self) -> &Generation {
        &self.generation
    }
    /// Number of logical chunks including sparse regions.
    pub fn chunk_count(&self) -> u64 {
        self.generation
            .length
            .div_ceil(u64::from(DEFAULT_CHUNK_SIZE))
    }
    /// One bounded chunk of ordered, clipped published spans.
    pub fn chunk(&self, index: u64) -> MetaResult<Vec<ResolvedSliceSpan>> {
        if index >= self.chunk_count() {
            return Err(refused());
        }
        let id = ChunkId(index);
        let size = u64::from(DEFAULT_CHUNK_SIZE);
        let end = (self.generation.length - index * size).min(size) as u32;
        let base = self.local.backup_chunk(self.ino, id)?;
        if let Some(state) = &base {
            for slice in state.slices.values() {
                if let Some(payload) = &slice.payload
                    && (slice.payload_state != PayloadRefState::Published
                        || payload.length != slice.range.end - slice.range.start
                        || payload.offset.checked_add(payload.length).is_none())
                {
                    return Err(refused());
                }
            }
        }
        Ok(resolve_chunk_slice_spans(
            id,
            SliceRange { start: 0, end },
            None,
            base.as_ref(),
        ))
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

#[test]
fn backup_source_exclusions() {
    assert!(!eligible(ROOT_INO, b".Trashes"));
    assert!(!eligible(42, b".DS_Store"));
    assert!(eligible(42, b"\xff"));
    assert!(eligible(42, b".Trashes"));
}

#[test]
fn backup_source_private_roots() {
    for name in [
        b".studiofs-retained".as_slice(),
        b".StudioFS-Retained",
        b"$Recycle.Bin",
        b".studiofs-runtime-stats",
        b".TRASHES",
    ] {
        assert!(!eligible(ROOT_INO, name));
    }
}
#[test]
fn backup_source_filtered_row() {
    assert!(
        checked(crate::engine::OrderedChild {
            name: b"pending".to_vec(),
            scratch: false,
            attr: None,
            access: None
        })
        .unwrap()
        .is_none()
    );
}

#[test]
fn backup_source_unpublished() {
    let mut attr = InodeAttr::new_file(42, ROOT_INO, 0, 0, 0o644);
    attr.upload_state = crate::schema::UploadState::Updating;
    assert!(unpublished(&attr));
    attr.committed_content_epoch = 1;
    assert!(!unpublished(&attr));
}
