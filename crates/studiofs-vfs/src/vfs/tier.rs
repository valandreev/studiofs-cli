//! Manual policy operations for an authenticated, mount-owned blocking worker.
//! A path walk is never proof of exclusive ownership of a remote object.
pub mod budget;
pub mod cycle;
pub mod dispatch;
#[cfg(all(
    feature = "shared-demand",
    any(target_os = "linux", target_os = "macos", target_os = "windows")
))]
pub mod mounted;
pub mod status;
use super::*;
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, HashSet};
use studiofs_meta::tier::{
    TierChange, TierChoice, TierError, TierPolicyStore, TierSnapshot, TierTarget,
};
use tokio_util::sync::CancellationToken;

/// Maximum visible paths per request, including aliases and the root.
pub const MAX_PATHS: usize = 512;
const MAX_OBJECTS: usize = 1024;
const MAX_PROBES: usize = 16;

/// A symbolic mapping selects operator intent. It confers no provider privileges.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TierAction {
    /// Show the existing selection and optionally inspect its payloads.
    Show,
    /// Replace or disable the volume's mapping.
    Configure(Option<String>),
    /// Attested RustFS 1.1.0 mapping and exclusive selection tag.
    RustFs(String, String, String),
    /// Hot, cold using the configured mapping, or default.
    Set(String),
    /// Store or clear a soft target for this volume.
    HotQuota(Option<std::num::NonZeroU64>),
}

/// One bounded live operation. Restart by submitting the same intent.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct TierQuery {
    /// Raw slash-delimited mount-relative path.
    pub root: Vec<u8>,
    /// Operation.
    pub action: TierAction,
    /// Explicitly include existing descendants.
    pub recursive: bool,
    /// Preview changes only.
    pub dry_run: bool,
    /// Allow bounded original-key probes on show.
    pub observe: bool,
    /// Maximum visible names, including the root.
    pub budget: usize,
}

/// No hidden names, private references, tags or provider diagnostics cross IPC.
#[derive(Default, Debug, Serialize, Deserialize)]
pub struct TierReport {
    /// Operation requested, distinct from the actual selection.
    pub requested: String,
    /// Preview without policy writes.
    pub dry_run: bool,
    /// Current volume mapping.
    pub mapping: Option<String>,
    /// Current volume policy revision.
    pub volume_revision: u64,
    /// Shared soft target in encoded bytes. This is independent of logical quota.
    pub hot_quota_bytes: Option<u64>,
    /// Local cached status. No provider requests are needed to read this.
    #[serde(default)]
    pub worker: status::TierStatus,
    /// Whether the operator opted into automatic placement on this build.
    #[serde(default)]
    pub automatic_placement: bool,
    /// Current root selection, including an unavailable mapping by name.
    pub choice: String,
    /// Whether root policy is explicit.
    pub explicit: bool,
    /// Root inode revision.
    pub revision: u64,
    /// Visible names encountered.
    pub visited: usize,
    /// Planned policy changes.
    pub planned: usize,
    /// Confirmed metadata commits.
    pub changed: usize,
    /// Explicit descendants protected from recursion.
    pub protected: usize,
    /// Additional links skipped.
    pub aliases: usize,
    /// Excluded or inaccessible entries.
    pub skipped: usize,
    /// Failed or stale policy operations.
    pub failed: usize,
    /// Incomplete traversal. No changes made on a truncated preview.
    pub truncated: bool,
    /// Unique stable published payload IDs in this visible scope.
    pub objects: usize,
    /// IDs with a protective visible reference.
    pub protected_objects: usize,
    /// Unsettled regular files excluded from payload observations.
    pub pending: usize,
    /// Published identities or provider observations not confirmed.
    pub unknown: usize,
    /// Unique encoded bytes only when all visible payloads were verified.
    pub encoded_bytes: Option<u64>,
    /// No provider qualification currently establishes this.
    pub hot_bytes: Option<u64>,
    /// Reported class counts. An omitted class is unknown.
    pub observed_classes: BTreeMap<String, usize>,
    /// Provider restore headers, independent of local residency.
    pub restore_states: BTreeMap<String, usize>,
    /// Summary of observation coverage.
    pub observation: String,
    /// Object movement always requires independent retained-reference proof.
    pub movement: String,
}

/// Redacted errors for authenticated diagnostics.
#[derive(Debug, thiserror::Error)]
pub enum ControlError {
    /// Missing capability or invalid request.
    #[error("unsupported tier request")]
    Unsupported,
    /// Hidden, stale, read-only or unavailable scope.
    #[error("tier scope unavailable or changed")]
    Unavailable,
    /// Caller disconnected or mount is closing.
    #[error("tier request interrupted")]
    Interrupted,
}
type Result<T> = std::result::Result<T, ControlError>;
impl From<TierError> for ControlError {
    fn from(error: TierError) -> Self {
        match error {
            TierError::Unsupported => Self::Unsupported,
            _ => Self::Unavailable,
        }
    }
}

struct Entry {
    ino: Ino,
    path: Vec<u8>,
    target: TierTarget,
    sample: TierSnapshot,
    file: bool,
}

fn selection(sample: &TierSnapshot) -> String {
    match sample.choice() {
        None => "unclassified".into(),
        Some(TierChoice::Default) => "default".into(),
        Some(TierChoice::Hot) => "hot".into(),
        Some(TierChoice::Cold(name)) => format!("cold:{name}"),
    }
}

impl StudioVfs {
    // Follow the actual dentry chain rather than attr.parent on hard links.
    // Refuse scratch and symlink traversal, including after a live rename.
    fn tier_binding(&self, path: &[u8], ino: Ino, write: bool) -> Result<TierTarget> {
        let required = if write {
            AccessLevel::ReadWrite
        } else {
            AccessLevel::ReadOnly
        };
        self.enforce_public_access(ino, required)
            .map_err(|_| ControlError::Unavailable)?;
        let view = self
            .sync_meta()
            .path_snapshot()
            .map_err(|_| ControlError::Unavailable)?;
        let mut parent = ROOT_INO;
        let mut target = TierTarget::Root;
        let mut access = AccessLevel::ReadWrite;
        let mut directory = true;
        for name in std::iter::once(b".".as_slice())
            .chain(path.split(|b| *b == b'/').filter(|_| path != b"."))
        {
            if find::excluded(parent, name) {
                return Err(ControlError::Unavailable);
            }
            if !directory {
                return Err(ControlError::Unavailable);
            }
            let row = view
                .walk_lookup(parent, name, &self.acl_principal, true)
                .map_err(|_| ControlError::Unavailable)?;
            let attr = row.attr.ok_or(ControlError::Unavailable)?;
            access = row.access.unwrap_or(access);
            if row.scratch || attr.kind == FileType::Symlink || access == AccessLevel::NoAccess {
                return Err(ControlError::Unavailable);
            }
            if name != b"." {
                target = TierTarget::entry(parent, name, attr.ino);
            }
            parent = attr.ino;
            directory = attr.kind == FileType::Directory;
        }
        if parent != ino || (write && access != AccessLevel::ReadWrite) {
            return Err(ControlError::Unavailable);
        }
        Ok(target)
    }

    /// Called only by a blocking worker. No VFS lock or read view spans I/O.
    pub fn tier_request(&self, q: TierQuery, cancel: &CancellationToken) -> Result<TierReport> {
        let check = || {
            if cancel.is_cancelled() || self.is_shutting_down() {
                Err(ControlError::Interrupted)
            } else {
                Ok(())
            }
        };
        check()?;
        let write = !matches!(q.action, TierAction::Show);
        if !(1..=MAX_PATHS).contains(&q.budget)
            || q.root.len() > 4096
            || q.root.is_empty()
            || (q.observe && write)
            || (q.dry_run && !write)
            || (matches!(
                q.action,
                TierAction::Configure(_) | TierAction::RustFs(..) | TierAction::HotQuota(_)
            ) && (q.root != b"." || q.recursive))
        {
            return Err(ControlError::Unsupported);
        }
        let meta = self.sync_meta();
        let store = meta.tier_policy_store().ok_or(ControlError::Unsupported)?;
        let volume = store.sample(TierTarget::Volume)?;
        let requested = match &q.action {
            TierAction::Show => "show".into(),
            TierAction::Set(name) => name.clone(),
            TierAction::RustFs(name, ..) => format!("rustfs:1.1.0:{name}"),
            TierAction::Configure(Some(name)) => format!("configure:{name}"),
            TierAction::Configure(None) => "disable".into(),
            TierAction::HotQuota(Some(bytes)) => format!("hot_quota:{bytes}"),
            TierAction::HotQuota(None) => "hot_quota:off".into(),
        };
        let mut report = TierReport {
            requested,
            dry_run: q.dry_run,
            movement: "unsupported: incomplete retained-reference coverage".into(),
            observation: "not_requested".into(),
            ..Default::default()
        };
        let mut seen = HashSet::new();
        let mut entries = Vec::new();
        let mut bytes_left = 1024 * 1024usize;
        let options = WalkOptions {
            node_budget: Some(q.budget),
            max_depth: (!q.recursive).then_some(0),
            #[cfg(test)]
            batch_rows: None,
        };
        let summary = self
            .walk_scoped(
                &q.root,
                options,
                cancel,
                |_, _, _, _| true,
                |scope, rows| {
                    let root = if scope.is_empty() {
                        b".".to_vec()
                    } else {
                        scope
                            .iter()
                            .map(|(name, _)| name.as_slice())
                            .collect::<Vec<_>>()
                            .join(&b'/')
                    };
                    for row in rows {
                        if cancel.is_cancelled() {
                            return Err(io::Error::from(io::ErrorKind::Interrupted).into());
                        }
                        let direct = row.rel_path == b".";
                        let mut path = root.clone();
                        if !direct {
                            if path == b"." {
                                path.clear()
                            } else {
                                path.push(b'/')
                            }
                            path.extend_from_slice(&row.rel_path);
                        }
                        if path.len() > 4096 || path.len() > bytes_left {
                            report.truncated = true;
                            continue;
                        }
                        bytes_left -= path.len();
                        let ino = row.attr.ino;
                        let Ok(target) = self.tier_binding(&path, ino, write) else {
                            if direct {
                                return Err(MetaError::TargetChanged.into());
                            }
                            report.skipped += 1;
                            continue;
                        };
                        if !seen.insert(ino) {
                            report.aliases += 1;
                            continue;
                        }
                        let sample = store
                            .sample(target.clone())
                            .map_err(|_| MetaError::TargetChanged)?;
                        entries.push(Entry {
                            ino,
                            path,
                            target,
                            sample,
                            file: row.attr.kind == FileType::RegularFile,
                        });
                    }
                    Ok(())
                },
            )
            .map_err(|_| ControlError::Unavailable)?;
        report.visited = summary.visited;
        report.truncated |= summary.truncated;
        let root = entries.first().ok_or(ControlError::Unavailable)?;
        let desired = match &q.action {
            TierAction::Set(s) if s == "hot" => Some(TierChoice::Hot),
            TierAction::Set(s) if s == "default" => Some(TierChoice::Default),
            TierAction::Set(s) if s == "cold" => Some(TierChoice::Cold(
                volume.mapping().ok_or(ControlError::Unsupported)?.into(),
            )),
            TierAction::Set(_) => return Err(ControlError::Unsupported),
            TierAction::Configure(name) => {
                if name
                    .as_deref()
                    .is_some_and(|v| !studiofs_meta::tier::valid_mapping(v))
                {
                    return Err(ControlError::Unsupported);
                }
                None
            }
            TierAction::RustFs(name, k, v) => {
                if !cfg!(all(
                    feature = "shared-demand",
                    any(
                        target_os = "linux",
                        target_os = "macos",
                        target_os = "windows"
                    )
                )) || ![name, k, v]
                    .into_iter()
                    .all(|s| studiofs_meta::tier::valid_mapping(s))
                    || matches!(name.as_str(), "STANDARD" | "REDUCED_REDUNDANCY")
                {
                    return Err(ControlError::Unsupported);
                }
                None
            }
            TierAction::HotQuota(_) => None,
            TierAction::Show => None,
        };
        let volume_change = match &q.action {
            TierAction::RustFs(name, k, v)
                if Some(name.as_str()) != volume.mapping()
                    || volume.rustfs_tag() != Some(&(k.clone(), v.clone())) =>
            {
                Some(TierChange::RustFs(name.clone(), k.clone(), v.clone()))
            }
            TierAction::Configure(name)
                if name.as_deref() != volume.mapping() || volume.rustfs_tag().is_some() =>
            {
                Some(TierChange::Configure(name.clone()))
            }
            TierAction::HotQuota(bytes) if *bytes != volume.hot_quota() => {
                Some(TierChange::HotQuota(*bytes))
            }
            _ => None,
        };
        if let Some(change) = volume_change {
            report.planned = 1;
            if !q.dry_run && !report.truncated {
                check()?;
                self.tier_binding(b".", ROOT_INO, true)?;
                store.compare_and_set(&volume, change)?;
                report.changed = 1;
            }
        }
        if let Some(choice) = desired {
            for (i, entry) in entries.iter().enumerate() {
                check()?;
                let direct = i == 0;
                if !direct && entry.sample.explicit() {
                    report.protected += 1;
                    continue;
                }
                if entry.sample.choice() == Some(&choice)
                    && entry.sample.explicit() == (direct && choice != TierChoice::Default)
                {
                    continue;
                }
                report.planned += 1;
                if q.dry_run || report.truncated {
                    continue;
                }
                let commit = || -> Result<()> {
                    let current = store.sample(entry.target.clone())?;
                    if !entry.sample.same_subject(&current)
                        || current.volume_revision() != volume.volume_revision()
                        || self.tier_binding(&entry.path, entry.ino, true)? != entry.target
                    {
                        return Err(ControlError::Unavailable);
                    }
                    let change = if direct {
                        TierChange::Set(choice.clone())
                    } else {
                        TierChange::Recursive(choice.clone())
                    };
                    check()?;
                    store.compare_and_set(&current, change)?;
                    Ok(())
                };
                match commit() {
                    Ok(()) => report.changed += 1,
                    Err(_) => {
                        report.failed += 1;
                        break;
                    }
                }
            }
        }
        if !write || q.dry_run {
            self.tier_candidates(store, &entries, &mut report, q.observe, cancel)?;
        }
        check()?;
        if self.tier_binding(&root.path, root.ino, false)? != root.target {
            return Err(ControlError::Unavailable);
        }
        let current = store.sample(root.target.clone())?;
        report.mapping = current.mapping().map(str::to_owned);
        report.volume_revision = current.volume_revision();
        report.hot_quota_bytes = current.hot_quota().map(std::num::NonZeroU64::get);
        report.worker = self.tier_status();
        report.automatic_placement = cfg!(all(
            feature = "shared-demand",
            any(
                target_os = "linux",
                target_os = "macos",
                target_os = "windows"
            )
        )) && current.rustfs_tag().is_some()
            && current.hot_quota().is_some();
        if current.rustfs_tag().is_some() && !report.automatic_placement {
            report.movement = "manual: background qualification required".into();
        }
        if report.automatic_placement {
            report.movement = "requested: background qualification required".into();
        }
        if report.changed > 0 {
            self.tier_runtime.changed.notify_one();
        }
        report.choice = selection(&current);
        report.explicit = current.explicit();
        report.revision = current.revision();
        Ok(report)
    }
}

impl StudioVfs {
    fn tier_candidates(
        &self,
        store: &dyn TierPolicyStore,
        entries: &[Entry],
        report: &mut TierReport,
        observe: bool,
        cancel: &CancellationToken,
    ) -> Result<()> {
        use studiofs_data::store::tier::RestoreState;
        let mut objects = BTreeMap::new();
        let mut stable = Vec::new();
        let mut remaining = 4096usize;
        for entry in entries.iter().filter(|e| e.file) {
            if cancel.is_cancelled() {
                return Err(ControlError::Interrupted);
            }
            if !entry.sample.published() {
                report.pending += 1;
                continue;
            }
            let Ok(ids) = store.published_objects(&entry.sample, remaining.min(MAX_OBJECTS)) else {
                report.unknown += 1;
                continue;
            };
            match self.tier_sync_state(entry.ino) {
                PathSyncState::Synced => {}
                PathSyncState::Local => {
                    report.pending += 1;
                    continue;
                }
                _ => {
                    report.unknown += 1;
                    continue;
                }
            }
            remaining -= ids.len();
            let protect = !matches!(entry.sample.choice(),Some(TierChoice::Cold(name)) if entry.sample.mapping()==Some(name));
            for id in ids {
                *objects.entry(id).or_insert(false) |= protect;
                if objects.len() > MAX_OBJECTS {
                    report.truncated = true;
                    report.observation = "unknown".into();
                    return Ok(());
                }
            }
            stable.push(entry);
        }
        let mut bytes = 0u64;
        if observe && objects.len() <= MAX_PROBES && !report.truncated {
            let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(30);
            for id in objects.keys() {
                let runtime =
                    tokio::runtime::Handle::try_current().map_err(|_| ControlError::Unavailable)?;
                let sample=runtime.block_on(async {
                    tokio::select! {
                        _=cancel.cancelled()=>Err(ControlError::Interrupted),
                        reply=tokio::time::timeout_at(deadline,self.data_write.inspect_published_object(*id))=>Ok(reply),
                    }
                })?;
                let Ok(Ok(object)) = sample else {
                    report.unknown += 1;
                    break;
                };
                bytes += object.payload.encoded_len;
                *report
                    .observed_classes
                    .entry(object.class.unwrap_or_else(|| "unknown".into()))
                    .or_default() += 1;
                let restore = match object.restore {
                    RestoreState::Absent => "absent",
                    RestoreState::Pending => "pending",
                    RestoreState::Temporary(_) => "temporary",
                    RestoreState::DeadlinePassed => "deadline_passed",
                    RestoreState::Unknown => "unknown",
                };
                *report.restore_states.entry(restore.into()).or_default() += 1;
            }
            report.observation = if report.unknown + report.skipped > 0 {
                "unknown"
            } else if report.pending > 0 {
                "pending"
            } else {
                report.encoded_bytes = Some(bytes);
                "verified_payloads"
            }
            .into();
        } else if observe {
            report.observation = "unsupported".into()
        }
        for entry in stable {
            if cancel.is_cancelled() {
                return Err(ControlError::Interrupted);
            }
            if self.tier_binding(&entry.path, entry.ino, false)? != entry.target
                || store.sample(entry.target.clone())? != entry.sample
                || self.tier_sync_state(entry.ino) != PathSyncState::Synced
            {
                return Err(ControlError::Unavailable);
            }
        }
        report.objects = objects.len();
        report.protected_objects = objects.values().filter(|p| **p).count();
        Ok(())
    }
}
