use super::{
    AccessLevel, AtomicU64, Ino, MetaError, MetaResult, Ordering, ROOT_INO, StudioVfs, VfsError,
    VfsResult, run_meta,
};
use crate::{AclMeta, LockTier, OrderedMutex};
use std::collections::HashMap;
use studiofs_meta::MetaNamespace;
use tracing::trace;

#[cfg(test)]
std::thread_local! {
    static BEFORE_ACL_INSERT: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
    static AFTER_ACL_NAMESPACE_BUMP: std::cell::Cell<Option<Box<dyn FnOnce()>>> = const { std::cell::Cell::new(None) };
}

/// Shared state used by ACL computations, including caches and cache invalidation epochs.
pub(super) struct AclState {
    /// Cache of effective ACL values computed per inode.
    pub(super) effective_acl_cache: OrderedMutex<HashMap<Ino, EffectiveAclCacheEntry>>,
    /// Epoch counter invalidating access-level cache entries when ACL entries change.
    pub(super) acl_epoch: AtomicU64,
    /// Epoch counter invalidating access-level cache entries when namespace ACL policy changes.
    pub(super) acl_namespace_epoch: AtomicU64,
}

impl AclState {
    /// Creates a fresh ACL state with empty cache and zeroed epochs.
    pub(super) fn new() -> Self {
        Self {
            effective_acl_cache: OrderedMutex::new(HashMap::new(), LockTier::Acl),
            acl_epoch: AtomicU64::new(0),
            acl_namespace_epoch: AtomicU64::new(0),
        }
    }
}

#[derive(Debug, Clone, Copy)]
/// Cached effective-access result for a single inode with its invalidation epochs.
pub(super) struct EffectiveAclCacheEntry {
    access_level: AccessLevel,
    epochs: AclEpochs,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct AclEpochs {
    pub(super) acl_epoch: u64,
    pub(super) acl_namespace_epoch: u64,
}

impl StudioVfs {
    pub(super) fn acl_epochs(&self) -> AclEpochs {
        AclEpochs {
            acl_epoch: self.state.acl.acl_epoch.load(Ordering::Acquire),
            acl_namespace_epoch: self.state.acl.acl_namespace_epoch.load(Ordering::Acquire),
        }
    }

    /// Increments the ACL epoch to invalidate cached effective access levels.
    pub(super) fn bump_acl_epoch(&self) {
        let _cache = self.state.acl.effective_acl_cache.lock();
        self.state
            .acl
            .acl_epoch
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_add(1))
            })
            .ok();
    }

    /// Increments the namespace ACL epoch to invalidate cached ACL derivations.
    pub(super) fn bump_acl_namespace_epoch(&self) {
        let cache = self.state.acl.effective_acl_cache.lock();
        self.state
            .acl
            .acl_namespace_epoch
            .try_update(Ordering::AcqRel, Ordering::Acquire, |current| {
                Some(current.saturating_add(1))
            })
            .ok();
        drop(cache);
        #[cfg(test)]
        if let Some(hook) = AFTER_ACL_NAMESPACE_BUMP.take() {
            hook();
        }
    }

    /// Returns the ACL entry for an inode for the active principal, falling back to wildcard.
    pub(super) fn acl_rule_for_inode(&self, ino: Ino) -> VfsResult<Option<AccessLevel>> {
        let meta = self.sync_meta();
        if let Some(level) = meta.get_acl_rule(ino, &self.acl_principal)? {
            return Ok(Some(level));
        }
        if self.acl_principal != "*" {
            return Ok(meta.get_acl_rule(ino, "*")?);
        }
        Ok(None)
    }

    fn acl_rule_for_inode_meta<M: ?Sized + AclMeta>(
        meta: &M,
        principal: &str,
        ino: Ino,
    ) -> MetaResult<Option<AccessLevel>> {
        if let Some(level) = meta.get_acl_rule(ino, principal)? {
            return Ok(Some(level));
        }
        if principal != "*" {
            return meta.get_acl_rule(ino, "*");
        }
        Ok(None)
    }

    fn access_satisfies(actual: AccessLevel, required: AccessLevel) -> bool {
        (actual as u8) >= (required as u8)
    }

    /// Reads a cached access level for the inode if it is still valid for current epochs.
    pub(super) fn effective_access_level_cached(&self, ino: Ino) -> Option<AccessLevel> {
        let cache = self.state.acl.effective_acl_cache.lock();
        cache
            .get(&ino)
            .filter(|entry| entry.epochs == self.acl_epochs())
            .map(|entry| entry.access_level)
    }

    /// Validate the entire walk or listing once under the same lock as both epoch bumps.
    pub(super) fn cache_effective_access_levels(
        &self,
        updates: impl IntoIterator<Item = (Ino, AccessLevel)>,
        observed: AclEpochs,
    ) {
        #[cfg(test)]
        if let Some(hook) = BEFORE_ACL_INSERT.take() {
            hook();
        }
        let mut cache = self.state.acl.effective_acl_cache.lock();
        if observed != self.acl_epochs() {
            return;
        }
        for (ino, access_level) in updates {
            if cache.len() >= self.effective_acl_cache_capacity {
                let evict_count = (self.effective_acl_cache_capacity / 4).max(1);
                let keys_to_remove: Vec<Ino> = cache.keys().copied().take(evict_count).collect();
                for key in keys_to_remove {
                    cache.remove(&key);
                }
            }
            cache.insert(
                ino,
                EffectiveAclCacheEntry {
                    access_level,
                    epochs: observed,
                },
            );
        }
    }

    /// Computes effective access for an inode by walking up namespace ACL rules and caching the result.
    pub(super) fn effective_access_level(&self, ino: Ino) -> VfsResult<AccessLevel> {
        if super::byos::contains(ino) {
            self.enforce_projected_access(ino, AccessLevel::ReadOnly)?;
            return Ok(AccessLevel::ReadOnly);
        }
        if self.is_synthesized_ignored_ino(ino) {
            let ignored = self
                .ignored_entry(ino)
                .ok_or(VfsError::Meta(MetaError::InodeNotFound(ino)))?;
            return self.ignored_entry_snapshot_access_level(&ignored);
        }
        if let Some(access_level) = self.effective_access_level_cached(ino) {
            return Ok(access_level);
        }

        let observed = self.acl_epochs();
        let mut current = ino;
        let mut depth = 0usize;
        let access_level = loop {
            if depth >= 4096 {
                break AccessLevel::NoAccess;
            }
            if let Some(level) = self.acl_rule_for_inode(current)? {
                break level;
            }

            let attr = match self.getattr_unchecked(current) {
                Err(VfsError::Meta(MetaError::InodeNotFound(missing)))
                    if depth == 1 && missing == current =>
                {
                    break Self::surviving_link_access(
                        self.sync_meta().as_ref(),
                        &self.acl_principal,
                        ino,
                        missing,
                    )?;
                }
                result => result?,
            };
            if current == ROOT_INO || attr.parent == 0 || attr.parent == current {
                break AccessLevel::ReadWrite;
            }
            current = attr.parent;
            depth += 1;
        };

        self.cache_effective_access_levels([(ino, access_level)], observed);
        Ok(access_level)
    }

    // A non-directory's parent is only a hint after rename or unlink. When it
    // disappears, an inode-wide grant must respect every confirmed live parent.
    fn surviving_link_access<
        M: ?Sized + AclMeta + studiofs_meta::MetaEngineCore + MetaNamespace,
    >(
        meta: &M,
        principal: &str,
        ino: Ino,
        missing: Ino,
    ) -> MetaResult<AccessLevel> {
        let attr = meta.get_attr(ino)?;
        if attr.kind == super::FileType::Directory || attr.parent != missing {
            return Err(MetaError::InodeNotFound(missing));
        }
        let mut access = None;
        let mut last_parent = None;
        for (parent, name) in meta.entry_bindings_for_inode(ino)? {
            if last_parent == Some(parent) {
                continue;
            }
            match meta.lookup(parent, &name) {
                Ok(entry) if entry.ino == ino => {}
                Ok(_) | Err(MetaError::EntryNotFound { .. }) => continue,
                Err(error) => return Err(error),
            }
            last_parent = Some(parent);
            let level = Self::walk_acl_meta(meta, principal, parent, 1)?;
            if access.is_none_or(|previous| (level as u8) < previous as u8) {
                access = Some(level);
            }
        }
        access.ok_or(MetaError::InodeNotFound(missing))
    }

    fn effective_access_level_meta<
        M: ?Sized + AclMeta + studiofs_meta::MetaEngineCore + MetaNamespace,
    >(
        meta: &M,
        principal: &str,
        ino: Ino,
    ) -> MetaResult<AccessLevel> {
        match Self::walk_acl_meta(meta, principal, ino, 0) {
            Err(MetaError::InodeNotFound(missing)) if missing != ino => {
                Self::surviving_link_access(meta, principal, ino, missing)
            }
            result => result,
        }
    }

    fn walk_acl_meta<M: ?Sized + AclMeta + studiofs_meta::MetaEngineCore>(
        meta: &M,
        principal: &str,
        ino: Ino,
        mut depth: usize,
    ) -> MetaResult<AccessLevel> {
        let mut current = ino;
        loop {
            if depth >= 4096 {
                return Ok(AccessLevel::NoAccess);
            }
            if let Some(level) = Self::acl_rule_for_inode_meta(meta, principal, current)? {
                return Ok(level);
            }
            let attr = match meta.get_attr(current) {
                Ok(attr) => attr,
                Err(MetaError::InodeNotFound(_)) => meta.get_scratch_attr(current)?,
                Err(error) => return Err(error),
            };
            if current == ROOT_INO || attr.parent == 0 || attr.parent == current {
                return Ok(AccessLevel::ReadWrite);
            }
            current = attr.parent;
            depth += 1;
        }
    }

    fn finish_enforce_access(
        &self,
        ino: Ino,
        required: AccessLevel,
        actual: AccessLevel,
    ) -> VfsResult<()> {
        if Self::access_satisfies(actual, required) {
            if required == AccessLevel::ReadWrite {
                self.enforce_metadata_mutation_authority(ino)?;
            }
            return Ok(());
        }
        if actual == AccessLevel::NoAccess {
            return Err(VfsError::Meta(MetaError::InodeNotFound(ino)));
        }
        Err(VfsError::Meta(MetaError::AccessDenied {
            ino,
            principal: self.acl_principal.clone(),
            required,
            actual,
        }))
    }

    async fn effective_access_level_for_ignored_async(&self, ino: Ino) -> VfsResult<AccessLevel> {
        let ignored = self
            .ignored_entry(ino)
            .ok_or(VfsError::Meta(MetaError::InodeNotFound(ino)))?;
        if super::ignored_entries::retained_view_receipt(&ignored).is_some() {
            return self.ignored_entry_snapshot_access_level(&ignored);
        }
        let real_parent = self.ignored_entry_real_parent(&ignored)?;
        if real_parent == 0 {
            return Ok(AccessLevel::ReadWrite);
        }
        if let Some(actual) = self.effective_access_level_cached(real_parent) {
            return Ok(actual);
        }
        let observed = self.acl_epochs();
        let meta = self.meta.clone();
        let principal = self.acl_principal.clone();
        let actual = run_meta(meta, move |engine| {
            Self::effective_access_level_meta(engine.as_ref(), &principal, real_parent)
        })
        .await?;
        self.cache_effective_access_levels([(real_parent, actual)], observed);
        Ok(actual)
    }

    /// Enforces minimum required access level, or returns `AccessDenied` / not-found errors.
    pub(super) fn enforce_access(&self, ino: Ino, required: AccessLevel) -> VfsResult<()> {
        self.enforce_access_internal(ino, required, true, true)
    }

    /// [`Self::enforce_access`] without `trusted_retained_scope` ancestor-ACL bypass.
    /// Used for user-visible destination and `original_parent` checks during restore/Clear.
    pub(super) fn enforce_public_access(&self, ino: Ino, required: AccessLevel) -> VfsResult<()> {
        self.enforce_access_internal(ino, required, true, false)
    }

    /// [`Self::enforce_access`] for the local drain of an inode's own accepted
    /// bytes. A retained payload is private to user paths, but its pending
    /// writes must still reach shared metadata, or restore stays refused.
    pub(super) fn enforce_access_for_local_drain(
        &self,
        ino: Ino,
        required: AccessLevel,
    ) -> VfsResult<()> {
        self.enforce_access_internal(ino, required, false, true)
    }

    fn enforce_access_internal(
        &self,
        ino: Ino,
        required: AccessLevel,
        private_guard: bool,
        allow_trusted_private_acl_bypass: bool,
    ) -> VfsResult<()> {
        trace!(
            target: "studiofs_vfs::metadata_baseline::acl_check",
            "VFS ACL check"
        );
        self.enforce_metadata_serving_lifecycle()?;
        self.enforce_snapshot_mount_fence(ino)?;
        if super::byos::contains(ino) {
            return self.enforce_projected_access(ino, required);
        }
        if private_guard {
            self.reject_private_store_ino(ino)?;
        }
        if allow_trusted_private_acl_bypass
            && ino < super::FIRST_IGNORED_INO
            && super::retained_views::in_trusted_retained_scope()
            && self.inode_is_in_private_store(ino)?
        {
            return self.finish_enforce_access(ino, required, AccessLevel::ReadWrite);
        }
        let actual = self.effective_access_level(ino)?;
        self.finish_enforce_access(ino, required, actual)
    }

    /// Same as [`Self::enforce_access`], but fetches metadata using async execution path when needed.
    pub(super) async fn enforce_access_async(
        &self,
        ino: Ino,
        required: AccessLevel,
    ) -> VfsResult<()> {
        trace!(
            target: "studiofs_vfs::metadata_baseline::acl_check",
            "VFS ACL check"
        );
        self.enforce_metadata_serving_lifecycle()?;
        self.enforce_snapshot_mount_fence(ino)?;
        self.reject_private_store_ino(ino)?;
        if self.is_synthesized_ignored_ino(ino) {
            let actual = self.effective_access_level_for_ignored_async(ino).await?;
            return self.finish_enforce_access(ino, required, actual);
        }
        if super::retained_views::in_trusted_retained_scope()
            && self.inode_is_in_private_store(ino)?
        {
            return self.finish_enforce_access(ino, required, AccessLevel::ReadWrite);
        }
        if let Some(actual) = self.effective_access_level_cached(ino) {
            return self.finish_enforce_access(ino, required, actual);
        }

        let observed = self.acl_epochs();
        let meta = self.meta.clone();
        let principal = self.acl_principal.clone();
        let actual = run_meta(meta, move |engine| {
            Self::effective_access_level_meta(engine.as_ref(), &principal, ino)
        })
        .await?;
        self.cache_effective_access_levels([(ino, actual)], observed);
        self.finish_enforce_access(ino, required, actual)
    }

    /// Sets (or overwrites) an ACL rule for an inode and principal.
    pub fn set_acl_rule(
        &self,
        ino: Ino,
        principal: &str,
        access_level: AccessLevel,
    ) -> VfsResult<()> {
        self.reject_external_mutation(ino)?;
        let _operation = self.try_mutating_operation_admission()?;
        self.enforce_metadata_serving_lifecycle()?;
        self.enforce_metadata_mutation_authority(ino)?;
        let meta = self.sync_meta();
        meta.set_acl_rule(ino, principal, access_level)?;
        self.bump_acl_epoch();
        meta.request_eager_flush();
        Ok(())
    }

    /// Removes an ACL rule for an inode and principal.
    pub fn remove_acl_rule(&self, ino: Ino, principal: &str) -> VfsResult<()> {
        self.reject_external_mutation(ino)?;
        let _operation = self.try_mutating_operation_admission()?;
        self.enforce_metadata_serving_lifecycle()?;
        self.enforce_metadata_mutation_authority(ino)?;
        let meta = self.sync_meta();
        meta.remove_acl_rule(ino, principal)?;
        self.bump_acl_epoch();
        meta.request_eager_flush();
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::super::{DataStoreConfig, FileType, VfsConfig};
    use super::*;
    use std::sync::Arc;
    use studiofs_meta::schema::{CURRENT_FORMAT_VERSION, FormatInfo, MetadataConfig};
    use studiofs_meta::{InodeAttr, MetaFormat, MetaFsOps, MetaInodes, RedbMetaEngine};
    use tempfile::TempDir;
    use tokio::runtime::Runtime;

    fn test_format_info(volume_suffix: &str) -> FormatInfo {
        let volume_name = format!("acl-{volume_suffix}-{}", std::process::id());
        FormatInfo {
            format_version: CURRENT_FORMAT_VERSION,
            name: volume_name.clone(),
            uuid: format!("acl-uuid-{volume_suffix}"),
            endpoint: "http://127.0.0.1:9000".into(),
            bucket: "studiofs-test".into(),
            access_key: "test".into(),
            secret_key: "test".into(),
            region: "us-east-1".into(),
            data_prefix: format!("{volume_name}/objects/"),
            metadata: MetadataConfig::default(),
            encryption: studiofs_meta::EncryptionConfig::new(
                [0xA5; studiofs_meta::ENCRYPTION_KEY_LENGTH],
            ),
            block_size: 4 * 1024 * 1024,
        }
    }

    fn make_test_vfs(
        tmp: &TempDir,
        volume_suffix: &str,
        cfg: VfsConfig,
    ) -> (Arc<Runtime>, Arc<StudioVfs>, Arc<RedbMetaEngine>) {
        let (rt, vfs, meta) = make_unstarted_test_vfs(tmp, volume_suffix, cfg);
        let _guard = rt.enter();
        vfs.start().expect("start vfs background workers");
        (rt, vfs, meta)
    }

    fn make_unstarted_test_vfs(
        tmp: &TempDir,
        volume_suffix: &str,
        cfg: VfsConfig,
    ) -> (Arc<Runtime>, Arc<StudioVfs>, Arc<RedbMetaEngine>) {
        let db_path = tmp.path().join("meta.redb");
        let meta = Arc::new(RedbMetaEngine::open(&db_path).expect("open RedbMetaEngine"));
        meta.init_root(0, 0).expect("init root");

        let format_info = test_format_info(volume_suffix);
        meta.set_format_info(&format_info).expect("set format info");
        let data_config = DataStoreConfig::from(&format_info);

        let cache_dir = tmp.path().join("cache");
        let rt = Arc::new(Runtime::new().expect("runtime"));
        let _guard = rt.enter();
        let vfs = StudioVfs::new(
            meta.clone(),
            &data_config,
            cache_dir.to_str().expect("cache dir str"),
            64 * 1024 * 1024,
            32 * 1024 * 1024,
            cfg.try_into().expect("VFS config should validate"),
        )
        .expect("create vfs");
        (rt, vfs, meta)
    }

    #[test]
    fn effective_access_level_depth_limit_fails_closed() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) =
            make_test_vfs(&tmp, "depth-limit-fails-closed", VfsConfig::default());

        let mut parent = ROOT_INO;
        let mut deepest = ROOT_INO;
        for _ in 0..4097usize {
            let ino = meta.next_inode().expect("allocate inode");
            let attr = InodeAttr::new_dir(ino, parent, 1000, 1000, 0o755);
            meta.set_attr(&attr).expect("set attr for deep chain");
            parent = ino;
            deepest = ino;
        }

        assert_eq!(
            vfs.effective_access_level(deepest)
                .expect("compute effective access for deep inode"),
            AccessLevel::NoAccess
        );
    }

    fn assert_directory_denied(operation: impl FnOnce(&StudioVfs, Ino) -> VfsResult<()>) {
        let tmp = studiofs_test_support::workspace_target_tempdir("acl-directory-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "directory", VfsConfig::default());
        let _guard = rt.enter();
        let mkdir = |name: &[u8]| {
            meta.create_dir(ROOT_INO, name, 1000, 1000, 0o755)
                .unwrap()
                .ino
        };
        let protected = mkdir(b"protected");
        let writable = mkdir(b"writable");
        let other = mkdir(b"other");
        vfs.set_acl_rule(protected, "*", AccessLevel::ReadOnly)
            .unwrap();

        let result = operation(&vfs, other);
        let bindings = (
            vfs.lookup(ROOT_INO, b"protected"),
            vfs.lookup(ROOT_INO, b"writable"),
            vfs.lookup(ROOT_INO, b"renamed"),
            vfs.lookup(other, b"moved"),
        );
        rt.block_on(vfs.shutdown(std::time::Duration::from_secs(2)))
            .unwrap();
        assert!(
            matches!(result, Err(VfsError::Meta(MetaError::AccessDenied {
            ino, required: AccessLevel::ReadWrite, actual: AccessLevel::ReadOnly, ..
        })) if ino == protected),
            "{result:?}"
        );
        assert_eq!(bindings.0.unwrap().ino, protected);
        assert_eq!(bindings.1.unwrap().ino, writable);
        for absent in [bindings.2, bindings.3] {
            assert!(matches!(
                absent,
                Err(VfsError::Meta(MetaError::EntryNotFound { .. }))
            ));
        }
    }

    #[test]
    fn directory_namespace_rejects_read_only_removal() {
        assert_directory_denied(|vfs, _| vfs.rmdir(ROOT_INO, b"protected"));
    }

    #[test]
    fn directory_namespace_rejects_read_only_rename() {
        assert_directory_denied(|vfs, _| {
            vfs.rename(ROOT_INO, b"protected", ROOT_INO, b"renamed", false)
        });
    }

    #[test]
    fn directory_namespace_rejects_read_only_move() {
        assert_directory_denied(|vfs, other| {
            vfs.rename(ROOT_INO, b"protected", other, b"moved", true)
        });
    }

    #[test]
    fn directory_namespace_rejects_read_only_replacement() {
        assert_directory_denied(|vfs, _| {
            vfs.rename(ROOT_INO, b"writable", ROOT_INO, b"protected", true)
        });
    }

    #[test]
    fn directory_namespace_rejects_scratch_replacement_of_read_only_directory() {
        assert_directory_denied(|vfs, _| {
            let scratch = vfs
                .store_scratch_entry(
                    b"scratch",
                    InodeAttr::new_dir(0, ROOT_INO, 1000, 1000, 0o755),
                )
                .unwrap();
            let result = vfs.rename(ROOT_INO, b"scratch", ROOT_INO, b"protected", true);
            if result.is_err() {
                assert_eq!(vfs.lookup(ROOT_INO, b"scratch").unwrap().ino, scratch.ino);
            }
            result
        });
    }

    #[test]
    fn directory_namespace_preserves_inherited_and_parent_rights() {
        let tmp = studiofs_test_support::workspace_target_tempdir("acl-directory-rights-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(&tmp, "rights", VfsConfig::default());
        let _guard = rt.enter();
        let parent = meta
            .create_dir(ROOT_INO, b"parent", 1000, 1000, 0o755)
            .unwrap()
            .ino;
        let child = meta
            .create_dir(parent, b"child", 1000, 1000, 0o755)
            .unwrap()
            .ino;
        meta.create_dir(ROOT_INO, b"destination", 1000, 1000, 0o755)
            .unwrap();
        vfs.set_acl_rule(parent, "*", AccessLevel::ReadOnly)
            .unwrap();
        assert_eq!(
            vfs.effective_access_level(child).unwrap(),
            AccessLevel::ReadOnly
        );
        vfs.set_acl_rule(child, "*", AccessLevel::ReadWrite)
            .unwrap();
        assert!(
            matches!(vfs.rmdir(parent, b"child"), Err(VfsError::Meta(MetaError::AccessDenied { ino, .. })) if ino == parent)
        );
        assert!(
            matches!(vfs.rename(ROOT_INO, b"destination", parent, b"child", true), Err(VfsError::Meta(MetaError::AccessDenied { ino, .. })) if ino == parent)
        );
        vfs.remove_acl_rule(child, "*").unwrap();
        vfs.set_acl_rule(parent, "*", AccessLevel::ReadWrite)
            .unwrap();
        vfs.rename(parent, b"child", parent, b"renamed", false)
            .unwrap();
        vfs.rename(parent, b"renamed", ROOT_INO, b"destination", true)
            .unwrap();
        assert_eq!(vfs.lookup(ROOT_INO, b"destination").unwrap().ino, child);
        vfs.rmdir(ROOT_INO, b"destination").unwrap();
        rt.block_on(vfs.shutdown(std::time::Duration::from_secs(2)))
            .unwrap();
    }

    #[test]
    fn surviving_link_inherits_live_parent_acl_after_hint_removal() {
        let tmp = studiofs_test_support::workspace_target_tempdir("acl-link-");
        let (rt, vfs, _) = make_unstarted_test_vfs(&tmp, "link", VfsConfig::default());
        let _guard = rt.enter();
        let old = vfs.mkdir(ROOT_INO, b"old", 0, 0, 0o755).unwrap();
        let live = vfs.mkdir(ROOT_INO, b"live", 0, 0, 0o755).unwrap();
        let file = vfs.create(old.ino, b"file", 0, 0, 0o644).unwrap();
        // The first surviving binding is writable. It cannot override a
        // more restrictive parent of another link to the same inode.
        vfs.link(file.ino, ROOT_INO, b"other").unwrap();
        vfs.link(file.ino, live.ino, b"link").unwrap();
        vfs.unlink(old.ino, b"file").unwrap();
        vfs.rmdir(ROOT_INO, b"old").unwrap();

        vfs.set_acl_rule(live.ino, "*", AccessLevel::ReadOnly)
            .unwrap();
        assert_eq!(
            vfs.effective_access_level(file.ino).unwrap(),
            AccessLevel::ReadOnly
        );
        vfs.bump_acl_namespace_epoch();
        assert!(matches!(
            rt.block_on(vfs.enforce_access_async(file.ino, AccessLevel::ReadWrite)),
            Err(VfsError::Meta(MetaError::AccessDenied {
                actual: AccessLevel::ReadOnly,
                ..
            }))
        ));
        vfs.set_acl_rule(live.ino, "*", AccessLevel::NoAccess)
            .unwrap();
        assert_eq!(
            vfs.effective_access_level(file.ino).unwrap(),
            AccessLevel::NoAccess
        );
    }

    #[test]
    fn shared_file_access_follows_principal_across_creator_ids() {
        use super::super::OpenFlags;

        let tmp = studiofs_test_support::workspace_target_tempdir("acl-shared-");
        let (rt, vfs, meta) = make_unstarted_test_vfs(
            &tmp,
            "shared",
            VfsConfig {
                principal: "reviewer".into(),
                ..VfsConfig::default()
            },
        );
        let _guard = rt.enter();
        // Seed other creators' files directly in local metadata. This exercises
        // VFS open decisions, independent of native mount visibility.
        let dir = meta
            .create_dir(ROOT_INO, b"shared", 1000, 1000, 0o755)
            .unwrap();
        vfs.set_acl_rule(dir.ino, "reviewer", AccessLevel::ReadOnly)
            .unwrap();
        for (name, uid) in [(b"first".as_slice(), 1001), (b"second", 1002)] {
            let file = meta.create_file(dir.ino, name, uid, 1000, 0o600).unwrap();
            let ino = vfs.lookup(dir.ino, name).unwrap().ino;
            assert_eq!(ino, file.ino);
            let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
            rt.block_on(vfs.release_fh(fh)).unwrap();
            assert!(matches!(
                vfs.open_file(ino, OpenFlags::RDWR, false),
                Err(VfsError::Meta(MetaError::AccessDenied {
                    actual: AccessLevel::ReadOnly,
                    ..
                }))
            ));
            vfs.set_acl_rule(ino, "reviewer", AccessLevel::ReadWrite)
                .unwrap();
            let fh = vfs.open_file(ino, OpenFlags::RDWR, false).unwrap();
            rt.block_on(vfs.release_fh(fh)).unwrap();
        }
    }

    #[test]
    fn readdir_batch_inherits_parent_and_prefers_principal_over_wildcard() {
        let tmp = studiofs_test_support::workspace_target_tempdir("acl-list-");
        let (rt, vfs, _) = make_unstarted_test_vfs(
            &tmp,
            "batch",
            VfsConfig {
                principal: "alice".into(),
                readdir_attr_batch_max_inodes: 1,
                ..VfsConfig::default()
            },
        );
        let _guard = rt.enter();
        let dir = vfs.mkdir(ROOT_INO, b"dir", 1000, 1000, 0o755).unwrap().ino;
        let child = |name: &[u8]| vfs.mkdir(dir, name, 1000, 1000, 0o755).unwrap().ino;
        let inherited = child(b"a");
        let hidden = child(b"b");
        let explicit = child(b"c");
        vfs.set_acl_rule(hidden, "*", AccessLevel::NoAccess)
            .unwrap();
        vfs.set_acl_rule(explicit, "alice", AccessLevel::ReadWrite)
            .unwrap();
        vfs.set_acl_rule(explicit, "*", AccessLevel::NoAccess)
            .unwrap();
        vfs.set_acl_rule(dir, "*", AccessLevel::ReadOnly).unwrap();
        let entries = vfs.readdir(dir).unwrap();
        assert_eq!(
            entries.iter().map(|entry| entry.ino).collect::<Vec<_>>(),
            [inherited, explicit]
        );
        assert_eq!(
            vfs.effective_access_level_cached(inherited),
            Some(AccessLevel::ReadOnly)
        );
        assert_eq!(
            vfs.effective_access_level_cached(hidden),
            Some(AccessLevel::NoAccess)
        );
        assert_eq!(
            vfs.effective_access_level_cached(explicit),
            Some(AccessLevel::ReadWrite)
        );
    }

    #[test]
    fn effective_acl_cache_rejects_walk_crossing_rule_change() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = make_test_vfs(&tmp, "rule-change", VfsConfig::default());
        let _guard = rt.enter();
        let child = vfs
            .mkdir(ROOT_INO, b"child", 1000, 1000, 0o755)
            .unwrap()
            .ino;
        let writer = vfs.clone();
        BEFORE_ACL_INSERT.set(Some(Box::new(move || {
            writer
                .set_acl_rule(ROOT_INO, "*", AccessLevel::ReadOnly)
                .unwrap();
        })));
        assert_eq!(
            vfs.effective_access_level(child).unwrap(),
            AccessLevel::ReadWrite
        );
        assert!(matches!(
            vfs.enforce_access(child, AccessLevel::ReadWrite),
            Err(VfsError::Meta(MetaError::AccessDenied {
                actual: AccessLevel::ReadOnly,
                ..
            }))
        ));
    }

    #[test]
    fn effective_acl_cache_rejects_async_walk_crossing_rename() {
        use studiofs_meta::coherence::{InvalidationBatch, InvalidationIntent};

        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "rename", VfsConfig::default());
        let _guard = rt.enter();
        let child = vfs
            .mkdir(ROOT_INO, b"child", 1000, 1000, 0o755)
            .unwrap()
            .ino;
        let restricted = vfs
            .mkdir(ROOT_INO, b"restricted", 1000, 1000, 0o755)
            .unwrap()
            .ino;
        vfs.set_acl_rule(restricted, "*", AccessLevel::ReadOnly)
            .unwrap();
        let observer = vfs.clone();
        BEFORE_ACL_INSERT.set(Some(Box::new(move || {
            // Simulate a peer with permission to move the directory.
            meta.rename(ROOT_INO, b"child", restricted, b"child")
                .unwrap();
            observer.apply_semantic_invalidation_batch(InvalidationBatch {
                generation: 1,
                intents: vec![InvalidationIntent::Attributes { ino: child }],
            });
        })));
        rt.block_on(vfs.enforce_access_async(child, AccessLevel::ReadWrite))
            .unwrap();
        assert!(matches!(
            rt.block_on(vfs.enforce_access_async(child, AccessLevel::ReadWrite)),
            Err(VfsError::Meta(MetaError::AccessDenied {
                actual: AccessLevel::ReadOnly,
                ..
            }))
        ));
    }

    #[test]
    fn effective_acl_cache_rejects_stale_parent_on_coherence_loss() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, meta) = make_test_vfs(&tmp, "coherence-loss", VfsConfig::default());
        let _guard = rt.enter();
        let child = vfs
            .mkdir(ROOT_INO, b"child", 1000, 1000, 0o755)
            .unwrap()
            .ino;
        let restricted = vfs
            .mkdir(ROOT_INO, b"restricted", 1000, 1000, 0o755)
            .unwrap()
            .ino;
        vfs.set_acl_rule(restricted, "*", AccessLevel::ReadOnly)
            .unwrap();
        {
            let mut health = vfs.coherence_health.lock();
            health.note_sync_started();
            health.note_sync_success(Some(4), Some(4), true, 2);
        }
        assert_eq!(vfs.getattr_unchecked(child).unwrap().parent, ROOT_INO);
        meta.rename(ROOT_INO, b"child", restricted, b"child")
            .unwrap();
        assert!(vfs.state.namespace.attr_read_cache.lock().contains(child));
        let reader = vfs.clone();
        AFTER_ACL_NAMESPACE_BUMP.set(Some(Box::new(move || {
            // A reader starts as soon as the new ACL epoch is visible.
            reader.effective_access_level(child).unwrap();
        })));
        vfs.note_coherence_sync_failure();
        assert_eq!(
            vfs.effective_access_level(child).unwrap(),
            AccessLevel::ReadOnly
        );
        assert!(AFTER_ACL_NAMESPACE_BUMP.take().is_none());
    }

    #[test]
    fn effective_acl_cache_rejects_readdir_crossing_rule_change() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _) = make_unstarted_test_vfs(&tmp, "readdir", VfsConfig::default());
        let _guard = rt.enter();
        let dir = vfs.mkdir(ROOT_INO, b"dir", 1000, 1000, 0o755).unwrap().ino;
        let child = vfs.mkdir(dir, b"child", 1000, 1000, 0o755).unwrap().ino;
        let sibling = vfs.mkdir(dir, b"sibling", 1000, 1000, 0o755).unwrap().ino;
        // Warm the parent so the hook fires on the child cache update.
        assert_eq!(
            vfs.effective_access_level(dir).unwrap(),
            AccessLevel::ReadWrite
        );
        let writer = vfs.clone();
        BEFORE_ACL_INSERT.set(Some(Box::new(move || {
            writer
                .set_acl_rule(dir, "*", AccessLevel::ReadOnly)
                .unwrap();
        })));
        let entries = vfs.readdir(dir).unwrap();
        assert_eq!(entries.len(), 2);
        assert!(BEFORE_ACL_INSERT.take().is_none());
        for ino in [child, sibling] {
            assert!(entries.iter().any(|entry| entry.ino == ino));
            assert_eq!(vfs.effective_access_level_cached(ino), None);
            assert_eq!(
                vfs.effective_access_level(ino).unwrap(),
                AccessLevel::ReadOnly
            );
        }
    }

    #[test]
    fn readdir_batch_rejects_fills_crossing_either_acl_epoch() {
        let tmp = studiofs_test_support::workspace_target_tempdir("acl-list-");
        let (_rt, vfs, _) = make_unstarted_test_vfs(&tmp, "batch-epochs", VfsConfig::default());
        for bump in [
            StudioVfs::bump_acl_epoch,
            StudioVfs::bump_acl_namespace_epoch,
        ] {
            let observed = vfs.acl_epochs();
            bump(&vfs);
            vfs.cache_effective_access_levels([(42, AccessLevel::NoAccess)], vfs.acl_epochs());
            vfs.cache_effective_access_levels(
                [(42, AccessLevel::ReadWrite), (43, AccessLevel::ReadWrite)],
                observed,
            );
            assert_eq!(
                vfs.effective_access_level_cached(42),
                Some(AccessLevel::NoAccess)
            );
            assert_eq!(vfs.effective_access_level_cached(43), None);
        }
    }

    #[test]
    fn effective_acl_cache_rejects_ignored_async_walk_crossing_rule_change() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _) = make_test_vfs(&tmp, "ignored", VfsConfig::default());
        let _guard = rt.enter();
        let dir = vfs.mkdir(ROOT_INO, b"dir", 1000, 1000, 0o755).unwrap().ino;
        let ignored =
            vfs.create_ignored_entry(dir, b".DS_Store", 1000, 1000, 0o644, FileType::RegularFile);
        vfs.bump_acl_epoch();
        let writer = vfs.clone();
        BEFORE_ACL_INSERT.set(Some(Box::new(move || {
            writer
                .set_acl_rule(dir, "*", AccessLevel::ReadOnly)
                .unwrap();
        })));
        assert_eq!(
            rt.block_on(vfs.effective_access_level_for_ignored_async(ignored.ino))
                .unwrap(),
            AccessLevel::ReadWrite
        );
        assert_eq!(
            rt.block_on(vfs.effective_access_level_for_ignored_async(ignored.ino))
                .unwrap(),
            AccessLevel::ReadOnly
        );
    }

    #[test]
    fn effective_acl_cache_overflow_evicts_partially() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let cfg = VfsConfig {
            effective_acl_cache_capacity: 4,
            ..VfsConfig::default()
        };
        let (_rt, vfs, _meta) = make_test_vfs(&tmp, "partial-cache-eviction", cfg);

        for ino in 10..=14 {
            vfs.cache_effective_access_levels([(ino, AccessLevel::ReadOnly)], vfs.acl_epochs());
        }

        let cache = vfs.state.acl.effective_acl_cache.lock();
        assert!(
            cache.len() > 1 && cache.len() <= 4,
            "cache overflow should evict partially instead of clearing the whole cache"
        );
        assert!(
            cache.contains_key(&14),
            "newest entry should still be present after partial eviction"
        );
    }
}
