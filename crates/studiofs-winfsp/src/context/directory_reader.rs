//! Directory materialization shared by synchronous and blocking-pool callbacks.
use super::*;

impl StudioFsContext {
    pub(super) async fn populate_directory_async(
        &self,
        context: &StudioFileHandle,
    ) -> winfsp::Result<()> {
        // Bound first-page materialization before queueing on Tokio's shared
        // blocking pool. Cancellation must not free a running worker's slot.
        let slot = Arc::clone(&self.directory_slots)
            .acquire_owned()
            .await
            .map_err(|_| winfsp::FspError::from(STATUS_UNSUCCESSFUL))?;
        let reader = self.directory_reader();
        let ino = context.ino;
        let directory = Arc::clone(&context.dir_buffer);
        // A cancelled callback cannot release the shutdown barrier while a
        // blocking task still owns VFS state or a native directory lock.
        let task = self.async_callback_tracker.enter_task();
        self.rt
            .spawn_blocking(move || {
                let _task = task;
                let _slot = slot;
                let lock = directory.acquire(true, None)?;
                reader.populate(ino, &lock)
            })
            .await
            .map_err(|_| winfsp::FspError::from(STATUS_UNSUCCESSFUL))??;
        Ok(())
    }

    pub(super) fn directory_reader(&self) -> DirectoryReader {
        DirectoryReader {
            vfs: Arc::clone(&self.vfs),
            directory_snapshot_cache: Arc::clone(&self.directory_snapshot_cache),
        }
    }

    pub(super) fn populate_directory_buffer(
        &self,
        context: &StudioFileHandle,
        lock: &DirBufferLock<'_>,
    ) -> winfsp::Result<()> {
        self.directory_reader().populate(context.ino, lock)
    }
}

pub(super) struct DirectoryReader {
    vfs: Arc<StudioVfs>,
    directory_snapshot_cache: Arc<DirectorySnapshotCache>,
}

impl DirectoryReader {
    fn build_directory_snapshot(
        &self,
        ino: Ino,
        lock: &DirBufferLock<'_>,
    ) -> winfsp::Result<Option<DirectorySnapshot>> {
        trace!(
            target: "studiofs_winfsp::metadata_baseline::directory_buffer",
            "WinFSP directory buffer construction"
        );
        const DOT: &[u16] = &[b'.' as u16];
        const DOTDOT: &[u16] = &[b'.' as u16, b'.' as u16];

        let mut dot = CachedDirInfo::new();
        dot.set_name_raw(DOT)?;
        let attr = self.vfs.getattr(ino).map_err(vfs_to_winfsp_err)?;
        *dot.file_info_mut() = attr_to_file_info(&attr);

        let mut dotdot = CachedDirInfo::new();
        dotdot.set_name_raw(DOTDOT)?;
        *dotdot.file_info_mut() = attr_to_file_info(&attr);
        let mut dotdot = Some(dotdot);

        let entries = self
            .vfs
            .readdir_with_attrs(ino)
            .map_err(vfs_to_winfsp_err)?;
        let mut name_u16 = Vec::<u16>::new();
        let fixed_byte_size = DirectorySnapshot::fixed_byte_size(dotdot.is_some());
        let byte_budget = self.directory_snapshot_cache.byte_budget_if_enabled();
        let mut children: Vec<DirectorySnapshotChild> = Vec::new();
        let mut child_names = Vec::new();
        let mut snapshot_byte_size = fixed_byte_size;
        let mut dir_info = CachedDirInfo::new();
        let mut direct = byte_budget.is_none_or(|budget| fixed_byte_size > budget);

        if direct {
            lock.write(&mut dot)?;
            if let Some(dotdot) = dotdot.as_mut() {
                lock.write(dotdot)?;
            }
        }

        for entry_with_attr in &entries {
            let entry = &entry_with_attr.entry;
            if maybe_hide_platform_root_entry(ino, &entry.name) {
                continue;
            }
            encode_entry_name_utf16_lossy(&entry.name, &mut name_u16);
            if name_u16.len() > MAX_WINDOWS_COMPONENT_UTF16_UNITS {
                warn!(
                    ino,
                    entry_ino = entry.ino,
                    utf16_len = name_u16.len(),
                    max_utf16_len = MAX_WINDOWS_COMPONENT_UTF16_UNITS,
                    "read_directory skipping overlong entry name"
                );
                continue;
            }

            let fetched_attr;
            let child_attr = match &entry_with_attr.attr {
                Some(attr) => attr,
                None => match self.vfs.getattr(entry.ino) {
                    Ok(attr) => {
                        fetched_attr = attr;
                        &fetched_attr
                    }
                    Err(VfsError::Meta(MetaError::InodeNotFound(_))) => continue,
                    Err(error) => {
                        warn!(
                            entry = %String::from_utf8_lossy(&entry.name),
                            entry_ino = entry.ino,
                            error = %error,
                            "read_directory failed to load entry attr"
                        );
                        continue;
                    }
                },
            };
            let file_info = attr_to_file_info(child_attr);
            let child_entry_size = DirectorySnapshotChild::accounted_bytes(1, name_u16.len());

            if !direct
                && byte_budget.is_some_and(|budget| {
                    snapshot_byte_size.saturating_add(child_entry_size) > budget
                })
            {
                lock.write(&mut dot)?;
                if let Some(dotdot) = dotdot.as_mut() {
                    lock.write(dotdot)?;
                }
                for child in children.drain(..) {
                    if let Err(error) = child.write_to(&child_names, &mut dir_info, lock) {
                        warn!(
                            ino,
                            error = ?error,
                            "DirBuffer write failed while falling back from directory snapshot"
                        );
                        return Err(error);
                    }
                }
                children = Vec::new();
                child_names = Vec::new();
                direct = true;
            }

            if direct {
                if prepare_directory_entry(&mut dir_info, name_u16.as_slice(), file_info).is_err() {
                    let display_name = String::from_utf8_lossy(&entry.name);
                    warn!(
                        "failed to set name for entry '{}': bytes={} utf16_len={}",
                        display_name,
                        entry.name.len(),
                        name_u16.len()
                    );
                    continue;
                }
                if let Err(error) = lock.write(&mut dir_info) {
                    warn!(
                        ino,
                        error = ?error,
                        "DirBuffer write failed while populating directory directly"
                    );
                    return Err(error);
                }
            } else {
                children.push(DirectorySnapshotChild::new(
                    &mut child_names,
                    name_u16.as_slice(),
                    file_info,
                ));
                snapshot_byte_size = snapshot_byte_size.saturating_add(child_entry_size);
            }
        }

        if direct {
            return Ok(None);
        }

        children.shrink_to_fit();
        child_names.shrink_to_fit();
        Ok(Some(DirectorySnapshot::new(
            dot.file_info_mut().clone(),
            dotdot.as_mut().map(|entry| entry.file_info_mut().clone()),
            children,
            child_names,
        )))
    }

    pub(super) fn populate(&self, ino: Ino, lock: &DirBufferLock<'_>) -> winfsp::Result<()> {
        // Provider changes do not advance the local namespace observation.
        // Keep offsets in this DirBuffer, but rebuild on the next enumeration.
        if self.vfs.should_bypass_bridge_entry_cache(ino) {
            if let Some(snapshot) = self.build_directory_snapshot(ino, lock)? {
                snapshot.write_to(lock)?;
            }
            return Ok(());
        }
        let observation = self
            .vfs
            .directory_enumeration_observation(ino)
            .map_err(vfs_to_winfsp_err)?;
        let key = DirectorySnapshotCacheKey::new(ino);
        let snapshot = match self.directory_snapshot_cache.lookup(&key, observation) {
            Some(snapshot) => snapshot,
            None => {
                let Some(snapshot) = self.build_directory_snapshot(ino, lock)? else {
                    return Ok(());
                };
                let snapshot = Arc::new(snapshot);
                let current_observation = self
                    .vfs
                    .directory_enumeration_observation(ino)
                    .map_err(vfs_to_winfsp_err)?;
                if current_observation == observation {
                    let _ =
                        self.directory_snapshot_cache
                            .insert(key, observation, snapshot.clone());
                } else {
                    self.directory_snapshot_cache.note_stale_build();
                }
                snapshot
            }
        };

        debug!(ino, count = snapshot.children_len(), "read_directory");
        if let Err(error) = snapshot.write_to(lock) {
            warn!(
                ino,
                error = ?error,
                "DirBuffer write failed while replaying directory snapshot"
            );
            return Err(error);
        }
        Ok(())
    }
}
