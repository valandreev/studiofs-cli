use super::workers::KernelInvalidationFlush;
use super::{
    AccessLevel, DeferredInodeGateEntry, DirtyAttrPersistPolicy, ExplicitFlushOutcome,
    FileSessionOperation, FileType, FsyncOutcome, HandleReleaseContext, Ino, InodeAttr,
    LastHandleReleaseAction, LocalSyncBarrierOutcome, LocalSyncPolicy, MetaError, MetaUploadState,
    OpenFile, PrefetchedWriterStackObjectIds, ReleaseFhOutcome, StickyErrorPolicy, StudioVfs,
    VfsResult,
};
use bytes::Bytes;
use futures::FutureExt;
use std::collections::{BTreeSet, HashMap};
use std::sync::Arc;
use tracing::{debug, info, warn};

use crate::runtime::run_meta;
use crate::utils::now_unix_millis;
use crate::{VfsError, VfsMeta};

use std::time::{Duration, Instant};
use studiofs_meta::types::block_index_from_offset;

const MAX_FLUSH_QUIESCE_PASSES: usize = 8;

pub(super) enum VfsWritePayload<'a> {
    Borrowed(&'a [u8]),
    Owned(Bytes),
}

impl VfsWritePayload<'_> {
    fn len(&self) -> usize {
        match self {
            Self::Borrowed(data) => data.len(),
            Self::Owned(data) => data.len(),
        }
    }

    pub(super) fn is_empty(&self) -> bool {
        self.len() == 0
    }

    fn as_slice(&self) -> &[u8] {
        match self {
            Self::Borrowed(data) => data,
            Self::Owned(data) => data,
        }
    }
}

#[derive(Debug, Eq, PartialEq)]
pub(super) enum DeferredMaterializationPassOutcome {
    Idle,
    Reschedule,
    Interrupted,
    Completed { allow_reschedule: bool },
}

async fn wait_linger_or_reschedule(
    entry: &DeferredInodeGateEntry,
) -> DeferredMaterializationPassOutcome {
    if entry
        .wait_linger_or_interrupt(Duration::from_millis(
            super::DEFERRED_MATERIALIZATION_LINGER_WAIT_MS,
        ))
        .await
    {
        DeferredMaterializationPassOutcome::Interrupted
    } else {
        DeferredMaterializationPassOutcome::Reschedule
    }
}

pub(super) fn merge_write_dirty_attr(attr: &mut InodeAttr, base_attr: &InodeAttr) {
    if attr.content_epoch < base_attr.content_epoch {
        *attr = base_attr.clone();
    } else if attr.content_epoch == base_attr.content_epoch
        && base_attr.upload_state != MetaUploadState::Ready
    {
        attr.upload_state = base_attr.upload_state;
    }
}

impl StudioVfs {
    async fn flush_metadata_barrier(&self) -> VfsResult<()> {
        self.drain_deferred_namespace_metadata_for_barrier().await?;
        let meta = self.meta.clone();
        run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
            engine.flush_local_metadata()
        })
        .await
    }

    pub(super) async fn sync_metadata_barrier(&self) -> VfsResult<()> {
        #[cfg(test)]
        self.state
            .metrics
            .metadata_sync_barrier_calls
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        self.drain_deferred_namespace_metadata_for_barrier().await?;
        self.wait_for_volatile_overlay_batches().await?;
        let meta = self.meta.clone();
        run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
            engine.sync_local_metadata()
        })
        .await?;
        self.ensure_volatile_overlay_metadata_healthy()
    }

    /// Spawn a background task that replays landing-zone segments left from a previous run.
    ///
    /// This is used during startup to recover data that was durably written locally but not
    /// yet integrated into the normal dirty/memory materialization pipeline.
    pub(super) fn spawn_landing_zone_recovery_worker(self: &Arc<Self>) {
        let vfs = self.clone();
        self.track_background_task(tokio::spawn(async move {
            if let Err(error) = vfs.recover_landing_zone_for_startup().await {
                warn!(error = %error, "landing-zone startup recovery failed");
            }
        }));
    }

    pub(super) async fn recover_landing_zone_for_startup(&self) -> VfsResult<()> {
        let _recovery_gate = self.landing_zone_recovery_gate.lock().await;
        let recovered = self
            .landing_zone
            .recover_with_data()
            .map_err(VfsError::Io)?;

        let mut remaining_segments = HashMap::with_capacity(recovered.len());
        for item in &recovered {
            *remaining_segments.entry(item.segment.ino).or_insert(0usize) += 1;
        }

        let mut replayed_inodes = BTreeSet::new();
        for (replayed_segments, item) in recovered.into_iter().enumerate() {
            let ino = item.segment.ino;
            if let Err(replay_error) = self
                .replay_landing_zone_segment(replayed_segments, &item)
                .await
            {
                return match self.landing_zone.clear_inodes(&replayed_inodes) {
                    Ok(()) => Err(replay_error),
                    Err(retire_error) => {
                        warn!(
                            replay_error = %replay_error,
                            retire_error = %retire_error,
                            "failed to retire completed inodes after landing-zone replay error"
                        );
                        Err(VfsError::Other(format!(
                            "landing-zone replay failed: {replay_error}; failed to retire completed inodes: {retire_error}"
                        )))
                    }
                };
            }

            let remaining = remaining_segments
                .get_mut(&ino)
                .expect("every recovered segment has a remaining count");
            *remaining -= 1;
            if *remaining == 0 {
                replayed_inodes.insert(ino);
            }
        }
        self.landing_zone
            .clear_inodes(&replayed_inodes)
            .map_err(VfsError::Io)?;
        Ok(())
    }

    async fn replay_landing_zone_segment(
        &self,
        _replayed_segments: usize,
        item: &crate::landing_zone::LandingRecoverySegment,
    ) -> VfsResult<()> {
        #[cfg(test)]
        self.fail_landing_zone_replay_for_test(_replayed_segments)?;

        self.write_with_local_sync_policy_inner(
            item.segment.ino,
            item.segment.offset,
            &item.data,
            LocalSyncPolicy::Strict,
        )
        .await
        .map(|_| ())
    }

    #[cfg(test)]
    pub(super) fn arm_fail_next_inline_dirty_attr_persist_for_test(&self) {
        self.fail_next_inline_dirty_attr_persist
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn arm_fail_next_deferred_materialization_prefetch_for_test(&self) {
        self.fail_next_deferred_materialization_prefetch
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    pub(super) fn arm_supersede_window_hook_for_test(&self, hook: impl FnOnce() + Send + 'static) {
        *self.supersede_window_hook.lock() = Some(Box::new(hook));
    }

    #[cfg(test)]
    pub(super) fn run_supersede_window_hook_for_test(&self) {
        let hook = self.supersede_window_hook.lock().take();
        if let Some(hook) = hook {
            hook();
        }
    }

    #[cfg(test)]
    pub(super) fn arm_fail_landing_zone_replay_after_for_test(&self, replayed_segments: usize) {
        self.fail_landing_zone_replay_after
            .store(replayed_segments, std::sync::atomic::Ordering::Relaxed);
    }

    #[cfg(test)]
    fn fail_inline_dirty_attr_persist_for_test(&self) -> VfsResult<()> {
        if self
            .fail_next_inline_dirty_attr_persist
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            Err(super::VfsError::Other(
                "simulated inline dirty attr persist failure".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    #[cfg(not(test))]
    fn fail_inline_dirty_attr_persist_for_test(&self) -> VfsResult<()> {
        Ok(())
    }

    #[cfg(test)]
    fn fail_landing_zone_replay_for_test(&self, replayed_segments: usize) -> VfsResult<()> {
        if self
            .fail_landing_zone_replay_after
            .load(std::sync::atomic::Ordering::Relaxed)
            == replayed_segments
        {
            self.fail_landing_zone_replay_after
                .store(usize::MAX, std::sync::atomic::Ordering::Relaxed);
            Err(super::VfsError::Other(
                "simulated landing-zone replay failure".to_string(),
            ))
        } else {
            Ok(())
        }
    }

    fn suppress_deleted_inode_materialization_error(
        &self,
        ino: Ino,
        error: &super::VfsError,
    ) -> bool {
        if !matches!(
            error,
            super::VfsError::Meta(studiofs_meta::MetaError::InodeNotFound(_))
        ) {
            return false;
        }
        if self.handle_table.open_count(ino) != 0 {
            return false;
        }
        self.state.writer_stack.clear_inode(ino);
        self.state.namespace.dirty_attrs.lock().remove(&ino);
        true
    }

    fn should_continue_deferred_materialization(&self, ino: Ino) -> bool {
        self.state
            .writer_stack
            .completed_block_count_for_inode(ino)
            .is_ok_and(|count| count > 0)
    }

    fn should_linger_deferred_materialization(&self, ino: Ino) -> bool {
        if self.shutdown_requested() {
            return false;
        }
        if self.handle_table.open_count(ino) == 0 {
            return false;
        }
        self.should_continue_deferred_materialization(ino)
    }

    fn should_linger_deferred_tail_materialization(&self, ino: Ino) -> bool {
        !self.shutdown_requested()
            && self.handle_table.write_open_count(ino) > 0
            && self.state.writer_stack.dirty_bytes_for_inode(ino) > 0
    }

    fn should_linger_clean_deferred_materialization(&self, ino: Ino) -> bool {
        !self.shutdown_requested() && self.handle_table.write_open_count(ino) > 0
    }

    pub(super) fn deferred_materialization_linger_duration() -> Duration {
        Duration::from_millis(
            super::DEFERRED_MATERIALIZATION_LINGER_WAIT_MS
                * super::DEFERRED_MATERIALIZATION_LINGER_MAX_RETRIES as u64,
        )
    }

    pub(super) async fn wait_for_deferred_materialization_inflight(&self, ino: Ino) {
        self.state
            .deferred_materialize_inflight
            .wait_interrupting(ino)
            .await;
        self.state
            .deferred_materialize_reschedule_needed
            .lock()
            .remove(&ino);
    }

    /// Swaps a write's `Write` permit for an `Fsync` permit before the
    /// write-path durability pass.
    ///
    /// The deferred materializer must be joined outside the write's session: a
    /// release or flush can hold the materialize gate while it queues on the
    /// session gate, and a materializer registered after it parks on that
    /// materialize gate. Joining that materializer while holding the session
    /// gate never returns. The `Fsync` permit then keeps later materializers
    /// out of the strict pass, like the flush and fsync barriers.
    ///
    /// A materializer registered after the join, for example by the periodic
    /// worker that sees the bytes this write just recorded, can still win the
    /// materialize gate. Interrupt its linger so the strict write waits only
    /// for its drain.
    async fn enter_write_path_durability_session(
        &self,
        ino: Ino,
        session: &mut Option<super::file_session::FileSessionPermit>,
    ) {
        drop(session.take());
        self.wait_for_deferred_materialization_inflight(ino).await;
        let materialize_interrupt = self
            .state
            .deferred_materialize_inflight
            .request_interrupt(ino);
        *session = Some(
            self.state
                .file_session
                .enter_op(ino, FileSessionOperation::Fsync)
                .await,
        );
        drop(materialize_interrupt);
    }

    pub(super) async fn wait_for_deferred_release_inflight(&self, ino: Ino) {
        self.state.deferred_release_inflight.wait(ino).await;
    }

    pub(super) fn register_deferred_release_barrier(
        &self,
        ino: Ino,
    ) -> (DeferredInodeGateEntry, tokio::sync::OwnedSemaphorePermit) {
        let replaced = self.state.deferred_release_inflight.contains(ino);
        let (entry, guard) = self.state.deferred_release_inflight.replace(ino);
        if replaced {
            debug!(
                ino,
                "replaced in-flight deferred last-handle release barrier"
            );
        }
        (entry, guard)
    }

    fn observe_sustained_write_admission(
        &self,
        fh: u64,
        ino: Ino,
        offset: u64,
        len: usize,
    ) -> bool {
        if len == 0 {
            return false;
        }
        let dirty_bytes_after_write = self
            .state
            .writer_stack
            .dirty_bytes_for_inode(ino)
            .saturating_add(len);
        let mut streams = self.state.sustained_write_streams.lock();
        if !self.handle_table.is_valid_writer_for_inode(fh, ino) {
            if self.handle_table.write_open_count(ino) == 0 {
                streams.remove(&ino);
            }
            return false;
        }
        streams.entry(ino).or_default().observe(
            now_unix_millis(),
            offset,
            len,
            self.write_eager_flush_drain_chunk_bytes,
            dirty_bytes_after_write,
        )
    }

    pub(super) fn maybe_pre_drain_sustained_write_buffer(
        self: &Arc<Self>,
        fh: u64,
        ino: Ino,
        offset: u64,
        len: usize,
        local_sync_policy: LocalSyncPolicy,
    ) {
        if !local_sync_policy.is_opportunistic() || len == 0 {
            return;
        }
        if !self.observe_sustained_write_admission(fh, ino, offset, len) {
            return;
        }
        // Sustained-stream detection is a pre-drain signal only. Adaptive
        // admission already owns pacing from measured pressure and drain rate;
        // adding a second time-based sleep here produces periodic callback stalls.
        self.spawn_deferred_materialization_if_needed(ino);
    }

    fn record_deferred_write_hard_backpressure(&self) {
        self.state
            .local_dirty
            .hard_backpressure_events
            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    }

    /// Spawn a background deferred-materialization task for `ino` when needed.
    ///
    /// Deferred materialization drains buffered writer-stack data into the local dirty-state
    /// persistence path in the background, while the inode still has open handles.
    pub(super) fn spawn_deferred_materialization_if_needed(self: &Arc<Self>, ino: Ino) {
        let runtime = tokio::runtime::Handle::current();
        self.spawn_deferred_materialization_if_needed_on(ino, &runtime);
    }

    pub(super) fn spawn_deferred_materialization_if_needed_on(
        self: &Arc<Self>,
        ino: Ino,
        runtime: &tokio::runtime::Handle,
    ) {
        if self.disable_background_slab_flush {
            return;
        }
        if self.shutdown_requested() {
            return;
        }

        let Some((entry, guard)) = self
            .state
            .deferred_materialize_inflight
            .try_register_or_update_occupied(ino, || {
                if self.state.writer_stack.dirty_bytes_for_inode(ino) > 0 {
                    self.state
                        .deferred_materialize_reschedule_needed
                        .lock()
                        .insert(ino);
                }
            })
        else {
            return;
        };
        self.start_deferred_materialization_task(entry, guard, runtime);
    }

    pub(super) async fn run_deferred_materialization_pass(
        &self,
        entry: &DeferredInodeGateEntry,
        no_progress_retries: &mut usize,
    ) -> DeferredMaterializationPassOutcome {
        let ino = entry.ino;
        let dirty_before = self.state.writer_stack.dirty_bytes_for_inode(ino);
        let total_before = self.total_pending_write_buffer_bytes();
        if dirty_before == 0 {
            if self.inode_has_local_dirty_state(ino) {
                return DeferredMaterializationPassOutcome::Idle;
            }
            if *no_progress_retries < super::DEFERRED_MATERIALIZATION_LINGER_MAX_RETRIES
                && self.should_linger_clean_deferred_materialization(ino)
            {
                *no_progress_retries += 1;
                return wait_linger_or_reschedule(entry).await;
            }
            return DeferredMaterializationPassOutcome::Idle;
        }

        if let Err(error) = self
            .prefetch_writer_stack_object_ids_for_completed_blocks(ino)
            .await
        {
            if !self.suppress_deleted_inode_materialization_error(ino, &error) {
                warn!(
                    ino,
                    error = %error,
                    "deferred writer-stack object id prefetch failed; will retry at next strict barrier"
                );
            }
            return DeferredMaterializationPassOutcome::Completed {
                allow_reschedule: false,
            };
        }

        let materialize_writer_stack_started = Instant::now();
        let writer_stack_materialized_bytes = match self
            .materialize_writer_stack_completed_blocks_for_inode(ino)
            .await
        {
            Ok(materialized_bytes) => materialized_bytes,
            Err(e) => {
                if !self.suppress_deleted_inode_materialization_error(ino, &e) {
                    warn!(
                        ino,
                        error = %e,
                        "deferred writer-stack materialization failed; will retry at next strict barrier"
                    );
                }
                return DeferredMaterializationPassOutcome::Completed {
                    allow_reschedule: false,
                };
            }
        };
        self.record_vfs_write_materialize_completed(materialize_writer_stack_started.elapsed());

        let materialize_for_limits_started = Instant::now();
        let limits_materialized = match self
            .materialize_writer_stack_completed_blocks_for_limits(ino)
            .await
        {
            Ok(materialized) => materialized > 0,
            Err(e) => {
                if !self.suppress_deleted_inode_materialization_error(ino, &e) {
                    warn!(
                        ino,
                        error = %e,
                        "deferred writer-stack budget materialization failed; will retry at next strict barrier"
                    );
                }
                return DeferredMaterializationPassOutcome::Completed {
                    allow_reschedule: false,
                };
            }
        };
        self.record_vfs_write_materialize_for_limits(materialize_for_limits_started.elapsed());

        let dirty_after = self.state.writer_stack.dirty_bytes_for_inode(ino);
        let total_after = self.total_pending_write_buffer_bytes();
        let completed_blocks_remain = self.should_continue_deferred_materialization(ino);
        let made_progress = writer_stack_materialized_bytes > 0
            || limits_materialized
            || dirty_after < dirty_before
            || total_after < total_before;

        if dirty_after > 0
            && !completed_blocks_remain
            && !self.should_linger_deferred_tail_materialization(ino)
        {
            let closed_writer_materialized = match self
                .materialize_writer_stack_for_inode(ino)
                .await
            {
                Ok(materialized_bytes) => materialized_bytes,
                Err(e) => {
                    if !self.suppress_deleted_inode_materialization_error(ino, &e) {
                        warn!(
                            ino,
                            error = %e,
                            "deferred writer-stack materialization after writer close failed; strict barrier will retry"
                        );
                    }
                    return DeferredMaterializationPassOutcome::Completed {
                        allow_reschedule: false,
                    };
                }
            };
            if closed_writer_materialized > 0 {
                tokio::task::yield_now().await;
                return DeferredMaterializationPassOutcome::Reschedule;
            }
        }

        if dirty_after > 0
            && !completed_blocks_remain
            && self.should_linger_deferred_tail_materialization(ino)
        {
            if *no_progress_retries >= super::DEFERRED_MATERIALIZATION_LINGER_MAX_RETRIES {
                let idle_tail_started = Instant::now();
                let idle_tail_materialized = match self
                    .materialize_writer_stack_idle_tail_for_inode(
                        ino,
                        Self::deferred_materialization_linger_duration(),
                    )
                    .await
                {
                    Ok(materialized_bytes) => materialized_bytes,
                    Err(e) => {
                        if !self.suppress_deleted_inode_materialization_error(ino, &e) {
                            warn!(
                                ino,
                                error = %e,
                                "deferred writer-stack idle-tail materialization failed; will retry at next strict barrier"
                            );
                        }
                        return DeferredMaterializationPassOutcome::Completed {
                            allow_reschedule: false,
                        };
                    }
                };
                self.record_vfs_write_materialize_completed(idle_tail_started.elapsed());
                if idle_tail_materialized > 0 {
                    *no_progress_retries = 0;
                    // Commit metadata and queue uploads before materializing another batch.
                    return DeferredMaterializationPassOutcome::Completed {
                        allow_reschedule: true,
                    };
                }
            }

            *no_progress_retries = no_progress_retries
                .saturating_add(1)
                .min(super::DEFERRED_MATERIALIZATION_LINGER_MAX_RETRIES);
            return wait_linger_or_reschedule(entry).await;
        }

        if made_progress {
            *no_progress_retries = 0;
        } else if *no_progress_retries < super::DEFERRED_MATERIALIZATION_LINGER_MAX_RETRIES
            && self.should_linger_deferred_materialization(ino)
        {
            *no_progress_retries += 1;
            return wait_linger_or_reschedule(entry).await;
        }

        if !made_progress || !completed_blocks_remain {
            return DeferredMaterializationPassOutcome::Completed {
                allow_reschedule: true,
            };
        }
        tokio::task::yield_now().await;
        DeferredMaterializationPassOutcome::Reschedule
    }

    fn start_deferred_materialization_task(
        self: &Arc<Self>,
        entry: DeferredInodeGateEntry,
        guard: tokio::sync::OwnedSemaphorePermit,
        runtime: &tokio::runtime::Handle,
    ) {
        let vfs = Arc::clone(self);
        self.track_background_task(runtime.spawn(async move {
            let _guard = guard;
            let ino = entry.ino;
            // Local-dirty drains mutate the inode's pending payload/slice
            // state and commit an overlay snapshot. Serialize this task with
            // the periodic local-dirty worker through the same per-inode
            // materialization gate; otherwise both workers can snapshot the
            // same state before either one retires it.
            let session = vfs
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Materialize)
                .await;
            let mut no_progress_retries = 0usize;
            let (mut allow_reschedule_on_exit, linger_interrupted) = loop {
                match vfs
                    .run_deferred_materialization_pass(&entry, &mut no_progress_retries)
                    .await
                {
                    DeferredMaterializationPassOutcome::Reschedule => continue,
                    DeferredMaterializationPassOutcome::Idle => break (true, false),
                    DeferredMaterializationPassOutcome::Interrupted => {
                        #[cfg(test)]
                        vfs.state
                            .metrics
                            .deferred_materialize_linger_interrupts
                            .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        break (true, true);
                    }
                    DeferredMaterializationPassOutcome::Completed { allow_reschedule } => {
                        break (allow_reschedule, false);
                    }
                }
            };

            if linger_interrupted && vfs.state.writer_stack.dirty_bytes_for_inode(ino) > 0 {
                let interrupted_materialize_started = Instant::now();
                match vfs.materialize_writer_stack_for_inode(ino).await {
                    Ok(_) => vfs.record_vfs_write_materialize_completed(
                        interrupted_materialize_started.elapsed(),
                    ),
                    Err(error) => {
                        allow_reschedule_on_exit = false;
                        if !vfs.suppress_deleted_inode_materialization_error(ino, &error) {
                            warn!(
                                ino,
                                error = %error,
                                "interrupted deferred writer-stack materialization failed; strict barrier will retry"
                            );
                        }
                    }
                }
            }

            if vfs.inode_has_local_dirty_state(ino)
                && let Err(error) = vfs
                    .flush_local_dirty_state_background(ino, LocalSyncPolicy::Opportunistic)
                    .await
            {
                allow_reschedule_on_exit = false;
                if !vfs.suppress_deleted_inode_materialization_error(ino, &error) {
                    warn!(
                        ino,
                        error = %error,
                        "deferred local metadata drain failed; will retry at next strict barrier"
                    );
                }
            }

            drop(session);
            vfs.state.file_session.gc_if_idle(ino);
            vfs.finish_deferred_materialization_task(entry, allow_reschedule_on_exit);
        }));
    }

    /// Finish bookkeeping for a deferred-materialization task for `ino`.
    ///
    /// Clears the in-flight marker and optionally re-schedules work if additional dirty bytes
    /// were observed while the task was running.
    pub(super) fn finish_deferred_materialization_task(
        self: &Arc<Self>,
        entry: DeferredInodeGateEntry,
        allow_reschedule: bool,
    ) {
        let ino = entry.ino;
        let next_task = self
            .state
            .deferred_materialize_inflight
            .replace_if_current_or_remove(&entry, || {
                let reschedule_needed = self
                    .state
                    .deferred_materialize_reschedule_needed
                    .lock()
                    .remove(&ino);
                allow_reschedule
                    && reschedule_needed
                    && !self.shutdown_requested()
                    && self.state.writer_stack.dirty_bytes_for_inode(ino) > 0
            });
        let Some((next_entry, next_guard)) = next_task else {
            // A refresh triggered by close or flush can skip the rule file
            // while this entry is in flight. A clean release won't signal again.
            self.ignore_rules.note_local_barrier(ino);
            return;
        };
        let runtime = tokio::runtime::Handle::current();
        self.start_deferred_materialization_task(next_entry, next_guard, &runtime);
    }

    /// Release a file handle.
    ///
    /// If the inode was unlinked while this handle was open (orphan) and this
    /// was the last open handle, perform the deferred deletion now.
    ///
    /// This is also the last-handle local-state drain point. If a writable
    /// handle reaches release with dirty payloads or attrs still pending,
    /// `release_fh` must push that state through the current local
    /// payload/metadata pipeline before the handle disappears so later opens,
    /// open-unlink cleanup, and sticky-error reporting all see a coherent
    /// inode. In durable mode this remains a strict local-durability barrier;
    /// in fast mode it only guarantees that local unpublished state is
    /// materialized, not that payload bytes have crossed a crash-safe sync
    /// boundary. Clean last-handle closes still enter the file-session gate so
    /// release cannot report close completion while another operation is still
    /// active for the inode.
    pub async fn release_fh(&self, fh: u64) -> VfsResult<()> {
        self.release_fh_with_outcome(fh).await.map(|_| ())
    }

    /// Whether the inode still has local writes or a deferred materialization that a
    /// last-handle release must drain before its attributes are trusted.
    pub(super) fn inode_has_pending_local_state(&self, ino: Ino) -> bool {
        self.inode_has_local_dirty_state(ino)
            || self.state.deferred_materialize_inflight.contains(ino)
    }

    fn close_handle_for_release<F>(
        &self,
        fh: u64,
        before_handle_close: F,
    ) -> Option<(HandleReleaseContext, super::handle_table::LastRelease)>
    where
        F: FnOnce(&OpenFile, u32),
    {
        let Some((open_file, remaining, remaining_write, release)) =
            self.handle_table.close_with(fh, |open_file, remaining| {
                if super::byos::contains(open_file.ino) {
                    return;
                }
                self.state.writer_stack.mark_closed(open_file.fh);
                before_handle_close(open_file, remaining);
            })
        else {
            debug!("release_fh: unknown fh={}", fh);
            return None;
        };
        if super::byos::contains(open_file.ino) {
            return None;
        }
        self.ignore_rules
            .forget_cleaned_up_writer(open_file.ino, fh);
        if open_file.flags.allows_write() && remaining_write == 0 {
            // The close snapshot skips the tracker while a writer remains.
            // Recheck because a writer may reopen before this lock is acquired;
            // its first-writer transition clears the old streak under this lock.
            let mut streams = self.state.sustained_write_streams.lock();
            if self.handle_table.write_open_count(open_file.ino) == 0 {
                streams.remove(&open_file.ino);
            }
            drop(streams);
            self.ignore_rules.note_last_write_close(open_file.ino);
        }
        let (os_cache_writer_lease, os_cache_foreground_read_lease) =
            open_file.take_os_cache_release_lifetimes();
        let ino = open_file.ino;
        let stream_id = open_file.stream_id();
        if open_file.active_open_overlay {
            self.sync_meta().note_inactive_open_inode(ino);
        }
        self.state
            .read
            .decrement_active_access_class(open_file.current_access_class());
        debug!("release_fh fh={} ino={} remaining={}", fh, ino, remaining);
        self.state.file_session.note_close_handle(ino, remaining);
        self.sync_meta().note_open_handle(ino, false);
        self.barriers.cleanup.notify_waiters();
        self.clear_access_tracking_for_stream(ino, stream_id);
        self.debug_pending_inode_state(ino, "release_handle_closed");
        let Some(release) = release else {
            drop(os_cache_writer_lease);
            drop(os_cache_foreground_read_lease);
            return None;
        };
        let invalidate_kernel_attrs = self.inode_has_pending_local_state(ino);
        self.debug_pending_inode_state(ino, "release_last_handle");
        Some((
            HandleReleaseContext {
                open_file,
                ino,
                invalidate_kernel_attrs,
                os_cache_writer_lease,
                os_cache_foreground_read_lease,
            },
            release,
        ))
    }

    pub(super) async fn cleanup_orphan_on_last_handle_close(
        &self,
        ino: Ino,
    ) -> VfsResult<ReleaseFhOutcome> {
        if self.release_ignored_entry(ino) {
            return Ok(ReleaseFhOutcome {
                closed_last_handle: true,
                flushed_local_dirty_state: false,
            });
        }
        if self.is_scratch_inode(ino)? {
            let freed_objects = run_meta(self.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
                engine.finalize_orphan_scratch_inode(ino)
            })
            .await?;
            self.cleanup_scratch_inode_runtime_and_payloads(ino, freed_objects)
                .await;
            return Ok(ReleaseFhOutcome {
                closed_last_handle: true,
                flushed_local_dirty_state: false,
            });
        }
        struct OpenHandleRegistrationGuard {
            meta: Arc<dyn crate::runtime::VfsMeta>,
            ino: Ino,
        }
        impl OpenHandleRegistrationGuard {
            fn register(meta: Arc<dyn crate::runtime::VfsMeta>, ino: Ino) -> Self {
                meta.note_open_handle(ino, true);
                Self { meta, ino }
            }
        }
        impl Drop for OpenHandleRegistrationGuard {
            fn drop(&mut self) {
                self.meta.note_open_handle(self.ino, false);
            }
        }
        // Last handle closed on an unlinked file — final cleanup
        debug!("orphan cleanup: ino={} (last fd closed)", ino);
        // Stay registered as open until a deferred barrier is durable: the PG
        // lifecycle sweep rechecks this registry in the same metadata critical
        // section as its finalize, so it cannot remove the inode under the
        // barrier and let the overlay flush recreate it.
        let _open_handle_guard = OpenHandleRegistrationGuard::register(self.sync_meta(), ino);
        self.finalize_orphan_on_last_handle_close(ino).await
    }

    async fn finalize_orphan_on_last_handle_close(&self, ino: Ino) -> VfsResult<ReleaseFhOutcome> {
        // A deferred materialization task may have snapped dirty state before
        // unlink marked this inode deleted. Callers join it before taking the
        // Release session, whose materialize gate keeps any later task parked
        // until this cleanup has removed the complete graph. Waiting for that
        // parked task here would deadlock.

        let Some(cleanup) = self.collect_orphan_deleted_inode_cleanup(ino).await? else {
            // Metadata kept the inode (live again, or an unacknowledged retained
            // purge that may still lose): persist accepted writes instead.
            let flushed = match self
                .local_sync_barrier_with_outcome(
                    ino,
                    self.local_sync_policy_for_barrier(ino),
                    StickyErrorPolicy::Ignore,
                    DirtyAttrPersistPolicy::PersistIfPresent,
                )
                .await
            {
                Ok(outcome) => outcome.had_local_dirty_state,
                // The background sweep finalized an acknowledged winner meanwhile.
                Err(error) if Self::is_inode_not_found_error(&error, ino) => false,
                Err(error) => return Err(error),
            };
            return Ok(ReleaseFhOutcome {
                closed_last_handle: true,
                flushed_local_dirty_state: flushed,
            });
        };
        let removed_blocks = cleanup.removed_ids.len();
        let freed_bytes = cleanup.freed_bytes;
        let deferred_local_payloads = self
            .finalize_deleted_inode_runtime_cleanup(ino, cleanup.removed_ids)
            .await;
        debug!(
            "orphan cleanup complete: ino={} removed_blocks={} deferred_local_payloads={} freed_bytes={}",
            ino, removed_blocks, deferred_local_payloads, freed_bytes
        );
        Ok(ReleaseFhOutcome {
            closed_last_handle: true,
            flushed_local_dirty_state: false,
        })
    }

    fn take_last_handle_release_action(
        &self,
        context: &HandleReleaseContext,
    ) -> LastHandleReleaseAction {
        let ino = context.ino;
        if let Some(action) = self.take_ignored_entry_release_action(ino) {
            return action;
        }

        if self.handle_table.take_orphan(ino) {
            return LastHandleReleaseAction::OrphanCleanup;
        }

        // Materialization clears the writer-stack dirty byte count before it
        // installs the resulting local overlay. Keep the release barrier for
        // that interval so a reader cannot observe the pre-overlay metadata.
        if !self.inode_has_pending_local_state(ino) {
            return LastHandleReleaseAction::Clean;
        }

        let sticky_error_policy = if context.open_file.flags.allows_write() {
            StickyErrorPolicy::Report
        } else {
            StickyErrorPolicy::Ignore
        };
        LastHandleReleaseAction::LocalSync {
            sticky_error_policy,
        }
    }

    fn take_ignored_entry_release_action(&self, ino: Ino) -> Option<LastHandleReleaseAction> {
        let entry = self.ignored_entry(ino)?;
        let is_orphan = self.handle_table.take_orphan(ino);
        if is_orphan {
            self.release_ignored_entry(ino);
        } else if entry.attr.kind == FileType::RegularFile && !entry.keep_name_after_release {
            self.detach_ignored_entry_name(ino);
        }
        Some(LastHandleReleaseAction::IgnoredEntry)
    }

    async fn execute_last_handle_release_action(
        &self,
        ino: Ino,
        action: LastHandleReleaseAction,
    ) -> VfsResult<ReleaseFhOutcome> {
        match action {
            LastHandleReleaseAction::IgnoredEntry => Ok(ReleaseFhOutcome {
                closed_last_handle: true,
                flushed_local_dirty_state: false,
            }),
            LastHandleReleaseAction::Clean => {
                self.flush_metadata_barrier().await?;
                Ok(ReleaseFhOutcome {
                    closed_last_handle: true,
                    flushed_local_dirty_state: false,
                })
            }
            LastHandleReleaseAction::OrphanCleanup => {
                let outcome = self.cleanup_orphan_on_last_handle_close(ino).await?;
                self.flush_metadata_barrier().await?;
                Ok(outcome)
            }
            LastHandleReleaseAction::LocalSync {
                sticky_error_policy,
            } => {
                let outcome = match self
                    .local_sync_barrier_with_outcome(
                        ino,
                        self.local_sync_policy_for_barrier(ino),
                        sticky_error_policy,
                        DirtyAttrPersistPolicy::PersistIfPresent,
                    )
                    .await
                {
                    Ok(outcome) => outcome,
                    Err(error) if Self::is_inode_not_found_error(&error, ino) => {
                        // A metadata miss alone is not a deletion tombstone: cleanup
                        // would evict locally durable payloads before their upload.
                        // Only an explicit open-unlink marker permits the destructive
                        // last-handle orphan path.
                        if self.handle_table.take_orphan(ino) {
                            return self.cleanup_orphan_on_last_handle_close(ino).await;
                        }
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                };
                Ok(ReleaseFhOutcome {
                    closed_last_handle: true,
                    flushed_local_dirty_state: outcome.had_local_dirty_state,
                })
            }
        }
    }

    async fn execute_deferred_last_handle_release_action(
        &self,
        ino: Ino,
        action: LastHandleReleaseAction,
    ) -> VfsResult<ReleaseFhOutcome> {
        match action {
            LastHandleReleaseAction::LocalSync {
                sticky_error_policy,
            } => {
                let outcome = match self
                    .local_sync_barrier_with_outcome(
                        ino,
                        LocalSyncPolicy::Opportunistic,
                        sticky_error_policy,
                        DirtyAttrPersistPolicy::PersistIfPresent,
                    )
                    .await
                {
                    Ok(outcome) => outcome,
                    Err(error) if Self::is_inode_not_found_error(&error, ino) => {
                        // The action was selected before a concurrent unlink marked
                        // the open inode orphaned. Match the synchronous last-handle
                        // path: only that explicit marker permits destructive cleanup.
                        if self.handle_table.take_orphan(ino) {
                            return self.cleanup_orphan_on_last_handle_close(ino).await;
                        }
                        return Err(error);
                    }
                    Err(error) => return Err(error),
                };
                Ok(ReleaseFhOutcome {
                    closed_last_handle: true,
                    flushed_local_dirty_state: outcome.had_local_dirty_state,
                })
            }
            action => self.execute_last_handle_release_action(ino, action).await,
        }
    }

    async fn release_last_handle_with_outcome(
        &self,
        context: HandleReleaseContext,
        flush: KernelInvalidationFlush<&StudioVfs>,
    ) -> VfsResult<ReleaseFhOutcome> {
        let ino = context.ino;
        let action = self.take_last_handle_release_action(&context);
        let result = self.execute_last_handle_release_action(ino, action).await;
        drop(flush);
        drop(context);
        result
    }

    /// Release a handle and report whether this close owned the actual
    /// last-handle path, plus whether it had to drain local dirty state there.
    pub async fn release_fh_with_outcome(&self, fh: u64) -> VfsResult<ReleaseFhOutcome> {
        let Some((context, _release)) = self.close_handle_for_release(fh, |_, _| {}) else {
            // Non-final handle closes stop here and never enter the
            // last-handle drain path, so any error returned by this method
            // necessarily comes from the final release flow below.
            return Ok(ReleaseFhOutcome::default());
        };
        let ino = context.ino;
        // Created before the first await so a cancelled release still delivers the refresh.
        let flush = KernelInvalidationFlush::new(self, ino, context.invalidate_kernel_attrs);
        if let Some(action) = self.take_ignored_entry_release_action(ino) {
            let result = self.execute_last_handle_release_action(ino, action).await;
            drop(flush);
            self.state.file_session.gc_if_idle(ino);
            return result;
        }

        // Release blocks materialization, so join the deferred materializer
        // before acquiring the release gate or the two operations can wait on
        // each other.
        self.wait_for_deferred_materialization_inflight(ino).await;
        let session = self
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Release)
            .await;
        let result = self.release_last_handle_with_outcome(context, flush).await;
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        result
    }

    /// Release a handle and defer the last-handle durability barrier to a background task.
    ///
    /// This returns synchronously with an outcome describing whether this close observed the
    /// last-handle transition, while the actual last-handle drain work is executed later on the
    /// provided runtime (and any error is logged).
    pub fn release_fh_with_deferred_last_handle_barrier(
        self: &Arc<Self>,
        fh: u64,
        runtime: &tokio::runtime::Handle,
    ) -> ReleaseFhOutcome {
        let mut deferred_release_barrier = None;
        let mut deferred_release_ino = None;
        let Some((context, release)) = self.close_handle_for_release(fh, |open_file, remaining| {
            let local_state_pending = self.inode_has_pending_local_state(open_file.ino);
            let write_capable = open_file.flags.allows_write();
            if remaining == 0 || (write_capable && local_state_pending) {
                deferred_release_ino = Some(open_file.ino);
                deferred_release_barrier =
                    Some(self.register_deferred_release_barrier(open_file.ino));
            }
        }) else {
            if let (Some(ino), Some((barrier, guard))) =
                (deferred_release_ino, deferred_release_barrier)
            {
                if self.inode_has_local_dirty_state(ino) {
                    self.spawn_deferred_materialization_if_needed_on(ino, runtime);
                }
                let vfs = Arc::clone(self);
                self.track_background_task(runtime.spawn(async move {
                    vfs.wait_for_deferred_materialization_inflight(ino).await;
                    // Materialization never persists a size-only dirty attr (handle-backed
                    // growth). A sibling handle can outlive this writer for a long time
                    // (WinFSP delays a cached reader's Close), so persist it here.
                    if vfs.state.namespace.dirty_attrs.lock().contains_key(&ino) {
                        let session = vfs
                            .state
                            .file_session
                            .enter_op(ino, FileSessionOperation::Release)
                            .await;
                        let result = vfs
                            .local_sync_barrier_with_outcome(
                                ino,
                                LocalSyncPolicy::Opportunistic,
                                StickyErrorPolicy::Report,
                                DirtyAttrPersistPolicy::PersistIfPresent,
                            )
                            .await;
                        drop(session);
                        vfs.state.file_session.gc_if_idle(ino);
                        if let Err(error) = result
                            && !vfs.suppress_deleted_inode_materialization_error(ino, &error)
                        {
                            warn!(
                                ino,
                                error = %error,
                                "deferred writer release barrier failed"
                            );
                        }
                    }
                    drop(barrier);
                    drop(guard);
                }));
            }
            return ReleaseFhOutcome::default();
        };
        let ino = context.ino;
        let action = self.take_last_handle_release_action(&context);
        let flushed_local_dirty_state = matches!(action, LastHandleReleaseAction::LocalSync { .. });
        if matches!(
            action,
            LastHandleReleaseAction::Clean | LastHandleReleaseAction::IgnoredEntry
        ) {
            self.flush_deferred_kernel_invalidations(ino, context.invalidate_kernel_attrs);
            drop(release);
            if let Some((barrier, guard)) = deferred_release_barrier {
                drop(barrier);
                drop(guard);
            }
            self.state.file_session.gc_if_idle(ino);
            return ReleaseFhOutcome {
                closed_last_handle: true,
                flushed_local_dirty_state: false,
            };
        }
        let HandleReleaseContext {
            os_cache_writer_lease,
            os_cache_foreground_read_lease,
            invalidate_kernel_attrs,
            ..
        } = context;
        let vfs = Arc::clone(self);
        // Created before spawning: a task dropped before its first poll still flushes.
        let flush = KernelInvalidationFlush::new(Arc::clone(self), ino, invalidate_kernel_attrs);
        let (barrier, guard) = deferred_release_barrier
            .expect("last-handle deferred release must register its barrier before close");
        // Tuple fields drop in order, even if the task is cancelled before its first poll.
        // Retire the last close before removing the registry entry and waking waiters.
        let completion = (release, barrier, guard);
        self.track_background_task(runtime.spawn(async move {
            let _os_cache_writer_lease = os_cache_writer_lease;
            let _os_cache_foreground_read_lease = os_cache_foreground_read_lease;
            tokio::task::yield_now().await;
            // Release blocks materialization; join the deferred materializer
            // first so it can drop that gate before this barrier acquires it.
            vfs.wait_for_deferred_materialization_inflight(ino).await;
            let session = vfs
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Release)
                .await;
            let result = vfs
                .execute_deferred_last_handle_release_action(ino, action)
                .await;
            drop(session);
            vfs.state.file_session.gc_if_idle(ino);
            // Refresh after local state drains, including late sticky-error outcomes.
            drop(flush);
            if let Err(error) = result
                && !vfs.suppress_deleted_inode_materialization_error(ino, &error)
            {
                warn!(
                    ino,
                    error = %error,
                    "deferred last-handle release barrier failed"
                );
            }
            drop(completion);
        }));
        ReleaseFhOutcome {
            closed_last_handle: true,
            flushed_local_dirty_state,
        }
    }

    /// Admit a platform writeback flush to the shared volatile local-dirty worker.
    ///
    /// Ordinary flush returns after the VFS has accepted the latest local state;
    /// the background worker commits metadata within its bounded age window.
    /// `fsync` and shutdown use the strict local-redb barrier instead.
    pub async fn flush_volatile_writeback_with_outcome(
        self: &Arc<Self>,
        ino: Ino,
        fh: u64,
    ) -> VfsResult<ExplicitFlushOutcome> {
        let open_file = if fh != 0 {
            self.handle_table.get(fh)
        } else {
            None
        };
        let target_ino = open_file.as_ref().map_or(ino, |open_file| open_file.ino);
        // A read-only handle accepted no writes, so its flush (sent on every
        // close(2)) has nothing to admit. It must not wait for a deferred
        // last-handle release, which holds the close until an earlier writer's
        // whole backlog materializes, nor start a materializer that the
        // release's session would then wait on. fsync keeps the strict wait.
        let write_capable = open_file
            .as_ref()
            .is_none_or(|open_file| open_file.flags.allows_write());
        if write_capable {
            self.wait_for_deferred_release_inflight(target_ino).await;
        }
        self.ensure_volatile_overlay_metadata_healthy()?;
        self.ensure_deferred_namespace_metadata_healthy()?;
        let had_local_dirty_state = self.inode_has_local_dirty_state(target_ino);
        if write_capable && self.state.writer_stack.has_dirty_writers(target_ino) {
            self.spawn_deferred_materialization_if_needed(target_ino);
        }
        Ok(ExplicitFlushOutcome {
            flushed_local_dirty_state: write_capable && had_local_dirty_state,
        })
    }

    async fn local_sync_barrier_with_outcome(
        &self,
        ino: Ino,
        local_sync_policy: LocalSyncPolicy,
        sticky_error_policy: StickyErrorPolicy,
        dirty_attr_persist_policy: DirtyAttrPersistPolicy,
    ) -> VfsResult<LocalSyncBarrierOutcome> {
        // Callers join the deferred materializer and then hold a file-session
        // permit that blocks materialization, so this pass cannot race a
        // background task on writer-stack snapshots. A materializer registered
        // after that join is parked on the session's materialize gate; waiting
        // for it here would never return while the caller holds the gate.

        let mut materialized_writer_stack_bytes =
            self.materialize_writer_stack_for_inode(ino).await?;
        let flushed_file_data = materialized_writer_stack_bytes > 0
            || self.has_pending_local_dirty_payloads_for_inode(ino);
        let residual_pending_local_payloads = self.has_pending_local_dirty_payloads_for_inode(ino);
        let dirty_attr_present = self.state.namespace.dirty_attrs.lock().contains_key(&ino);
        let persist_dirty_attr_inline = !residual_pending_local_payloads
            && dirty_attr_present
            && matches!(
                dirty_attr_persist_policy,
                DirtyAttrPersistPolicy::PersistIfPresent
            );
        let residual_local_dirty_state =
            residual_pending_local_payloads || (dirty_attr_present && !persist_dirty_attr_inline);
        let had_local_dirty_state = materialized_writer_stack_bytes > 0
            || residual_local_dirty_state
            || persist_dirty_attr_inline;
        let persisted_slice_bytes_before_flush =
            self.total_pending_persisted_local_dirty_slice_bytes();
        if residual_local_dirty_state {
            if local_sync_policy.requires_write_path_durability() {
                materialized_writer_stack_bytes = materialized_writer_stack_bytes.saturating_add(
                    self.flush_local_dirty_state_until_quiescent(ino, local_sync_policy)
                        .await?,
                );
            } else {
                self.flush_local_dirty_state(ino, local_sync_policy).await?;
            }
        }
        let mut payload_store_sync_performed = false;
        if local_sync_policy.requires_write_path_durability() {
            payload_store_sync_performed |= self
                .maybe_payload_store_sync_data_async(
                    materialized_writer_stack_bytes
                        .saturating_add(persisted_slice_bytes_before_flush)
                        as u64,
                    local_sync_policy,
                )
                .await?;
        }
        if local_sync_policy.requires_write_path_durability()
            && (self.state.writer_stack.has_dirty_writers(ino)
                || self.has_pending_local_dirty_payloads_for_inode(ino))
        {
            materialized_writer_stack_bytes = materialized_writer_stack_bytes.saturating_add(
                self.flush_local_dirty_state_until_quiescent(ino, local_sync_policy)
                    .await?,
            );
            payload_store_sync_performed |= self
                .maybe_payload_store_sync_data_async(
                    materialized_writer_stack_bytes as u64,
                    local_sync_policy,
                )
                .await?;
        }
        if local_sync_policy.requires_write_path_durability()
            && !payload_store_sync_performed
            && self.inode_has_pending_uploads(ino)
        {
            // A background drain may have created the upload record after the
            // writer-stack snapshot, without contributing to the sync group.
            self.payload_store_sync_data_async().await?;
        }

        if persist_dirty_attr_inline {
            // The inline persist updates the inode row, which an unwritten
            // queued create has not committed yet.
            self.wait_for_deferred_namespace_metadata(ino).await?;
        }
        let dirty_attr = match dirty_attr_persist_policy {
            DirtyAttrPersistPolicy::Ignore => None,
            DirtyAttrPersistPolicy::PersistIfPresent if !persist_dirty_attr_inline => None,
            DirtyAttrPersistPolicy::PersistIfPresent => {
                self.state.namespace.dirty_attrs.lock().get(&ino).cloned()
            }
        };
        let persisted_dirty_attrs = if let Some(attr) = dirty_attr {
            if self
                .discard_stale_zero_size_dirty_attr_after_current_publish(ino, &attr)
                .await?
            {
                false
            } else {
                self.fail_inline_dirty_attr_persist_for_test()?;
                let meta = self.meta.clone();
                let attr_to_persist = attr.clone();
                let committed_attr = match run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                    engine.flush_regular_file_overlay_slices_with_attr(
                        ino,
                        &[],
                        Some(&attr_to_persist),
                    )
                })
                .await
                {
                    Ok(committed_attr) => committed_attr,
                    Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                        warn!(
                            ino,
                            "dirty attr persist skipped because authoritative inode was removed"
                        );
                        return Ok(LocalSyncBarrierOutcome {
                            had_local_dirty_state,
                            flushed_file_data,
                            persisted_dirty_attrs: false,
                        });
                    }
                    Err(error) => return Err(error),
                };
                let committed_attr = committed_attr.as_ref().unwrap_or(&attr);
                self.clear_matching_dirty_attr_if_committed(ino, committed_attr);
                self.invalidate_attr_read_cache([ino]);
                self.refresh_inode_incarnation_state_from_attr(ino, committed_attr);
                true
            }
        } else {
            false
        };

        if had_local_dirty_state {
            self.ignore_rules.note_local_barrier(ino);
        }
        if matches!(sticky_error_policy, StickyErrorPolicy::Report) {
            self.ensure_no_upload_sticky_error(ino)?;
        } else if let Some(msg) = self
            .state
            .upload
            .upload_sticky_errors
            .lock()
            .get(&ino)
            .cloned()
        {
            warn!(
                ino,
                error = %msg,
                "sticky upload error present at flush barrier (policy=Ignore, local data safe)"
            );
        }

        if local_sync_policy.requires_write_path_durability() {
            self.sync_metadata_barrier().await?;
        } else {
            self.flush_metadata_barrier().await?;
        }

        Ok(LocalSyncBarrierOutcome {
            had_local_dirty_state,
            flushed_file_data,
            persisted_dirty_attrs,
        })
    }

    async fn flush_local_dirty_state_until_quiescent(
        &self,
        ino: Ino,
        local_sync_policy: LocalSyncPolicy,
    ) -> VfsResult<usize> {
        let mut materialized_writer_stack_bytes = 0usize;
        // A strict flush is a finite barrier: each pass drains dirty state
        // that may have appeared while the previous pass materialized slices.
        for _ in 0..MAX_FLUSH_QUIESCE_PASSES {
            materialized_writer_stack_bytes = materialized_writer_stack_bytes
                .saturating_add(self.materialize_writer_stack_for_inode(ino).await?);
            if !self.state.writer_stack.has_dirty_writers(ino)
                && !self.has_pending_local_dirty_payloads_for_inode(ino)
            {
                return Ok(materialized_writer_stack_bytes);
            }
            self.flush_local_dirty_state(ino, local_sync_policy).await?;
            if !self.state.writer_stack.has_dirty_writers(ino)
                && !self.has_pending_local_dirty_payloads_for_inode(ino)
            {
                return Ok(materialized_writer_stack_bytes);
            }
        }
        Err(VfsError::Other(format!(
            "strict flush barrier failed to quiesce local dirty state for inode {ino} after {MAX_FLUSH_QUIESCE_PASSES} passes"
        )))
    }

    fn local_sync_policy_for_barrier(&self, ino: Ino) -> LocalSyncPolicy {
        let has_pending_local_state =
            self.inode_has_local_dirty_state(ino) || self.state.writer_stack.has_dirty_writers(ino);
        if has_pending_local_state {
            LocalSyncPolicy::Strict
        } else {
            LocalSyncPolicy::Opportunistic
        }
    }

    /// Caller has joined deferred materialization and owns the Restore permit.
    pub(super) async fn flush_retained_source_ordered(&self, ino: Ino) -> VfsResult<()> {
        self.local_sync_barrier_with_outcome(
            ino,
            LocalSyncPolicy::Strict,
            StickyErrorPolicy::Report,
            DirtyAttrPersistPolicy::PersistIfPresent,
        )
        .await?;
        Ok(())
    }

    /// Run an ino-scoped local sync barrier and return whether it flushed local dirty state.
    ///
    /// This is used for callback paths that need an explicit per-inode durability barrier.
    pub(super) async fn flush_inode_barrier_with_outcome(
        &self,
        ino: Ino,
        sticky_error_policy: StickyErrorPolicy,
    ) -> VfsResult<ExplicitFlushOutcome> {
        self.flush_inode_barrier_with_policy(
            ino,
            sticky_error_policy,
            DirtyAttrPersistPolicy::Ignore,
        )
        .await
    }

    /// Persist dirty attrs under the inode barrier. Unlike the payload worker
    /// path, this materializes concurrent writer-stack changes before commit.
    pub(super) async fn flush_inode_with_dirty_attrs(&self, ino: Ino) -> VfsResult<()> {
        self.reject_private_store_ino(ino)?;
        self.flush_inode_barrier_with_policy(
            ino,
            StickyErrorPolicy::Ignore,
            DirtyAttrPersistPolicy::PersistIfPresent,
        )
        .await
        .map(|_| ())
    }

    /// Background persist of a metadata-only dirty attr. Unlike
    /// `flush_inode_with_dirty_attrs`, it never interrupts or waits for deferred
    /// work and never queues behind a writer: the decision is re-checked under
    /// the exclusive `Flush` permit, which also keeps new writes out until the
    /// attr is persisted. Anything busy defers the attr to a later tick.
    pub(super) async fn flush_idle_dirty_attrs_background(&self, ino: Ino) -> VfsResult<()> {
        self.reject_private_store_ino(ino)?;
        let deferred_work_inflight = || {
            self.state.deferred_materialize_inflight.contains(ino)
                || self.state.deferred_release_inflight.contains(ino)
        };
        if deferred_work_inflight() {
            return Ok(());
        }
        let Some(session) = self
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Flush)
            .now_or_never()
        else {
            return Ok(());
        };
        let result = async {
            if deferred_work_inflight()
                || self.is_synthesized_ignored_ino(ino)
                || self.has_pending_local_dirty_payloads_for_inode(ino)
                || !self.should_background_flush_pending_local_dirty_inode(ino)
            {
                return Ok(());
            }
            self.local_sync_barrier_with_outcome(
                ino,
                self.local_sync_policy_for_barrier(ino),
                StickyErrorPolicy::Ignore,
                DirtyAttrPersistPolicy::PersistIfPresent,
            )
            .await
            .map(|_| ())
        }
        .await;
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        result
    }

    async fn flush_inode_barrier_with_policy(
        &self,
        ino: Ino,
        sticky_error_policy: StickyErrorPolicy,
        dirty_attr_persist_policy: DirtyAttrPersistPolicy,
    ) -> VfsResult<ExplicitFlushOutcome> {
        self.wait_for_deferred_release_inflight(ino).await;
        // Interrupt and join the deferred materializer before taking the
        // session's write-side materialize gate. Taking Flush first can block
        // the materializer while the barrier waits for its deferred gate.
        self.wait_for_deferred_materialization_inflight(ino).await;
        let session = self
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Flush)
            .await;
        let result: VfsResult<ExplicitFlushOutcome> = async {
            if self.is_synthesized_ignored_ino(ino) {
                let _ignored = self.visible_ignored_entry_snapshot(ino)?;
                self.enforce_access(ino, AccessLevel::ReadOnly)?;
                return Ok(ExplicitFlushOutcome::default());
            }
            let outcome = self
                .local_sync_barrier_with_outcome(
                    ino,
                    self.local_sync_policy_for_barrier(ino),
                    sticky_error_policy,
                    if matches!(
                        dirty_attr_persist_policy,
                        DirtyAttrPersistPolicy::PersistIfPresent
                    ) && self.is_scratch_inode(ino)?
                    {
                        // Scratch attrs live outside the tracked inode table.
                        // Drain local payload state but leave attr persistence to
                        // the scratch-aware operation that owns that metadata.
                        DirtyAttrPersistPolicy::Ignore
                    } else {
                        dirty_attr_persist_policy
                    },
                )
                .await?;
            Ok(ExplicitFlushOutcome {
                flushed_local_dirty_state: outcome.had_local_dirty_state,
            })
        }
        .await;
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        result
    }

    /// Flush data for a file handle (per-fd close in POSIX).
    ///
    /// Called by FUSE `flush()`. Flushes pending writes for the inode.
    ///
    /// This is the explicit per-handle barrier used by FUSE and by WinFSP
    /// callback paths that decide to make dirty state explicit while the handle
    /// is still valid. Clean handles should return quickly; dirty handles must
    /// persist current local state before success or error is reported. Under
    /// the single-mode Fast Local Authority contract this is a strict local-
    /// durability barrier whenever dirty unpublished state remains.
    pub async fn flush_fh_with_outcome(&self, fh: u64) -> VfsResult<ExplicitFlushOutcome> {
        self.flush_fh_with_outcome_inner(fh, false).await
    }

    async fn flush_fh_with_outcome_inner(
        &self,
        fh: u64,
        force_strict_metadata_sync: bool,
    ) -> VfsResult<ExplicitFlushOutcome> {
        let Some(open_file) = self.handle_table.get(fh) else {
            return Ok(ExplicitFlushOutcome::default());
        };
        if super::byos::contains(open_file.ino) {
            return Ok(ExplicitFlushOutcome::default());
        }
        if self.is_synthesized_ignored_ino(open_file.ino) {
            let _ignored = self.visible_ignored_entry_snapshot(open_file.ino)?;
            self.enforce_access(open_file.ino, AccessLevel::ReadOnly)?;
            return Ok(ExplicitFlushOutcome::default());
        }
        let ((), metadata_result) = tokio::join!(
            self.wait_for_deferred_release_inflight(open_file.ino),
            self.wait_for_deferred_namespace_metadata(open_file.ino)
        );
        if let Err(error) = metadata_result {
            self.wait_for_deferred_namespace_cleanup(open_file.ino)
                .await?;
            return Err(error);
        }
        // A materializer may hold the session's per-inode materialize gate.
        // Interrupt it before Flush tries to acquire the write-side gate, or
        // the barrier can wait on a task that it has already blocked.
        self.wait_for_deferred_materialization_inflight(open_file.ino)
            .await;
        if !self.inode_has_local_dirty_state(open_file.ino)
            && !self.state.writer_stack.has_dirty_writers(open_file.ino)
        {
            if force_strict_metadata_sync {
                let session = self
                    .state
                    .file_session
                    .enter_op(open_file.ino, FileSessionOperation::Flush)
                    .await;
                let outcome = self
                    .local_sync_barrier_with_outcome(
                        open_file.ino,
                        LocalSyncPolicy::Strict,
                        StickyErrorPolicy::Ignore,
                        DirtyAttrPersistPolicy::Ignore,
                    )
                    .await;
                drop(session);
                self.state.file_session.gc_if_idle(open_file.ino);
                let outcome = outcome?;
                return Ok(ExplicitFlushOutcome {
                    flushed_local_dirty_state: outcome.had_local_dirty_state,
                });
            } else {
                self.flush_metadata_barrier().await?;
            }
            self.state.file_session.gc_if_idle(open_file.ino);
            return Ok(ExplicitFlushOutcome::default());
        }
        let session = self
            .state
            .file_session
            .enter_op(open_file.ino, FileSessionOperation::Flush)
            .await;
        // Flush guarantees LOCAL durability (NVMe) — not S3 upload completion.
        // With deferred materialization the upload pipeline may still be
        // processing blocks when flush runs.  A transient upload failure would
        // set a sticky error that used to fail the flush, even though data was
        // safely persisted locally.  Use Ignore here (consistent with the
        // ino-level flush_with_outcome) so that a background upload hiccup
        // does not surface as a flush error to the application.
        let result: VfsResult<ExplicitFlushOutcome> = async {
            let outcome = match self
                .local_sync_barrier_with_outcome(
                    open_file.ino,
                    if force_strict_metadata_sync {
                        LocalSyncPolicy::Strict
                    } else {
                        self.local_sync_policy_for_barrier(open_file.ino)
                    },
                    StickyErrorPolicy::Ignore,
                    DirtyAttrPersistPolicy::PersistIfPresent,
                )
                .await
            {
                Ok(outcome) => outcome,
                Err(error) if Self::is_inode_not_found_error(&error, open_file.ino) => {
                    self.handle_table.mark_orphan(open_file.ino);
                    return Ok(ExplicitFlushOutcome::default());
                }
                Err(error) => return Err(error),
            };
            Ok(ExplicitFlushOutcome {
                flushed_local_dirty_state: outcome.had_local_dirty_state,
            })
        }
        .await;
        drop(session);
        self.state.file_session.gc_if_idle(open_file.ino);
        result
    }

    /// Flush data for a file handle (per-fd close in POSIX).
    pub async fn flush_fh(&self, fh: u64) -> VfsResult<()> {
        self.flush_fh_with_outcome(fh).await.map(|_| ())
    }

    /// Drain handle-local state, then execute the shared strict metadata barrier.
    pub async fn fsync_fh_with_outcome(&self, fh: u64) -> VfsResult<ExplicitFlushOutcome> {
        let file = self.get_open_file(fh);
        // Explicit sync checks live ownership. A clean close may still flush
        // and release its descriptor after retirement.
        if let Some(open_file) = &file
            && super::byos::contains(open_file.ino)
        {
            self.fsync_projected(open_file.ino)?;
            return Ok(ExplicitFlushOutcome::default());
        }
        let had_local_dirty_state = file.is_some_and(|open_file| {
            self.inode_has_local_dirty_state(open_file.ino)
                || self.state.writer_stack.has_dirty_writers(open_file.ino)
                || self.inode_has_pending_uploads(open_file.ino)
        });
        let outcome = self.flush_fh_with_outcome_inner(fh, true).await?;
        Ok(ExplicitFlushOutcome {
            flushed_local_dirty_state: had_local_dirty_state || outcome.flushed_local_dirty_state,
        })
    }

    /// Synchronize buffered file data and metadata for a file handle.
    pub async fn fsync_fh(&self, fh: u64) -> VfsResult<()> {
        self.fsync_fh_with_outcome(fh).await.map(|_| ())
    }

    /// fsync implementation that reports whether file data and/or dirty attrs were persisted.
    pub(super) async fn fsync_with_outcome(
        &self,
        ino: Ino,
        datasync: bool,
    ) -> VfsResult<FsyncOutcome> {
        if super::byos::contains(ino) {
            self.fsync_projected(ino)?;
            return Ok(FsyncOutcome::default());
        }
        let ((), metadata_result) = tokio::join!(
            self.wait_for_deferred_release_inflight(ino),
            self.wait_for_deferred_namespace_metadata(ino)
        );
        if let Err(error) = metadata_result {
            self.wait_for_deferred_namespace_cleanup(ino).await?;
            return Err(error);
        }
        self.wait_for_deferred_materialization_inflight(ino).await;
        let session = self
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Fsync)
            .await;
        let result: VfsResult<FsyncOutcome> = async {
            self.enforce_access(ino, AccessLevel::ReadOnly)?;
            if self.is_synthesized_ignored_ino(ino) {
                let _ignored = self.visible_ignored_entry_snapshot(ino)?;
                return Ok(FsyncOutcome::default());
            }

            let outcome = self
                .local_sync_barrier_with_outcome(
                    ino,
                    LocalSyncPolicy::Strict,
                    StickyErrorPolicy::Report,
                    if datasync {
                        DirtyAttrPersistPolicy::Ignore
                    } else {
                        DirtyAttrPersistPolicy::PersistIfPresent
                    },
                )
                .await?;
            Ok(FsyncOutcome {
                flushed_file_data: outcome.flushed_file_data,
                persisted_dirty_attrs: outcome.persisted_dirty_attrs,
            })
        }
        .await;
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        result
    }

    /// fsync — flush data (and optionally metadata) to durable storage.
    ///
    /// 1. Flushes pending local dirty state to the dirty-mem / slab pipeline.
    /// 2. If `!datasync`, also commits dirty attrs to redb.
    ///
    /// S3 upload remains async — same as LucidLink behaviour.
    pub async fn fsync(&self, ino: Ino, datasync: bool) -> VfsResult<()> {
        self.reject_private_store_ino(ino)?;
        self.fsync_with_outcome(ino, datasync).await.map(|_| ())
    }

    /// Get information about an open file handle.
    pub fn get_open_file(&self, fh: u64) -> Option<OpenFile> {
        self.handle_table.get(fh)
    }

    /// Get the last attributes retained by an open file handle.
    pub fn get_open_file_attr(&self, fh: u64) -> Option<InodeAttr> {
        let open_file = self.handle_table.get(fh)?;
        if self.is_synthesized_ignored_ino(open_file.ino) {
            let ignored = self.visible_ignored_entry_snapshot(open_file.ino).ok()?;
            self.enforce_access(open_file.ino, AccessLevel::ReadOnly)
                .ok()?;
            return Some(ignored.attr);
        }
        open_file.open_attr()
    }

    /// Get the number of open handles for an inode.
    pub fn open_count(&self, ino: Ino) -> u32 {
        self.handle_table.open_count(ino)
    }

    /// Read file data into `buffer` using the buffered read path.
    /// On success, every byte up to the returned length is overwritten, including zero-filled holes.
    /// On error, the buffer may be partially modified; its contents must not be used as a read result.
    pub async fn read_into_fh(
        self: &Arc<Self>,
        fh: u64,
        ino: Ino,
        offset: u64,
        buffer: &mut [u8],
    ) -> VfsResult<u32> {
        let requested = buffer.len() as u64;
        let started = std::time::Instant::now();
        let result = self.read_into_fh_inner(fh, ino, offset, buffer).await;
        self.state.metrics.io.read(
            requested,
            result.as_ref().ok().copied().map(u64::from),
            started.elapsed(),
        );
        result
    }

    async fn read_into_fh_inner(
        self: &Arc<Self>,
        fh: u64,
        ino: Ino,
        offset: u64,
        buffer: &mut [u8],
    ) -> VfsResult<u32> {
        self.reject_snapshot_root(ino)?;
        if super::byos::contains(ino) {
            return self
                .read_projected_into(Some(fh), ino, offset, buffer)
                .await;
        }
        if self.byos.files.get().is_some()
            && self
                .get_open_file(fh)
                .is_some_and(|file| super::byos::contains(file.ino))
        {
            return Err(super::VfsError::OperationNotSupported);
        }
        // RAM read-ahead chunks are looked up and awaited before this read
        // takes its file-session permit; see `ram_readahead` for why.
        let ram_readahead_handle = self.ram_readahead_handle(fh, ino);
        if let Some(open_file) = &ram_readahead_handle
            && let Some(read) = self
                .read_from_ram_readahead(open_file, offset, buffer)
                .await?
        {
            self.schedule_ram_readahead(open_file, offset, read as usize);
            return Ok(read);
        }
        let result = self.read_into_fh_session(fh, ino, offset, buffer).await;
        if let (Some(open_file), Ok(read)) = (&ram_readahead_handle, &result) {
            self.schedule_ram_readahead(open_file, offset, *read as usize);
        }
        result
    }

    async fn read_into_fh_session(
        &self,
        fh: u64,
        ino: Ino,
        offset: u64,
        buffer: &mut [u8],
    ) -> VfsResult<u32> {
        let debug_path = self.debug_pending_target_path(ino);
        if let Some(path) = &debug_path {
            let session = self.state.file_session.debug_snapshot(ino);
            info!(
                ino,
                fh,
                path = %path,
                offset,
                requested_len = buffer.len(),
                session_open_handles = session.as_ref().map(|snapshot| snapshot.open_handles),
                session_queued_ops = session.as_ref().map(|snapshot| snapshot.queued_ops),
                session_active_shared_locks =
                    session.as_ref().map(|snapshot| snapshot.active_shared_locks),
                session_active_writer = session.as_ref().and_then(|snapshot| snapshot.active_writer),
                session_last_transition_op = session
                    .as_ref()
                    .map(|snapshot| snapshot.last_transition_label.0),
                session_last_transition_phase = session
                    .as_ref()
                    .map(|snapshot| snapshot.last_transition_label.1),
                session_last_transition_unix_ms = session
                    .as_ref()
                    .map(|snapshot| snapshot.last_transition_unix_ms),
                "debug target read_into_fh before file-session gate"
            );
        }
        // Reads do not wait for a deferred last-handle release: until its exclusive
        // Release session starts, the closed writer's local state stays readable
        // through the dirty overlay, and the session gate orders reads against the
        // release action itself.
        let session = self
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Read)
            .await;
        if let Some(path) = &debug_path {
            info!(
                ino,
                fh,
                path = %path,
                offset,
                requested_len = buffer.len(),
                "debug target read_into_fh entered file-session gate"
            );
        }
        let result = self.read_into_impl(Some(fh), ino, offset, buffer).await;
        if let Some(path) = &debug_path {
            info!(
                ino,
                fh,
                path = %path,
                offset,
                result = ?result.as_ref().map(|n| *n),
                "debug target read_into_fh completed read_into_impl"
            );
        }
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        result
    }

    /// Write file data using the buffered write path.
    pub async fn write_fh(&self, fh: u64, ino: Ino, offset: u64, data: &[u8]) -> VfsResult<u32> {
        self.write_fh_with_local_sync_policy(fh, ino, offset, data, LocalSyncPolicy::Opportunistic)
            .await
    }

    /// Write file data using the buffered write path with an explicit local sync policy.
    ///
    /// The `local_sync_policy` controls whether this write must establish strict local
    /// durability ordering with concurrent flush/fsync operations on the same inode.
    pub async fn write_fh_with_local_sync_policy(
        &self,
        fh: u64,
        ino: Ino,
        offset: u64,
        data: &[u8],
        local_sync_policy: LocalSyncPolicy,
    ) -> VfsResult<u32> {
        let requested = data.len() as u64;
        let started = std::time::Instant::now();
        let result = self
            .write_fh_with_local_sync_policy_inner(fh, ino, offset, data, local_sync_policy)
            .await;
        self.state.metrics.io.write(
            requested,
            result.as_ref().ok().copied().map(u64::from),
            started.elapsed(),
        );
        result
    }

    async fn write_fh_with_local_sync_policy_inner(
        &self,
        fh: u64,
        ino: Ino,
        offset: u64,
        data: &[u8],
        local_sync_policy: LocalSyncPolicy,
    ) -> VfsResult<u32> {
        self.reject_external_mutation(ino)?;
        let _sync_safety_activity = self.state.sync_safety_activity.begin();
        let mut session = Some(
            self.state
                .file_session
                .enter_op(ino, FileSessionOperation::Write)
                .await,
        );
        let open_file = self.enforce_mutating_handle_access(fh, ino);
        let _ = self.state.read.observe_write_access(
            open_file.as_ref().ok(),
            ino,
            offset,
            data.len(),
            self.access_tracker,
        );
        let mut drain_after_write = false;
        let result = async {
            let open_file = self.enforce_write_access_for_handle(open_file?, ino)?;
            if self.is_synthesized_ignored_ino(ino) {
                return self.write_ignored_entry(ino, offset, data.len());
            }
            if data.is_empty() {
                return Ok(0);
            }
            self.note_vfs_write_call(data.len());

            let record_writer_stack_started = Instant::now();
            let written = self
                .record_writer_stack_state_payload(
                    fh,
                    ino,
                    offset,
                    VfsWritePayload::Borrowed(data),
                    Some(&open_file),
                )
                .await?;
            self.record_vfs_write_record_writer_stack_state(record_writer_stack_started.elapsed());

            if local_sync_policy.requires_write_path_durability() {
                drain_after_write = true;
                self.enter_write_path_durability_session(ino, &mut session)
                    .await;
                let materialize_strict_started = Instant::now();
                // This starts with the target inode, then only drains other dirty
                // inodes when the global dirty budget still requires it. Using it
                // as the strict write-through entry point avoids probing the same
                // inode again in a follow-up limits pass.
                let strict_result = self.materialize_writer_stack_for_limits(ino).await;
                self.record_vfs_write_materialize_strict(materialize_strict_started.elapsed());
                let materialized_bytes = strict_result?;
                if materialized_bytes > 0 {
                    self.maybe_payload_store_sync_data_async(
                        materialized_bytes as u64,
                        local_sync_policy,
                    )
                    .await?;
                }
            }
            let dirty_pressure_requires_materialization = self.total_pending_write_buffer_bytes()
                > self.max_dirty_bytes()
                || self.state.writer_stack.total_dirty_bytes() > self.write_eager_flush_batch_bytes;
            let should_materialize_for_limits =
                local_sync_policy.is_opportunistic() && dirty_pressure_requires_materialization;
            if should_materialize_for_limits {
                drain_after_write = true;
                let materialize_for_limits_started = Instant::now();
                let limits_result = self.materialize_writer_stack_for_limits(ino).await;
                self.record_vfs_write_materialize_for_limits(
                    materialize_for_limits_started.elapsed(),
                );
                limits_result?;
            }
            if local_sync_policy.requires_write_path_durability() {
                self.flush_local_dirty_state(ino, local_sync_policy).await?;
                self.sync_metadata_barrier().await?;
            }
            Ok(written)
        }
        .await;
        drop(session);
        self.state.file_session.gc_if_idle(ino);
        if result.is_ok() && drain_after_write {
            self.drain_writer_stack_budget_after_write().await;
        }
        result
    }

    /// Waits for busy inodes skipped by the nonblocking limits sweep, once the
    /// writing inode's gate is released, so the global dirty budget still applies.
    /// The write is already accepted, so a drain failure is logged, not returned.
    async fn drain_writer_stack_budget_after_write(&self) {
        for dirty_ino in self.state.writer_stack.snapshot_dirty_inodes_by_bytes() {
            if self.total_pending_write_buffer_bytes() <= self.max_dirty_bytes() {
                break;
            }
            let cleanup = self.file_session_cleanup(dirty_ino);
            let permit = self
                .state
                .file_session
                .enter_op(dirty_ino, FileSessionOperation::Materialize)
                .await;
            let _session = cleanup.with_permit(permit);
            if let Err(error) = self.materialize_writer_stack_for_inode(dirty_ino).await
                && !self.suppress_deleted_inode_materialization_error(dirty_ino, &error)
            {
                warn!(
                    ino = dirty_ino,
                    error = %error,
                    "post-write dirty-budget materialization failed; will retry at next strict barrier"
                );
            }
        }
    }

    /// Write with deferred materialization for high-throughput streaming writes.
    ///
    /// For `Opportunistic` writes the callback returns as soon as data is buffered
    /// in the `MountedWriterStack`. NVMe materialization and budget enforcement
    /// are spawned as a fire-and-forget background task so the calling thread
    /// (e.g. WinFSP dispatcher) is never blocked on local I/O.
    ///
    /// For `Strict` writes, behaviour is identical to
    /// `write_fh_with_local_sync_policy` — materialization is awaited inline.
    ///
    /// # Safety of fire-and-forget materialization
    ///
    /// * Data is safely held in `MountedWriterStack` memory buffers.
    /// * Any materialization error will surface at the next `Strict` barrier
    ///   (flush / fsync / close) because those paths call
    ///   `materialize_writer_stack_for_inode` synchronously.
    /// * Duplicate materialization is safe: the payload store uses last-writer-wins
    ///   for overlapping ranges, and orphaned objects are reclaimed by the janitor.
    /// * Soft pacing is deliberately kept bounded on this foreground writeback
    ///   path. Opportunistic writes never materialize inline under dirty-budget
    ///   pressure; background materialization catches up while the callback
    ///   returns after copying data into the writer stack.
    pub async fn write_fh_with_deferred_materialize(
        self: &Arc<Self>,
        fh: u64,
        ino: Ino,
        offset: u64,
        data: &[u8],
        local_sync_policy: LocalSyncPolicy,
    ) -> VfsResult<u32> {
        self.write_fh_payload_with_deferred_materialize(
            fh,
            ino,
            offset,
            VfsWritePayload::Borrowed(data),
            local_sync_policy,
        )
        .await
    }

    /// Write owned file data using the deferred-materialization path.
    ///
    /// This is the owned-buffer variant of [`Self::write_fh_with_deferred_materialize`].
    pub async fn write_fh_owned_with_deferred_materialize(
        self: &Arc<Self>,
        fh: u64,
        ino: Ino,
        offset: u64,
        data: Bytes,
        local_sync_policy: LocalSyncPolicy,
    ) -> VfsResult<u32> {
        self.write_fh_payload_with_deferred_materialize(
            fh,
            ino,
            offset,
            VfsWritePayload::Owned(data),
            local_sync_policy,
        )
        .await
    }

    async fn write_fh_payload_with_deferred_materialize(
        self: &Arc<Self>,
        fh: u64,
        ino: Ino,
        offset: u64,
        data: VfsWritePayload<'_>,
        local_sync_policy: LocalSyncPolicy,
    ) -> VfsResult<u32> {
        let requested = data.len() as u64;
        let started = std::time::Instant::now();
        let result = self
            .write_fh_payload_with_deferred_materialize_inner(
                fh,
                ino,
                offset,
                data,
                local_sync_policy,
            )
            .await;
        self.state.metrics.io.write(
            requested,
            result.as_ref().ok().copied().map(u64::from),
            started.elapsed(),
        );
        result
    }

    async fn write_fh_payload_with_deferred_materialize_inner(
        self: &Arc<Self>,
        fh: u64,
        ino: Ino,
        offset: u64,
        data: VfsWritePayload<'_>,
        local_sync_policy: LocalSyncPolicy,
    ) -> VfsResult<u32> {
        self.reject_external_mutation(ino)?;
        let _sync_safety_activity = self.state.sync_safety_activity.begin();
        // ── Hard backpressure safety valve ───────────────────────────────
        // If background materialization falls behind and dirty memory is
        // dangerously high, fall back to the fully-synchronous path so we
        // exert real TCP-style backpressure on the caller and avoid OOM.
        let hard_backpressure_threshold =
            super::hard_backpressure_threshold_bytes(self.max_dirty_bytes());
        if self.total_pending_write_buffer_bytes() > hard_backpressure_threshold {
            self.record_deferred_write_hard_backpressure();
            if local_sync_policy.requires_write_path_durability() {
                // Slow-path durability backpressure may copy owned payloads;
                // keeping memory bounded wins over preserving zero-copy here.
                return self
                    .write_fh_with_local_sync_policy_inner(
                        fh,
                        ino,
                        offset,
                        data.as_slice(),
                        local_sync_policy,
                    )
                    .await;
            }
        }
        if local_sync_policy.is_opportunistic() {
            let pre_drain_started = Instant::now();
            self.maybe_pre_drain_sustained_write_buffer(
                fh,
                ino,
                offset,
                data.len(),
                local_sync_policy,
            );
            self.record_vfs_write_pre_drain(pre_drain_started.elapsed());
            let admission_throttle_started = Instant::now();
            self.maybe_throttle_write_admission(data.len()).await;
            self.record_vfs_write_admission_throttle(admission_throttle_started.elapsed());
        }
        // ── Acquire per-inode write gate ─────────────────────────────────
        let file_session_wait_started = Instant::now();
        let mut session = Some(
            self.state
                .file_session
                .enter_op(ino, FileSessionOperation::Write)
                .await,
        );
        self.record_vfs_write_file_session_wait(file_session_wait_started.elapsed());
        let open_file = self.enforce_mutating_handle_access(fh, ino);
        let _ = self.state.read.observe_write_access(
            open_file.as_ref().ok(),
            ino,
            offset,
            data.len(),
            self.access_tracker,
        );
        if self.total_pending_write_buffer_bytes() > hard_backpressure_threshold {
            self.record_deferred_write_hard_backpressure();
            if local_sync_policy.requires_write_path_durability() {
                drop(session);
                self.state.file_session.gc_if_idle(ino);
                // Slow-path durability backpressure may copy owned payloads;
                // keeping memory bounded wins over preserving zero-copy here.
                return self
                    .write_fh_with_local_sync_policy_inner(
                        fh,
                        ino,
                        offset,
                        data.as_slice(),
                        local_sync_policy,
                    )
                    .await;
            }
        }
        // ── Buffer phase (fast: ~0.1 ms) ────────────────────────────────
        let result = async {
            let open_file = self.enforce_write_access_for_handle(open_file?, ino)?;
            if self.is_synthesized_ignored_ino(ino) {
                return self.write_ignored_entry(ino, offset, data.len());
            }
            if data.is_empty() {
                return Ok(0);
            }
            self.note_vfs_write_call(data.len());

            let record_writer_stack_started = Instant::now();
            let written = self
                .record_writer_stack_state_payload(fh, ino, offset, data, Some(&open_file))
                .await;
            self.record_vfs_write_record_writer_stack_state(record_writer_stack_started.elapsed());
            written
        }
        .await;

        // Release the gate immediately: data is safe in MountedWriterStack.
        if local_sync_policy.is_opportunistic() {
            session = None;
        }
        if let Ok(written) = &result {
            self.record_write_admission_accepted_bytes(*written as usize);
        }

        // ── Materialization phase ────────────────────────────────────────
        match (&result, local_sync_policy) {
            (Ok(written), LocalSyncPolicy::Opportunistic) if *written > 0 => {
                let spawn_started = Instant::now();
                self.spawn_deferred_materialization_if_needed(ino);
                self.record_vfs_write_spawn_deferred_materialization(spawn_started.elapsed());
            }
            (Ok(_), policy) if policy.requires_write_path_durability() => {
                // Durability-required: await writer-stack materialization inline.
                self.enter_write_path_durability_session(ino, &mut session)
                    .await;
                let materialize_strict_started = Instant::now();
                let materialized_bytes = match self.materialize_writer_stack_for_limits(ino).await {
                    Ok(materialized_bytes) => materialized_bytes,
                    Err(e) => {
                        drop(session);
                        self.state.file_session.gc_if_idle(ino);
                        return Err(e);
                    }
                };
                self.record_vfs_write_materialize_strict(materialize_strict_started.elapsed());

                if let Err(e) = self.flush_local_dirty_state(ino, local_sync_policy).await {
                    drop(session);
                    self.state.file_session.gc_if_idle(ino);
                    return Err(e);
                }
                if let Err(e) = self
                    .maybe_payload_store_sync_data_async(
                        materialized_bytes as u64,
                        local_sync_policy,
                    )
                    .await
                {
                    drop(session);
                    self.state.file_session.gc_if_idle(ino);
                    return Err(e);
                }
                if let Err(e) = self.sync_metadata_barrier().await {
                    drop(session);
                    self.state.file_session.gc_if_idle(ino);
                    return Err(e);
                }
            }
            _ => {
                // Write failed or unknown policy — nothing to materialize.
            }
        }

        drop(session);
        self.state.file_session.gc_if_idle(ino);
        if result.is_ok() && local_sync_policy.requires_write_path_durability() {
            self.drain_writer_stack_budget_after_write().await;
        }
        result
    }

    /// Record a write into the per-inode writer stack and update relevant local metadata.
    ///
    /// This is the shared entry point used by write paths to stage data for eventual
    /// materialization into local dirty state and upload.
    #[cfg(test)]
    pub(super) async fn record_writer_stack_state_bytes(
        &self,
        fh: u64,
        ino: Ino,
        offset: u64,
        data: &[u8],
    ) -> VfsResult<u32> {
        self.record_writer_stack_state_payload(
            fh,
            ino,
            offset,
            VfsWritePayload::Borrowed(data),
            self.handle_table.get(fh).as_ref(),
        )
        .await
    }

    async fn record_writer_stack_state_payload(
        &self,
        fh: u64,
        ino: Ino,
        offset: u64,
        data: VfsWritePayload<'_>,
        open_file: Option<&OpenFile>,
    ) -> VfsResult<u32> {
        if self.is_scratch_inode(ino)? {
            return self.record_scratch_writer_stack_payload(fh, ino, offset, data);
        }
        loop {
            let dirty_attr = self.state.namespace.dirty_attrs.lock().get(&ino).cloned();
            let mut open_attr = open_file
                .filter(|open_file| open_file.ino == ino)
                .and_then(|open_file| open_file.open_attr());
            // Without a dirty attr the handle snapshot is only a fallback: a
            // pending-slice commit can rebase local metadata to a newer epoch
            // without refreshing handles, and a write on the older epoch is
            // then clipped to the metadata EOF.
            if dirty_attr.is_none()
                && open_attr.as_ref().is_some_and(|open| {
                    self.sync_meta()
                        .get_attr(ino)
                        .is_ok_and(|current| current.content_epoch > open.content_epoch)
                })
            {
                open_attr = None;
            }
            let mut base_is_dirty_attr = false;
            let mut base_attr = match (dirty_attr, open_attr) {
                (Some(dirty), Some(open)) if open.content_epoch > dirty.content_epoch => {
                    self.note_vfs_write_open_attr_hit();
                    open
                }
                (Some(dirty), _) => {
                    self.note_vfs_write_dirty_attr_hit();
                    base_is_dirty_attr = true;
                    dirty
                }
                (None, Some(open)) => {
                    self.note_vfs_write_open_attr_hit();
                    open
                }
                (None, None) => {
                    let getattr_started = Instant::now();
                    let getattr_result = self.getattr_async(ino).await;
                    self.record_vfs_write_getattr_async(getattr_started.elapsed());
                    let mut attr = match getattr_result {
                        Ok(attr) => attr,
                        Err(error)
                            if Self::is_inode_not_found_error(&error, ino)
                                && self
                                    .handle_table
                                    .get(fh)
                                    .is_some_and(|open_file| open_file.active_open_overlay) =>
                        {
                            self.note_vfs_write_active_open_overlay_fallback();
                            let open_file = self
                                .handle_table
                                .get(fh)
                                .ok_or_else(|| VfsError::Meta(MetaError::InodeNotFound(ino)))?;
                            self.handle_table.mark_orphan(ino);
                            open_file
                                .open_attr()
                                .ok_or_else(|| VfsError::Meta(MetaError::InodeNotFound(ino)))?
                        }
                        Err(error) => return Err(error),
                    };
                    self.refresh_inode_incarnation_state_from_attr(ino, &attr);
                    self.begin_pending_incarnation(ino, &mut attr);
                    attr.upload_state =
                        if attr.committed_size > 0 || attr.committed_content_epoch > 0 {
                            MetaUploadState::Updating
                        } else {
                            MetaUploadState::Uploading
                        };
                    attr
                }
            };
            let _quota = self.reserve_logical_growth(
                ino,
                base_attr.size,
                offset.saturating_add(data.len() as u64),
            )?;
            let starts_writer_only_empty_draft =
                base_attr.is_unpublished_empty_draft() && !data.is_empty();
            let writer_only_restore_attr =
                starts_writer_only_empty_draft.then(|| base_attr.clone());
            let starts_payload_after_empty_local_incarnation = base_attr
                .is_unpublished_empty_draft()
                || (base_attr.size == 0
                    && base_attr.committed_size == 0
                    && base_attr.content_epoch > base_attr.committed_content_epoch
                    && base_attr.upload_state != MetaUploadState::Ready);
            if starts_payload_after_empty_local_incarnation && !data.is_empty() {
                self.begin_size_change_incarnation(ino, &mut base_attr);
                base_attr.upload_state = MetaUploadState::Uploading;
            } else if base_attr.upload_state == MetaUploadState::Ready && !data.is_empty() {
                self.begin_pending_incarnation(ino, &mut base_attr);
                base_attr.upload_state =
                    if base_attr.committed_size > 0 || base_attr.committed_content_epoch > 0 {
                        MetaUploadState::Updating
                    } else {
                        MetaUploadState::Uploading
                    };
            }

            if starts_writer_only_empty_draft {
                self.sync_meta().set_attr(&base_attr)?;
                let meta = self.meta.clone();
                run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                    engine.sync_local_metadata()
                })
                .await?;
            }

            let spec = super::writer_stack::WriterWriteSpec {
                fh,
                ino,
                current_size: base_attr.size,
                content_epoch: base_attr.content_epoch,
                first_object_id: 0,
                offset,
            };
            // Buffer the bytes and publish their dirty attr as one step for
            // supersede: a Ready attr must not retire an accepted write between them.
            let accepted = {
                let _supersede_admission = self.state.writer_stack.supersede_admission(ino);
                // A supersede that retired the base dirty attr after it was read
                // leaves this write on an already published epoch; resolve again.
                if base_is_dirty_attr && !self.state.namespace.dirty_attrs.lock().contains_key(&ino)
                {
                    continue;
                }
                let accepted = match data {
                    VfsWritePayload::Borrowed(data) => {
                        self.state.writer_stack.write_bytes(spec, data)
                    }
                    VfsWritePayload::Owned(data) => {
                        self.state.writer_stack.write_owned_bytes(spec, data)
                    }
                };
                if let Ok(accepted) = &accepted {
                    self.record_accepted_write_dirty_attr(ino, &base_attr, accepted.visible_len);
                }
                accepted
            };
            let accepted = match accepted {
                Ok(accepted) => accepted,
                Err(error) => {
                    if let Some(restore_attr) = writer_only_restore_attr {
                        match self.sync_meta().set_attr(&restore_attr) {
                            Err(restore_error) => warn!(
                                ino,
                                error = %restore_error,
                                "failed to restore empty inode after writer stack rejection"
                            ),
                            Ok(()) => {
                                let meta = self.meta.clone();
                                if let Err(restore_error) =
                                    run_meta(meta, move |engine: Arc<dyn VfsMeta>| {
                                        engine.sync_local_metadata()
                                    })
                                    .await
                                {
                                    warn!(
                                        ino,
                                        error = %restore_error,
                                        "failed to persist restored empty inode after writer stack rejection"
                                    );
                                }
                            }
                        }
                    }
                    return Err(error.into_vfs_error("writer stack write failed"));
                }
            };
            self.invalidate_attr_read_cache([ino]);
            // Keep the refresh pending even if materialization drains all dirty state before close.
            self.retain_kernel_inode_attr_refresh(ino);
            // Both mounted write variants meet here exactly once. This records
            // writer admission, before a later durability barrier can fail.
            #[cfg(feature = "local-demand")]
            if let Some(demand) = self.local_demand.get()
                && !self
                    .tier_runtime
                    .paused
                    .load(std::sync::atomic::Ordering::Acquire)
                && open_file.is_some_and(|handle| handle.ino == ino && handle.fh == fh)
            {
                demand.record(
                    super::demand::DemandKey::AcceptedWrite {
                        ino,
                        epoch: base_attr.content_epoch,
                    },
                    offset,
                    u64::from(accepted.accepted_bytes),
                );
            }
            return Ok(accepted.accepted_bytes);
        }
    }

    fn record_accepted_write_dirty_attr(&self, ino: Ino, base_attr: &InodeAttr, visible_len: u64) {
        let mut dirty = self.state.namespace.dirty_attrs.lock();
        let attr = dirty.entry(ino).or_insert_with(|| base_attr.clone());
        merge_write_dirty_attr(attr, base_attr);
        attr.kind = FileType::RegularFile;
        if visible_len > attr.size {
            if attr.upload_state == MetaUploadState::Ready || attr.size < attr.committed_size {
                self.begin_size_change_incarnation(ino, attr);
                attr.upload_state = if attr.committed_size > 0 || attr.committed_content_epoch > 0 {
                    MetaUploadState::Updating
                } else {
                    MetaUploadState::Uploading
                };
            }
            attr.size = visible_len;
        }
        attr.touch_mtime();
        self.update_pending_incarnation_size(ino, attr.size);
    }

    async fn reserve_writer_stack_object_ids_by_count(
        &self,
        ino: Ino,
        object_count: u32,
        scratch: bool,
    ) -> VfsResult<u64> {
        if object_count == 0 {
            return Ok(0);
        }
        let prefetched = self.take_prefetched_writer_stack_object_ids(ino, object_count);
        if let Some(first_object_id) = prefetched
            && !scratch
        {
            return Ok(first_object_id);
        }
        // Scratch payload is written durably, so its allocator state is fenced first.
        run_meta(self.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
            let first_object_id = match prefetched {
                Some(first_object_id) => first_object_id,
                None => engine
                    .next_object_ids(object_count)?
                    .first()
                    .copied()
                    .ok_or_else(|| {
                        MetaError::Storage("writer stack object id reservation was empty".into())
                    })?,
            };
            if scratch {
                engine.sync_local_metadata()?;
            }
            Ok(first_object_id)
        })
        .await
    }

    fn take_prefetched_writer_stack_object_ids(&self, ino: Ino, object_count: u32) -> Option<u64> {
        let object_count = u64::from(object_count);
        let mut ranges = self.state.writer_stack_prefetched_object_ids.lock();
        let range_index = ranges
            .iter()
            .position(|range| range.ino == ino && range.len() >= object_count)?;
        let range = ranges.get_mut(range_index)?;
        let first_object_id = range.start;
        range.start = range.start.saturating_add(object_count);
        if range.is_empty() {
            ranges.remove(range_index);
        }
        Some(first_object_id)
    }

    pub(super) async fn prefetch_writer_stack_object_ids_for_completed_blocks(
        &self,
        ino: Ino,
    ) -> VfsResult<()> {
        #[cfg(test)]
        if self
            .fail_next_deferred_materialization_prefetch
            .swap(false, std::sync::atomic::Ordering::Relaxed)
        {
            return Err(VfsError::Other(
                "simulated deferred materialization prefetch failure".into(),
            ));
        }

        let object_count = self
            .state
            .writer_stack
            .completed_block_count_for_inode(ino)
            .map_err(|error| error.into_vfs_error("writer stack completed block count failed"))?;
        let object_count = self.completed_block_materialization_batch_blocks(object_count);
        if object_count == 0 {
            return Ok(());
        }
        if self
            .state
            .writer_stack_prefetched_object_ids
            .lock()
            .iter()
            .any(|range| range.ino == ino && range.len() >= u64::from(object_count))
        {
            return Ok(());
        }
        let ids = run_meta(self.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
            engine.next_object_ids(object_count)
        })
        .await?;
        let len = u64::try_from(ids.len())
            .map_err(|_| VfsError::Other("writer stack object id prefetch overflow".into()))?;
        let start = ids
            .first()
            .copied()
            .ok_or_else(|| VfsError::Other("writer stack object id prefetch was empty".into()))?;
        let range = PrefetchedWriterStackObjectIds::new(ino, start, len)
            .ok_or_else(|| VfsError::Other("writer stack object id prefetch overflow".into()))?;
        let mut ranges = self.state.writer_stack_prefetched_object_ids.lock();
        if ranges.len() >= super::WRITER_STACK_PREFETCHED_OBJECT_ID_RANGE_LIMIT {
            ranges.pop_front();
        }
        ranges.push_back(range);
        Ok(())
    }

    #[cfg(test)]
    pub(super) fn writer_stack_object_upper_bound(
        &self,
        offset: u64,
        len: usize,
    ) -> VfsResult<u32> {
        let mut remaining = len;
        let mut cursor = offset;
        let mut object_count = 0usize;
        while remaining > 0 {
            let chunk_id = studiofs_meta::schema::chunk_id_from_offset(
                cursor,
                studiofs_meta::schema::DEFAULT_CHUNK_SIZE,
            );
            let chunk_start = studiofs_meta::schema::chunk_start_offset(
                chunk_id,
                studiofs_meta::schema::DEFAULT_CHUNK_SIZE,
            );
            let chunk_end =
                chunk_start.saturating_add(u64::from(studiofs_meta::schema::DEFAULT_CHUNK_SIZE));
            let take = (chunk_end - cursor).min(remaining as u64) as usize;
            object_count = object_count
                .checked_add(take.div_ceil(self.block_size as usize))
                .ok_or_else(|| {
                    VfsError::Other("writer stack object reservation overflow".into())
                })?;
            cursor = cursor.saturating_add(take as u64);
            remaining -= take;
        }
        u32::try_from(object_count)
            .map_err(|_| VfsError::Other("writer stack object reservation exceeds u32::MAX".into()))
    }

    /// Materialize pending writer-stack data for `ino` into persisted local dirty state.
    ///
    /// Returns the number of bytes materialized in this pass.
    pub(super) async fn materialize_writer_stack_for_inode(&self, ino: Ino) -> VfsResult<usize> {
        // Dirty bytes leave the writer stack before they reach local-dirty counters.
        let _sync_safety_activity = self.state.sync_safety_activity.begin();
        let object_count = self
            .state
            .writer_stack
            .prepare_finish_inode(ino)
            .map_err(|error| error.into_vfs_error("writer stack finish failed"))?;
        // Detached slices can still need a retry without reserving new IDs.
        let scratch = self.is_scratch_inode(ino)?;
        let first_object_id = self
            .reserve_writer_stack_object_ids_by_count(ino, object_count, scratch)
            .await?;
        let finished = self
            .state
            .writer_stack
            .finish_prepared_inode(ino, first_object_id, scratch)
            .map_err(|error| error.into_vfs_error("writer stack finish failed"))?;
        if finished.is_empty() {
            return Ok(0);
        }
        let installed_object_ids = finished
            .iter()
            .map(|slice| slice.object_id)
            .collect::<Vec<_>>();
        let materialized_bytes = self.install_finished_writer_stack_slices(ino, finished);
        self.state
            .writer_stack
            .clear_materializing_object_ids(ino, &installed_object_ids);
        Ok(materialized_bytes)
    }

    /// Materialize writer-stack data for `ino` when it has been idle for at least `min_idle`.
    ///
    /// Returns the number of bytes materialized in this pass.
    pub(super) async fn materialize_writer_stack_idle_tail_for_inode(
        &self,
        ino: Ino,
        min_idle: Duration,
    ) -> VfsResult<usize> {
        // Dirty bytes leave the writer stack before they reach local-dirty counters.
        let _sync_safety_activity = self.state.sync_safety_activity.begin();
        let object_count = self
            .state
            .writer_stack
            .prepare_finish_inode_if_idle(ino, min_idle)
            .map_err(|error| error.into_vfs_error("writer stack idle finish failed"))?;
        if object_count == 0 {
            return Ok(0);
        }
        let scratch = self.is_scratch_inode(ino)?;
        let first_object_id = self
            .reserve_writer_stack_object_ids_by_count(ino, object_count, scratch)
            .await?;
        let finished = self
            .state
            .writer_stack
            .finish_prepared_inode(ino, first_object_id, scratch)
            .map_err(|error| error.into_vfs_error("writer stack idle finish failed"))?;
        if finished.is_empty() {
            return Ok(0);
        }
        let installed_object_ids = finished
            .iter()
            .map(|slice| slice.object_id)
            .collect::<Vec<_>>();
        let materialized_bytes = self.install_finished_writer_stack_slices(ino, finished);
        self.state
            .writer_stack
            .clear_materializing_object_ids(ino, &installed_object_ids);
        Ok(materialized_bytes)
    }

    /// Materialize writer-stack completed blocks for `ino` into persisted local dirty state.
    ///
    /// Returns the number of bytes materialized in this pass.
    pub(super) async fn materialize_writer_stack_completed_blocks_for_inode(
        &self,
        ino: Ino,
    ) -> VfsResult<usize> {
        // Dirty bytes leave the writer stack before they reach local-dirty counters.
        let _sync_safety_activity = self.state.sync_safety_activity.begin();
        let object_count = self
            .state
            .writer_stack
            .completed_block_count_for_inode(ino)
            .map_err(|error| error.into_vfs_error("writer stack completed block count failed"))?;
        if object_count == 0 {
            return Ok(0);
        }
        let object_count = self.completed_block_materialization_batch_blocks(object_count);
        let scratch = self.is_scratch_inode(ino)?;
        let first_object_id = self
            .reserve_writer_stack_object_ids_by_count(ino, object_count, scratch)
            .await?;
        let finished = self
            .state
            .writer_stack
            .flush_completed_blocks_for_inode(ino, first_object_id, object_count as usize, scratch)
            .map_err(|error| error.into_vfs_error("writer stack completed block flush failed"))?;
        if finished.is_empty() {
            return Ok(0);
        }
        let installed_object_ids = finished
            .iter()
            .map(|slice| slice.object_id)
            .collect::<Vec<_>>();
        let materialized_bytes = self.install_finished_writer_stack_slices(ino, finished);
        self.state
            .writer_stack
            .clear_materializing_object_ids(ino, &installed_object_ids);
        Ok(materialized_bytes)
    }

    fn completed_block_materialization_batch_blocks(&self, available_blocks: u32) -> u32 {
        if available_blocks == 0 {
            return 0;
        }
        let block_size = self.block_size.max(1) as usize;
        let target_bytes = self.write_eager_flush_batch_bytes.max(block_size);
        let max_blocks = target_bytes.div_ceil(block_size).max(1);
        let max_blocks = u32::try_from(max_blocks).unwrap_or(u32::MAX);
        available_blocks.min(max_blocks)
    }

    fn install_finished_writer_stack_slices(
        &self,
        ino: Ino,
        finished: Vec<super::writer_stack::FinishedWriterSlice>,
    ) -> usize {
        let materialized_bytes = finished.iter().map(|slice| slice.len as usize).sum();
        for slice in finished {
            let file_offset = studiofs_meta::schema::chunk_start_offset(
                slice.chunk_id,
                studiofs_meta::schema::DEFAULT_CHUNK_SIZE,
            )
            .saturating_add(u64::from(slice.chunk_offset));
            self.install_persisted_pending_local_dirty_slice(
                ino,
                super::local_dirty::PersistedPendingLocalDirtySliceSpec {
                    block_index: block_index_from_offset(file_offset, self.block_size),
                    file_offset,
                    len: slice.len as usize,
                    seq: slice.seq,
                    object_id: slice.object_id,
                    initial_object_offset: slice.object_offset,
                },
            );
        }
        materialized_bytes
    }

    async fn materialize_writer_stack_for_limits(&self, preferred_ino: Ino) -> VfsResult<usize> {
        let mut materialized_bytes = self
            .materialize_writer_stack_for_inode(preferred_ino)
            .await?;
        if self.total_pending_write_buffer_bytes() <= self.max_dirty_bytes() {
            return Ok(materialized_bytes);
        }
        let dirty_inodes = self.state.writer_stack.snapshot_dirty_inodes_by_bytes();
        for ino in dirty_inodes {
            if self.total_pending_write_buffer_bytes() <= self.max_dirty_bytes() {
                break;
            }
            if ino == preferred_ino {
                continue;
            }
            // Never wait for another inode while holding the preferred inode gate.
            let cleanup = self.file_session_cleanup(ino);
            let Some(permit) = self
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Materialize)
                .now_or_never()
            else {
                continue;
            };
            let _session = cleanup.with_permit(permit);
            let materialized = self.materialize_writer_stack_for_inode(ino).await?;
            if materialized == 0 {
                continue;
            }
            materialized_bytes = materialized_bytes.saturating_add(materialized);
        }
        Ok(materialized_bytes)
    }

    async fn materialize_writer_stack_completed_blocks_for_limits(
        &self,
        preferred_ino: Ino,
    ) -> VfsResult<usize> {
        let mut materialized_bytes = self
            .materialize_writer_stack_completed_blocks_for_inode(preferred_ino)
            .await?;
        if self.state.writer_stack.total_dirty_bytes() <= self.max_dirty_bytes() {
            return Ok(materialized_bytes);
        }
        let dirty_inodes = self.state.writer_stack.snapshot_dirty_inodes_by_bytes();
        for ino in dirty_inodes {
            if self.state.writer_stack.total_dirty_bytes() <= self.max_dirty_bytes() {
                break;
            }
            if ino == preferred_ino {
                continue;
            }
            // Never wait for another inode while holding the preferred inode gate.
            let cleanup = self.file_session_cleanup(ino);
            let Some(permit) = self
                .state
                .file_session
                .enter_op(ino, FileSessionOperation::Materialize)
                .now_or_never()
            else {
                continue;
            };
            let _session = cleanup.with_permit(permit);
            let materialized = self
                .materialize_writer_stack_completed_blocks_for_inode(ino)
                .await?;
            if materialized == 0 {
                continue;
            }
            materialized_bytes = materialized_bytes.saturating_add(materialized);
        }
        Ok(materialized_bytes)
    }
}
