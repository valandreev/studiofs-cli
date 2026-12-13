use super::*;
use std::collections::VecDeque;
use std::sync::Arc;
use std::time::Duration;

use futures::StreamExt;
use studiofs_meta::InodeLifecycleState;

use crate::runtime::{
    MetaExecutor, TimeoutOrCancel, run_meta_maintenance, run_with_timeout_or_cancel,
};
use crate::{VfsError, VfsMeta, VfsResult};
use tokio_util::sync::CancellationToken;

pub(super) struct CommitCoordinator;

pub(super) enum EpochFinalizeStatus {
    Published,
    WaitingForUploads,
    Deferred,
    Skipped,
}

struct FinalizeMetaSnapshot {
    lifecycle: Option<studiofs_meta::InodeLifecycleRecord>,
    has_persisted_overlay: bool,
    object_ids: Vec<u64>,
}

const EPOCH_PUBLICATION_BATCH_MAX_OPERATIONS: usize = 64;
const PUBLISH_VISIBILITY_PROBE_CONCURRENCY: usize = 64;
/// Visibility budgets one finalization may spend in total while progressing.
const PUBLISH_VISIBILITY_MAX_BUDGETS: u32 = 10;

type EpochPublicationCompletion = tokio::sync::oneshot::Sender<Result<bool, Arc<VfsError>>>;

struct EpochPublicationRequest {
    ino: studiofs_meta::Ino,
    content_epoch: u64,
    completion: EpochPublicationCompletion,
}

async fn remote_object_exists_with_timeout<F, E>(
    cancel_token: &CancellationToken,
    timeout: Duration,
    operation: F,
) -> TimeoutOrCancel<Result<bool, E>>
where
    F: std::future::Future<Output = Result<bool, E>>,
{
    run_with_timeout_or_cancel(cancel_token, timeout, operation).await
}

#[derive(Default)]
pub(super) struct EpochPublicationBatcher {
    inner: parking_lot::Mutex<EpochPublicationBatchInner>,
}

#[derive(Default)]
struct EpochPublicationBatchInner {
    queue: VecDeque<EpochPublicationRequest>,
    draining: bool,
}

// Construct before spawning so dropping an unpolled task also releases waiters.
struct EpochDrainGuard {
    batcher: Arc<EpochPublicationBatcher>,
    armed: bool,
}

impl Drop for EpochDrainGuard {
    fn drop(&mut self) {
        if self.armed {
            let mut inner = self.batcher.inner.lock();
            inner.draining = false;
            // Dropping the senders reports "batcher stopped" to every queued caller.
            inner.queue.clear();
        }
    }
}

impl EpochPublicationBatcher {
    async fn publish(
        self: &Arc<Self>,
        vfs: &StudioVfs,
        ino: studiofs_meta::Ino,
        content_epoch: u64,
    ) -> VfsResult<bool> {
        let (completion, receiver) = tokio::sync::oneshot::channel();
        let should_spawn = {
            let mut inner = self.inner.lock();
            inner.queue.push_back(EpochPublicationRequest {
                ino,
                content_epoch,
                completion,
            });
            if inner.draining {
                false
            } else {
                inner.draining = true;
                true
            }
        };
        if should_spawn {
            let guard = EpochDrainGuard {
                batcher: Arc::clone(self),
                armed: true,
            };
            // The finalizer can be cancelled while local publication is still running.
            vfs.spawn_background_cleanup_task_on(
                &tokio::runtime::Handle::current(),
                Self::drain(guard, vfs.meta.clone()),
            );
        }

        match receiver.await {
            Ok(Ok(published)) => Ok(published),
            Ok(Err(error)) => Err(clone_publication_error(&error)),
            Err(_) => Err(VfsError::Other(
                "epoch publication batcher stopped".to_string(),
            )),
        }
    }

    async fn drain(mut guard: EpochDrainGuard, meta: MetaExecutor<dyn VfsMeta>) {
        loop {
            let requests = {
                let mut inner = guard.batcher.inner.lock();
                let take = EPOCH_PUBLICATION_BATCH_MAX_OPERATIONS.min(inner.queue.len());
                let requests: Vec<_> = inner.queue.drain(..take).collect();
                if requests.is_empty() {
                    inner.draining = false;
                    guard.armed = false;
                    return;
                }
                requests
            };
            let keys: Vec<_> = requests
                .iter()
                .map(|request| (request.ino, request.content_epoch))
                .collect();
            let result = run_meta_maintenance(meta.clone(), move |engine: Arc<dyn VfsMeta>| {
                engine.publish_regular_file_overlay_to_base_if_matches_batch(&keys)
            })
            .await;
            match result {
                Ok(published) if published.len() == requests.len() => {
                    for (request, published) in requests.into_iter().zip(published) {
                        let _ = request.completion.send(Ok(published));
                    }
                }
                Ok(_) => {
                    let error = Arc::new(VfsError::Other(
                        "epoch publication batch returned an unexpected result count".to_string(),
                    ));
                    for request in requests {
                        let _ = request.completion.send(Err(Arc::clone(&error)));
                    }
                }
                Err(error) => {
                    warn!(
                        error = %error,
                        request_count = requests.len(),
                        "epoch publication batch failed; retrying requests individually"
                    );
                    for request in requests {
                        let ino = request.ino;
                        let content_epoch = request.content_epoch;
                        let result =
                            run_meta_maintenance(meta.clone(), move |engine: Arc<dyn VfsMeta>| {
                                engine.publish_regular_file_overlay_to_base_if_matches(
                                    ino,
                                    content_epoch,
                                )
                            })
                            .await;
                        let result = result.map_err(Arc::new);
                        let _ = request.completion.send(result);
                    }
                }
            }
        }
    }
}

fn clone_publication_error(error: &VfsError) -> VfsError {
    match error {
        VfsError::Meta(error) => VfsError::Meta((*error).clone()),
        _ => VfsError::Other(error.to_string()),
    }
}

impl CommitCoordinator {
    #[cfg(test)]
    pub(super) async fn finalize_inode_epoch(
        vfs: &StudioVfs,
        ino: Ino,
        content_epoch: u64,
    ) -> VfsResult<EpochFinalizeStatus> {
        Self::finalize_inode_epoch_inner(vfs, ino, content_epoch, None).await
    }

    pub(super) async fn finalize_inode_epoch_with_publisher(
        vfs: &StudioVfs,
        ino: studiofs_meta::Ino,
        content_epoch: u64,
        publisher: Arc<EpochPublicationBatcher>,
    ) -> VfsResult<EpochFinalizeStatus> {
        Self::finalize_inode_epoch_inner(vfs, ino, content_epoch, Some(publisher)).await
    }

    async fn finalize_inode_epoch_inner(
        vfs: &StudioVfs,
        ino: studiofs_meta::Ino,
        content_epoch: u64,
        publisher: Option<Arc<EpochPublicationBatcher>>,
    ) -> VfsResult<EpochFinalizeStatus> {
        tracing::debug!(ino, content_epoch, "epoch finalization started");
        let _commit_qos = vfs
            .qos
            .acquire_commit()
            .await
            .map_err(|e| VfsError::Other(format!("commit qos permit failed: {e}")))?;

        let attr = match run_meta_maintenance(vfs.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
            engine.get_attr(ino)
        })
        .await
        {
            Ok(attr) => attr,
            Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                vfs.clear_inode_incarnation(ino);
                tracing::debug!(
                    ino,
                    content_epoch,
                    reason = "inode_not_found",
                    "epoch finalization skipped"
                );
                return Ok(EpochFinalizeStatus::Skipped);
            }
            Err(err) => return Err(err),
        };
        if attr.content_epoch != content_epoch
            || attr.upload_state == MetaUploadState::Ready
            || !StudioVfs::needs_epoch_finalization(&attr)
        {
            tracing::debug!(
                ino,
                content_epoch,
                attr_content_epoch = attr.content_epoch,
                committed_content_epoch = attr.committed_content_epoch,
                upload_state = ?attr.upload_state,
                size = attr.size,
                committed_size = attr.committed_size,
                reason = "attr_epoch_mismatch_or_ready_or_no_finalization_needed",
                "epoch finalization skipped"
            );
            return Ok(EpochFinalizeStatus::Skipped);
        }
        if attr.size == 0 && attr.committed_size > 0 && vfs.handle_table.open_count(ino) > 0 {
            tracing::debug!(
                ino,
                content_epoch,
                reason = "zero_size_truncate_with_open_handles",
                "epoch finalization deferred"
            );
            return Ok(EpochFinalizeStatus::Deferred);
        }

        if vfs.inode_has_pending_uploads(ino) {
            tracing::debug!(
                ino,
                content_epoch,
                "waiting for pending uploads before epoch publication"
            );
            return Ok(EpochFinalizeStatus::WaitingForUploads);
        }
        if vfs.inode_has_unmaterialized_overlay_for_finalize(ino) {
            tracing::debug!(
                ino,
                content_epoch,
                reason = "unmaterialized_overlay",
                "epoch finalization deferred"
            );
            return Ok(EpochFinalizeStatus::Deferred);
        }
        let meta = run_meta_maintenance(vfs.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
            let has_persisted_overlay = engine.has_local_regular_file_overlay(ino)?;
            let lifecycle = engine.get_inode_lifecycle(ino)?;
            let object_ids = if has_persisted_overlay {
                engine.get_regular_file_overlay_object_ids(ino)?
            } else {
                Vec::new()
            };
            Ok(FinalizeMetaSnapshot {
                lifecycle,
                has_persisted_overlay,
                object_ids,
            })
        })
        .await?;
        let Some(lifecycle) = meta.lifecycle else {
            tracing::debug!(
                ino,
                content_epoch,
                "deferring epoch publication until durable lifecycle bookkeeping is available"
            );
            return Ok(EpochFinalizeStatus::Deferred);
        };
        if lifecycle.local_content_epoch != content_epoch {
            tracing::debug!(
                ino,
                queued_content_epoch = content_epoch,
                lifecycle_content_epoch = lifecycle.local_content_epoch,
                lifecycle_state = ?lifecycle.state,
                "skipping stale epoch publication attempt after lifecycle refresh"
            );
            return Ok(EpochFinalizeStatus::Skipped);
        }
        if lifecycle.state != InodeLifecycleState::PublishReady {
            tracing::debug!(
                ino,
                content_epoch,
                lifecycle_state = ?lifecycle.state,
                "deferring epoch publication until durable lifecycle reaches publish-ready"
            );
            return Ok(EpochFinalizeStatus::Deferred);
        }

        if let Err(err) = Self::wait_until_remote_objects_visible(vfs, &meta.object_ids).await {
            tracing::debug!(
                ino,
                content_epoch,
                error = %err,
                "deferring overlay publication until uploaded objects become remotely visible"
            );
            return Ok(EpochFinalizeStatus::Deferred);
        }
        let finalize_session = vfs
            .state
            .file_session
            .enter_op(ino, FileSessionOperation::Finalize)
            .await;
        let latest_attr =
            match run_meta_maintenance(vfs.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
                engine.get_attr(ino)
            })
            .await
            {
                Ok(attr) => attr,
                Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                    vfs.clear_inode_incarnation(ino);
                    drop(finalize_session);
                    vfs.state.file_session.gc_if_idle(ino);
                    tracing::debug!(
                        ino,
                        content_epoch,
                        reason = "inode_not_found_at_finalize_gate",
                        "epoch finalization skipped"
                    );
                    return Ok(EpochFinalizeStatus::Skipped);
                }
                Err(err) => {
                    drop(finalize_session);
                    vfs.state.file_session.gc_if_idle(ino);
                    return Err(err);
                }
            };
        if latest_attr.content_epoch != content_epoch
            || latest_attr.upload_state == MetaUploadState::Ready
            || !StudioVfs::needs_epoch_finalization(&latest_attr)
        {
            tracing::debug!(
                ino,
                queued_content_epoch = content_epoch,
                latest_content_epoch = latest_attr.content_epoch,
                upload_state = ?latest_attr.upload_state,
                "skipping stale epoch publication attempt after finalization gate"
            );
            drop(finalize_session);
            vfs.state.file_session.gc_if_idle(ino);
            return Ok(EpochFinalizeStatus::Skipped);
        }
        if latest_attr.size == 0
            && latest_attr.committed_size > 0
            && vfs.handle_table.open_count(ino) > 0
        {
            drop(finalize_session);
            vfs.state.file_session.gc_if_idle(ino);
            tracing::debug!(
                ino,
                content_epoch,
                reason = "zero_size_truncate_with_open_handles_at_finalize_gate",
                "epoch finalization deferred"
            );
            return Ok(EpochFinalizeStatus::Deferred);
        }
        if vfs.inode_has_pending_uploads(ino) {
            drop(finalize_session);
            vfs.state.file_session.gc_if_idle(ino);
            tracing::debug!(
                ino,
                content_epoch,
                "waiting for pending uploads before epoch publication after finalization gate"
            );
            return Ok(EpochFinalizeStatus::WaitingForUploads);
        }
        if vfs.inode_has_unmaterialized_overlay_for_finalize(ino) {
            drop(finalize_session);
            vfs.state.file_session.gc_if_idle(ino);
            tracing::debug!(
                ino,
                content_epoch,
                reason = "unmaterialized_overlay_at_finalize_gate",
                "epoch finalization deferred"
            );
            return Ok(EpochFinalizeStatus::Deferred);
        }
        let publication_changes_visible_size = latest_attr.committed_size != latest_attr.size;
        let published = match if let Some(publisher) = publisher {
            publisher.publish(vfs, ino, content_epoch).await
        } else {
            run_meta_maintenance(vfs.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
                engine.publish_regular_file_overlay_to_base_if_matches(ino, content_epoch)
            })
            .await
        } {
            Ok(published) => published,
            Err(err) => {
                drop(finalize_session);
                vfs.state.file_session.gc_if_idle(ino);
                return Err(err);
            }
        };
        if !published {
            drop(finalize_session);
            vfs.state.file_session.gc_if_idle(ino);
            let latest_attr =
                match run_meta_maintenance(vfs.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
                    engine.get_attr(ino)
                })
                .await
                {
                    Ok(attr) => attr,
                    Err(VfsError::Meta(MetaError::InodeNotFound(_))) => {
                        vfs.clear_inode_incarnation(ino);
                        tracing::debug!(
                            ino,
                            content_epoch,
                            reason = "inode_not_found_after_unpublished",
                            "epoch finalization skipped"
                        );
                        return Ok(EpochFinalizeStatus::Skipped);
                    }
                    Err(err) => return Err(err),
                };
            if latest_attr.content_epoch != content_epoch
                || latest_attr.upload_state == MetaUploadState::Ready
                || !StudioVfs::needs_epoch_finalization(&latest_attr)
            {
                tracing::debug!(
                    ino,
                    queued_content_epoch = content_epoch,
                    latest_content_epoch = latest_attr.content_epoch,
                    upload_state = ?latest_attr.upload_state,
                    "skipping stale epoch publication attempt"
                );
                return Ok(EpochFinalizeStatus::Skipped);
            }
            tracing::debug!(
                ino,
                content_epoch,
                reason = "overlay_not_publish_ready_in_redb",
                "epoch finalization deferred: publish_regular_file_overlay_to_base_if_matches returned false"
            );
            return Ok(EpochFinalizeStatus::Deferred);
        }
        if let Err(error) = vfs.upload_stage_remove_batch_async(&meta.object_ids).await {
            tracing::warn!(
                ino,
                content_epoch,
                error = %error,
                "published overlay cleanup could not remove local upload stages"
            );
        }

        let had_live_extents_for_epoch = vfs
            .live_extent_records_for_inode(ino)
            .iter()
            .any(|(_, _, epoch)| *epoch == content_epoch);
        vfs.remove_live_extents_for_inode_epoch(ino, content_epoch);

        // Clear any stale dirty_attr that was snapshotted before this epoch was
        // published. dirty_attrs entries captured at write time carry
        // committed_content_epoch=0 / committed_size=0 because the file had not
        // been published yet. After publication those values are stale: if a
        // subsequent flush_local_dirty_state finds this dirty_attr and the local
        // dirty state is empty it will call engine.set_attr with
        // committed_epoch=0, reverting INODES_TABLE back to {Uploading}. That
        // triggers a second spurious finalize_inode_epoch and emits a garbage
        // published-base event to PG, corrupting remote nodes' regular-file base
        // graph.
        //
        // Only remove the entry when content_epoch matches to avoid dropping a
        // dirty_attr that was written by a concurrent new write or setattr after
        // this publication completed (those will carry a different epoch). The
        // finalize session serializes publish+cleanup for this inode so a stale
        // older finalizer cannot restore a dirty_attr after a newer finalizer has
        // already published and removed it.
        //
        // A lingering attr-only setattr takes over the retired dirty attr with
        // the published upload state in the same step, so getattr neither
        // reverts to its enqueue-time snapshot nor reports the published epoch
        // as uploading. Read the published attr first: the handoff must not be
        // split by an await.
        let published_attr =
            run_meta_maintenance(vfs.meta.clone(), move |engine: Arc<dyn VfsMeta>| {
                engine.get_attr(ino)
            })
            .await
            .ok();
        let (was_dirty_visible, removed_matching_dirty_attr, newer_dirty_attr) =
            vfs.retire_published_dirty_attr(ino, content_epoch, published_attr.as_ref());
        if let Some(attr) = published_attr.as_ref() {
            vfs.refresh_inode_incarnation_state_from_attr_inner(ino, attr, false);
        } else {
            vfs.clear_inode_incarnation(ino);
        }
        let restored_newer_dirty_attr = newer_dirty_attr.is_some();
        if let Some(newer_dirty_attr) = newer_dirty_attr {
            Self::restore_newer_dirty_attr_and_refresh_open_handles(vfs, ino, newer_dirty_attr);
        } else if let Some(published_attr) = published_attr.as_ref() {
            vfs.handle_table
                .update_open_attrs_for_inode(ino, published_attr);
        }
        let removed_cached_attr = !vfs.invalidate_attr_read_cache([ino]).is_empty();
        // `getattr` can expose pending attrs from dirty_attrs without populating
        // attr_read_cache. A newer dirty attr must be preserved, but its presence
        // still means the kernel may hold stale attrs for the epoch just published.
        let local_matching_dirty_publication = (removed_matching_dirty_attr
            || had_live_extents_for_epoch)
            && !restored_newer_dirty_attr;
        let publication_shrinks_visible_size = latest_attr.committed_size > latest_attr.size;
        let should_invalidate_kernel_data = if local_matching_dirty_publication {
            publication_shrinks_visible_size || meta.has_persisted_overlay
        } else {
            was_dirty_visible
                || removed_cached_attr
                || publication_changes_visible_size
                || meta.has_persisted_overlay
        };
        let should_invalidate_kernel_attrs = was_dirty_visible
            || removed_cached_attr
            || publication_changes_visible_size
            || meta.has_persisted_overlay;
        drop(finalize_session);
        vfs.state.file_session.gc_if_idle(ino);
        if should_invalidate_kernel_data {
            vfs.invalidate_kernel_inodes([ino]);
        } else if should_invalidate_kernel_attrs {
            vfs.invalidate_kernel_inode_attrs([ino]);
        }

        tracing::debug!(ino, content_epoch, "epoch finalization published");
        Ok(EpochFinalizeStatus::Published)
    }

    pub(super) fn restore_newer_dirty_attr_and_refresh_open_handles(
        vfs: &StudioVfs,
        ino: Ino,
        newer_dirty_attr: InodeAttr,
    ) {
        let mut dirty_attrs = vfs.state.namespace.dirty_attrs.lock();
        // EOF is monotonic within one unpublished content epoch; a smaller
        // same-epoch snapshot is stale and must not become canonical again.
        let should_restore = dirty_attrs.get(&ino).is_none_or(|current| {
            current.content_epoch < newer_dirty_attr.content_epoch
                || (current.content_epoch == newer_dirty_attr.content_epoch
                    && current.size < newer_dirty_attr.size)
        });
        let open_attr = if should_restore {
            dirty_attrs.insert(ino, newer_dirty_attr.clone());
            newer_dirty_attr
        } else {
            dirty_attrs.get(&ino).cloned().unwrap_or(newer_dirty_attr)
        };
        drop(dirty_attrs);
        vfs.handle_table
            .update_open_attrs_for_inode(ino, &open_attr);
    }

    async fn wait_until_remote_objects_visible(
        vfs: &StudioVfs,
        object_ids: &[u64],
    ) -> VfsResult<()> {
        let store = vfs.fetch_scheduler.data_store();
        wait_until_objects_visible(
            object_ids,
            &vfs.data_prefix,
            vfs.publish_visibility_timeout,
            &vfs.state.shutdown.background_shutdown_token,
            |key: String| async move { store.exists(&key).await },
        )
        .await
    }
}

async fn wait_until_objects_visible<E, F, Fut>(
    object_ids: &[u64],
    data_prefix: &str,
    visibility_timeout: Duration,
    shutdown_token: &CancellationToken,
    exists: F,
) -> VfsResult<()>
where
    E: std::fmt::Display,
    F: Fn(String) -> Fut,
    Fut: std::future::Future<Output = Result<bool, E>>,
{
    let started = tokio::time::Instant::now();
    let mut deadline = started + visibility_timeout;
    // Progress extends `deadline`; this caps the whole walk so a trickle of
    // newly visible objects cannot keep one finalization waiting indefinitely.
    let hard_deadline = started + visibility_timeout.saturating_mul(PUBLISH_VISIBILITY_MAX_BUDGETS);
    let target = object_ids.iter().collect::<HashSet<_>>().len();
    let mut visible: HashSet<u64> = HashSet::new();
    loop {
        let pending: Vec<u64> = object_ids
            .iter()
            .copied()
            .filter(|object_id| !visible.contains(object_id))
            .collect();
        if pending.is_empty() {
            return Ok(());
        }
        let visible_before = visible.len();
        let exists = &exists;
        // Probe objects concurrently: a multi-GiB file has thousands of objects and a
        // sequential HEAD walk cannot finish inside the visibility budget.
        let mut probes = futures::stream::iter(pending)
            .map(|object_id| async move {
                let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
                if remaining.is_zero() {
                    return Ok((object_id, false));
                }
                let probe_timeout = crate::vfs::REMOTE_OBJECT_IO_TIMEOUT.min(remaining);
                let checks = format_object_fragment_keys(data_prefix, object_id)
                    .into_iter()
                    .map(|key| async move {
                        let result = remote_object_exists_with_timeout(
                            shutdown_token,
                            probe_timeout,
                            exists(key.clone()),
                        )
                        .await;
                        (key, result)
                    });
                let mut object_visible = true;
                for (key, result) in futures::future::join_all(checks).await {
                    match result {
                        TimeoutOrCancel::Completed(Ok(true)) => {}
                        TimeoutOrCancel::Completed(Ok(false)) => object_visible = false,
                        TimeoutOrCancel::Completed(Err(err)) => {
                            object_visible = false;
                            tracing::debug!(
                                object_id,
                                key,
                                error = %err,
                                "publish visibility check failed, will retry"
                            );
                        }
                        TimeoutOrCancel::TimedOut => {
                            object_visible = false;
                            tracing::debug!(
                                object_id,
                                key,
                                "publish visibility check timed out, will retry"
                            );
                        }
                        TimeoutOrCancel::Cancelled => {
                            return Err(VfsError::Other(
                                "publish visibility check cancelled".to_string(),
                            ));
                        }
                    }
                }
                Ok((object_id, object_visible))
            })
            .buffer_unordered(PUBLISH_VISIBILITY_PROBE_CONCURRENCY);
        while let Some(probe) = probes.next().await {
            let (object_id, object_visible) = probe?;
            if object_visible {
                visible.insert(object_id);
            }
        }
        drop(probes);

        if visible.len() == target {
            return Ok(());
        }
        let now = tokio::time::Instant::now();
        if visible.len() > visible_before && now < hard_deadline {
            // The budget bounds a stall, not the total walk over a large object set.
            deadline = (now + visibility_timeout).min(hard_deadline);
        } else if now >= deadline {
            return Err(VfsError::Other(format!(
                "timed out after {:?} waiting for uploaded extents to become remotely visible",
                visibility_timeout
            )));
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_meta::MetaError;

    #[test]
    fn sfs1207_shutdown_joins_epoch_publication_after_caller_leaves() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (_rt, vfs, meta) = super::super::tests::make_unstarted_test_vfs(&tmp, "epoch-close");
        let publisher = Arc::new(EpochPublicationBatcher::default());
        let single = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        single.block_on(async {
            let mut request = Box::pin(publisher.publish(&vfs, 42, 1));
            assert!(futures::poll!(&mut request).is_pending());
            drop(request);
            assert_eq!(vfs.state.shutdown.background_cleanup_tasks.lock().len(), 1);
            tokio::time::timeout(Duration::from_secs(5), vfs.shutdown(Duration::ZERO))
                .await
                .expect("shutdown stalled")
                .expect("shutdown");
            assert!(!publisher.inner.lock().draining);
        });
        drop(vfs);
        drop(meta);
        studiofs_meta::RedbMetaEngine::read_format_info_readonly(tmp.path().join("meta.redb"))
            .expect("shutdown must release the store with the runtime still alive");
    }

    #[test]
    fn sfs1207_epoch_drain_is_owned_before_first_poll_and_recovers_on_abort() {
        let tmp = studiofs_test_support::workspace_target_tempdir("test-");
        let (rt, vfs, _meta) = super::super::tests::make_unstarted_test_vfs(&tmp, "epoch-abort");
        let publisher = Arc::new(EpochPublicationBatcher::default());
        let single = tokio::runtime::Builder::new_current_thread()
            .build()
            .unwrap();
        let mut first = Box::pin(publisher.publish(&vfs, 42, 1));
        let mut follower = Box::pin(publisher.publish(&vfs, 43, 1));
        single.block_on(async {
            assert!(futures::poll!(&mut first).is_pending());
            assert!(futures::poll!(&mut follower).is_pending());
        });
        let tracked = vfs.state.shutdown.background_cleanup_tasks.lock().len();
        drop(single);
        rt.block_on(async {
            for request in [first, follower] {
                let error = tokio::time::timeout(Duration::from_secs(2), request)
                    .await
                    .expect("publication stranded")
                    .unwrap_err();
                assert!(error.to_string().contains("batcher stopped"));
            }
            assert_eq!(tracked, 1);
            let published =
                tokio::time::timeout(Duration::from_secs(2), publisher.publish(&vfs, 44, 1))
                    .await
                    .expect("successor stranded")
                    .expect("successor should reach metadata");
            assert!(!published, "missing inode must not be published");
            tokio::time::timeout(Duration::from_secs(5), vfs.shutdown(Duration::ZERO))
                .await
                .expect("shutdown stalled")
                .expect("shutdown");
            assert!(
                vfs.state
                    .shutdown
                    .background_cleanup_tasks
                    .lock()
                    .is_empty()
            );
        });
    }

    #[test]
    fn publication_batch_preserves_metadata_error_kind() {
        let error = VfsError::Meta(MetaError::NonContiguousRegularFileGraph {
            ino: 7,
            block_index: 3,
        });

        assert!(matches!(
            clone_publication_error(&error),
            VfsError::Meta(MetaError::NonContiguousRegularFileGraph {
                ino: 7,
                block_index: 3,
            })
        ));
    }

    #[tokio::test]
    async fn remote_object_probe_times_out_instead_of_waiting_forever() {
        let shutdown = tokio_util::sync::CancellationToken::new();
        let result = remote_object_exists_with_timeout(
            &shutdown,
            Duration::from_millis(1),
            std::future::pending::<Result<bool, ()>>(),
        )
        .await;

        assert!(matches!(result, TimeoutOrCancel::TimedOut));
    }

    #[tokio::test]
    async fn visibility_wait_covers_thousands_of_objects_within_one_budget() {
        let shutdown = CancellationToken::new();
        let object_ids: Vec<u64> = (1..=400).collect();
        // 400 sequential 5 ms probes need ~2 s; the budget is 500 ms.
        let result = wait_until_objects_visible(
            &object_ids,
            "data",
            Duration::from_millis(500),
            &shutdown,
            |_key: String| async {
                tokio::time::sleep(Duration::from_millis(5)).await;
                Ok::<_, std::convert::Infallible>(true)
            },
        )
        .await;

        assert!(
            result.is_ok(),
            "large object set must become visible: {result:?}"
        );
    }

    #[tokio::test]
    async fn visibility_wait_times_out_when_no_object_becomes_visible() {
        let shutdown = CancellationToken::new();
        let result = wait_until_objects_visible(
            &[1, 2],
            "data",
            Duration::from_millis(100),
            &shutdown,
            |_key: String| async { Ok::<_, std::convert::Infallible>(false) },
        )
        .await;

        assert!(result.is_err());
    }
    #[tokio::test]
    async fn visibility_wait_stops_at_hard_ceiling_despite_progress() {
        let shutdown = CancellationToken::new();
        let started = std::time::Instant::now();
        let object_ids: Vec<u64> = (0..100_000).collect();
        // One more object becomes visible every 5 ms, so progress never stalls
        // for the 50 ms budget but the walk could never finish.
        let result = wait_until_objects_visible(
            &object_ids,
            "data",
            Duration::from_millis(50),
            &shutdown,
            |key: String| async move {
                let object_id = key
                    .split('/')
                    .find(|part| part.len() == 16)
                    .and_then(|hex| u64::from_str_radix(hex, 16).ok())
                    .unwrap_or(u64::MAX);
                let released = started.elapsed().as_millis() as u64 / 5;
                Ok::<_, std::convert::Infallible>(object_id <= released)
            },
        )
        .await;

        assert!(result.is_err());
        assert!(started.elapsed() < Duration::from_secs(5));
    }
}
