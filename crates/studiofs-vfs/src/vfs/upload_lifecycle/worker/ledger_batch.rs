//! Owned, bounded metadata batching around fragment uploads.
use super::*;
use studiofs_meta::snapshot_ports::UploadedFragmentLedger;

// The ledger remains a pre/post-PUT fence, but concurrent object workers share
// each PG transaction instead of paying one transaction per object.
pub(super) const UPLOAD_LEDGER_BATCH_MAX_REQUESTS: usize = 128;
const UPLOAD_LEDGER_BATCH_DELAY: Duration = Duration::from_millis(1);

struct UploadLedgerBatchRequest {
    entries: Vec<UploadedFragmentLedgerEntry>,
    result: oneshot::Sender<Result<(), Arc<VfsError>>>,
}

#[derive(Default)]
struct UploadLedgerBatchInner {
    queue: VecDeque<UploadLedgerBatchRequest>,
}

struct UploadLedgerBatchQueue {
    leader: tokio::sync::Mutex<()>,
    inner: parking_lot::Mutex<UploadLedgerBatchInner>,
}

#[derive(Clone, Copy)]
enum UploadLedgerBatchOperation {
    Begin,
    Confirm,
}

fn take_upload_ledger_batch(inner: &mut UploadLedgerBatchInner) -> Vec<UploadLedgerBatchRequest> {
    let take = UPLOAD_LEDGER_BATCH_MAX_REQUESTS.min(inner.queue.len());
    inner.queue.drain(..take).collect()
}

// Cancellation drops only the senders taken here. Every queued submitter
// also waits for the leader mutex and can take over when it is released.
async fn drain_upload_ledger_batch_queue<M: UploadedFragmentLedger + ?Sized + 'static>(
    queue: &UploadLedgerBatchQueue,
    meta: MetaExecutor<M>,
    operation: UploadLedgerBatchOperation,
) {
    tokio::time::sleep(UPLOAD_LEDGER_BATCH_DELAY).await;
    let requests = take_upload_ledger_batch(&mut queue.inner.lock());
    if requests.is_empty() {
        return;
    }
    let entries = requests
        .iter()
        .flat_map(|request| request.entries.iter().cloned())
        .collect::<Vec<_>>();
    let result = run_meta_maintenance(meta, move |engine: Arc<M>| match operation {
        UploadLedgerBatchOperation::Begin => engine.begin_fragment_uploads(&entries),
        UploadLedgerBatchOperation::Confirm => engine.confirm_fragment_uploads(&entries),
    })
    .await
    .map_err(Arc::new);
    for request in requests {
        let _ = request.result.send(result.clone());
    }
}

#[derive(Clone)]
pub(super) struct UploadLedgerBatcher {
    begin: Arc<UploadLedgerBatchQueue>,
    confirm: Arc<UploadLedgerBatchQueue>,
}

impl UploadLedgerBatcher {
    pub(super) fn new() -> Self {
        Self {
            begin: Arc::new(UploadLedgerBatchQueue {
                leader: tokio::sync::Mutex::new(()),
                inner: parking_lot::Mutex::new(UploadLedgerBatchInner::default()),
            }),
            confirm: Arc::new(UploadLedgerBatchQueue {
                leader: tokio::sync::Mutex::new(()),
                inner: parking_lot::Mutex::new(UploadLedgerBatchInner::default()),
            }),
        }
    }

    async fn submit<M: UploadedFragmentLedger + ?Sized + 'static>(
        queue: &Arc<UploadLedgerBatchQueue>,
        meta: MetaExecutor<M>,
        entries: Vec<UploadedFragmentLedgerEntry>,
        operation: UploadLedgerBatchOperation,
        operation_name: &'static str,
    ) -> VfsResult<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let (result_sender, mut result_receiver) = oneshot::channel();
        queue
            .inner
            .lock()
            .queue
            .push_back(UploadLedgerBatchRequest {
                entries,
                result: result_sender,
            });
        let result = loop {
            tokio::select! {
                biased;
                result = &mut result_receiver => break result,
                _leader = queue.leader.lock() => drain_upload_ledger_batch_queue(queue, meta.clone(), operation).await,
            }
        };
        match result {
            Ok(Ok(())) => Ok(()),
            Ok(Err(error)) => Err(clone_upload_ledger_error(&error)),
            Err(_) => Err(VfsError::Other(format!(
                "upload ledger {operation_name} batcher stopped"
            ))),
        }
    }

    pub(super) async fn begin(
        &self,
        meta: MetaExecutor<dyn VfsMeta>,
        entries: Vec<UploadedFragmentLedgerEntry>,
    ) -> VfsResult<()> {
        Self::submit(
            &self.begin,
            meta,
            entries,
            UploadLedgerBatchOperation::Begin,
            "begin",
        )
        .await
    }

    pub(super) async fn confirm<M: UploadedFragmentLedger + ?Sized + 'static>(
        &self,
        meta: MetaExecutor<M>,
        entries: Vec<UploadedFragmentLedgerEntry>,
    ) -> VfsResult<()> {
        Self::submit(
            &self.confirm,
            meta,
            entries,
            UploadLedgerBatchOperation::Confirm,
            "confirm",
        )
        .await
    }
}

fn clone_upload_ledger_error(error: &VfsError) -> VfsError {
    match error {
        VfsError::Meta(error) => VfsError::Meta(error.clone()),
        _ => VfsError::Other(error.to_string()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_meta::MetaResult;
    use studiofs_meta::snapshot_ports::{
        UploadedFragmentReconciliationClaim, UploadedFragmentReconciliationOutcome,
        UploadedObjectDeletionClaim, UploadedObjectDeletionOutcome,
    };

    struct BlockingLedger {
        entered: tokio::sync::Notify,
        release: parking_lot::Mutex<std::sync::mpsc::Receiver<()>>,
        finished: tokio::sync::Notify,
        batches: parking_lot::Mutex<Vec<Vec<u64>>>,
    }

    impl UploadedFragmentLedger for BlockingLedger {
        fn confirm_fragment_uploads(
            &self,
            entries: &[UploadedFragmentLedgerEntry],
        ) -> MetaResult<()> {
            self.batches
                .lock()
                .push(entries.iter().map(|entry| entry.object_id).collect());
            if entries[0].object_id == 11 {
                self.entered.notify_one();
                self.release
                    .lock()
                    .recv_timeout(Duration::from_secs(5))
                    .expect("release blocked confirmation");
                self.finished.notify_one();
            }
            Ok(())
        }

        fn fragment_ledger_volume_id(&self) -> MetaResult<studiofs_meta::snapshot::VolumeId> {
            Ok(7)
        }

        fn begin_fragment_upload(&self, _: &UploadedFragmentLedgerEntry) -> MetaResult<()> {
            unreachable!()
        }

        fn confirm_fragment_uploaded(&self, _: &UploadedFragmentLedgerEntry) -> MetaResult<()> {
            unreachable!()
        }

        fn claim_uploaded_fragment_reconciliation(
            &self,
            _: &str,
        ) -> MetaResult<Vec<UploadedFragmentReconciliationClaim>> {
            unreachable!()
        }

        fn finish_uploaded_fragment_reconciliation(
            &self,
            _: &str,
            _: &UploadedFragmentReconciliationClaim,
            _: UploadedFragmentReconciliationOutcome,
        ) -> MetaResult<()> {
            unreachable!()
        }

        fn claim_uploaded_object_deletion(
            &self,
            _: u64,
            _: &str,
        ) -> MetaResult<UploadedObjectDeletionClaim> {
            unreachable!()
        }

        fn finish_uploaded_object_deletion(
            &self,
            _: u64,
            _: &str,
            _: i64,
            _: UploadedObjectDeletionOutcome,
        ) -> MetaResult<()> {
            unreachable!()
        }
    }

    #[tokio::test(start_paused = true)]
    async fn cancelled_ledger_leader_only_interrupts_taken_confirmations() {
        let (release, released) = std::sync::mpsc::channel();
        let ledger = Arc::new(BlockingLedger {
            entered: Default::default(),
            release: parking_lot::Mutex::new(released),
            finished: Default::default(),
            batches: Default::default(),
        });
        let meta = MetaExecutor::new(ledger.clone());
        let batcher = UploadLedgerBatcher::new();
        let submit = |object_id| {
            batcher.confirm(
                meta.clone(),
                vec![UploadedFragmentLedgerEntry {
                    volume_id: 7,
                    object_id,
                    fragment_index: 0,
                    object_key: format!("objects/{object_id}"),
                    expected_byte_length: 1,
                    expected_sha256: [0; 32],
                }],
            )
        };

        tokio::time::timeout(Duration::from_secs(5), async {
            let mut leader = Box::pin(submit(11));
            let mut taken = Box::pin(submit(12));
            assert!(futures::poll!(&mut leader).is_pending());
            assert!(futures::poll!(&mut taken).is_pending());
            tokio::time::resume();
            tokio::select! {
                () = ledger.entered.notified() => {}
                result = &mut leader => panic!("leader completed before release: {result:?}"),
            }
            let mut queued = Box::pin(submit(13));
            assert!(futures::poll!(&mut queued).is_pending());
            drop(leader);
            release.send(()).unwrap();
            ledger.finished.notified().await;
            let error = taken.await.unwrap_err();
            assert!(
                error
                    .to_string()
                    .contains("upload ledger confirm batcher stopped")
            );
            queued.await.expect("untaken confirmation must survive");
            submit(14).await.expect("subsequent confirmation");
            assert_eq!(*ledger.batches.lock(), [vec![11, 12], vec![13], vec![14]]);
        })
        .await
        .expect("ledger handoff stalled");
    }

    #[test]
    fn upload_ledger_batches_entries_from_multiple_objects() {
        let mut inner = UploadLedgerBatchInner::default();
        let (first_result, _first_result_receiver) = oneshot::channel();
        let (second_result, _second_result_receiver) = oneshot::channel();
        inner.queue.push_back(UploadLedgerBatchRequest {
            entries: vec![UploadedFragmentLedgerEntry {
                volume_id: 7,
                object_id: 11,
                fragment_index: 0,
                object_key: "objects/11".to_owned(),
                expected_byte_length: 1,
                expected_sha256: [0; 32],
            }],
            result: first_result,
        });
        inner.queue.push_back(UploadLedgerBatchRequest {
            entries: vec![UploadedFragmentLedgerEntry {
                volume_id: 7,
                object_id: 12,
                fragment_index: 0,
                object_key: "objects/12".to_owned(),
                expected_byte_length: 1,
                expected_sha256: [0; 32],
            }],
            result: second_result,
        });

        let requests = take_upload_ledger_batch(&mut inner);
        let object_ids = requests
            .into_iter()
            .flat_map(|request| request.entries)
            .map(|entry| entry.object_id)
            .collect::<Vec<_>>();

        assert_eq!(object_ids, vec![11, 12]);
    }
    #[test]
    fn upload_ledger_leader_takes_only_one_bounded_batch() {
        let mut inner = UploadLedgerBatchInner::default();
        for _ in 0..=UPLOAD_LEDGER_BATCH_MAX_REQUESTS {
            let (result, _) = oneshot::channel();
            inner.queue.push_back(UploadLedgerBatchRequest {
                entries: Vec::new(),
                result,
            });
        }
        assert_eq!(
            take_upload_ledger_batch(&mut inner).len(),
            UPLOAD_LEDGER_BATCH_MAX_REQUESTS
        );
        assert_eq!(inner.queue.len(), 1);
    }
}
