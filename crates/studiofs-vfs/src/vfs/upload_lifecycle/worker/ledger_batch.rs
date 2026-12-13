//! Owned, bounded metadata batching around fragment uploads.
use super::*;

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

// The leader mutex releases leadership on drop. Also close pending replies
// before handing off so followers observe an interrupted batch.
struct UploadLedgerDrainGuard<'a> {
    queue: &'a UploadLedgerBatchQueue,
    armed: bool,
}

impl Drop for UploadLedgerDrainGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.queue.inner.lock().queue.clear();
        }
    }
}

async fn drain_upload_ledger_batch_queue(
    queue: &UploadLedgerBatchQueue,
    meta: MetaExecutor<dyn VfsMeta>,
    operation: UploadLedgerBatchOperation,
) {
    let mut guard = UploadLedgerDrainGuard { queue, armed: true };
    tokio::time::sleep(UPLOAD_LEDGER_BATCH_DELAY).await;
    let requests = {
        let mut inner = queue.inner.lock();
        let requests = take_upload_ledger_batch(&mut inner);
        if requests.is_empty() {
            guard.armed = false;
            return;
        }
        requests
    };
    let entries = requests
        .iter()
        .flat_map(|request| request.entries.iter().cloned())
        .collect::<Vec<_>>();
    let result = run_meta_maintenance(
        meta.clone(),
        move |engine: Arc<dyn VfsMeta>| match operation {
            UploadLedgerBatchOperation::Begin => engine.begin_fragment_uploads(&entries),
            UploadLedgerBatchOperation::Confirm => engine.confirm_fragment_uploads(&entries),
        },
    )
    .await
    .map_err(Arc::new);
    for request in requests {
        let _ = request.result.send(result.clone());
    }
    guard.armed = false;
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

    async fn submit(
        queue: &Arc<UploadLedgerBatchQueue>,
        meta: MetaExecutor<dyn VfsMeta>,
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

    pub(super) async fn confirm(
        &self,
        meta: MetaExecutor<dyn VfsMeta>,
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
