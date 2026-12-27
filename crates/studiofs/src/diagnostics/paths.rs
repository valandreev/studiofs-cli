//! Mount-local continuations for the two v6 diagnostics requests.
use super::*;
use serde_json::Value;
use std::collections::HashMap;
use studiofs_vfs::{
    BarrierError, BarrierOutcome, BarrierToken, DEFAULT_SUBTREE_NODE_BUDGET, NamespacePathStyle,
    SubtreeEntry, SubtreeStatus, VfsSyncSafetyReason,
};
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;

const STEP_LIMIT: Duration = Duration::from_secs(5);
const PAGE_TTL: Duration = Duration::from_secs(60);
const MAX_WALKS: usize = 2;
// The VFS owns expiry and admission. Never retain a wire alias indefinitely.
const TOKEN_TTL: Duration = BarrierToken::IDLE_TTL;

#[derive(Serialize, Deserialize)]
pub(crate) struct PathPage {
    /// Parent indices in entries refer to the entire walk, across pages.
    pub offset: usize,
    pub entries: Vec<Value>,
    pub aggregate: Value,
    pub next_cursor: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, PartialEq, Eq)]
#[serde(rename_all = "snake_case")]
pub(crate) enum WaitOutcome {
    Progress,
    Synced,
    Error,
    Truncated,
}

#[derive(Serialize, Deserialize)]
pub(crate) struct WaitStep {
    pub token: String,
    pub outcome: WaitOutcome,
    pub remaining_inodes: usize,
    pub remaining_bytes: Option<u64>,
    pub metadata_gap: Option<u64>,
    pub skipped: usize,
    pub unflushed_handles: usize,
    pub reasons: Vec<VfsSyncSafetyReason>,
}

impl std::fmt::Debug for WaitStep {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("WaitStep")
            .field("outcome", &self.outcome)
            .finish_non_exhaustive()
    }
}

impl std::fmt::Debug for PathPage {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PathPage")
            .field("offset", &self.offset)
            .finish_non_exhaustive()
    }
}

#[derive(Debug, Clone, Copy)]
pub(super) enum PathError {
    Unsupported,
    InvalidPath,
    InvalidRequest,
    Unavailable,
    UnknownToken,
    Capacity,
    MountGone,
    TooLarge,
    StepTimeout,
}

impl PathError {
    pub(super) fn response(self) -> DiagnosticsResponse {
        let DiagnosticsClientError { code, message } = self.client_error();
        DiagnosticsResponse::Error { code, message }
    }

    pub(super) fn client_error(self) -> DiagnosticsClientError {
        let (code, message) = match self {
            Self::Unsupported => ("unsupported", "path diagnostics require protocol v6"),
            Self::InvalidPath => ("invalid_path", "expected a bounded mount-relative path"),
            Self::InvalidRequest => ("invalid_request", "invalid path request or continuation"),
            Self::Unavailable => ("status_unavailable", "cannot observe the requested path"),
            Self::UnknownToken => (
                "unknown_or_expired_token",
                "unknown or expired continuation",
            ),
            Self::Capacity => ("capacity", "mount diagnostics limit reached"),
            Self::MountGone => ("mount_gone", "mount session is no longer available"),
            Self::TooLarge => (
                "response_too_large",
                "entry exceeds diagnostics frame limit",
            ),
            Self::StepTimeout => (
                "step_timeout",
                "snapshot capture exceeded the step deadline",
            ),
        };
        DiagnosticsClientError {
            code: code.into(),
            message: message.into(),
        }
    }
}

impl From<BarrierError> for PathError {
    fn from(error: BarrierError) -> Self {
        match error {
            BarrierError::UnknownToken => Self::UnknownToken,
            BarrierError::Capacity => Self::Capacity,
            BarrierError::MountLost => Self::MountGone,
            BarrierError::Walk(_) => Self::Unavailable,
        }
    }
}

struct Walk {
    expires: Instant,
    entries: std::iter::Peekable<std::vec::IntoIter<SubtreeEntry>>,
    offset: usize,
    aggregate: Value,
    _slot: OwnedSemaphorePermit,
}

pub(crate) struct PathDiagnostics {
    pub(super) vfs: Arc<StudioVfs>,
    pub(super) find_slots: Semaphore,
    pub(super) cancel: CancellationToken,
    #[cfg(test)]
    started: tokio::sync::Notify,
    walks: Mutex<HashMap<String, Walk>>,
    slots: Arc<Semaphore>,
    barriers: Mutex<HashMap<String, (Instant, BarrierToken)>>,
}

type PathResult<T> = Result<T, PathError>;

impl PathDiagnostics {
    pub(super) fn new(vfs: Arc<StudioVfs>) -> Self {
        Self {
            vfs,
            find_slots: Semaphore::new(find::MAX_SEARCHES),
            cancel: CancellationToken::new(),
            #[cfg(test)]
            started: tokio::sync::Notify::new(),
            walks: Mutex::default(),
            slots: Arc::new(Semaphore::new(MAX_WALKS)),
            barriers: Mutex::default(),
        }
    }

    fn resolve(&self, path: &str) -> PathResult<u64> {
        // NamespaceResolver clamps .. at root. Validate before normalization.
        if path.is_empty()
            || path.len() > 4096
            || path.starts_with(['/', '\\'])
            || path.contains('\0')
            || path.as_bytes().get(1) == Some(&b':')
            || path
                .split(['/', '\\'])
                .any(|part| part == ".." || part.len() > 255)
        {
            return Err(PathError::InvalidPath);
        }
        #[cfg(windows)]
        let (style, path) = (NamespacePathStyle::Windows, path.replace('/', "\\"));
        #[cfg(unix)]
        let style = NamespacePathStyle::Posix;
        #[cfg(windows)]
        let path = path.as_str();
        // Component lookup returns the link inode itself. Never touch the host filesystem.
        self.vfs
            .namespace_resolver(style)
            .resolve_path(path)
            .map(|attr| attr.ino)
            .map_err(|_| PathError::Unavailable)
    }

    pub(super) async fn status(
        &self,
        path: Option<String>,
        recursive: bool,
        budget: Option<usize>,
        cursor: Option<String>,
    ) -> PathResult<PathPage> {
        self.walks
            .lock()
            .retain(|_, walk| walk.expires > Instant::now());
        let walk = match (path, cursor) {
            (None, Some(cursor)) if !recursive && budget.is_none() => self
                .walks
                .lock()
                .remove(&cursor)
                .ok_or(PathError::UnknownToken)?,
            (Some(path), None) => {
                let root = self.resolve(&path)?;
                let slot = self
                    .slots
                    .clone()
                    .try_acquire_owned()
                    .map_err(|_| PathError::Capacity)?;
                let limit = budget
                    .unwrap_or(DEFAULT_SUBTREE_NODE_BUDGET)
                    .min(DEFAULT_SUBTREE_NODE_BUDGET);
                let mut result = self
                    .vfs
                    .subtree_status(
                        root,
                        Some(if recursive { limit } else { limit.min(1) }),
                        &self.cancel,
                    )
                    .await
                    .map_err(|_| PathError::Unavailable)?;
                // For a single inode, children are outside the requested scope.
                if !recursive && let Some(entry) = result.entries.first() {
                    result.truncated = false;
                    result.state = entry.status.state;
                }
                Walk::new(result, slot)?
            }
            _ => return Err(PathError::InvalidRequest),
        };
        self.page(walk)
    }

    fn page(&self, mut walk: Walk) -> PathResult<PathPage> {
        let mut page = PathPage {
            offset: walk.offset,
            aggregate: walk.aggregate.clone(),
            entries: vec![],
            next_cursor: None,
        };
        // Reserve the envelope including a full UUID cursor and newline. Measure
        // each actual JSON entry (raw filenames can expand to arrays of numbers).
        let mut remaining = MAX_DIAGNOSTICS_RESPONSE_FRAME_BYTES.saturating_sub(
            serde_json::to_vec(&page.aggregate)
                .map_err(|_| PathError::Unavailable)?
                .len()
                + 256,
        );
        while let Some(entry) = walk.entries.peek() {
            let size = serde_json::to_vec(entry)
                .map_err(|_| PathError::Unavailable)?
                .len()
                + 1;
            if size > remaining {
                if page.entries.is_empty() {
                    return Err(PathError::TooLarge);
                }
                let cursor = Uuid::new_v4().to_string();
                walk.offset += page.entries.len();
                walk.expires = Instant::now() + PAGE_TTL;
                self.walks.lock().insert(cursor.clone(), walk);
                page.next_cursor = Some(cursor);
                break;
            }
            remaining -= size;
            page.entries
                .push(serde_json::to_value(entry).map_err(|_| PathError::Unavailable)?);
            walk.entries.next();
        }
        Ok(page)
    }

    pub(super) async fn wait(
        &self,
        path: Option<String>,
        token: Option<String>,
        budget: Option<usize>,
        timeout: Option<u64>,
    ) -> PathResult<WaitStep> {
        let deadline = Instant::now() + step_duration(timeout);
        let (token, captured) = match (path, token) {
            (Some(path), None) => {
                let root = self.resolve(&path)?;
                let budget = budget.map(|n| n.min(DEFAULT_SUBTREE_NODE_BUDGET));
                let barrier = tokio::time::timeout_at(
                    deadline,
                    self.vfs.capture_sync_barrier(root, budget, &self.cancel),
                )
                .await
                .map_err(|_| PathError::StepTimeout)??;
                (Uuid::new_v4().to_string(), Some(barrier))
            }
            (None, Some(token)) if budget.is_none() => (token, None),
            _ => return Err(PathError::InvalidRequest),
        };
        // Expire and renew under one lock so a late resume cannot revive an
        // idle alias. The VFS independently validates the captured token.
        let barrier = {
            let mut aliases = self.barriers.lock();
            let now = Instant::now();
            aliases.retain(|_, (expires, _)| *expires > now);
            if let Some(barrier) = captured {
                aliases.insert(token.clone(), (now + TOKEN_TTL, barrier));
                barrier
            } else {
                let (expires, barrier) = aliases.get_mut(&token).ok_or(PathError::UnknownToken)?;
                *expires = now + TOKEN_TTL;
                *barrier
            }
        };
        #[cfg(test)]
        self.started.notify_one();
        let result = self.vfs.wait_sync_barrier(barrier, deadline).await;
        let mut aliases = self.barriers.lock();
        if matches!(&result, Ok(step) if step.outcome == BarrierOutcome::Progress) {
            let (expires, _) = aliases.get_mut(&token).ok_or(PathError::UnknownToken)?;
            *expires = Instant::now() + TOKEN_TTL;
        } else {
            aliases.remove(&token);
        }
        drop(aliases);
        let step = result?;
        Ok(WaitStep {
            token,
            outcome: match step.outcome {
                BarrierOutcome::Progress => WaitOutcome::Progress,
                BarrierOutcome::Synced => WaitOutcome::Synced,
                BarrierOutcome::Error => WaitOutcome::Error,
                BarrierOutcome::Truncated => WaitOutcome::Truncated,
            },
            remaining_inodes: step.remaining_inodes,
            remaining_bytes: step.remaining_bytes,
            metadata_gap: step.metadata_gap,
            skipped: step.skipped,
            unflushed_handles: step.unflushed_handles,
            reasons: step.reasons,
        })
    }
}

fn step_duration(timeout: Option<u64>) -> Duration {
    timeout
        .map(Duration::from_millis)
        .unwrap_or(STEP_LIMIT)
        .min(STEP_LIMIT)
}

impl Walk {
    fn new(mut status: SubtreeStatus, slot: OwnedSemaphorePermit) -> PathResult<Self> {
        let entries = std::mem::take(&mut status.entries);
        let mut aggregate = serde_json::to_value(status).map_err(|_| PathError::Unavailable)?;
        aggregate
            .as_object_mut()
            .ok_or(PathError::Unavailable)?
            .remove("entries");
        aggregate["visible_entries"] = entries.len().into();
        Ok(Self {
            expires: Instant::now() + PAGE_TTL,
            entries: entries.into_iter().peekable(),
            offset: 0,
            aggregate,
            _slot: slot,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::diagnostics::tests::{ipc_v6_source, static_source};
    use studiofs_meta::schema::ROOT_INO;
    use studiofs_vfs::contract_harness::ContractVfsFixture;

    #[test]
    fn ipc_v6_pages_fit_with_global_indices() {
        let fixture = ContractVfsFixture::new("ipc-v6-pages").unwrap();
        let paths = PathDiagnostics::new(fixture.vfs());
        let mut status = fixture
            .runtime()
            .block_on(paths.vfs.subtree_status(ROOT_INO, None, &paths.cancel))
            .unwrap();
        let root = &status.entries[0];
        let (kind, state, bytes) = (root.kind, root.status, root.bytes);
        for n in 1..5000 {
            status.entries.push(SubtreeEntry {
                parent: Some(n - 1),
                name: vec![255; 255],
                ino: n as u64 + 1,
                kind,
                status: state,
                bytes,
            });
        }
        let walk = Walk::new(status, paths.slots.clone().try_acquire_owned().unwrap()).unwrap();
        let first = paths.page(walk).unwrap();
        let offset = first.entries.len();
        let cursor = first.next_cursor.clone().unwrap();
        let frame = serde_json::to_vec(&DiagnosticsResponse::PathStatus(first)).unwrap();
        assert!(frame.len() < MAX_DIAGNOSTICS_RESPONSE_FRAME_BYTES);
        let next = fixture
            .runtime()
            .block_on(paths.status(None, false, None, Some(cursor)))
            .unwrap();
        assert_eq!(next.offset, offset);
        assert_eq!(next.entries[0]["parent"], offset - 1);
        assert_eq!(next.offset + next.entries.len(), 5000);
        assert!(next.next_cursor.is_none());
        assert_eq!(next.aggregate["visible_entries"], 5000);
    }

    #[test]
    fn ipc_v6_wait_expiry_and_cap() {
        assert_eq!(step_duration(None), Duration::from_secs(5));
        assert_eq!(step_duration(Some(u64::MAX)), Duration::from_secs(5));
        assert_eq!(step_duration(Some(15)), Duration::from_millis(15));
        let fixture = ContractVfsFixture::new("ipc-v6-expiry").unwrap();
        let paths = PathDiagnostics::new(fixture.vfs());
        fixture.runtime().block_on(async {
            let first = paths
                .wait(Some(".".into()), None, None, Some(10))
                .await
                .unwrap();
            paths.barriers.lock().get_mut(&first.token).unwrap().0 = Instant::now();
            assert!(matches!(
                paths.wait(None, Some(first.token), None, None).await,
                Err(PathError::UnknownToken)
            ));
        });
    }

    #[test]
    fn ipc_v6_idle_ttl_follows_progress_until_caller_stops() {
        let fixture = ContractVfsFixture::new("ipc-v6-idle").unwrap();
        let paths = PathDiagnostics::new(fixture.vfs());
        let clock = tokio::runtime::Builder::new_current_thread()
            .enable_time()
            .start_paused(true)
            .build()
            .unwrap();
        clock.block_on(async {
            let start = Instant::now();
            let first = paths
                .wait(Some(".".into()), None, None, None)
                .await
                .unwrap();
            assert_eq!(first.outcome, WaitOutcome::Progress);
            let original = paths.barriers.lock()[&first.token].1;
            let resume = |ms| paths.wait(None, Some(first.token.clone()), None, Some(ms));
            tokio::time::advance(Duration::from_secs(293)).await;
            let next = resume(u64::MAX).await.unwrap();
            assert!(next.token == first.token);
            assert_eq!(next.outcome, WaitOutcome::Progress);
            assert_eq!(Instant::now() - start, Duration::from_secs(303));
            tokio::time::advance(Duration::from_secs(299)).await;
            let last = resume(1500).await.unwrap();
            assert_eq!(last.outcome, WaitOutcome::Progress);
            assert_eq!(Instant::now() - start, Duration::from_millis(603_500));
            assert_eq!(paths.barriers.lock()[&first.token].1, original);

            tokio::time::advance(Duration::from_secs(299)).await;
            assert!(matches!(
                paths
                    .wait(None, Some(first.token.clone()), Some(1), None)
                    .await,
                Err(PathError::InvalidRequest)
            ));
            tokio::time::advance(Duration::from_secs(1)).await;
            assert!(matches!(resume(0).await, Err(PathError::UnknownToken)));
            assert!(paths.barriers.lock().is_empty());
            assert!(matches!(
                paths.vfs.wait_sync_barrier(original, Instant::now()).await,
                Err(BarrierError::UnknownToken)
            ));
            let finished = paths
                .wait(Some(".".into()), None, Some(0), None)
                .await
                .unwrap();
            assert_eq!(finished.outcome, WaitOutcome::Truncated);
            assert!(paths.barriers.lock().is_empty());
        });
    }

    #[test]
    fn ipc_v6_shutdown_interrupts_active_wait() {
        let fixture = ContractVfsFixture::new("ipc-v6-stop").unwrap();
        let source = ipc_v6_source(&fixture);
        let dir = studiofs_test_support::workspace_target_tempdir("v6-stop-");
        fixture.runtime().block_on(async {
            let (host, discovery) = LocalDiagnosticsHost::start_for_test(&Handle::current(),dir.path(),"stop",source.clone()).unwrap();
            let client = LocalDiagnosticsClient::new(discovery.clone());
            let mut pending = Box::pin(client.send(DiagnosticsRequest::WaitSynced {
                auth_token: discovery.auth_token, path:Some(".".into()),token:None,node_budget:None,step_timeout:None,
            }));
            let paths = source.path_diagnostics().unwrap();
            tokio::time::timeout(Duration::from_secs(2), async {
                tokio::select! {
                    _ = paths.started.notified() => {}
                    _ = &mut pending => panic!("wait ended before shutdown"),
                }
                host.stop().await;
                assert!(matches!(pending.await,Ok(DiagnosticsResponse::Error{code,..}) if code=="mount_gone"));
            }).await.expect("mount shutdown must not wait for the five-second step");
        });
    }

    #[tokio::test]
    async fn ipc_v6_rejects_mismatched_identity_before_status() {
        let dir = studiofs_test_support::workspace_target_tempdir("v6-identity-");
        let mut source = static_source();
        source.session.pid = std::process::id();
        let (host, mut discovery) = LocalDiagnosticsHost::start_for_test(
            &Handle::current(),
            dir.path(),
            "identity",
            Arc::new(source),
        )
        .unwrap();
        discovery.volume_uuid.push_str("-other");
        let client = LocalDiagnosticsClient::new(discovery.clone());
        let result = client
            .send(DiagnosticsRequest::PathStatus {
                auth_token: discovery.auth_token,
                path: Some(".".into()),
                recursive: false,
                node_budget: None,
                cursor: None,
            })
            .await;
        host.stop().await;
        assert!(matches!(result, Ok(DiagnosticsResponse::Error{code,..}) if code=="mount_gone"));
    }
}
