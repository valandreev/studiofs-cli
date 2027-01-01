use super::*;
use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite};

impl LocalEvidenceReader {
    pub(super) async fn request(
        &self,
        limit: Option<usize>,
    ) -> Option<(LocalDiagnosticsDiscovery, Value)> {
        self.request_for(limit, None, None).await
    }

    pub(super) async fn request_for(
        &self,
        limit: Option<usize>,
        tray_pid: Option<u32>,
        cycle: Option<&DiscoveryCycle>,
    ) -> Option<(LocalDiagnosticsDiscovery, Value)> {
        if self.volume.is_empty() || (self.uuid.is_empty() && tray_pid.is_none()) {
            return None;
        }
        let end = tokio::time::Instant::now() + DEADLINE;
        tokio::time::timeout_at(end, async {
            // As in status_sample, check UUID conflicts before opening the
            // endpoint, even on the first poll without a pinned identity.
            let uuid = (!self.uuid.is_empty()).then_some(self.uuid.as_str());
            let (candidate, fatal) = match cycle {
                Some(cycle) => cycle.initial(self, uuid, tray_pid).await?,
                None => self.select_record(uuid, tray_pid).await?,
            };
            let (d, fatal) = if uuid.is_none() {
                self.select_record(Some(&candidate.volume_uuid), tray_pid)
                    .await?
            } else {
                (candidate, fatal)
            };
            let stream = connect(&d).await?;
            let reply = exchange(stream, &d, limit, DEADLINE).await?;
            let (confirmed, still_fatal) =
                self.select_record(Some(&d.volume_uuid), tray_pid).await?;
            if confirmed != d
                || fatal != still_fatal
                || (fatal && reply["synchronization"]["state"]["pg_sync"]["lifecycle"] != "fatal")
                || tokio::time::Instant::now() >= end
            {
                return None;
            }
            Some((d, reply))
        })
        .await
        .ok()
        .flatten()
    }

    /// Bootstrap a path query without opening the local metadata database.
    /// The caller pins the returned UUID and confirms the record with select.
    pub(crate) async fn path_session(
        root: &Path,
        volume: &str,
    ) -> Option<LocalDiagnosticsDiscovery> {
        let reader = Self::new(root, volume, "", None);
        Some(reader.select_record(None, None).await?.0)
    }

    /// Select a single active owner record for a pinned volume. The path
    /// client checks the authenticated identity again on each connection.
    pub(crate) async fn select(&self) -> Option<LocalDiagnosticsDiscovery> {
        if self.volume.is_empty() || self.uuid.is_empty() {
            return None;
        }
        Some(self.select_record(Some(&self.uuid), None).await?.0)
    }

    /// A busy redb may leave status with only the volume name. Resolve a
    /// unique active record, then pin its UUID for both checks around Health.
    /// Never expose an unverified record to cache or expert detail readers.
    pub(crate) async fn status_sample(
        root: &Path,
        volume: &str,
        uuid: Option<&str>,
    ) -> Option<(LocalDiagnosticsDiscovery, DiagnosticsHealthSnapshot)> {
        tokio::time::timeout(DEADLINE, async {
            let mut reader = Self::new(root, volume, uuid.unwrap_or_default(), None);
            if uuid.is_none() {
                reader.uuid = reader.select_record(None, None).await?.0.volume_uuid;
            }
            let (session, value) = reader.request(None).await?;
            let health: DiagnosticsHealthSnapshot = serde_json::from_value(value).ok()?;
            (health.generated_unix_ms >= session.started_unix_ms
                && (health.write_path.publisher_pid == 0
                    || health.write_path.publisher_pid == session.pid))
                .then_some((session, health))
        })
        .await
        .ok()
        .flatten()
    }

    async fn select_record(
        &self,
        uuid: Option<&str>,
        tray_pid: Option<u32>,
    ) -> Option<(LocalDiagnosticsDiscovery, bool)> {
        let mut selected = None;
        self.scan(|path, raw, volume, owner_uuid| {
            if volume != self.volume {
                return uuid.is_none_or(|id| owner_uuid != Some(id)).then_some(());
            }
            if selected.is_some() {
                return None;
            }
            let record = utils::MountRecordInfo::deserialize(raw).ok()?;
            selected =
                Some(self.validate_record(path, record, uuid, tray_pid, now_unix_millis())?);
            Some(())
        })
        .await?;
        selected
    }

    async fn scan(
        &self,
        mut visit: impl FnMut(PathBuf, &Value, &str, Option<&str>) -> Option<()>,
    ) -> Option<()> {
        #[cfg(all(test, unix))]
        {
            let (passes, reads) = DISCOVERY_WORK.get();
            DISCOVERY_WORK.set((passes + 1, reads));
        }
        let mut entries = tokio::fs::read_dir(&self.mounts).await.ok()?;
        for _ in 0..ENTRY_LIMIT {
            let Some(entry) = entries.next_entry().await.ok()? else {
                return Some(());
            };
            let path = entry.path();
            if path.extension().is_none_or(|ext| ext != "json") {
                continue;
            }
            match entry.file_type().await {
                Ok(kind) if kind.is_file() => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                _ => return None,
            }
            let lock = path.with_extension("lock");
            match tokio::fs::symlink_metadata(&lock).await {
                Ok(meta) if meta.is_file() => {}
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                _ => return None,
            }
            let file = match tokio::fs::File::open(&lock).await {
                Ok(file) => file.into_std().await,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                _ => return None,
            };
            match file.try_lock_shared() {
                Ok(()) => continue,
                Err(fs::TryLockError::WouldBlock) => {}
                Err(fs::TryLockError::Error(_)) => return None,
            }
            #[cfg(all(test, unix))]
            {
                let (passes, reads) = DISCOVERY_WORK.get();
                DISCOVERY_WORK.set((passes, reads + 1));
            }
            let mut bytes = Vec::new();
            match tokio::fs::File::open(&path).await {
                Ok(file) => file,
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => continue,
                _ => return None,
            }
            .take(RECORD_LIMIT + 1)
            .read_to_end(&mut bytes)
            .await
            .ok()?;
            if bytes.len() as u64 > RECORD_LIMIT {
                return None;
            }
            let raw: Value = serde_json::from_slice(&bytes).ok()?;
            if is_snapshot(&raw) || is_snapshot(&raw["diagnostics"]) {
                continue;
            }
            let volume = raw["volume"].as_str()?.trim();
            if volume.is_empty() {
                return None;
            }
            // Every reader requires consistent nonempty diagnostics identity,
            // even for foreign volumes. Only the owner needs the typed record.
            let discovery = &raw["diagnostics"];
            let owner_uuid = if discovery.is_null() {
                None
            } else {
                let id = discovery["volume_uuid"].as_str()?;
                if discovery["volume"].as_str()? != volume || id.trim().is_empty() {
                    return None;
                }
                Some(id)
            };
            visit(path, &raw, volume, owner_uuid)?;
        }
        entries.next_entry().await.ok()?.is_none().then_some(())
    }

    fn validate_record(
        &self,
        path: PathBuf,
        r: utils::MountRecordInfo,
        uuid: Option<&str>,
        tray_pid: Option<u32>,
        observed: u64,
    ) -> Option<(LocalDiagnosticsDiscovery, bool)> {
        let lock = path.with_extension("lock");
        if r.volume != self.volume
            || path != utils::mount_record_path_in_mounts_dir(&self.mounts, &r.mount_point, "json")
            || lock != utils::mount_record_path_in_mounts_dir(&self.mounts, &r.mount_point, "lock")
        {
            return None;
        }
        let d = r.diagnostics?;
        let endpoint = endpoint_for(
            &self.mounts,
            &utils::sanitize_mount_point(&r.mount_point),
            r.pid,
        );
        // Attached mounts persist Failed during fatal metadata sync. Only
        // their own tray can corroborate this state with authenticated Health.
        let fatal = tray_pid == Some(r.pid)
            && r.status == utils::MountRecordStatus::Failed
            && r.sync_lifecycle.as_deref() == Some("fatal");
        if tray_pid.is_some_and(|pid| pid != r.pid)
            || !(fatal
                || matches!(
                    r.status,
                    utils::MountRecordStatus::Mounted
                        | utils::MountRecordStatus::Live
                        | utils::MountRecordStatus::Degraded
                ))
            || d.pid == 0
            || d.pid != r.pid
            || d.volume != self.volume
            || d.volume_uuid.trim().is_empty()
            || uuid.is_some_and(|id| d.volume_uuid != id)
            || d.mount_point.is_empty()
            || d.mount_point != r.mount_point
            || d.cache_path.is_empty()
            || r.cache_path.is_some_and(|path| path != d.cache_path)
            || d.endpoint != endpoint
            || d.protocol_version != DIAGNOSTICS_DISCOVERY_VERSION
            || d.session_id.is_empty()
            || d.auth_token.is_empty()
            || d.started_unix_ms == 0
            || d.started_unix_ms > observed
        {
            return None;
        }
        Some((d, fatal))
    }
}

/// One aggregate poll. Only requests already underway when enumeration
/// starts can share it. Queued readers, retries and confirmations scan afresh.
#[derive(Default)]
pub(crate) struct DiscoveryCycle {
    started: AtomicBool,
    snapshot: tokio::sync::OnceCell<Option<DiscoverySnapshot>>,
}

#[derive(Default)]
struct DiscoverySnapshot {
    mounts: PathBuf,
    records: HashMap<String, Option<(PathBuf, utils::MountRecordInfo, u64)>>,
    conflicts: HashSet<String>,
}

impl DiscoveryCycle {
    async fn initial(
        &self,
        reader: &LocalEvidenceReader,
        uuid: Option<&str>,
        pid: Option<u32>,
    ) -> Option<(LocalDiagnosticsDiscovery, bool)> {
        if self.started.load(Ordering::Acquire) {
            return reader.select_record(uuid, pid).await;
        }
        let snapshot = self
            .snapshot
            .get_or_init(|| async {
                // Give sibling tasks a chance to join without waiting for any peer.
                tokio::task::yield_now().await;
                self.started.store(true, Ordering::Release);
                DiscoverySnapshot::read(reader).await
            })
            .await
            .as_ref()?;
        if snapshot.mounts != reader.mounts {
            return reader.select_record(uuid, pid).await;
        }
        if uuid.is_some_and(|id| snapshot.conflicts.contains(id)) {
            return None;
        }
        let (path, record, observed) = snapshot.records.get(&reader.volume)?.as_ref()?;
        reader.validate_record(path.clone(), record.clone(), uuid, pid, *observed)
    }
}

impl DiscoverySnapshot {
    async fn read(reader: &LocalEvidenceReader) -> Option<Self> {
        let mut snapshot = Self {
            mounts: reader.mounts.clone(),
            ..Self::default()
        };
        let mut seen = HashSet::new();
        reader
            .scan(|path, raw, volume, uuid| {
                if let Some(id) = uuid
                    && !seen.insert(id.to_owned())
                {
                    snapshot.conflicts.insert(id.to_owned());
                }
                // Keep invalid or duplicate owners local to their own volume.
                snapshot
                    .records
                    .entry(volume.to_owned())
                    .and_modify(|entry| *entry = None)
                    .or_insert_with(|| {
                        Some((
                            path,
                            utils::MountRecordInfo::deserialize(raw).ok()?,
                            now_unix_millis(),
                        ))
                    });
                Some(())
            })
            .await?;
        Some(snapshot)
    }
}

pub(crate) fn is_snapshot(value: &Value) -> bool {
    if !value["snapshot_id"].is_null() {
        return true;
    }
    let path = value["cache_path"]
        .as_str()
        .unwrap_or_default()
        .replace('\\', "/")
        .to_ascii_lowercase();
    let parts = path
        .split('/')
        .filter(|s| !s.is_empty())
        .collect::<Vec<_>>();
    parts
        .windows(3)
        .any(|p| p[0] == "snapshot-v2" && p[1] == "mount-runtime" && p[2].starts_with("smount-"))
}

#[cfg(unix)]
async fn connect(d: &LocalDiagnosticsDiscovery) -> Option<UnixStream> {
    let LocalDiagnosticsEndpoint::UnixSocket { path } = &d.endpoint;
    let stream = UnixStream::connect(path).await.ok()?;
    let peer = stream.peer_cred().ok()?;
    if peer
        .pid()
        .is_some_and(|pid| u32::try_from(pid).ok() != Some(d.pid))
    {
        return None;
    }
    Some(stream)
}

#[cfg(windows)]
async fn connect(
    d: &LocalDiagnosticsDiscovery,
) -> Option<tokio::net::windows::named_pipe::NamedPipeClient> {
    let LocalDiagnosticsEndpoint::WindowsNamedPipe { name } = &d.endpoint;
    connect_named_pipe_with_retry(name).await.ok()
}

pub(super) async fn frame<S: AsyncRead + AsyncWrite + Unpin>(
    stream: &mut BufReader<S>,
    request: DiagnosticsRequest,
) -> Option<Value> {
    let mut bytes = serde_json::to_vec(&request).ok()?;
    bytes.push(b'\n');
    if bytes.len() > MAX_DIAGNOSTICS_REQUEST_FRAME_BYTES {
        return None;
    }
    stream.get_mut().write_all(&bytes).await.ok()?;
    stream.get_mut().flush().await.ok()?;
    bytes.clear();
    stream
        .take(FRAME_LIMIT as u64)
        .read_until(b'\n', &mut bytes)
        .await
        .ok()?;
    if bytes.last() != Some(&b'\n') {
        return None;
    }
    serde_json::from_slice(&bytes).ok()
}

pub(super) async fn exchange<S: AsyncRead + AsyncWrite + Unpin>(
    stream: S,
    d: &LocalDiagnosticsDiscovery,
    limit: Option<usize>,
    timeout: Duration,
) -> Option<Value> {
    tokio::time::timeout(timeout, async move {
        let mut stream = BufReader::new(stream);
        let mut reply = frame(
            &mut stream,
            DiagnosticsRequest::SessionInfo {
                auth_token: d.auth_token.clone(),
                max_protocol_version: None,
            },
        )
        .await?;
        if reply["type"] != "session_info" || is_snapshot(&reply["session"]) {
            return None;
        }
        let s: DiagnosticsSessionInfo = serde_json::from_value(reply["session"].take()).ok()?;
        if s.protocol_version != d.protocol_version || !d.matches_session(&s) {
            return None;
        }
        let auth_token = d.auth_token.clone();
        if let Some(limit) = limit {
            let reply = frame(
                &mut stream,
                DiagnosticsRequest::RuntimeSummary { auth_token, limit },
            )
            .await?;
            (reply["type"] == "runtime_summary").then_some(reply)
        } else {
            let mut reply = frame(&mut stream, DiagnosticsRequest::Health { auth_token }).await?;
            (reply["type"] == "health").then(|| reply["health"].take())
        }
    })
    .await
    .ok()
    .flatten()
}
