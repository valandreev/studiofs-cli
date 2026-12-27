//! One authenticated search per connection. The handler owns the walk until join.
use super::*;
use std::io;
use studiofs_meta::schema::FileType;
use studiofs_vfs::{
    PathSyncDetail, PathSyncState, VfsError, WalkEntry, WalkOptions,
    find::{FindFilters, SyncMatch},
};
use tokio::io::AsyncWrite;
use tokio::sync::mpsc;
use tokio_util::sync::CancellationToken;

pub(super) const MAX_SEARCHES: usize = 2;
const MAX_ENTRIES: usize = 128;

#[derive(Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub(super) struct FindRequest {
    pub auth_token: String,
    pub root: Vec<u8>,
    pub filters: FindFilters,
    pub node_budget: Option<usize>,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) enum Kind {
    #[serde(rename = "f")]
    File,
    #[serde(rename = "d")]
    Directory,
    #[serde(rename = "l")]
    Link,
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct FindEntry {
    pub rel_path: Vec<u8>,
    pub inode: u64,
    #[serde(rename = "type")]
    pub kind: Kind,
    pub size: u64,
    pub mtime_ns: i64,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sync_state: Option<PathSyncState>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub detail: Option<PathSyncDetail>,
}

impl From<&WalkEntry> for FindEntry {
    fn from(entry: &WalkEntry) -> Self {
        Self {
            rel_path: entry.rel_path.clone(),
            inode: entry.attr.ino,
            kind: match entry.attr.kind {
                FileType::RegularFile => Kind::File,
                FileType::Directory => Kind::Directory,
                FileType::Symlink => Kind::Link,
            },
            size: entry.attr.size,
            mtime_ns: entry.attr.mtime,
            sync_state: None,
            detail: None,
        }
    }
}

#[derive(Debug, Serialize, Deserialize)]
pub(crate) struct FindStats {
    pub visited: usize,
    pub matched: usize,
    pub truncated: bool,
}

fn error(code: &str, message: &str) -> DiagnosticsResponse {
    DiagnosticsResponse::Error {
        code: code.into(),
        message: message.into(),
    }
}

pub(super) fn unsupported() -> DiagnosticsResponse {
    error("unsupported", "find requires diagnostics protocol v7")
}

pub(super) async fn write_reply(
    writer: &mut (impl AsyncWrite + Unpin),
    reply: DiagnosticsResponse,
) -> Result<()> {
    let mut frame = serde_json::to_vec(&reply)?;
    frame.push(b'\n');
    writer.write_all(&frame).await?;
    writer.flush().await?;
    Ok(())
}

/// Include the delimiter in the budget. A failed write can only fill the
/// caller's fixed scratch slice, even for heavily escaped JSON.
pub(super) fn encode<'a>(value: &impl Serialize, scratch: &'a mut [u8]) -> Option<&'a [u8]> {
    let mut cursor = io::Cursor::new(&mut *scratch);
    serde_json::to_writer(&mut cursor, value).ok()?;
    io::Write::write_all(&mut cursor, b"\n").ok()?;
    let len = cursor.position() as usize;
    Some(&scratch[..len])
}

fn send_batch(
    entries: Vec<FindEntry>,
    scratch: &mut [u8],
    send: &mut impl FnMut(&[u8]) -> Result<(), paths::PathError>,
) -> Result<(), paths::PathError> {
    let batch = DiagnosticsResponse::FindBatch { entries };
    if let Some(frame) = encode(&batch, scratch) {
        send(frame)
    } else if let DiagnosticsResponse::FindBatch { mut entries } = batch
        && entries.len() > 1
    {
        // Split owned observations so encoding retries never resample a path.
        let right = entries.split_off(entries.len() / 2);
        send_batch(entries, scratch, send)?;
        send_batch(right, scratch, send)
    } else {
        Err(paths::PathError::TooLarge)
    }
}

fn batches(
    rows: &[WalkEntry],
    scratch: &mut [u8],
    mut select: impl FnMut(u64) -> Result<SyncMatch, paths::PathError>,
    send: &mut impl FnMut(&[u8]) -> Result<(), paths::PathError>,
) -> Result<usize, paths::PathError> {
    let mut matched = 0;
    for chunk in rows.chunks(MAX_ENTRIES) {
        let mut entries = Vec::with_capacity(chunk.len());
        for row in chunk {
            let status = match select(row.attr.ino)? {
                SyncMatch::Plain => None,
                SyncMatch::Selected(status) => Some(status),
                SyncMatch::Rejected => continue,
            };
            if row.rel_path.len() > scratch.len() {
                return Err(paths::PathError::TooLarge);
            }
            let mut entry = FindEntry::from(row);
            if let Some(status) = status {
                entry.sync_state = Some(status.state);
                entry.detail = status.detail;
            }
            entries.push(entry);
        }
        if !entries.is_empty() {
            matched += entries.len();
            send_batch(entries, scratch, send)?;
        }
    }
    Ok(matched)
}

fn walk(
    vfs: Arc<StudioVfs>,
    request: FindRequest,
    cancel: CancellationToken,
    tx: mpsc::Sender<Vec<u8>>,
) -> DiagnosticsResponse {
    let Ok(matcher) = request.filters.compile() else {
        return paths::PathError::InvalidRequest.response();
    };
    let options = WalkOptions {
        node_budget: request.node_budget,
        max_depth: matcher.max_depth(),
    };
    let mut scratch = Vec::new();
    let mut sink_error = None;
    let mut matched = 0;
    let result = vfs.walk_serving_view(
        &request.root,
        options,
        &cancel,
        |name, rel, depth, attr| matcher.matches(name, rel, depth, attr),
        |rows| {
            scratch.resize(MAX_DIAGNOSTICS_RESPONSE_FRAME_BYTES, 0);
            // The walker has released its snapshot. Sample live local state
            // here, without asking for object counts or a publication barrier.
            matched += batches(
                rows,
                &mut scratch,
                |ino| {
                    if !request.filters.sync_states.is_empty() && cancel.is_cancelled() {
                        return Err(paths::PathError::MountGone);
                    }
                    Ok(matcher.select_sync(|| vfs.inode_sync_status(ino)))
                },
                &mut |frame| {
                    if cancel.is_cancelled() {
                        return Err(paths::PathError::MountGone);
                    }
                    tx.blocking_send(frame.to_vec())
                        .map_err(|_| paths::PathError::MountGone)
                },
            )
            .map_err(|err| {
                sink_error = Some(err);
                io::Error::from(io::ErrorKind::Interrupted)
            })?;
            Ok(())
        },
    );
    if let Some(err) = sink_error {
        return err.response();
    }
    match result {
        Ok(stats) => DiagnosticsResponse::FindDone(FindStats {
            visited: stats.visited,
            matched,
            truncated: stats.truncated,
        }),
        Err(VfsError::InvalidName(_) | VfsError::NameTooLong(_)) => {
            paths::PathError::InvalidPath.response()
        }
        Err(_) if cancel.is_cancelled() => paths::PathError::MountGone.response(),
        Err(_) => error("find_failed", "cannot search the requested path"),
    }
}

pub(super) async fn serve(
    paths: &paths::PathDiagnostics,
    request: FindRequest,
    reader: &mut (impl AsyncBufRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    // Shutdown drains both permits. Never report that drain as contention.
    if paths.cancel.is_cancelled() {
        return Ok(());
    }
    let slot = paths.find_slots.try_acquire();
    if paths.cancel.is_cancelled() {
        return Ok(());
    }
    let Ok(_slot) = slot else {
        return write_reply(writer, error("busy", "mount search limit reached")).await;
    };
    let cancel = paths.cancel.child_token();
    let worker_cancel = cancel.clone();
    let vfs = paths.vfs.clone();
    let (tx, mut rx) = mpsc::channel(1);
    let worker = tokio::task::spawn_blocking(move || walk(vfs, request, worker_cancel, tx));
    // No more requests are allowed on this connection. Monitor EOF even
    // during a long run of nonmatches or a blocked socket write.
    let drained = tokio::select! {
        biased;
        _ = cancel.cancelled() => Ok(false),
        _ = reader.fill_buf() => Ok(false),
        result = async {
            while let Some(frame) = rx.recv().await {
                writer.write_all(&frame).await?;
                writer.flush().await?;
            }
            Ok::<_,io::Error>(true)
        } => result,
    };
    cancel.cancel();
    drop(rx); // wake blocking_send before joining, including on write failure
    let terminal = worker
        .await
        .unwrap_or_else(|_| error("find_failed", "search worker failed"));
    if drained? {
        tokio::select! {
            biased;
            _ = paths.cancel.cancelled() => {},
            result = write_reply(writer,terminal) => result?,
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use studiofs_meta::schema::InodeAttr;

    #[test]
    fn sync_state_splitting_samples_once_per_alias_and_omits_unselected_entries() {
        use studiofs_vfs::PathSyncStatus;
        let matcher = FindFilters {
            sync_states: vec![PathSyncState::Local],
            ..Default::default()
        }
        .compile()
        .unwrap();
        let rows = [(1, b'a'), (2, b'b'), (1, b'c')].map(|(ino, name)| WalkEntry {
            attr: InodeAttr::new_file(ino, 1, 0, 0, 0o600),
            rel_path: vec![name],
        });
        let mut sampled = Vec::new();
        let mut paths = Vec::new();
        // Two selected entries fit separately, never together.
        let matched = batches(
            &rows,
            &mut [0; 180],
            |ino| {
                Ok(matcher.select_sync(|| {
                    sampled.push(ino);
                    PathSyncStatus {
                        state: if ino == 1 {
                            PathSyncState::Local
                        } else {
                            PathSyncState::Unknown
                        },
                        detail: (ino == 1).then_some(PathSyncDetail::LocalOnly),
                    }
                }))
            },
            &mut |frame| {
                let DiagnosticsResponse::FindBatch { entries } =
                    serde_json::from_slice(frame).unwrap()
                else {
                    panic!("expected a batch")
                };
                assert_eq!(entries.len(), 1);
                assert_eq!(entries[0].sync_state, Some(PathSyncState::Local));
                assert_eq!(entries[0].detail, Some(PathSyncDetail::LocalOnly));
                paths.push(entries[0].rel_path.clone());
                Ok(())
            },
        )
        .unwrap();
        assert_eq!(sampled, [1, 2, 1]);
        assert_eq!(matched, 2);
        assert_eq!(paths, [b"a", b"c"]);
    }

    #[test]
    fn ipc_v7_exact_encoded_boundary_splits_once_and_rejects_one_oversize() {
        let rows = [1, 2].map(|ino| WalkEntry {
            attr: InodeAttr::new_file(ino, 1, 0, 0, 0o600),
            rel_path: vec![255, 254, 10, 34, 92, 255, 255],
        });
        let expected = |rows: &[WalkEntry]| {
            let mut bytes = serde_json::to_vec(&DiagnosticsResponse::FindBatch {
                entries: rows.iter().map(FindEntry::from).collect(),
            })
            .unwrap();
            bytes.push(b'\n');
            bytes
        };
        let pair = expected(&rows);
        let first = expected(&rows[..1]);
        let mut frames = Vec::new();
        for cap in [pair.len(), pair.len() - 1, first.len()] {
            frames.clear();
            batches(
                &rows,
                &mut vec![0; cap],
                |_| Ok(SyncMatch::Plain),
                &mut |frame| {
                    frames.push(frame.to_vec());
                    Ok(())
                },
            )
            .unwrap();
            if cap == pair.len() {
                assert_eq!(frames, std::slice::from_ref(&pair));
            } else {
                assert_eq!(frames, [first.clone(), expected(&rows[1..])]);
            }
        }
        assert!(matches!(
            batches(
                &rows[..1],
                &mut vec![0; first.len() - 1],
                |_| Ok(SyncMatch::Plain),
                &mut |_| panic!("must not emit")
            ),
            Err(paths::PathError::TooLarge)
        ));
    }
}
