use super::*;
use crate::vfs::tests::make_unstarted_test_vfs;
use policy::{Action, Operation::Rename, Slot};
use std::{sync::atomic::AtomicBool, time::Duration};
use studiofs_data::store::S3CredentialHolder;
use tokio::{
    io::{AsyncBufReadExt, AsyncWriteExt, BufReader},
    net::TcpListener,
    sync::Notify,
};

const CHUNK: u64 = 4 << 20;
const SIZE: u64 = 10 * CHUNK + 5;

#[derive(Default)]
struct Server {
    endpoint: String,
    reads: Mutex<Vec<Range<u64>>>,
    changed: AtomicBool,
    size: Mutex<Option<u64>>,
    requests: AtomicU64,
    heads: AtomicU64,
    lists: AtomicU64,
    healthy_heads: AtomicU64,
    fail: Mutex<Option<&'static str>>,
    pause_head: AtomicBool,
    pause_list: AtomicBool,
    stale_empty: AtomicBool,
    empty_checks: AtomicU64,
    same_tag: AtomicBool,
    churn: AtomicBool,
    full_body: AtomicBool,
    head_failure: Mutex<Option<&'static str>>,
    pause: AtomicBool,
    started: Notify,
    resume: Notify,
}

impl Server {
    fn provider(&self) -> S3 {
        S3::new(
            &self.endpoint,
            "test",
            "bucket",
            "",
            S3CredentialHolder::new("fixture".into(), "fixture".into()),
        )
        .unwrap()
    }
    async fn serve(&self, listener: &TcpListener) {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut stream).lines();
            let request = lines.next_line().await.unwrap().unwrap();
            self.requests.fetch_add(1, Ordering::SeqCst);
            let mut range = None;
            let mut condition = None;
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("range: bytes=") {
                    let (start, end) = value.split_once('-').unwrap();
                    range = Some(start.parse::<u64>().unwrap()..end.parse::<u64>().unwrap() + 1);
                }
                if let Some(value) = line.strip_prefix("if-match: ") {
                    condition = Some(value.to_owned());
                }
            }
            let version = if self.changed.load(Ordering::SeqCst) {
                "v2"
            } else {
                "v1"
            };
            let next_tag = format!("tag-{}", self.heads.load(Ordering::SeqCst));
            let tag = if self.churn.load(Ordering::SeqCst) {
                &next_tag
            } else if version == "v2" && !self.same_tag.load(Ordering::SeqCst) {
                "new"
            } else {
                "tag"
            };
            let size = self.size.lock().unwrap_or(SIZE);
            let headers = format!("ETag: \"{tag}\"\r\nx-amz-version-id: {version}");
            let mut body = Vec::new();
            let reply = if request.starts_with("GET /bucket?")
                || request.starts_with("GET /bucket/?")
            {
                self.lists.fetch_add(1, Ordering::SeqCst);
                if self.pause_list.load(Ordering::SeqCst) {
                    self.started.notify_one();
                    self.resume.notified().await;
                }
                body = format!("<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated><Contents><Key>bad%3F</Key><Size>1</Size></Contents><Contents><Key>healthy</Key><Size>1</Size></Contents><Contents><Key>z</Key><Size>{SIZE}</Size></Contents></ListBucketResult>").into_bytes();
                format!("200 OK\r\nContent-Length: {}", body.len())
            } else if request == "HEAD /bucket/healthy HTTP/1.1" {
                self.healthy_heads.fetch_add(1, Ordering::SeqCst);
                format!("200 OK\r\nContent-Length: 1\r\n{headers}")
            } else if request == "GET /bucket/healthy HTTP/1.1" {
                assert!(condition.is_some());
                self.started.notify_one();
                self.resume.notified().await;
                body.push(b'H');
                format!(
                    "206 Partial Content\r\nContent-Length: 1\r\nContent-Range: bytes 0-0/1\r\n{headers}"
                )
            } else if request == "HEAD /bucket/z HTTP/1.1" {
                self.heads.fetch_add(1, Ordering::SeqCst);
                if self.pause_head.load(Ordering::SeqCst) {
                    self.started.notify_one();
                    self.resume.notified().await;
                }
                if self.stale_empty.swap(false, Ordering::SeqCst) {
                    "200 OK\r\nContent-Length: 0\r\nETag: \"empty\"\r\nx-amz-version-id: old".into()
                } else if let Some(status) = *self.head_failure.lock() {
                    format!("{status}\r\nContent-Length: 0")
                } else {
                    format!("200 OK\r\nContent-Length: {size}\r\n{headers}")
                }
            } else if request == "GET /bucket/z HTTP/1.1" && range.is_none() {
                self.empty_checks.fetch_add(1, Ordering::SeqCst);
                if size == 0 {
                    assert_eq!(condition.unwrap(), format!("\"{tag}\""));
                    format!("200 OK\r\nContent-Length: 0\r\n{headers}")
                } else {
                    assert_eq!(condition.unwrap(), "\"empty\"");
                    "412 Precondition Failed\r\nContent-Length: 0".into()
                }
            } else {
                assert!(request == "GET /bucket/z HTTP/1.1" && condition.is_some());
                let span = range.unwrap();
                assert!(span.end - span.start <= 4 * CHUNK);
                self.reads.lock().push(span.clone());
                if self.pause.load(Ordering::SeqCst) {
                    self.started.notify_one();
                    self.resume.notified().await;
                }
                if self.full_body.load(Ordering::SeqCst) {
                    body = vec![b'!'; size as usize];
                    format!("200 OK\r\nContent-Length: {size}\r\n{headers}")
                } else if let Some(status) = *self.fail.lock() {
                    format!("{status}\r\nContent-Length: 0")
                } else if condition.unwrap() != format!("\"{tag}\"") {
                    "412 Precondition Failed\r\nContent-Length: 0".into()
                } else {
                    assert!(span.end <= size);
                    body = if version == "v2" {
                        vec![b'Z'; (span.end - span.start) as usize]
                    } else {
                        span.clone().map(|i| b'a' + (i % 26) as u8).collect()
                    };
                    format!(
                        "206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{size}\r\n{headers}",
                        body.len(),
                        span.start,
                        span.end - 1
                    )
                }
            };
            stream
                .write_all(format!("HTTP/1.1 {reply}\r\nConnection: close\r\n\r\n").as_bytes())
                .await
                .unwrap();
            let _ = stream.write_all(&body).await;
        }
    }
}

fn fixture(test: impl AsyncFnOnce(&Projection<'_, S3>, &RangeCache, &Server, Ino)) {
    with_server(false, async |_, _, view, cache, server, ino| {
        test(&view, &cache, server, ino).await
    });
}

fn with_server(
    snapshot: bool,
    test: impl AsyncFnOnce(
        &Arc<StudioVfs>,
        &studiofs_meta::RedbMetaEngine,
        Projection<'_, S3>,
        RangeCache,
        &Server,
        Ino,
    ),
) {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-read-");
    let cache = RangeCache::open(temp.path(), 24 << 20, 16).unwrap();
    let (rt, mut vfs, meta) = make_unstarted_test_vfs(&temp, "byos-read");
    if snapshot {
        Arc::get_mut(&mut vfs).unwrap().snapshot_roots = Some(Arc::default());
    }
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let server = Server {
            endpoint: format!("http://{}", listener.local_addr().unwrap()),
            ..Default::default()
        };
        let parent = vfs.mkdir(ROOT_INO, b"parent", 0, 0, 0o755).unwrap().ino;
        let view = Projection::new(
            &vfs,
            parent,
            "Mount",
            uuid::Uuid::nil(),
            Identity {
                attachment: [1; 16],
                generation: 1,
            },
            server.provider(),
        )
        .unwrap();

        let run = async {
            let ino = view.lookup(view.root, b"z").await.unwrap().ino;
            test(&vfs, &meta, view, cache, &server, ino).await;
        };
        tokio::select! {
            () = run => {},
            // A refreshed follower can issue LIST and HEAD while a GET is paused.
            () = server.serve(&listener) => unreachable!(),
            () = server.serve(&listener) => unreachable!(),
            () = tokio::time::sleep(Duration::from_secs(20)) => panic!("loopback timed out"),
        }
    });
}

#[test]
fn positioned_range_reads() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(file.read(1, 3).await.unwrap(), &b"bcd"[..]);
        assert_eq!(file.read(0, 4).await.unwrap(), &b"abcd"[..]);
        assert!(matches!(
            file.read(0, u32::MAX).await,
            Err(ReadError::Cache(ranges::Error::InvalidRange))
        ));
        assert_eq!(
            server.reads.lock().as_slice(),
            std::slice::from_ref(&(0..CHUNK))
        );
        let expected: Vec<_> = (CHUNK - 2..CHUNK + 3)
            .map(|i| b'a' + (i % 26) as u8)
            .collect();
        assert_eq!(file.read(CHUNK - 2, 5).await.unwrap(), expected);
        assert_eq!(
            file.read(SIZE - 1, 20).await.unwrap(),
            vec![b'a' + ((SIZE - 1) % 26) as u8]
        );
        assert!(file.read(SIZE, 1).await.unwrap().is_empty());
        assert!(file.read(u64::MAX, 32).await.unwrap().is_empty());
        assert!(file.read(CHUNK * 3, 0).await.unwrap().is_empty());
        assert_eq!(
            *server.reads.lock(),
            [0..CHUNK, CHUNK..2 * CHUNK, 10 * CHUNK..SIZE]
        );
        assert_eq!(view.vfs.open_count(ino), 0);
        assert!(view.vfs.pending_uploads_for_inode(ino).is_empty());
        assert!(view.vfs.sync_meta().get_attr(ino).is_err());
    });
}

#[test]
fn changed_mixed_read_cannot_fall_back_to_warm_bytes() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        let prior = file.read(0, 1).await.unwrap();
        server.changed.store(true, Ordering::SeqCst);
        assert_eq!(file.read(CHUNK - 1, 2).await.unwrap(), &b"ZZ"[..]);
        assert_eq!(file.read(0, 1).await.unwrap(), &b"Z"[..]);
        assert_eq!(prior, &b"a"[..]);
        assert_eq!(
            *server.reads.lock(),
            [0..CHUNK, CHUNK..2 * CHUNK, 0..2 * CHUNK]
        );
        assert_eq!(server.heads.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn replacement_discards_both_cold_and_warm_chunks() {
    replace_between_ranges(false);
}

#[test]
fn refresh_between_ranges_restarts_without_a_spurious_missing_object() {
    replace_between_ranges(true);
}

fn replace_between_ranges(refresh: bool) {
    shared(async |vfs, view, server, ino| {
        let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        // The warm middle chunk separates two GETs within one VFS request.
        vfs.read(ino, CHUNK, 1).await.unwrap();
        let mut bytes = vec![0; CHUNK as usize + 2];
        server.pause.store(true, Ordering::SeqCst);
        let (read, ()) = tokio::join!(vfs.read_into_fh(fh, ino, CHUNK - 1, &mut bytes), async {
            server.started.notified().await;
            // The first response has already selected its old version.
            server.changed.store(true, Ordering::SeqCst);
            if refresh {
                view.refresh().unwrap();
            }
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
        });
        assert_eq!(read.unwrap() as usize, bytes.len());
        assert!(bytes.iter().all(|&b| b == b'Z'));
        let mut expected = vec![CHUNK..2 * CHUNK, 0..CHUNK];
        if !refresh {
            expected.push(2 * CHUNK..3 * CHUNK);
        }
        expected.push(0..3 * CHUNK);
        assert_eq!(*server.reads.lock(), expected);
        vfs.release_fh(fh).await.unwrap();
    });
}

#[test]
fn replacement_shares_refresh_and_payload_among_readers() {
    shared(async |vfs, _, server, ino| {
        server.changed.store(true, Ordering::SeqCst);
        server.pause.store(true, Ordering::SeqCst);
        let (first, others) = tokio::join!(vfs.read(ino, 0, 1), async {
            server.started.notified().await;
            let others = async {
                tokio::join!(
                    vfs.read(ino, 1, 1),
                    vfs.read(ino, CHUNK, 1),
                    vfs.read(ino, CHUNK + 1, 1)
                )
            };
            tokio::pin!(others);
            assert!(futures::poll!(&mut others).is_pending());
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
            others.await
        });
        for result in [first, others.0, others.1, others.2] {
            assert_eq!(result.unwrap(), &b"Z"[..]);
        }
        assert_eq!(server.heads.load(Ordering::SeqCst), 2);
        // The second cold chunk may reach the provider before or after
        // the first 412. Each chunk needs exactly one replacement GET.
        assert!((3..=4).contains(&server.reads.lock().len()));
    });
}

#[test]
fn replacement_survives_one_lagging_head() {
    shared(async |vfs, _, server, ino| {
        // Force 412 and hold the first HEAD after it has selected v1.
        *server.fail.lock() = Some("412 Precondition Failed");
        server.pause_head.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(vfs.read(ino, 0, 1), async {
            server.started.notified().await;
            *server.fail.lock() = None;
            server.changed.store(true, Ordering::SeqCst);
            server.pause_head.store(false, Ordering::SeqCst);
            server.resume.notify_one();
        });
        assert_eq!(result.unwrap(), &b"Z"[..]);
        assert_eq!(server.reads.lock().len(), 2);
        assert_eq!(server.heads.load(Ordering::SeqCst), 3);
    });
}

#[test]
fn replacement_fences_refresh_and_reconnect_during_head() {
    for reconnect in [false, true] {
        shared(async |vfs, view, server, ino| {
            server.changed.store(true, Ordering::SeqCst);
            server.pause_head.store(true, Ordering::SeqCst);
            let (result, ()) = tokio::join!(vfs.read(ino, 0, 1), async {
                server.started.notified().await;
                if reconnect {
                    let ticket = view.suspend();
                    assert!(view.resume_verified(&ticket, view.identity));
                } else {
                    view.refresh().unwrap();
                }
                server.pause_head.store(false, Ordering::SeqCst);
                server.resume.notify_one();
            });
            if reconnect {
                assert!(matches!(result, Err(VfsError::Io(e)) if e.kind() == ErrorKind::NotFound));
                assert_eq!(server.reads.lock().len(), 1);
            } else {
                assert_eq!(result.unwrap(), &b"Z"[..]);
            }
        });
    }
}

#[test]
fn replacement_rejects_full_body_without_cache_admission() {
    fixture(async |view, cache, server, ino| {
        *server.size.lock() = Some(32);
        view.refresh().unwrap();
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        server.full_body.store(true, Ordering::SeqCst);
        assert!(matches!(
            file.read(1, 2).await,
            Err(ReadError::Cache(ranges::Error::Provider(Error::Protocol)))
        ));
        assert_eq!(cache.usage(), 0);
        server.full_body.store(false, Ordering::SeqCst);
        assert_eq!(file.read(1, 2).await.unwrap(), &b"bc"[..]);
        assert_eq!(server.reads.lock().len(), 2);
    });
}

#[test]
fn replacement_exhaustion_is_a_blocking_io_error() {
    shared(async |vfs, _, server, ino| {
        server.churn.store(true, Ordering::SeqCst);
        let mut buf = [42; 1];
        let err = vfs.read_into(ino, 0, &mut buf).await.unwrap_err();
        assert_eq!(
            crate::classify_vfs_error(&err),
            crate::BridgeVfsErrorKind::GenericFailure
        );
        assert_eq!(buf, [42]);
        assert_eq!(server.reads.lock().len(), 3);
        assert_eq!(server.heads.load(Ordering::SeqCst), 3);
    });
}

#[test]
fn replacement_missing_invalidates_warm_bytes_and_allows_reupload() {
    shared(async |vfs, view, server, ino| {
        let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let mut buf = [0];
        vfs.read_into_fh(fh, ino, 0, &mut buf).await.unwrap();
        *server.fail.lock() = Some("404 Missing");
        *server.head_failure.lock() = Some("404 Missing");
        for offset in [CHUNK, 0] {
            let err = vfs
                .read_into_fh(fh, ino, offset, &mut buf)
                .await
                .unwrap_err();
            assert_eq!(
                crate::classify_vfs_error(&err),
                crate::BridgeVfsErrorKind::NotFound
            );
            assert_eq!(buf, [b'a']);
        }
        assert_eq!(view.report.contact(), Contact::Ready);
        *server.head_failure.lock() = None;
        *server.fail.lock() = None;
        server.changed.store(true, Ordering::SeqCst);
        vfs.read_into_fh(fh, ino, 0, &mut buf).await.unwrap();
        assert_eq!(buf, [b'Z']);
        assert_eq!(view.report.contact(), Contact::Ready);
        vfs.release_fh(fh).await.unwrap();
    });
}

#[test]
fn replacement_deadline_includes_first_get_and_refresh() {
    shared(async |vfs, view, server, ino| {
        server.changed.store(true, Ordering::SeqCst);
        server.pause.store(true, Ordering::SeqCst);
        server.pause_head.store(true, Ordering::SeqCst);
        let request = vfs.read(ino, 0, 1);
        tokio::pin!(request);
        tokio::select! {
            _ = server.started.notified() => {}
            result = &mut request => panic!("GET did not pause: {result:?}"),
        }
        // Consume part of the deadline while the first conditional GET is held.
        assert!(
            tokio::time::timeout(Duration::from_secs(2), &mut request)
                .await
                .is_err()
        );
        server.resume.notify_one();
        tokio::select! {
            _ = server.started.notified() => {}
            result = &mut request => panic!("HEAD did not pause: {result:?}"),
        }
        let err = tokio::time::timeout(Duration::from_secs(4), request)
            .await
            .expect("refresh reset the five-second deadline")
            .unwrap_err();
        assert_eq!(
            crate::classify_vfs_error(&err),
            crate::BridgeVfsErrorKind::TimedOut
        );
        assert_eq!(view.report.contact(), Contact::Unreachable);
    });
}

#[test]
fn replacement_recomputes_eof() {
    for (size, expected) in [(SIZE + 5, 6), (SIZE - 1, 0), (0, 0), (SIZE, 1)] {
        fixture(async |view, cache, server, ino| {
            let file = view
                .open(cache, ino, OpenFlags::RDONLY, false)
                .await
                .unwrap()
                .unwrap();
            *server.size.lock() = Some(size);
            server.changed.store(true, Ordering::SeqCst);
            assert_eq!(file.read(SIZE - 1, 12).await.unwrap(), vec![b'Z'; expected]);
            assert_eq!(view.getattr(ino).await.unwrap().size, size);
            if size == 0 {
                assert!(file.read(0, 1).await.unwrap().is_empty());
                assert_eq!(server.empty_checks.load(Ordering::SeqCst), 1);
            }
            assert_eq!(server.reads.lock().len(), if expected == 0 { 1 } else { 2 });
        });
    }
}

#[test]
fn version_id_alone_separates_warm_ranges() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        file.read(0, 1).await.unwrap();
        server.same_tag.store(true, Ordering::SeqCst);
        server.changed.store(true, Ordering::SeqCst);
        assert_eq!(file.read(CHUNK - 1, 2).await.unwrap(), &b"ZZ"[..]);
        assert_eq!(server.heads.load(Ordering::SeqCst), 2);
    });
}

#[test]
fn lagging_head_cannot_restore_warm_bytes_after_an_exhausted_read() {
    shared(async |vfs, _, server, ino| {
        assert_eq!(vfs.read(ino, 0, 1).await.unwrap(), &b"a"[..]);
        *server.fail.lock() = Some("412 Precondition Failed");
        assert!(vfs.read(ino, CHUNK, 1).await.is_err());
        // A fresh HEAD still claims the rejected validator. A different
        // request for a previously warm chunk cannot trust it either.
        assert!(vfs.read(ino, 0, 1).await.is_err());
        *server.fail.lock() = None;
        server.changed.store(true, Ordering::SeqCst);
        assert_eq!(vfs.read(ino, 0, 1).await.unwrap(), &b"Z"[..]);
        let gets = server.reads.lock().len();
        assert_eq!(vfs.read(ino, 0, 1).await.unwrap(), &b"Z"[..]);
        assert_eq!(server.reads.lock().len(), gets);
    });
}

#[test]
fn rejected_validator_is_not_reused_on_lagging_head() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        *server.fail.lock() = Some("412 Precondition Failed");
        assert!(matches!(
            file.read(0, 1).await,
            Err(ReadError::VersionChanged)
        ));
        assert_eq!(server.heads.load(Ordering::SeqCst), 3);
        assert_eq!(server.reads.lock().len(), 1);
    });
}

#[test]
fn replacement_head_failure_preserves_error_kind() {
    for (status, expected) in [
        ("404 Missing", ErrorKind::NotFound),
        ("401 Unauthorized", ErrorKind::PermissionDenied),
        ("403 Forbidden", ErrorKind::PermissionDenied),
        ("500 Failure", ErrorKind::NotConnected),
    ] {
        fixture(async |view, cache, server, ino| {
            let file = view
                .open(cache, ino, OpenFlags::RDONLY, false)
                .await
                .unwrap()
                .unwrap();
            server.changed.store(true, Ordering::SeqCst);
            *server.head_failure.lock() = Some(status);
            assert!(
                matches!(file.read(0, 1).await, Err(ReadError::Vfs(VfsError::Io(e))) if e.kind() == expected)
            );
            assert_eq!(server.reads.lock().len(), 1);
        });
    }
}

#[test]
fn replacement_retry_is_bounded() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        server.changed.store(true, Ordering::SeqCst);
        *server.fail.lock() = Some("412 Precondition Failed");
        assert!(matches!(
            file.read(0, 1).await,
            Err(ReadError::VersionChanged)
        ));
        assert_eq!(server.reads.lock().len(), 2);
        assert_eq!(server.heads.load(Ordering::SeqCst), 3);
    });
}

#[test]
fn provider_failures_do_not_restart() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        for (status, expected) in [
            ("500 Failure", Error::Transport),
            ("401 Unauthorized", Error::AccessDenied),
            ("403 Forbidden", Error::AccessDenied),
            ("404 Missing", Error::NotFound),
        ] {
            *server.fail.lock() = Some(status);
            assert!(
                matches!(file.read(0,1).await, Err(ReadError::Cache(ranges::Error::Provider(e))) if e == expected)
            );
        }
        assert_eq!(server.reads.lock().len(), 4);
        // Each access denial invalidates the stat for the next call.
        assert_eq!(server.heads.load(Ordering::SeqCst), 3);
    });
}

#[test]
fn replacement_head_rechecks_access_and_retirement() {
    for retire in [false, true] {
        fixture(async |view, cache, server, ino| {
            let file = view
                .open(cache, ino, OpenFlags::RDONLY, false)
                .await
                .unwrap()
                .unwrap();
            server.changed.store(true, Ordering::SeqCst);
            server.pause_head.store(true, Ordering::SeqCst);
            let (result, ()) = tokio::join!(file.read(0, 1), async {
                server.started.notified().await;
                if retire {
                    assert!(view.retire(view.identity));
                } else {
                    view.vfs
                        .set_acl_rule(view.parent, "*", AccessLevel::NoAccess)
                        .unwrap();
                }
                server.resume.notify_one();
            });
            assert!(matches!(result, Err(ReadError::Vfs(_))));
            assert_eq!(server.reads.lock().len(), 1);
        });
    }
}

#[test]
fn retirement_and_acl_block_warm_and_pending_reads() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        file.read(0, 1).await.unwrap();
        view.vfs
            .set_acl_rule(view.parent, "*", AccessLevel::NoAccess)
            .unwrap();
        assert!(matches!(
            file.read(0, 1).await,
            Err(ReadError::Vfs(VfsError::Io(_) | VfsError::Meta(_)))
        ));
        view.vfs
            .set_acl_rule(view.parent, "*", AccessLevel::ReadOnly)
            .unwrap();
        server.pause.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(file.read(CHUNK, 1), async {
            server.started.notified().await;
            assert!(view.retire(view.identity));
            server.resume.notify_one();
        });
        assert!(result.is_err());
        assert!(file.read(0, 1).await.is_err());
        assert!(
            view.open(cache, ino, OpenFlags::RDONLY, false)
                .await
                .is_err()
        );
        assert_eq!(server.reads.lock().len(), 2);
    });
}

#[test]
fn readonly_source_and_ordinary_copy_and_proxy() {
    fixture(async |view, cache, server, ino| {
        for (flags, trunc) in [
            (OpenFlags::WRONLY, false),
            (OpenFlags::RDWR, false),
            (OpenFlags::APPEND, false),
            (OpenFlags::RDONLY, true),
        ] {
            assert!(
                matches!(view.open(cache,ino,flags,trunc).await,Err(VfsError::Io(e)) if e.kind()==ErrorKind::ReadOnlyFilesystem)
            );
        }
        assert!(server.reads.lock().is_empty());
        let source = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        use crate::vfs::OsCacheParticipation;
        assert_eq!(
            view.vfs.file_data_cache_participation(source.ino),
            OsCacheParticipation::Disabled
        );
        let copy = source.read(1, 3).await.unwrap();
        let vfs = view.vfs;
        for (name, data) in [(b"copy".as_slice(), copy.as_ref()), (b"proxy", b"local")] {
            let local = vfs.create(view.parent, name, 0, 0, 0o644).unwrap().ino;
            assert!(
                view.open(cache, local, OpenFlags::RDWR, false)
                    .await
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                vfs.file_data_cache_participation(local),
                OsCacheParticipation::Enabled
            );
            let fh = vfs.open_file(local, OpenFlags::RDWR, false).unwrap();
            assert_eq!(
                vfs.write_fh(fh, local, 0, data).await.unwrap() as usize,
                data.len()
            );
            vfs.release_fh(fh).await.unwrap();
            assert_eq!(vfs.read(local, 0, 32).await.unwrap(), data);
            let a = Slot(view.root, b"z");
            let b = Slot(view.parent, name);
            for op in [Rename(a, b), Rename(b, a)] {
                assert!(
                    matches!(view.route(op),Err(VfsError::Io(e)) if e.kind()==ErrorKind::ReadOnlyFilesystem)
                );
            }
            assert_eq!(
                view.route(policy::Operation::Write(local)).unwrap(),
                Action::Local
            );
        }
        assert_eq!(server.reads.lock().len(), 1);
    });
}

#[test]
fn revoked_read_still_invalidates_changed_validator() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        file.read(0, 1).await.unwrap();
        server.changed.store(true, Ordering::SeqCst);
        server.pause.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(file.read(CHUNK, 1), async {
            server.started.notified().await;
            view.vfs
                .set_acl_rule(view.parent, "*", AccessLevel::NoAccess)
                .unwrap();
            server.resume.notify_one();
        });
        assert!(matches!(result, Err(ReadError::Vfs(_))));
        view.vfs
            .set_acl_rule(view.parent, "*", AccessLevel::ReadOnly)
            .unwrap();
        server.pause.store(false, Ordering::SeqCst);
        assert_eq!(file.read(0, 1).await.unwrap(), &b"Z"[..]);
    });
}

#[test]
fn refresh_during_range_restarts_with_fresh_stat() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        server.pause.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(file.read(0, 1), async {
            server.started.notified().await;
            server.changed.store(true, Ordering::SeqCst);
            view.refresh().unwrap();
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
        });
        assert_eq!(result.unwrap(), &b"Z"[..]);
        assert_eq!(server.reads.lock().len(), 2);
    });
}

#[test]
fn reconnect_fences_pending_and_warm_reads_until_verified() {
    fixture(async |view, cache, server, ino| {
        let file = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        file.read(0, 1).await.unwrap();
        server.pause.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(file.read(CHUNK, 1), async {
            server.started.notified().await;
            let ticket = view.suspend();
            assert!(file.read(0, 1).await.is_err());
            assert!(
                view.open(cache, ino, OpenFlags::RDONLY, false)
                    .await
                    .is_err()
            );
            assert!(view.refresh().is_err());
            assert!(!view.resume_verified(
                &ticket,
                Identity {
                    attachment: [2; 16],
                    ..view.identity
                }
            ));
            assert!(view.resume_verified(&ticket, view.identity));
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
        });
        assert!(result.is_err());
        server.changed.store(true, Ordering::SeqCst);
        assert_eq!(file.read(0, 1).await.unwrap(), &b"Z"[..]);
        let ticket = view.suspend();
        assert!(view.retire(view.identity));
        assert!(!view.resume_verified(&ticket, view.identity));
        assert!(file.read(0, 1).await.is_err());
    });
}

#[test]
fn same_slot_reattach_never_redirects_pending_or_old_handle() {
    fixture(async |view, cache, server, ino| {
        let old = view
            .open(cache, ino, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        old.read(0, 1).await.unwrap();
        server.pause.store(true, Ordering::SeqCst);
        let (pending, next) = tokio::join!(old.read(CHUNK, 1), async {
            server.started.notified().await;
            assert!(view.retire(view.identity));
            let next = Projection::new(
                view.vfs,
                view.parent,
                &view.name,
                uuid::Uuid::nil(),
                Identity {
                    generation: 2,
                    ..view.identity
                },
                server.provider(),
            )
            .unwrap();
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
            next
        });
        assert!(pending.is_err());
        let fresh = next.lookup(next.root, b"z").await.unwrap().ino;
        assert_ne!(fresh, ino);
        assert!(
            next.open(cache, ino, OpenFlags::RDONLY, false)
                .await
                .is_err()
        );
        let new = next
            .open(cache, fresh, OpenFlags::RDONLY, false)
            .await
            .unwrap()
            .unwrap();
        // Even identical provider validators must miss across generations.
        assert_eq!(new.read(0, 1).await.unwrap(), &b"a"[..]);
        for offset in [0, 2 * CHUNK, SIZE] {
            assert!(old.read(offset, 1).await.is_err());
        }
        assert_eq!(server.reads.lock().len(), 3);
        assert_eq!(cache.usage(), 2 * (CHUNK + 32));
        assert!(!view.reclaim_batch(cache).await.unwrap());
        assert_eq!(cache.usage(), CHUNK + 32);
        new.read(0, 1).await.unwrap();
        assert_eq!(server.reads.lock().len(), 3);
    });
}

#[test]
fn detach_during_open_stat_denies_handle() {
    fixture(async |view, cache, server, ino| {
        view.refresh().unwrap();
        server.pause_head.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(view.open(cache, ino, OpenFlags::RDONLY, false), async {
            server.started.notified().await;
            assert!(view.retire(view.identity));
            server.resume.notify_one();
        });
        assert!(result.is_err());
        assert!(server.reads.lock().is_empty());
    });
}

fn shared(test: impl AsyncFnOnce(&Arc<StudioVfs>, &Projection<'_, S3>, &Server, Ino)) {
    shared_with_meta(async |vfs, _, view, server, ino| test(vfs, view, server, ino).await);
}

fn shared_with_meta(
    test: impl AsyncFnOnce(
        &Arc<StudioVfs>,
        &studiofs_meta::RedbMetaEngine,
        &Projection<'_, S3>,
        &Server,
        Ino,
    ),
) {
    with_server(false, async |vfs, meta, view, cache, server, ino| {
        let registry = registry::Registry::new(vec![view]).unwrap();
        let view = registry.owner(ino).unwrap();
        assert!(
            vfs.byos
                .files
                .set(namespace::Files {
                    index: parking_lot::RwLock::new(registry.index),
                    cache
                })
                .is_ok()
        );
        assert_eq!(vfs.lookup(view.root, b"z").unwrap().ino, ino);
        test(vfs, meta, &view, server, ino).await;
    });
}

#[test]
fn shared_projected_ranges_and_copy() {
    shared(async |vfs, view, server, ino| {
        let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        assert_eq!(vfs.open_count(ino), 1);
        assert_eq!(
            vfs.file_data_cache_participation(ino),
            crate::vfs::OsCacheParticipation::Disabled
        );
        let mut buf = [0; 3];
        assert_eq!(vfs.read_into_fh(fh, ino, 1, &mut buf).await.unwrap(), 3);
        assert_eq!(&buf, b"bcd");
        assert_eq!(vfs.read(ino, 1, 3).await.unwrap(), &buf[..]);
        assert_eq!(vfs.read_into(ino, 1, &mut buf).await.unwrap(), 3);
        assert_eq!(server.reads.lock().len(), 1);
        let mut large = vec![0; CHUNK as usize + 7];
        assert_eq!(
            vfs.read_into_fh(fh, ino, CHUNK - 2, &mut large)
                .await
                .unwrap() as usize,
            large.len()
        );
        assert!(
            large
                .iter()
                .enumerate()
                .all(|(i, b)| *b == b'a' + ((CHUNK - 2 + i as u64) % 26) as u8)
        );
        assert_eq!(
            vfs.read_into_fh(fh, ino, SIZE - 1, &mut buf).await.unwrap(),
            1
        );
        assert_eq!(vfs.read_into_fh(fh, ino, SIZE, &mut buf).await.unwrap(), 0);
        vfs.flush_fh(fh).await.unwrap();
        vfs.fsync_fh(fh).await.unwrap();
        let local = vfs.create(view.parent, b"copy", 0, 0, 0o644).unwrap().ino;
        let dst = vfs.open_file(local, OpenFlags::RDWR, false).unwrap();
        assert!(vfs.read_into_fh(dst, ino, 0, &mut buf).await.is_err());
        assert!(vfs.read_into_fh(fh, local, 0, &mut buf).await.is_err());
        vfs.read_into_fh(fh, ino, 1, &mut buf).await.unwrap();
        vfs.write_fh(dst, local, 0, &buf).await.unwrap();
        vfs.release_fh(dst).await.unwrap();
        assert_eq!(vfs.read(local, 0, 3).await.unwrap(), &b"bcd"[..]);
        vfs.release_fh(fh).await.unwrap();
        assert!(vfs.read_into_fh(fh, ino, 0, &mut buf).await.is_err());
        assert_eq!(vfs.open_count(ino), 0);
        assert!(vfs.sync_meta().get_attr(ino).is_err());
        assert!(!vfs.inode_has_pending_local_state(ino));
        assert!(vfs.pending_uploads_for_inode(ino).is_empty());
    });
}

#[test]
fn shared_projected_open_errors() {
    shared(async |vfs, view, server, ino| {
        for (flags, trunc) in [
            (OpenFlags::WRONLY, false),
            (OpenFlags::RDWR, false),
            (OpenFlags::APPEND, false),
            (OpenFlags::WRONLY | OpenFlags::APPEND, false),
            (OpenFlags::RDWR | OpenFlags::APPEND, false),
            (OpenFlags::RDONLY, true),
        ] {
            assert!(
                matches!(vfs.open_file(ino,flags,trunc),Err(VfsError::Io(e)) if e.kind()==ErrorKind::ReadOnlyFilesystem)
            );
        }
        let append = vfs
            .open_file(ino, OpenFlags::RDONLY | OpenFlags::APPEND, false)
            .expect("read-only access takes precedence over append");
        assert!(matches!(
            vfs.write_fh(append, ino, 0, b"x").await,
            Err(VfsError::Io(e)) if e.kind() == ErrorKind::ReadOnlyFilesystem
        ));
        let mut last = [0; 5];
        assert_eq!(
            vfs.read_into_fh(append, ino, SIZE - 5, &mut last)
                .await
                .unwrap(),
            5
        );
        assert_eq!(&last, b"wxyza");
        vfs.release_fh(append).await.unwrap();
        assert!(
            matches!(vfs.open_file(view.root,OpenFlags::RDONLY,false),Err(VfsError::Io(e)) if e.kind()==ErrorKind::IsADirectory)
        );
        let fh = vfs
            .open_file_with_known_attr(&vfs.getattr(ino).unwrap(), OpenFlags::RDONLY, false)
            .unwrap();
        let mut buf = [42; 8];
        *server.fail.lock() = Some("403 Forbidden");
        assert!(
            matches!(vfs.read_into_fh(fh,ino,0,&mut buf).await,Err(VfsError::Io(e)) if e.kind()==ErrorKind::PermissionDenied)
        );
        assert_eq!(buf, [42; 8]);
        *server.fail.lock() = Some("206 Partial Content");
        assert!(vfs.read_into_fh(fh, ino, 0, &mut buf).await.is_err());
        assert_eq!(buf, [42; 8]);
        vfs.release_fh_with_deferred_last_handle_barrier(fh, &tokio::runtime::Handle::current());
        assert_eq!(vfs.open_count(ino), 0);
    });
}

#[test]
fn shared_projected_retire_and_replace() {
    shared(async |vfs, view, server, ino| {
        let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let mut buf = [0; 1];
        vfs.read_into_fh(fh, ino, 0, &mut buf).await.unwrap();
        server.pause.store(true, Ordering::SeqCst);
        let (result, ()) = tokio::join!(vfs.read_into_fh(fh, ino, CHUNK, &mut buf), async {
            server.started.notified().await;
            assert!(view.retire(view.identity));
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
        });
        assert!(result.is_err());
        assert!(vfs.read_into_fh(fh, ino, 0, &mut buf).await.is_err());
        let next = Projection::new(
            vfs,
            view.parent,
            &view.name,
            uuid::Uuid::nil(),
            Identity {
                attachment: [2; 16],
                generation: 2,
            },
            server.provider(),
        )
        .unwrap();
        let fresh = next.lookup(next.root, b"z").await.unwrap().ino;
        *vfs.byos.files.get().unwrap().index.write() =
            registry::Registry::new(vec![next]).unwrap().index;
        assert!(vfs.open_file(ino, OpenFlags::RDONLY, false).is_err());
        assert!(vfs.read_into_fh(fh, ino, 0, &mut buf).await.is_err());
        assert!(vfs.read_into_fh(fh, fresh, 0, &mut buf).await.is_err());
        let new = vfs.open_file(fresh, OpenFlags::RDONLY, false).unwrap();
        assert_eq!(vfs.read_into_fh(new, fresh, 0, &mut buf).await.unwrap(), 1);
        assert_eq!(server.reads.lock().len(), 3);
        vfs.release_fh(fh).await.unwrap();
        vfs.release_fh(new).await.unwrap();
    });
}

#[test]
fn shared_projected_cancel_close_and_restart() {
    shared(async |vfs, _, server, ino| {
        let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let other = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let mut buf = [42; 2];
        server.pause.store(true, Ordering::SeqCst);
        tokio::select! {
            _ = server.started.notified() => {}
            _ = vfs.read_into_fh(fh,ino,0,&mut buf) => panic!("read did not pause"),
        }
        assert_eq!(buf, [42; 2]);
        server.resume.notify_one();
        let (pending, ()) = tokio::join!(vfs.read_into_fh(fh, ino, 0, &mut buf), async {
            server.started.notified().await;
            vfs.release_fh(fh).await.unwrap();
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
        });
        assert!(pending.is_err());
        assert_eq!(buf, [42; 2]);
        assert_eq!(vfs.open_count(ino), 1);
        server.changed.store(true, Ordering::SeqCst);
        assert_eq!(
            vfs.read_into_fh(other, ino, CHUNK, &mut buf).await.unwrap(),
            2
        );
        assert_eq!(&buf, b"ZZ");
        assert_eq!(vfs.read_into_fh(other, ino, 0, &mut buf).await.unwrap(), 2);
        assert_eq!(&buf, b"ZZ");
        vfs.release_fh(other).await.unwrap();
    });
}

#[test]
fn shared_projected_sync_open_and_warm_permissions() {
    use crate::vfs::{OsCacheParticipation, OsCacheReason};
    shared(async |vfs, view, server, ino| {
        let open = || {
            std::thread::scope(|scope| {
                scope
                    .spawn(|| vfs.open_file(ino, OpenFlags::RDONLY, false))
                    .join()
                    .unwrap()
            })
        };
        let fh = open().unwrap();
        assert_eq!(
            vfs.prepare_os_cache_open(fh, OsCacheParticipation::Enabled)
                .reason(),
            OsCacheReason::Disabled
        );
        let mut buf = [0; 1];
        vfs.read_into_fh(fh, ino, 0, &mut buf).await.unwrap();
        vfs.set_acl_rule(view.parent, "*", AccessLevel::NoAccess)
            .unwrap();
        assert!(open().is_err());
        assert!(vfs.read_into_fh(fh, ino, 0, &mut buf).await.is_err());
        vfs.set_acl_rule(view.parent, "*", AccessLevel::ReadOnly)
            .unwrap();
        assert_eq!(vfs.read_into_fh(fh, ino, 0, &mut buf).await.unwrap(), 1);
        assert_eq!(server.reads.lock().len(), 1);
        view.refresh().unwrap();
        assert!(matches!(open(), Err(VfsError::WouldBlock)));
        assert!(matches!(
            vfs.lookup(view.root, b"z"),
            Err(VfsError::WouldBlock)
        ));
        assert_eq!(vfs.open_count(ino), 1);
        vfs.release_fh(fh).await.unwrap();
    });
}

#[test]
fn shared_projected_policy_strict_sync() {
    shared(async |vfs, view, server, ino| {
        let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let heads = server.heads.load(Ordering::SeqCst);
        vfs.set_acl_rule(view.parent, "*", AccessLevel::NoAccess)
            .unwrap();
        vfs.flush_fh(fh).await.unwrap();
        assert!(matches!(
            vfs.fsync_fh(fh).await,
            Err(VfsError::Meta(studiofs_meta::MetaError::InodeNotFound(parent))) if parent == view.parent
        ));
        vfs.set_acl_rule(view.parent, "*", AccessLevel::ReadOnly)
            .unwrap();
        assert!(
            !vfs.fsync_fh_with_outcome(fh)
                .await
                .unwrap()
                .flushed_local_dirty_state
        );
        let ticket = view.suspend();
        assert!(
            matches!(vfs.fsync_fh(fh).await, Err(VfsError::Io(e)) if e.kind() == ErrorKind::NotFound)
        );
        assert!(view.resume_verified(&ticket, view.identity));
        vfs.fsync_fh(fh).await.unwrap();
        assert!(view.retire(view.identity));
        assert!(
            matches!(vfs.fsync_fh(fh).await, Err(VfsError::Io(e)) if e.kind() == ErrorKind::NotFound)
        );
        vfs.flush_fh(fh).await.unwrap();
        vfs.release_fh(fh).await.unwrap();
        assert_eq!(vfs.open_count(ino), 0);
        assert_eq!(server.heads.load(Ordering::SeqCst), heads);
        assert!(server.reads.lock().is_empty());
    });
}

#[test]
fn shared_projected_policy_inode_sync() {
    shared(async |vfs, view, _, ino| {
        vfs.fsync(ino, false).await.unwrap();
        vfs.fsync(ino, true).await.unwrap();
        assert!(view.retire(view.identity));
        assert!(
            matches!(vfs.fsync(ino, false).await, Err(VfsError::Io(e)) if e.kind() == ErrorKind::NotFound)
        );
    });
}

#[test]
fn shared_projected_policy_snapshot_excludes_file_index() {
    with_server(true, async |vfs, _, view, cache, server, ino| {
        let parent = view.parent;
        let registry = registry::Registry::new(vec![view]).unwrap();
        assert!(
            vfs.byos
                .files
                .set(namespace::Files {
                    index: parking_lot::RwLock::new(registry.index),
                    cache
                })
                .is_ok()
        );
        assert!(vfs.projections().is_none());
        let local = vfs.create(parent, b"ordinary", 0, 0, 0o644).unwrap().ino;
        let fh = vfs.open_file(local, OpenFlags::RDONLY, false).unwrap();
        let mut buf = [42; 1];
        assert_eq!(vfs.read_into_fh(fh, local, 0, &mut buf).await.unwrap(), 0);
        vfs.fsync_fh(fh).await.unwrap();
        vfs.release_fh(fh).await.unwrap();
        assert!(matches!(
            vfs.open_file(ino, OpenFlags::RDONLY, false),
            Err(VfsError::OperationNotSupported)
        ));
        assert!(matches!(
            vfs.read(ino, 0, 1).await,
            Err(VfsError::OperationNotSupported)
        ));
        assert!(matches!(
            vfs.read_into(ino, 0, &mut buf).await,
            Err(VfsError::OperationNotSupported)
        ));
        assert_eq!(buf, [42; 1]);
        assert!(server.reads.lock().is_empty());
    });
}

#[test]
fn shared_projected_maintenance_counts_only_ordinary_copy() {
    use studiofs_meta::trash::MetaVolumeSettings;

    shared_with_meta(async |vfs, meta, view, server, ino| {
        meta.compare_and_set_logical_quota_bytes(0, Some(8))
            .unwrap()
            .unwrap();
        let fh = vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap();
        let mut bytes = [0; 3];
        assert_eq!(vfs.read_into_fh(fh, ino, 0, &mut bytes).await.unwrap(), 3);
        assert_eq!(&bytes, b"abc");
        let requests = server.requests.load(Ordering::SeqCst);
        assert!(requests >= 3); // LIST, HEAD and ranged GET.
        assert_eq!(vfs.logical_quota_status().unwrap().unwrap().used_bytes, 0);
        let copy = vfs.create(view.parent, b"copy", 0, 0, 0o644).unwrap().ino;
        let dst = vfs.open_file(copy, OpenFlags::RDWR, false).unwrap();
        vfs.write_fh(dst, copy, 0, &bytes).await.unwrap();
        vfs.release_fh(dst).await.unwrap();
        assert_eq!(vfs.statfs().unwrap().files, 3);
        assert_eq!(vfs.capacity_bytes().unwrap().free_bytes, 5);

        // fsck scans both the inode table and the reachable namespace.
        let engine = vfs.sync_meta();
        let attrs = engine.list_inode_attrs().unwrap();
        assert_eq!(attrs.len(), 3);
        assert!(attrs.iter().any(|a| a.ino == copy && a.size == 3));
        let entries = engine.readdir(view.parent).unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].ino, copy);

        // Backup's ordered cursor and the local snapshot export.
        let path = engine.path_snapshot().unwrap();
        let mut children = path.ordered_children(view.parent, b"", "fixture").unwrap();
        let child = children.next().unwrap().unwrap();
        assert_eq!(child.name, b"copy");
        assert_eq!(child.attr.unwrap().ino, copy);
        assert!(children.next().is_none());
        let snapshot = meta.export_snapshot().unwrap();
        let mut ids: Vec<_> = snapshot.inodes.iter().map(|row| row.0).collect();
        ids.sort_unstable();
        assert_eq!(ids, [ROOT_INO, view.parent, copy]);

        // Janitor must retain exactly the ordinary payload.
        let uploads = vfs.pending_uploads_for_inode(copy);
        assert_eq!(uploads.len(), 1);
        assert_eq!(
            engine.get_referenced_object_ids().unwrap(),
            [uploads[0].1].into()
        );
        assert_eq!(server.requests.load(Ordering::SeqCst), requests);
        vfs.release_fh(fh).await.unwrap();
    });
}

#[test]
fn isolated_rejections_preserve_healthy_stat_listing_and_reads() {
    for status in [
        "403 Forbidden",
        "401 Unauthorized",
        "412 Precondition Failed",
        "404 Missing",
    ] {
        shared(async |vfs, view, server, ino| {
            let healthy = view.lookup(view.root, b"healthy").await.unwrap().ino;
            let report = view.epoch().unwrap().omissions.lock().status();
            assert_eq!(report.0, 1);
            let heads = server.heads.load(Ordering::SeqCst);
            let lists = server.lists.load(Ordering::SeqCst);
            *server.fail.lock() = Some(status);
            // Hold an already-started read across all ten rejections.
            let mut read = Box::pin(vfs.read(healthy, 0, 1));
            tokio::select! {
                _ = server.started.notified() => {}
                result = &mut read => panic!("healthy GET did not pause: {result:?}"),
            }
            for _ in 0..10 {
                assert!(vfs.read(ino, 0, 1).await.is_err());
                assert_eq!(view.epoch().unwrap().omissions.lock().status(), report);
                assert_eq!(view.getattr(healthy).await.unwrap().size, 1);
            }
            let counts = (
                server.lists.load(Ordering::SeqCst) - lists,
                server.heads.load(Ordering::SeqCst) - heads,
                server.healthy_heads.load(Ordering::SeqCst) - 1,
            );
            eprintln!("{status} (LIST, rejected HEAD, healthy HEAD) = {counts:?}");
            assert_eq!(
                counts,
                match status {
                    "404 Missing" => (10, 9, 0),
                    "412 Precondition Failed" => (0, 29, 0),
                    _ => (0, 9, 0),
                }
            );
            server.resume.notify_one();
            assert_eq!(read.await.unwrap(), &b"H"[..]);
            for _ in 0..10 {
                assert_eq!(vfs.read(healthy, 0, 1).await.unwrap(), &b"H"[..]);
            }
            assert_eq!(view.report.contact(), Contact::Ready);
        });
    }
}

#[test]
fn isolated_refresh_restarts_shared_ranges_for_both_readers() {
    shared(async |vfs, view, server, ino| {
        vfs.read(ino, CHUNK, 1).await.unwrap();
        server.pause.store(true, Ordering::SeqCst);
        let (leader, follower) = tokio::join!(vfs.read(ino, CHUNK - 1, CHUNK as u32 + 2), async {
            server.started.notified().await;
            live::tests::install_test_store(vfs);
            vfs.refresh_external_listing("parent/Mount").unwrap();
            view.getattr(ino).await.unwrap();
            let mut follower = Box::pin(vfs.read(ino, 0, 1));
            assert!(futures::poll!(&mut follower).is_pending());
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
            follower.await
        });
        assert_eq!(leader.unwrap().len(), CHUNK as usize + 2);
        assert_eq!(follower.unwrap(), &b"a"[..]);
    });
}

#[test]
fn isolated_cancelled_leader_has_one_successor() {
    for refresh in [false, true] {
        shared(async |vfs, view, server, ino| {
            server.pause.store(true, Ordering::SeqCst);
            let mut leader = Box::pin(vfs.read(ino, 0, 1));
            tokio::select! {
                _ = server.started.notified() => {}
                result = &mut leader => panic!("GET did not pause: {result:?}"),
            }
            if refresh {
                live::tests::install_test_store(vfs);
                vfs.refresh_external_listing("parent/Mount").unwrap();
                view.getattr(ino).await.unwrap();
            }
            let mut followers =
                Box::pin(async { tokio::join!(vfs.read(ino, 0, 1), vfs.read(ino, 1, 1)) });
            assert!(futures::poll!(&mut followers).is_pending());
            drop(leader);
            server.pause.store(false, Ordering::SeqCst);
            server.resume.notify_one();
            let (a, b) = followers.await;
            assert_eq!(a.unwrap(), &b"a"[..]);
            assert_eq!(b.unwrap(), &b"b"[..]);
            assert_eq!(server.reads.lock().len(), 2);
        });
    }
}

#[test]
fn isolated_timeout_waiting_on_another_reader_preserves_health() {
    shared(async |vfs, view, server, ino| {
        server.pause.store(true, Ordering::SeqCst);
        let mut leader = Box::pin(vfs.read(ino, 0, 1));
        tokio::select! {
            _ = server.started.notified() => {}
            result = &mut leader => panic!("GET did not pause: {result:?}"),
        }
        // Keep the owner alive without polling its timer.
        let err = vfs.read(ino, 0, 1).await.unwrap_err();
        assert_eq!(
            crate::classify_vfs_error(&err),
            crate::BridgeVfsErrorKind::TimedOut
        );
        assert_eq!(server.reads.lock().len(), 1);
        assert_eq!(view.report.contact(), Contact::Ready);
    });
}

#[test]
fn isolated_foreign_refresh_does_not_spend_replacement_retries() {
    shared(async |vfs, view, server, ino| {
        view.refresh().unwrap();
        server.pause_head.store(true, Ordering::SeqCst);
        tokio::select! {
            result = vfs.read(ino, 0, 1) => assert_eq!(result.unwrap(), &b"a"[..]),
            () = async {
                for _ in 0..4 {
                    server.started.notified().await;
                    view.refresh().unwrap();
                    server.resume.notify_one();
                }
                server.pause_head.store(false, Ordering::SeqCst);
                std::future::pending::<()>().await;
            } => unreachable!(),
        }
        assert_eq!(server.heads.load(Ordering::SeqCst), 6);
    });
}

#[test]
fn isolated_exhausted_read_cannot_confirm_stale_eof() {
    shared(async |vfs, _, server, ino| {
        *server.fail.lock() = Some("412 Precondition Failed");
        assert!(vfs.read(ino, 0, 1).await.is_err());
        assert!(vfs.read(ino, SIZE, 1).await.is_err());
        *server.fail.lock() = None;
        *server.size.lock() = Some(SIZE + 1);
        server.changed.store(true, Ordering::SeqCst);
        assert_eq!(vfs.read(ino, SIZE, 1).await.unwrap(), &b"Z"[..]);
    });
}

#[test]
fn isolated_object_denial_does_not_reject_credentials() {
    shared(async |vfs, view, server, ino| {
        *server.fail.lock() = Some("403 Forbidden");
        assert!(vfs.read(ino, 0, 1).await.is_err());
        assert_eq!(view.report.contact(), Contact::Ready);
    });
}

#[test]
fn isolated_throttling_is_a_blocking_io_error() {
    for status in ["429 Too Many Requests", "503 Service Unavailable"] {
        shared(async |vfs, _, server, ino| {
            *server.fail.lock() = Some(status);
            let err = vfs.read(ino, 0, 1).await.unwrap_err();
            assert_eq!(
                crate::classify_vfs_error(&err),
                crate::BridgeVfsErrorKind::GenericFailure
            );
        });
    }
}

#[test]
fn isolated_rejected_head_fences_old_disk_hits() {
    for status in ["404 Missing", "403 Forbidden"] {
        shared(async |vfs, view, server, ino| {
            assert_eq!(vfs.read(ino, 0, 1).await.unwrap(), &b"a"[..]);
            view.refresh().unwrap();
            *server.head_failure.lock() = Some(status);
            assert!(vfs.read(ino, 0, 1).await.is_err());
            *server.head_failure.lock() = None;
            *server.fail.lock() = Some(status);
            // A lagging HEAD repeats the original validator. A cached hit
            // would bypass the continuing deletion or denial.
            assert!(vfs.read(ino, 0, 1).await.is_err());
            assert_eq!(server.reads.lock().len(), 2);
        });
    }
}

#[test]
fn stale_empty_head_after_failed_condition() {
    shared(async |vfs, _, server, ino| {
        server.changed.store(true, Ordering::SeqCst);
        server.stale_empty.store(true, Ordering::SeqCst);
        assert_eq!(vfs.read(ino, 0, 1).await.unwrap(), &b"Z"[..]);
        assert_eq!(server.empty_checks.load(Ordering::SeqCst), 1);
        assert_eq!(server.reads.lock().len(), 2);
    });
}

#[test]
fn stale_empty_head_after_deletion_and_reupload() {
    shared(async |vfs, view, server, ino| {
        view.refresh().unwrap();
        server.stale_empty.store(true, Ordering::SeqCst);
        assert!(vfs.read(ino, 0, 1).await.unwrap().is_empty());
        assert_eq!(server.empty_checks.load(Ordering::SeqCst), 0);
        view.refresh().unwrap();
        *server.head_failure.lock() = Some("404 Missing");
        assert!(vfs.read(ino, 0, 1).await.is_err());
        *server.head_failure.lock() = None;
        *server.size.lock() = Some(5);
        server.changed.store(true, Ordering::SeqCst);
        server.stale_empty.store(true, Ordering::SeqCst);
        assert_eq!(vfs.read(ino, 0, 1).await.unwrap(), &b"Z"[..]);
        assert_eq!(server.empty_checks.load(Ordering::SeqCst), 1);
    });
}

#[test]
fn metadata_timeout_during_head_reports_unreachable() {
    fixture(async |view, _, server, ino| {
        view.refresh().unwrap();
        server.pause_head.store(true, Ordering::SeqCst);
        let error = view.getattr(ino).await.unwrap_err();
        assert_eq!(
            crate::classify_vfs_error(&error),
            crate::BridgeVfsErrorKind::TimedOut
        );
        assert_eq!(view.report.contact(), Contact::Unreachable);
    });
}

#[test]
fn metadata_timeout_during_list_reports_unreachable() {
    fixture(async |view, _, server, _| {
        view.refresh().unwrap();
        server.pause_list.store(true, Ordering::SeqCst);
        let error = view.lookup(view.root, b"z").await.unwrap_err();
        assert_eq!(
            crate::classify_vfs_error(&error),
            crate::BridgeVfsErrorKind::TimedOut
        );
        assert_eq!(view.report.contact(), Contact::Unreachable);
    });
}

#[test]
fn metadata_timeout_waiting_for_another_listing_preserves_health() {
    fixture(async |view, _, server, _| {
        view.refresh().unwrap();
        server.pause_list.store(true, Ordering::SeqCst);
        let mut owner = Box::pin(view.lookup(view.root, b"z"));
        tokio::select! {
            _ = server.started.notified() => {}
            result = &mut owner => panic!("LIST did not pause: {result:?}"),
        }
        let error = view.entries(view.root, true).await.unwrap_err();
        assert_eq!(
            crate::classify_vfs_error(&error),
            crate::BridgeVfsErrorKind::TimedOut
        );
        assert_eq!(view.report.contact(), Contact::Ready);
    });
}
