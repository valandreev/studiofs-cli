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
    reads: Mutex<Vec<Range<u64>>>,
    changed: AtomicBool,
    pause: AtomicBool,
    started: Notify,
    resume: Notify,
}

impl Server {
    async fn serve(&self, listener: TcpListener) {
        loop {
            let (mut stream, _) = listener.accept().await.unwrap();
            let mut lines = BufReader::new(&mut stream).lines();
            let request = lines.next_line().await.unwrap().unwrap();
            let mut range = None;
            let mut conditioned = false;
            while let Some(line) = lines.next_line().await.unwrap() {
                if line.is_empty() {
                    break;
                }
                let line = line.to_ascii_lowercase();
                if let Some(value) = line.strip_prefix("range: bytes=") {
                    let (start, end) = value.split_once('-').unwrap();
                    range = Some(start.parse::<u64>().unwrap()..end.parse::<u64>().unwrap() + 1);
                }
                conditioned |= line == "if-match: \"tag\"";
            }
            let version = if self.changed.load(Ordering::SeqCst) {
                "v2"
            } else {
                "v1"
            };
            let headers = format!("ETag: \"tag\"\r\nx-amz-version-id: {version}");
            let mut body = Vec::new();
            let reply = if request.starts_with("GET /bucket?")
                || request.starts_with("GET /bucket/?")
            {
                body = format!("<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated><Contents><Key>z</Key><Size>{SIZE}</Size></Contents></ListBucketResult>").into_bytes();
                format!("200 OK\r\nContent-Length: {}", body.len())
            } else if request == "HEAD /bucket/z HTTP/1.1" {
                format!("200 OK\r\nContent-Length: {SIZE}\r\n{headers}")
            } else {
                assert!(request == "GET /bucket/z HTTP/1.1" && conditioned);
                let span = range.unwrap();
                assert!(span.end <= SIZE && span.end - span.start <= CHUNK);
                self.reads.lock().push(span.clone());
                if self.pause.load(Ordering::SeqCst) {
                    self.started.notify_one();
                    self.resume.notified().await;
                }
                if version == "v2" {
                    "412 Precondition Failed\r\nContent-Length: 0".into()
                } else {
                    body = span.clone().map(|i| b'a' + (i % 26) as u8).collect();
                    format!(
                        "206 Partial Content\r\nContent-Length: {}\r\nContent-Range: bytes {}-{}/{SIZE}\r\n{headers}",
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
    let temp = studiofs_test_support::workspace_target_tempdir("byos-read-");
    let cache = RangeCache::open(temp.path(), 24 << 20, 16).unwrap();
    let (rt, vfs, _meta) = make_unstarted_test_vfs(&temp, "byos-read");
    rt.block_on(async {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let provider = S3::new(
            &format!("http://{}", listener.local_addr().unwrap()),
            "test",
            "bucket",
            "",
            S3CredentialHolder::new("fixture".into(), "fixture".into()),
        )
        .unwrap();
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
            provider,
        )
        .unwrap();
        let server = Server::default();
        let run = async {
            let ino = view.lookup(view.root, b"z").await.unwrap().ino;
            test(&view, &cache, &server, ino).await;
        };
        tokio::select! {
            () = run => {},
            () = server.serve(listener) => unreachable!(),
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
        drop(file);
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
        file.read(0, 1).await.unwrap();
        server.changed.store(true, Ordering::SeqCst);
        assert!(matches!(
            file.read(CHUNK - 1, 2).await,
            Err(ReadError::VersionChanged)
        ));
        assert!(matches!(
            file.read(0, 1).await,
            Err(ReadError::VersionChanged)
        ));
        assert_eq!(*server.reads.lock(), [0..CHUNK, CHUNK..2 * CHUNK]);
    });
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
        assert!(matches!(
            file.read(0, 1).await,
            Err(ReadError::VersionChanged)
        ));
    });
}
