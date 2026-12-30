//! Held Linux descriptors against a mutable ETag-only source.
use super::*;
use bytes::Bytes;
use http_body_util::Full;
use hyper::{Method, Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::fs::File;
use std::os::unix::fs::FileExt;

const CHUNK: usize = 4 << 20;
const SIZE: usize = 4 * CHUNK + 17;

struct Object {
    byte: u8,
    len: usize,
    switch_at: Option<usize>,
    failure: Option<u16>,
    heads: usize,
    hold_get: Option<std::sync::mpsc::Sender<tokio::sync::oneshot::Sender<()>>>,
    gets: Vec<(usize, String)>,
}

impl Object {
    fn replace(&mut self, byte: u8, len: usize) {
        self.byte = byte;
        self.len = len;
        self.failure = None;
    }

    fn answer(&mut self, request: Request<Incoming>) -> Response<Full<Bytes>> {
        let reply = Response::builder();
        if request
            .uri()
            .query()
            .is_some_and(|q| q.contains("list-type=2"))
        {
            let xml = format!(
                "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>\
                 <Contents><Key>source/take</Key><Size>{}</Size></Contents></ListBucketResult>",
                self.len
            );
            return reply.body(Full::new(xml.into())).unwrap();
        }
        assert_eq!(request.uri().path(), "/media/source/take");
        if request.method() == Method::HEAD {
            self.heads += 1;
            if let Some(status) = self.failure {
                return reply.status(status).body(Full::default()).unwrap();
            }
            return reply
                .header("etag", format!("\"{}\"", self.byte))
                .header("content-length", self.len)
                .body(Full::default())
                .unwrap();
        }
        assert_eq!(request.method(), Method::GET);
        let headers = request.headers();
        let (start, end) = headers["range"]
            .to_str()
            .unwrap()
            .strip_prefix("bytes=")
            .unwrap()
            .split_once('-')
            .unwrap();
        let start: usize = start.parse().unwrap();
        let end: usize = end.parse().unwrap();
        let condition = headers["if-match"].to_str().unwrap().to_owned();
        self.gets.push((start, condition.clone()));
        // Request barrier. Change the source before evaluating this specific
        // conditional range, after the preceding chunk has already been read.
        if self.switch_at == Some(start) {
            self.switch_at = None;
            self.replace(2, SIZE);
        }
        if let Some(status) = self.failure {
            return reply.status(status).body(Full::default()).unwrap();
        }
        let tag = format!("\"{}\"", self.byte);
        if condition != tag {
            return reply.status(412).body(Full::default()).unwrap();
        }
        assert!(start <= end && end < self.len);
        reply
            .status(206)
            .header("etag", tag)
            .header("content-range", format!("bytes {start}-{end}/{}", self.len))
            .body(Full::new(vec![self.byte; end + 1 - start].into()))
            .unwrap()
    }
}

async fn serve(object: Arc<Mutex<Object>>) -> Source {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let endpoint = format!("http://{}", listener.local_addr().unwrap());
    // The per-test runtime owns the listener and each connection.
    tokio::spawn(async move {
        while let Ok((stream, _)) = listener.accept().await {
            let object = object.clone();
            tokio::spawn(async move {
                let service = service_fn(|request| {
                    let mut state = object.lock().unwrap();
                    let before = state.gets.len();
                    let response = state.answer(request);
                    let hold = (state.gets.len() != before)
                        .then(|| state.hold_get.take())
                        .flatten();
                    async move {
                        if let Some(started) = hold {
                            let (resume, paused) = tokio::sync::oneshot::channel();
                            started.send(resume).unwrap();
                            let _ = tokio::time::timeout(Duration::from_secs(8), paused).await;
                        }
                        Ok::<_, std::convert::Infallible>(response)
                    }
                });
                let _ = http1::Builder::new()
                    .serve_connection(TokioIo::new(stream), service)
                    .await;
            });
        }
    });
    Source {
        endpoint,
        bucket: "media".into(),
        prefix: "source".into(),
        access: "fixture".into(),
    }
}

fn check_read(file: &File, offset: usize, expected: &[u8]) {
    let mut buf = [0xff; 16];
    let n = file.read_at(&mut buf, offset as u64).unwrap();
    assert_eq!(&buf[..n], expected);
    assert!(buf[n..].iter().all(|&b| b == 0xff));
}

fn follow_warm(file: &File, byte: u8, object: &Mutex<Object>) {
    let (heads, gets) = {
        let mut state = object.lock().unwrap();
        state.replace(byte, 7);
        (state.heads, state.gets.len())
    };
    let start = Instant::now();
    eventually("held descriptor observes a fresh HEAD", || {
        let mut buf = [0; 7];
        let n = file.read_at(&mut buf, 0).unwrap();
        assert!(
            start.elapsed() < Duration::from_secs(8),
            "stat remained stale"
        );
        n == 7 && buf == [byte; 7]
    });
    let state = object.lock().unwrap();
    assert_eq!(state.heads, heads + 1);
    assert_eq!(state.gets.len(), gets + 1);
}

fn mounted_replacement(metadata: &str) {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-replace-");
    let volume = format!("byos-{}", Uuid::new_v4().simple());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let object = Arc::new(Mutex::new(Object {
        byte: 1,
        len: SIZE,
        switch_at: None,
        failure: None,
        heads: 0,
        hold_get: None,
        gets: Vec::new(),
    }));
    let source = runtime.block_on(serve(object.clone()));
    let (a, _peer) = activated_pair(temp.path(), &volume, metadata, &runtime, &source);
    let connected = a.connect("media", &source, "fixture");
    assert!(connected.status.success(), "{}", text(&connected));
    let mut file = File::open(a.path("media/take")).unwrap();

    // Warm only the middle chunk. Linux splits this single read(2) into
    // requests. Completed requests survive the later conditional failure.
    check_read(&file, CHUNK, &[1; 16]);
    object.lock().unwrap().switch_at = Some(2 * CHUNK);
    let mut buf = vec![0; 2 * CHUNK + 32];
    assert_eq!(std::io::Read::read(&mut file, &mut buf).unwrap(), buf.len());
    let split = buf.iter().position(|&b| b == 2).unwrap();
    assert!((CHUNK..=2 * CHUNK).contains(&split));
    assert!(buf[..split].iter().all(|&b| b == 1));
    assert!(buf[split..].iter().all(|&b| b == 2));
    eprintln!("held read(2) changed version after {split} bytes");
    {
        let state = object.lock().unwrap();
        assert_eq!(state.gets[0].0, CHUNK);
        assert_eq!(state.gets[1].0, 0);
        assert_eq!(state.gets[2], (2 * CHUNK, "\"1\"".into()));
        assert_eq!(state.gets[3].1, "\"2\"");
    }
    check_read(&file, 0, &[2; 16]);
    // A single small callback includes both a warm and a cold chunk.
    object.lock().unwrap().replace(3, SIZE);
    check_read(&file, 3 * CHUNK - 8, &[3; 16]);
    object.lock().unwrap().replace(4, SIZE + CHUNK);
    check_read(&file, SIZE - 1, &[4; 16]);
    check_read(&file, SIZE + CHUNK - 3, &[4; 3]);
    eventually("fstat shows growth", || {
        file.metadata().unwrap().len() == (SIZE + CHUNK) as u64
    });
    object.lock().unwrap().replace(5, 7);
    check_read(&file, CHUNK, &[]);
    check_read(&file, 0, &[5; 7]);
    check_read(&file, 7, &[]);
    eventually("fstat shows shrinkage", || {
        file.metadata().unwrap().len() == 7
    });
    follow_warm(&file, 6, &object);
    object.lock().unwrap().replace(7, 0);
    eventually("held descriptor reaches empty replacement", || {
        file.read_at(&mut [0], 0).unwrap() == 0
    });
    check_read(&file, 0, &[]);
    eventually("fstat shows zero", || file.metadata().unwrap().len() == 0);
    follow_warm(&file, 8, &object);

    object.lock().unwrap().replace(9, SIZE);
    eventually("refresh beyond the old EOF", || {
        file.read_at(&mut [0], CHUNK as u64).unwrap() == 1
    });
    for (status, errno, health) in [
        (401, libc::EACCES, "healthy"),
        (403, libc::EACCES, "healthy"),
        (404, libc::ENOENT, "healthy"),
        (429, libc::EIO, "unavailable"),
        (503, libc::EIO, "unavailable"),
        (500, libc::EHOSTUNREACH, "unavailable"),
    ] {
        object.lock().unwrap().failure = Some(status);
        let err = file.read_at(&mut [0], 0).unwrap_err();
        assert_eq!(err.raw_os_error(), Some(errno), "HTTP {status}");
        let status = a.status();
        assert!(
            status.contains("credentials=present") && status.contains(&format!("health={health}"))
        );
    }
    object.lock().unwrap().failure = Some(404);
    assert_eq!(
        file.read_at(&mut [0], CHUNK as u64)
            .unwrap_err()
            .raw_os_error(),
        Some(libc::ENOENT)
    );
    object.lock().unwrap().replace(10, SIZE);
    check_read(&file, CHUNK, &[10; 16]);
    let status = a.status();
    assert!(status.contains("credentials=present") && status.contains("health=healthy"));

    // Hold the old response at the source while the real refresh command
    // invalidates this mount's stat. The held descriptor must re-resolve.
    let (started, paused) = std::sync::mpsc::channel();
    object.lock().unwrap().hold_get = Some(started);
    std::thread::scope(|scope| {
        let read = scope.spawn(|| check_read(&file, 0, &[11; 16]));
        let resume = paused
            .recv_timeout(Duration::from_secs(4))
            .expect("cold GET");
        object.lock().unwrap().replace(11, SIZE);
        a.expect(&["byos-refresh", &a.path("media")]);
        resume.send(()).unwrap();
        read.join().unwrap();
    });
}

#[test]
#[ignore = "requires disposable PostgreSQL and S3 servers and fusermount3"]
fn replacement_over_postgres() {
    mounted_replacement(&postgres_dsn());
}

#[test]
#[ignore = "requires disposable Valkey and S3 servers and fusermount3"]
fn replacement_over_valkey() {
    mounted_replacement(&required_env("STUDIOFS_TEST_REDIS_URL"));
}
