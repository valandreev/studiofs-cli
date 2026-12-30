//! Linux read and explicit-copy contract with a counting, read-only S3 source.
use super::*;
use bytes::Bytes;
use http_body_util::Full;
use hyper::{Method, Request, Response, body::Incoming, server::conn::http1, service::service_fn};
use hyper_util::rt::TokioIo;
use std::collections::BTreeSet;
use std::fs::{self, File, OpenOptions};
use std::io::{Read, Seek, SeekFrom};
use std::ops::Range;
use std::os::unix::fs::{FileExt, OpenOptionsExt, PermissionsExt};
use std::sync::Barrier;

const CHUNK: usize = 4 << 20;
const SIZE: usize = 8 * CHUNK + 17;

struct Media {
    clip: Bytes,
    sample: Mutex<Bytes>,
    gets: Mutex<Vec<Range<usize>>>,
    mutation: AtomicBool,
}

impl Media {
    fn answer(&self, request: Request<Incoming>) -> Response<Full<Bytes>> {
        let mut reply = Response::builder();
        if !matches!(*request.method(), Method::HEAD | Method::GET) {
            self.mutation.store(true, Ordering::SeqCst);
            return reply.status(405).body(Full::default()).unwrap();
        }
        if request
            .uri()
            .query()
            .is_some_and(|q| q.contains("list-type=2"))
        {
            let xml = format!(
                "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>\
                 <Contents><Key>source/clip.mov</Key><Size>{SIZE}</Size></Contents>\
                 <Contents><Key>source/sample.mov</Key><Size>8192</Size></Contents></ListBucketResult>"
            );
            return reply.body(Full::new(xml.into())).unwrap();
        }
        let bytes = match request.uri().path() {
            "/media/source/clip.mov" => self.clip.clone(),
            "/media/source/sample.mov" => self.sample.lock().unwrap().clone(),
            _ => return reply.status(404).body(Full::default()).unwrap(),
        };
        let tag = format!("\"v{}\"", bytes[0]);
        reply = reply.header("etag", &tag);
        if request.method() == Method::HEAD {
            return reply
                .header("content-length", bytes.len())
                .body(Full::default())
                .unwrap();
        }
        let headers = request.headers();
        let Some((first, last)) = headers
            .get("range")
            .and_then(|h| h.to_str().ok())
            .and_then(|h| h.strip_prefix("bytes="))
            .and_then(|s| s.split_once('-'))
        else {
            self.gets.lock().unwrap().push(0..bytes.len());
            return reply.body(Full::new(bytes)).unwrap();
        };
        if headers.get("if-match").is_none_or(|h| h != &tag) {
            return reply.status(412).body(Full::default()).unwrap();
        }
        let range = first.parse().unwrap()..last.parse::<usize>().unwrap() + 1;
        self.gets.lock().unwrap().push(range.clone());
        reply
            .status(206)
            .header(
                "content-range",
                format!("bytes {first}-{last}/{}", bytes.len()),
            )
            .body(Full::new(bytes.slice(range)))
            .unwrap()
    }

    async fn serve(self: Arc<Self>) -> Source {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        // The per-test runtime owns the listener and every connection.
        tokio::spawn(async move {
            while let Ok((stream, _)) = listener.accept().await {
                let media = self.clone();
                tokio::spawn(async move {
                    let service = service_fn(|request| {
                        std::future::ready(Ok::<_, std::convert::Infallible>(media.answer(request)))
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
}

fn seeks(path: &str, media: &Media) {
    let mut file = File::open(path).unwrap();
    assert!(media.gets.lock().unwrap().is_empty());
    let mut buf = [0; 32];
    file.seek(SeekFrom::Start((CHUNK - 16) as u64)).unwrap();
    file.read_exact(&mut buf).unwrap();
    assert_eq!(buf, &media.clip[CHUNK - 16..CHUNK + 16]);
    file.seek(SeekFrom::End(-17)).unwrap();
    assert_eq!(file.read(&mut buf).unwrap(), 17);
    assert_eq!(&buf[..17], &media.clip[SIZE - 17..]);
    assert_eq!(file.read(&mut buf).unwrap(), 0);
    drop(file);
    let start = 5 * CHUNK;
    std::thread::scope(|scope| {
        let ready = Arc::new(Barrier::new(4));
        for _ in 0..4 {
            let ready = ready.clone();
            scope.spawn(move || {
                ready.wait();
                let mut data = [0; 64];
                File::open(path)
                    .unwrap()
                    .read_exact_at(&mut data, start as u64)
                    .unwrap();
                assert_eq!(data, &media.clip[start..start + 64]);
            });
        }
    });
    let expected = [0..2 * CHUNK, SIZE - 17..SIZE, start..start + CHUNK];
    assert_eq!(*media.gets.lock().unwrap(), expected);
    File::open(path)
        .unwrap()
        .read_exact_at(&mut buf, 0)
        .unwrap();
    assert_eq!(buf, &media.clip[..32]);
    assert_eq!(*media.gets.lock().unwrap(), expected);
}

fn protected(path: &str) {
    // The synthetic owner-write bit is visible even though changes are refused.
    assert!(
        Command::new("test")
            .args(["-w", path])
            .status()
            .unwrap()
            .success()
    );
    for (write, read, flags) in [
        (true, false, 0),
        (true, true, 0),
        (false, true, libc::O_TRUNC),
        (true, false, libc::O_APPEND),
        (true, true, libc::O_APPEND),
    ] {
        let result = OpenOptions::new()
            .read(read)
            .write(write)
            .custom_flags(flags)
            .open(path);
        let errno = result.err().and_then(|err| err.raw_os_error());
        assert_eq!(
            errno,
            Some(libc::EROFS),
            "write={write}, read={read}, flags={flags:#x}"
        );
    }
    let mut append = OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_APPEND)
        .open(path)
        .expect("O_APPEND alone does not request write access");
    assert_eq!(
        append.write(b"x").unwrap_err().raw_os_error(),
        Some(libc::EBADF)
    );
    assert_eq!(append.metadata().unwrap().len(), SIZE as u64);
    let mut start = [0; 4];
    append.read_exact(&mut start).unwrap();
    assert_eq!(start, [0, 1, 2, 3]);

    let chmod = fs::set_permissions(path, fs::Permissions::from_mode(0o600));
    assert_eq!(chmod.unwrap_err().raw_os_error(), Some(libc::EROFS));
}

fn linux_copies(path: &str, client: &Client, expected: &Bytes) {
    // Exercise kernel fallbacks separately from whatever this coreutils build chooses.
    let script = r#"
import errno, os, sys
src, dest = sys.argv[1:]
for syscall in ('copy_file_range', 'sendfile', 'splice'):
    with open(src, 'rb', buffering=0) as f, open(dest + syscall, 'wb', buffering=0) as g:
        a, b = f.fileno(), g.fileno()
        n = 0
        if syscall == 'splice':
            r, w = os.pipe()
            while n < 8192:
                pending = os.splice(a, w, min(4096, 8192 - n))
                assert pending > 0, (syscall, n)
                while pending:
                    sent = os.splice(r, b, pending)
                    assert sent > 0, (syscall, n)
                    pending -= sent
                    n += sent
            os.close(w)
            os.close(r)
        else:
            use_range = syscall == 'copy_file_range'
            while n < 8192:
                if use_range:
                    try:
                        sent = os.copy_file_range(a, b, 8192 - n)
                    except OSError as e:
                        if e.errno not in (errno.EXDEV, errno.EOPNOTSUPP, errno.ENOSYS):
                            raise
                        print("copy_file_range fallback", errno.errorcode[e.errno])
                        use_range = False
                        continue
                else:
                    sent = os.sendfile(b, a, None, 8192 - n)
                assert sent > 0, (syscall, n)
                n += sent
        assert n == 8192, (syscall, n)
"#;
    let output = Command::new("python3")
        .args(["-I", "-c", script, path, &client.path("")])
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", text(&output));
    if !output.stdout.is_empty() {
        eprintln!("{}", text(&output));
    }
    for name in ["copy_file_range", "sendfile", "splice"] {
        assert!(fs::read(client.path(name)).unwrap() == *expected, "{name}");
    }
}

fn mappings(held: &File, value: Option<u8>) {
    use std::os::unix::process::ExitStatusExt;
    // Remap the same descriptor so a new open cannot hide stale pages.
    // A fault past detach may raise SIGBUS. Isolate it from the mount owner.
    let script = r#"
import errno, mmap, resource, sys
resource.setrlimit(resource.RLIMIT_CORE, (0, 0))
try:
    with mmap.mmap(0, 8192, int(sys.argv[1]), mmap.PROT_READ) as m:
        page = m[:]
        assert sys.argv[2] != 'detached', 'readable after detach'
        assert page == bytes([int(sys.argv[2])]) * 8192
        print("mapped")
except OSError as e:
    if e.errno != errno.ENODEV and not (sys.argv[2] == 'detached' and e.errno in (errno.EIO, errno.ENOENT)):
        raise
    print(errno.errorcode[e.errno])
"#;
    let expected = value.map_or_else(|| "detached".to_owned(), |byte| byte.to_string());
    let shared_enabled = std::env::var("STUDIOFS_FUSE_DIRECT_IO_MMAP").is_ok_and(|v| {
        matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        )
    });
    for flags in [libc::MAP_PRIVATE, libc::MAP_SHARED] {
        let output = Command::new("python3")
            .stdin(held.try_clone().unwrap())
            .args(["-I", "-c", script, &flags.to_string(), &expected])
            .output()
            .unwrap();
        let result = text(&output);
        let outcome = result.trim();
        let success = output.status.success();
        let valid = if flags == libc::MAP_SHARED && !shared_enabled {
            success && outcome == "ENODEV"
        } else if value.is_some() {
            success && outcome == "mapped"
        } else {
            output.status.signal() == Some(libc::SIGBUS)
                || (success && matches!(outcome, "ENOENT" | "EIO"))
        };
        assert!(
            valid,
            "map {flags} {expected}, shared enabled={shared_enabled}: {:?} {outcome}",
            output.status,
        );
    }
}

fn copies(a: &Client, b: &Client, media: &Media) {
    let path = a.path("footage/sample.mov");
    let proxy = a.path("neighbour/proxy.mov");
    fs::write(&proxy, "proxy").unwrap();
    for (from, to) in [
        (&path, a.path("neighbour/moved")),
        (&proxy, a.path("footage/moved")),
    ] {
        let errno = fs::rename(from, &to).unwrap_err().raw_os_error();
        assert!(matches!(errno, Some(libc::EROFS | libc::EACCES)));
        let output = Command::new("mv").arg(from).arg(&to).output().unwrap();
        assert!(!output.status.success() && !output.stderr.is_empty());
        assert!(!Path::new(&to).exists());
    }
    assert_eq!(fs::read(&proxy).unwrap(), b"proxy");
    fs::write(&proxy, "updated").unwrap();
    let original = media.sample.lock().unwrap().clone();
    linux_copies(&path, a, &original);
    let clone = Command::new("cp")
        .arg("--reflink=always")
        .arg(&path)
        .arg(a.path("clone"))
        .output()
        .unwrap();
    assert!(!clone.status.success(), "unexpected external reflink");
    let tools = [
        ("cp", &[][..], "plain"),
        ("cp", &["--reflink=auto"][..], "auto"),
        ("cp", &["-p"][..], "preserve"),
        ("rsync", &["-a"][..], "archive"),
    ];
    for (tool, args, name) in tools {
        let dest = a.path(name);
        let output = Command::new(tool)
            .args(args)
            .arg(&path)
            .arg(&dest)
            .output()
            .unwrap();
        assert!(output.status.success(), "{name}: {}", text(&output));
        assert!(fs::read(&dest).unwrap() == original);
        assert_ne!(
            fs::metadata(&dest).unwrap().permissions().mode() & 0o200,
            0,
            "{name} copy lost owner write"
        );
    }
    let clip = a.path("footage/clip.mov");
    let output = Command::new("cp")
        .arg(&clip)
        .arg(a.path("large"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{}", text(&output));
    assert!(fs::read(a.path("large")).unwrap() == media.clip);
    let held = File::open(&path).unwrap();
    mappings(&held, Some(42));
    *media.sample.lock().unwrap() = Bytes::from(vec![43; 8192]);
    eventually("new validator", || {
        let mut byte = [0];
        held.read_exact_at(&mut byte, 0).is_ok() && byte == [43]
    });
    mappings(&held, Some(43));
    a.expect(&["byos-disconnect", &a.path("footage")]);
    assert!(held.read_exact_at(&mut [0], 0).is_err());
    assert!(File::open(&path).is_err());
    mappings(&held, None);
    eventually("peer applied disconnect", || {
        !Path::new(&b.path("footage")).exists()
    });
    eventually("published proxy", || {
        fs::read(b.path("neighbour/proxy.mov")).is_ok_and(|v| v == b"updated")
    });
    eventually("published full copy", || {
        fs::read(b.path("large")).is_ok_and(|v| v == media.clip)
    });
    for name in ["copy_file_range", "sendfile", "splice"] {
        eventually(name, || fs::read(b.path(name)).is_ok_and(|v| v == original));
    }
    for (_, _, name) in tools {
        eventually(name, || fs::read(b.path(name)).is_ok_and(|v| v == original));
        OpenOptions::new()
            .append(true)
            .open(a.path(name))
            .unwrap()
            .write_all(b"edit")
            .unwrap();
    }
    assert!(!media.mutation.load(Ordering::SeqCst));
}

fn mounted_reads(metadata: &str) {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-reads-");
    let volume = format!("reads-{}", Uuid::new_v4().simple());
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let media = Arc::new(Media {
        clip: (0..SIZE)
            .map(|n| (n % 251) as u8)
            .collect::<Vec<_>>()
            .into(),
        sample: Mutex::new(Bytes::from(vec![42; 8192])),
        gets: Mutex::default(),
        mutation: AtomicBool::default(),
    });
    let source = runtime.block_on(media.clone().serve());
    let (a, b) = activated_pair(temp.path(), &volume, metadata, &runtime, &source);
    let primary = studiofs_data::http::s3_operator(
        S3::default()
            .endpoint(&required_env("STUDIOFS_S3_ENDPOINT"))
            .region("us-east-1")
            .bucket(&required_env("STUDIOFS_S3_BUCKET"))
            .root(&volume)
            .access_key_id(&required_env("STUDIOFS_S3_ACCESS_KEY"))
            .secret_access_key(&required_env("STUDIOFS_S3_SECRET_KEY")),
    )
    .unwrap();
    let inventory = || {
        runtime.block_on(async {
            primary
                .list_with("/")
                .recursive(true)
                .await
                .unwrap()
                .into_iter()
                .map(|e| e.path().to_owned())
                .collect::<BTreeSet<_>>()
        })
    };
    let before = inventory();
    let connected = a.connect("footage", &source, "fixture-secret");
    assert!(connected.status.success(), "{}", text(&connected));
    let path = a.path("footage/clip.mov");
    seeks(&path, &media);
    protected(&path);
    eventually("peer sees clip", || {
        Path::new(&b.path("footage/clip.mov")).exists()
    });
    // Wait for the ordinary upload path to publish a single-block file written
    // after the external reads. The other client has no local copy of its bytes.
    let marker = b"ordinary publication after external reads";
    fs::write(a.path("neighbour/marker"), marker).unwrap();
    eventually("peer reads the published marker", || {
        fs::read(b.path("neighbour/marker")).is_ok_and(|bytes| bytes == marker)
    });
    let published = inventory();
    let first = published.difference(&before).next().expect("marker object");
    let id = studiofs_data::object::parse_object_id_from_key(first).unwrap();
    let mut expected = before;
    expected.extend(studiofs_data::object::format_fragment_keys("objects/", id));
    assert_eq!(published, expected, "only the marker may add primary keys");

    copies(&a, &b, &media);
    assert!(
        inventory()
            .iter()
            .any(|key| key.starts_with("objects/") && !published.contains(key))
    );
}

#[test]
#[ignore = "disposable PostgreSQL, S3, fusermount3, coreutils, rsync and Python 3.10+"]
fn reads_and_copies_over_postgres() {
    mounted_reads(&postgres_dsn());
}

#[test]
#[ignore = "disposable Valkey, S3, fusermount3, coreutils, rsync and Python 3.10+"]
fn reads_and_copies_over_valkey() {
    mounted_reads(&required_env("STUDIOFS_TEST_REDIS_URL"));
}
