//! A separate S3 origin. Only the test owner can change the inventory.
//! Count rejected attempts too, since the inventory alone cannot detect them.
use super::contract::{digest, source};
use std::{
    collections::BTreeMap,
    io::{self, BufRead, BufReader, Read, Write},
    net::{SocketAddr, TcpListener, TcpStream},
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    thread,
    time::Duration,
};

#[derive(Default, Clone, Copy, Debug, Eq, PartialEq, serde::Serialize)]
pub(super) struct Counts {
    pub reads: usize,
    pub lists: usize,
    pub heads: usize,
    pub gets: usize,
    pub copies: usize,
    pub writes: usize,
    pub deletes: usize,
}

#[derive(Default)]
struct Store {
    objects: BTreeMap<String, Vec<u8>>,
    counts: Counts,
}

pub(super) struct Fixture {
    pub address: SocketAddr,
    store: Arc<Mutex<Store>>,
    stopped: Arc<AtomicBool>,
    worker: Option<thread::JoinHandle<()>>,
}

impl Fixture {
    pub fn start() -> io::Result<Self> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let store = Arc::new(Mutex::new(Store::default()));
        let stopped = Arc::new(AtomicBool::new(false));
        let shared = store.clone();
        let done = stopped.clone();
        let worker = thread::Builder::new()
            .name("byos-source".into())
            .spawn(move || {
                for stream in listener.incoming() {
                    if done.load(Ordering::Acquire) {
                        break;
                    }
                    let Ok(stream) = stream else { break };
                    let _ = serve(stream, &shared);
                }
            })?;
        Ok(Self {
            address,
            store,
            stopped,
            worker: Some(worker),
        })
    }

    pub fn seed(&self, version: u8) {
        let mut store = self.store.lock().unwrap();
        store
            .objects
            .insert("first/clip.mov".into(), source(version));
        if version == 1 {
            store.objects.insert("second/clip.mov".into(), source(2));
        }
    }

    pub fn inventory(&self) -> BTreeMap<String, [u8; 32]> {
        self.store
            .lock()
            .unwrap()
            .objects
            .iter()
            .map(|(k, v)| (k.clone(), digest(v)))
            .collect()
    }

    pub fn counts(&self) -> Counts {
        self.store.lock().unwrap().counts
    }
}

impl Drop for Fixture {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::Release);
        let _ = TcpStream::connect_timeout(&self.address, Duration::from_secs(1));
        if let Some(worker) = self.worker.take() {
            let _ = worker.join();
        }
    }
}

fn serve(mut stream: TcpStream, shared: &Mutex<Store>) -> io::Result<()> {
    let timeout = Some(Duration::from_secs(3));
    stream.set_read_timeout(timeout)?;
    stream.set_write_timeout(timeout)?;
    let mut lines = BufReader::new((&stream).take(16 << 10)).lines();
    let Some(request) = lines.next().transpose()? else {
        return Ok(());
    };
    let mut parts = request.split_whitespace();
    let method = parts.next().unwrap_or_default();
    let target = parts.next().unwrap_or_default();
    let mut range = None;
    let mut copy = false;
    for line in lines {
        let line = line?.to_ascii_lowercase();
        if line.is_empty() {
            break;
        }
        copy |= line.starts_with("x-amz-copy-source:");
        if let Some((a, b)) = line
            .strip_prefix("range: bytes=")
            .and_then(|r| r.split_once('-'))
        {
            range = a.parse::<usize>().ok().zip(b.parse::<usize>().ok());
        }
    }
    let mut store = shared.lock().unwrap();
    let bulk_delete = method == "POST"
        && target.split_once('?').is_some_and(|(_, query)| {
            url::form_urlencoded::parse(query.as_bytes()).any(|(key, _)| key == "delete")
        });
    match method {
        _ if copy => store.counts.copies += 1,
        _ if bulk_delete => store.counts.deletes += 1,
        "GET" | "HEAD" => {
            store.counts.reads += 1;
            if method == "HEAD" {
                store.counts.heads += 1;
            } else if target.contains("list-type=2") {
                store.counts.lists += 1;
            } else {
                store.counts.gets += 1;
            }
        }
        "DELETE" => store.counts.deletes += 1,
        _ => store.counts.writes += 1,
    }
    let mut headers = String::new();
    let (status, body) = if !matches!(method, "GET" | "HEAD") || copy {
        ("403 Forbidden", Vec::new())
    } else if let Some((_, query)) = target
        .split_once('?')
        .filter(|(_, q)| q.contains("list-type=2"))
    {
        let prefix = url::form_urlencoded::parse(query.as_bytes())
            .find(|(k, _)| k == "prefix")
            .map(|(_, v)| v)
            .unwrap_or_default();
        let mut xml = String::from(
            "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>",
        );
        for (key, bytes) in &store.objects {
            if key.starts_with(prefix.as_ref()) {
                xml += &format!(
                    "<Contents><Key>{key}</Key><Size>{}</Size></Contents>",
                    bytes.len()
                );
            }
        }
        ("200 OK", (xml + "</ListBucketResult>").into_bytes())
    } else if let Some(bytes) = target
        .strip_prefix("/media/")
        .and_then(|key| store.objects.get(key))
    {
        headers = format!(
            "ETag: \"{}\"\r\n",
            crate::mounted_tree::hex_lower(&digest(bytes))
        );
        if let Some((a, b)) = range {
            let span = bytes.get(a..=b).ok_or(io::ErrorKind::InvalidInput)?;
            headers += &format!("Content-Range: bytes {a}-{b}/{}\r\n", bytes.len());
            ("206 Partial Content", span.to_vec())
        } else {
            ("200 OK", bytes.clone())
        }
    } else {
        ("404 Not Found", Vec::new())
    };
    drop(store);
    write!(
        stream,
        "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )?;
    if method != "HEAD" {
        stream.write_all(&body)?;
    }
    Ok(())
}

#[test]
fn byos_fixture_counts_rejected_mutations_even_if_hashes_are_unchanged() {
    let fixture = Fixture::start().unwrap();
    fixture.seed(1);
    let before = fixture.inventory();
    for (method, target, extra) in [
        ("PUT", "/media/new", ""),
        (
            "PUT",
            "/media/copy",
            "x-amz-copy-source: /media/first/clip.mov\r\n",
        ),
        ("DELETE", "/media/first/clip.mov", ""),
        ("POST", "/media?delete", ""),
    ] {
        let mut client =
            TcpStream::connect_timeout(&fixture.address, Duration::from_secs(3)).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(client, "{method} {target} HTTP/1.1\r\n{extra}\r\n").unwrap();
        let mut response = String::new();
        client.read_to_string(&mut response).unwrap();
        assert!(response.starts_with("HTTP/1.1 403"));
    }
    let counts = fixture.counts();
    assert_eq!((counts.copies, counts.deletes, counts.writes), (1, 2, 1));
    assert_eq!(before, fixture.inventory());
}

#[test]
fn byos_source_separates_inventory_metadata_and_payload_calls() {
    let fixture = Fixture::start().unwrap();
    fixture.seed(1);
    for (method, target) in [
        ("GET", "/media?list-type=2"),
        ("HEAD", "/media/first/clip.mov"),
        ("GET", "/media/first/clip.mov"),
    ] {
        let mut client =
            TcpStream::connect_timeout(&fixture.address, Duration::from_secs(3)).unwrap();
        client
            .set_read_timeout(Some(Duration::from_secs(3)))
            .unwrap();
        write!(client, "{method} {target} HTTP/1.1\r\n\r\n").unwrap();
        io::copy(&mut client, &mut io::sink()).unwrap();
    }
    let counts = serde_json::json!(fixture.counts());
    for field in ["lists", "heads", "gets"] {
        assert_eq!(counts[field], 1, "{field} must be reported independently");
    }
    assert_eq!(counts["reads"], 3);
}
