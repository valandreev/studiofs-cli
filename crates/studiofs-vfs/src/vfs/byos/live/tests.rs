use super::*;
use crate::vfs::OpenFlags;
use crate::vfs::tests::make_unstarted_test_vfs;
use std::io::{BufRead, BufReader, Write};
use std::sync::atomic::{AtomicBool, AtomicUsize};

const ACCESS: &str = "fixture-access";
const SECRET: &str = "fixture-secret-value";

/// Loopback object source with switchable failures. Never counts writes,
/// because any request other than a list, stat or range read is a failure.
#[derive(Default)]
struct Source {
    port: u16,
    objects: Mutex<BTreeMap<String, Vec<u8>>>,
    denied: AtomicBool,
    offline: AtomicBool,
    stalled: AtomicBool,
    stopped: AtomicBool,
    requests: AtomicUsize,
}

struct Running(Arc<Source>);

impl std::ops::Deref for Running {
    type Target = Source;
    fn deref(&self) -> &Source {
        &self.0
    }
}

impl Drop for Running {
    fn drop(&mut self) {
        self.stopped.store(true, Ordering::SeqCst);
        let _ = std::net::TcpStream::connect(("127.0.0.1", self.port));
    }
}

impl Source {
    fn start() -> Running {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let source = Arc::new(Self {
            port: listener.local_addr().unwrap().port(),
            ..Self::default()
        });
        for (key, body) in [
            ("camera/clip.mov", &b"0123456789"[..]),
            ("camera/day1/a.txt", b"first"),
            ("camera/Same", b"1"),
            ("camera/same", b"2"),
            ("other/clip.mov", b"replacement"),
        ] {
            source.objects.lock().insert(key.into(), body.to_vec());
        }
        let shared = source.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                if shared.stopped.load(Ordering::SeqCst) {
                    return;
                }
                let shared = shared.clone();
                std::thread::spawn(move || shared.answer(stream.unwrap()));
            }
        });
        Running(source)
    }

    fn answer(&self, mut stream: std::net::TcpStream) {
        let mut lines = BufReader::new(stream.try_clone().unwrap()).lines();
        let request = match lines.next() {
            Some(Ok(line)) => line,
            _ => return,
        };
        let mut range = None;
        for line in lines.map_while(Result::ok) {
            if line.is_empty() {
                break;
            }
            let line = line.to_ascii_lowercase();
            assert!(!line.contains(SECRET));
            if let Some(value) = line.strip_prefix("range: bytes=") {
                let (start, end) = value.split_once('-').unwrap();
                range = Some(start.parse::<usize>().unwrap()..end.parse::<usize>().unwrap() + 1);
            }
        }
        self.requests.fetch_add(1, Ordering::SeqCst);
        while self.stalled.load(Ordering::SeqCst) && !self.stopped.load(Ordering::SeqCst) {
            std::thread::park_timeout(Duration::from_millis(5));
        }
        if self.offline.load(Ordering::SeqCst) {
            return;
        }
        let mut parts = request.split(' ');
        let (method, target) = (parts.next().unwrap(), parts.next().unwrap());
        assert!(matches!(method, "GET" | "HEAD"), "{request}");
        let (status, headers, body) = if self.denied.load(Ordering::SeqCst) {
            ("403 Forbidden", String::new(), Vec::new())
        } else if target.contains("list-type=2") {
            let encoded = target.split("&prefix=").nth(1).unwrap();
            let prefix = encoded.split('&').next().unwrap().replace("%2F", "/");
            ("200 OK", String::new(), self.list(&prefix).into_bytes())
        } else {
            let key = target.strip_prefix("/media/").unwrap();
            match self.objects.lock().get(key) {
                None => ("404 Not Found", String::new(), Vec::new()),
                Some(body) => {
                    let tag = format!("ETag: \"{}-{}\"\r\n", body.len(), key.len());
                    match range {
                        Some(range) => {
                            let span = format!(
                                "Content-Range: bytes {}-{}/{}\r\n",
                                range.start,
                                range.end - 1,
                                body.len()
                            );
                            let body = body[range].to_vec();
                            ("206 Partial Content", tag + &span, body)
                        }
                        None => ("200 OK", tag, body.clone()),
                    }
                }
            }
        };
        let head = format!(
            "HTTP/1.1 {status}\r\n{headers}Content-Length: {}\r\nConnection: close\r\n\r\n",
            body.len()
        );
        let _ = stream.write_all(head.as_bytes());
        if method == "GET" {
            let _ = stream.write_all(&body);
        }
    }

    fn list(&self, prefix: &str) -> String {
        let mut xml = String::from(
            "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>false</IsTruncated>",
        );
        let mut directories = std::collections::BTreeSet::new();
        for (key, body) in self.objects.lock().iter() {
            let Some(rest) = key.strip_prefix(prefix) else {
                continue;
            };
            if let Some((directory, _)) = rest.split_once('/') {
                directories.insert(format!("{prefix}{directory}/"));
            } else {
                let size = body.len();
                xml += &format!("<Contents><Key>{key}</Key><Size>{size}</Size></Contents>");
            }
        }
        for directory in directories {
            xml += &format!("<CommonPrefixes><Prefix>{directory}</Prefix></CommonPrefixes>");
        }
        xml + "</ListBucketResult>"
    }

    fn at(&self, prefix: &str) -> AttachmentSource {
        AttachmentSource {
            endpoint: format!("http://127.0.0.1:{}", self.port),
            region: "test".into(),
            bucket: "media".into(),
            prefix: prefix.into(),
        }
    }
}

type Hook = Box<dyn Fn() + Send + Sync>;

/// Shared attachment state of two peers. The real backends run the same
/// contract in studiofs-meta and in the ignored tests below.
#[derive(Default)]
struct Store {
    disabled: AtomicBool,
    volume: uuid::Uuid,
    rows: Mutex<Vec<(Attachment, Option<SealedCredential>)>>,
    counter: AtomicU64,
    changes: Mutex<Vec<Arc<tokio::sync::Notify>>>,
    failure: Mutex<Option<AttachmentError>>,
    during_attach: Mutex<Option<Hook>>,
}

struct Peer {
    shared: Arc<Store>,
    changes: Arc<tokio::sync::Notify>,
}

impl Store {
    fn peer(self: &Arc<Self>) -> Arc<dyn AttachmentStore> {
        let changes = Arc::new(tokio::sync::Notify::new());
        self.changes.lock().push(changes.clone());
        Arc::new(Peer {
            shared: self.clone(),
            changes,
        })
    }
    fn announce(&self) {
        for peer in self.changes.lock().iter() {
            peer.notify_one();
        }
    }
    fn fail(&self, error: Option<AttachmentError>) {
        *self.failure.lock() = error;
        self.announce();
    }
}

impl AttachmentStore for Peer {
    fn activated(&self) -> bool {
        !self.shared.disabled.load(Ordering::SeqCst)
    }
    fn changes(&self) -> Arc<tokio::sync::Notify> {
        self.changes.clone()
    }
    fn refresh(&self) -> AttachmentResult<Option<AttachmentView>> {
        if let Some(error) = &*self.shared.failure.lock() {
            return Err(*error);
        }
        let rows = self.shared.rows.lock();
        Ok(Some(AttachmentView {
            volume: self.shared.volume,
            revision: self.shared.counter.load(Ordering::SeqCst),
            active: rows
                .iter()
                .map(|(attachment, _)| attachment.clone())
                .collect(),
        }))
    }
    fn attach(
        &self,
        request: &AttachRequest,
        evidence: &studiofs_meta::attachments::Evidence<'_>,
        seal: CredentialSealer,
    ) -> AttachmentResult<Attachment> {
        if let Some(hook) = &*self.shared.during_attach.lock() {
            hook();
        }
        let seen = evidence()?;
        if !request.source.valid() {
            return Err(AttachmentError::Denied);
        }
        if !seen.writable || seen.parent_access != AccessLevel::ReadWrite || seen.excluded {
            return Err(AttachmentError::Denied);
        }
        if let Some(error) = &*self.shared.failure.lock() {
            return Err(*error);
        }
        let slot = |a: &Attachment| (a.parent, key(&a.name));
        let mut rows = self.shared.rows.lock();
        let wanted = (request.parent, key(&request.name));
        if seen.occupied || rows.iter().any(|(old, _)| slot(old) == wanted) {
            return Err(AttachmentError::Occupied);
        }
        let attachment = Attachment {
            parent: request.parent,
            name: request.name.clone(),
            id: uuid::Uuid::new_v4(),
            root: uuid::Uuid::new_v4(),
            generation: self.shared.counter.fetch_add(1, Ordering::SeqCst) + 1,
            source: request.source.clone(),
            credential: uuid::Uuid::new_v4(),
        };
        let row = seal(CredentialBinding {
            volume: self.shared.volume,
            attachment: attachment.id,
            generation: attachment.generation,
            reference: attachment.credential,
        })?;
        rows.push((attachment.clone(), Some(row)));
        drop(rows);
        self.shared.announce();
        Ok(attachment)
    }
    fn retire(
        &self,
        target: &Attachment,
        evidence: &studiofs_meta::attachments::Evidence<'_>,
    ) -> AttachmentResult<()> {
        assert_eq!(evidence()?.parent_access, AccessLevel::ReadWrite);
        let mut rows = self.shared.rows.lock();
        let before = rows.len();
        rows.retain(|(attachment, _)| attachment != target);
        if rows.len() == before {
            return Err(AttachmentError::Stale);
        }
        drop(rows);
        self.shared.announce();
        Ok(())
    }
    fn credential(
        &self,
        target: &Attachment,
        access: &studiofs_meta::attachments::AccessCheck<'_>,
    ) -> AttachmentResult<SealedCredential> {
        if !self.activated() {
            return Err(AttachmentError::NotEnabled);
        }
        if access()? == AccessLevel::NoAccess {
            return Err(AttachmentError::Denied);
        }
        let rows = self.shared.rows.lock();
        let row = rows.iter().find(|(attachment, _)| attachment == target);
        let row = row.ok_or(AttachmentError::Stale)?;
        let sealed = row.1.as_ref().ok_or(AttachmentError::MissingCredential)?;
        Ok(SealedCredential {
            nonce: sealed.nonce,
            body: sealed.body.clone(),
            tag: sealed.tag,
        })
    }
}

#[test]
fn live_range_budget_is_five_percent_with_floor_and_ceiling() {
    for (size, expected) in [
        (128 << 20, 64 << 20),
        (5 << 30, 256 << 20),
        (u64::MAX, 1 << 30),
    ] {
        assert_eq!(
            Control::new(Path::new("cache"), size).cache_budget,
            expected
        );
    }
}

fn keys() -> Credentials {
    Credentials::new(ACCESS.as_bytes(), SECRET.as_bytes()).unwrap()
}

// Test tasks may not block their scheduler, so run callbacks like a bridge.
async fn callback<T: Send + 'static>(
    vfs: &Arc<StudioVfs>,
    work: impl FnOnce(&Arc<StudioVfs>) -> T + Send + 'static,
) -> T {
    let vfs = vfs.clone();
    tokio::task::spawn_blocking(move || work(&vfs))
        .await
        .unwrap()
}

async fn eventually(mut check: impl AsyncFnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(15), async {
        while !check().await {
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("peers did not converge");
}

struct Mount {
    _temp: tempfile::TempDir,
    _runtime: Arc<tokio::runtime::Runtime>,
    vfs: Arc<StudioVfs>,
    shared: Ino,
}

fn mount(name: &str, store: &Arc<Store>) -> Mount {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-live-");
    let (runtime, vfs, meta) = make_unstarted_test_vfs(&temp, name);
    let mut format = studiofs_meta::MetaFormat::get_format_info(meta.as_ref()).unwrap();
    format.uuid = store.volume.to_string();
    studiofs_meta::MetaFormat::set_format_info(meta.as_ref(), &format).unwrap();
    assert!(vfs.byos.control.store.set(store.peer()).is_ok());
    let _guard = runtime.enter();
    let shared = vfs.mkdir(ROOT_INO, b"shared", 0, 0, 0o755).unwrap().ino;
    vfs.spawn_background_task(vfs.clone().background_external_attachments());
    Mount {
        _temp: temp,
        _runtime: runtime.clone(),
        vfs,
        shared,
    }
}

pub(in crate::vfs::byos) fn install_test_store(vfs: &StudioVfs) {
    assert!(vfs.byos.control.store.set(store().peer()).is_ok());
}

fn store() -> Arc<Store> {
    Arc::new(Store {
        volume: uuid::Uuid::from_u128(7),
        ..Store::default()
    })
}

fn run(test: impl AsyncFnOnce(&Arc<StudioVfs>, &Arc<StudioVfs>, Ino, &Arc<Store>, &Source)) {
    let source = Source::start();
    let store = store();
    let a = mount("live-a", &store);
    let b = mount("live-b", &store);
    assert_eq!(a.shared, b.shared);
    a._runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(60), async {
            test(&a.vfs, &b.vfs, a.shared, &store, &source).await;
            source.stalled.store(false, Ordering::SeqCst);
            for vfs in [&a.vfs, &b.vfs] {
                vfs.shutdown(Duration::from_secs(5)).await.unwrap();
            }
        })
        .await
        .expect("live attachment test timed out");
    });
}

async fn connect(vfs: &Arc<StudioVfs>, source: AttachmentSource) -> ExternalAttachment {
    vfs.connect_external("shared/media".into(), source, keys())
        .await
        .unwrap()
}

async fn root(vfs: &Arc<StudioVfs>, shared: Ino) -> VfsResult<InodeAttr> {
    callback(vfs, move |vfs| vfs.lookup(shared, b"media")).await
}

#[test]
fn live_peers_follow_connect_offline_disconnect_and_reconnect() {
    run(async |a, b, shared, store, source| {
        let neighbour = a.create(shared, b"notes.txt", 0, 0, 0o644).unwrap().ino;
        let first = connect(a, source.at("camera")).await;
        assert_eq!(first.path, "shared/media");
        assert_eq!(first.health, ExternalHealth::Healthy);
        eventually(async || root(b, shared).await.is_ok()).await;

        // A cold synchronous walk loads what it needs on both peers.
        let mut handles = Vec::new();
        for vfs in [a, b] {
            let media = root(vfs, shared).await.unwrap().ino;
            let (names, file) = callback(vfs, move |vfs| {
                let entries = vfs.readdir_with_attrs(media).unwrap();
                let day = vfs.lookup(media, b"day1").unwrap().ino;
                assert_eq!(vfs.lookup(day, b"a.txt").unwrap().size, 5);
                let clip = vfs.lookup(media, b"clip.mov").unwrap();
                assert_eq!(clip.size, 10);
                let names = entries
                    .into_iter()
                    .map(|e| (e.entry.name, e.attr.unwrap().size));
                (names.collect::<Vec<_>>(), clip.ino)
            })
            .await;
            assert_eq!(
                names,
                [(b"clip.mov".to_vec(), 10), (b"day1".to_vec(), 4096)]
            );
            let open = move |vfs: &Arc<StudioVfs>| vfs.open_file(file, OpenFlags::RDONLY, false);
            let handle = callback(vfs, open).await.unwrap();
            assert_eq!(vfs.read(file, 2, 4).await.unwrap(), &b"2345"[..]);
            assert!(vfs.byos.files.get().unwrap().cache.usage() > 0);
            handles.push((vfs, file, handle));
            let rows = vfs.external_attachments();
            assert_eq!(rows[0].health, ExternalHealth::Healthy);
            assert_eq!(rows[0].skipped, 2);
            assert_eq!(
                (rows[0].id, rows[0].generation),
                (first.id, first.generation)
            );
            let shown = format!("{rows:?}");
            assert!(!shown.contains(ACCESS) && !shown.contains(SECRET));
        }

        // Neither the provider nor the stored key is needed to disconnect.
        source.offline.store(true, Ordering::SeqCst);
        store.rows.lock()[0].1 = None;
        let requests = source.requests.load(Ordering::SeqCst);
        let removed = b.disconnect_external("shared/media".into()).await.unwrap();
        assert_eq!(removed.id, first.id);
        assert_eq!(source.requests.load(Ordering::SeqCst), requests);
        assert!(root(b, shared).await.is_err());
        eventually(async || root(a, shared).await.is_err()).await;
        for &(vfs, file, handle) in &handles {
            assert!(vfs.read(file, 0, 1).await.is_err());
            assert!(vfs.external_attachments().is_empty());
            assert!(vfs.read_into_fh(handle, file, 0, &mut [0]).await.is_err());
            eventually(async || vfs.byos.files.get().unwrap().cache.usage() == 0).await;
        }
        assert_eq!(a.lookup(shared, b"notes.txt").unwrap().ino, neighbour);
        assert_eq!(source.objects.lock().len(), 5);
        assert!(matches!(
            a.disconnect_external("shared/media".into()).await,
            Err(ExternalError::NotAttached)
        ));

        // A reconnect is a new identity. Old handles never reach it.
        source.offline.store(false, Ordering::SeqCst);
        let second = connect(a, source.at("other")).await;
        assert!(second.id != first.id && second.generation > first.generation);
        eventually(async || root(b, shared).await.is_ok()).await;
        let media = root(b, shared).await.unwrap().ino;
        let clip = callback(b, move |vfs| vfs.lookup(media, b"clip.mov")).await;
        assert_eq!(
            b.read(clip.unwrap().ino, 0, 32).await.unwrap(),
            &b"replacement"[..]
        );
        for (vfs, file, handle) in handles {
            assert!(vfs.read(file, 0, 1).await.is_err());
            vfs.release_fh(handle).await.unwrap();
        }
    });
}

#[test]
fn live_connect_refusals_leave_nothing_behind() {
    run(async |a, b, shared, store, source| {
        let attempt = async |vfs: &Arc<StudioVfs>, path: &str| {
            vfs.connect_external(path.into(), source.at("camera"), keys())
                .await
                .map(drop)
                .unwrap_err()
        };
        store.disabled.store(true, Ordering::SeqCst);
        assert!(matches!(
            attempt(a, "shared/media").await,
            ExternalError::NotEnabled
        ));
        assert!(matches!(
            a.disconnect_external("shared/media".into()).await,
            Err(ExternalError::NotEnabled)
        ));
        store.disabled.store(false, Ordering::SeqCst);

        // Local refusals never reach the provider.
        a.create(shared, b"Taken", 0, 0, 0o644).unwrap();
        for path in ["shared/tAKEN", "shared/Taken", "shared"] {
            assert!(
                matches!(attempt(a, path).await, ExternalError::Occupied),
                "{path}"
            );
        }
        for path in ["", "/", "missing/media", ".Trash-1000"] {
            assert!(
                matches!(attempt(a, path).await, ExternalError::InvalidPath),
                "{path}"
            );
        }
        a.set_acl_rule(shared, "*", AccessLevel::ReadOnly).unwrap();
        assert!(matches!(
            attempt(a, "shared/media").await,
            ExternalError::AccessDenied
        ));
        a.set_acl_rule(shared, "*", AccessLevel::ReadWrite).unwrap();
        assert_eq!(source.requests.load(Ordering::SeqCst), 0);

        source.denied.store(true, Ordering::SeqCst);
        let error = attempt(a, "shared/media").await;
        assert!(matches!(error, ExternalError::Source(Error::AccessDenied)));
        assert!(!format!("{error:?} {error}").contains(SECRET));
        source.denied.store(false, Ordering::SeqCst);

        // The commit fails after validation. The reservation is released.
        *store.failure.lock() = Some(AttachmentError::Storage);
        assert!(matches!(
            attempt(a, "shared/media").await,
            ExternalError::Metadata(AttachmentError::Storage)
        ));
        store.fail(None);
        assert!(store.rows.lock().is_empty());
        assert!(a.external_attachments().is_empty());
        a.create(shared, b"media", 0, 0, 0o644).unwrap();
        assert!(matches!(
            attempt(a, "shared/media").await,
            ExternalError::Occupied
        ));

        // Another peer without that file can connect; the newer local entry of
        // this one stays visible and is reported, never replaced.
        connect(b, source.at("camera")).await;
        eventually(async || !a.external_attachments().is_empty()).await;
        assert_eq!(a.external_attachments()[0].health, ExternalHealth::Conflict);
        let local = a.lookup(shared, b"media").unwrap();
        assert_eq!(local.kind, FileType::RegularFile);
        a.unlink(shared, b"media").unwrap();
        assert_eq!(root(a, shared).await.unwrap().kind, FileType::Directory);
    });
}

// Shared metadata stores one spelling and answers any other with a bare denial.
#[test]
fn live_connect_accepts_a_trailing_slash_and_names_a_bad_source() {
    run(async |a, _, _, store, source| {
        for prefix in ["camera//raw", "/camera", "camera//", "a/../b"] {
            let error = a
                .connect_external("shared/media".into(), source.at(prefix), keys())
                .await
                .unwrap_err();
            assert!(
                matches!(error, ExternalError::Source(Error::InvalidInput)),
                "{prefix}: {error:?}"
            );
        }
        let mut region = source.at("camera");
        region.region = "no spaces".into();
        assert!(matches!(
            a.connect_external("shared/media".into(), region, keys())
                .await,
            Err(ExternalError::Source(Error::InvalidInput))
        ));
        assert_eq!(source.requests.load(Ordering::SeqCst), 0);
        assert!(store.rows.lock().is_empty());

        assert_eq!(connect(a, source.at("camera/")).await.prefix, "camera");
    });
}

#[test]
fn live_commit_reserves_the_slot_and_its_ancestors() {
    run(async |a, _, shared, store, source| {
        let refused = Arc::new(AtomicUsize::new(0));
        let (vfs, seen) = (Arc::downgrade(a), refused.clone());
        *store.during_attach.lock() = Some(Box::new(move || {
            let vfs = vfs.upgrade().unwrap();
            for result in [
                vfs.create(shared, b"MEDIA", 0, 0, 0o644).map(drop),
                vfs.mkdir(shared, b"media", 0, 0, 0o755).map(drop),
                vfs.rmdir(ROOT_INO, b"shared"),
            ] {
                assert!(
                    matches!(&result, Err(VfsError::Io(e)) if e.kind() == ErrorKind::ReadOnlyFilesystem),
                    "{result:?}"
                );
                seen.fetch_add(1, Ordering::SeqCst);
            }
            assert!(vfs.lookup(shared, b"media").is_err());
            vfs.create(shared, b"unrelated", 0, 0, 0o644).unwrap();
        }));
        connect(a, source.at("camera")).await;
        assert_eq!(refused.load(Ordering::SeqCst), 3);
        assert!(a.lookup(shared, b"unrelated").is_ok());
        assert!(root(a, shared).await.is_ok());
    });
}

#[test]
fn live_projection_refuses_every_ordinary_mutation() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let local = a.create(shared, b"local", 0, 0, 0o644).unwrap().ino;
        let media = root(a, shared).await.unwrap().ino;
        callback(a, move |vfs| {
            let file = vfs.lookup(media, b"clip.mov").unwrap().ino;
            let args = crate::vfs::SetattrArgs {
                mode: Some(0o777),
                ..Default::default()
            };
            let results = [
                vfs.create(media, b"new", 0, 0, 0o644).map(drop),
                vfs.mkdir(media, b"new", 0, 0, 0o755).map(drop),
                vfs.symlink(media, b"new", b"target", 0, 0).map(drop),
                vfs.link(local, media, b"new").map(drop),
                vfs.link(file, shared, b"new").map(drop),
                vfs.unlink(media, b"clip.mov"),
                vfs.rmdir(media, b"day1"),
                vfs.rename(media, b"clip.mov", shared, b"new", false),
                vfs.rename(shared, b"local", media, b"new", false),
                vfs.rmdir(shared, b"media"),
                vfs.rename(shared, b"media", shared, b"moved", false),
                vfs.setattr(file, args.clone()).map(drop),
                vfs.setattr(media, args).map(drop),
                vfs.set_xattr(file, b"user.x", b"1", 0),
                vfs.remove_xattr(file, b"user.x"),
                vfs.open_file(file, OpenFlags::RDWR, false).map(drop),
            ];
            let wrong: Vec<_> = results
                .into_iter()
                .enumerate()
                .filter(|(_, result)| !matches!(result, Err(VfsError::Io(e)) if e.kind() == ErrorKind::ReadOnlyFilesystem))
                .collect();
            assert!(wrong.is_empty(), "{wrong:?}");
            assert_eq!(vfs.list_xattrs(file).unwrap(), Vec::<Vec<u8>>::new());
            assert_eq!(vfs.get_xattr(file, b"user.x").unwrap(), None);
            assert!(vfs.lookup(shared, b"new").is_err());
        })
        .await;
    });
}

#[test]
fn live_credential_loss_and_rotation_are_reported_without_blocking_removal() {
    run(async |a, b, shared, store, source| {
        connect(a, source.at("camera")).await;
        eventually(async || root(b, shared).await.is_ok()).await;

        // The provider rejects the key after rotation.
        source.denied.store(true, Ordering::SeqCst);
        let media = root(b, shared).await.unwrap().ino;
        assert!(callback(b, move |vfs| vfs.readdir(media)).await.is_err());
        let row = &b.external_attachments()[0];
        assert_eq!(row.credential, ExternalCredential::Rejected);
        assert_eq!(row.health, ExternalHealth::Unavailable);

        // A restored volume keeps the binding without its key.
        store.rows.lock()[0].1 = None;
        let c = mount("live-c", store);
        eventually(async || !c.vfs.external_attachments().is_empty()).await;
        let row = &c.vfs.external_attachments()[0];
        assert_eq!(row.credential, ExternalCredential::Missing);
        assert_eq!(row.health, ExternalHealth::Unavailable);
        assert!(root(&c.vfs, shared).await.is_err());
        assert!(c.vfs.create(shared, b"media", 0, 0, 0o644).is_err());
        c.vfs
            .disconnect_external("shared/media".into())
            .await
            .unwrap();
        c.vfs.create(shared, b"media", 0, 0, 0o644).unwrap();
        c.vfs.shutdown(Duration::from_secs(5)).await.unwrap();
        tokio::task::block_in_place(|| drop(c));
        eventually(async || a.external_attachments().is_empty()).await;
    });
}

#[test]
fn live_unverified_metadata_suspends_and_recovers_the_same_root() {
    run(async |a, _, shared, store, source| {
        connect(a, source.at("camera")).await;
        let before = root(a, shared).await.unwrap().ino;
        let refresh = async || {
            let _changes = a.byos.control.changes.lock().await;
            a.refresh_external().await
        };
        // An unreachable service only delays what a peer changed.
        store.fail(Some(AttachmentError::Unavailable));
        assert!(refresh().await.is_err());
        assert_eq!(root(a, shared).await.unwrap().ino, before);
        assert!(a.create(shared, b"ordinary", 0, 0, 0o644).is_ok());
        // Expired verification and contradicting history are not served.
        a.byos.control.state.lock().verified = Some(Instant::now() - GRACE);
        assert!(refresh().await.is_err());
        assert!(root(a, shared).await.is_err());
        assert_eq!(
            a.external_attachments()[0].health,
            ExternalHealth::Suspended
        );
        assert!(a.create(shared, b"media", 0, 0, 0o644).is_err());
        super::super::tests::protected(a.enforce_retained_view_delete_access(shared));
        store.fail(None);
        refresh().await.unwrap();
        assert_eq!(root(a, shared).await.unwrap().ino, before);
        store.fail(Some(AttachmentError::Corrupt));
        assert!(refresh().await.is_err());
        assert!(root(a, shared).await.is_err());
        store.fail(None);
        refresh().await.unwrap();
        assert_eq!(root(a, shared).await.unwrap().ino, before);
    });
}

#[test]
fn live_stalled_source_is_bounded_and_isolated() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let media = root(a, shared).await.unwrap().ino;
        source.stalled.store(true, Ordering::SeqCst);
        let started = Instant::now();
        let mut waits = tokio::task::JoinSet::new();
        for _ in 0..6 {
            let vfs = a.clone();
            waits.spawn_blocking(move || vfs.readdir(media));
        }
        // Excess waiters return at once and ordinary work never waits.
        for _ in 0..2 {
            let refused = waits.join_next().await.unwrap().unwrap();
            assert!(
                matches!(&refused, Err(VfsError::Io(error)) if error.kind() == std::io::ErrorKind::Other),
                "{refused:?}"
            );
        }
        let created = callback(a, move |vfs| {
            vfs.create(shared, b"local", 0, 0, 0o644)?;
            vfs.readdir(shared).map(|entries| entries.len())
        });
        assert_eq!(created.await.unwrap(), 2);
        assert!(started.elapsed() < Duration::from_secs(4));
        source.stalled.store(false, Ordering::SeqCst);
        while let Some(result) = waits.join_next().await {
            assert_eq!(result.unwrap().unwrap().len(), 2);
        }
        // The shared inventory answers later callers without another request.
        let requests = source.requests.load(Ordering::SeqCst);
        assert_eq!(
            callback(a, move |vfs| vfs.readdir(media))
                .await
                .unwrap()
                .len(),
            2
        );
        assert_eq!(source.requests.load(Ordering::SeqCst), requests);
    });
}

#[test]
fn live_read_only_mount_serves_attachments_and_refuses_changes() {
    let source = Source::start();
    let store = store();
    let writer = mount("live-ro-writer", &store);
    let temp = studiofs_test_support::workspace_target_tempdir("byos-live-ro-");
    let (runtime, mut ro_vfs, meta) = make_unstarted_test_vfs(&temp, "live-ro-reader");
    let mut format = studiofs_meta::MetaFormat::get_format_info(meta.as_ref()).unwrap();
    format.uuid = store.volume.to_string();
    studiofs_meta::MetaFormat::set_format_info(meta.as_ref(), &format).unwrap();
    let shared = ro_vfs.mkdir(ROOT_INO, b"shared", 0, 0, 0o755).unwrap().ino;
    assert_eq!(shared, writer.shared);
    Arc::get_mut(&mut ro_vfs).unwrap().read_only_mount = true;
    assert!(ro_vfs.byos.control.store.set(store.peer()).is_ok());
    let _guard = runtime.enter();
    ro_vfs.start().unwrap();
    ro_vfs.start().unwrap();

    writer._runtime.block_on(async {
        tokio::time::timeout(Duration::from_secs(15), async {
            connect(&writer.vfs, source.at("camera")).await;
            // Read-only mount refuses mutating control operations...
            assert!(matches!(
                ro_vfs.check_external_control(),
                Err(ExternalError::ReadOnly)
            ));
            assert!(matches!(
                ro_vfs
                    .connect_external("shared/other".into(), source.at("camera"), keys())
                    .await,
                Err(ExternalError::ReadOnly)
            ));
            assert!(matches!(
                ro_vfs.disconnect_external("shared/media".into()).await,
                Err(ExternalError::ReadOnly)
            ));
            // ...but still projects and reads the shared read-only attachment.
            eventually(async || root(&ro_vfs, shared).await.is_ok()).await;
            let media = root(&ro_vfs, shared).await.unwrap().ino;
            ro_vfs.refresh_external_listing("shared/media").unwrap();
            let clip = callback(&ro_vfs, move |vfs| vfs.lookup(media, b"clip.mov"))
                .await
                .unwrap();
            assert_eq!(
                ro_vfs.read(clip.ino, 0, 64).await.unwrap(),
                &b"0123456789"[..]
            );
            assert_eq!(ro_vfs.external_attachments().len(), 1);
            for vfs in [&writer.vfs, &ro_vfs] {
                vfs.shutdown(Duration::from_secs(5)).await.unwrap();
            }
        })
        .await
        .expect("read-only attachment test timed out");
    });
}

#[test]
fn live_connect_sets_verified_grace_immediately() {
    let source = Source::start();
    let store = store();
    // Do not start background_external_attachments so `verified` is only set by connect.
    let temp = studiofs_test_support::workspace_target_tempdir("byos-live-grace-");
    let (runtime, vfs, meta) = make_unstarted_test_vfs(&temp, "live-grace");
    let mut format = studiofs_meta::MetaFormat::get_format_info(meta.as_ref()).unwrap();
    format.uuid = store.volume.to_string();
    studiofs_meta::MetaFormat::set_format_info(meta.as_ref(), &format).unwrap();
    assert!(vfs.byos.control.store.set(store.peer()).is_ok());
    let shared = vfs.mkdir(ROOT_INO, b"shared", 0, 0, 0o755).unwrap().ino;

    runtime.block_on(async {
        connect(&vfs, source.at("camera")).await;
        // A transient metadata failure immediately after connect must honor GRACE.
        vfs.suspend_external(&AttachmentError::Unavailable);
        let rows = vfs.external_attachments();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].health, ExternalHealth::Healthy);
        assert!(root(&vfs, shared).await.is_ok());
        vfs.shutdown(Duration::from_secs(5)).await.unwrap();
    });
}

#[test]
fn live_shutdown_unblocks_stalled_cold_load_promptly() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let media = root(a, shared).await.unwrap().ino;
        source.stalled.store(true, Ordering::SeqCst);
        let vfs = a.clone();
        let stalled = tokio::task::spawn_blocking(move || vfs.readdir(media));
        // Wait until the cold loader has actually entered its waiting slot.
        eventually(async || a.byos.cold.waiting_count() == 1).await;
        let started = Instant::now();
        a.shutdown(Duration::from_secs(5)).await.unwrap();
        let result = stalled.await.unwrap();
        assert!(result.is_err(), "{result:?}");
        assert!(
            started.elapsed() < Duration::from_secs(3),
            "shutdown waited too long for stalled cold load: {:?}",
            started.elapsed()
        );
    });
}

// Two complete mounts over one real metadata service: nothing here is shared
// in process, so convergence comes only from normal replication.
#[cfg(feature = "test-byos")]
fn replicated_peers(server: &str) {
    use studiofs_data::DataStoreConfig;
    use studiofs_meta::contract_harness::attachments::{
        activate_attachments, provision_attachment_volume,
    };
    use studiofs_meta::{MetaFormat, MetaOpenOptions, RedbMetaEngine};
    let dsn = std::env::var(server).expect("disposable test server required");
    let temp = studiofs_test_support::workspace_target_tempdir("byos-replicated-");
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let _guard = runtime.enter();
    let seed = temp.path().join("seed");
    let (format, checkpoint) = runtime
        .block_on(provision_attachment_volume(&dsn, &seed))
        .unwrap();
    let open = |name: &str| {
        let path = temp.path().join(name);
        let local = RedbMetaEngine::open(&path).unwrap();
        local.set_format_info(&format).unwrap();
        local.import_serving_checkpoint_bytes(&checkpoint).unwrap();
        drop(local);
        let options = MetaOpenOptions {
            background_poll: true,
            fresh_client: true,
            ..Default::default()
        };
        let meta = studiofs_meta::open_meta_engine_with_options(&path, options).unwrap();
        let vfs = StudioVfs::new(
            meta,
            &DataStoreConfig::from(&format),
            temp.path().join(format!("{name}-cache")).to_str().unwrap(),
            64 << 20,
            32 << 20,
            crate::vfs::VfsConfig::default().try_into().unwrap(),
        )
        .unwrap();
        vfs.spawn_background_task(
            vfs.clone()
                .background_metadata_invalidation(Duration::from_millis(200)),
        );
        vfs.spawn_background_task(vfs.clone().background_external_attachments());
        vfs
    };
    let source = Source::start();
    // An ordinary volume refuses before anything reaches the provider.
    let early = open("early");
    runtime.block_on(async {
        assert!(matches!(
            early
                .connect_external("media".into(), source.at("camera"), keys())
                .await,
            Err(ExternalError::NotEnabled)
        ));
        assert_eq!(source.requests.load(Ordering::SeqCst), 0);
        early.shutdown(Duration::from_secs(10)).await.unwrap();
    });
    drop(early);
    runtime
        .block_on(activate_attachments(&dsn, &format))
        .unwrap();
    let (a, b) = (open("a"), open("b"));
    runtime.block_on(async {
        for vfs in [&a, &b] {
            eventually(async || vfs.check_external_control().is_ok()).await;
        }
        let shared = callback(&a, |vfs| vfs.mkdir(ROOT_INO, b"shared", 0, 0, 0o755))
            .await
            .unwrap()
            .ino;
        callback(&a, move |vfs| vfs.mkdir(shared, b"neighbour", 0, 0, 0o755))
            .await
            .unwrap();
        let mut previous = 0;
        for (connector, remover, prefix, content) in [
            (&a, &b, "camera", &b"0123456789"[..]),
            (&b, &a, "other", b"replacement"),
        ] {
            let row = connect(connector, source.at(prefix)).await;
            assert!(row.generation > previous);
            previous = row.generation;
            for vfs in [&a, &b] {
                eventually(async || root(vfs, shared).await.is_ok()).await;
                let media = root(vfs, shared).await.unwrap().ino;
                let clip = callback(vfs, move |vfs| vfs.lookup(media, b"clip.mov")).await;
                assert_eq!(vfs.read(clip.unwrap().ino, 0, 64).await.unwrap(), content);
                let rows = vfs.external_attachments();
                assert_eq!((rows.len(), rows[0].id), (1, row.id));
                assert_eq!(rows[0].path, "shared/media");
            }
            source.offline.store(true, Ordering::SeqCst);
            remover
                .disconnect_external("shared/media".into())
                .await
                .unwrap();
            for vfs in [&a, &b] {
                eventually(async || root(vfs, shared).await.is_err()).await;
                eventually(async || vfs.external_attachments().is_empty()).await;
                let neighbour =
                    async || callback(vfs, move |vfs| vfs.lookup(shared, b"neighbour")).await;
                eventually(async || neighbour().await.is_ok()).await;
            }
            source.offline.store(false, Ordering::SeqCst);
        }
        for vfs in [&a, &b] {
            vfs.shutdown(Duration::from_secs(10)).await.unwrap();
        }
    });
    drop(_guard);
    drop((a, b));
}

#[cfg(feature = "test-byos")]
#[test]
#[ignore = "requires a disposable loopback server in ATTACHMENTS_PG_URL"]
fn replicated_peers_converge_on_postgresql() {
    replicated_peers("ATTACHMENTS_PG_URL");
}

#[cfg(feature = "test-byos")]
#[test]
#[ignore = "requires a disposable loopback server in ATTACHMENTS_VALKEY_URL"]
fn replicated_peers_converge_on_valkey() {
    replicated_peers("ATTACHMENTS_VALKEY_URL");
}

#[test]
fn live_projection_rejects_delete_disposition_before_cleanup() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        let file = callback(a, move |vfs| vfs.lookup(root, b"clip.mov"))
            .await
            .unwrap()
            .ino;
        for ino in [root, file] {
            super::super::tests::protected(a.enforce_retained_view_delete_access(ino));
        }
    });
}

#[test]
fn live_projection_rejects_reserved_xattr_mutations_as_read_only() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        let file = callback(a, move |vfs| vfs.lookup(root, b"clip.mov"))
            .await
            .unwrap()
            .ino;
        for ino in [root, file] {
            let name = b"user.studiofs.scratch";
            super::super::tests::protected(a.set_xattr(ino, name, b"1", 0));
            super::super::tests::protected(a.remove_xattr(ino, name));
        }
    });
}

#[test]
fn live_projection_protects_truncation_and_keeps_read_only_sync_local() {
    run(async |a, _, shared, _, source| {
        use super::super::tests::protected;
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        let (file, fh) = callback(a, move |vfs| {
            let file = vfs.lookup(root, b"clip.mov").unwrap().ino;
            let fh = vfs.open_file(file, OpenFlags::RDONLY, false).unwrap();
            (file, fh)
        })
        .await;
        source.offline.store(true, Ordering::SeqCst);
        let before = source.requests.load(Ordering::SeqCst);
        protected(a.write(file, 0, b"x").await);
        protected(a.setattr_with_handle(Some(fh), file, crate::vfs::SetattrArgs::size_only(0)));
        protected(a.open_file(file, OpenFlags::RDONLY, true));
        a.create(shared, b"local", 0, 0, 0o644).unwrap();
        protected(a.rename(shared, b"local", shared, b"media", true));
        protected(a.unlink(shared, b"media"));
        protected(a.set_xattr(root, b"user.test", b"value", 0));
        protected(a.remove_xattr(root, b"user.test"));
        a.flush_fh(fh).await.unwrap();
        a.fsync_fh(fh).await.unwrap();
        a.fsync(file, false).await.unwrap();
        a.release_fh(fh).await.unwrap();
        assert_eq!(source.requests.load(Ordering::SeqCst), before);
    });
}

#[test]
fn live_projection_preserves_ancestor_and_ignores_scratch_rules() {
    run(async |a, _, shared, _, source| {
        use super::super::tests::{install_byos_ignore_rules, protected};
        let row = connect(a, source.at("camera")).await;
        let media = root(a, shared).await.unwrap().ino;
        let file = callback(a, move |vfs| vfs.lookup(media, b"clip.mov"))
            .await
            .unwrap()
            .ino;
        a.spawn_background_task(a.clone().background_ignore_rules());
        install_byos_ignore_rules(a, b"media/\n*.mov\nbuild/\n").await;
        let scratch = a.mkdir(ROOT_INO, b"build", 0, 0, 0o755).unwrap().ino;
        assert!(a.is_scratch_inode(scratch).unwrap());
        for ino in [media, file] {
            assert!(!a.is_scratch_inode(ino).unwrap());
        }
        protected(a.rmdir(ROOT_INO, b"shared"));
        protected(a.rename(ROOT_INO, b"shared", scratch, b"child", false));
        for name in [
            b".Trash" as &[u8],
            b".Trashes",
            b"$RECYCLE.BIN",
            b".Spotlight-V100",
            b".fseventsd",
        ] {
            protected(a.rename(ROOT_INO, b"shared", ROOT_INO, name, true));
        }
        for name in [b".Trash" as &[u8], b".Spotlight-V100"] {
            let excluded = a.mkdir(ROOT_INO, name, 0, 0, 0o755).unwrap().ino;
            protected(a.rename(ROOT_INO, b"shared", excluded, b"child", true));
        }
        a.rename(ROOT_INO, b"shared", ROOT_INO, b"moved", false)
            .unwrap();
        let after = a.external_attachments().pop().unwrap();
        assert_eq!(after.path, "moved/media");
        assert_eq!((after.id, after.generation), (row.id, row.generation));
        assert_eq!(root(a, shared).await.unwrap().ino, media);
        assert_eq!(a.lookup(media, b"clip.mov").unwrap().ino, file);
    });
}

#[test]
fn live_projection_omissions_identify_candidates_and_reasons() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        for name in ["%FF", "bad%0A%1B%3F", "dual", "dual/item", "é", "e\u{301}"] {
            source
                .objects
                .lock()
                .insert(format!("camera/{name}"), vec![1]);
        }
        let root = root(a, shared).await.unwrap().ino;
        callback(a, move |vfs| {
            for _ in 0..2 {
                assert_eq!(vfs.readdir(root).unwrap().len(), 2);
                for name in ["Same", "same", "dual", "é", "e\u{301}"] {
                    assert!(matches!(vfs.lookup(root, name.as_bytes()), Err(VfsError::Io(e)) if e.kind() == ErrorKind::NotFound));
                }
            }
        }).await;
        let rows = a.external_attachments();
        assert_eq!(rows[0].skipped, 8);
        let examples = &rows[0].omission_examples;
        assert_eq!(examples.len(), 8);
        for sample in [
            "invalid name: %FF",
            "invalid name: bad%0A%1B%3F",
            "file/directory collision: dual",
            "case/Unicode collision: Same",
            "case/Unicode collision: e%CC%81",
        ] {
            assert!(examples.iter().any(|s| s == sample), "{examples:?}");
        }
    });
}

#[test]
fn live_projection_enumeration_bypasses_persistent_bridge_snapshots() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        let day = callback(a, move |vfs| vfs.lookup(root, b"day1"))
            .await
            .unwrap()
            .ino;
        assert!(a.should_bypass_bridge_entry_cache(root));
        assert!(a.should_bypass_bridge_entry_cache(day));
        assert!(!a.should_bypass_bridge_entry_cache(shared));
    });
}

#[test]
fn live_projection_validates_lookup_components_before_loading() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        let before = source.requests.load(Ordering::SeqCst);
        callback(a, move |vfs| {
            assert!(matches!(
                vfs.lookup(root, &[b'x'; 256]),
                Err(VfsError::NameTooLong(256))
            ));
            for name in [b"" as &[u8], b".", b"..", b"dir/file", b"nul\0byte"] {
                assert!(matches!(
                    vfs.lookup(root, name),
                    Err(VfsError::InvalidName(_))
                ));
            }
        })
        .await;
        assert_eq!(source.requests.load(Ordering::SeqCst), before);
    });
}

#[test]
fn live_projection_rejects_collisions_with_overlong_decomposed_names() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        for name in ["é".repeat(86), "e\u{301}".repeat(86)] {
            source
                .objects
                .lock()
                .insert(format!("camera/{name}"), vec![1]);
        }
        callback(a, move |vfs| {
            let entries = vfs.readdir(root).unwrap();
            assert_eq!(entries.len(), 2);
            assert!(vfs.lookup(root, "é".repeat(86).as_bytes()).is_err());
        })
        .await;
        assert_eq!(a.external_attachments()[0].skipped, 4);
    });
}

#[test]
fn live_projection_omission_samples_are_bounded_and_replaced_on_rescan() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let media = root(a, shared).await.unwrap().ino;
        for i in 0..12 {
            source
                .objects
                .lock()
                .insert(format!("camera/day1/{i:02}-{}?", "x".repeat(180)), vec![]);
        }
        let list = move |vfs: &Arc<StudioVfs>| {
            let day = vfs.lookup(media, b"day1").unwrap();
            vfs.readdir(day.ino).unwrap();
        };
        callback(a, list).await;
        let row = a.external_attachments().pop().unwrap();
        assert_eq!(row.skipped, 14);
        assert_eq!(row.omission_examples.len(), 8);
        assert!(
            row.omission_examples
                .iter()
                .all(|s| s.is_ascii() && s.len() <= 160)
        );
        assert!(row.omission_examples[2].starts_with("invalid name: day1/00-"));
        assert!(row.omission_examples[2].ends_with("..."));

        // The refreshed epoch must not inherit a previous scan's examples.
        let requests = source.requests.load(Ordering::SeqCst);
        assert!(matches!(
            a.refresh_external_listing("shared/media/day1"),
            Err(ExternalError::NotAttached)
        ));
        a.refresh_external_listing("shared/media").unwrap();
        assert_eq!(source.requests.load(Ordering::SeqCst), requests);
        let cleared = a.external_attachments().pop().unwrap();
        assert_eq!(cleared.skipped, 0);
        assert!(cleared.omission_examples.is_empty());
        callback(a, list).await;
        assert_eq!(a.external_attachments()[0], row);
    });
}

#[test]
fn live_projection_handle_writes_refuse_before_handle_access() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        let (ino, fh) = callback(a, move |vfs| {
            let ino = vfs.lookup(root, b"clip.mov").unwrap().ino;
            (ino, vfs.open_file(ino, OpenFlags::RDONLY, false).unwrap())
        })
        .await;
        let before = source.requests.load(Ordering::SeqCst);
        let policy = crate::LocalSyncPolicy::Opportunistic;
        let results = [
            a.write_fh(fh, ino, 0, b"x").await,
            a.write_fh_with_deferred_materialize(fh, ino, 0, b"x", policy)
                .await,
            a.write_fh_owned_with_deferred_materialize(
                fh,
                ino,
                0,
                bytes::Bytes::from_static(b"x"),
                policy,
            )
            .await,
        ];
        a.release_fh(fh).await.unwrap();
        assert_eq!(source.requests.load(Ordering::SeqCst), before);
        assert!(
            results.iter().all(
                |r| matches!(r, Err(VfsError::Io(e)) if e.kind()==ErrorKind::ReadOnlyFilesystem)
            ),
            "{results:?}"
        );
    });
}

#[test]
fn live_projection_acl_changes_refuse_before_metadata() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        let results = [
            a.set_acl_rule(root, "*", AccessLevel::ReadWrite),
            a.remove_acl_rule(root, "*"),
        ];
        assert!(
            results.iter().all(
                |r| matches!(r, Err(VfsError::Io(e)) if e.kind()==ErrorKind::ReadOnlyFilesystem)
            ),
            "{results:?}"
        );
    });
}

#[test]
fn live_projection_refresh_folds_slot_without_provider_io() {
    run(async |a, _, _, _, source| {
        a.connect_external("shared/Média".into(), source.at("camera"), keys())
            .await
            .unwrap();
        let before = source.requests.load(Ordering::SeqCst);
        a.refresh_external_listing("shared/ME\u{301}DIA").unwrap();
        assert_eq!(source.requests.load(Ordering::SeqCst), before);
    });
}

#[test]
fn live_mutating_windows_paths_stop_at_the_attachment() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let before = source.requests.load(Ordering::SeqCst);
        callback(a, move |vfs| {
            let resolver = vfs.namespace_resolver(crate::NamespacePathStyle::Windows);
            let path = r"\shared\media\day1\note.txt";
            super::super::tests::protected(resolver.resolve_path_for_mutation(path));
            super::super::tests::protected(resolver.resolve_parent_for_mutation(path));
            super::super::tests::protected(resolver.resolve_path_for_mutation(r"\shared\media"));
            assert_eq!(
                resolver.resolve_path_for_mutation(r"\shared").unwrap().ino,
                shared
            );
            super::super::tests::protected(vfs.enforce_retained_view_delete_access(shared));
        })
        .await;
        assert_eq!(source.requests.load(Ordering::SeqCst), before);
    });
}

#[test]
fn live_rename_bookkeeping_never_looks_up_external_targets() {
    run(async |a, _, shared, _, source| {
        connect(a, source.at("camera")).await;
        let root = root(a, shared).await.unwrap().ino;
        let local = a.create(shared, b"local", 0, 0, 0o644).unwrap().ino;
        let before = source.requests.load(Ordering::SeqCst);
        callback(a, move |vfs| {
            for (parent, name, dest, target) in [
                (shared, b"local".as_slice(), root, b"day1".as_slice()),
                (root, b"day1", shared, b"local"),
                (shared, b"media", shared, b"local"),
                (shared, b"local", shared, b"media"),
            ] {
                super::super::tests::protected(
                    vfs.lookup_rename_destination(parent, name, dest, target),
                );
            }
            assert!(
                vfs.lookup_rename_destination(shared, b"media", shared, b"media")
                    .unwrap()
                    .is_none()
            );
            assert_eq!(
                vfs.lookup_rename_destination(shared, b"other", shared, b"local")
                    .unwrap()
                    .unwrap()
                    .ino,
                local
            );
        })
        .await;
        assert_eq!(source.requests.load(Ordering::SeqCst), before);
    });
}

#[test]
fn live_case_only_rename_carries_ancestor() {
    run(async |a, _, shared, _, source| {
        let first = connect(a, source.at("camera")).await;
        // No-replace still reports an existing folded target, as on an ordinary volume.
        assert!(matches!(
            a.rename(ROOT_INO, b"shared", ROOT_INO, b"Shared", false),
            Err(VfsError::Meta(studiofs_meta::MetaError::EntryExists { .. }))
        ));
        a.rename(ROOT_INO, b"shared", ROOT_INO, b"Shared", true)
            .unwrap();
        assert_eq!(a.lookup(ROOT_INO, b"Shared").unwrap().ino, shared);
        let after = a.external_attachments().pop().unwrap();
        // redb treats a rename over the same inode as a successful no-op.
        assert_eq!(after.path, first.path);
        let other = a.mkdir(ROOT_INO, b"other", 0, 0, 0o755).unwrap().ino;
        super::super::tests::protected(a.rename(ROOT_INO, b"other", ROOT_INO, b"Shared", true));
        assert_eq!(a.lookup(ROOT_INO, b"other").unwrap().ino, other);
        assert_eq!((first.id, first.generation), (after.id, after.generation));
    });
}

#[test]
fn live_windows_directory_open_with_write_rights_is_not_a_mutation() {
    run(async |a, _, _, _, source| {
        connect(a, source.at("camera")).await;
        callback(a, |vfs| {
            let resolver = vfs.namespace_resolver(crate::NamespacePathStyle::Windows);
            for path in [r"\shared\media", r"\shared\media\day1"] {
                super::super::tests::protected(resolver.resolve_path_for_write_open(path, true));
                assert_eq!(
                    resolver
                        .resolve_path_for_write_open(path, false)
                        .unwrap()
                        .kind,
                    studiofs_meta::FileType::Directory
                );
            }
            super::super::tests::protected(
                resolver.resolve_path_for_write_open(r"\shared\media\clip.mov", false),
            );
        })
        .await;
    });
}

#[test]
fn live_restart_reclaims_ranges_detached_while_offline() {
    let temp = studiofs_test_support::workspace_target_tempdir("byos-offline-");
    let (runtime, vfs, _) = make_unstarted_test_vfs(&temp, "offline");
    let store = store();
    assert!(vfs.byos.control.store.set(store.peer()).is_ok());
    let root = vfs.byos.control.cache_root.join("byos/aa");
    std::fs::create_dir_all(&root).unwrap();
    let orphan = root.join("a".repeat(128));
    std::fs::write(&orphan, [1; 40]).unwrap();
    runtime.block_on(async {
        vfs.refresh_external().await.unwrap();
        assert!(
            vfs.byos.files.get().is_some(),
            "no recovery on an empty verified view"
        );
        eventually(async || !orphan.exists()).await;
        vfs.shutdown(Duration::from_secs(5)).await.unwrap();
    });
}

#[test]
fn byos_live_notifications_release_control_and_remove_once() {
    use crate::ProjectedChange::{self, Added, Modified, Removed};
    struct Witness {
        v: Weak<StudioVfs>,
        events: Mutex<Vec<(ProjectedChange, bool, Vec<String>)>>,
    }
    impl crate::KernelInvalidator for Witness {
        fn inval_inode(&self, _: Ino) {}
        fn inval_projected_directory(
            &self,
            _: Ino,
            name: &[u8],
            mut t: crate::ProjectedInvalidation,
        ) {
            assert_eq!(name, b"media");
            let v = self.v.upgrade().unwrap();
            let free = v.byos.control.state.try_lock().is_some();
            let mut paths = Vec::new();
            while t.has_more() {
                let page = t.next_page(2);
                assert!(!page.is_empty());
                paths.extend(page.into_iter().map(|x| x.1));
            }
            self.events.lock().push((t.change, free, paths));
        }
    }
    let s = Source::start();
    let store = store();
    let tmp = studiofs_test_support::workspace_target_tempdir("byos-notify-");
    let (rt, v, meta) = make_unstarted_test_vfs(&tmp, "byos-notify");
    let mut f = studiofs_meta::MetaFormat::get_format_info(meta.as_ref()).unwrap();
    f.uuid = store.volume.to_string();
    studiofs_meta::MetaFormat::set_format_info(meta.as_ref(), &f).unwrap();
    assert!(v.byos.control.store.set(store.peer()).is_ok());
    rt.block_on(async {
        v.byos.cold.start(&v);
        let p = v.mkdir(ROOT_INO, b"shared", 0, 0, 0o755).unwrap().ino;
        let w = Arc::new(Witness {
            v: Arc::downgrade(&v),
            events: Mutex::default(),
        });
        v.set_kernel_invalidator(w.clone());
        connect(&v, s.at("camera")).await;
        let r = root(&v, p).await.unwrap().ino;
        callback(&v, move |v| {
            let d = v.lookup(r, b"day1").unwrap().ino;
            v.lookup(d, b"a.txt").unwrap();
        })
        .await;
        s.objects.lock().remove("camera/day1/a.txt").unwrap();
        let before = s.requests.load(Ordering::SeqCst);
        v.refresh_external_listing("shared/media").unwrap();
        {
            let _serial = v.byos.control.changes.lock().await;
            v.suspend_external(&AttachmentError::Corrupt);
            v.refresh_external().await.unwrap();
        }
        v.disconnect_external("shared/media".into()).await.unwrap();
        assert_eq!(s.requests.load(Ordering::SeqCst), before);
        let events = w.events.lock().clone();
        assert!(
            events.iter().all(|e| e.1),
            "control.state held inside adapter"
        );
        let actions: Vec<_> = events.iter().map(|e| e.0).collect();

        assert_eq!(actions, [Added, Modified, Removed, Added, Removed]);
        for e in &events[1..] {
            assert!(e.2.iter().any(|n| n == "day1/a.txt"));
        }
        v.shutdown(Duration::from_secs(5)).await.unwrap();
    });
}
