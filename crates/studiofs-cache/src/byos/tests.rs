use super::*;
use std::sync::atomic::{AtomicBool, Ordering};
use tokio::sync::Notify;

const M: u64 = 1 << 20;
struct Fake {
    key: String,
    version: Option<&'static [u8]>,
    size: u64,
    calls: Mutex<Vec<Range<u64>>>,
    fail: Mutex<Option<u64>>,
    short: AtomicBool,
    pause: AtomicBool,
    started: Notify,
    resume: Notify,
}
impl Fake {
    fn new(size: u64) -> Self {
        Self {
            key: "dir/É+a".into(),
            version: Some(b"1"),
            size,
            calls: Mutex::default(),
            fail: Mutex::default(),
            short: false.into(),
            pause: false.into(),
            started: Notify::new(),
            resume: Notify::new(),
        }
    }
    fn calls(&self) -> Vec<Range<u64>> {
        std::mem::take(&mut *self.calls.lock())
    }
}
impl Source for Fake {
    type Error = &'static str;
    fn object(&self) -> Object<'_> {
        Object {
            key: self.key.as_bytes(),
            etag: b"tag",
            version: self.version,
            size: self.size,
        }
    }
    async fn read_if_match(&self, r: Range<u64>) -> Result<Bytes, Self::Error> {
        self.calls.lock().push(r.clone());
        if self.pause.swap(false, Ordering::SeqCst) {
            self.started.notify_one();
            self.resume.notified().await;
        }
        if *self.fail.lock() == Some(r.start) {
            return Err("changed");
        }
        if self.short.load(Ordering::Relaxed) {
            return Ok(Bytes::new());
        }
        let mut data = Vec::new();
        let mut pos = r.start;
        while pos < r.end {
            let len = (r.end - pos).min(CHUNK - pos % CHUNK);
            data.resize(data.len() + len as usize, (pos / CHUNK) as u8);
            pos += len;
        }
        Ok(data.into())
    }
}
fn attachment(n: u64) -> Attachment {
    Attachment::new(
        Uuid::from_u128(1),
        Uuid::from_u128(2),
        n.try_into().unwrap(),
    )
}
fn setup() -> (tempfile::TempDir, RangeCache, Attachment) {
    let root = studiofs_test_support::workspace_target_tempdir("byos-");
    let cache = RangeCache::open(root.path(), 64 * M, 16).unwrap();
    (root, cache, attachment(1))
}
fn sample(b: &[u8]) -> (usize, u8, u8) {
    (b.len(), b[0], b[b.len() - 1])
}

#[tokio::test]
async fn cold_warm_mixed_and_eof() {
    let (_root, c, a) = setup();
    let s = Fake::new(33 * M + 7);
    for expected in [Some(20 * M..32 * M), None] {
        assert_eq!(
            c.read(&a, &s, 22 * M..30 * M, sample).await,
            Ok((8 * M as usize, 5, 7))
        );
        assert!(s.calls().into_iter().eq(expected));
    }
    assert_eq!(
        c.read(&a, &s, 19 * M..40 * M, sample).await,
        Ok(((14 * M + 7) as usize, 4, 8))
    );
    assert_eq!(s.calls(), [16 * M..20 * M, 32 * M..s.size]);
    assert_eq!(c.read(&a, &s, s.size..u64::MAX, <[u8]>::len).await, Ok(0));
    assert!(s.calls().is_empty());
}

#[tokio::test]
async fn bounded_spans_and_failed_fill() {
    let (_root, c, a) = setup();
    let s = Fake::new(20 * M);
    *s.fail.lock() = Some(SPAN);
    assert_eq!(
        c.read(&a, &s, 0..s.size, sample).await,
        Err(Error::Provider("changed"))
    );
    assert_eq!(s.calls(), [0..SPAN, SPAN..s.size]);
    assert_eq!(c.usage(), 0);
    s.short.store(true, Ordering::Relaxed);
    assert_eq!(
        c.read(&a, &s, 0..1, sample).await,
        Err(Error::InvalidResponse)
    );
    assert_eq!(c.usage(), 0);
    s.short.store(false, Ordering::Relaxed);
    assert!(c.read(&a, &s, 0..1, sample).await.is_ok());
    assert_eq!(s.calls(), [0..CHUNK, 0..CHUNK]);
}

#[tokio::test]
async fn exact_names_versions_and_generations() {
    let (root, c, a) = setup();
    let mut s = Fake::new(7);
    for key in ["A", "a", "é", "e\u{301}", &"../private:".repeat(1000)] {
        s.key = key.into();
        c.read(&a, &s, 0..1, sample).await.unwrap();
    }
    s.version = None;
    c.read(&a, &s, 0..1, sample).await.unwrap();
    c.read(&attachment(2), &s, 0..1, sample).await.unwrap();
    c.read(&a, &s, 0..1, sample).await.unwrap();
    assert_eq!(s.calls().len(), 7);
    assert!(!root.path().join("index").exists());
    assert_eq!(c.usage(), 7 * (7 + 32));
}

#[tokio::test]
async fn restart_evict_and_shrink() {
    let (root, c, a) = setup();
    let s = Fake::new(8);
    c.read(&a, &s, 0..1, sample).await.unwrap();
    drop(c);
    let c = RangeCache::open(root.path(), 40, 1).unwrap();
    c.read(&a, &s, 0..1, sample).await.unwrap();
    assert_eq!(s.calls().len(), 1);
    c.read(&attachment(2), &s, 0..1, sample).await.unwrap();
    assert_eq!(c.usage(), 40);
    assert_eq!(c.set_budget(0).unwrap(), 0);
    drop(c);
    let c = RangeCache::open(root.path(), 0, 1).unwrap();
    c.read(&a, &s, 0..1, sample).await.unwrap();
    assert_eq!(c.usage(), 0);
    assert_eq!(s.calls().len(), 2);
}

#[tokio::test]
async fn overlapping_flight_and_retirement() {
    let (_root, c, a) = setup();
    let s = Fake::new(10);
    s.pause.store(true, Ordering::Relaxed);
    let leader = c.read(&a, &s, 0..5, sample);
    let follower = async {
        s.started.notified().await;
        let second = c.read(&a, &s, 3..7, sample);
        tokio::pin!(second);
        tokio::select! {biased; result=&mut second=>panic!("early {result:?}"), _=std::future::ready(())=>{}}
        s.resume.notify_one();
        second.await
    };
    let (x, y) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(leader, follower)
    })
    .await
    .unwrap();
    assert_eq!((x, y), (Ok((5, 0, 0)), Ok((4, 0, 0))));
    assert_eq!(s.calls().len(), 1);
    a.retire();
    assert_eq!(c.read(&a, &s, 0..1, sample).await, Err(Error::Retired));
    assert!(s.calls().is_empty());
}

#[tokio::test]
async fn retire_during_fetch() {
    let (_root, c, a) = setup();
    let s = Fake::new(10);
    s.pause.store(true, Ordering::Relaxed);
    let retire = async {
        s.started.notified().await;
        a.retire();
        s.resume.notify_one();
    };
    let (result, ()) = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        tokio::join!(c.read(&a, &s, 0..1, sample), retire)
    })
    .await
    .unwrap();
    assert_eq!(result, Err(Error::Retired));
    assert_eq!(c.usage(), 0);
}

#[tokio::test]
async fn subscriber_between_publication_and_leader_drop() {
    let (_root, c, a) = setup();
    let s = Fake::new(8);
    let mut leader = c.claim(&a, &s.object(), &(0..1), None);
    c.fill(&a, &s, &mut leader).await.unwrap();
    let mut late = c.claim(&a, &s.object(), &(0..1), None);
    drop(leader);
    assert_eq!(c.fill(&a, &s, &mut late).await, Ok(()));
    assert_eq!(s.calls().len(), 1);
}

#[tokio::test]
async fn cancelled_owner_releases_waiters_and_allows_retry() {
    let (_root, c, a) = setup();
    let s = Fake::new(8);
    let owner = c.claim(&a, &s.object(), &(0..1), None);
    let mut waiting = c.claim(&a, &s.object(), &(0..1), None);
    drop(owner);
    assert_eq!(
        tokio::time::timeout(
            std::time::Duration::from_secs(5),
            c.fill(&a, &s, &mut waiting)
        )
        .await
        .unwrap(),
        Err(Error::Interrupted)
    );
    c.read(&a, &s, 0..1, sample).await.unwrap();
    assert_eq!(s.calls().len(), 1);
}

#[tokio::test]
async fn restart_validates_content_and_reclaims_only_external_files() {
    use std::fs;
    let (root, c, a) = setup();
    let s = Fake::new(8);
    use crate::{
        LocalPayloadLayout, PersistentLocalPayloadBackend, PersistentLocalPayloadBackendConfig,
        local::LocalPayloadBackend,
    };
    LocalPayloadLayout::from_cache_root(root.path())
        .provision()
        .unwrap();
    let ordinary = PersistentLocalPayloadBackend::open(PersistentLocalPayloadBackendConfig {
        cache_root: root.path().to_owned(),
        volume_uuid: *a.volume.as_bytes(),
    })
    .unwrap();
    ordinary.put(42, b"unpublished", false).unwrap();
    ordinary.pin(42);
    assert!(RangeCache::open(root.path(), 0, 0).is_err());
    c.read(&a, &s, 0..1, sample).await.unwrap();
    let key = c.claim(&a, &s.object(), &(0..1), None)[0].key.disk.clone();
    assert_eq!(key.len(), 128);
    assert!(key.bytes().all(|b| b.is_ascii_hexdigit()));
    let dir = root.path().join("byos").join(&key[..2]);
    let file = dir.join(key);
    drop(c);
    fs::write(&file, [42; 40]).unwrap();
    fs::write(dir.join("pending"), [0; 4]).unwrap();
    let c = RangeCache::open(root.path(), 40, 1).unwrap();
    assert!(!dir.join("pending").exists());
    assert_eq!(c.read(&a, &s, 0..1, sample).await, Ok((1, 0, 0)));
    assert_eq!(s.calls().len(), 2);
    drop(c);
    let c = RangeCache::open(root.path(), 39, 1).unwrap();
    assert_eq!(c.usage(), 0);
    assert!(!file.exists());
    assert_eq!(ordinary.dirty_object_ids(), [42]);
    assert_eq!(ordinary.get_for_upload(42).unwrap(), &b"unpublished"[..]);
    ordinary.unpin(42);
}

#[tokio::test]
async fn entry_limit_and_lru_are_independent_of_bytes() {
    let root = studiofs_test_support::workspace_target_tempdir("byos-");
    let c = RangeCache::open(root.path(), 1024, 2).unwrap();
    let s = Fake::new(8);
    for n in [1, 2, 1, 3, 1, 2] {
        c.read(&attachment(n), &s, 0..1, sample).await.unwrap();
    }
    assert_eq!(s.calls().len(), 4);
    assert_eq!(c.usage(), 80);
}

#[tokio::test]
async fn range_limits_and_last_u64_chunk() {
    let (_root, c, a) = setup();
    let s = Fake::new(u64::MAX);
    assert_eq!(
        c.read(&a, &s, 0..33 * M, sample).await,
        Err(Error::InvalidRange)
    );
    assert_eq!(c.read(&a, &s, 7..7, <[u8]>::len).await, Ok(0));
    assert_eq!(
        c.read(&a, &s, s.size - 1..s.size, sample).await,
        Ok((1, 255, 255))
    );
    assert!(s.calls().into_iter().eq(Some(s.size - CHUNK + 1..s.size)));
}

#[tokio::test]
async fn restart_finishes_interrupted_reclaim_without_retired_gate() {
    let (root, c, a) = setup();
    let next = attachment(2);
    let mut s = Fake::new(8);
    for i in 0..19 {
        s.key = i.to_string();
        c.read(&a, &s, 0..1, sample).await.unwrap();
    }
    c.read(&next, &s, 0..1, sample).await.unwrap();
    a.retire();
    assert!(c.reclaim_retired(&a).await.unwrap());
    drop((c, a));
    let c = RangeCache::open(root.path(), 64 * M, 64).unwrap();
    let newer = attachment(3);
    c.read(&newer, &s, 0..1, sample).await.unwrap();
    let mut recovery = c
        .recover(next.volume, std::iter::once((next.id, next.generation)))
        .unwrap();
    assert!(!recovery.next_batch().await.unwrap());
    assert!(c.recover(next.volume, std::iter::empty()).is_none());
    assert_eq!(c.usage(), 2 * 40);
    s.calls();
    for live in [&next, &newer] {
        c.read(live, &s, 0..1, sample).await.unwrap();
    }
    assert!(s.calls().is_empty());
}

#[tokio::test]
async fn retired_generation_reclaims_in_batches_after_reopen() {
    let (root, c, a) = setup();
    let next = attachment(2);
    let mut s = Fake::new(8);
    for i in 0..15 {
        s.key = i.to_string();
        // Exercise more than one batch in a single cache.
        c.read(&a, &s, 0..1, sample).await.unwrap();
    }
    c.read(&next, &s, 0..1, sample).await.unwrap();
    drop(c);
    let c = RangeCache::open(root.path(), 64 * M, 64).unwrap();
    a.retire();
    assert!(c.reclaim_retired(&a).await.unwrap());
    assert_eq!(c.usage(), 8 * 40);
    assert!(!c.reclaim_retired(&a).await.unwrap());
    assert_eq!(c.usage(), 40);
    assert!(c.reclaim_retired(&next).await.is_err());
    c.read(&next, &s, 0..1, sample).await.unwrap();
    assert_eq!(s.calls().len(), 16);
}

#[tokio::test]
async fn failed_condition_reaches_every_waiter_without_another_get() {
    let (_root, cache, attachment) = setup();
    let source = Fake::new(10);
    *source.fail.lock() = Some(0);
    let mut leader = cache.claim(&attachment, &source.object(), &(0..1), None);
    let mut follower = cache.claim(&attachment, &source.object(), &(0..1), None);
    assert_eq!(
        cache.fill(&attachment, &source, &mut leader).await,
        Err(Error::Provider("changed"))
    );
    drop(leader);
    assert_eq!(
        cache.fill(&attachment, &source, &mut follower).await,
        Err(Error::Provider("changed"))
    );
    assert_eq!(source.calls().len(), 1);
    assert_eq!(cache.usage(), 0);
}

#[tokio::test]
async fn replacing_identical_bytes_evicts_the_old_version_under_pressure() {
    let (root, _, attachment) = setup();
    let cache = RangeCache::open(root.path(), 40, 4).unwrap();
    let mut source = Fake::new(8);
    for version in [b"1", b"2", b"1"] {
        source.version = Some(version);
        for _ in 0..2 {
            assert_eq!(
                cache.read(&attachment, &source, 0..1, sample).await,
                Ok((1, 0, 0))
            );
        }
        assert_eq!(source.calls().len(), 1);
        assert_eq!(cache.usage(), 40);
    }
}

#[tokio::test]
async fn revalidation_skips_disk_and_older_flights_then_reuses_the_fill() {
    let (_root, cache, attachment) = setup();
    let source = Fake::new(8);
    cache
        .read(&attachment, &source, 0..1, sample)
        .await
        .unwrap();
    let older = cache.claim(&attachment, &source.object(), &(0..1), None);
    let retry = Some(Uuid::from_u128(42));
    let mut first = cache.claim(&attachment, &source.object(), &(0..1), retry);
    let mut second = cache.claim(&attachment, &source.object(), &(0..1), retry);
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        cache.fill(&attachment, &source, &mut first).await.unwrap();
        cache.fill(&attachment, &source, &mut second).await.unwrap();
    })
    .await
    .unwrap();
    assert_eq!(source.calls().len(), 2);
    drop(older);
    assert_eq!(
        cache.read(&attachment, &source, 0..1, sample).await,
        Ok((1, 0, 0))
    );
    assert!(source.calls().is_empty());
}
