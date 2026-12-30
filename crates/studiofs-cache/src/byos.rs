//! Isolated, disposable external ranges. No mounted path or publication hooks.
mod disk;
use bytes::Bytes;
use disk::Disk;
pub use disk::Recovery;
use parking_lot::Mutex;
use sha2::{Digest, Sha256};
use std::sync::atomic::{AtomicBool, Ordering};
use std::{
    collections::HashMap, fmt::Write, io, num::NonZeroU64, ops::Range, path::Path, sync::Arc,
};
use tokio::sync::{Semaphore, watch};
use uuid::Uuid;

const CHUNK: u64 = 4 << 20;
const SPAN: u64 = 4 * CHUNK;

/// One gate per verified live descriptor. The lifecycle owner shares it
/// across handles (Arc), retires it on replay, and must never mint another
/// for the same UUID and generation, including after reopening the cache.
pub struct Attachment {
    volume: Uuid,
    id: Uuid,
    generation: NonZeroU64,
    retired: Arc<AtomicBool>,
    delivery: Mutex<()>,
}

impl Attachment {
    pub fn new(volume: Uuid, id: Uuid, generation: NonZeroU64) -> Self {
        Self {
            volume,
            id,
            generation,
            retired: Arc::default(),
            delivery: Mutex::new(()),
        }
    }
    pub fn retire(&self) {
        let _delivery = self.delivery.lock();
        self.retired.store(true, Ordering::Release);
    }

    fn prefix(&self) -> String {
        let digest = Sha256::new()
            .chain_update(b"studiofs/byos/owner/v1")
            .chain_update(self.volume.as_bytes())
            .chain_update(self.id.as_bytes())
            .chain_update(self.generation.get().to_be_bytes())
            .finalize();
        let mut prefix = String::with_capacity(64);
        for byte in digest {
            write!(prefix, "{byte:02x}").unwrap();
        }
        prefix
    }
}

/// Exact scoped key and version token from one provider stat. Never use a
/// normalized display path. Preserve the distinction between absent and empty.
pub struct Object<'a> {
    pub key: &'a [u8],
    pub etag: &'a [u8],
    pub version: Option<&'a [u8]>,
    pub size: u64,
}
/// Immutable, attachment-scoped object. The adapter must derive object()
/// and every conditional request from the same SFS-1181 stat identity,
/// rejecting changed validators, range or length before returning bytes.
/// The VFS owner must validate ACL and freshness even on warm hits.
pub trait Source: Sync {
    type Error: Clone + Send + Sync + 'static;
    fn object(&self) -> Object<'_>;
    /// A rejected stat needs a new conditional GET, even if a lagging HEAD
    /// repeats its validators. Readers of the same retry can share that GET.
    fn revalidation(&self) -> Option<Uuid> {
        None
    }
    /// Check local authorization just before each GET. A stale owner
    /// cannot speak for the provider or for another reader's epoch.
    fn is_current(&self) -> bool {
        true
    }
    fn read_if_match(
        &self,
        range: Range<u64>,
    ) -> impl Future<Output = Result<Bytes, Self::Error>> + Send;
}

#[derive(Clone, Debug, PartialEq)]
pub enum Error<E> {
    Retired,
    InvalidRange,
    InvalidResponse,
    Provider(E),
    Interrupted,
    Stale,
    Local,
}

type Key = String;
// One RangeCache can serve different Source implementations. Keep the
// provider's typed error only for the lifetime of this in-flight batch.
type Failure = Arc<dyn std::any::Any + Send + Sync>;
type Outcome = Option<Result<Bytes, Failure>>;
#[derive(Clone, Eq, Hash, PartialEq)]
struct FlightKey {
    disk: Key,
    revalidation: Option<Uuid>,
}
type Flights = Mutex<HashMap<FlightKey, watch::Sender<Outcome>>>;

impl Object<'_> {
    fn digest(&self, a: &Attachment) -> Sha256 {
        let mut hash = Sha256::new();
        hash.update(b"studiofs/byos/v1");
        hash.update(a.volume.as_bytes());
        hash.update(a.id.as_bytes());
        hash.update(a.generation.get().to_be_bytes());
        for field in [Some(self.key), Some(self.etag), self.version] {
            match field {
                None => hash.update([0]),
                Some(bytes) => {
                    hash.update([1]);
                    hash.update((bytes.len() as u64).to_be_bytes());
                    hash.update(bytes);
                }
            }
        }
        hash.update(self.size.to_be_bytes());
        hash
    }
}

struct Chunk<'a> {
    key: FlightKey,
    range: Range<u64>,
    flights: &'a Flights,
    follower: Option<watch::Receiver<Outcome>>,
    bytes: Option<Bytes>,
}
impl Drop for Chunk<'_> {
    fn drop(&mut self) {
        // Cancellation and errors close the channel and allow a fresh attempt.
        if self.follower.is_none() {
            self.flights.lock().remove(&self.key);
        }
    }
}

/// One owner per cache root. All files under byos are disposable. Detached
/// generations are reclaimed by the mount and remain subject to the LRU.
pub struct RangeCache {
    disk: Arc<Mutex<Disk>>,
    startup: Mutex<Option<Vec<Key>>>,
    flights: Flights,
    readers: Semaphore,
}
impl RangeCache {
    /// Remove at most eight chunks per call. The replay owner should await
    /// another batch while true. Cancellation leaves the rest in the LRU.
    pub async fn reclaim_retired(&self, a: &Attachment) -> io::Result<bool> {
        if !a.retired.load(Ordering::Acquire) {
            return Err(io::ErrorKind::InvalidInput.into());
        }
        let prefix = a.prefix();
        let disk = self.disk.clone();
        tokio::task::spawn_blocking(move || disk.lock().reclaim(&prefix))
            .await
            .map_err(io::Error::other)?
    }
    /// Open off the async executor. Budget counts content and checksum bytes.
    pub fn open(root: &Path, budget: u64, entries: usize) -> io::Result<Self> {
        let disk = Disk::open(root, budget, entries)?;
        Ok(Self {
            startup: Mutex::new(Some(disk.keys())),
            disk: Arc::new(Mutex::new(disk)),
            flights: Mutex::default(),
            readers: Semaphore::new(8),
        })
    }
    /// Synchronous ordinary-budget handoff. Reclaim before granting space to
    /// ordinary writers. On failure do not credit the requested reduction.
    pub fn set_budget(&self, budget: u64) -> io::Result<u64> {
        self.disk.lock().set_budget(budget)
    }
    pub fn usage(&self) -> u64 {
        self.disk.lock().usage
    }

    fn claim(
        &self,
        a: &Attachment,
        obj: &Object<'_>,
        r: &Range<u64>,
        revalidation: Option<Uuid>,
    ) -> Vec<Chunk<'_>> {
        let digest = obj.digest(a);
        let prefix = a.prefix();
        // Claim the entire batch atomically. Followers only depend on earlier
        // batches, so two overlapping reads can never wait on each other.
        let mut flights = self.flights.lock();
        (r.start / CHUNK..=(r.end - 1) / CHUNK)
            .map(|index| {
                let start = index * CHUNK;

                let mut key = prefix.clone();
                for byte in digest.clone().chain_update(index.to_be_bytes()).finalize() {
                    write!(key, "{byte:02x}").unwrap();
                }
                let key = FlightKey {
                    disk: key,
                    revalidation,
                };
                let follower = match flights.entry(key.clone()) {
                    std::collections::hash_map::Entry::Vacant(v) => {
                        v.insert(watch::channel(None).0);
                        None
                    }
                    std::collections::hash_map::Entry::Occupied(o) => Some(o.get().subscribe()),
                };
                Chunk {
                    key,
                    range: start..start.saturating_add(CHUNK).min(obj.size),
                    flights: &self.flights,
                    follower,
                    bytes: None,
                }
            })
            .collect()
    }

    /// At most 32 MiB per call after EOF clipping. Delivery runs under the
    /// generation gate and must only copy bytes, never reenter or block.
    pub async fn read<S: Source, T>(
        &self,
        a: &Attachment,
        source: &S,
        mut range: Range<u64>,
        deliver: impl FnOnce(&[u8]) -> T,
    ) -> Result<T, Error<S::Error>> {
        if range.start > range.end {
            return Err(Error::InvalidRange);
        }
        let _permit = self
            .readers
            .acquire()
            .await
            .map_err(|_| Error::Interrupted)?;
        if a.retired.load(Ordering::Acquire) {
            return Err(Error::Retired);
        }
        let obj = source.object();
        if obj.key.is_empty() || obj.etag.is_empty() {
            return Err(Error::InvalidResponse);
        }
        range.end = range.end.min(obj.size);
        if range.end.saturating_sub(range.start) > 32 << 20 {
            return Err(Error::InvalidRange);
        }
        let mut output = Vec::new();
        if !range.is_empty() {
            let mut chunks = self.claim(a, &obj, &range, source.revalidation());
            self.fill(a, source, &mut chunks).await?;
            output.reserve((range.end - range.start) as usize);
            for chunk in &chunks {
                let bytes = chunk.bytes.as_ref().unwrap();
                let start = range.start.saturating_sub(chunk.range.start) as usize;
                let end = (range.end.min(chunk.range.end) - chunk.range.start) as usize;
                output.extend_from_slice(&bytes[start..end]);
            }
        }
        let _delivery = a.delivery.lock();
        if a.retired.load(Ordering::Acquire) {
            return Err(Error::Retired);
        }
        Ok(deliver(&output))
    }

    async fn fill<S: Source>(
        &self,
        a: &Attachment,
        source: &S,
        chunks: &mut [Chunk<'_>],
    ) -> Result<(), Error<S::Error>> {
        let result = self.load(a, source, chunks).await;
        // A failed condition rejects the whole batch, including failures
        // received from an earlier overlapping flight. Only cancellation
        // should look like an interrupted provider request to other readers.
        let failure = result
            .as_ref()
            .err()
            .map(|error| Arc::new(error.clone()) as Failure);
        let flights = self.flights.lock();
        for chunk in chunks.iter().filter(|c| c.follower.is_none()) {
            let outcome = match &failure {
                Some(error) => Some(Err(error.clone())),
                None => chunk.bytes.clone().map(Ok),
            };
            flights[&chunk.key].send_replace(outcome);
        }
        result
    }

    async fn load<S: Source>(
        &self,
        a: &Attachment,
        source: &S,
        chunks: &mut [Chunk<'_>],
    ) -> Result<(), Error<S::Error>> {
        let disk = self.disk.clone();
        let lookups: Vec<_> = chunks
            .iter()
            .filter(|c| c.follower.is_none() && c.key.revalidation.is_none())
            .map(|c| (c.key.disk.clone(), c.range.end - c.range.start))
            .collect();
        let hits = tokio::task::spawn_blocking(move || {
            let mut disk = disk.lock();
            lookups
                .into_iter()
                .map(|(key, len)| disk.get(&key, len))
                .collect::<io::Result<Vec<_>>>()
        })
        .await
        .map_err(|_| Error::Local)?
        .map_err(|_| Error::Local)?;
        let mut hits = hits.into_iter();
        for chunk in chunks.iter_mut() {
            chunk.bytes = if let Some(rx) = &mut chunk.follower {
                // A late subscriber may already see the published value.
                let outcome = rx
                    .wait_for(Option::is_some)
                    .await
                    .map_err(|_| Error::Interrupted)?;
                match &*outcome {
                    Some(Ok(bytes)) => Some(bytes.clone()),
                    Some(Err(error)) => {
                        return Err(error
                            .downcast_ref::<Error<S::Error>>()
                            .cloned()
                            .unwrap_or(Error::Interrupted));
                    }
                    None => return Err(Error::Interrupted),
                }
            } else if chunk.key.revalidation.is_some() {
                None
            } else {
                hits.next().unwrap()
            };
        }

        let mut writes = Vec::new();
        let mut i = 0;
        while i < chunks.len() {
            if chunks[i].bytes.is_some() {
                i += 1;
                continue;
            }
            let start = chunks[i].range.start;
            let mut j = i + 1;
            while j < chunks.len()
                && chunks[j].bytes.is_none()
                && chunks[j].range.end - start <= SPAN
            {
                j += 1
            }
            let end = chunks[j - 1].range.end;
            if a.retired.load(Ordering::Acquire) {
                return Err(Error::Retired);
            }
            if !source.is_current() {
                return Err(Error::Stale);
            }
            let mut data = source
                .read_if_match(start..end)
                .await
                .map_err(Error::Provider)?;
            if data.len() as u64 != end - start {
                return Err(Error::InvalidResponse);
            }
            for chunk in &mut chunks[i..j] {
                let bytes = data.split_to((chunk.range.end - chunk.range.start) as usize);
                writes.push((chunk.key.disk.clone(), bytes.clone()));
                chunk.bytes = Some(bytes);
            }
            i = j;
        }
        // No disk admission or sharing until every conditioned response passed.
        if a.retired.load(Ordering::Acquire) {
            return Err(Error::Retired);
        }
        if !writes.is_empty() {
            let retired = a.retired.clone();
            let disk = self.disk.clone();
            tokio::task::spawn_blocking(move || {
                let mut disk = disk.lock();
                // Serialized with reclaim, including after caller cancellation.
                if retired.load(Ordering::Acquire) {
                    return Ok(());
                }
                writes
                    .into_iter()
                    .try_for_each(|(key, bytes)| disk.put(key, &bytes))
            })
            .await
            .map_err(|_| Error::Local)?
            .map_err(|_| Error::Local)?;
        }
        Ok(())
    }
}
#[cfg(test)]
mod tests;
