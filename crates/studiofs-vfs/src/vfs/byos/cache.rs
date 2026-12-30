//! Each cache belongs to a single attachment and refresh epoch. Dropping the
//! epoch makes a late completion unreachable, including after cancellation.
use super::*;
use std::time::Duration;
use tokio::{sync::OnceCell, time::Instant};

const TTL: Duration = Duration::from_secs(5);
const CAP: usize = 64;
type Result<T> = std::result::Result<T, ErrorKind>;
type Flight<T> = OnceCell<(Instant, Result<Arc<T>>)>;

pub(super) struct Cache<T>(Mutex<HashMap<Ino, Arc<Flight<T>>>>);

impl<T> Default for Cache<T> {
    fn default() -> Self {
        Self(Mutex::default())
    }
}

impl<T> Cache<T> {
    pub(super) fn invalidate(&self, ino: Ino) {
        self.0.lock().remove(&ino);
    }

    fn flight(&self, ino: Ino) -> VfsResult<Arc<Flight<T>>> {
        let mut map = self.0.lock();
        if let Some(cell) = map.get(&ino) {
            if cell
                .get()
                .is_none_or(|(at, result)| result.is_ok() && at.elapsed() < TTL)
            {
                return Ok(cell.clone());
            }
            map.remove(&ino);
        }
        if map.len() >= CAP {
            // Never evict an active request. A cancelled initializer with no
            // remaining waiters can be reclaimed even if the cell is empty.
            let victim = map
                .iter()
                .filter(|(_, cell)| Arc::strong_count(cell) == 1)
                .min_by_key(|(_, cell)| cell.get().map(|(at, _)| *at))
                .map(|(&key, _)| key)
                .ok_or_else(|| io(ErrorKind::Other))?;
            map.remove(&victim);
        }
        Ok(map.entry(ino).or_default().clone())
    }

    // Synchronous file callbacks cannot poll the transport, even once.
    pub(super) fn ready(&self, ino: Ino) -> VfsResult<Arc<T>> {
        self.0
            .lock()
            .get(&ino)
            .and_then(|cell| cell.get())
            .filter(|(at, _)| at.elapsed() < TTL)
            .and_then(|(_, result)| result.as_ref().ok().cloned())
            .ok_or(VfsError::WouldBlock)
    }

    pub(super) async fn get(
        &self,
        ino: Ino,
        load: impl Future<Output = Result<T>>,
    ) -> VfsResult<Arc<T>> {
        let flight = self.flight(ino)?;
        let (_, result) = flight
            .get_or_init(|| async {
                let result = load.await.map(Arc::new);
                (Instant::now(), result)
            })
            .await;
        result.clone().map_err(io)
    }
}
