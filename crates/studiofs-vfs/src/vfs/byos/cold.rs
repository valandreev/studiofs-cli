//! Bounded loading for synchronous callbacks. The provider call runs on the
//! mount runtime. A callback only waits for it, never holding a VFS lock.
use super::*;
use futures::FutureExt;
use std::sync::{OnceLock, Weak, atomic::AtomicUsize, mpsc};
use std::time::Duration;

/// Leaves dispatcher threads for ordinary requests when a provider stalls.
const MAX_WAITING: usize = 4;
/// Every load ends earlier by the ordinary remote timeout.
const WAIT: Duration =
    super::super::REMOTE_OBJECT_IO_TIMEOUT.saturating_add(Duration::from_secs(1));

#[derive(Default)]
pub(super) struct Loader {
    owner: OnceLock<(Weak<StudioVfs>, tokio::runtime::Handle)>,
    waiting: Arc<AtomicUsize>,
}

struct Waiting(Arc<AtomicUsize>);

impl Drop for Waiting {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

impl Loader {
    pub(super) fn start(&self, vfs: &Arc<StudioVfs>) {
        let _ = self
            .owner
            .set((Arc::downgrade(vfs), tokio::runtime::Handle::current()));
    }

    #[cfg(test)]
    pub(super) fn waiting_count(&self) -> usize {
        self.waiting.load(Ordering::Acquire)
    }

    fn wait(&self) -> VfsResult<Waiting> {
        self.waiting
            .try_update(Ordering::AcqRel, Ordering::Acquire, |count| {
                (count < MAX_WAITING).then_some(count + 1)
            })
            .map(|_| Waiting(self.waiting.clone()))
            .map_err(|_| VfsError::WouldBlock)
    }

    fn load<P: Provider + 'static, T: Send + 'static>(
        &self,
        binding: Arc<Binding<P>>,
        op: impl AsyncFnOnce(&Projection<'_, P>) -> VfsResult<T> + Send + 'static,
    ) -> VfsResult<T> {
        let (vfs, runtime) = self.owner.get().ok_or(VfsError::WouldBlock)?;
        // Nobody would drive the provider while this thread waits.
        let nested = tokio::runtime::Handle::try_current()
            .ok()
            .map(|handle| handle.runtime_flavor());
        if nested == Some(tokio::runtime::RuntimeFlavor::CurrentThread) {
            return Err(VfsError::WouldBlock);
        }
        let vfs = vfs.upgrade().ok_or_else(hidden)?;
        let waiting = self.wait()?;
        let (reply, result) = mpsc::sync_channel(1);
        let driver = runtime.clone();
        runtime.spawn_blocking(move || {
            let _waiting = waiting;
            driver.block_on(async {
                let stopped = vfs.state.shutdown.shutdown_notify.notified();
                tokio::pin!(stopped);
                stopped.as_mut().enable();
                if vfs.shutdown_requested() {
                    return;
                }
                let view = Projection {
                    vfs: &vfs,
                    binding,
                    immediate: false,
                };
                tokio::select! {
                    () = stopped => {}
                    result = op(&view) => drop(reply.send(result)),
                }
            });
        });
        let wait = || result.recv_timeout(WAIT);
        if nested.is_some() {
            tokio::task::block_in_place(wait)
        } else {
            wait()
        }
        .unwrap_or_else(|_| Err(io(ErrorKind::TimedOut)))
    }
}

impl<P: Provider + 'static> Projection<'_, P> {
    /// Answers from warm state, or waits for one bounded load.
    pub(super) fn ready<T: Send + 'static>(
        mut self,
        op: impl AsyncFnOnce(&Projection<'_, P>) -> VfsResult<T> + Clone + Send + 'static,
    ) -> VfsResult<T> {
        self.immediate = true;
        let warm = op.clone()(&self).now_or_never();
        match warm.unwrap_or(Err(VfsError::WouldBlock)) {
            Err(VfsError::WouldBlock) => self.vfs.byos.cold.load(self.binding, op),
            result => result,
        }
    }
}
