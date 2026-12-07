//! One-shot sync-to-async bridge shared by synchronous metadata entry points
//! (PostgreSQL and Redis backends, SFS-1048).
//!
//! On a Tokio multi-thread runtime the caller blocks in place; otherwise the
//! future runs on a process-wide dedicated runtime thread.

use crate::engine::{MetaError, MetaResult};
use std::future::Future;
use std::pin::Pin;
use std::sync::{Mutex, OnceLock};
use std::thread::{JoinHandle, ThreadId};
use tokio::runtime::RuntimeFlavor;

type RuntimeJob = Pin<Box<dyn Future<Output = ()> + Send + 'static>>;

enum RuntimeMessage {
    Run(RuntimeJob),
}

pub(crate) struct RemoteRuntime {
    tx: Mutex<Option<tokio::sync::mpsc::Sender<RuntimeMessage>>>,
    handle: Mutex<Option<JoinHandle<()>>>,
    runtime_thread_id: ThreadId,
}

impl RemoteRuntime {
    pub(crate) fn new(name: &'static str) -> MetaResult<Self> {
        let (tx, mut rx) = tokio::sync::mpsc::channel::<RuntimeMessage>(128);
        let (startup_tx, startup_rx) = std::sync::mpsc::sync_channel::<Result<ThreadId, String>>(1);
        let handle = std::thread::Builder::new()
            .name(name.to_string())
            .spawn(move || {
                let rt = match tokio::runtime::Builder::new_current_thread()
                    .enable_all()
                    .build()
                {
                    Ok(rt) => rt,
                    Err(error) => {
                        let _ = startup_tx
                            .send(Err(format!("failed to build postgres runtime: {error}")));
                        return;
                    }
                };
                let _ = startup_tx.send(Ok(std::thread::current().id()));
                rt.block_on(async move {
                    while let Some(message) = rx.recv().await {
                        match message {
                            RuntimeMessage::Run(job) => {
                                tokio::spawn(job);
                            }
                        }
                    }
                });
            })
            .map_err(|e| MetaError::Storage(format!("failed to spawn postgres runtime: {e}")))?;
        let runtime_thread_id = startup_rx
            .recv()
            .map_err(|e| {
                MetaError::Storage(format!("failed to receive postgres runtime startup: {e}"))
            })?
            .map_err(MetaError::Storage)?;
        Ok(Self {
            tx: Mutex::new(Some(tx)),
            handle: Mutex::new(Some(handle)),
            runtime_thread_id,
        })
    }

    pub(crate) fn block_on<T, F>(&self, fut: F) -> MetaResult<T>
    where
        T: Send + 'static,
        F: Future<Output = MetaResult<T>> + Send + 'static,
    {
        // The runtime is single-threaded; recursive submission from its worker
        // would wait forever because the worker cannot service its own queue.
        if std::thread::current().id() == self.runtime_thread_id {
            return Err(MetaError::Storage(
                "recursive postgres runtime execution is not supported".to_string(),
            ));
        }
        let (result_tx, result_rx) = std::sync::mpsc::sync_channel(1);
        let job = RuntimeMessage::Run(Box::pin(async move {
            let _ = result_tx.send(fut.await);
        }));
        let tx = self
            .tx
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .clone()
            .ok_or_else(|| MetaError::Storage("postgres runtime is shut down".to_string()))?;
        if tokio::runtime::Handle::try_current().is_ok() {
            tx.try_send(job).map_err(|e| {
                MetaError::Storage(format!("failed to submit postgres runtime job: {e}"))
            })?;
        } else {
            tx.blocking_send(job).map_err(|e| {
                MetaError::Storage(format!("failed to submit postgres runtime job: {e}"))
            })?;
        }
        result_rx.recv().map_err(|e| {
            MetaError::Storage(format!(
                "failed to receive result from postgres runtime: {e}"
            ))
        })?
    }
}

impl Drop for RemoteRuntime {
    fn drop(&mut self) {
        self.tx.lock().unwrap_or_else(|p| p.into_inner()).take();
        if let Some(handle) = self.handle.lock().unwrap_or_else(|p| p.into_inner()).take() {
            let _ = handle.join();
        }
    }
}

fn shared_once_runtime() -> MetaResult<&'static RemoteRuntime> {
    static RUNTIME: OnceLock<Result<RemoteRuntime, String>> = OnceLock::new();
    match RUNTIME.get_or_init(|| {
        RemoteRuntime::new("studiofs-pg-once-runtime").map_err(|error| error.to_string())
    }) {
        Ok(runtime) => Ok(runtime),
        Err(error) => Err(MetaError::Storage(error.clone())),
    }
}

pub(crate) fn run_async_once<T, F>(fut: F) -> MetaResult<T>
where
    T: Send + 'static,
    F: Future<Output = MetaResult<T>> + Send + 'static,
{
    if let Ok(handle) = tokio::runtime::Handle::try_current() {
        return match handle.runtime_flavor() {
            RuntimeFlavor::MultiThread => {
                tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(fut))
            }
            RuntimeFlavor::CurrentThread => shared_once_runtime()?.block_on(fut),
            _ => shared_once_runtime()?.block_on(fut),
        };
    }

    shared_once_runtime()?.block_on(fut)
}
