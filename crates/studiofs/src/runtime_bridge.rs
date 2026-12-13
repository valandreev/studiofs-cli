use std::future::Future;
use std::io;
use std::sync::OnceLock;

use tokio::runtime::Runtime;

static CLI_RUNTIME: OnceLock<Result<Runtime, String>> = OnceLock::new();

fn global_runtime<E>() -> Result<&'static Runtime, E>
where
    E: From<io::Error>,
{
    match CLI_RUNTIME.get_or_init(|| {
        tokio::runtime::Builder::new_multi_thread()
            .enable_all()
            .build()
            .map_err(|error| error.to_string())
    }) {
        Ok(runtime) => Ok(runtime),
        Err(message) => {
            Err(io::Error::other(format!("failed to build shared Tokio runtime: {message}")).into())
        }
    }
}

fn block_on_shared_runtime<T, E, F>(future: F) -> Result<T, E>
where
    T: Send,
    E: From<io::Error> + Send,
    F: Future<Output = Result<T, E>> + Send,
{
    global_runtime::<E>()?.block_on(future)
}

fn block_on_scoped_thread<T, E, F>(future: F) -> Result<T, E>
where
    T: Send,
    E: From<io::Error> + Send,
    F: Future<Output = Result<T, E>> + Send,
{
    std::thread::scope(|scope| {
        let (tx, rx) = std::sync::mpsc::sync_channel(1);
        scope.spawn(move || {
            let _ = tx.send(block_on_shared_runtime(future));
        });
        rx.recv().map_err(|error| {
            io::Error::other(format!("failed to receive async task result: {error}"))
        })?
    })
}

pub fn block_on<T, E, F>(future: F) -> Result<T, E>
where
    T: Send,
    E: From<io::Error> + Send,
    F: Future<Output = Result<T, E>> + Send,
{
    // RuntimeFlavor alone cannot tell whether block_in_place is legal:
    // a LocalSet can also be driven by a multi-thread runtime.
    if tokio::runtime::Handle::try_current().is_ok() {
        return block_on_scoped_thread(future);
    }

    block_on_shared_runtime(future)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::mpsc;
    use std::time::Duration;

    #[test]
    fn sfs1213_concurrent_callers_can_complete_in_reverse_order() {
        let (entered, ready) = mpsc::channel();
        let (release, wait) = mpsc::channel();
        let first = std::thread::spawn(move || {
            block_on(async move {
                entered.send(()).unwrap();
                Ok::<_, io::Error>(wait.recv_timeout(Duration::from_secs(5)))
            })
        });
        ready.recv_timeout(Duration::from_secs(5)).unwrap();
        block_on(async move { Ok::<_, io::Error>(release.send(())) })
            .unwrap()
            .unwrap();
        first.join().unwrap().unwrap().unwrap();
    }

    #[test]
    fn sfs1213_current_thread_can_drive_nested_runtime_work() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        runtime.block_on(async {
            let result = block_on(async {
                let value = tokio::spawn(async { 42 }).await.unwrap();
                Ok::<_, io::Error>(value)
            });
            assert_eq!(result.unwrap(), 42);
        });
    }

    #[test]
    fn sfs1213_nested_local_task_can_drive_a_borrowing_future() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(1)
            .enable_all()
            .build()
            .unwrap();
        let local = tokio::task::LocalSet::new();
        let value = String::from("nested");
        local.block_on(&runtime, async {
            assert_eq!(
                block_on(async { Ok::<_, io::Error>(value.as_str()) }).unwrap(),
                "nested"
            );
        });
    }
}
