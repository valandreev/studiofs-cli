use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering::Relaxed};
macro_rules! counters {
    ($($name:ident),+) => {
        #[derive(Default,Debug)]
        pub(crate) struct Observations {$(pub(crate) $name:AtomicU64,)+}
        impl Observations {
            pub(crate) fn snapshot(&self)->BTreeMap<&'static str,u64> {
                BTreeMap::from([$( (stringify!($name),self.$name.load(Relaxed)), )+])
            }
        }
    }
}
counters!(
    http_connect_attempts,
    http_connect_ns,
    http_connect_successes,
    http_connect_errors,
    http_connect_cancelled,
    http_get_attempts,
    http_put_attempts,
    http_other_attempts,
    http_get_headers_ns,
    http_get_header_cancelled,
    http_get_header_errors,
    http_put_headers_ns,
    http_put_header_cancelled,
    http_put_header_errors,
    http_put_success_headers,
    http_put_rejected_headers,
    http_put_submitted_bytes,
    http_get_body_bytes,
    http_get_receive_ns,
    http_get_body_eof,
    http_get_body_errors,
    http_get_body_dropped,
    codec_jobs,
    codec_permit_ns,
    codec_queue_ns,
    codec_compute_ns
);

use futures::Stream;
use opendal::Buffer;
use std::{
    pin::Pin,
    sync::Arc,
    task::{Context, Poll},
    time::Instant,
};
tokio::task_local! {
    pub(crate) static CODEC: Arc<Observations>;
}

pub(crate) fn elapsed(start: Instant) -> u64 {
    u64::try_from(start.elapsed().as_nanos()).unwrap_or(u64::MAX)
}

// The request future may be dropped while awaiting the response. Record
// exactly one terminal outcome, without retaining request or response data.
pub(crate) struct HeaderWait<'a> {
    started: Instant,
    duration: &'a AtomicU64,
    cancelled: Option<&'a AtomicU64>,
}
impl<'a> HeaderWait<'a> {
    pub(crate) fn new(duration: &'a AtomicU64, cancelled: &'a AtomicU64) -> Self {
        Self {
            started: Instant::now(),
            duration,
            cancelled: Some(cancelled),
        }
    }
    pub(crate) fn returned(mut self) {
        self.cancelled = None;
    }
}
impl Drop for HeaderWait<'_> {
    fn drop(&mut self) {
        self.duration.fetch_add(elapsed(self.started), Relaxed);
        if let Some(counter) = self.cancelled {
            counter.fetch_add(1, Relaxed);
        }
    }
}

// Preserve HttpBody's own length checks. EOF here means only stream EOF.
// Start timing on poll, excluding pauses between calls by the consumer.
struct Body<S> {
    inner: S,
    stats: Arc<Observations>,
    started: Option<Instant>,
    terminal: bool,
}
impl<S> Body<S> {
    fn finish_wait(&mut self) {
        if let Some(start) = self.started.take() {
            self.stats
                .http_get_receive_ns
                .fetch_add(elapsed(start), Relaxed);
        }
    }
}
impl<S: Stream<Item = opendal::Result<Buffer>> + Unpin> Stream for Body<S> {
    type Item = opendal::Result<Buffer>;
    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        this.started.get_or_insert_with(Instant::now);
        let result = Pin::new(&mut this.inner).poll_next(cx);
        if result.is_ready() {
            this.finish_wait();
        }
        match &result {
            Poll::Ready(Some(Ok(buf))) => {
                this.stats
                    .http_get_body_bytes
                    .fetch_add(buf.len() as u64, Relaxed);
            }
            Poll::Ready(end) if !this.terminal => {
                this.terminal = true;
                let counter = if end.is_none() {
                    &this.stats.http_get_body_eof
                } else {
                    &this.stats.http_get_body_errors
                };
                counter.fetch_add(1, Relaxed);
            }
            _ => {}
        }
        result
    }
}
impl<S> Drop for Body<S> {
    fn drop(&mut self) {
        self.finish_wait();
        if !self.terminal {
            self.stats.http_get_body_dropped.fetch_add(1, Relaxed);
        }
    }
}
impl Observations {
    pub(crate) fn observe_body(self: &Arc<Self>, body: opendal::HttpBody) -> opendal::HttpBody {
        body.map_inner(|inner| {
            Box::new(Body {
                inner,
                stats: self.clone(),
                started: None,
                terminal: false,
            })
        })
    }
}

#[tokio::test]
async fn sfs1291_partial_body_is_not_completion() {
    use opendal::raw::oio::ReadStream;
    let stats = Arc::new(Observations::default());
    let stream = futures::stream::iter([Ok(Buffer::from("abc")), Ok(Buffer::from("def"))]);
    let mut body = stats.observe_body(opendal::HttpBody::new(stream, Some(6)));
    assert_eq!(body.read().await.unwrap().len(), 3);
    drop(body);
    assert_eq!(stats.snapshot()["http_get_body_bytes"], 3);
    assert_eq!(stats.snapshot()["http_get_body_dropped"], 1);
    assert_eq!(stats.snapshot()["http_get_body_eof"], 0);
}

/// Observe only new connection futures. Pool checkout and the assignment
/// of a connection to a request happen outside this layer.
pub(crate) fn observe_connect<T, E>(
    stats: Arc<Observations>,
    connect: impl Future<Output = Result<T, E>>,
) -> impl Future<Output = Result<T, E>> {
    struct Attempt {
        stats: Arc<Observations>,
        started: Instant,
        success: Option<bool>,
    }
    impl Drop for Attempt {
        fn drop(&mut self) {
            self.stats
                .http_connect_ns
                .fetch_add(elapsed(self.started), Relaxed);
            match self.success {
                Some(true) => &self.stats.http_connect_successes,
                Some(false) => &self.stats.http_connect_errors,
                None => &self.stats.http_connect_cancelled,
            }
            .fetch_add(1, Relaxed);
        }
    }
    stats.http_connect_attempts.fetch_add(1, Relaxed);
    let mut attempt = Attempt {
        stats,
        started: Instant::now(),
        success: None,
    };
    async move {
        let result = connect.await;
        attempt.success = Some(result.is_ok());
        drop(attempt);
        result
    }
}

#[tokio::test]
async fn sfs1365_connector_failure_and_abandonment() {
    let stats = Arc::new(Observations::default());
    assert_eq!(stats.snapshot()["http_connect_attempts"], 0);
    drop(observe_connect(
        stats.clone(),
        std::future::pending::<Result<(), ()>>(),
    ));
    assert_eq!(
        observe_connect(stats.clone(), std::future::ready(Err::<(), _>(7))).await,
        Err(7)
    );
    let observed = stats.snapshot();
    assert_eq!(observed["http_connect_attempts"], 2);
    assert_eq!(observed["http_connect_errors"], 1);
    assert_eq!(observed["http_connect_cancelled"], 1);
    assert_eq!(observed["http_connect_successes"], 0);
}
