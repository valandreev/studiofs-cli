//! Read-only loopback status bridge over the shared diagnostics reader,
//! together with the page that displays it.
//!
//! The launcher owns one server for the whole client root. Dropping or
//! stopping it ends every connection; nothing runs between requests.
use http_body_util::Full;
use hyper::{
    HeaderMap, Method, Request, Response, StatusCode, body::Bytes, header, server::conn::http1,
    service::service_fn,
};
use hyper_util::rt::TokioIo;
use std::{
    convert::Infallible,
    io,
    net::{Ipv4Addr, SocketAddr},
    path::PathBuf,
    sync::Arc,
    time::Duration,
};
use tokio::{
    net::{TcpListener, TcpStream},
    sync::{Mutex, Semaphore},
    task::{JoinHandle, JoinSet},
    time::Instant,
};

mod inventory;
mod status;
#[cfg(test)]
mod tests;

pub(crate) const STATUS_PATH: &str = "/api/v1/status";
const MAX_CONNECTIONS: usize = 16;
const MAX_REQUEST_BYTES: usize = 16 * 1024;
/// Covers reading the request, collecting the report and writing the reply.
const CONNECTION_DEADLINE: Duration = Duration::from_secs(10);
/// Any number of open pages costs each mount at most one sample per second.
const REPORT_TTL: Duration = Duration::from_secs(1);
const ACCEPT_BACKOFF: Duration = Duration::from_millis(100);

/// Path, content type and body of the embedded page. It loads nothing else.
const PAGE: [(&str, &str, &str); 3] = [
    (
        "/",
        "text/html; charset=utf-8",
        include_str!("dashboard/web/dashboard.html"),
    ),
    (
        "/dashboard.css",
        "text/css; charset=utf-8",
        include_str!("dashboard/web/dashboard.css"),
    ),
    (
        "/dashboard.mjs",
        "text/javascript; charset=utf-8",
        include_str!("dashboard/web/dashboard.mjs"),
    ),
];
const PAGE_POLICY: &str = "default-src 'none'; script-src 'self'; style-src 'self'; \
    connect-src 'self'; img-src data:; base-uri 'none'; form-action 'none'; \
    frame-ancestors 'none'";

pub(crate) struct LocalStatusServer {
    address: SocketAddr,
    last_used: Arc<parking_lot::Mutex<Instant>>,
    task: JoinHandle<()>,
}

impl LocalStatusServer {
    /// Port zero selects a free port. The address is deliberately not an option.
    pub(crate) async fn start(client_root: PathBuf, port: u16) -> io::Result<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, port)).await?;
        let address = listener.local_addr()?;
        let bridge = Arc::new(Bridge {
            port: address.port(),
            collector: status::Collector::new(client_root),
            latest: Mutex::new(None),
        });
        let last_used = Arc::new(parking_lot::Mutex::new(Instant::now()));
        Ok(Self {
            address,
            task: tokio::spawn(accept(listener, bridge, last_used.clone())),
            last_used,
        })
    }

    pub(crate) fn address(&self) -> SocketAddr {
        self.address
    }

    /// Time since the last connection or `keep_alive` or, without one, since
    /// the start.
    pub(crate) fn idle_for(&self) -> Duration {
        self.last_used.lock().elapsed()
    }

    pub(crate) fn keep_alive(&self) {
        *self.last_used.lock() = Instant::now();
    }

    pub(crate) async fn stop(mut self) {
        self.task.abort();
        let _ = (&mut self.task).await;
    }
}

impl Drop for LocalStatusServer {
    fn drop(&mut self) {
        self.task.abort();
    }
}

struct Bridge {
    port: u16,
    collector: status::Collector,
    latest: Mutex<Option<(Instant, Bytes)>>,
}

async fn accept(
    listener: TcpListener,
    bridge: Arc<Bridge>,
    last_used: Arc<parking_lot::Mutex<Instant>>,
) {
    let permits = Arc::new(Semaphore::new(MAX_CONNECTIONS));
    // Aborting this task drops the set and with it every connection.
    let mut connections = JoinSet::new();
    loop {
        while connections.try_join_next().is_some() {}
        let Ok(permit) = permits.clone().acquire_owned().await else {
            return;
        };
        let stream = match listener.accept().await {
            Ok((stream, _)) => stream,
            Err(error) => {
                tracing::warn!(%error, "local status accept failed");
                tokio::time::sleep(ACCEPT_BACKOFF).await;
                continue;
            }
        };
        *last_used.lock() = Instant::now();
        let bridge = bridge.clone();
        connections.spawn(async move {
            let _permit = permit;
            let _ = tokio::time::timeout(CONNECTION_DEADLINE, connection(stream, bridge)).await;
        });
    }
}

async fn connection(stream: TcpStream, bridge: Arc<Bridge>) {
    let service = service_fn(move |request| {
        let bridge = bridge.clone();
        async move { Ok::<_, Infallible>(bridge.respond(&request).await) }
    });
    // Disconnects and malformed requests end only this connection.
    let _ = http1::Builder::new()
        .keep_alive(false)
        .max_buf_size(MAX_REQUEST_BYTES)
        .serve_connection(TokioIo::new(stream), service)
        .await;
}

impl Bridge {
    async fn respond<B>(&self, request: &Request<B>) -> Response<Full<Bytes>> {
        let Some(host) = self.local_host(request) else {
            return error(StatusCode::FORBIDDEN, "forbidden_host");
        };
        if !same_origin(request.headers(), host) {
            return error(StatusCode::FORBIDDEN, "cross_origin");
        }
        let path = request.uri().path();
        let asset = PAGE.iter().find(|asset| asset.0 == path);
        if asset.is_none() && path != STATUS_PATH {
            return error(StatusCode::NOT_FOUND, "not_found");
        }
        if !matches!(*request.method(), Method::GET | Method::HEAD) {
            let mut response = error(StatusCode::METHOD_NOT_ALLOWED, "method_not_allowed");
            response
                .headers_mut()
                .insert(header::ALLOW, header::HeaderValue::from_static("GET, HEAD"));
            return response;
        }
        if let Some((_, content_type, body)) = asset {
            return page(content_type, body);
        }
        match self.report().await {
            Some(body) => reply(StatusCode::OK, body),
            None => error(StatusCode::SERVICE_UNAVAILABLE, "discovery_unavailable"),
        }
    }

    /// A DNS name rebound to loopback still carries its own Host.
    fn local_host<'a, B>(&self, request: &'a Request<B>) -> Option<&'a str> {
        let host = single(request.headers(), header::HOST)?;
        let local = |authority: &str| {
            authority
                .strip_suffix(&format!(":{}", self.port))
                .is_some_and(|name| name == "127.0.0.1" || name.eq_ignore_ascii_case("localhost"))
        };
        (local(host)
            && request
                .uri()
                .authority()
                .is_none_or(|authority| local(authority.as_str())))
        .then_some(host)
    }

    /// Waiting requests share the sample that the first one collects.
    async fn report(&self) -> Option<Bytes> {
        let mut latest = self.latest.lock().await;
        if let Some((collected, body)) = latest.as_ref()
            && collected.elapsed() < REPORT_TTL
        {
            return Some(body.clone());
        }
        *latest = None;
        let report = self.collector.collect().await?;
        let body = Bytes::from(serde_json::to_vec(&report).ok()?);
        *latest = Some((Instant::now(), body.clone()));
        Some(body)
    }
}

fn single(headers: &HeaderMap, name: header::HeaderName) -> Option<&str> {
    let mut values = headers.get_all(name).iter();
    let value = values.next()?.to_str().ok()?;
    values.next().is_none().then_some(value)
}

fn same_origin(headers: &HeaderMap, host: &str) -> bool {
    let origin = !headers.contains_key(header::ORIGIN)
        || single(headers, header::ORIGIN)
            .and_then(|origin| origin.strip_prefix("http://"))
            .is_some_and(|origin| origin.eq_ignore_ascii_case(host));
    let fetch = header::HeaderName::from_static("sec-fetch-site");
    let site = !headers.contains_key(&fetch)
        || single(headers, fetch).is_some_and(|site| matches!(site, "same-origin" | "none"));
    origin && site
}

fn error(status: StatusCode, code: &'static str) -> Response<Full<Bytes>> {
    let body = serde_json::json!({"api_version": status::API_VERSION, "error": code});
    reply(status, Bytes::from(body.to_string()))
}

fn page(content_type: &'static str, body: &'static str) -> Response<Full<Bytes>> {
    let mut response = reply(StatusCode::OK, Bytes::from_static(body.as_bytes()));
    for (name, value) in [
        (header::CONTENT_TYPE, content_type),
        (header::CONTENT_SECURITY_POLICY, PAGE_POLICY),
    ] {
        response
            .headers_mut()
            .insert(name, header::HeaderValue::from_static(value));
    }
    response
}

fn reply(status: StatusCode, body: Bytes) -> Response<Full<Bytes>> {
    let mut response = Response::new(Full::new(body));
    *response.status_mut() = status;
    for (name, value) in [
        (header::CONTENT_TYPE, "application/json"),
        (header::CACHE_CONTROL, "no-store"),
        (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
        (
            header::HeaderName::from_static("cross-origin-resource-policy"),
            "same-origin",
        ),
    ] {
        response
            .headers_mut()
            .insert(name, header::HeaderValue::from_static(value));
    }
    response
}
