//! HTTP transport shared by the mounted and maintenance S3 clients.

use std::collections::HashSet;

use bytes::{Buf, BufMut, Bytes, BytesMut};
use http::{Method, Request, Response, StatusCode, header};
use opendal::raw::oio::ReadStream;
use opendal::services::S3;
use opendal::{
    Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator,
};
use opendal_http_transport_reqwest::ReqwestTransport;
use quick_xml::{NsReader, events::Event, name::ResolveResult};
use reqsign_aws_v4::StaticCredentialProvider;
use reqsign_core::ProvideCredentialChain;
use rustls::{ClientConfig, RootCertStore};
use serde::Deserialize;

/// Use the same WebPKI roots and ring provider as the previous S3 clients, plus
/// the PEM CAs named by `STUDIOFS_TLS_CA_FILE` (a private or local test CA).
pub fn client_tls_config() -> std::io::Result<ClientConfig> {
    use rustls::pki_types::{CertificateDer, pem::PemObject};
    let mut roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    if let Some(path) = std::env::var_os("STUDIOFS_TLS_CA_FILE").filter(|p| !p.is_empty()) {
        let invalid = || {
            std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "STUDIOFS_TLS_CA_FILE is unreadable or holds no valid PEM certificate",
            )
        };
        let mut added = 0usize;
        for cert in CertificateDer::pem_file_iter(path).map_err(|_| invalid())? {
            roots
                .add(cert.map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
            added += 1;
        }
        if added == 0 {
            return Err(invalid());
        }
    }
    Ok(
        ClientConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
            .with_safe_default_protocol_versions()
            .expect("ring supports the default TLS protocol versions")
            .with_root_certificates(roots)
            .with_no_client_auth(),
    )
}

pub(crate) fn s3_transport() -> opendal::Result<HttpTransporter> {
    build_transport(false, None)
}

/// Signed control requests must never follow a redirect to another resource.
pub(crate) fn tier_transport() -> opendal::Result<HttpTransporter> {
    build_transport(true, None)
}

pub(crate) fn build_transport(
    no_redirect: bool,
    stats: Option<std::sync::Arc<crate::observations::Observations>>,
) -> opendal::Result<HttpTransporter> {
    let default_redirect = reqwest::redirect::Policy::default();
    let tls = client_tls_config().map_err(|error| {
        Error::new(ErrorKind::ConfigInvalid, "could not load S3 TLS roots").set_source(error)
    })?;
    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(tls)
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if no_redirect {
                return attempt.stop();
            }
            if is_https_downgrade(attempt.previous().last(), attempt.url()) {
                return attempt.error("S3 redirect would downgrade HTTPS to HTTP");
            }
            default_redirect.redirect(attempt)
        }));
    let client = if let Some(stats) = stats.clone() {
        client.connector_layer(tower::util::MapFutureLayer::new(move |future| {
            crate::observations::observe_connect(stats.clone(), future)
        }))
    } else {
        client
    };
    let client = client.build().map_err(|error| {
        Error::new(
            ErrorKind::ConfigInvalid,
            "could not construct S3 HTTP client",
        )
        .set_source(error.without_url())
    })?;
    Ok(HttpTransporter::new(S3ResponseGuard(
        ReqwestTransport::new(client),
        stats,
    )))
}

fn is_https_downgrade(previous: Option<&url::Url>, next: &url::Url) -> bool {
    previous.is_some_and(|url| url.scheme() == "https") && next.scheme() == "http"
}

struct S3ResponseGuard(
    ReqwestTransport,
    Option<std::sync::Arc<crate::observations::Observations>>,
);

// A DeleteObjects result can contain 1,000 XML-escaped keys and error details.
const DELETE_ACK_LIMIT: usize = 8 * 1024 * 1024;
const CONFLICT_BODY_LIMIT: usize = 64 * 1024;

pub(crate) fn is_delete_objects(request: &Request<Buffer>) -> bool {
    request.method() == Method::POST
        && request.uri().query().is_some_and(|query| {
            query
                .split('&')
                .any(|part| matches!(part, "delete" | "delete="))
        })
}

impl HttpTransport for S3ResponseGuard {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let delete_request = is_delete_objects(&request).then(|| request.body().clone());
        let conditional = [
            header::IF_MATCH,
            header::IF_NONE_MATCH,
            header::IF_MODIFIED_SINCE,
            header::IF_UNMODIFIED_SINCE,
        ]
        .iter()
        .any(|name| request.headers().contains_key(name))
            || request
                .headers()
                .keys()
                .any(|name| name.as_str().starts_with("x-amz-copy-source-if-"));

        let response = if let Some(stats) = &self.1 {
            use crate::observations::HeaderWait;
            use std::sync::atomic::Ordering::Relaxed;
            match *request.method() {
                Method::GET => {
                    stats.http_get_attempts.fetch_add(1, Relaxed);
                    let timer = HeaderWait::new(
                        &stats.http_get_headers_ns,
                        &stats.http_get_header_cancelled,
                    );
                    let response = self.0.fetch(request).await;
                    timer.returned();
                    response
                        .inspect_err(|_| {
                            stats.http_get_header_errors.fetch_add(1, Relaxed);
                        })?
                        .map(|body| stats.observe_body(body))
                }
                Method::PUT => {
                    stats.http_put_attempts.fetch_add(1, Relaxed);
                    // ReqwestTransport owns streaming after dispatch. Buffer
                    // size cannot tell how many bytes reached the peer.
                    stats
                        .http_put_submitted_bytes
                        .fetch_add(request.body().len() as u64, Relaxed);
                    let timer = HeaderWait::new(
                        &stats.http_put_headers_ns,
                        &stats.http_put_header_cancelled,
                    );
                    let response = self.0.fetch(request).await;
                    timer.returned();
                    match &response {
                        Err(_) => &stats.http_put_header_errors,
                        Ok(r) if r.status().is_success() => &stats.http_put_success_headers,
                        Ok(_) => &stats.http_put_rejected_headers,
                    }
                    .fetch_add(1, Relaxed);
                    response?
                }
                _ => {
                    stats.http_other_attempts.fetch_add(1, Relaxed);
                    self.0.fetch(request).await?
                }
            }
        } else {
            self.0.fetch(request).await?
        };
        let validate_delete = response.status() == StatusCode::OK && delete_request.is_some();
        // DeleteObjects can carry per-object ETag conditions in its XML body.
        let classify_conflict =
            response.status() == StatusCode::CONFLICT && !conditional && delete_request.is_none();
        if !validate_delete && !classify_conflict {
            return Ok(response);
        }

        let (parts, body) = response.into_parts();
        let body = if let Some(request) = delete_request {
            let Some(body) = read_bounded_body(body, DELETE_ACK_LIMIT).await? else {
                return Err(UnconfirmedBatchDelete.into());
            };
            validate_delete_response(&request, &body)?;
            body
        } else {
            // An oversized body cannot be an S3 error document, so it is unclassified too.
            match read_bounded_body(body, CONFLICT_BODY_LIMIT).await? {
                Some(body) if !is_unclassified_conflict(&body) => body,
                _ => {
                    return Err(
                        Error::new(ErrorKind::Unexpected, "unclassified S3 conflict")
                            .with_context("status", "409")
                            .set_temporary(),
                    );
                }
            }
        };
        let size = body.len() as u64;
        let stream = futures::stream::iter([Ok(Buffer::from(body))]);
        Ok(Response::from_parts(
            parts,
            HttpBody::new(stream, Some(size)),
        ))
    }
}

pub(crate) async fn read_bounded_body(
    mut body: HttpBody,
    limit: usize,
) -> opendal::Result<Option<Bytes>> {
    let mut buffered = BytesMut::new();
    loop {
        let chunk = body.read().await?;
        if chunk.is_empty() {
            return Ok(Some(buffered.freeze()));
        }
        if chunk.len() > limit - buffered.len() {
            return Ok(None);
        }
        buffered.put(chunk);
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid or oversized DeleteObjects response, or an error for an unrequested key/version")]
pub(crate) struct UnconfirmedBatchDelete;

impl From<UnconfirmedBatchDelete> for Error {
    fn from(error: UnconfirmedBatchDelete) -> Self {
        Error::new(ErrorKind::Unexpected, "could not confirm S3 batch deletion").set_source(error)
    }
}

#[derive(Deserialize, Eq, Hash, PartialEq)]
#[serde(rename_all = "PascalCase")]
struct DeleteTarget {
    key: String,
    version_id: Option<String>,
}

// quick-xml validates the root name for enum variants.
#[derive(Deserialize)]
enum DeleteRequest {
    Delete {
        #[serde(rename = "Object")]
        objects: Vec<DeleteTarget>,
    },
}

#[derive(Deserialize)]
struct DeleteResponse {
    #[serde(default, rename = "Error")]
    errors: Vec<DeleteTarget>,
}

fn validate_delete_response(
    request: &Buffer,
    response: &[u8],
) -> Result<(), UnconfirmedBatchDelete> {
    validate_delete_result_xml(response)?;
    let DeleteResponse { errors } =
        quick_xml::de::from_reader(response).map_err(|_| UnconfirmedBatchDelete)?;
    if !errors.is_empty() {
        let DeleteRequest::Delete { objects } =
            quick_xml::de::from_reader(request.clone().reader())
                .map_err(|_| UnconfirmedBatchDelete)?;
        let mut requested: HashSet<_> = objects.into_iter().collect();
        if !errors.iter().all(|target| requested.remove(target)) {
            return Err(UnconfirmedBatchDelete);
        }
    }
    Ok(())
}

fn validate_delete_result_xml(response: &[u8]) -> Result<(), UnconfirmedBatchDelete> {
    const S3_NAMESPACE: &str = "http://s3.amazonaws.com/doc/2006-03-01/";
    let mut reader = NsReader::from_reader(response);
    reader.config_mut().check_comments = true;
    let mut root_namespaced = None;
    let mut inside_root = false;
    let mut first_event = true;
    loop {
        let (namespace, event) = reader
            .read_resolved_event()
            .map_err(|_| UnconfirmedBatchDelete)?;
        let is_start = matches!(&event, Event::Start(_));
        match event {
            Event::Decl(decl) if first_event => {
                if !matches!(decl.version().as_deref(), Ok("1.0" | "1.1")) {
                    return Err(UnconfirmedBatchDelete);
                }
            }
            Event::Comment(_) => {}
            Event::Text(text)
                if text
                    .as_ref()
                    .bytes()
                    .all(|b| matches!(b, b' ' | b'\t' | b'\r' | b'\n')) => {}
            Event::Start(tag) | Event::Empty(tag) => {
                let namespaced = match namespace {
                    ResolveResult::Unbound => false,
                    ResolveResult::Bound(ns) if ns.as_ref() == S3_NAMESPACE => true,
                    _ => return Err(UnconfirmedBatchDelete),
                };
                let local_name = tag.local_name();
                match root_namespaced {
                    None if local_name.as_ref() == "DeleteResult" => {
                        root_namespaced = Some(namespaced);
                        inside_root = is_start;
                    }
                    Some(root)
                        if inside_root
                            && root == namespaced
                            && matches!(local_name.as_ref(), "Deleted" | "Error") =>
                    {
                        if is_start {
                            reader
                                .read_to_end(tag.name())
                                .map_err(|_| UnconfirmedBatchDelete)?;
                        }
                    }
                    _ => return Err(UnconfirmedBatchDelete),
                }
            }
            Event::End(_) if inside_root => inside_root = false,
            Event::Eof if root_namespaced.is_some() && !inside_root => return Ok(()),
            _ => return Err(UnconfirmedBatchDelete),
        }
        first_event = false;
    }
}

#[derive(Deserialize)]
struct S3ErrorResponse {
    #[serde(rename = "Code")]
    code: String,
}

fn is_unclassified_conflict(body: &[u8]) -> bool {
    let Ok(S3ErrorResponse { code }) = quick_xml::de::from_reader(body) else {
        return true;
    };
    // Leave known S3 codes to OpenDAL, including operation-specific conflicts.
    // Also preserve AWS's permanent bucket conflicts, which OpenDAL leaves unclassified.
    !matches!(
        code.as_str(),
        "NoSuchBucket"
            | "NoSuchKey"
            | "RequestTimeout"
            | "InternalError"
            | "OperationAborted"
            | "SlowDown"
            | "ServiceUnavailable"
            | "TooManyRequests"
            | "ExceedAccountQPSLimit"
            | "ExceedAccountRateLimit"
            | "ExceedBucketQPSLimit"
            | "ExceedBucketRateLimit"
            | "InvalidRange"
            | "PreconditionFailed"
            | "412 Precondition Failed"
            | "ConditionalRequestConflict"
            | "BucketAlreadyExists"
            | "BucketAlreadyOwnedByYou"
            | "BucketNotEmpty"
            | "AccessDenied"
            | "InvalidRequest"
            | "InvalidBucketState"
    )
}

/// Build an S3 configuration that signs exclusively with the supplied credentials.
pub fn s3_static_builder(access_key_id: &str, secret_access_key: &str) -> S3 {
    S3::default()
        .disable_config_load()
        .disable_ec2_metadata()
        .credential_provider_chain(ProvideCredentialChain::new().push(
            StaticCredentialProvider::new(access_key_id, secret_access_key),
        ))
}

/// Build an S3 operator with its own HTTP connection pool.
pub fn s3_operator(builder: S3) -> opendal::Result<Operator> {
    let context = OperationContext::new().with_http_transport(s3_transport()?);
    Ok(Operator::new(builder)?.with_context(context))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn s3_redirect_rejects_https_downgrade() {
        let secure = url::Url::parse("https://s3.example/bucket").unwrap();
        let plain = url::Url::parse("http://s3.example/bucket").unwrap();
        assert!(is_https_downgrade(Some(&secure), &plain));
        assert!(!is_https_downgrade(Some(&secure), &secure));
        assert!(!is_https_downgrade(Some(&plain), &secure));
        assert!(!is_https_downgrade(Some(&plain), &plain));
        assert!(!is_https_downgrade(None, &plain));
    }

    #[test]
    fn delete_result_requires_valid_root_and_direct_children() {
        let request = Buffer::new();
        for (response, valid) in [
            ("<DeleteResult/><!-- complete -->", true),
            (
                "<!-- response --><DeleteResult>\n<Deleted><Key>a</Key></Deleted>\n</DeleteResult>",
                true,
            ),
            ("<DeleteResult xmlns='urn:other'/>", false),
            ("<unknown:DeleteResult/>", false),
            (
                "<DeleteResult><Errors><Error><Key>a</Key><Code>AccessDenied</Code></Error></Errors></DeleteResult>",
                false,
            ),
            (
                "<DeleteResult><Deleted xmlns='urn:other'/></DeleteResult>",
                false,
            ),
            ("<DeleteResult>failed</DeleteResult>", false),
            ("<DeleteResult/><?unexpected value?>", false),
        ] {
            assert_eq!(
                validate_delete_response(&request, response.as_bytes()).is_ok(),
                valid,
                "{response}"
            );
        }
    }

    #[tokio::test]
    async fn sfs1291_header_terminal_observations() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let stats = std::sync::Arc::new(crate::observations::Observations::default());
            let transport = build_transport(false, Some(stats.clone())).unwrap();
            for (method, status) in [
                (Method::GET, None),
                (Method::GET, Some("")),
                (Method::PUT, None),
                (Method::PUT, Some("")),
                (Method::PUT, Some("200 OK")),
                (Method::PUT, Some("503 Busy")),
            ] {
                let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
                let payload = if method == Method::PUT { "abc" } else { "" };
                let request = Request::builder()
                    .method(method)
                    .uri(format!("http://{}/", listener.local_addr().unwrap()))
                    .header(header::CONTENT_LENGTH, payload.len())
                    .body(Buffer::from(payload))
                    .unwrap();
                let mut fetch = Box::pin(transport.fetch(request));
                let receive = async {
                    let (mut conn, _) = listener.accept().await.unwrap();
                    let mut header = Vec::new();
                    while !header.ends_with(b"\r\n\r\n") {
                        header.push(conn.read_u8().await.unwrap());
                    }
                    let mut body = vec![0; payload.len()];
                    conn.read_exact(&mut body).await.unwrap();
                    assert_eq!(body, payload.as_bytes());
                    conn
                };
                let mut conn = tokio::select! {c=receive=>c,_=&mut fetch=>panic!("early response")};
                match status {
                    None => drop(fetch),
                    Some("") => {
                        drop(conn);
                        assert!(fetch.await.is_err());
                    }
                    Some(code) => {
                        conn.write_all(
                            format!(
                                "HTTP/1.1 {code}\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                            )
                            .as_bytes(),
                        )
                        .await
                        .unwrap();
                        assert_eq!(fetch.await.unwrap().status().is_success(), code == "200 OK");
                    }
                }
            }
            let m = stats.snapshot();
            for method in ["get", "put"] {
                for suffix in ["header_cancelled", "header_errors"] {
                    assert_eq!(m.get(format!("http_{method}_{suffix}").as_str()), Some(&1));
                }
                assert!(m[format!("http_{method}_headers_ns").as_str()] > 0);
            }
            assert_eq!(m["http_put_submitted_bytes"], 12);
            assert_eq!(m.get("http_connect_attempts"), Some(&6));
            assert_eq!(m.get("http_connect_successes"), Some(&6));
            assert_eq!(m.get("http_connect_errors"), Some(&0));
            assert_eq!(m.get("http_connect_cancelled"), Some(&0));
            assert!(m["http_connect_ns"] > 0);
            assert_eq!(m["http_put_success_headers"], 1);
            assert_eq!(m["http_put_rejected_headers"], 1);
        })
        .await
        .unwrap();
    }

    #[tokio::test]
    async fn sfs1365_put_prefix_cancel_and_retry_on_reused_connection() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let stats = std::sync::Arc::new(crate::observations::Observations::default());
            let transport = build_transport(false, Some(stats.clone())).unwrap();
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let uri = format!("http://{}/", listener.local_addr().unwrap());
            let put = |size: usize| {
                transport.fetch(
                    Request::builder()
                        .method(Method::PUT)
                        .uri(&uri)
                        .header(header::CONTENT_LENGTH, size)
                        .body(Buffer::from(vec![7; size]))
                        .unwrap(),
                )
            };
            async fn receive(conn: &mut tokio::net::TcpStream, len: usize) {
                let mut header = Vec::new();
                while !header.ends_with(b"\r\n\r\n") {
                    header.push(conn.read_u8().await.unwrap());
                }
                let mut bytes = vec![0; len];
                conn.read_exact(&mut bytes).await.unwrap();
                assert!(bytes.iter().all(|&b| b == 7));
            }
            // Only the bytes read here are known to have reached the fixture.
            let mut pending = Box::pin(put(1024 * 1024));
            let prefix = async {
                let (mut conn, _) = listener.accept().await.unwrap();
                receive(&mut conn, 17).await;
                conn
            };
            let conn =
                tokio::select! { c = prefix => c, _ = &mut pending => panic!("early response") };
            drop(pending);
            drop(conn);

            let server = async {
                let (mut conn, _) = listener.accept().await.unwrap();
                for code in ["503 Busy", "200 OK"] {
                    receive(&mut conn, 5).await;
                    conn.write_all(
                        format!("HTTP/1.1 {code}\r\nContent-Length: 0\r\n\r\n").as_bytes(),
                    )
                    .await
                    .unwrap();
                }
            };
            let client = async {
                for code in [503, 200] {
                    let response = put(5).await.unwrap();
                    assert_eq!(response.status(), code);
                    read_bounded_body(response.into_body(), 0).await.unwrap();
                }
            };
            tokio::join!(server, client);
            let m = stats.snapshot();
            assert_eq!(m["http_connect_attempts"], 2);
            assert_eq!(m["http_put_attempts"], 3);
            assert_eq!(m["http_put_submitted_bytes"], 1024 * 1024 + 10);
            assert_eq!(m["http_put_header_cancelled"], 1);
            assert_eq!(m["http_put_rejected_headers"], 1);
            assert_eq!(m["http_put_success_headers"], 1);
            assert!(!m.contains_key("http_put_streamed_bytes"));
            assert!(!m.contains_key("http_connection_reuses"));
        })
        .await
        .unwrap();
    }

    async fn fetch_s3_fixture(
        method: Method,
        path: &str,
        request_body: &'static str,
        status: &str,
        body: String,
    ) -> opendal::Result<Response<HttpBody>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let request = Request::builder()
            .method(method)
            .uri(format!("http://{}{path}", listener.local_addr().unwrap()))
            .header(header::CONTENT_LENGTH, request_body.len())
            .body(Buffer::from(request_body.as_bytes()))
            .unwrap();
        let headers =
            format!("HTTP/1.1 {status}\r\nTransfer-Encoding: chunked\r\nConnection: close\r\n\r\n");
        let server = tokio::spawn(async move {
            let (mut conn, _) = listener.accept().await.unwrap();
            let mut request = Vec::new();
            while !request.ends_with(b"\r\n\r\n") {
                request.push(conn.read_u8().await.unwrap());
            }
            let mut received = vec![0; request_body.len()];
            conn.read_exact(&mut received).await.unwrap();
            assert_eq!(received, request_body.as_bytes());
            conn.write_all(headers.as_bytes()).await.unwrap();
            for chunk in body.as_bytes().chunks(8192) {
                let size = format!("{:x}\r\n", chunk.len());
                if conn.write_all(size.as_bytes()).await.is_err()
                    || conn.write_all(chunk).await.is_err()
                    || conn.write_all(b"\r\n").await.is_err()
                {
                    return;
                }
            }
            let _ = conn.write_all(b"0\r\n\r\n").await;
        });
        let result = tokio::time::timeout(
            std::time::Duration::from_secs(5),
            s3_transport().unwrap().fetch(request),
        )
        .await
        .unwrap();
        server.await.unwrap();
        result
    }

    #[tokio::test]
    async fn oversized_chunked_delete_acknowledgement_is_unconfirmed() {
        let error = fetch_s3_fixture(
            Method::POST,
            "/?delete",
            "<Delete><Object><Key>a</Key></Object></Delete>",
            "200 OK",
            format!(
                "<DeleteResult>{}</DeleteResult>",
                " ".repeat(8 * 1024 * 1024)
            ),
        )
        .await
        .err()
        .expect("oversized acknowledgement must fail");
        assert!(
            std::error::Error::source(&error)
                .unwrap()
                .is::<UnconfirmedBatchDelete>()
        );
    }

    #[tokio::test]
    async fn oversized_chunked_conflict_is_a_temporary_unclassified_conflict() {
        let Err(error) = fetch_s3_fixture(
            Method::GET,
            "/key",
            "",
            "409 Conflict",
            "x".repeat(64 * 1024 + 1),
        )
        .await
        else {
            panic!("oversized bare 409 must be classified like a small one");
        };
        assert!(error.is_temporary());
        assert_eq!(error.kind(), ErrorKind::Unexpected);
    }

    #[tokio::test]
    async fn batch_conflict_with_etag_reaches_opendal_unchanged() {
        let response = fetch_s3_fixture(
            Method::POST,
            "/?delete",
            "<Delete><Object><Key>a</Key><ETag>etag</ETag></Object></Delete>",
            "409 Conflict",
            String::new(),
        )
        .await
        .unwrap();
        assert_eq!(response.status(), StatusCode::CONFLICT);
    }

    #[test]
    fn delete_result_requires_matching_error_key_and_version() {
        let request = Buffer::from(
            "<Delete><Object><Key>a&amp;b</Key><VersionId>v1</VersionId></Object></Delete>"
                .as_bytes(),
        );
        for (response, valid) in [
            (
                "<?xml version=\"1.0\"?><DeleteResult xmlns=\"http://s3.amazonaws.com/doc/2006-03-01/\"/>\n",
                true,
            ),
            (
                "<DeleteResult><Error><Key>a&amp;b</Key><VersionId>v1</VersionId></Error></DeleteResult>",
                true,
            ),
            (
                "<DeleteResult><Error><Key>a&amp;b</Key><VersionId>v2</VersionId></Error></DeleteResult>",
                false,
            ),
            ("<DeleteResult/><Error/>", false),
        ] {
            assert_eq!(
                validate_delete_response(&request, response.as_bytes()).is_ok(),
                valid,
                "{response}"
            );
        }
    }
}
