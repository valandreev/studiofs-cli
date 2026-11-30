//! HTTP transport shared by the mounted and maintenance S3 clients.

use std::collections::HashSet;

use bytes::Buf;
use http::{Method, Request, Response, StatusCode, header};
use opendal::services::S3;
use opendal::{
    Buffer, Error, ErrorKind, HttpBody, HttpTransport, HttpTransporter, OperationContext, Operator,
};
use opendal_http_transport_reqwest::ReqwestTransport;
use reqsign_aws_v4::StaticCredentialProvider;
use reqsign_core::ProvideCredentialChain;
use rustls::{ClientConfig, RootCertStore};
use serde::Deserialize;

/// Use the same WebPKI roots and ring provider as the previous S3 clients.
pub fn client_tls_config() -> ClientConfig {
    let roots = RootCertStore {
        roots: webpki_roots::TLS_SERVER_ROOTS.to_vec(),
    };
    ClientConfig::builder_with_provider(rustls::crypto::ring::default_provider().into())
        .with_safe_default_protocol_versions()
        .expect("ring supports the default TLS protocol versions")
        .with_root_certificates(roots)
        .with_no_client_auth()
}

pub(crate) fn s3_transport() -> opendal::Result<HttpTransporter> {
    let default_redirect = reqwest::redirect::Policy::default();
    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(client_tls_config())
        .redirect(reqwest::redirect::Policy::custom(move |attempt| {
            if is_https_downgrade(attempt.previous().last(), attempt.url()) {
                return attempt.error("S3 redirect would downgrade HTTPS to HTTP");
            }
            default_redirect.redirect(attempt)
        }))
        .build()
        .map_err(|error| {
            Error::new(
                ErrorKind::ConfigInvalid,
                "could not construct S3 HTTP client",
            )
            .set_source(error.without_url())
        })?;
    Ok(HttpTransporter::new(S3ResponseGuard(
        ReqwestTransport::new(client),
    )))
}

fn is_https_downgrade(previous: Option<&url::Url>, next: &url::Url) -> bool {
    previous.is_some_and(|url| url.scheme() == "https") && next.scheme() == "http"
}

struct S3ResponseGuard(ReqwestTransport);

impl HttpTransport for S3ResponseGuard {
    async fn fetch(&self, request: Request<Buffer>) -> opendal::Result<Response<HttpBody>> {
        let delete_request = (request.method() == Method::POST
            && matches!(request.uri().query(), Some("delete" | "delete=")))
        .then(|| request.body().clone());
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

        let response = self.0.fetch(request).await?;
        let validate_delete = response.status() == StatusCode::OK && delete_request.is_some();
        let classify_conflict = response.status() == StatusCode::CONFLICT && !conditional;
        if !validate_delete && !classify_conflict {
            return Ok(response);
        }

        let (parts, mut body) = response.into_parts();
        let body = body.to_buffer().await?;
        if let Some(request) = delete_request.filter(|_| validate_delete) {
            validate_delete_response(&request, &body).map_err(|error| {
                Error::new(ErrorKind::Unexpected, "could not confirm S3 batch deletion")
                    .set_source(error)
            })?;
        }
        if classify_conflict && is_unclassified_conflict(&body) {
            return Err(
                Error::new(ErrorKind::Unexpected, "unclassified S3 conflict")
                    .with_context("status", "409")
                    .set_temporary(),
            );
        }
        let size = body.len() as u64;
        let stream = futures::stream::iter([Ok(body)]);
        Ok(Response::from_parts(
            parts,
            HttpBody::new(stream, Some(size)),
        ))
    }
}

#[derive(Debug, thiserror::Error)]
#[error("invalid DeleteObjects response or an error for a key/version absent from the request")]
pub(crate) struct UnconfirmedBatchDelete;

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
enum DeleteResponse {
    DeleteResult {
        #[serde(default, rename = "Error")]
        errors: Vec<DeleteTarget>,
    },
}

fn validate_delete_response(
    request: &Buffer,
    response: &Buffer,
) -> Result<(), UnconfirmedBatchDelete> {
    let response = response.to_bytes();
    let mut xml = quick_xml::de::Deserializer::from_reader(response.trim_ascii());
    let DeleteResponse::DeleteResult { errors } =
        DeleteResponse::deserialize(&mut xml).map_err(|_| UnconfirmedBatchDelete)?;
    if !xml.is_empty() {
        return Err(UnconfirmedBatchDelete);
    }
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

#[derive(Deserialize)]
struct S3ErrorResponse {
    #[serde(rename = "Code")]
    code: String,
}

fn is_unclassified_conflict(body: &Buffer) -> bool {
    let Ok(S3ErrorResponse { code }) = quick_xml::de::from_reader(body.clone().reader()) else {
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
                validate_delete_response(&request, &Buffer::from(response.as_bytes())).is_ok(),
                valid,
                "{response}"
            );
        }
    }
}
