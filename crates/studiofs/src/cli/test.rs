//! Mounted runtime test-report command and internal S3 SigV4 helpers used by CLI init flows.

use crate::cli::operator_test::run_operator_test;
use anyhow::{Context, anyhow};
use clap::Args;
use hmac::{Hmac, KeyInit, Mac};
use sha2::{Digest, Sha256};
use std::path::PathBuf;

type HmacSha256 = Hmac<Sha256>;

#[derive(Debug, Args)]
#[command(about = "Collect a mounted StudioFS write-path test report")]
pub(crate) struct TestArgs {
    /// StudioFS mount point, for example `Z:` or `/mnt/studio`.
    pub(super) mount: PathBuf,

    /// JSON report output path.
    #[arg(long)]
    pub(super) report: PathBuf,
}

impl TestArgs {
    pub(crate) fn dispatch(self) -> anyhow::Result<()> {
        run_operator_test(self.mount, self.report)
    }
}

fn hmac_sha256_raw(key: &[u8], msg: &[u8]) -> anyhow::Result<Vec<u8>> {
    let mut mac = HmacSha256::new_from_slice(key).context("invalid HMAC key length")?;
    mac.update(msg);
    Ok(mac.finalize().into_bytes().to_vec())
}

fn sha256_hex_str(data: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(data);
    hex::encode(h.finalize())
}

/// Format a timestamp as AWS SigV4 datetime (`YYYYMMDDTHHmmssZ`) and date (`YYYYMMDD`).
fn sigv4_datetime(dt: jiff::Timestamp) -> (String, String) {
    let datetime = dt.strftime("%Y%m%dT%H%M%SZ").to_string();
    let date = dt.strftime("%Y%m%d").to_string();
    (datetime, date)
}

struct SignedRequest<'a> {
    method: &'a str,
    endpoint_url: &'a str,
    path: &'a str,
    query: &'a str,
    body: &'a [u8],
}

struct SigningCredentials<'a> {
    access_key: &'a str,
    secret_key: &'a str,
    region: &'a str,
}

fn build_signed_headers(
    request: SignedRequest<'_>,
    credentials: SigningCredentials<'_>,
) -> anyhow::Result<Vec<(String, String)>> {
    build_signed_headers_at(request, credentials, jiff::Timestamp::now())
}

fn build_signed_headers_at(
    request: SignedRequest<'_>,
    credentials: SigningCredentials<'_>,
    now: jiff::Timestamp,
) -> anyhow::Result<Vec<(String, String)>> {
    let url = reqwest::Url::parse(request.endpoint_url).context("invalid endpoint URL")?;
    let host = url
        .host_str()
        .ok_or_else(|| anyhow!("endpoint URL has no host"))?;
    let host_with_port = match url.port() {
        Some(p) => format!("{host}:{p}"),
        None => host.to_string(),
    };

    let (datetime, date) = sigv4_datetime(now);
    let payload_hash = sha256_hex_str(request.body);
    let content_len = request.body.len().to_string();

    let content_type = if request.body.is_empty() {
        "".to_string()
    } else {
        "application/xml".to_string()
    };

    let mut canon_hdrs: Vec<(String, String)> = vec![
        ("host".to_string(), host_with_port.clone()),
        ("x-amz-content-sha256".to_string(), payload_hash.clone()),
        ("x-amz-date".to_string(), datetime.clone()),
    ];
    if !content_type.is_empty() {
        canon_hdrs.push(("content-type".to_string(), content_type.clone()));
    }
    canon_hdrs.sort_by(|a, b| a.0.cmp(&b.0));

    let canonical_headers_str: String = canon_hdrs
        .iter()
        .map(|(k, v)| format!("{k}:{v}\n"))
        .collect();
    let signed_headers_str: String = canon_hdrs
        .iter()
        .map(|(k, _)| k.as_str())
        .collect::<Vec<_>>()
        .join(";");

    let canonical_request = format!(
        "{}\n{}\n{}\n{canonical_headers_str}\n{signed_headers_str}\n{payload_hash}",
        request.method, request.path, request.query
    );
    let cr_hash = sha256_hex_str(canonical_request.as_bytes());

    let scope = format!("{date}/{}/s3/aws4_request", credentials.region);
    let string_to_sign = format!("AWS4-HMAC-SHA256\n{datetime}\n{scope}\n{cr_hash}");

    let k_date = hmac_sha256_raw(
        format!("AWS4{}", credentials.secret_key).as_bytes(),
        date.as_bytes(),
    )?;
    let k_region = hmac_sha256_raw(&k_date, credentials.region.as_bytes())?;
    let k_service = hmac_sha256_raw(&k_region, b"s3")?;
    let k_signing = hmac_sha256_raw(&k_service, b"aws4_request")?;
    let signature = hex::encode(hmac_sha256_raw(&k_signing, string_to_sign.as_bytes())?);

    let auth = format!(
        "AWS4-HMAC-SHA256 Credential={}/{scope},SignedHeaders={signed_headers_str},Signature={signature}",
        credentials.access_key
    );

    let mut out = vec![
        ("Host".to_string(), host_with_port),
        ("X-Amz-Date".to_string(), datetime),
        ("X-Amz-Content-Sha256".to_string(), payload_hash),
        ("Authorization".to_string(), auth),
        ("Content-Length".to_string(), content_len),
    ];
    if !content_type.is_empty() {
        out.push(("Content-Type".to_string(), content_type));
    }
    Ok(out)
}

pub(super) fn signed_head(
    url: &reqwest::Url,
    info: &studiofs_meta::FormatInfo,
) -> anyhow::Result<Vec<(String, String)>> {
    build_signed_headers(
        SignedRequest {
            method: "HEAD",
            endpoint_url: url.as_str(),
            path: url.path(),
            query: "",
            body: &[],
        },
        SigningCredentials {
            access_key: &info.access_key,
            secret_key: &info.secret_key,
            region: studiofs_data::store::effective_s3_region(&info.region),
        },
    )
}

pub(crate) async fn bucket_create(
    endpoint: &str,
    bucket: &str,
    access_key: &str,
    secret_key: &str,
    region: &str,
) -> anyhow::Result<()> {
    let path = format!("/{bucket}");

    // For us-east-1 the body must be empty; other regions require LocationConstraint XML.
    let body: Vec<u8> = if region == "us-east-1" {
        vec![]
    } else {
        format!(
            "<CreateBucketConfiguration><LocationConstraint>{region}</LocationConstraint></CreateBucketConfiguration>"
        )
        .into_bytes()
    };

    let headers = build_signed_headers(
        SignedRequest {
            method: "PUT",
            endpoint_url: endpoint,
            path: &path,
            query: "",
            body: &body,
        },
        SigningCredentials {
            access_key,
            secret_key,
            region,
        },
    )?;

    let url = format!("{endpoint}{path}");
    let client = reqwest::Client::builder()
        .tls_backend_preconfigured(studiofs_data::http::client_tls_config()?)
        .build()
        .context("could not construct S3 HTTP client")?;
    let mut rb = client.put(&url).body(body);
    for (k, v) in &headers {
        rb = rb.header(k.as_str(), v.as_str());
    }

    let resp = rb.send().await.context("HTTP request failed")?;
    let status = resp.status();
    match status.as_u16() {
        200 | 204 => Ok(()),
        // BucketAlreadyOwnedByYou / BucketAlreadyExists.
        409 => Ok(()),
        _ => {
            let body_text = resp.text().await.unwrap_or_default();
            Err(anyhow!("HTTP {status}: {body_text}"))
        }
    }
}

#[test]
fn timestamp_contract_sigv4() {
    let instant = "2024-03-01T00:00:01.999+01:00".parse().unwrap();
    assert_eq!(
        sigv4_datetime(instant),
        ("20240229T230001Z".into(), "20240229".into())
    );
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn rustcrypto_sigv4_bucket_request() {
        let headers = build_signed_headers_at(
            SignedRequest {
                method: "PUT",
                endpoint_url: "https://storage.example:9000",
                path: "/test-bucket",
                query: "",
                body: b"abc",
            },
            SigningCredentials {
                access_key: "example",
                secret_key: "example-secret",
                region: "us-east-1",
            },
            "2026-01-02T03:04:05Z".parse().unwrap(),
        )
        .unwrap()
        .into_iter()
        .collect::<std::collections::HashMap<_, _>>();
        assert_eq!(
            headers["X-Amz-Content-Sha256"],
            "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
        );
        assert_eq!(
            headers["Authorization"],
            concat!(
                "AWS4-HMAC-SHA256 Credential=example/20260102/us-east-1/s3/aws4_request,",
                "SignedHeaders=content-type;host;x-amz-content-sha256;x-amz-date,",
                "Signature=429c5f342ba2b6c6a27a1c747bb733ae67874735e4c12c070838478f0a2de4b4"
            )
        );
    }
}
