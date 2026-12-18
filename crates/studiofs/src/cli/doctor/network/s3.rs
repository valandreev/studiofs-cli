use super::{Failure, Finding, FormatInfo, Status};
use reqwest::{Client, Url};

fn transport(error: reqwest::Error) -> Failure {
    use std::error::Error;
    if error.is_timeout() {
        return Failure::Timeout;
    }
    let mut source = error.source();
    while let Some(cause) = source {
        if cause.is::<rustls::Error>() {
            return Failure::Tls;
        }
        if let Some(io) = cause.downcast_ref::<std::io::Error>() {
            if io.kind() == std::io::ErrorKind::InvalidData {
                return Failure::Tls;
            }
            if super::doctor::is_resolution_error(io) {
                return Failure::Dns;
            }
        }
        source = cause.source();
    }
    if error.is_connect() {
        Failure::Connection
    } else {
        Failure::Inconclusive
    }
}

async fn head(client: &Client, url: Url, info: &FormatInfo) -> Result<u16, Failure> {
    let headers = crate::cli::test::signed_head(&url, info).map_err(|_| Failure::Configuration)?;
    let mut request = client.head(url);
    for (key, value) in headers {
        request = request.header(key, value);
    }
    let response = request.send().await.map_err(transport)?;
    match response.status().as_u16() {
        401 => Err(Failure::Authentication),
        408 | 504 => Err(Failure::Timeout),
        status => Ok(status),
    }
}

fn outcome(bucket: u16, marker: Option<u16>) -> Result<Finding, Failure> {
    let (status, reason, evidence, action) = match (bucket, marker) {
        (404, _) => (
            Status::Fail,
            "bucket_missing",
            "S3 reported the configured bucket missing.",
            "Check bucket name, region and endpoint.",
        ),
        (200, Some(200)) => (
            Status::Pass,
            "marker_readable",
            "S3 bucket and ownership marker headers are readable.",
            "Object contents and write access were not tested.",
        ),
        (403, Some(200)) => (
            Status::Warning,
            "bucket_denied",
            "S3 denied bucket inspection but returned marker headers.",
            "Review bucket policy. Write access was not tested.",
        ),
        (200 | 403, Some(404)) => (
            Status::Warning,
            "marker_missing",
            "S3 reported the ownership marker missing.",
            "Verify the bucket and volume identity. Older volumes may have no marker.",
        ),
        (_, Some(403)) => (
            Status::Fail,
            "object_denied",
            "S3 returned 403. Credentials, policy and marker existence cannot be distinguished.",
            "Check credentials, region, clock and object read policy.",
        ),
        (301 | 307 | 400, _) => (
            Status::Unknown,
            "s3_endpoint",
            "S3 rejected or redirected the request.",
            "Verify endpoint, region and signing settings.",
        ),
        _ => return Err(Failure::Inconclusive),
    };
    Ok(Finding::new(status, reason, evidence, action))
}

pub(super) async fn inspect(info: &FormatInfo) -> Result<Finding, Failure> {
    let endpoint = studiofs_data::normalize_s3_endpoint_transport(&info.endpoint)
        .map_err(|_| Failure::Configuration)?;
    let mut url = Url::parse(&endpoint).map_err(|_| Failure::Configuration)?;
    if !matches!(url.scheme(), "http" | "https")
        || !url.username().is_empty()
        || url.password().is_some()
        || url.query().is_some()
        || url.fragment().is_some()
        || info.bucket.is_empty()
        || matches!(info.bucket.as_str(), "." | "..")
        || info.bucket.contains(['/', '\\'])
        || info.access_key.is_empty()
        || info.secret_key.is_empty()
    {
        return Err(Failure::Configuration);
    }
    url.path_segments_mut()
        .map_err(|_| Failure::Configuration)?
        .pop_if_empty()
        .push(&info.bucket);
    let client = tokio::task::spawn_blocking(|| {
        Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .tls_backend_preconfigured(
                studiofs_data::http::client_tls_config().map_err(|_| Failure::Tls)?,
            )
            .build()
            .map_err(|_| Failure::Configuration)
    })
    .await
    .map_err(|_| Failure::Inconclusive)??;
    let bucket = head(&client, url.clone(), info).await?;
    if !matches!(bucket, 200 | 403) {
        return outcome(bucket, None);
    }
    // SigV4 requires percent encoding all bytes outside the URI unreserved set.
    let name: String = info
        .name
        .bytes()
        .map(|b| match b {
            b'a'..=b'z' | b'A'..=b'Z' | b'0'..=b'9' | b'-' | b'.' | b'_' | b'~' => {
                char::from(b).to_string()
            }
            _ => format!("%{b:02X}"),
        })
        .collect();
    url.set_path(&format!(
        "{}/{name}/{}",
        url.path(),
        studiofs_data::VOLUME_MARKER_FILENAME
    ));
    outcome(bucket, Some(head(&client, url, info).await?))
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test]
    async fn dns_and_connection_failures_are_distinct() {
        struct FailedLookup;
        impl reqwest::dns::Resolve for FailedLookup {
            fn resolve(&self, name: reqwest::dns::Name) -> reqwest::dns::Resolving {
                let error = match name.as_str() {
                    "example.invalid" => std::io::Error::from_raw_os_error(11001),
                    "refused.invalid" => std::io::ErrorKind::ConnectionRefused.into(),
                    _ => panic!("unexpected hostname"),
                };
                Box::pin(async move { Err(error.into()) })
            }
        }
        let client = Client::builder()
            .tls_backend_preconfigured(studiofs_data::http::client_tls_config().unwrap())
            .no_proxy()
            .dns_resolver(std::sync::Arc::new(FailedLookup))
            .build()
            .unwrap();
        let error = client
            .head("http://example.invalid")
            .send()
            .await
            .unwrap_err();
        assert_eq!(transport(error), Failure::Dns);
        let error = client
            .head("http://refused.invalid")
            .send()
            .await
            .unwrap_err();
        assert!(error.is_connect());
        assert!(!error.is_timeout());
        assert_eq!(transport(error), Failure::Connection);
    }

    #[test]
    fn distinct_head_evidence() {
        for (bucket, marker, reason) in [
            (404, None, "bucket_missing"),
            (200, Some(404), "marker_missing"),
            (200, Some(403), "object_denied"),
            (403, Some(200), "bucket_denied"),
            (200, Some(200), "marker_readable"),
            (307, None, "s3_endpoint"),
        ] {
            assert_eq!(outcome(bucket, marker).unwrap().reason, reason);
        }
        assert_eq!(outcome(503, None).err(), Some(Failure::Inconclusive));
    }
}
