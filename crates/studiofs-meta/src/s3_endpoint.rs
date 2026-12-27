//! Transport policy shared by metadata refresh and object clients.
use std::net::Ipv6Addr;

struct ParsedEndpoint {
    url: url::Url,
    normalized: String,
    explicit_scheme: bool,
}

fn invalid_endpoint(message: impl Into<String>) -> String {
    message.into()
}

fn parse_s3_endpoint(endpoint: &str) -> Result<ParsedEndpoint, String> {
    let trimmed = endpoint.trim();
    if trimmed.is_empty() {
        return Err(invalid_endpoint("endpoint URL must not be empty"));
    }

    if let Ok(url) = url::Url::parse(trimmed) {
        if url.scheme() == "memory" {
            return Err(invalid_endpoint(
                "`memory://` is reserved for in-memory test stores and cannot be used as a runtime S3 endpoint",
            ));
        }
        if url.host().is_some() {
            return Ok(ParsedEndpoint {
                url,
                normalized: trimmed.to_string(),
                explicit_scheme: true,
            });
        }
    }

    let normalized = format!("http://{trimmed}");
    let url = url::Url::parse(&normalized).map_err(|_| {
        invalid_endpoint(
            "must be an HTTP(S) URL with a host, for example https://s3.amazonaws.com or http://127.0.0.1:9000",
        )
    })?;
    if url.host().is_none() {
        return Err(invalid_endpoint(
            "must be an HTTP(S) URL with a host, for example https://s3.amazonaws.com or http://127.0.0.1:9000",
        ));
    }

    Ok(ParsedEndpoint {
        url,
        normalized,
        explicit_scheme: false,
    })
}

fn is_loopback_host(host: url::Host<&str>) -> bool {
    match host {
        url::Host::Domain(domain) => {
            domain.eq_ignore_ascii_case("localhost") || domain.ends_with(".localhost")
        }
        url::Host::Ipv4(addr) => addr.is_loopback(),
        url::Host::Ipv6(addr) => is_loopback_ipv6(addr),
    }
}

fn is_loopback_ipv6(addr: Ipv6Addr) -> bool {
    addr.is_loopback() || addr.to_ipv4().is_some_and(|ipv4| ipv4.is_loopback())
}

/// Validate and normalize an S3-compatible endpoint according to StudioFS'
/// transport policy.
///
/// Explicit `http://` endpoints are accepted as an operator-selected cleartext
/// transport. Bare host-port endpoints are accepted only for loopback
/// development/test hosts and are normalized to `http://`.
pub fn normalize_s3_endpoint_transport(endpoint: &str) -> Result<String, String> {
    let parsed = parse_s3_endpoint(endpoint)?;
    if !parsed.url.username().is_empty() || parsed.url.password().is_some() {
        return Err(invalid_endpoint(
            "endpoint URLs must not include credentials; pass S3 credentials separately",
        ));
    }

    match parsed.url.scheme() {
        "https" => Ok(parsed.normalized),
        "http" => {
            if parsed.explicit_scheme || parsed.url.host().is_some_and(is_loopback_host) {
                Ok(parsed.normalized)
            } else {
                Err(invalid_endpoint(
                    "bare host-port S3 endpoints without a scheme are accepted only for localhost, *.localhost, 127.0.0.0/8, [::1], or IPv4-mapped/compatible IPv6 loopback; use http:// explicitly to select plain HTTP for other hosts",
                ))
            }
        }
        _ => Err(invalid_endpoint("must use http:// or https://")),
    }
}
