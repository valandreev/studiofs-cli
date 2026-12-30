//! Read-only external storage. Attachment control belongs to the callers.
use super::{
    RotatingS3Transport, S3CredentialHolder, effective_s3_region, normalize_s3_endpoint_transport,
};
use crate::http::{read_bounded_body, tier_transport};
use bytes::Bytes;
use http::{HeaderMap, Request, Response, StatusCode, header};
use opendal::{Buffer, HttpBody, HttpTransport};
use reqsign_aws_v4::RequestSigner;
use reqsign_core::Context;
use serde::Deserialize;
use std::{collections::HashSet, ops::Range, sync::Arc, time::Duration};

/// Includes the source prefix and any trailing delimiter.
pub const MAX_KEY_BYTES: usize = 1024;
/// Enough for 8192 legal 255-byte names, each with a directory delimiter.
pub const MAX_LIST_NAME_BYTES: usize = 2 * 1024 * 1024;
const MAX_TOKEN_BYTES: usize = 64 * 1024;

#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    #[error("invalid external storage configuration or path")]
    InvalidInput,
    #[error("invalid byte range")]
    InvalidRange,
    #[error("object changed")]
    VersionChanged,
    #[error("object missing")]
    NotFound,
    #[error("access denied")]
    AccessDenied,
    #[error("provider throttled request")]
    RateLimited,
    #[error("provider temporarily unavailable")]
    Transport,
    #[error("unexpected provider response")]
    Protocol,
    #[error("external directory exceeds the listing budget")]
    ListingTooLarge,
}
impl Error {
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::RateLimited | Self::Transport)
    }
}

type Result<T> = std::result::Result<T, Error>;

#[derive(Debug, PartialEq, Eq)]
pub enum Entry {
    Directory(String),
    File(String, u64),
}
pub struct Page<C> {
    pub entries: Vec<Entry>,
    /// Scoped children that could not be represented as relative names.
    pub omitted_invalid: usize,
    /// Raw scoped names for escaped diagnostics only. Never issue requests for them.
    pub invalid_names: Vec<Vec<u8>>,
    pub next: Option<C>,
}
pub struct Object<I> {
    pub size: u64,
    pub identity: I,
}

/// Paths are relative, without leading or trailing slashes. Root is "".
/// Read ranges are nonempty and end-exclusive.
pub trait Provider: Send + Sync {
    type Identity: Send + Sync;
    type Cursor: Clone + Send;
    /// Follow next even for a marker-only page. Names are relative to directory.
    /// Group candidates across all pages before exposing names. A file and
    /// directory with the same name must both reach the inventory.
    fn list_page(
        &self,
        directory: &str,
        cursor: Option<Self::Cursor>,
    ) -> impl Future<Output = Result<Page<Self::Cursor>>> + Send;
    fn stat(&self, path: &str) -> impl Future<Output = Result<Object<Self::Identity>>> + Send;
    fn read_range_if_match(
        &self,
        identity: &Self::Identity,
        range: Range<u64>,
    ) -> impl Future<Output = Result<Bytes>> + Send;
}

pub struct S3 {
    base: String,
    prefix: String,
    transport: RotatingS3Transport,
    scope: Arc<()>,
}

/// Only stat can mint a read identity, scoped to the issuing adapter.
pub struct Identity {
    scope: Arc<()>,
    uri: String,
    size: u64,
    etag: String,
    version: Option<String>,
}

impl Identity {
    /// Exact strong tag and optional version for an attachment-scoped range cache.
    /// The opaque identity is still required to issue a conditioned request.
    pub fn validators(&self) -> (&str, Option<&str>) {
        (&self.etag, self.version.as_deref())
    }
}

/// Retains one name per observed child kind and one token per page for cycle and
/// duplicate detection. Clone before a request if it may need a manual retry.
#[derive(Clone)]
pub struct Cursor {
    scope: Arc<()>,
    prefix: String,
    token: String,
    tokens: HashSet<String>,
    remaining_names: usize,
    remaining_tokens: usize,
    // Preserve the trailing slash. Nonempty slash objects are invalid and
    // must not suppress a separate common prefix with the same bytes.
    seen: HashSet<(Vec<u8>, bool)>,
}

fn canonical(path: &str) -> bool {
    !path.contains(['\\', '\0']) && path.split('/').all(|s| !matches!(s, "" | "." | ".."))
}

fn encode(value: &str) -> String {
    url::form_urlencoded::byte_serialize(value.as_bytes())
        .collect::<String>()
        .replace('+', "%20")
        .replace('*', "%2A")
        .replace("%7E", "~")
}

impl S3 {
    /// Path-style bucket at an endpoint origin. Empty prefix selects the whole bucket.
    pub fn new(
        endpoint: &str,
        region: &str,
        bucket: &str,
        prefix: &str,
        credentials: Arc<S3CredentialHolder>,
    ) -> Result<Self> {
        let normalized =
            normalize_s3_endpoint_transport(endpoint).map_err(|_| Error::InvalidInput)?;
        let url = url::Url::parse(&normalized).map_err(|_| Error::InvalidInput)?;
        if url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || !url.username().is_empty()
            || url.password().is_some()
            || matches!(bucket, "" | "." | "..")
            || !bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b))
        {
            return Err(Error::InvalidInput);
        }
        let prefix = if prefix.is_empty() {
            String::new()
        } else {
            let path = prefix.strip_suffix('/').unwrap_or(prefix);
            if !canonical(path) {
                return Err(Error::InvalidInput);
            }
            format!("{path}/")
        };
        Ok(Self {
            base: format!("{url}{bucket}"),
            prefix,
            scope: Arc::new(()),
            transport: RotatingS3Transport {
                holder: credentials,
                signer: RequestSigner::new("s3", effective_s3_region(region)),
                signing_context: Context::new(),
                inner: tier_transport().map_err(|_| Error::InvalidInput)?,
            },
        })
    }

    /// Confirm an empty stat after rejection. An empty object has no valid
    /// byte range. Inspect only the headers, even if the key has grown.
    pub async fn confirm_empty_if_match(&self, id: &Identity) -> Result<()> {
        if !Arc::ptr_eq(&self.scope, &id.scope) || id.size != 0 {
            return Err(Error::InvalidInput);
        }
        let req = Request::get(&id.uri).header(header::IF_MATCH, &id.etag);
        let response = self.send(req, StatusCode::OK).await?;
        let headers = response.headers();
        if single(headers, "etag")? != Some(&id.etag)
            || single(headers, "x-amz-version-id")? != id.version.as_deref()
        {
            return Err(Error::VersionChanged);
        }
        if single(headers, "content-length")? != Some("0") {
            return Err(Error::Protocol);
        }
        Ok(())
    }

    async fn send(
        &self,
        builder: http::request::Builder,
        expected: StatusCode,
    ) -> Result<Response<HttpBody>> {
        let req = builder
            .body(Buffer::new())
            .map_err(|_| Error::InvalidInput)?;
        let response = tokio::time::timeout(Duration::from_secs(30), self.transport.fetch(req))
            .await
            .map_err(|_| Error::Transport)?
            .map_err(|_| Error::Transport)?;
        if response.status() == expected {
            return Ok(response);
        }
        Err(match response.status().as_u16() {
            401 | 403 => Error::AccessDenied,
            404 => Error::NotFound,
            412 => Error::VersionChanged,
            416 => Error::InvalidRange,
            429 | 503 => Error::RateLimited,
            408 | 500..=599 => Error::Transport,
            _ => Error::Protocol,
        })
    }
}

async fn body(response: Response<HttpBody>, limit: usize) -> Result<Bytes> {
    tokio::time::timeout(
        Duration::from_secs(30),
        read_bounded_body(response.into_body(), limit),
    )
    .await
    .map_err(|_| Error::Transport)?
    .map_err(|_| Error::Transport)?
    .ok_or(Error::Protocol)
}

fn single<'a>(headers: &'a HeaderMap, name: &str) -> Result<Option<&'a str>> {
    let mut values = headers.get_all(name).iter();
    let value = values
        .next()
        .map(|v| v.to_str().map_err(|_| Error::Protocol))
        .transpose()?;
    if values.next().is_some() || value == Some("") {
        return Err(Error::Protocol);
    }
    Ok(value)
}

impl Provider for S3 {
    type Identity = Identity;
    type Cursor = Cursor;

    async fn stat(&self, path: &str) -> Result<Object<Identity>> {
        if !canonical(path) {
            return Err(Error::InvalidInput);
        }
        let uri = format!(
            "{}/{}",
            self.base,
            encode(&format!("{}{path}", self.prefix)).replace("%2F", "/")
        );
        let response = self.send(Request::head(&uri), StatusCode::OK).await?;
        let headers = response.headers();
        let size = single(headers, "content-length")?
            .ok_or(Error::Protocol)?
            .parse()
            .map_err(|_| Error::Protocol)?;
        let etag = single(headers, "etag")?.ok_or(Error::Protocol)?;
        // Require one strong entity tag. A wildcard or list would weaken If-Match.
        let opaque = etag
            .strip_prefix('"')
            .and_then(|s| s.strip_suffix('"'))
            .ok_or(Error::Protocol)?;
        if opaque.is_empty() || opaque.bytes().any(|b| b == b'"' || !b.is_ascii_graphic()) {
            return Err(Error::Protocol);
        }
        let version = single(headers, "x-amz-version-id")?.map(str::to_owned);
        Ok(Object {
            size,
            identity: Identity {
                scope: self.scope.clone(),
                uri,
                size,
                etag: etag.into(),
                version,
            },
        })
    }

    async fn read_range_if_match(&self, id: &Identity, range: Range<u64>) -> Result<Bytes> {
        if !Arc::ptr_eq(&self.scope, &id.scope) {
            return Err(Error::InvalidInput);
        }
        if range.is_empty() || range.end > id.size {
            return Err(Error::InvalidRange);
        }
        let len = usize::try_from(range.end - range.start).map_err(|_| Error::InvalidRange)?;
        let span = format!("{}-{}", range.start, range.end - 1);
        // Always address the current key. Selecting a version can hide an overwrite.
        let req = Request::get(&id.uri)
            .header(header::IF_MATCH, &id.etag)
            .header(header::RANGE, format!("bytes={span}"));
        let response = self.send(req, StatusCode::PARTIAL_CONTENT).await?;
        let h = response.headers();
        if single(h, "etag")? != Some(&id.etag)
            || single(h, "x-amz-version-id")? != id.version.as_deref()
        {
            return Err(Error::VersionChanged);
        }
        if single(h, "content-range")? != Some(format!("bytes {span}/{}", id.size).as_str()) {
            return Err(Error::Protocol);
        }
        let bytes = body(response, len).await?;
        if bytes.len() != len {
            return Err(Error::Protocol);
        }
        Ok(bytes)
    }

    async fn list_page(&self, directory: &str, cursor: Option<Cursor>) -> Result<Page<Cursor>> {
        let mut prefix = self.prefix.clone();
        if !directory.is_empty() {
            if !canonical(directory) {
                return Err(Error::InvalidInput);
            }
            prefix.push_str(directory);
            prefix.push('/');
        }
        let cursor = cursor.unwrap_or_else(|| Cursor {
            scope: self.scope.clone(),
            prefix: prefix.clone(),
            token: String::new(),
            tokens: HashSet::new(),
            remaining_names: MAX_LIST_NAME_BYTES,
            remaining_tokens: MAX_LIST_NAME_BYTES,
            seen: HashSet::new(),
        });
        if !Arc::ptr_eq(&self.scope, &cursor.scope) || cursor.prefix != prefix {
            return Err(Error::InvalidInput);
        }
        let mut uri = format!(
            "{}?list-type=2&delimiter=%2F&encoding-type=url&prefix={}",
            self.base,
            encode(&prefix)
        );
        const CONTINUATION: &str = "&continuation-token=";
        let base_len = uri.len();
        if !cursor.token.is_empty() {
            uri.push_str(CONTINUATION);
            uri.push_str(&encode(&cursor.token));
        }
        let response = self.send(Request::get(uri), StatusCode::OK).await?;
        let xml = body(response, 8 * 1024 * 1024).await?;
        let page = cursor.parse(&xml)?;
        // http::Uri uses 16-bit offsets and reserves u16::MAX. Check the
        // actual next request, including percent expansion and the prefix.
        if let Some(next) = &page.next
            && base_len + CONTINUATION.len() + encode(&next.token).len() >= usize::from(u16::MAX)
        {
            return Err(Error::ListingTooLarge);
        }
        Ok(page)
    }
}

#[derive(Deserialize)]
enum Listing {
    ListBucketResult {
        #[serde(rename = "EncodingType")]
        encoding: String,
        #[serde(rename = "IsTruncated")]
        truncated: bool,
        #[serde(rename = "NextContinuationToken")]
        next: Option<String>,
        #[serde(rename = "$value", default)]
        items: Vec<Item>,
    },
}
#[derive(Deserialize)]
enum Item {
    Contents {
        #[serde(rename = "Key")]
        key: String,
        #[serde(rename = "Size")]
        size: u64,
    },
    CommonPrefixes {
        #[serde(rename = "Prefix")]
        prefix: String,
    },
    #[serde(other)]
    Other,
}

// S3 listing fields use + or %20 for space and %2B for a literal plus.
// Decode once and reject malformed escapes. parse omits non-UTF-8 children.
fn decode(encoded: &str) -> Result<Vec<u8>> {
    let mut bytes = encoded.bytes();
    let mut out = Vec::with_capacity(encoded.len());
    while let Some(b) = bytes.next() {
        if b == b'+' {
            out.push(b' ');
        } else if b == b'%' {
            let mut digit = || {
                bytes
                    .next()
                    .and_then(|b| char::from(b).to_digit(16))
                    .ok_or(Error::Protocol)
            };
            out.push((digit()? * 16 + digit()?) as u8);
        } else {
            out.push(b)
        }
    }
    Ok(out)
}

impl Cursor {
    fn parse(mut self, xml: &[u8]) -> Result<Page<Self>> {
        let Listing::ListBucketResult {
            encoding,
            truncated,
            next,
            items,
        } = quick_xml::de::from_reader(xml).map_err(|_| Error::Protocol)?;
        if encoding != "url" || truncated != next.is_some() {
            return Err(Error::Protocol);
        }
        let mut entries = Vec::new();
        let mut invalid_names = Vec::new();
        for item in items {
            let (key, size) = match item {
                Item::Contents { key, size } => (decode(&key)?, Some(size)),
                Item::CommonPrefixes { prefix } => (decode(&prefix)?, None),
                Item::Other => continue,
            };
            if key.len() > MAX_KEY_BYTES {
                return Err(Error::ListingTooLarge);
            }
            let relative = key
                .strip_prefix(self.prefix.as_bytes())
                .ok_or(Error::Protocol)?;
            if relative.is_empty() && size == Some(0) && !self.prefix.is_empty() {
                continue;
            }
            let directory = relative.ends_with(b"/");
            let name = relative.strip_suffix(b"/").unwrap_or(relative);
            if name.contains(&b'/') || (!directory && size.is_none()) {
                return Err(Error::Protocol);
            }
            let invalid_marker = directory && size.is_some_and(|len| len != 0);
            let child = (relative.to_vec(), invalid_marker);
            if self.seen.contains(&child) {
                continue;
            }
            self.remaining_names = self
                .remaining_names
                .checked_sub(relative.len())
                .ok_or(Error::ListingTooLarge)?;
            self.seen.insert(child);
            let Some(name) = std::str::from_utf8(name)
                .ok()
                .filter(|name| !invalid_marker && canonical(name))
            else {
                invalid_names.push(relative.to_vec());
                continue;
            };
            entries.push(if directory {
                Entry::Directory(name.into())
            } else {
                Entry::File(name.into(), size.ok_or(Error::Protocol)?)
            });
        }
        if let Some(token) = next {
            if token.len() > MAX_TOKEN_BYTES {
                return Err(Error::ListingTooLarge);
            }
            self.remaining_tokens = self
                .remaining_tokens
                .checked_sub(token.len())
                .ok_or(Error::ListingTooLarge)?;
            if token.is_empty() || !self.tokens.insert(token.clone()) {
                return Err(Error::Protocol);
            }
            self.token = token;
        }
        Ok(Page {
            entries,
            omitted_invalid: invalid_names.len(),
            invalid_names,
            next: truncated.then_some(self),
        })
    }
}

#[cfg(test)]
mod tests;
