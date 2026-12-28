//! Opt-in control operations on the original S3 endpoint. The caller must
//! fence publication, retained references and exclusive tag authority before
//! dispatch. A successful request is not evidence of placement or residency.
use super::{DataStore, RotatingS3Transport, S3CredentialHolder, effective_s3_region};
use crate::object::canonical_object_delete_keys;
use base64::{Engine, engine::general_purpose::STANDARD};
use bytes::Bytes;
use http::{Method, Request, StatusCode, header};
use opendal::{Buffer, HttpTransport};
use reqsign_aws_v4::RequestSigner;
use reqsign_core::Context;
use sha2::{Digest, Sha256};
use std::time::{Duration, SystemTime};
use studiofs_meta::trash::CompressionPolicy;
use tokio::time::timeout;

mod inspect;
#[cfg(test)]
mod tests;
pub use inspect::InspectedObject;
mod xml;

/// Only immediate-read classes, never a named remote tier.
#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum FreshClass {
    /// Standard storage.
    Standard,
    /// Explicitly qualified reduced redundancy.
    ReducedRedundancy,
}

impl FreshClass {
    fn name(self) -> &'static str {
        match self {
            Self::Standard => "STANDARD",
            Self::ReducedRedundancy => "REDUCED_REDUNDANCY",
        }
    }
}

/// Attestation of exclusive whole-tag-set update authority and ownership
/// of this reserved pair. S3 tag replacement has no portable CAS.
#[derive(Clone)]
pub struct ExclusiveTag {
    /// Reserved name.
    pub key: String,
    /// Sole owned value.
    pub value: String,
}

/// Operator-verified source deployment. Rebuild on configuration changes.
#[derive(Clone)]
pub struct RustFs {
    /// Exact qualified release.
    pub version: String,
    /// Preconfigured remote tier name, never a PUT class.
    pub tier: String,
    /// Explicit temporary restore and renewal qualification.
    pub restore: bool,
}

/// Capabilities verified for this store and bucket, disabled by default.
/// Never infer these from S3 compatibility or an accepted tag.
#[derive(Default, Clone)]
pub struct Capabilities {
    /// Conditional create and immediate authenticated GET and Range verified.
    pub fresh: Vec<FreshClass>,
    /// Exclusive access to tags on immutable unversioned payloads.
    pub tag: Option<ExclusiveTag>,
    /// Named transition qualified for this deployment and reserved tag.
    pub rustfs: Option<RustFs>,
}

/// Static diagnostics deliberately exclude response bodies, tags and credentials.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum TierError {
    /// Missing capability or unqualified configuration.
    #[error("unsupported tier operation")]
    Unsupported,
    /// Noncanonical key or content mismatch.
    #[error("payload identity mismatch")]
    Identity,
    /// Existing key, collision, exhausted tag slots or stale evidence.
    #[error("tier precondition failed")]
    Conflict,
    /// Definite provider refusal.
    #[error("tier operation refused (HTTP {0})")]
    Refused(u16),
    /// No trustworthy observation. Reobserve before another mutation.
    #[error("tier outcome unknown")]
    Unknown,
}

type Result<T> = std::result::Result<T, TierError>;

impl Capabilities {
    /// Check qualifications without issuing a request.
    pub fn validate(&self) -> Result<()> {
        let safe = |s: &str| {
            !s.is_empty()
                && s.bytes()
                    .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
        };
        if self.tag.as_ref().is_some_and(|t| {
            !safe(&t.key) || !safe(&t.value) || t.key.len() > 128 || t.value.len() > 256
        }) || self.rustfs.as_ref().is_some_and(|r| {
            self.tag.is_none()
                || r.version != "1.1.0"
                || !safe(&r.tier)
                || r.tier.len() > 64
                || matches!(r.tier.as_str(), "STANDARD" | "REDUCED_REDUNDANCY")
        }) {
            return Err(TierError::Unsupported);
        }
        Ok(())
    }

    /// Resolve a fresh-write request against the explicit allowlist.
    pub fn fresh_class(&self, name: &str) -> Result<FreshClass> {
        self.fresh
            .iter()
            .copied()
            .find(|c| c.name() == name)
            .ok_or(TierError::Unsupported)
    }
}

/// Immutable identity supplied by the publication authority. A successful
/// fresh create still needs the normal StudioFS publication commit.
#[derive(Clone)]
pub struct PublishedPayload {
    /// Exact canonical legacy or fragment key.
    pub key: String,
    /// Length of encrypted SFEC bytes.
    pub encoded_len: u64,
    /// Verified SHA-256 of the authenticated STFS plaintext, never an ETag.
    pub stfs_sha256: [u8; 32],
}

impl PublishedPayload {
    /// Reject other namespaces and noncanonical aliases.
    pub fn validate(&self, prefix: &str) -> Result<()> {
        if self.encoded_len == 0 || canonical_object_delete_keys(prefix, &self.key).is_none() {
            return Err(TierError::Identity);
        }
        Ok(())
    }
}

/// Latest provider-reported class. No implication about local copies.
#[derive(Debug, PartialEq, Eq)]
pub enum Placement {
    /// Explicit or qualified implicit STANDARD.
    Standard,
    /// Explicit reduced redundancy.
    ReducedRedundancy,
    /// Observed the configured named remote tier.
    Transitioned,
    /// Missing or unqualified class.
    Unknown,
}

/// HEAD evidence, independent of storage class.
#[derive(Debug, PartialEq, Eq)]
pub enum RestoreState {
    /// No header. No inference about local bytes.
    Absent,
    /// Provider reports an ongoing request.
    Pending,
    /// Completed with a future reported deadline.
    Temporary(SystemTime),
    /// Reclamation remains unverified.
    DeadlinePassed,
    /// Unrecognized or incomplete header.
    Unknown,
}

impl RestoreState {
    /// Interpret the status at the time of observation.
    pub fn parse(value: Option<&str>, now: SystemTime) -> Self {
        let Some(value) = value else {
            return Self::Absent;
        };
        if value == r#"ongoing-request="true""# {
            return Self::Pending;
        }
        let Some(until) = value
            .strip_prefix("ongoing-request=\"false\", expiry-date=\"")
            .and_then(|s| s.strip_suffix('"'))
            .and_then(|s| httpdate::parse_http_date(s).ok())
        else {
            return Self::Unknown;
        };
        if until > now {
            Self::Temporary(until)
        } else {
            Self::DeadlinePassed
        }
    }
}

/// HEAD and optional tag evidence are separate observations.
#[derive(Debug)]
pub struct Observation {
    /// Time of HEAD response.
    pub at: SystemTime,
    /// Observed storage class.
    pub placement: Placement,
    /// Latest restore header.
    pub restore: RestoreState,
    /// Independent tag evidence. A denied read does not hide HEAD evidence.
    pub selected: std::result::Result<bool, TierError>,
}

/// Acknowledgments carry no placement or space credit.
#[derive(Debug, PartialEq, Eq)]
pub enum RequestState {
    /// Provider accepted a request.
    Accepted,
    /// Desired tag present/absent already, or active restore coalesced.
    Unchanged,
}

/// A store-scoped manual adapter. No destination client or admin credentials.
pub struct TierProvider<'a> {
    store: &'a DataStore,
    transport: RotatingS3Transport,
    caps: Capabilities,
}

impl DataStore {
    /// Configure an isolated adapter. Never changes ordinary upload defaults.
    pub fn tier_provider(&self, caps: Capabilities) -> Result<TierProvider<'_>> {
        caps.validate()?;
        let cfg = &self.config;
        let url = url::Url::parse(&cfg.endpoint).map_err(|_| TierError::Unsupported)?;
        if url.path() != "/"
            || url.query().is_some()
            || url.fragment().is_some()
            || cfg.bucket.is_empty()
            || cfg.bucket == "."
            || cfg.bucket == ".."
            || !cfg
                .bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b))
            || self
                .data_prefix()
                .trim_end_matches('/')
                .split('/')
                .any(|s| {
                    matches!(s, "" | "." | "..")
                        || !s
                            .bytes()
                            .all(|b| b.is_ascii_alphanumeric() || b"-._~".contains(&b))
                })
        {
            return Err(TierError::Unsupported);
        }
        let holder = cfg.rotating_credentials.clone().unwrap_or_else(|| {
            S3CredentialHolder::new(cfg.access_key.clone(), cfg.secret_key.clone())
        });
        Ok(TierProvider {
            store: self,
            caps,
            transport: RotatingS3Transport {
                holder,
                signer: RequestSigner::new("s3", effective_s3_region(&cfg.region)),
                signing_context: Context::new(),
                inner: crate::http::tier_transport().map_err(|_| TierError::Unsupported)?,
            },
        })
    }
}

impl TierProvider<'_> {
    /// Bind recovery to the original unversioned store and operator-owned mapping.
    pub fn recovery_binding(&self, key: &str) -> Result<[u8; 32]> {
        let cfg = &self.store.config;
        let tier = self.caps.rustfs.as_ref().ok_or(TierError::Unsupported)?;
        let tag = self.caps.tag.as_ref().ok_or(TierError::Unsupported)?;
        let mut hash = Sha256::new();
        for part in [
            self.store.volume_uuid(),
            &cfg.endpoint,
            &cfg.bucket,
            key,
            &tier.version,
            &tier.tier,
            &tag.key,
            &tag.value,
        ] {
            hash.update((part.len() as u64).to_le_bytes());
            hash.update(part.as_bytes());
        }
        Ok(hash.finalize().into())
    }

    // Only GET and HEAD may be replayed. A lost write reply must be reconciled
    // by observing the original key. Never send these requests through redirects.
    async fn send(
        &self,
        method: Method,
        path: &str,
        body: Buffer,
        class: Option<FreshClass>,
    ) -> Result<(http::HeaderMap, Bytes)> {
        let cfg = &self.store.config;
        let uri = format!(
            "{}/{}{}",
            cfg.endpoint.trim_end_matches('/'),
            cfg.bucket,
            path
        );
        let read = matches!(method, Method::GET | Method::HEAD);
        let mut req = Request::builder().method(method.clone()).uri(uri);
        if let Some(class) = class {
            req = req
                .header(header::IF_NONE_MATCH, "*")
                .header("x-amz-storage-class", class.name());
        } else if !read {
            req = req.header(header::CONTENT_TYPE, "application/xml").header(
                "Content-MD5",
                STANDARD.encode(md5::Md5::digest(body.to_bytes())),
            );
        }
        if !read {
            req = req.header(header::CONTENT_LENGTH, body.len());
        }
        let request = req.body(body).map_err(|_| TierError::Unsupported)?;
        let attempt = || async {
            let response = self
                .transport
                .fetch(request.clone())
                .await
                .map_err(|_| TierError::Unknown)?;
            match response.status() {
                StatusCode::OK => {}
                StatusCode::ACCEPTED if method == Method::POST => {}
                StatusCode::PRECONDITION_FAILED | StatusCode::CONFLICT => {
                    return Err(TierError::Conflict);
                }
                status if status.is_client_error() && !matches!(status.as_u16(), 408 | 429) => {
                    return Err(TierError::Refused(status.as_u16()));
                }
                _ => return Err(TierError::Unknown),
            }
            let (parts, body) = response.into_parts();
            let bytes = if method == Method::GET {
                crate::http::read_bounded_body(body, 64 * 1024)
                    .await
                    .map_err(|_| TierError::Unknown)?
                    .ok_or(TierError::Unknown)?
            } else {
                Bytes::new()
            };
            Ok((parts.headers, bytes))
        };
        let once = || async {
            timeout(Duration::from_secs(10), attempt())
                .await
                .unwrap_or(Err(TierError::Unknown))
        };
        let result = once().await;
        if read && matches!(result, Err(TierError::Unknown)) {
            tokio::time::sleep(Duration::from_millis(100)).await;
            return once().await;
        }
        result
    }

    /// Check the exact operator-owned lifecycle rule and versioning without mutation.
    pub async fn check_rule(&self) -> Result<()> {
        if let Some(rustfs) = &self.caps.rustfs {
            let tag = self.caps.tag.as_ref().ok_or(TierError::Unsupported)?;
            let (_, versioning) = self
                .send(Method::GET, "?versioning", Buffer::new(), None)
                .await?;
            let (_, rules) = self
                .send(Method::GET, "?lifecycle", Buffer::new(), None)
                .await?;
            xml::verify_rule(
                &versioning,
                &rules,
                self.store.data_prefix(),
                tag,
                &rustfs.tier,
            )?;
        }
        Ok(())
    }

    /// Prepare with the existing compression and encryption pipeline and issue
    /// a single create-only PUT. The caller still owns publication verification.
    pub async fn create_fresh(
        &self,
        key: &str,
        payload: Bytes,
        class: &str,
        policy: CompressionPolicy,
    ) -> Result<PublishedPayload> {
        let class = self.caps.fresh_class(class)?;
        canonical_object_delete_keys(self.store.data_prefix(), key).ok_or(TierError::Identity)?;
        let prepared = self
            .store
            .prepare_payload_with_policy(key, payload, policy)
            .await
            .map_err(|_| TierError::Identity)?;
        self.store
            .acquire_upload_budget(&prepared)
            .await
            .map_err(|_| TierError::Unknown)?;
        let object = PublishedPayload {
            key: key.to_owned(),
            encoded_len: prepared.encrypted_len() as u64,
            stfs_sha256: prepared.stfs_sha256(),
        };
        self.send(
            Method::PUT,
            &format!("/{key}"),
            prepared.encrypted,
            Some(class),
        )
        .await?;
        Ok(object)
    }

    /// No qualified in-place class replacement exists.
    pub fn migrate_class(&self, _object: &PublishedPayload, _class: &str) -> Result<RequestState> {
        Err(TierError::Unsupported)
    }

    async fn head(&self, object: &PublishedPayload) -> Result<Observation> {
        object.validate(self.store.data_prefix())?;
        let (headers, _) = self
            .send(
                Method::HEAD,
                &format!("/{}", object.key),
                Buffer::new(),
                None,
            )
            .await?;
        let at = SystemTime::now();
        let (len, class, restore) = head_fields(&headers, at)?;
        if len != object.encoded_len {
            return Err(TierError::Identity);
        }
        Ok(self.observation(at, class, restore))
    }

    fn observation(
        &self,
        at: SystemTime,
        class: Option<&str>,
        restore: RestoreState,
    ) -> Observation {
        let placement = match class {
            Some("STANDARD") => Placement::Standard,
            None if self.caps.rustfs.is_some() => Placement::Standard,
            Some("REDUCED_REDUNDANCY") => Placement::ReducedRedundancy,
            Some(name) if self.caps.rustfs.as_ref().is_some_and(|r| r.tier == name) => {
                Placement::Transitioned
            }
            _ => Placement::Unknown,
        };
        Observation {
            at,
            placement,
            restore,
            selected: Err(TierError::Unsupported),
        }
    }

    async fn tags(&self, object: &PublishedPayload) -> Result<xml::Tags> {
        let (_, body) = self
            .send(
                Method::GET,
                &format!("/{}?tagging", object.key),
                Buffer::new(),
                None,
            )
            .await?;
        xml::Tags::parse(&body)
    }

    /// Observe only the original object. Missing evidence never implies hot bytes.
    pub async fn observe(&self, object: &PublishedPayload) -> Result<Observation> {
        if self.caps.tag.is_none() && self.caps.fresh.is_empty() {
            return Err(TierError::Unsupported);
        }
        let mut observation = self.head(object).await?;
        if let Some(tag) = &self.caps.tag {
            observation.selected = self.tags(object).await.and_then(|tags| tags.selected(tag));
        }
        Ok(observation)
    }

    async fn verify(&self, object: &PublishedPayload) -> Result<()> {
        let (plain, stats) = timeout(
            Duration::from_secs(30),
            self.store.get_payload_by_key_with_stats(&object.key),
        )
        .await
        .map_err(|_| TierError::Unknown)?
        .map_err(|_| TierError::Unknown)?;
        self.store
            .charge_download_bytes(stats.encrypted_bytes, false)
            .await
            .map_err(|_| TierError::Unknown)?;
        if stats.encrypted_bytes != object.encoded_len
            || Sha256::digest(plain.to_bytes()).as_slice() != object.stfs_sha256
        {
            return Err(TierError::Identity);
        }
        Ok(())
    }

    /// Merge or withdraw only the owned tag, then confirm the entire set.
    /// Selection does not promise transition. Withdrawal cannot undo a transition.
    pub async fn select(&self, object: &PublishedPayload, selected: bool) -> Result<RequestState> {
        self.select_checked(object, selected, || true).await
    }

    /// Perform the last metadata check after verification and immediately before PUT.
    pub async fn select_checked(
        &self,
        object: &PublishedPayload,
        selected: bool,
        admit: impl FnOnce() -> bool,
    ) -> Result<RequestState> {
        let tag = self.caps.tag.as_ref().ok_or(TierError::Unsupported)?;
        let head = self.head(object).await?;
        self.verify(object).await?;
        self.check_rule().await?;
        let mut tags = self.tags(object).await?;
        if tags.selected(tag)? == selected {
            return Ok(RequestState::Unchanged);
        }
        if selected && self.caps.rustfs.is_some() && head.placement != Placement::Standard {
            return Err(TierError::Unsupported);
        }
        tags.update(tag, selected)?;
        if !admit() {
            return Err(TierError::Conflict);
        }
        self.send(
            Method::PUT,
            &format!("/{}?tagging", object.key),
            tags.body()?,
            None,
        )
        .await?;
        if self.tags(object).await.map_err(|_| TierError::Unknown)? != tags {
            return Err(TierError::Unknown);
        }
        Ok(RequestState::Accepted)
    }

    /// Coalesce an active request. Renewal requires the exact prior deadline.
    pub async fn restore(
        &self,
        object: &PublishedPayload,
        days: u32,
        renew: Option<SystemTime>,
    ) -> Result<RequestState> {
        self.restore_checked(object, days, renew, || true).await
    }

    /// Perform the last metadata check immediately before POST.
    pub async fn restore_checked(
        &self,
        object: &PublishedPayload,
        days: u32,
        renew: Option<SystemTime>,
        admit: impl FnOnce() -> bool,
    ) -> Result<RequestState> {
        if !self.caps.rustfs.as_ref().is_some_and(|r| r.restore) || !matches!(days, 1 | 3) {
            return Err(TierError::Unsupported);
        }
        let seen = self.head(object).await?;
        if seen.placement != Placement::Transitioned {
            return Err(TierError::Unsupported);
        }
        match (seen.restore, renew) {
            (RestoreState::Pending, _) | (RestoreState::Temporary(_), None) => {
                return Ok(RequestState::Unchanged);
            }
            (RestoreState::Temporary(old), Some(expected))
                if old == expected
                    && seen.at + Duration::from_secs(u64::from(days) * 86400) > old => {}
            (RestoreState::Absent, None) => {}
            (RestoreState::Unknown | RestoreState::DeadlinePassed, _) => {
                return Err(TierError::Unknown);
            }
            _ => return Err(TierError::Conflict),
        }
        self.check_rule().await?;
        self.verify(object).await?;
        if !admit() {
            return Err(TierError::Conflict);
        }
        let body = format!("<RestoreRequest><Days>{days}</Days></RestoreRequest>");
        self.send(
            Method::POST,
            &format!("/{}?restore", object.key),
            Buffer::from(body),
            None,
        )
        .await?;
        Ok(RequestState::Accepted)
    }
}

fn head_fields(
    headers: &http::HeaderMap,
    at: SystemTime,
) -> Result<(u64, Option<&str>, RestoreState)> {
    let field = |name: &str| {
        let mut values = headers.get_all(name).iter();
        let value = values
            .next()
            .map(|s| s.to_str())
            .transpose()
            .map_err(|_| TierError::Unknown)?;
        if values.next().is_some() {
            return Err(TierError::Unknown);
        }
        Ok(value)
    };
    let len = field("content-length")?
        .and_then(|v| v.parse::<u64>().ok())
        .filter(|v| *v != 0)
        .ok_or(TierError::Identity)?;
    if field("x-amz-version-id")?.is_some_and(|v| v != "null") {
        return Err(TierError::Identity);
    }
    let class = field("x-amz-storage-class")?;
    if class.is_some_and(|v| {
        !(1..=64).contains(&v.len())
            || !v
                .bytes()
                .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
    }) {
        return Err(TierError::Unknown);
    }
    Ok((len, class, RestoreState::parse(field("x-amz-restore")?, at)))
}
