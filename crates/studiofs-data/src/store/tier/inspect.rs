//! Read-only observation for a fenced object ID. A successful GET does not
//! establish exclusive reference ownership, or even local residency.
use super::*;
use crate::object::{format_fragment_keys, format_object_key};

/// Verified remote bytes and literal provider evidence for one canonical key.
pub struct InspectedObject {
    /// Authenticated, checksum-verified current payload.
    pub payload: PublishedPayload,
    /// Reported storage class. Absence is not a portable class declaration.
    pub class: Option<String>,
    /// Restore header, independent of class.
    pub restore: RestoreState,
    /// HEAD sample time.
    pub at: SystemTime,
}

impl DataStore {
    /// Resolve exactly one legacy key or cloud fragment. Ambiguous layouts,
    /// missing keys, inaccessible alternatives and invalid bodies fail closed.
    /// The caller must revalidate its serving generation after this call.
    pub async fn inspect_published_object(&self, id: u64) -> Result<InspectedObject> {
        let adapter = self.tier_provider(Capabilities::default())?;
        let (key, headers, at) = adapter.canonical_head(id).await?;
        let (encoded_len, class, restore) = head_fields(&headers, at)?;
        let (plain, stats) = self
            .get_payload_by_key_with_stats(&key)
            .await
            .map_err(|_| TierError::Unknown)?;
        self.charge_download_bytes(stats.encrypted_bytes, false)
            .await
            .map_err(|_| TierError::Unknown)?;
        if stats.encrypted_bytes != encoded_len {
            return Err(TierError::Identity);
        }
        let stfs_sha256 = Sha256::digest(plain.to_bytes()).into();
        crate::compression::decode_object_with_checksum(plain)
            .await
            .map_err(|_| TierError::Identity)?;
        Ok(InspectedObject {
            payload: PublishedPayload {
                key,
                encoded_len,
                stfs_sha256,
            },
            class: class.map(str::to_owned),
            restore,
            at,
        })
    }
}

impl TierProvider<'_> {
    async fn canonical_head(&self, id: u64) -> Result<(String, http::HeaderMap, SystemTime)> {
        let [fragment] = format_fragment_keys(self.store.data_prefix(), id);
        let mut found = None;
        for key in [fragment, format_object_key(self.store.data_prefix(), id)] {
            match self
                .send(Method::HEAD, &format!("/{key}"), Buffer::new(), None)
                .await
            {
                Err(TierError::Refused(404)) => continue,
                Err(e) => return Err(e),
                Ok((headers, _)) => {
                    if found.is_some() {
                        return Err(TierError::Conflict);
                    }
                    found = Some((key, headers, SystemTime::now()));
                }
            }
        }
        found.ok_or(TierError::Unknown)
    }

    /// Resolve the exact immutable key and encoded size without reading payload
    /// data. This is accounting evidence only, never authorization to mutate.
    pub async fn inventory_head(&self, id: u64) -> Result<(u64, [u8; 32], Observation)> {
        let (key, headers, at) = self.canonical_head(id).await?;
        let (len, class, restore) = head_fields(&headers, at)?;
        Ok((
            len,
            self.recovery_binding(&key)?,
            self.observation(at, class, restore),
        ))
    }
}
