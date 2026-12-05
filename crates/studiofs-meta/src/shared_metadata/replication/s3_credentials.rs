//! Backend-neutral shared S3 format refresh and [`SharedS3CredentialsObserver`] delivery (SFS-1035).

use std::sync::Mutex;

use crate::engine::{MetaError, MetaFormat, MetaResult, SharedS3CredentialsObserver};
use crate::redb_engine::RedbMetaEngine;
use crate::schema::FormatInfo;

/// Applies mutable shared S3 settings from `shared` onto local `redb` `FormatInfo`
/// and notifies `observer` whenever `access_key` or `secret_key` changes.
pub(crate) fn apply_shared_s3_format_info(
    local: &RedbMetaEngine,
    shared: Option<FormatInfo>,
    observer: &Mutex<Option<SharedS3CredentialsObserver>>,
) -> MetaResult<()> {
    // No checkpoint has published a shared format yet; keep the local settings.
    let Some(shared) = shared else {
        return Ok(());
    };
    let current = local.get_format_info()?;
    if shared.uuid != current.uuid || shared.name != current.name {
        return Err(MetaError::Storage("shared volume identity mismatch".into()));
    }
    crate::ensure_supported_format_version(&shared)?;
    let mut updated = current.clone();
    updated.endpoint = shared.endpoint;
    updated.bucket = shared.bucket;
    updated.access_key = shared.access_key;
    updated.secret_key = shared.secret_key;
    updated.region = shared.region;
    if updated.endpoint != current.endpoint
        || updated.bucket != current.bucket
        || updated.access_key != current.access_key
        || updated.secret_key != current.secret_key
        || updated.region != current.region
    {
        local.set_format_info(&updated)?;
        if (updated.access_key != current.access_key || updated.secret_key != current.secret_key)
            && let Some(callback) = observer
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .as_ref()
        {
            callback(&updated.access_key, &updated.secret_key);
        }
    }
    Ok(())
}
