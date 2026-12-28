//! Headless reads use only immutable, authenticated remote payloads.
use crate::{
    DataStore, DataStoreConfig, IoProfile,
    object::{CLOUD_FRAGMENT_COUNT, validate_cloud_fragment_layout},
    store::DataError,
};
use std::io::Write;
use studiofs_meta::{
    pg_engine::backup_source::{BackupSource, Generation, PublishedFile},
    schema::ResolvedSliceSpan,
};

/// Errors intentionally omit transport details, keys and target paths.
#[derive(Debug, thiserror::Error, PartialEq, Eq)]
pub enum CopyError {
    /// Source binding or read authority could not be established.
    #[error("published source unavailable")]
    Source,
    /// Current generation references an absent object.
    #[error("published payload missing")]
    Missing,
    /// Failed authentication, integrity, or range verification.
    #[error("invalid published payload")]
    Corrupt,
    /// Endpoint or credential failure requires refreshed settings.
    #[error("object service unavailable")]
    Unavailable,
    /// Staging failed independently of the source.
    #[error("staging stream failed")]
    Sink,
    /// Staging exhausted target capacity.
    #[error("mirror target full")]
    Full,
    /// Staging lost write access.
    #[error("mirror target read-only")]
    ReadOnly,
    /// Coalesce the work and return to it later.
    #[error("published generation keeps changing")]
    Busy,
}

fn sink(e: std::io::Error) -> CopyError {
    match e.kind() {
        std::io::ErrorKind::StorageFull | std::io::ErrorKind::QuotaExceeded => CopyError::Full,
        std::io::ErrorKind::ReadOnlyFilesystem => CopyError::ReadOnly,
        _ => CopyError::Sink,
    }
}

async fn object(store: &DataStore, id: u64) -> Result<Vec<u8>, CopyError> {
    let mut bytes = Vec::new();
    let mut lengths = [0; CLOUD_FRAGMENT_COUNT];
    for (i, key) in crate::object::format_object_fragment_keys(store.data_prefix(), id)
        .iter()
        .enumerate()
    {
        let (encrypted, stats) =
            store
                .get_payload_by_key_with_stats(key)
                .await
                .map_err(|e| match e {
                    DataError::OpenDal(error) if error.kind() == opendal::ErrorKind::NotFound => {
                        CopyError::Missing
                    }
                    DataError::Crypto(_) | DataError::Object(_) => CopyError::Corrupt,
                    _ => CopyError::Unavailable,
                })?;
        store
            .charge_download_bytes(stats.encrypted_bytes, false)
            .await
            .map_err(|_| CopyError::Unavailable)?;
        let (fragment, _) = store
            .decode_payload_with_checksum(encrypted)
            .await
            .map_err(|_| CopyError::Corrupt)?;
        lengths[i] = fragment.len();
        bytes.extend_from_slice(&fragment);
    }
    validate_cloud_fragment_layout(&lengths).map_err(|_| CopyError::Corrupt)?;
    Ok(bytes)
}

async fn span(
    store: &DataStore,
    out: &mut impl Write,
    span: ResolvedSliceSpan,
) -> Result<u64, CopyError> {
    let len = span
        .range
        .end
        .checked_sub(span.range.start)
        .ok_or(CopyError::Corrupt)?;
    if let Some(reference) = span.payload {
        if reference.length != len {
            return Err(CopyError::Corrupt);
        }
        let bytes = object(store, reference.object_id).await?;
        let end = reference
            .offset
            .checked_add(len)
            .ok_or(CopyError::Corrupt)?;
        let range = bytes
            .get(reference.offset as usize..end as usize)
            .ok_or(CopyError::Corrupt)?;
        out.write_all(range).map_err(sink)?;
    } else {
        const ZERO: &[u8] = &[0; 65536];
        let mut remaining = len as usize;
        while remaining > 0 {
            let count = remaining.min(ZERO.len());
            out.write_all(&ZERO[..count]).map_err(sink)?;
            remaining -= count;
        }
    }
    Ok(u64::from(len))
}

async fn stream(
    store: &DataStore,
    file: &PublishedFile<'_>,
    out: &mut impl Write,
) -> Result<(), CopyError> {
    let mut total = 0u64;
    for index in 0..file.chunk_count() {
        for part in file.chunk(index).map_err(|_| CopyError::Corrupt)? {
            total = total
                .checked_add(span(store, out, part).await?)
                .ok_or(CopyError::Corrupt)?;
        }
    }
    if total != file.generation().length {
        return Err(CopyError::Corrupt);
    }
    Ok(())
}

// The output belongs to exactly one attempt. A changed binding invalidates
// even a successful read, and supersedes a missing obsolete object.
async fn retry<G: Eq, W>(
    mut stage: impl FnMut() -> std::io::Result<W>,
    mut attempt: impl AsyncFnMut(&mut W) -> Result<(G, G, Result<(), CopyError>), CopyError>,
) -> Result<(G, W), CopyError> {
    for index in 0..3 {
        let mut out = stage().map_err(sink)?;
        let (expected, current, result) = attempt(&mut out).await?;
        if current != expected || (index == 0 && result == Err(CopyError::Unavailable)) {
            continue;
        }
        result?;
        return Ok((expected, out));
    }
    Err(CopyError::Busy)
}

/// Run on a background worker. Each factory call must return a fresh private
/// stream that discards uncommitted output on drop. Only the verified stream
/// is returned. The publisher still owns sync and final binding validation.
pub async fn copy_latest<W: Write>(
    source: &mut BackupSource,
    path: &[Vec<u8>],
    stage: impl FnMut() -> std::io::Result<W>,
) -> Result<(Generation, W), CopyError> {
    copy_throttled(source, path, stage, Default::default()).await
}

pub(crate) async fn copy_throttled<W: Write>(
    source: &mut BackupSource,
    path: &[Vec<u8>],
    stage: impl FnMut() -> std::io::Result<W>,
    limit: std::sync::Arc<crate::payload_throttle::PayloadThrottle>,
) -> Result<(Generation, W), CopyError> {
    source.reconcile().await.map_err(|_| CopyError::Source)?;
    retry(stage, async |out: &mut W| {
        let file = source.file(path).map_err(|_| CopyError::Source)?;
        let expected = file.generation().clone();
        let config = DataStoreConfig::from(source.settings().map_err(|_| CopyError::Source)?);

        let result =
            match DataStore::with_profile_and_throttle(&config, IoProfile::Read, limit.clone()) {
                Ok(store) => stream(&store, &file, out).await,
                Err(_) => Err(CopyError::Unavailable),
            };
        if let Err(e @ (CopyError::Sink | CopyError::Full | CopyError::ReadOnly)) = result {
            return Err(e);
        }
        source.reconcile().await.map_err(|_| CopyError::Source)?;
        let latest = source.file(path).map_err(|_| CopyError::Source)?;
        Ok((expected, latest.generation().clone(), result))
    })
    .await
}
#[cfg(test)]
mod tests {
    use super::*;
    use crate::{DataStoreConfig, DataStoreCryptoConfig, object::format_object_fragment_keys};
    use opendal::{Operator, services::Memory};
    use studiofs_meta::{EncryptionConfig, trash::CompressionPolicy};
    #[tokio::test]
    async fn backup_source_encrypted_compressed() {
        let config = DataStoreConfig {
            endpoint: "memory://".into(),
            bucket: "unit".into(),
            access_key: String::new(),
            secret_key: String::new(),
            region: "us-east-1".into(),
            volume_name: "synthetic".into(),
            data_prefix: "synthetic/objects/".into(),
            volume_uuid: "1a4c0fe2-8550-4892-952c-5ec26c0e0d8d".into(),
            crypto: DataStoreCryptoConfig::from(EncryptionConfig::new([42; 32])),
            rotating_credentials: None,
        };
        let op = Operator::new(Memory::default()).unwrap();
        let store = DataStore::with_operator_for_test(&config, op.clone()).unwrap();
        let key = &format_object_fragment_keys(store.data_prefix(), 91)[0];
        let mut bytes = vec![17; 65536];
        bytes[44..48].copy_from_slice(b"pack");
        let prepared = store
            .prepare_payload_with_policy(
                key,
                bytes.clone().into(),
                CompressionPolicy::zstd_default(),
            )
            .await
            .unwrap();
        store.put_prepared_by_key(key, prepared).await.unwrap();
        assert_eq!(object(&store, 91).await.unwrap(), bytes);
        use studiofs_meta::schema::{ChunkId, PayloadRef, ResolvedSliceSource, SliceRange};
        let mut output = Vec::new();
        let mut part = ResolvedSliceSpan {
            chunk_id: ChunkId(0),
            range: SliceRange { start: 0, end: 4 },
            source: ResolvedSliceSource::Hole,
            slice_id: None,
            slice_order: None,
            payload: None,
        };
        span(&store, &mut output, part.clone()).await.unwrap();
        let mut reference = PayloadRef::new_partial(91, 4);
        reference.offset = 44;
        part.payload = Some(reference);
        part.source = ResolvedSliceSource::Base;
        span(&store, &mut output, part.clone()).await.unwrap();
        assert_eq!(output, b"\0\0\0\0pack");
        struct Full(bool);
        impl Write for Full {
            fn write(&mut self, _: &[u8]) -> std::io::Result<usize> {
                if std::mem::take(&mut self.0) {
                    return Ok(1);
                }
                Err(std::io::ErrorKind::StorageFull.into())
            }
            fn flush(&mut self) -> std::io::Result<()> {
                Ok(())
            }
        }
        assert_eq!(
            span(&store, &mut Full(true), part.clone()).await,
            Err(CopyError::Full)
        );
        part.payload.as_mut().unwrap().offset = 65535;
        assert_eq!(
            span(&store, &mut output, part).await,
            Err(CopyError::Corrupt)
        );
        store.cancel_payload_transfers();
        assert!(matches!(
            object(&store, 91).await,
            Err(CopyError::Unavailable)
        ));
        op.write(key, vec![0; 64]).await.unwrap();
        assert!(object(&store, 91).await.is_err());
        assert_eq!(object(&store, 92).await, Err(CopyError::Missing));
    }

    #[tokio::test]
    async fn backup_source_retirement() {
        for outcome in [Ok(()), Err(CopyError::Missing)] {
            let mut attempts = 0;
            let (generation, bytes) = retry(
                || Ok(Vec::new()),
                async |out: &mut Vec<u8>| {
                    attempts += 1;
                    if attempts == 1 {
                        out.extend_from_slice(b"stale prefix");
                        return Ok((
                            1,
                            2,
                            if outcome.is_ok() {
                                Ok(())
                            } else {
                                Err(CopyError::Missing)
                            },
                        ));
                    }
                    out.extend_from_slice(b"latest");
                    Ok((2, 2, Ok(())))
                },
            )
            .await
            .unwrap();
            assert_eq!(
                (generation, bytes.as_slice(), attempts),
                (2, b"latest".as_slice(), 2)
            );
        }
        let missing = retry(
            || Ok(Vec::new()),
            async |_: &mut Vec<u8>| Ok((1, 1, Err(CopyError::Missing))),
        )
        .await;
        assert_eq!(missing, Err(CopyError::Missing));
        let busy = retry(
            || Ok(Vec::new()),
            async |_: &mut Vec<u8>| Ok((1, 2, Ok(()))),
        )
        .await;
        assert_eq!(busy, Err(CopyError::Busy));
    }
}

#[tokio::test]
async fn backup_source_capacity() {
    let error = retry::<u64, Vec<u8>>(
        || Err(std::io::ErrorKind::StorageFull.into()),
        async |_| Ok((1, 1, Ok(()))),
    )
    .await
    .unwrap_err();
    assert_eq!(error.to_string(), "mirror target full");
}
