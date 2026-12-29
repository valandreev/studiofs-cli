//! Optimistic capture. Only an expanded volume requires a second round trip.
//! The final script compares every input before applying the ordinary plan.
use super::*;
use crate::redb_engine::RedbMetaEngine;
use crate::redis_engine::{
    byos, checkpoint::download_generation, diagnostics::RedisDiagnosticsRecorder,
};
use crate::shared_metadata::error::SharedMetadataError;
use crate::snapshot::{
    ServingCheckpoint, SnapshotId, SnapshotSha256,
    root_manifest::{Cut, Manifest},
};
use crate::snapshot_ports::{SnapshotRootSource, SnapshotSourceDescriptor};
use base64::{Engine, engine::general_purpose::STANDARD};
use sha2::{Digest, Sha256};

fn invalid() -> SharedMetadataError {
    malformed(OP_CAPTURE, "invalid snapshot root source")
}

pub(in crate::redis_engine) fn script(keys: &[&str]) -> Cmd {
    let state = format!("{}byos:v1", keys[0].strip_suffix("meta").unwrap_or(keys[0]));
    let mut declared = keys.to_vec();
    declared.push(&state);
    crate::redis_engine::snapshot_policy::policy_script(&declared)
}

pub(in crate::redis_engine) async fn execute(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    id: &str,
    mut cmd: Cmd,
    op: &'static str,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Value> {
    let first = execute_fcall(transport, &cmd, op, ctx).await?;
    let Value::Array(items) = &first else {
        return Err(invalid());
    };
    if items.first().and_then(text_of).as_deref() != Some("roots") {
        return Ok(first);
    }
    prepare(transport, keys, id, &mut cmd, first, ctx).await?;
    execute_fcall(transport, &cmd, op, ctx).await
}

pub(super) async fn prepare(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    id: &str,
    cmd: &mut Cmd,
    first: Value,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<()> {
    let (tag, fields) = split(first, OP_CAPTURE)?;
    if tag != "roots" {
        return Err(invalid());
    }
    let [uuid, head, Value::BulkString(raw), Value::BulkString(base)] = fields.as_slice() else {
        return Err(invalid());
    };
    let uuid = text_of(uuid).ok_or_else(invalid)?;
    let volume = uuid::Uuid::parse_str(&uuid)
        .map_err(|_| invalid())?
        .into_bytes();
    let head = text_of(head)
        .and_then(|s| s.parse::<u64>().ok())
        .ok_or_else(invalid)?;
    let image = byos::decode(volume, head, raw)
        .and_then(|s| s.current())
        .map_err(|_| invalid())?;
    let cut = Cut {
        volume,
        snapshot: SnapshotId::parse(id).map_err(|_| invalid())?,
        head: head.try_into().map_err(|_| invalid())?,
        revision: image.cut.revision,
    };
    let manifest = Manifest::capture(cut, image.snapshot_roots()).map_err(|_| invalid())?;
    let revision = manifest.cut().revision;
    let manifest = if manifest.roots().is_empty() {
        manifest
    } else {
        validate(transport, keys, base, manifest, ctx).await?
    };
    let bytes = manifest.encode().map_err(|_| invalid())?;
    let proof = SnapshotSha256::from_bytes(Sha256::digest(&bytes).into());
    cmd.arg(uuid)
        .arg(head)
        .arg(raw)
        .arg(base)
        .arg(revision)
        .arg(proof.to_hex())
        .arg(STANDARD.encode(bytes));
    Ok(())
}

#[derive(Deserialize)]
struct Baseline {
    #[serde(rename = "gen")]
    generation: String,
    version: String,
    chunks: String,
    len: String,
    sha256: String,
}

async fn validate(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    base: &[u8],
    manifest: Manifest,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<Manifest> {
    let baseline: Baseline = serde_json::from_slice(base).map_err(|_| invalid())?;
    let volume_id = keys
        .meta
        .rsplit_once(":{v:")
        .and_then(|(_, s)| s.strip_suffix("}:meta"))
        .and_then(|s| s.parse::<i64>().ok())
        .filter(|v| *v > 0)
        .ok_or_else(invalid)?;
    let number = |s: &str| s.parse::<u64>().map_err(|_| invalid());
    let after = baseline.version.parse::<i64>().map_err(|_| invalid())?;
    let target = manifest.cut().head;
    if after < 0 || after > target {
        return Err(invalid());
    }
    // Until the CAS pins this generation, reaping can make the optimistic
    // download fail. A missing chunk or incomplete replay aborts registration.
    let bytes = download_generation(
        transport,
        keys,
        number(&baseline.generation)?,
        number(&baseline.chunks)?,
        number(&baseline.len)?,
        ctx,
    )
    .await?
    .ok_or_else(invalid)?;
    if SnapshotSha256::from_bytes(Sha256::digest(&bytes).into()).to_hex() != baseline.sha256 {
        return Err(invalid());
    }
    let rows = backend::RedisSnapshotBackend::replay_range(
        transport,
        volume_id,
        &RedisDiagnosticsRecorder::default(),
        keys,
        after,
        target,
        ctx,
    )
    .await
    .map_err(|_| invalid())?;
    tokio::task::spawn_blocking(move || {
        let checkpoint = ServingCheckpoint::decode_snapshot_source(
            &bytes,
            crate::CheckpointEncoding {
                format: 4,
                schema: 1,
            },
            volume_id,
            after,
        )
        .map_err(|_| invalid())?;
        let tmp = tempfile::tempdir().map_err(|_| invalid())?;
        let db = RedbMetaEngine::open(tmp.path().join("namespace.redb")).map_err(|_| invalid())?;
        backend::replay_namespace(&db, &checkpoint, rows, after, target).map_err(|_| invalid())?;
        validate_slots(&db, &manifest)?;
        Ok(manifest)
    })
    .await
    .map_err(|_| invalid())?
}

// Match the snapshot worker's namespace checks at registration, including
// the synthetic VFS name which is absent from the serving checkpoint.
fn validate_slots(db: &RedbMetaEngine, manifest: &Manifest) -> SharedMetadataResult<()> {
    use crate::{MetaInodes, MetaNamespace, schema::FileType};
    use unicode_normalization::UnicodeNormalization;
    let key = |name: &[u8]| {
        let normalized = String::from_utf8_lossy(name).nfc().collect::<String>();
        crate::fold_dentry_name(normalized.as_bytes()).into_owned()
    };
    for group in manifest.roots().chunk_by(|a, b| a.parent == b.parent) {
        let parent = group[0].parent;
        let attr = db.get_attr(parent).map_err(|_| invalid())?;
        if attr.ino != parent
            || attr.kind != FileType::Directory
            || db.snapshot_parent_is_alias(parent).map_err(|_| invalid())?
        {
            return Err(invalid());
        }
        let mut slots = std::collections::BTreeSet::new();
        for root in group {
            let name = key(&root.name);
            if (parent == crate::ROOT_INO && name == b".studiofs-runtime-stats")
                || !slots.insert(name)
            {
                return Err(invalid());
            }
        }
        if db
            .readdir(parent)
            .map_err(|_| invalid())?
            .iter()
            .any(|e| slots.contains(&key(&e.name)))
        {
            return Err(invalid());
        }
    }
    Ok(())
}

// Read both documents in one server turn. Absence of just one component
// cannot downgrade an expanded snapshot to legacy.
pub(super) async fn read(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    descriptor: &SnapshotSourceDescriptor,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<SnapshotRootSource> {
    let id = SnapshotId::parse(&descriptor.checkpoint_id).map_err(|_| invalid())?;
    let mut cmd = redis::cmd("EVAL");
    cmd.arg(
        r#"
        return {
            redis.call('HGET', KEYS[1], ARGV[1]),
            redis.call('HGET', KEYS[2], ARGV[1]),
            redis.call('HGET', KEYS[3], 'uuid')
        }
    "#,
    )
    .arg(3)
    .arg(&keys.snap_cat)
    .arg(&keys.snap_src)
    .arg(&keys.meta)
    .arg(id.as_str());
    let Value::Array(values) = query(transport, &cmd, OP_READ, ctx).await? else {
        return Err(invalid());
    };
    let [Value::BulkString(cat), Value::BulkString(src), uuid] = values.as_slice() else {
        return Err(invalid());
    };
    let cat: serde_json::Value = serde_json::from_slice(cat).map_err(|_| invalid())?;
    let source: SourceRecord = serde_json::from_slice(src).map_err(|_| invalid())?;
    if !matches!(
        cat["lifecycle"].as_str(),
        Some("creating" | "ready" | "failed")
    ) || cat["cut"] != source.cut
        || backend::descriptor_from_source(&id, &source).map_err(|_| invalid())? != *descriptor
    {
        return Err(invalid());
    }
    let src: serde_json::Value = serde_json::from_slice(src).map_err(|_| invalid())?;
    match (
        cat.get("root_volume"),
        cat.get("root_revision"),
        cat.get("root_proof"),
        src.get("root_manifest"),
    ) {
        (None, None, None, None) => Ok(SnapshotRootSource::Legacy),
        (Some(volume), Some(revision), Some(proof), Some(encoded)) => {
            let volume = volume.as_str().ok_or_else(invalid)?;
            if text_of(uuid).as_deref() != Some(volume) {
                return Err(invalid());
            }
            let cut = Cut {
                volume: uuid::Uuid::parse_str(volume)
                    .map_err(|_| invalid())?
                    .into_bytes(),
                snapshot: id,
                head: source.cut.parse().map_err(|_| invalid())?,
                revision: revision
                    .as_str()
                    .and_then(|s| s.parse().ok())
                    .ok_or_else(invalid)?,
            };
            let proof = backend::parse_digest(proof.as_str().ok_or_else(invalid)?, OP_READ)?;
            let encoded = encoded
                .as_str()
                .filter(|s| s.len() <= 5_592_408)
                .ok_or_else(invalid)?;
            let bytes = STANDARD.decode(encoded).map_err(|_| invalid())?;
            Manifest::decode(&bytes, &cut, proof).map_err(|_| invalid())?;
            Ok(SnapshotRootSource::Required {
                cut,
                proof,
                bytes: bytes.into(),
            })
        }
        _ => Err(invalid()),
    }
}

// The catalog outlives both the job and the source. Read only its own
// projection and the volume identity, including for retained tombstones.
pub(super) async fn catalog(
    transport: &dyn RedisCommandTransport,
    keys: &VolumeKeys,
    id: &SnapshotId,
    ctx: &RemoteCallContext,
) -> SharedMetadataResult<crate::snapshot_ports::SnapshotCatalogRoots> {
    let mut cmd = redis::cmd("EVAL");
    cmd.arg("return {redis.call('HGET',KEYS[1],ARGV[1]),redis.call('HGET',KEYS[2],'uuid')}")
        .arg(2)
        .arg(&keys.snap_cat)
        .arg(&keys.meta)
        .arg(id.as_str());
    let Value::Array(values) = query(transport, &cmd, OP_READ, ctx).await? else {
        return Err(invalid());
    };
    let [Value::BulkString(cat), Value::BulkString(uuid)] = values.as_slice() else {
        return Err(invalid());
    };
    decode_catalog_roots(cat, uuid, id)
}

fn decode_catalog_roots(
    bytes: &[u8],
    uuid: &[u8],
    id: &SnapshotId,
) -> SharedMetadataResult<crate::snapshot_ports::SnapshotCatalogRoots> {
    use crate::snapshot_ports::SnapshotCatalogRoots;
    // Only absent fields are legacy. Explicit nulls and duplicate keys are invalid.
    fn present<'de, D: serde::Deserializer<'de>>(d: D) -> Result<Option<String>, D::Error> {
        String::deserialize(d).map(Some)
    }
    #[derive(Deserialize)]
    struct Pin {
        cut: String,
        #[serde(default, deserialize_with = "present")]
        root_revision: Option<String>,
        #[serde(default, deserialize_with = "present")]
        root_volume: Option<String>,
        #[serde(default, deserialize_with = "present")]
        root_proof: Option<String>,
    }
    let pin: Pin = serde_json::from_slice(bytes).map_err(|_| invalid())?;
    let head: i64 = pin.cut.parse().map_err(|_| invalid())?;
    if head < 0 || head.to_string() != pin.cut {
        return Err(invalid());
    }
    match (pin.root_revision, pin.root_volume, pin.root_proof) {
        (None, None, None) => Ok(SnapshotCatalogRoots::Legacy),
        (Some(revision), Some(volume), Some(proof)) => {
            let parsed = uuid::Uuid::parse_str(&volume).map_err(|_| invalid())?;
            let rev: u64 = revision.parse().map_err(|_| invalid())?;
            if parsed.is_nil() || volume.as_bytes() != uuid || rev.to_string() != revision {
                return Err(invalid());
            }
            Ok(SnapshotCatalogRoots::Required {
                cut: Cut {
                    volume: parsed.into_bytes(),
                    snapshot: id.clone(),
                    head,
                    revision: rev,
                },
                proof: backend::parse_digest(&proof, OP_READ)?,
            })
        }
        _ => Err(invalid()),
    }
}
