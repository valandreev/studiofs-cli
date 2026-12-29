use super::*;
use crate::snapshot::root_manifest::{Cut, Manifest};
use crate::snapshot_ports::SnapshotRootSource;
use tokio_postgres::Transaction;

fn invalid() -> MetaError {
    MetaError::Serialization("invalid snapshot root source".into())
}

pub(super) struct Pin {
    pub volume: [u8; 16],
    pub revision: i64,
    pub bytes: Vec<u8>,
    pub proof: [u8; 32],
}

// The caller holds metadata_state FOR SHARE through commit. Extension writers
// take FOR UPDATE on that row before installing, advancing or compacting state.
pub(super) async fn capture(
    tx: &Transaction<'_>,
    volume: &SnapshotVolumeContext,
    snapshot: &SnapshotId,
    head: i64,
    checkpoint_version: i64,
    checkpoint: ServingCheckpoint,
) -> MetaResult<Option<Pin>> {
    let expanded: bool = tx
        .query_one("SELECT to_regclass('byos_v1_state') IS NOT NULL", &[])
        .await
        .map_err(|_| invalid())?
        .get(0);
    if !expanded
        || tx
            .query_opt(
                "SELECT 1 FROM byos_v1_state WHERE vol=$1 FOR SHARE",
                &[&volume.volume_id],
            )
            .await
            .map_err(|_| invalid())?
            .is_none()
    {
        return Ok(None);
    }
    let uuid = uuid::Uuid::parse_str(&volume.volume_uuid)
        .map_err(|_| invalid())?
        .into_bytes();
    let image = super::super::byos::load(
        tx,
        volume.volume_id,
        uuid,
        head.try_into().map_err(|_| invalid())?,
        false,
    )
    .await
    .and_then(|s| s.current())
    .map_err(|_| invalid())?;
    let cut = Cut {
        volume: uuid,
        snapshot: snapshot.clone(),
        head,
        revision: image.cut.revision,
    };
    let manifest = Manifest::capture(cut, image.snapshot_roots()).map_err(|_| invalid())?;
    let manifest = if manifest.roots().is_empty() {
        manifest
    } else {
        let rows = tx
            .query(
                sql::SELECT_SNAPSHOT_EVENT_ROWS,
                &[
                    &volume.volume_id,
                    &checkpoint_version,
                    &head,
                    &None::<i64>,
                    &None::<i64>,
                ],
            )
            .await
            .map_err(|_| invalid())?;
        tokio::task::spawn_blocking(move || {
            let db = RedbMetaEngine::open_private_replica(&std::env::temp_dir())
                .map_err(|_| invalid())?;
            replay_namespace(&db, &checkpoint, checkpoint_version, head, rows)
                .map_err(|_| invalid())?;
            validate_slots(&db, &manifest)?;
            Ok::<_, MetaError>(manifest)
        })
        .await
        .map_err(|_| invalid())??
    };
    let bytes = manifest.encode().map_err(|_| invalid())?;
    Ok(Some(Pin {
        volume: uuid,
        revision: manifest.cut().revision.try_into().map_err(|_| invalid())?,
        proof: Sha256::digest(&bytes).into(),
        bytes,
    }))
}

pub(crate) async fn read(
    client: &impl GenericClient,
    vol: i64,
    id: &str,
) -> MetaResult<SnapshotRootSource> {
    // Probe both sides so a partial extension cannot silently become legacy.
    let columns: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_attribute
             WHERE NOT attisdropped AND (
                (attrelid='snapshot_catalog'::regclass AND attname IN ('root_revision','root_volume','root_proof'))
                OR (attrelid='snapshot_source_checkpoints'::regclass AND attname='root_manifest'))",
            &[],
        )
        .await
        .map_err(|_| snapshot_control_error("inspect snapshot root schema"))?
        .get(0);
    match columns {
        0 => return Ok(SnapshotRootSource::Legacy),
        4 => {}
        _ => return Err(invalid()),
    }
    let row = client
        .query_opt(
            "SELECT c.cut_version,c.root_revision,c.root_volume,c.root_proof,s.root_manifest
             FROM snapshot_catalog c JOIN snapshot_source_checkpoints s
               ON (c.vol,c.id,c.cut_version)=(s.vol,s.snapshot_id,s.cut_version)
             WHERE c.vol=$1 AND c.id=$2 AND c.lifecycle <> 'deleted'",
            &[&vol, &id],
        )
        .await
        .map_err(|_| snapshot_control_error("load snapshot root source"))?
        .ok_or_else(invalid)?;
    let revision: Option<i64> = row.get(1);
    let volume: Option<&[u8]> = row.get(2);
    let proof: Option<&[u8]> = row.get(3);
    let bytes: Option<&[u8]> = row.get(4);
    match (revision, volume, proof, bytes) {
        (None, None, None, None) => Ok(SnapshotRootSource::Legacy),
        (Some(revision), Some(volume), Some(proof), Some(bytes)) => {
            let cut = Cut {
                volume: volume.try_into().map_err(|_| invalid())?,
                snapshot: SnapshotId::parse(id).map_err(|_| invalid())?,
                head: row.get(0),
                revision: revision.try_into().map_err(|_| invalid())?,
            };
            let proof = SnapshotSha256::from_bytes(proof.try_into().map_err(|_| invalid())?);
            Manifest::decode(bytes, &cut, proof).map_err(|_| invalid())?;
            Ok(SnapshotRootSource::Required {
                cut,
                proof,
                bytes: bytes.into(),
            })
        }
        _ => Err(invalid()),
    }
}

// Match the snapshot worker's namespace checks at registration, including
// the synthetic VFS name which is absent from the serving checkpoint.
fn validate_slots(db: &RedbMetaEngine, manifest: &Manifest) -> MetaResult<()> {
    use crate::{MetaNamespace, schema::FileType};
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

// Source checkpoints can be gone by the time this projection is read.
// Inspect column names separately so an unexpanded database remains readable.
pub(crate) async fn catalog(
    client: &impl GenericClient,
    vol: i64,
    id: &SnapshotId,
) -> MetaResult<crate::snapshot_ports::SnapshotCatalogRoots> {
    use crate::snapshot_ports::SnapshotCatalogRoots;
    let columns: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_attribute WHERE NOT attisdropped AND (
         (attrelid='snapshot_catalog'::regclass AND attname IN
          ('root_revision','root_volume','root_proof','root_request'))
         OR (attrelid='snapshot_source_checkpoints'::regclass AND attname='root_manifest'))",
            &[],
        )
        .await
        .map_err(|_| snapshot_control_error("inspect snapshot catalog schema"))?
        .get(0);
    let query = match columns {
        0 => "SELECT 1 FROM snapshot_catalog WHERE vol=$1 AND id=$2",
        5 => {
            "SELECT c.cut_version,c.root_revision,c.root_volume,c.root_proof,c.root_request,v.uuid
              FROM snapshot_catalog c JOIN volumes v ON c.vol=v.vol WHERE c.vol=$1 AND c.id=$2"
        }
        _ => return Err(invalid()),
    };
    let row = client
        .query_opt(query, &[&vol, &id.as_str()])
        .await
        .map_err(|_| snapshot_control_error("read snapshot catalog roots"))?
        .ok_or_else(invalid)?;
    if columns == 0 {
        return Ok(SnapshotCatalogRoots::Legacy);
    }
    let revision: Option<i64> = row.try_get(1).map_err(|_| invalid())?;
    let volume: Option<&[u8]> = row.try_get(2).map_err(|_| invalid())?;
    let proof: Option<&[u8]> = row.try_get(3).map_err(|_| invalid())?;
    let request: Option<&[u8]> = row.try_get(4).map_err(|_| invalid())?;
    match (revision, volume, proof) {
        (None, None, None) if request.is_none() => Ok(SnapshotCatalogRoots::Legacy),
        (Some(revision), Some(volume), Some(proof)) => {
            let uuid = uuid::Uuid::parse_str(row.try_get(5).map_err(|_| invalid())?)
                .map_err(|_| invalid())?;
            let head: i64 = row.try_get(0).map_err(|_| invalid())?;
            if uuid.is_nil()
                || volume != uuid.as_bytes()
                || head < 0
                || request.is_some_and(|key| key.len() != 16)
            {
                return Err(invalid());
            }
            Ok(SnapshotCatalogRoots::Required {
                cut: Cut {
                    volume: uuid.into_bytes(),
                    snapshot: id.clone(),
                    head,
                    revision: revision.try_into().map_err(|_| invalid())?,
                },
                proof: SnapshotSha256::from_bytes(proof.try_into().map_err(|_| invalid())?),
            })
        }
        _ => Err(invalid()),
    }
}
