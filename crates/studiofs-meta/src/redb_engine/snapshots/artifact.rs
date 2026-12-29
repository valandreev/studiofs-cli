use super::*;
use crate::snapshot::root_manifest::{ArtifactRoots, Manifest};
use redb::ReadableTableMetadata;

// The only row key is the artifact extension version. Absence of the entire
// table is the legacy representation. An empty table is corrupt.
const ROOTS: TableDefinition<u8, &[u8]> = TableDefinition::new("snapshot_roots");
const VERSION: u8 = 1;

fn invalid() -> MetaError {
    MetaError::Storage("invalid snapshot root artifact".into())
}

fn verify_volume(info: &FormatInfo, manifest: &Manifest) -> MetaResult<()> {
    if uuid::Uuid::parse_str(&info.uuid)
        .map_err(|_| invalid())?
        .into_bytes()
        != manifest.cut().volume
    {
        return Err(invalid());
    }
    Ok(())
}

impl RedbMetaEngine {
    /// Test a captured parent against the reconstructed directory alias map.
    ///
    /// # Errors
    /// Propagates storage failures instead of treating unreadable aliases as absent.
    pub fn snapshot_parent_is_alias(&self, parent: u64) -> MetaResult<bool> {
        let txn = self.begin_read_txn()?;
        match txn.open_table(DIRECTORY_ALIASES_TABLE) {
            Ok(table) => Ok(table.get(parent)?.is_some()),
            Err(redb::TableError::TableDoesNotExist(_)) => Ok(false),
            Err(error) => Err(MetaError::Storage(error.to_string())),
        }
    }

    /// Write a supplied immutable projection once on a private reconstruction.
    /// This does not consult the live namespace or generate a capture proof.
    ///
    /// # Errors
    /// Rejects an existing table, mismatched volume or storage failure.
    pub fn persist_snapshot_roots(&self, manifest: &Manifest) -> MetaResult<()> {
        use redb::TableHandle;
        let bytes = manifest.encode().map_err(|_| invalid())?;
        let txn = self.begin_immediate_write_txn()?;
        verify_volume(&Self::format_info_from_write_txn(&txn)?, manifest)?;
        if txn.list_tables()?.any(|t| t.name() == ROOTS.name()) {
            return Err(invalid());
        }
        txn.open_table(ROOTS)
            .map_err(|e| MetaError::Storage(e.to_string()))?
            .insert(VERSION, bytes.as_slice())?;
        txn.commit()
    }

    /// Verify a snapshot artifact against its independent source requirement.
    ///
    /// # Errors
    /// Rejects missing, unexpected, corrupt or substituted manifests.
    pub fn read_snapshot_roots(&self, expected: ArtifactRoots<'_>) -> MetaResult<Option<Manifest>> {
        self.snapshot_artifact_roots(Some(expected))
    }

    // Reconstruction compares two independently validated canonical values.
    // Only the public reader can return roots to a caller outside this engine.
    pub(in crate::redb_engine) fn snapshot_artifact_roots(
        &self,
        expected: Option<ArtifactRoots<'_>>,
    ) -> MetaResult<Option<Manifest>> {
        let txn = self.begin_read_txn()?;
        let table = match txn.open_table(ROOTS) {
            Ok(table) => table,
            Err(redb::TableError::TableDoesNotExist(_)) => {
                return if matches!(expected, Some(ArtifactRoots::Required { .. })) {
                    Err(invalid())
                } else {
                    Ok(None)
                };
            }
            Err(error) => return Err(MetaError::Storage(error.to_string())),
        };
        if table.len()? != 1 || matches!(expected, Some(ArtifactRoots::Legacy)) {
            return Err(invalid());
        }
        let row = table.get(VERSION)?.ok_or_else(invalid)?;
        let manifest = match expected {
            Some(ArtifactRoots::Required { cut, proof }) => {
                Manifest::decode(row.value(), cut, proof)
            }
            _ => Manifest::decode_canonical(row.value()),
        }
        .map_err(|_| invalid())?;
        verify_volume(&Self::read_format_info_from_read_txn(&txn)?, &manifest)?;
        Ok(Some(manifest))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::snapshot::root_manifest::{Cut, Root};
    use crate::snapshot::{SnapshotId, SnapshotSha256};
    use sha2::{Digest, Sha256};

    fn cut() -> Cut {
        Cut {
            volume: [1; 16],
            snapshot: SnapshotId::parse("vol.2026-12-29T00-00-00.000Z").unwrap(),
            head: 9,
            revision: 5000,
        }
    }

    fn root(n: u64) -> Root {
        Root {
            parent: n,
            name: b"external".to_vec(),
            attachment: u128::from(n).to_be_bytes(),
            root: u128::from(n + 10000).to_be_bytes(),
            generation: n,
        }
    }

    fn proof(bytes: &[u8]) -> SnapshotSha256 {
        SnapshotSha256::from_bytes(Sha256::digest(bytes).into())
    }

    fn raw(db: &RedbMetaEngine, version: u8, bytes: &[u8]) {
        let txn = db.begin_write_txn().unwrap();
        txn.open_table(ROOTS)
            .unwrap()
            .insert(version, bytes)
            .unwrap();
        txn.commit().unwrap();
    }

    fn pair() -> (tempfile::TempDir, RedbMetaEngine, RedbMetaEngine) {
        let dir = studiofs_test_support::workspace_target_tempdir("snapshot-roots-");
        let a = RedbMetaEngine::open(dir.path().join("a")).unwrap();
        let mut info = crate::redb_engine::test_support::test_format_info("vol");
        info.uuid = uuid::Uuid::from_bytes(cut().volume).to_string();
        a.set_format_info(&info).unwrap();
        let b = RedbMetaEngine::open(dir.path().join("b")).unwrap();
        b.set_format_info(&info).unwrap();
        (dir, a, b)
    }

    #[test]
    fn snapshot_roots_count_bound() {
        let roots: Vec<_> = (1..=4097).map(root).collect();
        let bytes = postcard::to_stdvec(&(1u8, cut(), &roots)).unwrap();
        assert!(Manifest::decode(&bytes, &cut(), proof(&bytes)).is_err());
        assert!(Manifest::capture(cut(), roots).is_err());
        let max = Manifest::capture(cut(), (1..=4096).map(root).collect())
            .unwrap()
            .encode()
            .unwrap();
        assert_eq!(
            Manifest::decode(&max, &cut(), proof(&max))
                .unwrap()
                .roots()
                .len(),
            4096
        );
    }

    #[test]
    fn snapshot_roots_reconstruction_compares_manifest() {
        let (_dir, a, b) = pair();
        assert!(a.matches_snapshot_reconstruction(&b).unwrap());
        let bytes = Manifest::capture(cut(), vec![]).unwrap().encode().unwrap();
        raw(&a, 1, &bytes);
        assert!(!a.matches_snapshot_reconstruction(&b).unwrap());
        raw(
            &b,
            1,
            &Manifest::capture(cut(), vec![root(1)])
                .unwrap()
                .encode()
                .unwrap(),
        );
        assert!(!a.matches_snapshot_reconstruction(&b).unwrap());
    }

    #[test]
    fn snapshot_roots_reject_invalid_storage() {
        let (_dir, empty, legacy) = pair();
        let txn = empty.begin_write_txn().unwrap();
        txn.open_table(ROOTS).unwrap();
        txn.commit().unwrap();
        assert!(empty.read_snapshot_roots(ArtifactRoots::Legacy).is_err());
        assert!(empty.matches_snapshot_reconstruction(&legacy).is_err());
        for (version, bytes) in [(2, vec![1]), (1, vec![]), (1, vec![1; 4 * 1024 * 1024 + 1])] {
            let (_dir, a, b) = pair();
            raw(&a, version, &bytes);
            raw(&b, version, &bytes);
            assert!(a.matches_snapshot_reconstruction(&b).is_err());
        }
    }

    #[test]
    fn snapshot_roots_required_and_legacy() {
        let (dir, a, b) = pair();
        let cut = cut();
        let empty = Manifest::capture(cut.clone(), vec![]).unwrap();
        let expected = ArtifactRoots::Required {
            cut: &cut,
            proof: proof(&empty.encode().unwrap()),
        };
        assert!(
            a.read_snapshot_roots(ArtifactRoots::Legacy)
                .unwrap()
                .is_none()
        );
        assert!(a.read_snapshot_roots(expected).is_err());
        a.persist_snapshot_roots(&empty).unwrap();
        assert!(a.read_snapshot_roots(ArtifactRoots::Legacy).is_err());
        assert!(
            a.persist_snapshot_roots(&Manifest::capture(cut.clone(), vec![root(1)]).unwrap())
                .is_err()
        );
        b.persist_snapshot_roots(&empty).unwrap();
        drop(a);
        let reopened = RedbMetaEngine::open_read_only(dir.path().join("a")).unwrap();
        assert!(
            reopened
                .read_snapshot_roots(expected)
                .unwrap()
                .unwrap()
                .roots()
                .is_empty()
        );
        assert!(reopened.matches_snapshot_reconstruction(&b).unwrap());
        assert!(
            reopened
                .read_snapshot_roots(ArtifactRoots::Required {
                    cut: &cut,
                    proof: proof(b"other")
                })
                .is_err()
        );
        let stale = Cut {
            revision: 1,
            ..cut.clone()
        };
        assert!(
            reopened
                .read_snapshot_roots(ArtifactRoots::Required {
                    cut: &stale,
                    proof: proof(&empty.encode().unwrap())
                })
                .is_err()
        );
    }

    #[test]
    fn snapshot_roots_volume_and_table_shape() {
        let (_dir, a, b) = pair();
        let other = Manifest::capture(
            Cut {
                volume: [3; 16],
                ..cut()
            },
            vec![],
        )
        .unwrap();
        assert!(a.persist_snapshot_roots(&other).is_err());
        raw(&a, 1, &other.encode().unwrap());
        assert!(a.matches_snapshot_reconstruction(&b).is_err());
        let valid = Manifest::capture(cut(), vec![root(1)])
            .unwrap()
            .encode()
            .unwrap();
        raw(&b, 1, &valid);
        raw(&b, 2, &valid);
        assert!(
            b.read_snapshot_roots(ArtifactRoots::Required {
                cut: &cut(),
                proof: proof(&valid)
            })
            .is_err()
        );
    }

    #[test]
    fn snapshot_roots_compare_against_pinned_source() {
        let (dir, a, b) = pair();
        let cut = cut();
        let manifest = Manifest::capture(cut.clone(), vec![root(1)]).unwrap();
        let expected = ArtifactRoots::Required {
            cut: &cut,
            proof: proof(&manifest.encode().unwrap()),
        };
        assert!(
            a.matches_snapshot_reconstruction_for_source(&b, expected)
                .is_err()
        );
        a.persist_snapshot_roots(&manifest).unwrap();
        b.persist_snapshot_roots(&manifest).unwrap();
        drop(a);
        let reopened = RedbMetaEngine::open_read_only(dir.path().join("a")).unwrap();
        assert!(
            reopened
                .matches_snapshot_reconstruction_for_source(&b, expected)
                .unwrap()
        );
        assert!(
            reopened
                .read_snapshot_roots(expected)
                .unwrap()
                .unwrap()
                .roots()
                == [root(1)]
        );
        assert!(
            reopened
                .matches_snapshot_reconstruction_for_source(&b, ArtifactRoots::Legacy)
                .is_err()
        );
    }
}
