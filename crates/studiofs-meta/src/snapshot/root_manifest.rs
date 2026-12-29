use super::{SnapshotId, SnapshotSha256};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Identity supplied by the snapshot registration transaction.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Cut {
    /// Volume UUID bytes.
    pub volume: [u8; 16],
    /// Allocated snapshot ID.
    pub snapshot: SnapshotId,
    /// Published ordinary metadata version.
    pub head: i64,
    /// BYOS revision sampled with the ordinary version.
    pub revision: u64,
}

/// One captured slot. No provider state is represented.
#[derive(Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Root {
    /// Canonical parent inode at the cut.
    pub parent: u64,
    /// Raw directory component.
    pub name: Vec<u8>,
    /// Attachment UUID bytes.
    pub attachment: [u8; 16],
    /// Dedicated root UUID bytes.
    pub root: [u8; 16],
    /// Volume-wide attachment generation.
    pub generation: u64,
}

/// A rejected root manifest. Never includes input bytes.
#[derive(Debug, Error)]
#[error("invalid snapshot root manifest")]
pub struct InvalidManifest;

// Match the publish batch budgets in redis_engine/wire_bytes.rs without
// making the snapshot format depend on an optional transport feature.
const MAX_ROOTS: usize = 4096;
const MAX_BYTES: usize = 4 * 1024 * 1024;

/// Trusted source metadata, supplied independently of the artifact.
#[derive(Clone, Copy)]
pub enum ArtifactRoots<'a> {
    /// The source predates manifest capture.
    Legacy,
    /// A manifest is mandatory, including when its root set is empty.
    Required {
        /// Registration identity pinned by the source.
        cut: &'a Cut,
        /// Digest pinned by the source.
        proof: SnapshotSha256,
    },
}

/// Validated, immutable snapshot-only projection.
#[derive(PartialEq, Eq)]
pub struct Manifest {
    cut: Cut,
    roots: Vec<Root>,
}

impl Manifest {
    /// Freeze a complete projection supplied by the registration transaction.
    /// The caller must verify parent membership and ordinary namespace conflicts at this cut.
    ///
    /// # Errors
    /// Rejects invalid cuts, malformed slots and reused identities or generations.
    pub fn capture(cut: Cut, mut roots: Vec<Root>) -> Result<Self, InvalidManifest> {
        use std::collections::BTreeSet;
        if roots.len() > MAX_ROOTS || cut.volume == [0; 16] || cut.head < 0 {
            return Err(InvalidManifest);
        }
        let mut ids = BTreeSet::new();
        let mut generations = BTreeSet::new();
        for r in &roots {
            if r.parent == 0
                || r.name.len() > 255
                || matches!(r.name.as_slice(), b"" | b"." | b"..")
                || r.name.iter().any(|c| matches!(c, 0 | b'/' | b'\\'))
                || r.generation == 0
                || r.generation > cut.revision
                || !generations.insert(r.generation)
                || [r.attachment, r.root]
                    .into_iter()
                    .any(|id| id == [0; 16] || !ids.insert(id))
            {
                return Err(InvalidManifest);
            }
        }
        roots.sort_unstable_by(|a, b| (a.parent, &a.name).cmp(&(b.parent, &b.name)));
        if roots
            .windows(2)
            .any(|pair| pair[0].parent == pair[1].parent && pair[0].name == pair[1].name)
        {
            return Err(InvalidManifest);
        }
        Ok(Self { cut, roots })
    }

    /// Captured roots in canonical slot order.
    pub fn roots(&self) -> &[Root] {
        &self.roots
    }

    /// The immutable registration identity.
    pub fn cut(&self) -> &Cut {
        &self.cut
    }

    /// Encode version 1 in canonical order.
    ///
    /// # Errors
    /// Returns an error if the manifest cannot be serialized.
    pub fn encode(&self) -> Result<Vec<u8>, InvalidManifest> {
        postcard::to_stdvec(&(Self::VERSION, &self.cut, &self.roots)).map_err(|_| InvalidManifest)
    }

    const VERSION: u8 = 1;

    /// Verify the independently pinned proof and cut before exposing roots.
    ///
    /// # Errors
    /// Rejects unsupported, malformed, noncanonical or mismatched manifests.
    pub fn decode(
        bytes: &[u8],
        expected: &Cut,
        proof: SnapshotSha256,
    ) -> Result<Self, InvalidManifest> {
        if bytes.len() > MAX_BYTES
            || SnapshotSha256::from_bytes(Sha256::digest(bytes).into()) != proof
        {
            return Err(InvalidManifest);
        }
        let manifest = Self::decode_canonical(bytes)?;
        if manifest.cut() != expected {
            return Err(InvalidManifest);
        }
        Ok(manifest)
    }

    // For structural comparison only. A mount must also verify the source proof.
    pub(crate) fn decode_canonical(bytes: &[u8]) -> Result<Self, InvalidManifest> {
        if bytes.len() > MAX_BYTES || bytes.first() != Some(&Self::VERSION) {
            return Err(InvalidManifest);
        }
        // Borrow the header and inspect the sequence length before allocating
        // the owned SnapshotId or a root vector from untrusted artifact bytes.
        type Header<'a> = (u8, [u8; 16], &'a str, i64, u64, usize);
        let ((_, _, id, _, _, count), _) =
            postcard::take_from_bytes::<Header<'_>>(bytes).map_err(|_| InvalidManifest)?;
        // 255-byte volume name, separator, 24-byte timestamp and optional u64 suffix.
        if id.len() > 255 + 1 + 24 + 1 + 20 || count > MAX_ROOTS {
            return Err(InvalidManifest);
        }
        let (_, cut, roots): (u8, Cut, Vec<Root>) =
            postcard::from_bytes(bytes).map_err(|_| InvalidManifest)?;
        let manifest = Self::capture(cut, roots)?;
        if manifest.encode()? != bytes {
            return Err(InvalidManifest);
        }
        Ok(manifest)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cut() -> Cut {
        Cut {
            volume: [1; 16],
            snapshot: SnapshotId::parse("vol.2026-12-29T00-00-00.000Z").unwrap(),
            head: 9,
            revision: 3,
        }
    }

    fn root(n: u8) -> Root {
        Root {
            parent: 1,
            name: vec![b'a' + n],
            attachment: [n + 2; 16],
            root: [n + 5; 16],
            generation: n.into(),
        }
    }

    fn proof(bytes: &[u8]) -> SnapshotSha256 {
        SnapshotSha256::from_bytes(Sha256::digest(bytes).into())
    }

    #[test]
    fn same_head_distinguishes_detach_and_replacement() {
        let mut replacement = root(2);
        replacement.name = root(1).name;
        for (revision, roots) in [(1, vec![root(1)]), (2, vec![]), (3, vec![replacement])] {
            let expected = Cut { revision, ..cut() };
            let bytes = Manifest::capture(expected.clone(), roots.clone())
                .unwrap()
                .encode()
                .unwrap();
            let decoded = Manifest::decode(&bytes, &expected, proof(&bytes)).unwrap();
            assert!(decoded.roots() == roots);
            assert!(decoded.cut() == &expected);
            assert!(
                Manifest::decode(
                    &bytes,
                    &Cut {
                        revision: revision + 1,
                        ..cut()
                    },
                    proof(&bytes)
                )
                .is_err()
            );
        }
    }

    #[test]
    fn canonical_order_and_strict_wire() {
        let bytes = Manifest::capture(cut(), vec![root(2), root(1)])
            .unwrap()
            .encode()
            .unwrap();
        assert_eq!(
            bytes,
            Manifest::capture(cut(), vec![root(1), root(2)])
                .unwrap()
                .encode()
                .unwrap()
        );
        let mut unknown = bytes.clone();
        unknown[0] = 2;
        let reversed = postcard::to_stdvec(&(1u8, cut(), vec![root(2), root(1)])).unwrap();
        let duplicate = postcard::to_stdvec(&(1u8, cut(), vec![root(1), root(1)])).unwrap();
        for bad in [
            unknown,
            reversed,
            duplicate,
            bytes[..bytes.len() - 1].to_vec(),
            [bytes.as_slice(), &[0]].concat(),
            vec![],
        ] {
            assert!(Manifest::decode(&bad, &cut(), proof(&bad)).is_err());
        }
    }

    #[test]
    fn rejects_identity_or_digest_substitution() {
        let bytes = Manifest::capture(cut(), vec![]).unwrap().encode().unwrap();
        assert!(Manifest::decode(&bytes, &cut(), proof(b"other")).is_err());
        for expected in [
            Cut {
                volume: [2; 16],
                ..cut()
            },
            Cut { head: 10, ..cut() },
            Cut {
                snapshot: SnapshotId::parse("vol.2026-12-29T00-00-00.000Z-2").unwrap(),
                ..cut()
            },
        ] {
            assert!(Manifest::decode(&bytes, &expected, proof(&bytes)).is_err());
        }
    }

    #[test]
    fn invalid_slots_and_identities_are_rejected() {
        for name in [
            vec![],
            b".".to_vec(),
            b"..".to_vec(),
            vec![0],
            vec![b'/'],
            vec![92],
            vec![1; 256],
        ] {
            assert!(Manifest::capture(cut(), vec![Root { name, ..root(1) }]).is_err());
        }
        for bad in [
            Root {
                parent: 0,
                ..root(2)
            },
            Root {
                name: root(1).name,
                ..root(2)
            },
            Root {
                attachment: root(1).root,
                ..root(2)
            },
            Root {
                root: [0; 16],
                ..root(2)
            },
            Root {
                root: root(2).attachment,
                ..root(2)
            },
            Root {
                generation: 1,
                ..root(2)
            },
            Root {
                generation: 0,
                ..root(2)
            },
            Root {
                generation: 4,
                ..root(2)
            },
        ] {
            assert!(Manifest::capture(cut(), vec![root(1), bad]).is_err());
        }
        for bad in [
            Cut {
                volume: [0; 16],
                ..cut()
            },
            Cut { head: -1, ..cut() },
        ] {
            assert!(Manifest::capture(bad, vec![]).is_err());
        }
    }

    #[test]
    fn version_one_wire_fixture() {
        // Independent of serde field order. Postcard zigzags the signed head.
        let mut bytes = vec![1];
        bytes.extend([1; 16]);
        bytes.push(28);
        bytes.extend(b"vol.2026-12-29T00-00-00.000Z");
        bytes.extend([18, 3, 1, 1, 1, b'b']);
        bytes.extend([3; 16]);
        bytes.extend([6; 16]);
        bytes.push(1);
        let manifest = Manifest::decode(&bytes, &cut(), proof(&bytes)).unwrap();
        assert!(manifest.roots() == [root(1)]);
        assert_eq!(manifest.encode().unwrap(), bytes);
    }
}
