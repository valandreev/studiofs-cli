//! Optional manual tier metadata. These records never authorize object movement.
use crate::types::{Ino, InodeAttr};
use crate::{MetaError, MetaEvent};
use serde::{Deserialize, Serialize};
use std::num::NonZeroU64;

// Shared allocators never grant namespace zero. Its last counter fits the
// baseline dump allocator checks without naming a real shared inode. Never
// emit inode zero: old clients invalidate it as a file and clear quota totals.
// Local or imported legacy collisions disable the optional tier capability.
pub(crate) const CONTROL_INO: Ino = crate::allocator_state::COUNTER_LIMIT - 1;
pub(crate) const PREFIX: &[u8] = b"system.studiofs.tier.";
pub(crate) fn reserved(ino: Ino, name: &[u8]) -> bool {
    ino == CONTROL_INO && name.starts_with(PREFIX)
}
pub(crate) fn key(ino: Ino) -> Vec<u8> {
    [PREFIX, ino.to_string().as_bytes()].concat()
}

/// Explicit policy. Absence of a record is distinct from a deliberate reset.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum TierChoice {
    /// No manual preference.
    Default,
    /// Protect against demotion.
    Hot,
    /// Reference the operator's mapping, never a URL or credentials.
    Cold(String),
}

/// Exact namespace binding to sample before a mutation.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum TierTarget {
    /// Shared mapping and coordination fence.
    Volume,
    /// Root directory default.
    Root,
    /// One exact dentry. Aliases resolve to the same inode policy.
    Entry {
        /// Parent directory.
        parent: Ino,
        /// Raw, case-sensitive name.
        name: Vec<u8>,
        /// Expected inode.
        ino: Ino,
    },
}
impl TierTarget {
    /// Bind a previously resolved name.
    pub fn entry(parent: Ino, name: &[u8], ino: Ino) -> Self {
        Self::Entry {
            parent,
            name: name.to_vec(),
            ino,
        }
    }
    pub(crate) fn ino(&self) -> Ino {
        match self {
            Self::Volume => 0,
            Self::Root => crate::types::ROOT_INO,
            Self::Entry { ino, .. } => *ino,
        }
    }
}

/// A single conditional metadata change.
#[derive(Debug)]
pub enum TierChange {
    /// Replace or disable the volume's manual mapping.
    Configure(Option<String>),
    /// Store an inactive soft target in encoded bytes, or clear it.
    HotQuota(Option<NonZeroU64>),
    /// Rotate the coordination token. This is not a lease or an election.
    Claim,
    /// Directly assign or reset an inode.
    Set(TierChoice),
    /// Apply to a descendant only if it is not explicitly protected.
    Recursive(TierChoice),
}

/// Receipt for this mutation only. Never adopt a token from a later read.
pub struct TierCommit {
    /// Committed per-target revision.
    pub revision: u64,
    /// Present only when this operation claimed the coordination fence.
    pub claimed: Option<uuid::Uuid>,
}

/// Failures specific to the optional policy port.
#[derive(Debug, thiserror::Error)]
pub enum TierError {
    /// Scope, revision or publication changed.
    #[error("tier snapshot is stale")]
    Stale,
    /// A recursive request must leave an explicit assignment intact.
    #[error("explicit tier selection is protected")]
    Protected,
    /// Missing capability, unsupported record or invalid selection.
    #[error("unsupported tier policy")]
    Unsupported,
    /// Ordinary storage or transport error.
    #[error(transparent)]
    Metadata(#[from] MetaError),
}

/// Local evidence for a single immutable generation and volume revision.
#[derive(Clone, PartialEq, Eq)]
pub struct TierSnapshot {
    pub(crate) target: TierTarget,
    pub(crate) uuid: String,
    pub(crate) attr: Option<InodeAttr>,
    pub(crate) head: u64,
    pub(crate) sequence: u64,
    pub(crate) volume: Record,
    pub(crate) inode: Record,
    pub(crate) published: bool,
    pub(crate) binding_published: bool,
}

impl TierSnapshot {
    /// Compare the selected inode, binding and policy after other batch commits.
    /// Never substitutes for comparing the complete fresh sample during CAS.
    pub fn same_subject(&self, other: &Self) -> bool {
        self.target == other.target
            && self.uuid == other.uuid
            && self.attr == other.attr
            && self.volume == other.volume
            && self.inode == other.inode
            && self.published == other.published
            && self.binding_published == other.binding_published
    }
    /// None also covers an older client's unclassified creation.
    pub fn choice(&self) -> Option<&TierChoice> {
        self.inode.choice.as_ref()
    }
    /// A recursive assignment may not replace an explicit choice.
    pub fn explicit(&self) -> bool {
        self.inode.explicit
    }
    /// Current selected mapping name.
    pub fn mapping(&self) -> Option<&str> {
        self.volume.mapping.as_deref()
    }
    /// Planning intent only. No write admission, worker or occupancy guarantee.
    pub fn hot_quota(&self) -> Option<NonZeroU64> {
        self.volume.hot_quota
    }
    /// Monotonic per-target revision.
    pub fn revision(&self) -> u64 {
        if self.target == TierTarget::Volume {
            self.volume.revision
        } else {
            self.inode.revision
        }
    }
    /// Monotonic volume revision for mapping and claim changes.
    pub fn volume_revision(&self) -> u64 {
        self.volume.revision
    }
    /// Latest coordination claim. A worker must keep its original token.
    pub(crate) fn fence(&self) -> Option<uuid::Uuid> {
        self.volume.fence.map(uuid::Uuid::from_bytes)
    }
    /// Whether this sample has a settled regular-file generation.
    pub fn published(&self) -> bool {
        self.published
    }
    /// Epoch to bind to any later reference resolution.
    pub fn published_epoch(&self) -> Option<u64> {
        self.attr
            .as_ref()
            .filter(|_| self.published)
            .map(|a| a.committed_content_epoch)
    }

    pub(crate) fn event(
        &self,
        change: TierChange,
        shared: bool,
    ) -> Result<(MetaEvent, TierCommit), TierError> {
        if shared && !self.binding_published {
            return Err(TierError::Stale);
        }
        let mut next = match (&self.target, change) {
            (TierTarget::Volume, TierChange::Configure(mapping)) => {
                if mapping.as_ref().is_some_and(|s| !valid_mapping(s)) {
                    return Err(TierError::Unsupported);
                }
                Record {
                    mapping,
                    hot_quota: self.hot_quota(),
                    ..Record::default()
                }
            }
            (TierTarget::Volume, TierChange::HotQuota(hot_quota)) => Record {
                hot_quota,
                fence: None,
                ..self.volume.clone()
            },
            (TierTarget::Volume, TierChange::Claim) if self.mapping().is_some() => Record {
                fence: Some(uuid::Uuid::new_v4().into_bytes()),
                ..self.volume.clone()
            },
            (TierTarget::Volume, _) => return Err(TierError::Unsupported),
            (_, change @ (TierChange::Set(_) | TierChange::Recursive(_))) => {
                let explicit = matches!(change, TierChange::Set(_));
                if !explicit && self.explicit() {
                    return Err(TierError::Protected);
                }
                let (TierChange::Set(choice) | TierChange::Recursive(choice)) = change else {
                    unreachable!()
                };
                if let TierChoice::Cold(ref name) = choice
                    && self.mapping() != Some(name.as_str())
                {
                    return Err(TierError::Unsupported);
                }
                Record {
                    explicit: explicit && choice != TierChoice::Default,
                    choice: Some(choice),
                    ..Record::default()
                }
            }
            _ => return Err(TierError::Unsupported),
        };
        next.revision = self
            .revision()
            .checked_add(1)
            .ok_or(TierError::Unsupported)?;
        next.expected_head = shared.then_some(self.head);
        Ok((
            next.event(self.target.ino())?,
            TierCommit {
                revision: next.revision,
                claimed: next.fence.map(uuid::Uuid::from_bytes),
            },
        ))
    }
}

/// Validate an operator label without granting any provider capability.
pub fn valid_mapping(name: &str) -> bool {
    (1..=64).contains(&name.len())
        && name
            .bytes()
            .all(|c| c.is_ascii_alphanumeric() || b"._-".contains(&c))
}

#[derive(Default, Clone, Serialize, Deserialize, PartialEq, Eq)]
pub(crate) struct Record {
    pub(crate) revision: u64,
    pub(crate) choice: Option<TierChoice>,
    pub(crate) explicit: bool,
    mapping: Option<String>,
    fence: Option<[u8; 16]>,
    expected_head: Option<u64>,
    // Keep the v1 postcard body byte-compatible. Only configured volumes
    // use a v2 envelope with a nonzero little-endian byte count.
    #[serde(skip)]
    hot_quota: Option<NonZeroU64>,
}
impl Record {
    pub(crate) fn inherited(&self) -> Self {
        Self {
            revision: 1,
            choice: self.choice.clone(),
            ..Self::default()
        }
    }
    pub(crate) fn decode(bytes: &[u8], volume: bool) -> Result<Self, TierError> {
        let (hot_quota, body) = match bytes {
            [1, body @ ..] => (None, body),
            [2, rest @ ..] if volume => {
                let (raw, body) = rest
                    .split_first_chunk::<8>()
                    .ok_or(TierError::Unsupported)?;
                let target =
                    NonZeroU64::new(u64::from_le_bytes(*raw)).ok_or(TierError::Unsupported)?;
                (Some(target), body)
            }
            _ => return Err(TierError::Unsupported),
        };
        let (mut row, rest) =
            postcard::take_from_bytes::<Self>(body).map_err(|_| TierError::Unsupported)?;
        if !rest.is_empty()
            || row.revision == 0
            || volume != row.choice.is_none()
            || (volume && row.explicit)
            || (!volume && (row.mapping.is_some() || row.fence.is_some()))
            || row
                .mapping
                .as_ref()
                .is_some_and(|name| !valid_mapping(name))
            || matches!(&row.choice,Some(TierChoice::Cold(name)) if !valid_mapping(name))
        {
            return Err(TierError::Unsupported);
        }
        row.hot_quota = hot_quota;
        Ok(row)
    }
    pub(crate) fn event(&self, ino: Ino) -> Result<MetaEvent, TierError> {
        let mut value = match self.hot_quota {
            None => vec![1],
            Some(bytes) if ino == 0 => {
                let mut header = vec![2];
                header.extend(bytes.get().to_le_bytes());
                header
            }
            Some(_) => return Err(TierError::Unsupported),
        };
        value.extend(postcard::to_stdvec(self).map_err(|_| TierError::Unsupported)?);
        Ok(MetaEvent::SetXattr {
            ino: CONTROL_INO,
            name: key(ino),
            value,
            flags: 0,
        })
    }
}

/// Local lookup and explicit conditional control operations. No automatic worker.
pub trait TierPolicyStore: Send + Sync {
    /// Read local metadata without contacting a controller.
    fn sample(&self, target: TierTarget) -> Result<TierSnapshot, TierError>;
    /// Resolve visible published payload IDs for this exact local sample.
    /// Reject incomplete or over-budget graphs without returning a partial set.
    fn published_objects(
        &self,
        expected: &TierSnapshot,
        limit: usize,
    ) -> Result<Vec<u64>, TierError>;
    /// Reject a stale snapshot. Re-read after a transport error before retrying.
    fn compare_and_set(
        &self,
        expected: &TierSnapshot,
        change: TierChange,
    ) -> Result<TierCommit, TierError>;
    /// Recheck the complete sample and coordination token before using a generation.
    fn validate(&self, expected: &TierSnapshot, token: uuid::Uuid) -> Result<(), TierError>;
}

// Only direct, single-record policy changes have a head condition. Ordinary
// inheritance is already part of the creation journal. The condition travels
// with the event so an ambiguous Redis publication retains it on re-dispatch.
#[cfg(any(feature = "postgres", feature = "redis"))]
pub(crate) fn conditional_head(event: &MetaEvent) -> Option<u64> {
    let MetaEvent::SetXattr {
        ino, name, value, ..
    } = event
    else {
        return None;
    };
    if !reserved(*ino, name) {
        return None;
    }
    Record::decode(value, name == &key(0)).ok()?.expected_head
}

#[cfg(any(feature = "postgres", feature = "redis"))]
pub(crate) fn publication_head(
    request: &crate::shared_metadata::PublishEventBatchRequest,
) -> Option<u64> {
    let [batch] = request.batches.as_slice() else {
        return None;
    };
    let [row] = batch.events.as_slice() else {
        return None;
    };
    conditional_head(&row.event)
}
