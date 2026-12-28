//! Optional manual tier metadata. These records never authorize object movement.
mod index;
mod observations;
pub(crate) mod tail;
pub use observations::{TierObservation, TierObservations};
mod intent;
use crate::types::{Ino, InodeAttr};
use crate::{MetaError, MetaEvent};
pub use index::{IndexedKey, TierIndex};
pub(crate) use index::{decode_journal, journal_key};
pub use intent::{TierIntent, TierOperation};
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
    /// Operator attestation of RustFS 1.1.0 and exclusive tag authority.
    RustFs(String, String, String),
    /// Store an inactive soft target in encoded bytes, or clear it.
    HotQuota(Option<NonZeroU64>),
    /// Rotate the coordination token. This is not a lease or an election.
    Claim,
    /// Persist before provider dispatch. Requires the exact sampled owner's head.
    Begin(uuid::Uuid, Box<TierIntent>),
    /// Advance or retire a reconciled operation under the current claim.
    Reconcile(uuid::Uuid, [u8; 16], Option<TierOperation>),
    /// Account a verified terminal observation and retire the matching slot.
    Settle(uuid::Uuid, [u8; 16], bool),
    /// Reopen a settled selection to compensate a late protection.
    Reprotect(uuid::Uuid, [u8; 16]),
    /// Persist a verified outcome or an unresolved withdrawal before slot retirement.
    Journal(uuid::Uuid, [u8; 16]),
    /// Release only after reading back the exact per-object journal entry.
    Retire(uuid::Uuid, [u8; 16], bool),
    /// Recover a previously parked protection under a fresh fence.
    Resume(uuid::Uuid, Box<TierIntent>),
    /// Reserve against an exact settled receipt and optional old deadline.
    Recall(uuid::Uuid, Box<TierIntent>, u64),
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
    /// Settled provider operations. Always reobserve before taking credit.
    pub fn receipts(&self) -> &[TierIntent] {
        &self.volume.receipts
    }
    /// Continue a previously acknowledged over-band drain.
    pub fn draining(&self) -> bool {
        self.volume.draining
    }
    /// Controller version for dating background observations.
    pub fn cut(&self) -> u64 {
        self.head
    }
    /// Modification time for ranking published owners only.
    pub fn modified_ns(&self) -> Option<i64> {
        self.attr
            .as_ref()
            .filter(|_| self.published)
            .map(|a| a.mtime)
    }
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
    /// Explicit RustFS 1.1.0 exclusive tag, independent of symbolic mappings.
    pub fn rustfs_tag(&self) -> Option<&(String, String)> {
        self.volume.rustfs_tag.as_ref()
    }
    /// Only the attested mapping can authorize explicit cold placement.
    pub fn cold_requested(&self) -> bool {
        self.rustfs_tag().is_some()
            && matches!(self.choice(),Some(TierChoice::Cold(name)) if self.mapping()==Some(name.as_str()))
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

    pub(crate) fn changes_provider_binding(&self, change: &TierChange) -> bool {
        // A symbolic mapping can have receipts before the tag is stored.
        // Allow initial recovery and same-mapping attestation. The worker
        // still verifies each original binding digest before acting.
        let Some(current) = self.mapping() else {
            return false;
        };
        match change {
            TierChange::Configure(mapping) => {
                mapping.as_deref() != Some(current) || self.rustfs_tag().is_some()
            }
            TierChange::RustFs(mapping, k, v) => {
                mapping != current
                    || self
                        .rustfs_tag()
                        .is_some_and(|(key, value)| key != k || value != v)
            }
            _ => false,
        }
    }

    pub(crate) fn event(
        &self,
        change: TierChange,
        shared: bool,
    ) -> Result<(MetaEvent, TierCommit), TierError> {
        if shared && !self.binding_published {
            return Err(TierError::Stale);
        }
        if self.changes_provider_binding(&change)
            && (self.pending().is_some() || !self.receipts().is_empty())
        {
            return Err(TierError::Stale);
        }
        let claiming = matches!(change, TierChange::Claim);
        let mut next = match (&self.target, change) {
            (TierTarget::Volume, TierChange::RustFs(mapping, key, value)) => {
                if !valid_mapping(&mapping)
                    || !valid_mapping(&key)
                    || !valid_mapping(&value)
                    || matches!(mapping.as_str(), "STANDARD" | "REDUCED_REDUNDANCY")
                {
                    return Err(TierError::Unsupported);
                }
                Record {
                    mapping: Some(mapping),
                    rustfs_tag: Some((key, value)),
                    fence: None,
                    draining: false,
                    ..self.volume.clone()
                }
            }
            (TierTarget::Volume, TierChange::Configure(mapping)) => {
                if mapping.as_ref().is_some_and(|s| !valid_mapping(s)) {
                    return Err(TierError::Unsupported);
                }
                Record {
                    mapping,
                    receipts: self.volume.receipts.clone(),
                    pending: self.volume.pending.clone(),
                    hot_quota: self.hot_quota(),
                    ..Record::default()
                }
            }
            (TierTarget::Volume, TierChange::HotQuota(hot_quota)) => Record {
                hot_quota,
                draining: false,
                fence: None,
                ..self.volume.clone()
            },
            (TierTarget::Volume, TierChange::Claim)
                if self.mapping().is_some() || self.pending().is_some() =>
            {
                Record {
                    fence: Some(uuid::Uuid::new_v4().into_bytes()),
                    ..self.volume.clone()
                }
            }
            (TierTarget::Volume, TierChange::Begin(token, intent)) => {
                if !shared
                    || self.fence() != Some(token)
                    || self.pending().is_some()
                    || (self.hot_quota().is_none() && self.rustfs_tag().is_none())
                    || self.mapping().is_none()
                    || self
                        .receipts()
                        .iter()
                        .any(|r| r.object == intent.object || r.id == intent.id)
                    || intent.id == [0; 16]
                    || intent.ino <= crate::types::ROOT_INO
                    || intent.ino == CONTROL_INO
                    || intent.head != self.head
                    || !matches!(
                        intent.operation,
                        TierOperation::Select | TierOperation::Restore
                    )
                {
                    return Err(TierError::Stale);
                }
                Record {
                    pending: Some(*intent),
                    ..self.volume.clone()
                }
            }
            (TierTarget::Volume, TierChange::Reconcile(token, id, operation)) => {
                let mut pending = self.pending().cloned().ok_or(TierError::Stale)?;
                if !shared || self.fence() != Some(token) || pending.id != id {
                    return Err(TierError::Stale);
                }
                if let Some(next) = operation {
                    if !matches!(
                        (pending.operation, next),
                        (TierOperation::Select, TierOperation::Protect)
                            | (TierOperation::Protect, TierOperation::Restore)
                    ) {
                        return Err(TierError::Unsupported);
                    }
                    pending.operation = next;
                }
                Record {
                    pending: operation.map(|_| pending),
                    ..self.volume.clone()
                }
            }
            (TierTarget::Volume, TierChange::Journal(token, id)) => {
                let p = self
                    .pending()
                    .filter(|p| shared && self.fence() == Some(token) && p.id == id)
                    .ok_or(TierError::Stale)?;
                let value =
                    postcard::to_stdvec(&(self.head, p)).map_err(|_| TierError::Unsupported)?;
                return Ok((
                    MetaEvent::SetXattr {
                        ino: CONTROL_INO,
                        name: journal_key(p.object),
                        value,
                        flags: 0,
                    },
                    TierCommit {
                        revision: self.revision(),
                        claimed: None,
                    },
                ));
            }
            (TierTarget::Volume, TierChange::Retire(token, id, draining)) => {
                let item = self
                    .pending()
                    .filter(|p| shared && self.fence() == Some(token) && p.id == id)
                    .ok_or(TierError::Stale)?;
                Record {
                    pending: None,
                    draining: draining && item.operation == TierOperation::Select,
                    ..self.volume.clone()
                }
            }
            (TierTarget::Volume, TierChange::Recall(token, mut item, previous)) => {
                if !shared
                    || self.fence() != Some(token)
                    || self.pending().is_some()
                    || self.mapping().is_none()
                    || (self.hot_quota().is_none() && self.rustfs_tag().is_none())
                    || item.operation == TierOperation::Protect
                    || (previous == 0) != (item.operation == TierOperation::Select)
                {
                    return Err(TierError::Stale);
                }
                let mut next = self.volume.clone();
                next.receipts.retain(|r| r != item.as_ref());
                item.operation = TierOperation::Recall {
                    previous,
                    selected: item.operation.selected(),
                };
                next.pending = Some(*item);
                next.draining = false;
                next
            }
            (TierTarget::Volume, TierChange::Resume(token, mut item)) => {
                if !shared
                    || self.fence() != Some(token)
                    || self.pending().is_some()
                    || !(item.operation.selected() || item.operation == TierOperation::Protect)
                {
                    return Err(TierError::Stale);
                }
                item.operation = item.operation.protected();
                Record {
                    pending: Some(*item),
                    draining: false,
                    ..self.volume.clone()
                }
            }
            (TierTarget::Volume, TierChange::Settle(token, id, draining)) => {
                let pending = self
                    .pending()
                    .filter(|p| p.id == id && p.operation != TierOperation::Protect)
                    .ok_or(TierError::Stale)?;
                if !shared
                    || self.fence() != Some(token)
                    || self.receipts().len() >= 32
                    || self.receipts().iter().any(|r| r.object == pending.object)
                {
                    return Err(TierError::Stale);
                }
                let mut next = self.volume.clone();
                next.receipts.push(pending.clone());
                next.pending = None;
                next.draining = draining && pending.operation == TierOperation::Select;
                next
            }
            (TierTarget::Volume, TierChange::Reprotect(token, id)) => {
                if !shared || self.fence() != Some(token) || self.pending().is_some() {
                    return Err(TierError::Stale);
                }
                let mut next = self.volume.clone();
                let index = next
                    .receipts
                    .iter()
                    .position(|r| r.id == id && r.operation.selected())
                    .ok_or(TierError::Stale)?;
                let mut item = next.receipts.remove(index);
                item.operation = item.operation.protected();
                next.pending = Some(item);
                next.draining = false;
                next
            }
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
                claimed: next.fence.filter(|_| claiming).map(uuid::Uuid::from_bytes),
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
    #[serde(skip)]
    pub(crate) rustfs_tag: Option<(String, String)>,
    fence: Option<[u8; 16]>,
    expected_head: Option<u64>,
    #[serde(skip)]
    pending: Option<TierIntent>,
    #[serde(skip)]
    receipts: Vec<TierIntent>,
    #[serde(skip)]
    draining: bool,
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
        let (tag, bytes) = match bytes {
            [5, rest @ ..] if volume && rest.len() <= 8448 => {
                let ((key, value), body) = postcard::take_from_bytes::<(String, String)>(rest)
                    .map_err(|_| TierError::Unsupported)?;
                if !valid_mapping(&key) || !valid_mapping(&value) {
                    return Err(TierError::Unsupported);
                }
                (Some((key, value)), body)
            }
            _ => (None, bytes),
        };
        let ((receipts, draining), bytes) = match bytes {
            [4, rest @ ..] if volume && rest.len() <= 8192 => {
                let (ledger, body) = postcard::take_from_bytes::<(Vec<TierIntent>, bool)>(rest)
                    .map_err(|_| TierError::Unsupported)?;
                if ledger.0.is_empty()
                    || ledger.0.len() > 32
                    || ledger.0.iter().enumerate().any(|(i, r)| {
                        r.id == [0; 16]
                            || r.ino <= crate::types::ROOT_INO
                            || r.ino == CONTROL_INO
                            || r.operation == TierOperation::Protect
                            || ledger.0[..i]
                                .iter()
                                .any(|other| other.object == r.object || other.id == r.id)
                    })
                {
                    return Err(TierError::Unsupported);
                }
                (ledger, body)
            }
            _ => ((Vec::new(), false), bytes),
        };
        let (pending, bytes) = match bytes {
            [3, rest @ ..] if volume => {
                let (intent, body) = postcard::take_from_bytes::<TierIntent>(rest)
                    .map_err(|_| TierError::Unsupported)?;
                if intent.id == [0; 16]
                    || intent.ino <= crate::types::ROOT_INO
                    || intent.ino == CONTROL_INO
                {
                    return Err(TierError::Unsupported);
                }
                (Some(intent), body)
            }
            _ => (None, bytes),
        };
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
        if tag.is_some() && row.mapping.is_none() {
            return Err(TierError::Unsupported);
        }
        row.rustfs_tag = tag;
        row.hot_quota = hot_quota;
        row.pending = pending;
        row.receipts = receipts;
        row.draining = draining;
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
        if let Some(intent) = &self.pending {
            let mut header = vec![3];
            header.extend(postcard::to_stdvec(intent).map_err(|_| TierError::Unsupported)?);
            header.extend(value);
            value = header;
        }
        if !self.receipts.is_empty() {
            let mut header = vec![4];
            header.extend(
                postcard::to_stdvec(&(&self.receipts, self.draining))
                    .map_err(|_| TierError::Unsupported)?,
            );
            header.extend(value);
            value = header;
        }
        if let Some(tag) = &self.rustfs_tag {
            let mut header = vec![5];
            header.extend(postcard::to_stdvec(tag).map_err(|_| TierError::Unsupported)?);
            header.extend(value);
            value = header;
        }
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
    /// Local read-only discovery. Never probe the controller on idle mounts.
    fn configured(&self) -> Result<bool, TierError> {
        Ok(false)
    }
    /// Begin one private disk-backed scan. A new lease always starts over.
    fn start_index(
        &self,
        _volume: &TierSnapshot,
        _token: uuid::Uuid,
    ) -> Result<TierIndex, TierError> {
        Err(TierError::Unsupported)
    }
    /// Add one bounded page. True means all reference and receipt pages are in.
    fn index_page(&self, _scan: &mut TierIndex) -> Result<bool, TierError> {
        Err(TierError::Unsupported)
    }
    /// Verify one bounded, contiguous publication tail. Return every new
    /// published ID for reservation. Any unsupported mutation invalidates it.
    fn publication_tail(
        &self,
        _index: &mut TierIndex,
        _current: &TierSnapshot,
    ) -> Result<Vec<u64>, TierError> {
        Err(TierError::Stale)
    }
    /// Local preference hint for ranking only. Always recheck before dispatch.
    fn preference(&self, _ino: u64) -> Result<Option<TierChoice>, TierError> {
        Ok(None)
    }
    /// Read-only published modification time for ranking.
    fn base_mtime(&self, _ino: u64) -> Result<Option<i64>, TierError> {
        Err(TierError::Unsupported)
    }
    /// Resolve a potential sole owner against the current published names.
    fn binding(&self, _ino: u64) -> Result<Option<TierTarget>, TierError> {
        Err(TierError::Unsupported)
    }
    /// Recheck exclusive current ownership, policy and retained protection.
    fn qualify(
        &self,
        _owner: &TierSnapshot,
        _token: uuid::Uuid,
        _object: u64,
    ) -> Result<(), TierError> {
        Err(TierError::Unsupported)
    }
    /// Single worker per engine. Acquire before rotating the claim. The engine's
    /// existing lease workers renew this until release or ownership loss.
    fn acquire_coordinator(&self) -> Result<bool, TierError> {
        Err(TierError::Unsupported)
    }
    /// Stop renewal and release only this engine's lease.
    fn release_coordinator(&self) -> Result<(), TierError> {
        Err(TierError::Unsupported)
    }
    /// Check current exclusive ownership in addition to validating a fresh claim.
    fn check_coordinator(&self) -> Result<(), TierError> {
        Err(TierError::Unsupported)
    }

    /// Read local metadata without contacting a controller.
    fn sample(&self, target: TierTarget) -> Result<TierSnapshot, TierError>;
    /// Check an exact immutable read against one bounded published chunk.
    fn published_range(
        &self,
        _expected: &TierSnapshot,
        _object: u64,
        _file: u64,
        _payload: u32,
        _len: u64,
    ) -> Result<bool, TierError> {
        Err(TierError::Unsupported)
    }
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
    if name.starts_with(&[PREFIX, b"receipt."].concat()) {
        return decode_journal(name, value).ok().map(|(head, _)| head);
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
