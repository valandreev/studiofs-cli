//! Separate attachment stream. Reached only through `attachments` on a volume
//! whose policy requires both ADR 0024 capabilities.
use std::collections::BTreeMap;
pub(crate) mod archive;
mod codec;
pub(crate) mod credentials;
mod local;
use codec::digest;
pub(crate) use local::installed;
#[cfg(test)]
pub(crate) mod tests;
use serde::{Deserialize, Serialize};

/// Attachment control failure. Messages never carry provider or backend text.
#[derive(Clone, Copy, Debug, PartialEq, Eq, thiserror::Error)]
pub enum Error {
    /// The volume policy does not admit attachments.
    #[error("external attachments are not enabled on this volume")]
    NotEnabled,
    /// The backend did not answer in time; nothing was observed.
    #[error("the metadata service is unavailable")]
    Unavailable,
    /// A commit was sent but its reply was lost.
    #[error("the outcome is unknown; check `studiofs status` before retrying")]
    Ambiguous,
    /// No attachment state exists for this volume yet.
    #[error("no attachment state exists for this volume")]
    Absent,
    /// The parent directory exists only in the local journal.
    #[error("the parent directory is not published yet")]
    Unpublished,
    /// The binding has no stored credential.
    #[error("attachment credentials are missing")]
    MissingCredential,
    /// Another change committed first.
    #[error("the volume changed concurrently; retry")]
    Conflict,
    /// Authority, ACL or input validation failed.
    #[error("the change is not permitted")]
    Denied,
    /// The target name is taken.
    #[error("the target path already exists")]
    Occupied,
    /// The named attachment is no longer current.
    #[error("the attachment is no longer current")]
    Stale,
    /// A request identifier was reused for different input.
    #[error("the request identifier was already used")]
    Reuse,
    /// Stored state failed verification.
    #[error("attachment state failed verification")]
    Corrupt,
    /// The metadata backend refused the operation.
    #[error("attachment storage failed")]
    Storage,
    /// A counter or size bound was reached.
    #[error("the attachment history limit was reached")]
    Exhausted,
}
/// Result of an attachment control operation.
pub type Result<T> = std::result::Result<T, Error>;
pub(crate) type Id = [u8; 16];
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Cut {
    pub(crate) volume: Id,
    pub(crate) head: u64,
    pub(crate) revision: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Ord, PartialOrd)]
pub(crate) struct Slot {
    pub(crate) parent: u64,
    pub(crate) name: Vec<u8>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Identity {
    pub(crate) attachment: Id,
    pub(crate) root: Id,
    pub(crate) generation: u64,
}
/// Non-secret provider location, replicated inside the descriptor so every peer
/// builds the same scoped reader. Never put a credential in this record.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Source {
    /// Origin only, for example `https://s3.eu-central-003.backblazeb2.com`.
    pub endpoint: String,
    /// Signing region.
    pub region: String,
    /// Bucket name.
    pub bucket: String,
    /// Key prefix without leading or trailing slashes; empty for the bucket.
    pub prefix: String,
}
impl Source {
    // Only an origin, so user information, query tokens and fragments cannot
    // reach replication, checkpoints or status through the endpoint.
    /// Whether the record is bounded and cannot carry a credential.
    #[must_use]
    pub fn valid(&self) -> bool {
        let host = self
            .endpoint
            .strip_prefix("https://")
            .or_else(|| self.endpoint.strip_prefix("http://"))
            .map(|rest| rest.strip_suffix('/').unwrap_or(rest));
        let clean = |text: &str| !text.chars().any(char::is_control);
        self.endpoint.len() <= 512
            && self.region.len() <= 128
            && self.bucket.len() <= 255
            && self.prefix.len() <= 1024
            && host.is_some_and(|host| {
                !host.is_empty()
                    && host
                        .bytes()
                        .all(|b| b.is_ascii_alphanumeric() || b".-:[]".contains(&b))
            })
            && self
                .region
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b"-_".contains(&b))
            && !matches!(self.bucket.as_str(), "" | "." | "..")
            && self
                .bucket
                .bytes()
                .all(|b| b.is_ascii_alphanumeric() || b".-".contains(&b))
            && clean(&self.prefix)
            && !self.prefix.contains('\\')
            && (self.prefix.is_empty()
                || self
                    .prefix
                    .split('/')
                    .all(|part| !matches!(part, "" | "." | "..")))
    }
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Operation {
    Attach { source: Source, credential: Id },
    Retire(Identity),
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Request {
    pub(crate) id: Id,
    pub(crate) expected: Cut,
    pub(crate) slot: Slot,
    pub(crate) op: Operation,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Record {
    request: Request,
    pub(crate) identity: Identity,
    pub(crate) revision: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Descriptor {
    pub(crate) slot: Slot,
    pub(crate) identity: Identity,
    pub(crate) source: Source,
    pub(crate) credential: Id,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Receipt {
    digest: [u8; 32],
    pub(crate) identity: Identity,
    slot: Slot,
    op: Operation,
    pub(crate) head: u64,
    pub(crate) revision: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Image {
    pub(crate) cut: Cut,
    generation: u64,
    active: BTreeMap<Slot, Descriptor>,
    retired: BTreeMap<Id, Identity>,
    receipts: BTreeMap<Id, Receipt>,
}
impl Slot {
    fn valid(&self) -> bool {
        self.parent > 0
            && self.name.len() <= 255
            && !matches!(self.name.as_slice(), b"" | b"." | b"..")
            && !self.name.iter().any(|c| matches!(c, 0 | b'/' | b'\\'))
    }
}
pub(crate) fn fold_slot_name(name: &[u8]) -> Vec<u8> {
    use unicode_normalization::UnicodeNormalization;
    let normalized = String::from_utf8_lossy(name).nfc().collect::<String>();
    crate::fold_dentry_name(normalized.as_bytes()).into_owned()
}
/// One validated projection per mounted engine. The ordinary namespace
/// is always read at the new H. Only the attachment history depends on R.
#[derive(Default)]
pub(crate) struct PublicationCache(std::sync::Mutex<Option<std::sync::Arc<Image>>>);
impl PublicationCache {
    pub(crate) fn get(&self, revision: u64) -> Option<std::sync::Arc<Image>> {
        self.0
            .lock()
            .ok()?
            .as_ref()
            .filter(|image| image.cut.revision == revision)
            .cloned()
    }

    pub(crate) fn install(&self, image: Image) -> std::sync::Arc<Image> {
        let image = std::sync::Arc::new(image);
        if let Ok(mut cache) = self.0.lock() {
            *cache = Some(image.clone());
        }
        image
    }
}

impl Image {
    pub(crate) fn empty(cut: Cut) -> Self {
        Self {
            cut,
            generation: 0,
            active: BTreeMap::new(),
            retired: BTreeMap::new(),
            receipts: BTreeMap::new(),
        }
    }
    pub(crate) fn receipt(&self, r: &Request) -> Result<Option<Identity>> {
        match self.receipts.get(&r.id) {
            None => Ok(None),
            Some(old) if old.digest == digest(r)? => Ok(Some(old.identity)),
            Some(_) => Err(Error::Reuse),
        }
    }
    fn check(&self, r: &Request) -> Result<()> {
        if r.expected != self.cut {
            return Err(Error::Conflict);
        }
        if !r.slot.valid() || r.id == [0; 16] || self.cut.volume == [0; 16] {
            return Err(Error::Denied);
        }
        match &r.op {
            Operation::Attach { source, credential } => {
                if !source.valid() || *credential == [0; 16] {
                    return Err(Error::Denied);
                }
                let folded = fold_slot_name(&r.slot.name);
                if self.active.keys().any(|slot| {
                    slot.parent == r.slot.parent && fold_slot_name(&slot.name) == folded
                }) {
                    return Err(Error::Occupied);
                }
            }
            Operation::Retire(id) if self.active.get(&r.slot).map(|d| d.identity) != Some(*id) => {
                return Err(Error::Stale);
            }
            _ => {}
        }
        Ok(())
    }
    pub(crate) fn prepare(&self, r: &Request) -> Result<Record> {
        self.check(r)?;
        let identity = match r.op {
            Operation::Attach { .. } => Identity {
                attachment: fresh(),
                root: fresh(),
                generation: self.generation.checked_add(1).ok_or(Error::Exhausted)?,
            },
            Operation::Retire(id) => id,
        };
        Ok(Record {
            request: r.clone(),
            identity,
            revision: self.cut.revision.checked_add(1).ok_or(Error::Exhausted)?,
        })
    }
    // The same transition validates online commits and foreign replay. All fallible
    // work precedes mutation. A repeated revision on the wire is a gap, never a retry.
    pub(crate) fn advance(&mut self, event: &Record) -> Result<()> {
        let r = &event.request;
        self.check(r)?;
        let id = event.identity;
        if self.receipts.contains_key(&r.id)
            || self.cut.revision.checked_add(1) != Some(event.revision)
        {
            return Err(Error::Corrupt);
        }
        let receipt = Receipt {
            digest: digest(r)?,
            identity: id,
            slot: r.slot.clone(),
            op: r.op.clone(),
            head: self.cut.head,
            revision: event.revision,
        };
        match &r.op {
            Operation::Attach { source, credential } => {
                if self.generation.checked_add(1) != Some(id.generation) || !self.fresh_identity(id)
                {
                    return Err(Error::Corrupt);
                }
                self.active.insert(
                    r.slot.clone(),
                    Descriptor {
                        slot: r.slot.clone(),
                        identity: id,
                        source: source.clone(),
                        credential: *credential,
                    },
                );
                self.generation = id.generation;
            }
            Operation::Retire(old) => {
                if *old != id {
                    return Err(Error::Corrupt);
                }
                self.active.remove(&r.slot);
                self.retired.insert(id.attachment, id);
            }
        }
        self.receipts.insert(r.id, receipt);
        self.cut.revision = event.revision;
        Ok(())
    }
    fn fresh_identity(&self, id: Identity) -> bool {
        id.attachment != id.root
            && ![id.root, id.attachment].contains(&[0; 16])
            && self
                .active
                .values()
                .map(|d| &d.identity)
                .chain(self.retired.values())
                .all(|old| {
                    ![old.attachment, old.root]
                        .iter()
                        .any(|x| *x == id.root || *x == id.attachment)
                })
    }
}
fn fresh() -> Id {
    *uuid::Uuid::new_v4().as_bytes()
}

pub(crate) use super::{PublicationFence, RemoteCallContext};
use crate::schema::AccessLevel;
use std::{future::Future, pin::Pin};

/// Proof that every admitted publisher understands attachments. The epoch must
/// match the session fence, which the backend rechecks inside the commit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Protection {
    Activated {
        epoch: u64,
    },
    #[cfg(test)]
    Disposable,
}
impl Protection {
    pub(crate) fn from_policy(policy: &crate::volume_protocol::VolumeProtocol) -> Result<Self> {
        if !policy.byos_activated() {
            return Err(Error::NotEnabled);
        }
        Ok(Self::Activated {
            epoch: policy.epoch,
        })
    }
}
// The coordinator binds these observations to the committed parent, canonical
// slot, principal and both heads while the local slot is reserved.
#[derive(Clone)]
pub(crate) struct Authority {
    pub(crate) protection: Protection,
    pub(crate) fence: PublicationFence,
    pub(crate) cut: Cut,
    pub(crate) slot: Slot,
    pub(crate) writable: bool,
    pub(crate) published_tracked_ancestry: bool,
    pub(crate) parent_access: AccessLevel,
    pub(crate) pending_or_equivalent_claim: bool,
    pub(crate) nested_or_excluded: bool,
}
impl Authority {
    pub(crate) fn validate(&self, r: &Request) -> Result<()> {
        let protected = match self.protection {
            Protection::Activated { epoch } => epoch == self.fence.policy_epoch,
            #[cfg(test)]
            Protection::Disposable => true,
        };
        if !protected
            || self.cut != r.expected
            || self.slot != r.slot
            || !self.writable
            || !self.published_tracked_ancestry
            || self.parent_access != AccessLevel::ReadWrite
        {
            return Err(Error::Denied);
        }
        // Retirement touches only the exact attachment. A local name conflict
        // or a move below an excluded root must not make it permanent.
        if matches!(r.op, Operation::Retire(_)) {
            return Ok(());
        }
        if self.nested_or_excluded {
            return Err(Error::Denied);
        }
        if self.pending_or_equivalent_claim {
            return Err(Error::Occupied);
        }
        Ok(())
    }
}
#[derive(Clone)]
pub(crate) struct Stream {
    pub(crate) checkpoint: Image,
    pub(crate) head: Cut,
    pub(crate) tail: Vec<Vec<u8>>,
}
impl Stream {
    pub(crate) fn current(&self) -> Result<Image> {
        self.checkpoint.replay(self.head, &self.tail)
    }
}
pub(crate) enum Command<'a> {
    Read,
    Apply(&'a Request, &'a Authority),
    Checkpoint,
    Restore(Cut, &'a [u8], &'a [u8]),
}
pub(crate) enum Reply {
    Stream(Stream),
    Applied(Identity),
    Stored,
}
pub(crate) type Call<'a> = Pin<Box<dyn Future<Output = Result<Reply>> + Send + 'a>>;
// Volume-bound. Restore requires an empty destination at the same ordinary
// cut. A missing previously observed extension is never implicit retirement.
pub(crate) trait Backend: Send {
    fn execute<'a>(&'a mut self, ctx: &'a RemoteCallContext, command: Command<'a>) -> Call<'a>;
}

/// One internal bootstrap, polling or reconnect wake. Never use the ordinary
/// changed bit as a proxy for the independent attachment revision. A moving
/// cut gets a bounded number of fresh samples, then waits for the next wake.
/// A failed or missing read never authorizes serving the persisted projection.
pub(crate) fn refresh_peer(
    local: &crate::RedbMetaEngine,
    mut catch_up: impl FnMut() -> Result<()>,
    mut read: impl FnMut() -> Result<Stream>,
) -> Result<Image> {
    let mut result = Err(Error::Stale);
    for _ in 0..3 {
        catch_up()?;
        result = local.project_attachments(&read()?);
        if result != Err(Error::Stale) {
            break;
        }
    }
    result
}

fn observe(previous: Option<Cut>, stream: Option<&Stream>) -> Result<Option<Image>> {
    if let Some(old) = previous {
        let current = stream.ok_or(Error::Corrupt)?.head;
        if current.volume != old.volume
            || current.head < old.head
            || current.revision < old.revision
        {
            return Err(Error::Corrupt);
        }
    }
    stream.map(Stream::current).transpose()
}

impl Image {
    pub(crate) fn active(&self) -> impl Iterator<Item = &Descriptor> {
        self.active.values()
    }
    #[cfg(test)]
    pub(crate) fn identity(&self, slot: &Slot) -> Option<Identity> {
        self.active.get(slot).map(|d| d.identity)
    }
    #[cfg(feature = "redis")]
    pub(crate) fn attachment_ids(&self) -> Vec<Id> {
        self.active
            .values()
            .map(|d| d.identity.attachment)
            .chain(self.retired.keys().copied())
            .collect::<std::collections::BTreeSet<_>>()
            .into_iter()
            .collect()
    }
    pub(crate) fn credential(&self, slot: &Slot, id: Identity) -> Result<Id> {
        self.active
            .get(slot)
            .filter(|d| d.identity == id)
            .map(|d| d.credential)
            .ok_or(Error::Stale)
    }
}

#[cfg(any(feature = "postgres", feature = "redis"))]
impl Image {
    /// Project only active namespace identities for an immutable snapshot.
    pub(crate) fn snapshot_roots(&self) -> Vec<crate::snapshot::root_manifest::Root> {
        self.active
            .iter()
            .map(|(slot, binding)| {
                let identity = binding.identity;
                crate::snapshot::root_manifest::Root {
                    parent: slot.parent,
                    name: slot.name.clone(),
                    attachment: identity.attachment,
                    root: identity.root,
                    generation: identity.generation,
                }
            })
            .collect()
    }
}
