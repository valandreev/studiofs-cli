//! Separate attachment stream. No ordinary publication or mount entry point.
#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "ADR 0024 forbids runtime integration until legacy publication is fenced"
    )
)]
use std::collections::BTreeMap;
pub(crate) mod archive;
mod codec;
pub(crate) mod credentials;
mod local;
use codec::digest;
#[cfg(test)]
pub(crate) mod tests;
use serde::{Deserialize, Serialize};

#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Error {
    Unavailable,
    MissingCredential,
    Conflict,
    Denied,
    Occupied,
    Stale,
    Reuse,
    Corrupt,
    Storage,
    Exhausted,
}
pub(crate) type Result<T> = std::result::Result<T, Error>;
pub(crate) fn activation() -> Result<Protection> {
    Err(Error::Unavailable)
}

pub(crate) type Id = [u8; 16];
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Cut {
    pub(crate) volume: Id,
    pub(crate) head: u64,
    pub(crate) revision: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, Ord, PartialOrd)]
pub(crate) struct Slot {
    parent: u64,
    name: Vec<u8>,
}
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct Identity {
    pub(crate) attachment: Id,
    root: Id,
    pub(crate) generation: u64,
}
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) enum Operation {
    Attach { config: Id, credential: Id },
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
    slot: Slot,
    pub(crate) identity: Identity,
    config: Id,
    credential: Id,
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
        match r.op {
            Operation::Attach { config, credential } => {
                if config == [0; 16] || credential == [0; 16] {
                    return Err(Error::Denied);
                }
                if self.active.contains_key(&r.slot) {
                    return Err(Error::Occupied);
                }
            }
            Operation::Retire(id) if self.active.get(&r.slot).map(|d| d.identity) != Some(id) => {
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
        match r.op {
            Operation::Attach { config, credential } => {
                if self.generation.checked_add(1) != Some(id.generation) || !self.fresh_identity(id)
                {
                    return Err(Error::Corrupt);
                }
                self.active.insert(
                    r.slot.clone(),
                    Descriptor {
                        slot: r.slot.clone(),
                        identity: id,
                        config,
                        credential,
                    },
                );
                self.generation = id.generation;
            }
            Operation::Retire(old) => {
                if old != id {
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

// A future coordinator must hold the local namespace lock while binding these
// observations to the committed parent, canonical slot, principal and both heads.
// No production constructor until ordinary publication can enforce exclusivity.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Protection {
    #[cfg(test)]
    Disposable,
}
pub(crate) struct Authority {
    _protection: Protection,
    pub(crate) fence: PublicationFence,
    pub(crate) cut: Cut,
    slot: Slot,
    writable: bool,
    published_tracked_ancestry: bool,
    parent_access: AccessLevel,
    pending_or_equivalent_claim: bool,
    nested_or_excluded: bool,
}
impl Authority {
    pub(crate) fn validate(&self, r: &Request) -> Result<()> {
        if self.cut != r.expected
            || self.slot != r.slot
            || !self.writable
            || !self.published_tracked_ancestry
            || self.parent_access != AccessLevel::ReadWrite
            || self.nested_or_excluded
        {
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

/// Sample the extension even when ordinary replay reports no new batches.
/// A failed or missing read never authorizes serving the persisted projection.
pub(crate) async fn replay_peer(
    backend: &mut dyn Backend,
    ctx: &RemoteCallContext,
    local: &crate::RedbMetaEngine,
) -> Result<Image> {
    if ctx.is_cancelled() {
        return Err(Error::Unavailable);
    }
    let remaining = ctx.remaining().ok_or(Error::Unavailable)?;
    let reply = tokio::select! {
        biased;
        () = ctx.cancel.cancelled() => return Err(Error::Unavailable),
        result = tokio::time::timeout(remaining, backend.execute(ctx, Command::Read)) => {
            result.map_err(|_| Error::Unavailable)??
        }
    };
    ctx.check("attachment replay")
        .map_err(|_| Error::Unavailable)?;
    let Reply::Stream(stream) = reply else {
        return Err(Error::Corrupt);
    };
    local.project_attachments(&stream)
}

/// One internal bootstrap, polling or reconnect wake. Never use the ordinary
/// changed bit as a proxy for the independent attachment revision. A moving
/// cut gets one fresh catchup and sample, then waits for the next wake.
pub(crate) async fn refresh_peer(
    permit: Option<&Protection>,
    backend: &mut dyn Backend,
    ctx: &RemoteCallContext,
    local: &crate::RedbMetaEngine,
    mut catch_up: impl FnMut() -> crate::MetaResult<bool>,
) -> Result<Option<Image>> {
    if permit.is_none() {
        return Ok(None);
    }
    let mut sync = || {
        ctx.check("attachment catchup")
            .map_err(|_| Error::Unavailable)?;
        catch_up().map_err(|_| Error::Unavailable)
    };
    sync()?;
    match replay_peer(backend, ctx, local).await {
        Err(Error::Stale) => {
            sync()?;
            replay_peer(backend, ctx, local).await.map(Some)
        }
        result => result.map(Some),
    }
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

// SFS-1182 owns the store. Only non-secret references can cross this port.
trait CredentialAvailability {
    fn available(&self, volume: Id, descriptor: &Descriptor) -> bool;
}
impl Image {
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
    fn for_read(
        &self,
        slot: &Slot,
        expected: Identity,
        credentials: &dyn CredentialAvailability,
    ) -> Result<&Descriptor> {
        let descriptor = self
            .active
            .get(slot)
            .filter(|d| d.identity == expected)
            .ok_or(Error::Stale)?;
        if !credentials.available(self.cut.volume, descriptor) {
            return Err(Error::MissingCredential);
        }
        Ok(descriptor)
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
