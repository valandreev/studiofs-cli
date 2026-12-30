//! Attachment control on either shared backend. The commit itself checks the
//! session lease, policy epoch and both heads; this module only prepares them.
use super::{MetadataSyncSource, PgMetaEngine, shared_backend::SharedBackendHandle};
use crate::attachments::{
    AccessCheck, AttachRequest, Attachment, AttachmentStore, AttachmentView, CredentialBinding,
    CredentialSealer, Evidence, SealedCredential,
};
use crate::engine::MetaFormat;
use crate::schema::AccessLevel;
use crate::shared_metadata::byos::{
    Authority, Backend, Command, Cut, Descriptor, Error, Id, Identity, Image, Operation,
    Protection, RemoteCallContext, Reply, Request, Result, Slot, Stream, credentials, refresh_peer,
};
use crate::version::{SHARED_VOLUME_FORMAT, SHARED_WRITE_REQUIREMENT};
use std::sync::{
    Arc, Mutex, PoisonError,
    atomic::{AtomicU64, Ordering},
};
use uuid::Uuid;

/// Attempts to reach a quiet cut before asking the caller to retry.
const COMMIT_ATTEMPTS: usize = 8;
/// Unfolded records kept before a commit compacts them into the image.
const TAIL_LIMIT: usize = 64;

#[derive(Default)]
pub(super) struct State {
    // Zero means the last observed policy does not admit attachments.
    epoch: AtomicU64,
    changes: Arc<tokio::sync::Notify>,
    // Serializes projection and control inside one mount, never ordinary IO.
    control: Mutex<()>,
    publication: crate::shared_metadata::byos::PublicationCache,
}

impl State {
    pub(super) fn with_initial(epoch: Option<u64>) -> Self {
        let state = Self::default();
        state.observe(epoch);
        state
    }

    pub(super) fn observe(&self, epoch: Option<u64>) {
        let epoch = epoch.unwrap_or(0);
        if self.epoch.swap(epoch, Ordering::AcqRel) != epoch {
            self.changes.notify_one();
        }
    }

    pub(super) fn wake(&self) {
        if self.epoch.load(Ordering::Acquire) != 0 {
            self.changes.notify_one();
        }
    }
}

enum Task {
    Revision,
    Read,
    Compact,
    Apply(Box<(Request, Authority)>),
    /// First use on this volume: opt-in tables, then one empty image.
    Initialize,
    Fetch {
        cut: Cut,
        slot: Slot,
        identity: Identity,
        access: AccessLevel,
    },
}

enum Outcome {
    Revision(u64),
    Reply(Reply),
    Credential(SealedCredential),
}

fn sealer(seal: Option<CredentialSealer>) -> Box<credentials::Seal<'static>> {
    Box::new(move |key: credentials::Key| {
        let sealed = seal.as_ref().ok_or(Error::Denied)?(CredentialBinding {
            volume: Uuid::from_bytes(key.volume),
            attachment: Uuid::from_bytes(key.attachment),
            generation: key.generation,
            reference: Uuid::from_bytes(key.reference),
        })?;
        Ok(credentials::Envelope {
            nonce: sealed.nonce,
            body: sealed.body,
            tag: sealed.tag,
        })
    })
}

fn opened(row: credentials::Envelope) -> Outcome {
    Outcome::Credential(SealedCredential {
        nonce: row.nonce,
        body: row.body,
        tag: row.tag,
    })
}

// A concurrent first connect can win between the read and the insert. Both
// callers then continue from the same verified empty image.
fn initialized(result: Result<Reply>) -> Result<Outcome> {
    match result {
        Ok(reply) => Ok(Outcome::Reply(reply)),
        Err(Error::Conflict) => Ok(Outcome::Reply(Reply::Stored)),
        Err(error) => Err(error),
    }
}

async fn run(
    backend: SharedBackendHandle,
    volume_id: i64,
    volume: Id,
    seal: Option<CredentialSealer>,
    task: Task,
) -> Result<Outcome> {
    let ctx = RemoteCallContext::with_timeout(
        backend.port_deadline_budget(),
        tokio_util::sync::CancellationToken::new(),
    );
    let mut seal = sealer(seal);
    let empty = move |head| {
        let cut = Cut {
            volume,
            head,
            revision: 0,
        };
        Image::empty(cut).portable(&[]).map(|bytes| (cut, bytes))
    };
    match &backend {
        SharedBackendHandle::Postgres {
            command_pool,
            command_timeout,
            ..
        } => {
            use super::byos::{Pg, credentials::fetch, expand};
            // A refusal is an ordinary answer and must not discard the pooled
            // connection. Dropping its transaction already rolled it back.
            PgMetaEngine::with_pooled_command(
                Arc::clone(command_pool),
                *command_timeout,
                "external attachment",
                move |client| {
                    Box::pin(async move {
                        let result = async {
                            if matches!(task, Task::Initialize) {
                                expand(client).await?;
                            }
                            let mut pg = Pg {
                                client,
                                volume,
                                seal: &mut *seal,
                            };
                            match task {
                                Task::Revision => super::byos::revision(pg.client, volume_id)
                                    .await
                                    .map(Outcome::Revision),
                                Task::Read => {
                                    pg.execute(&ctx, Command::Read).await.map(Outcome::Reply)
                                }
                                Task::Compact => pg
                                    .execute(&ctx, Command::Checkpoint)
                                    .await
                                    .map(Outcome::Reply),
                                Task::Apply(input) => pg
                                    .execute(&ctx, Command::Apply(&input.0, &input.1))
                                    .await
                                    .map(Outcome::Reply),
                                Task::Initialize => {
                                    let (cut, bytes) = empty(pg.head().await?)?;
                                    initialized(
                                        pg.execute(&ctx, Command::Restore(cut, &[], &bytes)).await,
                                    )
                                }
                                Task::Fetch {
                                    cut,
                                    slot,
                                    identity,
                                    access,
                                } => fetch(&mut pg, &ctx, cut, &slot, identity, access)
                                    .await
                                    .map(opened),
                            }
                        };
                        Ok::<_, crate::MetaError>(result.await)
                    })
                },
            )
            .await
            .map_err(|_| Error::Unavailable)?
        }
        #[cfg(feature = "redis")]
        SharedBackendHandle::Redis { adapter, .. } => {
            let mut valkey = crate::redis_engine::byos::Valkey::shared(
                Arc::clone(adapter),
                volume_id,
                volume,
                seal,
            )?;
            match task {
                Task::Revision => valkey.revision(&ctx).await.map(Outcome::Revision),
                Task::Read => valkey
                    .execute(&ctx, Command::Read)
                    .await
                    .map(Outcome::Reply),
                Task::Compact => valkey
                    .execute(&ctx, Command::Checkpoint)
                    .await
                    .map(Outcome::Reply),
                Task::Apply(input) => valkey
                    .execute(&ctx, Command::Apply(&input.0, &input.1))
                    .await
                    .map(Outcome::Reply),
                Task::Initialize => {
                    let (cut, bytes) = empty(valkey.head(&ctx).await?)?;
                    initialized(
                        valkey
                            .execute(&ctx, Command::Restore(cut, &[], &bytes))
                            .await,
                    )
                }
                Task::Fetch {
                    cut,
                    slot,
                    identity,
                    access,
                } => valkey
                    .fetch(&ctx, cut, &slot, identity, access)
                    .await
                    .map(opened),
            }
        }
    }
}

fn exported(descriptor: &Descriptor) -> Attachment {
    Attachment {
        parent: descriptor.slot.parent,
        name: descriptor.slot.name.clone(),
        id: Uuid::from_bytes(descriptor.identity.attachment),
        root: Uuid::from_bytes(descriptor.identity.root),
        generation: descriptor.identity.generation,
        source: descriptor.source.clone(),
        credential: Uuid::from_bytes(descriptor.credential),
    }
}

fn imported(target: &Attachment) -> (Slot, Identity) {
    (
        Slot {
            parent: target.parent,
            name: target.name.clone(),
        },
        Identity {
            attachment: target.id.into_bytes(),
            root: target.root.into_bytes(),
            generation: target.generation,
        },
    )
}

impl PgMetaEngine {
    fn attachment_volume(&self) -> Result<Id> {
        let format = self.local.get_format_info().map_err(|_| Error::Storage)?;
        Uuid::parse_str(&format.uuid)
            .map(Uuid::into_bytes)
            .map_err(|_| Error::Corrupt)
    }

    fn attachment_task(&self, seal: Option<CredentialSealer>, task: Task) -> Result<Outcome> {
        let volume = self.attachment_volume()?;
        let _scope = super::runtime::WorkerRemoteCancellationScope::enter();
        let call = run(self.backend.clone(), self.volume_id, volume, seal, task);
        self.run_async(async move { Ok(call.await) })
            .map_err(|_| Error::Unavailable)?
    }

    // Caller owns replication_lock, so do not enter attachment_image (which
    // takes it again). A remote advance after this sample fails the commit CAS.
    pub(super) fn publication_image(
        &self,
    ) -> crate::MetaResult<
        Option<(
            crate::shared_metadata::types::AttachmentCut,
            Option<Arc<Image>>,
        )>,
    > {
        use crate::shared_metadata::types::AttachmentCut;
        if !self.activated() {
            return Ok(None);
        }
        self.catch_up_to_remote_head_locked()?;
        let failure = |e: Error| match e {
            Error::Stale => crate::MetaError::TargetChanged,
            _ => crate::MetaError::Storage(e.to_string()),
        };
        // The same revision can span many ordinary commits. Check the
        // remote revision before using cached reservations, even if the
        // entire pending batch will be quarantined and no CAS will run.
        let image = match self.attachment_task(None, Task::Revision) {
            Ok(Outcome::Revision(revision)) => {
                Some(match self.attachments.publication.get(revision) {
                    Some(image) => image,
                    None => {
                        let stream = self.attachment_stream().map_err(failure)?;
                        let image = self.local.project_attachments(&stream).map_err(failure)?;
                        self.attachments.publication.install(image)
                    }
                })
            }
            Ok(_) => return Err(failure(Error::Corrupt)),
            Err(Error::Absent) if !self.local.attachments_observed().map_err(failure)? => None,
            Err(e) => return Err(failure(e)),
        };
        let head = u64::try_from(self.local_version.load(Ordering::SeqCst))
            .map_err(|_| crate::MetaError::TargetChanged)?;
        Ok(Some((
            AttachmentCut {
                head,
                revision: image.as_ref().map(|i| i.cut.revision),
            },
            image,
        )))
    }

    fn attachment_stream(&self) -> Result<Stream> {
        match self.attachment_task(None, Task::Read)? {
            Outcome::Reply(Reply::Stream(stream)) => Ok(stream),
            _ => Err(Error::Corrupt),
        }
    }

    // The empty state and a lost state look alike to the backend. Only the
    // local record of an earlier verified cut can tell them apart.
    fn attachment_image(&self) -> Result<Option<Image>> {
        let result = refresh_peer(
            &self.local,
            || {
                self.attachment_catch_up(MetadataSyncSource::Notify)
                    .map(|_| ())
                    .map_err(|_| Error::Unavailable)
            },
            || self.attachment_stream(),
        );
        match result {
            Ok(image) => Ok(Some(image)),
            Err(Error::Absent) if !self.local.attachments_observed()? => Ok(None),
            Err(Error::Absent) => Err(Error::Corrupt),
            Err(error) => Err(error),
        }
    }

    // Unpublished local work can hide or claim the parent or the slot. Drain
    // it once; a volume that cannot publish cannot change attachments either.
    fn publish_before_attachment(&self) -> Result<()> {
        let _guard = self.replication_lock.lock().map_err(|_| Error::Storage)?;
        self.flush_local_replication(true)
            .map_err(|_| Error::Unpublished)
    }

    fn commit_attachment(
        &self,
        slot: &Slot,
        op: &Operation,
        evidence: &Evidence<'_>,
        seal: Option<&CredentialSealer>,
    ) -> Result<Identity> {
        let _control = self
            .attachments
            .control
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut lease = self
            .acquire_publication_session()
            .map_err(|_| Error::Denied)?;
        Protection::from_policy(lease.protocol())?;
        self.recheck_mount_access().map_err(|_| Error::Denied)?;
        self.publish_before_attachment()?;
        let id = Uuid::new_v4().into_bytes();
        let mut renewed = false;
        for _ in 0..COMMIT_ATTEMPTS {
            let image = match self.attachment_image() {
                Ok(Some(image)) => image,
                // Nothing to retire, and no reason to create any state for it.
                Ok(None) if matches!(op, Operation::Retire(_)) => return Err(Error::Stale),
                Ok(None) => {
                    self.attachment_task(None, Task::Initialize)?;
                    continue;
                }
                Err(Error::Stale) => continue,
                Err(error) => return Err(error),
            };
            let seen = evidence()?;
            let published = self.local.published_slot_free(slot.parent, &slot.name)?;
            if published.is_none() {
                return Err(Error::Unpublished);
            }
            if matches!(op, Operation::Attach { .. })
                && !self
                    .local
                    .tracked_attachment_path(slot.parent, &slot.name)
                    .map_err(|_| Error::Storage)?
            {
                return Err(Error::Denied);
            }
            let request = Request {
                id,
                expected: image.cut,
                slot: slot.clone(),
                op: op.clone(),
            };
            let authority = Authority {
                protection: Protection::from_policy(lease.protocol())?,
                fence: lease
                    .to_publication_fence(
                        SHARED_VOLUME_FORMAT.current,
                        SHARED_WRITE_REQUIREMENT.current,
                    )
                    .map_err(|_| Error::Denied)?,
                cut: image.cut,
                slot: slot.clone(),
                writable: seen.writable,
                published_tracked_ancestry: true,
                parent_access: seen.parent_access,
                pending_or_equivalent_claim: seen.occupied || published == Some(false),
                nested_or_excluded: seen.excluded,
            };
            authority.validate(&request)?;
            match self.apply_attachment(&request, &authority, seal) {
                Err(Error::Conflict) => {}
                // The lease or policy epoch may have moved since it was cached.
                Err(Error::Denied) if !renewed => {
                    renewed = true;
                    lease = self
                        .force_refresh_publication_session(&lease)
                        .map_err(|_| Error::Denied)?;
                }
                result => return result,
            }
        }
        Err(Error::Conflict)
    }

    // The change is already durable. Install the observed retirement before
    // returning so the next local edit can reuse the name. If H moved, the
    // worker will catch up and retry. Until then publication stays conservative.
    fn settle_attachment_commit(&self) {
        if let Ok(stream) = self.attachment_stream() {
            if let Err(error) = self.local.project_attachments(&stream) {
                tracing::debug!(%error, "external attachment projection deferred");
            }
            if stream.tail.len() >= TAIL_LIMIT
                && let Err(error) = self.attachment_task(None, Task::Compact)
            {
                tracing::debug!(%error, "attachment history compaction deferred");
            }
        }
        self.attachments.wake();
    }

    // A lost reply is resolved only by repeating the identical request, which
    // the backend answers from its receipt before checking any precondition.
    fn apply_attachment(
        &self,
        request: &Request,
        authority: &Authority,
        seal: Option<&CredentialSealer>,
    ) -> Result<Identity> {
        for _ in 0..3 {
            let task = Task::Apply(Box::new((request.clone(), authority.clone())));
            match self.attachment_task(seal.cloned(), task) {
                Ok(Outcome::Reply(Reply::Applied(identity))) => return Ok(identity),
                Ok(_) => return Err(Error::Corrupt),
                Err(Error::Storage | Error::Unavailable | Error::Ambiguous) => {}
                Err(error) => return Err(error),
            }
        }
        Err(Error::Ambiguous)
    }
}

impl AttachmentStore for PgMetaEngine {
    fn activated(&self) -> bool {
        self.attachments.epoch.load(Ordering::Acquire) != 0
    }

    fn changes(&self) -> Arc<tokio::sync::Notify> {
        Arc::clone(&self.attachments.changes)
    }

    fn refresh(&self) -> Result<Option<AttachmentView>> {
        if !self.activated() {
            return Ok(None);
        }
        let _control = self
            .attachments
            .control
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let volume = Uuid::from_bytes(self.attachment_volume()?);
        Ok(Some(match self.attachment_image()? {
            Some(image) => AttachmentView {
                volume,
                revision: image.cut.revision,
                active: image.active().map(exported).collect(),
            },
            None => AttachmentView {
                volume,
                revision: 0,
                active: Vec::new(),
            },
        }))
    }

    fn attach(
        &self,
        request: &AttachRequest,
        evidence: &Evidence<'_>,
        seal: CredentialSealer,
    ) -> Result<Attachment> {
        let slot = Slot {
            parent: request.parent,
            name: request.name.clone(),
        };
        let credential = Uuid::new_v4();
        let op = Operation::Attach {
            source: request.source.clone(),
            credential: credential.into_bytes(),
        };
        let identity = self.commit_attachment(&slot, &op, evidence, Some(&seal))?;
        self.settle_attachment_commit();
        Ok(Attachment {
            parent: request.parent,
            name: request.name.clone(),
            id: Uuid::from_bytes(identity.attachment),
            root: Uuid::from_bytes(identity.root),
            generation: identity.generation,
            source: request.source.clone(),
            credential,
        })
    }

    fn retire(&self, target: &Attachment, evidence: &Evidence<'_>) -> Result<()> {
        let (slot, identity) = imported(target);
        self.commit_attachment(&slot, &Operation::Retire(identity), evidence, None)?;
        self.settle_attachment_commit();
        Ok(())
    }

    fn credential(
        &self,
        target: &Attachment,
        access: &AccessCheck<'_>,
    ) -> Result<SealedCredential> {
        if !self.activated() {
            return Err(Error::NotEnabled);
        }
        let _control = self
            .attachments
            .control
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let (slot, identity) = imported(target);
        for _ in 0..COMMIT_ATTEMPTS {
            let Some(image) = self.attachment_image()? else {
                return Err(Error::Absent);
            };
            let level = access()?;
            if level == AccessLevel::NoAccess {
                return Err(Error::Denied);
            }
            let task = Task::Fetch {
                cut: image.cut,
                slot: slot.clone(),
                identity,
                access: level,
            };
            match self.attachment_task(None, task) {
                Err(Error::Conflict) => {}
                Ok(Outcome::Credential(row)) => return Ok(row),
                Ok(_) => return Err(Error::Corrupt),
                Err(error) => return Err(error),
            }
        }
        Err(Error::Conflict)
    }
}
