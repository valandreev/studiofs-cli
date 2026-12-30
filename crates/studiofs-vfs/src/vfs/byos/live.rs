//! Live attachment control for one mount. Shared metadata decides which
//! bindings exist. This module turns each verified cut into installed views and
//! performs online connect and disconnect. Ordinary requests never wait for it.
use super::*;
use std::{collections::BTreeMap, path::Path, path::PathBuf, sync::Weak, time::Duration};
use studiofs_cache::byos::RangeCache;
use studiofs_data::{
    crypto::{
        VolumeMasterKey,
        byos::{Binding as Seal, Credentials, Sealed},
    },
    store::{S3CredentialHolder, byos::S3},
};
use studiofs_meta::attachments::{
    AttachRequest, Attachment, AttachmentError, AttachmentResult, AttachmentSource,
    AttachmentStore, AttachmentView, CredentialBinding, CredentialSealer, SealedCredential,
    SlotEvidence,
};
use tokio::time::Instant;

/// Hints normally arrive sooner. This bounds convergence without them.
const POLL: Duration = Duration::from_secs(5);
/// How long views may outlive the last verified cut while metadata is away.
const GRACE: Duration = Duration::from_secs(60);
/// A connect lists the source root completely before it commits.
const PROBE: Duration = Duration::from_secs(30);
/// Never a committed generation. Reserves a slot while its commit is pending.
const RESERVED: u64 = u64::MAX;

/// Why a connect or disconnect was refused. Carries no caller input.
#[derive(Debug, thiserror::Error)]
pub enum ExternalError {
    /// The volume policy does not admit attachments.
    #[error("external attachments are not enabled on this volume")]
    NotEnabled,
    /// The mount cannot change shared metadata now.
    #[error("the mount has no write authority")]
    ReadOnly,
    /// The path does not name a new entry in an ordinary directory.
    #[error("the path must name a new entry inside an existing ordinary directory")]
    InvalidPath,
    /// The principal lacks read-write access to the parent.
    #[error("read-write access to the parent directory is required")]
    AccessDenied,
    /// The path is taken by an entry or an attachment.
    #[error("the target path already exists")]
    Occupied,
    /// No attachment exists at the path.
    #[error("no external attachment exists at this path")]
    NotAttached,
    /// The keys are empty or too long.
    #[error("the access key or secret key is invalid")]
    InvalidCredentials,
    /// The source refused or failed the validation request.
    #[error("external source check failed: {0}")]
    Source(Error),
    /// The source did not answer the validation in time.
    #[error("external source check timed out")]
    SourceTimeout,
    /// The root holds more entries than a mounted directory can show.
    #[error("the source root lists too many entries; choose a narrower prefix")]
    SourceTooLarge,
    /// Shared metadata refused the change or its outcome is unknown.
    #[error("{0}")]
    Metadata(AttachmentError),
    /// The mount is shutting down or a local operation failed.
    #[error("the mount could not complete the operation")]
    Local,
}

impl From<AttachmentError> for ExternalError {
    fn from(error: AttachmentError) -> Self {
        match error {
            AttachmentError::NotEnabled => Self::NotEnabled,
            AttachmentError::Occupied => Self::Occupied,
            error => Self::Metadata(error),
        }
    }
}

/// Stored credential state as seen by this mount.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalCredential {
    /// Opened successfully and not refused by the provider.
    Present,
    /// Not read yet, or the metadata service could not return it.
    Pending,
    /// No row exists, for example after a restore.
    Missing,
    /// The provider or the authenticated encryption refused it.
    Rejected,
}

/// Availability of one attachment on this mount.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ExternalHealth {
    /// The last provider request succeeded.
    Healthy,
    /// No provider request was needed since the mount started.
    Unverified,
    /// The provider did not answer, or refused the last request.
    Unavailable,
    /// A newer local entry uses the same name and stays visible instead.
    Conflict,
    /// The binding could not be verified against shared metadata recently.
    Suspended,
}

/// Public description of one active attachment. Contains no credential.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ExternalAttachment {
    /// Path from the volume root, without a leading slash.
    pub path: String,
    /// Attachment identity, never reused.
    pub id: uuid::Uuid,
    /// Volume-wide generation, never reused.
    pub generation: u64,
    /// Source bucket.
    pub bucket: String,
    /// Source prefix; empty for the whole bucket.
    pub prefix: String,
    /// Credential state.
    pub credential: ExternalCredential,
    /// Source and binding state.
    pub health: ExternalHealth,
    /// Names hidden in directories listed so far.
    pub skipped: u64,
    /// Bounded, escaped examples relative to this attachment, with reasons.
    pub omission_examples: Vec<String>,
    /// Counts and examples cover only the first directories in path order.
    pub omissions_partial: bool,
}

struct Entry {
    attachment: Attachment,
    holder: Arc<S3CredentialHolder>,
    // None if this client cannot represent the committed source or slot.
    binding: Option<Arc<Binding<S3>>>,
    credential: ExternalCredential,
    paused: Option<Arc<()>>,
}

impl Entry {
    fn identity(&self) -> Identity {
        identity(&self.attachment)
    }
}

fn identity(attachment: &Attachment) -> Identity {
    Identity {
        attachment: attachment.id.into_bytes(),
        generation: attachment.generation,
    }
}

#[derive(Default)]
struct State {
    entries: BTreeMap<u64, Entry>,
    verified: Option<Instant>,
}

pub(super) struct Control {
    cache_root: PathBuf,
    cache_budget: u64,
    // Serializes shared changes and their installation inside this mount.
    changes: tokio::sync::Mutex<()>,
    state: Mutex<State>,
    #[cfg(test)]
    store: std::sync::OnceLock<Arc<dyn AttachmentStore>>,
}

impl Control {
    pub(super) fn new(cache_dir: &Path, cache_size: u64) -> Self {
        Self {
            cache_root: cache_dir.join("external-ranges"),
            // Additional to the ordinary cache and only ever filled by reads
            // of attached files.
            cache_budget: (cache_size / 20).clamp(64 << 20, 1 << 30),
            changes: tokio::sync::Mutex::default(),
            state: Mutex::default(),
            #[cfg(test)]
            store: std::sync::OnceLock::new(),
        }
    }
}

fn sealed_identity(binding: CredentialBinding) -> AttachmentResult<Seal> {
    Ok(Seal {
        volume_uuid: binding.volume,
        attachment_id: binding.attachment,
        generation: binding
            .generation
            .try_into()
            .map_err(|_| AttachmentError::Corrupt)?,
        cred_ref: binding.reference,
    })
}

fn sealer(master: VolumeMasterKey, credentials: Credentials) -> CredentialSealer {
    Arc::new(move |binding| {
        let (access, secret) = credentials.parts();
        let copy = Credentials::new(access, secret).map_err(|_| AttachmentError::Denied)?;
        let Sealed { nonce, body, tag } = sealed_identity(binding)?
            .seal_for_install(&master, copy)
            .map_err(|_| AttachmentError::Storage)?;
        Ok(SealedCredential { nonce, body, tag })
    })
}

fn holder(credentials: &Credentials) -> Option<(String, String)> {
    let (access, secret) = credentials.parts();
    let text = |bytes: &[u8]| std::str::from_utf8(bytes).ok().map(str::to_owned);
    Some((text(access)?, text(secret)?))
}

fn provider(source: &AttachmentSource, holder: &Arc<S3CredentialHolder>) -> Result<S3, Error> {
    S3::new(
        &source.endpoint,
        &source.region,
        &source.bucket,
        &source.prefix,
        holder.clone(),
    )
}

// Listing and reading are separate permissions. Check both when possible.
async fn probe(source: &S3) -> Result<(), ExternalError> {
    let failure = Mutex::new(None);
    let root = inventory::scan(
        source,
        "",
        || Ok(()),
        |error| *failure.lock() = error.copied(),
    )
    .await
    .map_err(|_| {
        let reported = *failure.lock();
        match reported {
            Some(error) if error != Error::ListingTooLarge => ExternalError::Source(error),
            _ => ExternalError::SourceTooLarge,
        }
    })?;
    let file = root.children.iter().find(|(_, size)| size.is_some());
    if let Some((name, _)) = file {
        match source.stat(name).await {
            Ok(_) | Err(Error::NotFound) => {}
            Err(error) => return Err(ExternalError::Source(error)),
        }
    }
    Ok(())
}

async fn blocking<T: Send + 'static>(
    work: impl FnOnce() -> T + Send + 'static,
) -> Result<T, ExternalError> {
    tokio::task::spawn_blocking(work)
        .await
        .map_err(|_| ExternalError::Local)
}

impl StudioVfs {
    fn with_external_store<T>(
        &self,
        work: impl FnOnce(&dyn AttachmentStore) -> AttachmentResult<T>,
    ) -> AttachmentResult<T> {
        #[cfg(test)]
        if let Some(store) = self.byos.control.store.get() {
            return work(store.as_ref());
        }
        let meta = self.sync_meta();
        work(meta.attachment_store().ok_or(AttachmentError::NotEnabled)?)
    }

    fn external_view(&self, binding: Arc<Binding<S3>>) -> Projection<'_, S3> {
        Projection {
            vfs: self,
            binding,
            immediate: false,
        }
    }

    // The final policy check of a local rename or removal holds the same lock,
    // so it sees either the previous or the next complete set.
    fn change_external_index(
        &self,
        change: impl FnOnce(&registry::Index<S3>) -> VfsResult<registry::Index<S3>>,
    ) -> VfsResult<()> {
        let files = self.byos.files.get().ok_or(VfsError::WouldBlock)?;
        let _commit = self.byos.rename_commit.lock();
        let mut index = files.index.write();
        *index = Arc::new(change(&index)?);
        Ok(())
    }

    async fn open_external_cache(&self) -> Result<(), ExternalError> {
        if self.byos.files.get().is_some() {
            return Ok(());
        }
        let root = self.byos.control.cache_root.clone();
        let budget = self.byos.control.cache_budget;
        let cache = blocking(move || {
            std::fs::create_dir_all(&root)?;
            RangeCache::open(&root, budget, 4096)
        })
        .await?
        .map_err(|error| {
            tracing::warn!(kind = ?error.kind(), "external range cache unavailable");
            ExternalError::Local
        })?;
        let _ = self.byos.files.set(namespace::Files {
            index: parking_lot::RwLock::new(Arc::default()),
            cache,
        });
        Ok(())
    }

    pub(super) fn external_attachments_enabled(&self) -> bool {
        self.snapshot_roots.is_none()
            && self.with_external_store(|store| Ok(store.activated())) == Ok(true)
    }

    /// Follows shared attachment changes until shutdown.
    pub(in crate::vfs) async fn background_external_attachments(self: Arc<Self>) {
        if self.snapshot_roots.is_some() {
            return;
        }
        let Ok(changes) = self.with_external_store(|store| Ok(store.changes())) else {
            return;
        };
        self.byos.cold.start(&self);
        let mut poll = tokio::time::interval(POLL);
        poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                () = self.state.shutdown.shutdown_notify.notified() => break,
                () = changes.notified() => {}
                _ = poll.tick() => {}
            }
            if self.shutdown_requested() {
                break;
            }
            let _changes = self.byos.control.changes.lock().await;
            if let Err(error) = self.refresh_external().await {
                tracing::debug!(%error, "external attachment refresh deferred");
            }
        }
    }

    // The caller holds control.changes.
    async fn refresh_external(self: &Arc<Self>) -> Result<(), ExternalError> {
        let vfs = self.clone();
        let view = blocking(move || vfs.with_external_store(|store| store.refresh())).await?;
        match view {
            Ok(None) => Ok(()),
            Ok(Some(view)) => {
                // A peer can miss every retirement while unmounted. Only a
                // verified active set can classify the startup inventory.
                if !view.active.is_empty()
                    || self.byos.files.get().is_some()
                    || self.byos.control.cache_root.is_dir()
                {
                    self.open_external_cache().await?;
                    self.recover_external_ranges(&view);
                    self.apply_external(view).await;
                }
                Ok(())
            }
            Err(error) => {
                self.suspend_external(&error);
                Err(error.into())
            }
        }
    }

    fn recover_external_ranges(self: &Arc<Self>, view: &AttachmentView) {
        let Some(files) = self.byos.files.get() else {
            return;
        };
        let active = view
            .active
            .iter()
            .filter_map(|a| Some((a.id, a.generation.try_into().ok()?)));
        let Some(mut recovery) = files.cache.recover(view.volume, active) else {
            return;
        };
        let owner = Arc::downgrade(self);
        self.spawn_background_task(async move {
            while owner.upgrade().is_some_and(|vfs| !vfs.shutdown_requested()) {
                match recovery.next_batch().await {
                    Ok(true) => {}
                    Ok(false) => break,
                    Err(error) => {
                        tracing::warn!(kind = ?error.kind(), "external cache recovery interrupted");
                        break;
                    }
                }
            }
        });
    }

    // A verified cut that contradicts local history is never served. A silent
    // backend only delays detach, exactly like a partitioned peer.
    fn suspend_external(&self, error: &AttachmentError) {
        let mut state = self.byos.control.state.lock();
        let damaged = matches!(
            error,
            AttachmentError::Corrupt | AttachmentError::Conflict | AttachmentError::Reuse
        );
        if !damaged && state.verified.is_some_and(|at| at.elapsed() < GRACE) {
            return;
        }
        // The changes gate serializes transitions. Release the control-state
        // mutex before any adapter can walk the namespace or inspect status.
        let mut hidden = Vec::new();
        for entry in state.entries.values_mut() {
            if entry.paused.is_none()
                && let Some(binding) = &entry.binding
            {
                let view = self.external_view(binding.clone());
                let (ticket, was_live) = view.suspend_transition();
                entry.paused = Some(ticket);
                if was_live {
                    hidden.push(view);
                }
            }
        }
        drop(state);
        for view in hidden {
            view.invalidate_slot(ProjectedChange::Removed);
        }
    }

    async fn apply_external(self: &Arc<Self>, view: AttachmentView) {
        let removed: Vec<_> = {
            let state = self.byos.control.state.lock();
            let known = state.entries.values().map(|entry| &entry.attachment);
            known
                .filter(|old| !view.active.contains(old))
                .cloned()
                .collect()
        };
        for attachment in removed {
            self.remove_external(&attachment);
        }
        for attachment in view.active {
            let generation = attachment.generation;
            let known = self.external_state(generation, |entry| entry.credential);
            if known.is_none() {
                let holder = S3CredentialHolder::new(String::new(), String::new());
                self.install_external(
                    view.volume,
                    attachment.clone(),
                    holder,
                    ExternalCredential::Pending,
                    Contact::Unverified,
                );
            }
            // A row may reappear after a restore, and access may be granted later.
            if known != Some(ExternalCredential::Present) {
                self.load_external_credential(view.volume, attachment).await;
            }
        }
        let mut state = self.byos.control.state.lock();
        state.verified = Some(Instant::now());
        let resumed: Vec<_> = state
            .entries
            .values_mut()
            .filter_map(|entry| self.resume_external(entry))
            .collect();
        drop(state);
        for view in resumed {
            view.invalidate_slot(ProjectedChange::Added);
        }
    }

    fn external_state<T>(&self, generation: u64, read: impl FnOnce(&mut Entry) -> T) -> Option<T> {
        let mut state = self.byos.control.state.lock();
        state.entries.get_mut(&generation).map(read)
    }

    fn resume_external(&self, entry: &mut Entry) -> Option<Projection<'_, S3>> {
        if entry.credential != ExternalCredential::Present {
            return None;
        }
        let view = self.external_view(entry.binding.clone()?);
        if !view.resume_transition(entry.paused.as_ref()?, entry.identity()) {
            return None;
        }
        entry.paused = None;
        Some(view)
    }

    // Reserves the slot at once. Serving starts only with an opened credential.
    fn install_external(
        &self,
        volume: uuid::Uuid,
        attachment: Attachment,
        holder: Arc<S3CredentialHolder>,
        credential: ExternalCredential,
        contact: Contact,
    ) {
        let ticket = Arc::new(());
        let binding = self
            .external_binding(volume, &attachment, &holder, ticket.clone(), contact)
            .inspect_err(|error| tracing::warn!(%error, "external attachment not installed"))
            .ok();
        let mut entry = Entry {
            attachment,
            holder,
            binding,
            credential,
            paused: Some(ticket),
        };
        let resumed = self.resume_external(&mut entry);
        let mut state = self.byos.control.state.lock();
        state.entries.insert(entry.attachment.generation, entry);
        drop(state);
        if let Some(view) = resumed {
            view.invalidate_slot(ProjectedChange::Added);
        }
    }

    fn external_binding(
        &self,
        volume: uuid::Uuid,
        attachment: &Attachment,
        holder: &Arc<S3CredentialHolder>,
        ticket: Arc<()>,
        contact: Contact,
    ) -> VfsResult<Arc<Binding<S3>>> {
        let source = provider(&attachment.source, holder).map_err(|e| io(provider_error(e)))?;
        let name = std::str::from_utf8(&attachment.name).map_err(|_| io(ErrorKind::InvalidData))?;
        let binding = Arc::new(Binding::new(
            attachment.parent,
            name,
            volume,
            identity(attachment),
            source,
            Lifecycle::Suspended(ticket),
        )?);
        binding.report.record(contact);
        // Exchange a reservation in one step, so no local claim fits between.
        self.change_external_index(|index| index.without(RESERVED).with(binding.clone()))
            .or_else(|error| {
                self.change_external_index(|index| Ok(index.without(RESERVED)))?;
                Err(error)
            })?;
        Ok(binding)
    }

    async fn load_external_credential(
        self: &Arc<Self>,
        volume: uuid::Uuid,
        attachment: Attachment,
    ) {
        let vfs = self.clone();
        let generation = attachment.generation;
        let loaded = blocking(move || vfs.open_external_credential(volume, &attachment)).await;
        let (credential, pair) = match loaded {
            Ok(Ok(pair)) => (ExternalCredential::Present, Some(pair)),
            Ok(Err(AttachmentError::MissingCredential)) => (ExternalCredential::Missing, None),
            Ok(Err(AttachmentError::Corrupt)) => (ExternalCredential::Rejected, None),
            _ => (ExternalCredential::Pending, None),
        };
        self.external_state(generation, |entry| {
            if let Some((access, secret)) = pair {
                entry.holder.replace(access, secret);
            }
            entry.credential = credential;
        });
    }

    fn external_volume(&self) -> Result<uuid::Uuid, ExternalError> {
        let format = self
            .sync_meta()
            .get_format_info()
            .map_err(|_| ExternalError::Local)?;
        uuid::Uuid::parse_str(&format.uuid).map_err(|_| ExternalError::Local)
    }

    fn external_master_key(&self) -> AttachmentResult<VolumeMasterKey> {
        let format = self
            .sync_meta()
            .get_format_info()
            .map_err(|_| AttachmentError::Storage)?;
        let key = format.encryption.volume_master_key;
        Ok(VolumeMasterKey::from_bytes(key))
    }

    fn open_external_credential(
        &self,
        volume: uuid::Uuid,
        attachment: &Attachment,
    ) -> AttachmentResult<(String, String)> {
        let access = || {
            self.effective_access_level(attachment.parent)
                .map_err(|_| AttachmentError::Denied)
        };
        let SealedCredential { nonce, body, tag } =
            self.with_external_store(|store| store.credential(attachment, &access))?;
        let binding = sealed_identity(CredentialBinding {
            volume,
            attachment: attachment.id,
            generation: attachment.generation,
            reference: attachment.credential,
        })?;
        binding
            .open_fetched(&self.external_master_key()?, Sealed { nonce, body, tag })
            .ok()
            .and_then(|credentials| holder(&credentials))
            .ok_or(AttachmentError::Corrupt)
    }

    // The shared retirement is already committed, so nothing here may fail.
    fn remove_external(self: &Arc<Self>, attachment: &Attachment) {
        let entry = {
            let mut state = self.byos.control.state.lock();
            state.entries.remove(&attachment.generation)
        };
        let Some(entry) = entry else { return };
        entry.holder.replace(String::new(), String::new());
        let Some(binding) = entry.binding.clone() else {
            return;
        };
        let view = self.external_view(binding.clone());
        // Fence retained handles before releasing the slot. The final
        // invalidation also covers lookups crossing the index exchange.
        view.retire_transition(entry.identity());
        let _ = self.change_external_index(|index| Ok(index.without(attachment.generation)));
        view.invalidate_slot(super::ProjectedChange::Removed);
        let vfs = Arc::downgrade(self);
        self.spawn_background_task(reclaim(vfs, binding));
    }

    fn external_evidence(&self, view: &Projection<'_, S3>) -> AttachmentResult<SlotEvidence> {
        let parent = view.parent;
        let name = view.name.as_bytes();
        let failed = |_| AttachmentError::Storage;
        Ok(SlotEvidence {
            writable: self.enforce_metadata_mutation_authority(parent).is_ok(),
            parent_access: self.effective_access_level(parent).map_err(failed)?,
            occupied: view.occupied().map_err(failed)?,
            excluded: !view
                .safe_destination(policy::Slot(parent, name))
                .map_err(failed)?,
        })
    }

    fn external_slot(&self, path: &str) -> Result<(Ino, String), ExternalError> {
        let slot = self
            .namespace_resolver(crate::vfs::NamespacePathStyle::Posix)
            .resolve_parent(path)
            .map_err(|_| ExternalError::InvalidPath)?;
        let name = String::from_utf8(slot.name).map_err(|_| ExternalError::InvalidPath)?;
        super::super::validate_name(name.as_bytes()).map_err(|_| ExternalError::InvalidPath)?;
        if contains(slot.parent) || slot.parent >= super::super::FIRST_IGNORED_INO {
            return Err(ExternalError::InvalidPath);
        }
        Ok((slot.parent, name))
    }

    fn authorize_external_change(&self, parent: Ino) -> Result<(), ExternalError> {
        self.check_external_control()?;
        self.enforce_metadata_mutation_authority(parent)
            .map_err(|_| ExternalError::ReadOnly)?;
        self.enforce_public_access(parent, AccessLevel::ReadWrite)
            .map_err(|_| ExternalError::AccessDenied)
    }

    /// Whether the volume policy admits attachments and the mount could change
    /// them. Lets a client refuse before it collects any credential.
    ///
    /// # Errors
    ///
    /// Returns the reason a change would be refused now.
    pub fn check_external_control(&self) -> Result<(), ExternalError> {
        if self.read_only_mount || self.snapshot_roots.is_some() {
            return Err(ExternalError::ReadOnly);
        }
        if self.with_external_store(|store| Ok(store.activated())) == Ok(true) {
            Ok(())
        } else {
            Err(ExternalError::NotEnabled)
        }
    }

    /// Attaches a read-only external prefix at a new path of this mount.
    ///
    /// The work continues if the caller goes away, so a commit is always
    /// followed by its local installation.
    ///
    /// # Errors
    ///
    /// Nothing is stored on error, except possibly for
    /// [`AttachmentError::Ambiguous`].
    pub async fn connect_external(
        self: &Arc<Self>,
        path: String,
        source: AttachmentSource,
        credentials: Credentials,
    ) -> Result<ExternalAttachment, ExternalError> {
        let vfs = self.clone();
        tokio::spawn(async move { vfs.connect_external_now(path, source, credentials).await })
            .await
            .map_err(|_| ExternalError::Local)?
    }

    async fn connect_external_now(
        self: Arc<Self>,
        path: String,
        mut source: AttachmentSource,
        credentials: Credentials,
    ) -> Result<ExternalAttachment, ExternalError> {
        self.check_external_control()?;
        // Shared metadata stores one spelling of a prefix.
        if source.prefix.ends_with('/') {
            source.prefix.pop();
        }
        if !source.valid() {
            return Err(ExternalError::Source(Error::InvalidInput));
        }
        let pair = holder(&credentials).ok_or(ExternalError::InvalidCredentials)?;
        let holder = S3CredentialHolder::new(pair.0, pair.1);
        let checked = provider(&source, &holder).map_err(ExternalError::Source)?;
        let vfs = self.clone();
        let reservation = provider(&source, &holder).map_err(ExternalError::Source)?;
        let display_path = path.clone();
        // Refuse a taken or forbidden path before contacting the provider.
        let pending = blocking(move || {
            let (parent, name) = vfs.external_slot(&path)?;
            vfs.authorize_external_change(parent)?;
            let volume = vfs.external_volume()?;
            let pending = Arc::new(
                Binding::new(
                    parent,
                    &name,
                    volume,
                    Identity {
                        attachment: [0xff; 16],
                        generation: RESERVED,
                    },
                    reservation,
                    Lifecycle::Suspended(Arc::new(())),
                )
                .map_err(|_| ExternalError::InvalidPath)?,
            );
            vfs.check_external_slot(&pending)?;
            Ok::<_, ExternalError>(pending)
        })
        .await??;
        tokio::time::timeout(PROBE, probe(&checked))
            .await
            .map_err(|_| ExternalError::SourceTimeout)??;

        let _changes = self.byos.control.changes.lock().await;
        let _operation = self
            .try_mutating_operation_admission()
            .map_err(|_| ExternalError::Local)?;
        self.open_external_cache().await?;
        let volume = pending.volume;
        let request = AttachRequest {
            parent: pending.parent,
            name: pending.name.as_bytes().to_vec(),
            source,
        };
        let vfs = self.clone();
        let attached = blocking(move || {
            // Local creation, replacement and ancestor removal see the slot as
            // taken from here on. Re-verify authority and slot after the probe.
            vfs.change_external_index(|index| index.with(pending.clone()))
                .map_err(|_| ExternalError::Occupied)?;
            vfs.authorize_external_change(pending.parent)?;
            vfs.check_external_slot(&pending)?;
            let seal = vfs
                .external_master_key()
                .map(|master| sealer(master, credentials));
            let result = seal.and_then(|seal| {
                let view = vfs.external_view(pending.clone());
                let evidence = || vfs.external_evidence(&view);
                vfs.with_external_store(|store| store.attach(&request, &evidence, seal))
            });
            result.map_err(ExternalError::from)
        })
        .await
        .flatten();
        if attached.is_err() {
            let _ = self.change_external_index(|index| Ok(index.without(RESERVED)));
        }
        let attached = attached?;
        let fallback = ExternalAttachment {
            path: display_path.trim_start_matches('/').to_owned(),
            id: attached.id,
            generation: attached.generation,
            bucket: attached.source.bucket.clone(),
            prefix: attached.source.prefix.clone(),
            credential: ExternalCredential::Present,
            health: ExternalHealth::Healthy,
            skipped: 0,
            omission_examples: Vec::new(),
            omissions_partial: false,
        };
        let generation = attached.generation;
        self.install_external(
            volume,
            attached,
            holder,
            ExternalCredential::Present,
            Contact::Ready,
        );
        self.byos.control.state.lock().verified = Some(Instant::now());
        Ok(self
            .external_attachments()
            .into_iter()
            .find(|row| row.generation == generation)
            .unwrap_or(fallback))
    }

    fn check_external_slot(&self, pending: &Arc<Binding<S3>>) -> Result<(), ExternalError> {
        let slot = (pending.parent, key(pending.name.as_bytes()));
        let taken = self
            .byos
            .control
            .state
            .lock()
            .entries
            .values()
            .any(|entry| (entry.attachment.parent, key(&entry.attachment.name)) == slot);
        let seen = self.external_evidence(&self.external_view(pending.clone()))?;
        if taken || seen.occupied {
            return Err(ExternalError::Occupied);
        }
        if seen.excluded {
            return Err(ExternalError::InvalidPath);
        }
        Ok(())
    }

    /// Clear this mount's cached listings and stats without contacting the
    /// provider or changing the attachment, its open handles or other mounts.
    ///
    /// # Errors
    ///
    /// Requires a live, visible attachment root and an enabled mount.
    pub fn refresh_external_listing(&self, path: &str) -> Result<(), ExternalError> {
        if !self.external_attachments_enabled() {
            return Err(ExternalError::NotEnabled);
        }
        let files = self.byos.files.get().ok_or(ExternalError::NotAttached)?;
        let index = files.index.read().clone();
        let registry = registry::Registry { vfs: self, index };
        // Match the local path and folded slot. Resolving an arbitrary path through
        // the mount could load a provider directory for a nested argument.
        let path = path.trim_end_matches('/');
        let (parent, name) = path.rsplit_once('/').unwrap_or(("", path));
        let slot = key(name.as_bytes());
        for view in registry
            .views()
            .filter(|view| key(view.name.as_bytes()) == slot)
        {
            let current = self
                .resolve_tracked_directory_path(view.parent)
                .map_err(|_| ExternalError::Local)?;
            if current.as_deref() == Some(parent.as_bytes()) {
                return view.refresh().map_err(|_| ExternalError::NotAttached);
            }
        }
        Err(ExternalError::NotAttached)
    }

    /// Retires the attachment at a path. Never contacts the external source
    /// and never needs its credential.
    ///
    /// # Errors
    ///
    /// Returns [`ExternalError::NotAttached`] when nothing is attached there.
    pub async fn disconnect_external(
        self: &Arc<Self>,
        path: String,
    ) -> Result<ExternalAttachment, ExternalError> {
        let vfs = self.clone();
        tokio::spawn(async move { vfs.disconnect_external_now(path).await })
            .await
            .map_err(|_| ExternalError::Local)?
    }

    async fn disconnect_external_now(
        self: Arc<Self>,
        path: String,
    ) -> Result<ExternalAttachment, ExternalError> {
        self.check_external_control()?;
        let _changes = self.byos.control.changes.lock().await;
        let _operation = self
            .try_mutating_operation_admission()
            .map_err(|_| ExternalError::Local)?;
        self.refresh_external().await?;
        let vfs = self.clone();
        let (parent, name) = blocking(move || {
            let slot = vfs.external_slot(&path)?;
            vfs.authorize_external_change(slot.0)?;
            Ok::<_, ExternalError>(slot)
        })
        .await??;
        let slot = (parent, key(name.as_bytes()));
        let target = {
            let state = self.byos.control.state.lock();
            let mut entries = state.entries.values().map(|entry| &entry.attachment);
            entries
                .find(|a| (a.parent, key(&a.name)) == slot)
                .cloned()
                .ok_or(ExternalError::NotAttached)?
        };
        let row = self
            .external_attachments()
            .into_iter()
            .find(|row| row.generation == target.generation)
            .ok_or(ExternalError::NotAttached)?;
        let vfs = self.clone();
        let retired = target.clone();
        blocking(move || {
            // Neither a local collision nor an exclusion may block removal.
            let evidence = || {
                Ok(SlotEvidence {
                    writable: vfs.enforce_metadata_mutation_authority(parent).is_ok(),
                    parent_access: vfs
                        .effective_access_level(parent)
                        .map_err(|_| AttachmentError::Storage)?,
                    occupied: false,
                    excluded: false,
                })
            };
            vfs.with_external_store(|store| store.retire(&retired, &evidence))
        })
        .await??;
        self.remove_external(&target);
        Ok(row)
    }

    /// Active attachments visible to the mount principal, by path.
    pub fn external_attachments(&self) -> Vec<ExternalAttachment> {
        // Path and access checks read local metadata. Do not hold the state.
        let entries: Vec<_> = {
            let state = self.byos.control.state.lock();
            state
                .entries
                .values()
                .map(|entry| {
                    let paused = entry.paused.is_some();
                    let binding = entry.binding.clone();
                    (entry.attachment.clone(), entry.credential, paused, binding)
                })
                .collect()
        };
        let mut rows: Vec<_> = entries
            .into_iter()
            .filter_map(|(attachment, credential, paused, binding)| {
                self.enforce_public_access(attachment.parent, AccessLevel::ReadOnly)
                    .ok()?;
                let mut path = self
                    .resolve_tracked_directory_path(attachment.parent)
                    .ok()??;
                if !path.is_empty() {
                    path.push(b'/');
                }
                path.extend_from_slice(&attachment.name);
                let contact = binding.as_ref().map(|b| b.report.contact());
                let occupied = binding
                    .clone()
                    .is_some_and(|binding| self.external_view(binding).occupied().unwrap_or(false));
                let (skipped, omission_examples, omissions_partial) = binding
                    .and_then(|b| b.active.lock().live().ok().cloned())
                    .map(|epoch| epoch.omissions.lock().status())
                    .unwrap_or_default();
                Some(ExternalAttachment {
                    path: String::from_utf8_lossy(&path).into_owned(),
                    id: attachment.id,
                    generation: attachment.generation,
                    bucket: attachment.source.bucket,
                    prefix: attachment.source.prefix,
                    credential: if contact == Some(Contact::Rejected) {
                        ExternalCredential::Rejected
                    } else {
                        credential
                    },
                    health: match contact {
                        _ if occupied => ExternalHealth::Conflict,
                        None => ExternalHealth::Unavailable,
                        _ if credential != ExternalCredential::Present => {
                            ExternalHealth::Unavailable
                        }
                        _ if paused => ExternalHealth::Suspended,
                        Some(Contact::Ready) => ExternalHealth::Healthy,
                        Some(Contact::Unverified) => ExternalHealth::Unverified,
                        Some(_) => ExternalHealth::Unavailable,
                    },
                    skipped,
                    omission_examples,
                    omissions_partial,
                })
            })
            .collect();
        rows.sort_by(|a, b| a.path.cmp(&b.path));
        rows
    }
}

// A subsequent mount recovers an interrupted sweep from the verified active set.
async fn reclaim(vfs: Weak<StudioVfs>, binding: Arc<Binding<S3>>) {
    loop {
        let Some(vfs) = vfs.upgrade() else { return };
        let Some(files) = vfs.byos.files.get() else {
            return;
        };
        if vfs.shutdown_requested()
            || !matches!(files.cache.reclaim_retired(&binding.gate).await, Ok(true))
        {
            return;
        }
    }
}

#[cfg(test)]
pub(super) mod tests;
