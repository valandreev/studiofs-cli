//! Positioned reads for verified bindings only.
use super::*;
use crate::vfs::OpenFlags;
use bytes::Bytes;
use std::ops::Range;
use studiofs_cache::byos::{self as ranges, RangeCache, Source};
use studiofs_data::store::byos::{Identity as Validator, S3};

// A read may time out in local storage or waiting for a different
// request. Only the task polling a provider future can report an outage.
tokio::task_local! {
    pub(super) static PROVIDER_IO: std::cell::Cell<bool>;
}

pub(super) async fn provider_io<T>(request: impl Future<Output = T>) -> T {
    let _ = PROVIDER_IO.try_with(|active| active.set(true));
    let result = request.await;
    let _ = PROVIDER_IO.try_with(|active| active.set(false));
    result
}

#[derive(Clone, Copy, Default)]
pub(super) struct Revalidation {
    // Keep the revision after success to fence late failures from older GETs.
    revision: uuid::Uuid,
    pending: bool,
}

impl Revalidation {
    pub(super) fn reject(&mut self) {
        self.revision = uuid::Uuid::new_v4();
        self.pending = true;
    }
}

struct Request<'a> {
    view: &'a Projection<'a, S3>,
    epoch: &'a Epoch<Validator>,
    path: &'a str,
    revalidation: Option<uuid::Uuid>,
    object: &'a Object<Validator>,
}

impl Source for Request<'_> {
    type Error = Error;

    fn object(&self) -> ranges::Object<'_> {
        let (etag, version) = self.object.identity.validators();
        ranges::Object {
            key: self.path.as_bytes(),
            etag: etag.as_bytes(),
            version: version.map(str::as_bytes),
            size: self.object.size,
        }
    }

    fn revalidation(&self) -> Option<uuid::Uuid> {
        self.revalidation
    }

    fn is_current(&self) -> bool {
        self.view.authorize_request(self.epoch).is_ok()
    }

    async fn read_if_match(&self, range: Range<u64>) -> Result<Bytes, Error> {
        let bytes = provider_io(
            self.view
                .provider
                .read_range_if_match(&self.object.identity, range),
        )
        .await;
        self.view.report.object(bytes.as_ref().err());
        bytes
    }
}

#[derive(Debug)]
pub(super) enum ReadError {
    VersionChanged,
    Vfs(VfsError),
    Cache(ranges::Error<Error>),
}

impl From<VfsError> for ReadError {
    fn from(error: VfsError) -> Self {
        Self::Vfs(error)
    }
}

pub(super) struct Handle<'a> {
    view: &'a Projection<'a, S3>,
    cache: &'a RangeCache,
    ino: Ino,
    binding: Identity,
}

impl Projection<'_, S3> {
    // Inodes are never reused. Their registry owner pins the generation.
    async fn check_open(&self, ino: Ino, flags: OpenFlags, trunc: bool) -> VfsResult<()> {
        if StudioVfs::write_access_requested(flags, trunc) {
            self.route(policy::Operation::Write(ino))?;
        }
        self.run(async |epoch| self.file_stat(epoch, ino).await.map(drop))
            .await
    }

    // None leaves the entire ordinary open/read/write/release pipeline to StudioVfs.
    #[cfg(test)]
    pub(super) async fn open<'a>(
        &'a self,
        cache: &'a RangeCache,
        ino: Ino,
        flags: OpenFlags,
        trunc: bool,
    ) -> VfsResult<Option<Handle<'a>>> {
        if !contains(ino) {
            return Ok(None);
        }
        self.check_open(ino, flags, trunc).await?;
        Ok(Some(Handle {
            view: self,
            cache,
            ino,
            binding: self.identity,
        }))
    }
}

impl Handle<'_> {
    // The bridge supplies the seek offset. No ordinary file session, writer,
    // prefetch or publication is registered. Closing simply drops this borrow.
    async fn read(&self, offset: u64, size: u32) -> Result<Bytes, ReadError> {
        self.read_with(offset, size, Ok).await
    }

    // Complete delivery while the current epoch is still protected against retirement.
    async fn read_with<T>(
        &self,
        offset: u64,
        size: u32,
        deliver: impl FnOnce(Bytes) -> Result<T, ReadError>,
    ) -> Result<T, ReadError> {
        if self.view.identity != self.binding {
            return Err(hidden().into());
        }
        let mut epoch = self.view.epoch()?;
        let node = self.view.node(self.ino)?;
        let connection = epoch.connection.clone();
        let range = offset..offset.saturating_add(u64::from(size));
        let request = async {
            let mut restarts = 2;
            // A lagging HEAD may return any validator rejected by this read.
            let mut failed: Vec<Arc<Object<Validator>>> = Vec::new();
            loop {
                let attempt = *node.revalidation.lock();
                let result = self
                    .fetch(&epoch, &node, attempt, range.clone(), &mut failed)
                    .await;
                let access = self.view.access();
                {
                    let state = self.view.active.lock();
                    let live = state.live()?;
                    if !Arc::ptr_eq(&live.connection, &connection) {
                        return Err(hidden().into());
                    }
                    let mut object = node.revalidation.lock();
                    let same_epoch = Arc::ptr_eq(live, &epoch);
                    let current = same_epoch && object.revision == attempt.revision;
                    // A late failure must leave newer flights alone. Revoke
                    // the rejected stat even on access loss or exhaustion.
                    if current
                        && matches!(
                            result,
                            Err(ReadError::VersionChanged
                                | ReadError::Cache(ranges::Error::Provider(
                                    Error::NotFound | Error::AccessDenied
                                )))
                        )
                    {
                        object.reject();
                        epoch.stats.invalidate(self.ino);
                        if matches!(
                            result,
                            Err(ReadError::Cache(ranges::Error::Provider(Error::NotFound)))
                        ) {
                            epoch.listings.invalidate(node.attr.parent);
                        }
                    }
                    access?;
                    match result {
                        Err(ReadError::Cache(
                            ranges::Error::Stale | ranges::Error::Interrupted,
                        )) => {}
                        Err(ReadError::VersionChanged) => {
                            if restarts == 0 {
                                return Err(ReadError::VersionChanged);
                            }
                            restarts -= 1;
                        }
                        Err(error) if same_epoch => return Err(error),
                        Ok((bytes, confirmed)) if current => {
                            if confirmed {
                                object.pending = false;
                            }
                            return deliver(bytes);
                        }
                        _ => {}
                    }
                    epoch = live.clone();
                }
                // Foreign refresh and cancelled owners only cost time. Drop
                // the old batch before racing to claim the next flight.
                tokio::task::yield_now().await;
            }
        };
        let request = Box::pin(request);
        PROVIDER_IO
            .scope(false.into(), async {
                match tokio::time::timeout(super::super::REMOTE_OBJECT_IO_TIMEOUT, request).await {
                    Ok(result) => result,
                    Err(_) => {
                        self.view.access()?;
                        if !Arc::ptr_eq(&self.view.active.lock().live()?.connection, &connection) {
                            return Err(hidden().into());
                        }
                        if PROVIDER_IO.with(std::cell::Cell::get) {
                            self.view.report.record(Contact::Unreachable);
                        }
                        Err(io(ErrorKind::TimedOut).into())
                    }
                }
            })
            .await
    }

    async fn fetch(
        &self,
        epoch: &Arc<Epoch<Validator>>,
        node: &Node,
        attempt: Revalidation,
        mut range: Range<u64>,
        failed: &mut Vec<Arc<Object<Validator>>>,
    ) -> Result<(Bytes, bool), ReadError> {
        let current = self.view.file_stat(epoch, self.ino).await?;
        self.view.access()?;
        let revalidation = attempt.pending.then_some(attempt.revision);
        if !Arc::ptr_eq(self.view.active.lock().live()?, epoch) {
            // The completion fence distinguishes refresh from reconnect.
            return Err(hidden().into());
        }
        if failed
            .iter()
            .any(|old| old.identity.validators() == current.identity.validators())
        {
            return Err(ReadError::VersionChanged);
        }
        // A later call may see a lagging HEAD after the earlier read
        // exhausted its retries. EOF bypasses cache claims, so confirm the
        // final chunk conditionally before accepting that size. A new
        // validator within this retry loop already supersedes the old size.
        let probe = attempt.pending
            && failed.is_empty()
            && !range.is_empty()
            && current.size > 0
            && range.start >= current.size;
        if probe {
            range = current.size - 1..current.size;
        }
        let source = Request {
            view: self.view,
            epoch,
            path: &node.path,
            object: &current,
            revalidation,
        };
        // A lagging HEAD may describe an older, empty version even
        // immediately after a 412. There is no last byte to range-read.
        let confirm_empty = attempt.pending && current.size == 0 && !range.is_empty();
        let result = if confirm_empty {
            if !source.is_current() {
                return Err(ReadError::Cache(ranges::Error::Stale));
            }
            let check =
                provider_io(self.view.provider.confirm_empty_if_match(&current.identity)).await;
            self.view.report.object(check.as_ref().err());
            check
                .map(|()| Bytes::new())
                .map_err(ranges::Error::Provider)
        } else {
            self.cache
                .read(&self.view.gate, &source, range, Bytes::copy_from_slice)
                .await
        };
        match result {
            Err(ranges::Error::Provider(Error::VersionChanged)) => {
                failed.push(current);
                Err(ReadError::VersionChanged)
            }
            Ok(_) if probe || confirm_empty => Ok((Bytes::new(), true)),
            Ok(bytes) => {
                let confirmed = !bytes.is_empty();
                Ok((bytes, confirmed))
            }
            Err(error) => Err(ReadError::Cache(error)),
        }
    }
}

impl From<ReadError> for VfsError {
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::Vfs(error) => error,
            ReadError::VersionChanged => io(ErrorKind::Other),
            ReadError::Cache(error) => match error {
                ranges::Error::Retired => hidden(),
                ranges::Error::InvalidRange => Self::OperationNotSupported,
                ranges::Error::InvalidResponse => io(ErrorKind::InvalidData),
                ranges::Error::Provider(error) => io(provider_error(error)),
                ranges::Error::Interrupted | ranges::Error::Stale => io(ErrorKind::Interrupted),
                ranges::Error::Local => io(ErrorKind::Other),
            },
        }
    }
}

impl StudioVfs {
    /// Whether an inode belongs to the reserved external attachment range.
    /// This identifies the projection only and grants no access to it.
    pub fn is_external_inode(ino: Ino) -> bool {
        contains(ino)
    }

    fn projected_file(&self, ino: Ino) -> VfsResult<(Projection<'_, S3>, &RangeCache)> {
        // A snapshot never resolves live attachments, even by a known inode.
        if self.snapshot_roots.is_some() {
            return Err(VfsError::OperationNotSupported);
        }
        let files = self
            .byos
            .files
            .get()
            .ok_or(VfsError::OperationNotSupported)?;
        let index = files.index.read().clone();
        let view = registry::Registry { vfs: self, index }.owner(ino)?;
        Ok((view, &files.cache))
    }

    pub(in crate::vfs) fn fsync_projected(&self, ino: Ino) -> VfsResult<()> {
        let (view, _) = self.projected_file(ino)?;
        view.route(policy::Operation::Fsync(ino))?;
        Ok(())
    }

    pub(in crate::vfs) fn open_projected(
        &self,
        ino: Ino,
        flags: OpenFlags,
        trunc: bool,
        existing: bool,
    ) -> VfsResult<u64> {
        let (view, _) = self.projected_file(ino)?;
        if !existing {
            view.route(policy::Operation::Write(ino))?;
            return Err(VfsError::OperationNotSupported);
        }
        view.ready(async move |view| view.check_open(ino, flags, trunc).await)?;
        // Register only the descriptor, without prefetch or writer state.
        Ok(self.handle_table.open(ino, flags, None, false).fh)
    }

    pub(in crate::vfs) async fn read_projected(
        &self,
        ino: Ino,
        offset: u64,
        size: u32,
    ) -> VfsResult<Bytes> {
        let (view, cache) = self.projected_file(ino)?;
        let handle = Handle {
            view: &view,
            cache,
            ino,
            binding: view.identity,
        };
        Ok(handle.read(offset, size).await?)
    }

    pub(in crate::vfs) async fn read_projected_into(
        &self,
        fh: Option<u64>,
        ino: Ino,
        offset: u64,
        buffer: &mut [u8],
    ) -> VfsResult<u32> {
        let validate = || {
            if let Some(fh) = fh
                && self.get_open_file(fh).is_none_or(|file| file.ino != ino)
            {
                return Err(hidden());
            }
            Ok(())
        };
        validate()?;
        let size = u32::try_from(buffer.len()).map_err(|_| VfsError::OperationNotSupported)?;
        let (view, cache) = self.projected_file(ino)?;
        let handle = Handle {
            view: &view,
            cache,
            ino,
            binding: view.identity,
        };
        Ok(handle
            .read_with(offset, size, |bytes| {
                validate()?;
                buffer[..bytes.len()].copy_from_slice(&bytes);
                Ok(bytes.len() as u32)
            })
            .await?)
    }
}

#[cfg(test)]
mod tests;
