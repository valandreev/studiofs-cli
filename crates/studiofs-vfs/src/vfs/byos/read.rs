//! Positioned reads for verified bindings only.
use super::*;
use crate::vfs::OpenFlags;
use bytes::Bytes;
use std::ops::Range;
use studiofs_cache::byos::{self as ranges, RangeCache, Source};
use studiofs_data::store::byos::{Identity as Validator, S3};

struct Request<'a> {
    view: &'a Projection<'a, S3>,
    epoch: &'a Epoch<Validator>,
    path: &'a str,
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

    async fn read_if_match(&self, range: Range<u64>) -> Result<Bytes, Error> {
        self.view
            .authorize_request(self.epoch)
            .map_err(|_| Error::NotFound)?;
        let bytes = self
            .view
            .provider
            .read_range_if_match(&self.object.identity, range)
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
        // POSIX O_APPEND without an access mode arrives as RDONLY | APPEND.
        // Reject append intent even on an otherwise read-only external open.
        if flags.contains(OpenFlags::APPEND) || StudioVfs::write_access_requested(flags, trunc) {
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
        let mut failed: Option<Arc<Object<Validator>>> = None;
        let mut retried = false;
        loop {
            let stat = tokio::time::timeout(
                super::super::REMOTE_OBJECT_IO_TIMEOUT,
                self.view.file_stat(&epoch, self.ino),
            )
            .await
            .map_err(|_| io(ErrorKind::TimedOut))?;
            let mut rejected = None;
            let result = match stat {
                Err(error) => Err(error.into()),
                Ok(current) => {
                    self.view.access()?;
                    let result = if !Arc::ptr_eq(self.view.active.lock().live()?, &epoch) {
                        // No payload access from a stale stat. The completion
                        // fence below distinguishes refresh from reconnect.
                        Err(hidden().into())
                    } else if failed.as_ref().is_some_and(|old| {
                        old.identity.validators() == current.identity.validators()
                    }) {
                        Err(ReadError::VersionChanged)
                    } else {
                        self.fetch(&epoch, &current, offset, size).await
                    };
                    if matches!(result, Err(ReadError::VersionChanged)) {
                        rejected = Some(current);
                    }
                    result
                }
            };

            // Only a refresh on the same verified connection may restart a
            // staged read. Share the single retry with provider replacement.
            let access = self.view.access();
            let mut state = self.view.active.lock();
            let live = state.live()?;
            if !Arc::ptr_eq(&live.connection, &epoch.connection) {
                return Err(hidden().into());
            }
            if rejected.is_some() {
                // Even a revoked or exhausted request must invalidate a 412.
                *state = Lifecycle::Live(Epoch::new(epoch.connection.clone()));
                failed = rejected;
            } else if Arc::ptr_eq(live, &epoch) {
                access?;
                return result.and_then(deliver);
            }
            access?;
            if retried {
                return Err(ReadError::VersionChanged);
            }
            retried = true;
            epoch = state.live()?.clone();
        }
    }

    async fn fetch(
        &self,
        epoch: &Epoch<Validator>,
        current: &Object<Validator>,
        offset: u64,
        size: u32,
    ) -> Result<Bytes, ReadError> {
        let node = self.view.node(self.ino)?;
        let source = Request {
            view: self.view,
            epoch,
            path: &node.path,
            object: current,
        };
        let range = offset..offset.saturating_add(u64::from(size));
        tokio::time::timeout(
            super::super::REMOTE_OBJECT_IO_TIMEOUT,
            self.cache
                .read(&self.view.gate, &source, range, Bytes::copy_from_slice),
        )
        .await
        .map_err(|_| io(ErrorKind::TimedOut))?
        .map_err(|error| match error {
            ranges::Error::Provider(Error::VersionChanged) => ReadError::VersionChanged,
            other => ReadError::Cache(other),
        })
    }
}

impl From<ReadError> for VfsError {
    fn from(error: ReadError) -> Self {
        match error {
            ReadError::Vfs(error) => error,
            ReadError::VersionChanged => Self::WouldBlock,
            ReadError::Cache(error) => match error {
                ranges::Error::Retired => hidden(),
                ranges::Error::InvalidRange => Self::OperationNotSupported,
                ranges::Error::InvalidResponse => io(ErrorKind::InvalidData),
                ranges::Error::Provider(error) => io(provider_error(error)),
                ranges::Error::Interrupted => io(ErrorKind::Interrupted),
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
