//! Positioned reads for verified bindings only. There is no mounted dispatcher.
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
        self.view
            .provider
            .read_range_if_match(&self.object.identity, range)
            .await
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
    // None leaves the entire ordinary open/read/write/release pipeline to StudioVfs.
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
        if StudioVfs::write_access_requested(flags, trunc) {
            self.route(policy::Operation::Write(ino))?;
        }
        let (binding, _) = self.read_identity(ino).await?;
        Ok(Some(Handle {
            view: self,
            cache,
            ino,
            binding,
        }))
    }
}

impl Handle<'_> {
    // The bridge supplies the seek offset. No ordinary file session, writer,
    // prefetch or publication is registered. Closing simply drops this borrow.
    pub(super) async fn read(&self, offset: u64, size: u32) -> Result<Bytes, ReadError> {
        let mut failed: Option<Arc<Object<Validator>>> = None;
        loop {
            // A fresh epoch forces path resolution and an exact HEAD. Rebuild
            // the full range so the cache clips it against the new EOF.
            let epoch = self.view.epoch()?;
            let (binding, current) = self.view.read_identity(self.ino).await?;
            if binding != self.binding || !Arc::ptr_eq(&epoch, &self.view.epoch()?) {
                return Err(hidden().into());
            }
            let result = if failed
                .as_ref()
                .is_some_and(|old| old.identity.validators() == current.identity.validators())
            {
                // A lagging HEAD must not reopen the rejected warm cache.
                Err(ReadError::VersionChanged)
            } else {
                self.fetch(&epoch, &current, offset, size).await
            };

            // Keep staged bytes private until access and retirement checks pass.
            let access = self.view.access();
            let mut active = self.view.active.lock();
            let live = active
                .as_mut()
                .filter(|live| Arc::ptr_eq(live, &epoch))
                .ok_or_else(hidden)?;
            if !matches!(result, Err(ReadError::VersionChanged)) {
                access?;
                return result;
            }
            // Invalidate even on revocation or retry exhaustion. Neither may
            // leave the rejected stat available to the next read.
            *live = Epoch::new();
            access?;
            if failed.is_some() {
                return Err(ReadError::VersionChanged);
            }
            failed = Some(current);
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

#[cfg(test)]
mod tests;
