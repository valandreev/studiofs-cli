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
    object: Arc<Object<Validator>>,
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
        let (_, object) = self.read_identity(ino).await?;
        Ok(Some(Handle {
            view: self,
            cache,
            ino,
            object,
        }))
    }
}

impl Handle<'_> {
    // The bridge supplies the seek offset. No ordinary file session, writer,
    // prefetch or publication is registered. Closing simply drops this borrow.
    pub(super) async fn read(&self, offset: u64, size: u32) -> Result<Bytes, ReadError> {
        let epoch = self.view.epoch()?;
        let (_, current) = self.view.read_identity(self.ino).await?;
        if !Arc::ptr_eq(&epoch, &self.view.epoch()?) {
            return Err(hidden().into());
        }
        if current.size != self.object.size
            || current.identity.validators() != self.object.identity.validators()
        {
            return Err(ReadError::VersionChanged);
        }
        let node = self.view.node(self.ino)?;
        let source = Request {
            view: self.view,
            epoch: &epoch,
            path: &node.path,
            object: &current,
        };
        let range = offset..offset.saturating_add(u64::from(size));
        let result = tokio::time::timeout(
            super::super::REMOTE_OBJECT_IO_TIMEOUT,
            self.cache
                .read(&self.view.gate, &source, range, Bytes::copy_from_slice),
        )
        .await;
        // Keep staged bytes private until the post-I/O ACL and epoch checks pass.
        let access = self.view.access();
        let mut active = self.view.active.lock();
        let live = active
            .as_mut()
            .filter(|live| Arc::ptr_eq(live, &epoch))
            .ok_or_else(hidden)?;
        // A changed object invalidates this epoch even when the caller lost
        // access in flight. Restoring access must not resurrect a warm hit.
        if matches!(
            result,
            Ok(Err(ranges::Error::Provider(Error::VersionChanged)))
        ) {
            *live = Epoch::new();
            access?;
            return Err(ReadError::VersionChanged);
        }
        access?;
        result
            .map_err(|_| io(ErrorKind::TimedOut))?
            .map_err(ReadError::Cache)
    }
}

#[cfg(test)]
mod tests;
