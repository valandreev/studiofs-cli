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
        self.run(async |epoch| {
            self.file_stat(epoch, ino).await?;
            Ok(Some(Handle {
                view: self,
                cache,
                ino,
                binding: self.identity,
            }))
        })
        .await
    }
}

impl Handle<'_> {
    // The bridge supplies the seek offset. No ordinary file session, writer,
    // prefetch or publication is registered. Closing simply drops this borrow.
    pub(super) async fn read(&self, offset: u64, size: u32) -> Result<Bytes, ReadError> {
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
                return result;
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

#[cfg(test)]
mod tests;
