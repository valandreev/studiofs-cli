//! One external attachment change per authenticated, negotiated connection.
use super::*;
use studiofs_data::crypto::byos::Credentials;
use studiofs_meta::attachments::AttachmentSource;
use studiofs_vfs::{ExternalError, StudioVfs};

pub(super) fn refused(failure: ByosFailure) -> DiagnosticsResponse {
    let DiagnosticsClientError { code, message } = failure.error();
    DiagnosticsResponse::Error { code, message }
}

// A commit continues when the client goes away, so its result is never lost to
// the mount. The caller still reports an unknown outcome and points to status.
async fn change(
    vfs: &Arc<StudioVfs>,
    operation: ByosOperation,
) -> Result<Option<studiofs_vfs::ExternalAttachment>, ExternalError> {
    match operation {
        ByosOperation::Check => vfs.check_external_control().map(|()| None),
        ByosOperation::Connect {
            path,
            endpoint,
            region,
            bucket,
            prefix,
            access_key,
            secret_key,
        } => {
            let credentials = Credentials::new(access_key.as_bytes(), secret_key.as_bytes())
                .map_err(|_| ExternalError::InvalidCredentials)?;
            let source = AttachmentSource {
                endpoint,
                region,
                bucket,
                prefix,
            };
            vfs.connect_external(path, source, credentials)
                .await
                .map(Some)
        }
        ByosOperation::Refresh { path } => {
            let vfs = vfs.clone();
            tokio::task::spawn_blocking(move || vfs.refresh_external_listing(&path))
                .await
                .map_err(|_| ExternalError::Local)??;
            Ok(None)
        }
        ByosOperation::Disconnect { path } => vfs.disconnect_external(path).await.map(Some),
    }
}

pub(super) async fn answer(
    source: &dyn DiagnosticsDataSource,
    operation: ByosOperation,
) -> DiagnosticsResponse {
    let Some(paths) = source.path_diagnostics() else {
        return refused(ByosFailure::Unavailable);
    };
    match change(&paths.vfs, operation).await {
        Ok(row) => DiagnosticsResponse::Byos {
            attachment: row.map(Into::into),
        },
        Err(error) => refused(error.into()),
    }
}
