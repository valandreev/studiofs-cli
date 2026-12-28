//! One bounded tier operation per authenticated connection.
use super::*;
use studiofs_vfs::vfs::tier::{ControlError, TierQuery};
use tokio::io::AsyncWrite;

fn error(code: &str, message: &str) -> DiagnosticsResponse {
    DiagnosticsResponse::Error {
        code: code.into(),
        message: message.into(),
    }
}

pub(super) fn unsupported() -> DiagnosticsResponse {
    error("unsupported", "tier request unsupported")
}

pub(super) async fn serve(
    paths: &paths::PathDiagnostics,
    query: TierQuery,
    reader: &mut (impl AsyncBufRead + Unpin),
    writer: &mut (impl AsyncWrite + Unpin),
) -> Result<()> {
    let permit = paths.find_slots.try_acquire();
    if paths.cancel.is_cancelled() {
        return Ok(());
    }
    let Ok(slot) = permit else {
        return find::write_reply(writer, error("busy", "mount busy")).await;
    };
    let cancel = paths.cancel.child_token();
    let child = cancel.clone();
    let vfs = paths.vfs.clone();
    let mut worker = tokio::task::spawn_blocking(move || vfs.tier_request(query, &child));
    let result = tokio::select! {
        biased;
        _=cancel.cancelled()=>None,
        _=reader.fill_buf()=>None,
        result=&mut worker=>Some(result),
    };
    cancel.cancel();
    let Some(result) = result else {
        let _ = worker.await;
        return Ok(());
    };
    drop(slot);
    let reply = match result {
        Ok(Ok(report)) => DiagnosticsResponse::Tier {
            report: Box::new(report),
        },
        Ok(Err(ControlError::Unsupported)) => unsupported(),
        _ => error("tier_unavailable", "tier scope unavailable or changed"),
    };
    tokio::select! {
        _=paths.cancel.cancelled()=>Ok(()),
        result=find::write_reply(writer,reply)=>result,
    }
}
