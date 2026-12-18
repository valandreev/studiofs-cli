use super::Finding;

pub(super) async fn metadata() -> Finding {
    Finding::unavailable("Metadata service probe unavailable.")
}

pub(super) async fn s3() -> Finding {
    Finding::unavailable("Object storage probe unavailable.")
}
