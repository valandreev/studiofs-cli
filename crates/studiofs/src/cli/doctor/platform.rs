use super::Finding;

pub(super) async fn driver() -> Finding {
    Finding::unavailable("Driver inspection unavailable.")
}
