//! Synchronous engine trait calls hide the transaction from the PG wrapper.
//! Capture only commits on this thread and engine, without changing trait APIs.
use super::*;
use tokio::sync::Notify;

#[derive(Clone, Copy)]
pub(super) struct MutationRange {
    engine: *const Notify,
    bounds: Option<(u64, u64)>,
}

thread_local! {
    static ACTIVE: Cell<Option<MutationRange>> = const { Cell::new(None) };
}

#[cfg(feature = "postgres")]
struct Restore(Option<MutationRange>);

#[cfg(feature = "postgres")]
impl Drop for Restore {
    fn drop(&mut self) {
        ACTIVE.set(self.0);
    }
}

impl MutationRange {
    pub(super) fn active(engine: &Notify) -> bool {
        ACTIVE
            .get()
            .is_some_and(|scope| std::ptr::eq(scope.engine, engine))
    }

    pub(super) fn record(engine: &Notify, (start, end): (u64, u64)) {
        if let Some(mut scope) = ACTIVE.get()
            && std::ptr::eq(scope.engine, engine)
        {
            scope.bounds = Some((scope.bounds.map_or(start, |range| range.0), end));
            ACTIVE.set(Some(scope));
        }
    }
}

impl RedbMetaEngine {
    #[cfg(feature = "postgres")]
    pub(crate) fn capture_mutation_range<T>(
        &self,
        mutate: impl FnOnce(&Self) -> MetaResult<T>,
    ) -> MetaResult<(T, (u64, u64))> {
        let _restore = Restore(ACTIVE.replace(Some(MutationRange {
            engine: self.invalidation_notify.as_ref(),
            bounds: None,
        })));
        let result = mutate(self)?;
        Ok((
            result,
            ACTIVE
                .get()
                .and_then(|scope| scope.bounds)
                .unwrap_or_default(),
        ))
    }
}
