//! Owns PG-backed inode and client-slot allocation, delegating backend-neutral
//! local window management and watermark capture to `crate::shared_metadata::replication::allocator`.

use super::{PG_NEXT_CLIENT_SLOT_COUNTER, PgMetaEngine};
use crate::allocator_state::{AllocatorStateV1, COUNTER_LIMIT};
use crate::engine::{MetaError, MetaResult};
use crate::redb_engine::RedbMetaEngine;
use crate::shared_metadata::replication::allocator as common_allocator;
pub(super) use crate::shared_metadata::replication::allocator::AllocatorRuntime;
use std::sync::atomic::Ordering;
use tracing::warn;

pub(super) async fn reserve_client_slot_with_client(
    client: &mut tokio_postgres::Client,
    volume_id: i64,
) -> MetaResult<u64> {
    let tx = client.transaction().await.map_err(|error| {
        PgMetaEngine::classify_pg_error("postgres client-slot transaction failed", error)
    })?;
    tx.execute(
        "INSERT INTO counters (vol, name, value) VALUES ($1, $2, 0) ON CONFLICT (vol, name) DO NOTHING",
        &[&volume_id, &PG_NEXT_CLIENT_SLOT_COUNTER],
    )
    .await
    .map_err(|error| PgMetaEngine::classify_pg_error("postgres client-slot seed failed", error))?;
    let row = tx
        .query_one(
            "UPDATE counters SET value = value + 1 WHERE vol = $1 AND name = $2 RETURNING value - 1",
            &[&volume_id, &PG_NEXT_CLIENT_SLOT_COUNTER],
        )
        .await
        .map_err(|error| {
            PgMetaEngine::classify_pg_error("postgres client-slot reservation failed", error)
        })?;
    tx.commit().await.map_err(|error| {
        PgMetaEngine::classify_pg_error("postgres client-slot commit failed", error)
    })?;
    let slot: i64 = row.get(0);
    u64::try_from(slot)
        .map_err(|_| MetaError::Storage(format!("invalid negative pg client slot: {slot}")))
}

impl PgMetaEngine {
    pub(super) fn cache_client_slot(&self, slot: u64) -> MetaResult<()> {
        self.client_slot_plus_one
            .store(slot.saturating_add(1), Ordering::Release);
        let mut client_id = self
            .client_id
            .lock()
            .map_err(|_| MetaError::Storage("pg client id lock poisoned".to_string()))?;
        *client_id = format!("client-slot:{slot}");
        Ok(())
    }

    pub(super) fn ensure_client_slot_with_backend(
        local: &RedbMetaEngine,
        backend: &super::shared_backend::SharedBackendHandle,
        volume_id: i64,
    ) -> MetaResult<u64> {
        if let Some(slot) = common_allocator::load_persisted_client_slot(local)? {
            return Ok(slot);
        }
        let backend = backend.clone();
        let timeout = backend.port_deadline_budget();
        let slot = Self::run_async_once(async move {
            use crate::shared_metadata::{
                RemoteCallContext, SharedAllocatorPort, SharedMetadataError,
            };
            let ctx = RemoteCallContext::with_timeout(
                timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            backend
                .reserve_client_slot(volume_id, &ctx)
                .await
                .map_err(SharedMetadataError::into_meta_error)
        })?;
        common_allocator::persist_client_slot(local, slot)?;
        Ok(slot)
    }

    pub(super) fn ensure_client_slot_for_fresh_client(&self) -> MetaResult<()> {
        let _guard = self
            .replication_lock
            .lock()
            .map_err(|_| MetaError::Storage("pg replication lock poisoned".to_string()))?;
        let existed = common_allocator::load_persisted_client_slot(&self.local)?.is_some();
        let slot =
            Self::ensure_client_slot_with_backend(&self.local, &self.backend, self.volume_id)?;
        let backend = self.backend.clone();
        let volume_id = self.volume_id;
        self.run_async(async move {
            backend
                .ensure_client_slot_bound(volume_id, slot, !existed)
                .await
        })?;
        self.cache_client_slot(slot)
    }

    fn mint_allocator_state(&self) -> MetaResult<AllocatorStateV1> {
        #[cfg(test)]
        let hook = self
            .allocator_bootstrap_hook
            .lock()
            .map_err(|_| MetaError::Storage("allocator bootstrap hook lock poisoned".to_string()))?
            .clone();
        #[cfg(test)]
        if let Some(hook) = hook {
            return hook();
        }

        let adapter = self.shared_adapter();
        let command_timeout = self.port_deadline_budget();
        let volume_id = self.volume_id;
        Self::run_async_once(async move {
            let ctx = crate::shared_metadata::RemoteCallContext::with_timeout(
                command_timeout,
                tokio_util::sync::CancellationToken::new(),
            );
            common_allocator::mint_allocator_state_via_port(adapter.as_ref(), volume_id, &ctx).await
        })
    }

    #[cfg(test)]
    pub(super) fn bootstrap_allocator_state(&self) -> MetaResult<()> {
        self.bootstrap_allocator_state_with_local_state(self.local.read_allocator_state(), true)
    }

    pub(super) fn bootstrap_allocator_state_local_only(&self) -> MetaResult<()> {
        self.bootstrap_allocator_state_with_local_state(self.local.read_allocator_state(), false)
    }

    pub(super) fn bootstrap_allocator_state_with_local_state(
        &self,
        local_state: MetaResult<Option<AllocatorStateV1>>,
        allow_remote_recovery: bool,
    ) -> MetaResult<()> {
        let (allocator_state, loaded_state_result) = common_allocator::load_or_bootstrap_state(
            &self.local,
            local_state,
            allow_remote_recovery,
            || self.mint_allocator_state(),
        );
        let result = loaded_state_result.and_then(|state| self.activate_allocator_state(state));
        if let Err(error) = &result {
            self.inode_id_headroom_available
                .store(false, Ordering::Release);
            self.object_id_headroom_available
                .store(false, Ordering::Release);
            warn!(
                error = %error,
                volume_id = self.volume_id,
                allocator_state,
                "id_allocator_recovery_required"
            );
        };
        self.refresh_pg_sync_lifecycle_for_allocator();
        result
    }

    fn activate_allocator_state(&self, state: AllocatorStateV1) -> MetaResult<()> {
        let inode_id_headroom = state.inode.reserved_through() < COUNTER_LIMIT;
        let object_id_headroom = state.payload.reserved_through() < COUNTER_LIMIT;
        let mut runtime = self
            .allocator_runtime
            .lock()
            .map_err(|_| MetaError::Storage("allocator runtime lock poisoned".to_string()))?;
        runtime.activate(state);
        drop(runtime);
        self.inode_id_headroom_available
            .store(inode_id_headroom, Ordering::Release);
        self.object_id_headroom_available
            .store(object_id_headroom, Ordering::Release);
        Ok(())
    }

    pub(super) fn allocator_runtime_state_missing(&self) -> bool {
        self.allocator_runtime
            .lock()
            .map(|runtime| runtime.state.is_none())
            .unwrap_or(true)
    }

    #[cfg(test)]
    pub(super) fn clear_allocator_runtime_for_test(&self) {
        let mut runtime = self
            .allocator_runtime
            .lock()
            .expect("allocator runtime lock");
        runtime.state = None;
        runtime.inode_batch = 0..0;
        runtime.payload_batch = 0..0;
    }

    #[cfg(test)]
    pub(super) fn allocator_runtime_available_for_test(&self) -> bool {
        self.allocator_runtime
            .lock()
            .expect("allocator runtime lock")
            .state
            .is_some()
    }

    fn allocate_with<T>(
        &self,
        count: u32,
        inode: bool,
        take: fn(&mut AllocatorRuntime, u64, bool) -> MetaResult<Option<T>>,
    ) -> MetaResult<T> {
        AllocatorRuntime::allocate_with(
            &self.local,
            &self.allocator_runtime,
            &self.allocator_refill_lock,
            self.volume_id,
            &self.inode_id_headroom_available,
            &self.object_id_headroom_available,
            || self.refresh_pg_sync_lifecycle_for_allocator(),
            count,
            inode,
            take,
        )
    }

    fn allocate_ids(&self, count: u32, inode: bool) -> MetaResult<Vec<u64>> {
        if count == 0 {
            return Ok(Vec::new());
        }
        self.allocate_with(count, inode, AllocatorRuntime::take_ids_from_batch)
    }

    pub(super) fn allocate_id(&self, inode: bool) -> MetaResult<u64> {
        self.allocate_with(1, inode, AllocatorRuntime::take_id_from_batch)
    }

    pub(super) fn allocate_inode_ids(&self, count: u32) -> MetaResult<Vec<u64>> {
        self.allocate_ids(count, true)
    }

    pub(super) fn allocate_object_ids(&self, count: u32) -> MetaResult<Vec<u64>> {
        self.allocate_ids(count, false)
    }
}
