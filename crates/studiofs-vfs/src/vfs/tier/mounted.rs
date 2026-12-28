//! One explicitly configured background owner per live, writable shared mount.
//! No controller connection or observer exists while waiting for configuration.
use super::{
    StudioVfs, TierPolicyStore, TierTarget,
    budget::Decision,
    dispatch::{DispatchError, Worker},
    status::{Blocked, Phase, TierStatus},
};
use crate::vfs::demand::shared::controller::Controller;
use futures::{
    FutureExt,
    future::{BoxFuture, Shared},
};
use std::{
    sync::Arc,
    time::{Duration, SystemTime, UNIX_EPOCH},
};
use studiofs_data::store::tier::{Capabilities, ExclusiveTag, RustFs};
use tokio::runtime::Handle;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

/// Owned by the mount guard, outside the backend callback and VFS.
pub struct MountedTier {
    stop: CancellationToken,
    task: Shared<BoxFuture<'static, ()>>,
    runtime: Handle,
}

impl Drop for MountedTier {
    fn drop(&mut self) {
        self.stop.cancel();
        // The mount guard can itself be inside a runtime.
        std::thread::scope(|scope| {
            scope.spawn(|| self.runtime.block_on(self.task.clone()));
        });
    }
}

impl StudioVfs {
    /// Defer even local discovery until the backend signals mount readiness.
    pub fn mounted_tier(
        self: &Arc<Self>,
        handle: &Handle,
        url: String,
        ready: tokio::sync::oneshot::Receiver<()>,
    ) -> MountedTier {
        let stop = self.state.shutdown.background_shutdown_token.child_token();
        let cancel = stop.clone();
        let vfs = self.clone();
        let task = handle.spawn(async move {
            tokio::select! {_=cancel.cancelled()=>return,r=ready=>if r.is_err(){return}}
            while !cancel.is_cancelled() && !vfs.is_shutting_down() {
                let owner = vfs.clone();
                let child = cancel.clone();
                let dsn = url.clone();
                let joined = tokio::task::spawn_blocking(move || {
                    let meta = owner.sync_meta();
                    if let Some(port) = meta.tier_policy_store()
                        && matches!(port.configured(), Ok(true))
                    {
                        Handle::current().block_on(run(&owner, port, &dsn, &child));
                    }
                })
                .await;
                if joined.is_err() {
                    break;
                }
                tokio::select! {
                    _=cancel.cancelled()=>break,
                    _=vfs.tier_runtime.changed.notified()=>(),
                    _=tokio::time::sleep(Duration::from_secs(10))=>(),
                }
            }
        });
        // WinFSP shuts the VFS down inside serve(), before the mount guard drops.
        // Both teardown orders must wait for the same worker, including its blocking pass.
        let task = async move {
            let _ = task.await;
        }
        .boxed()
        .shared();
        self.track_background_task(handle.spawn(task.clone()));
        MountedTier {
            stop,
            task,
            runtime: handle.clone(),
        }
    }
    fn publish_tier(&self, mut status: TierStatus) {
        status.updated_unix = unix(SystemTime::now());
        // Bound display age independently from the immutable evidence cache.
        status.valid_until_unix =
            status
                .updated_unix
                .zip(status.oldest_unix)
                .map(|(now, oldest)| {
                    now.saturating_add(30)
                        .min(oldest.saturating_add(super::cycle::HORIZON.as_secs()))
                        .min(status.earliest_expiry_unix.unwrap_or(u64::MAX))
                });
        *self
            .tier_runtime
            .snapshot
            .lock()
            .unwrap_or_else(|e| e.into_inner()) = status;
    }
}
fn unix(t: SystemTime) -> Option<u64> {
    t.duration_since(UNIX_EPOCH).ok().map(|d| d.as_secs())
}

enum Connection {
    Pg(tokio_postgres::Client, tokio::task::JoinHandle<()>),
    Vk(redis::aio::MultiplexedConnection),
}
impl Connection {
    async fn open(url: &str) -> Option<Self> {
        if studiofs_meta::schema::is_redis_meta_url(url) {
            use studiofs_meta::redis_transport::{RedisEndpoint, RedisPool};
            let endpoint = RedisEndpoint::parse(url).ok()?;
            let pool = RedisPool::lazy(endpoint, Default::default()).ok()?;
            let conn = pool.open_admitted(&CancellationToken::new()).await.ok()?;
            return Some(Self::Vk(conn));
        }
        let (client, driver) = studiofs_meta::connect_studiofs_postgres(url).await.ok()?;
        let session = Self::Pg(
            client,
            tokio::spawn(async move {
                let _ = driver.await;
            }),
        );
        session.controller().initialize().await.ok()?;
        Some(session)
    }
    fn controller(&self) -> Controller<'_> {
        match self {
            Self::Pg(client, _) => Controller::Postgres(client),
            Self::Vk(c) => Controller::Valkey(c.clone()),
        }
    }
}
impl Drop for Connection {
    fn drop(&mut self) {
        if let Self::Pg(_, driver) = self {
            driver.abort();
        }
    }
}

struct Lease<'a> {
    port: &'a dyn TierPolicyStore,
    token: Option<Uuid>,
}
impl Lease<'_> {
    fn release(&mut self) {
        if self.token.take().is_some() {
            let _ = self.port.release_coordinator();
        }
    }
}
impl Drop for Lease<'_> {
    fn drop(&mut self) {
        self.release()
    }
}

async fn run(vfs: &StudioVfs, port: &dyn TierPolicyStore, url: &str, stop: &CancellationToken) {
    let mut lease = Lease { port, token: None };
    let mut connection = None;
    let mut backoff = 1;
    loop {
        let mut status = TierStatus::default();
        let outcome = tokio::select! {
            biased;
            _=stop.cancelled()=>break,
            result=pass(vfs,&mut lease,url,&mut connection,&mut status)=>result,
        };
        if let Err(reason) = outcome {
            status.phase = Phase::Blocked;
            status.blocked = Some(reason);
            lease.release();
        }
        let delay = match status.phase {
            Phase::Disabled => break,
            Phase::Blocked => {
                backoff = (backoff * 2).min(30);
                backoff
            }
            Phase::Reconciling => {
                backoff = 1;
                2
            }
            _ => {
                backoff = 1;
                4
            }
        };
        if matches!(status.blocked, Some(Blocked::Demand)) {
            connection = None;
        }
        vfs.publish_tier(status);
        tokio::select! {
            _=stop.cancelled()=>break,
            _=vfs.tier_runtime.changed.notified()=>(),
            _=tokio::time::sleep(Duration::from_secs(delay))=>(),
        }
    }
    vfs.tier_runtime
        .paused
        .store(true, std::sync::atomic::Ordering::Release);
    vfs.publish_tier(TierStatus::default());
}

async fn pass(
    vfs: &StudioVfs,
    lease: &mut Lease<'_>,
    url: &str,
    connection: &mut Option<Connection>,
    status: &mut TierStatus,
) -> Result<(), Blocked> {
    let port = lease.port;
    let sample = || {
        port.sample(TierTarget::Volume)
            .map_err(|_| Blocked::Authority)
    };
    let mut volume = sample()?;
    let (Some(tier), Some((key, value))) = (volume.mapping(), volume.rustfs_tag()) else {
        return Ok(());
    };
    status.target_bytes = volume.hot_quota().map(|n| n.get());
    let caps = Capabilities {
        tag: Some(ExclusiveTag {
            key: key.clone(),
            value: value.clone(),
        }),
        rustfs: Some(RustFs {
            version: "1.1.0".into(),
            tier: tier.into(),
            restore: true,
        }),
        ..Default::default()
    };
    let uuid = Uuid::parse_str(volume.volume_uuid()).map_err(|_| Blocked::Authority)?;
    if volume.volume_uuid() != vfs.data_write.volume_uuid() {
        return Err(Blocked::Authority);
    }
    if status.target_bytes.is_some() {
        vfs.tier_runtime
            .paused
            .store(false, std::sync::atomic::Ordering::Release);
        let reporter = vfs
            .enable_local_demand()
            .share(uuid)
            .ok_or(Blocked::Authority)?;
        let published = tokio::time::timeout(Duration::from_secs(2), async {
            if connection.is_none() {
                *connection = Connection::open(url).await;
            }
            connection
                .as_ref()?
                .controller()
                .publish(reporter)
                .await
                .ok()
        })
        .await
        .ok()
        .flatten()
        .is_some();
        if !published {
            *connection = None;
            status.blocked = Some(Blocked::Demand);
        }
    } else {
        *connection = None;
        vfs.tier_runtime
            .paused
            .store(true, std::sync::atomic::Ordering::Release);
    }
    if let Some(token) = lease.token
        && port.validate(&volume, token).is_err()
    {
        lease.release()
    }
    if lease.token.is_none() {
        if !port.acquire_coordinator().map_err(|_| Blocked::Authority)? {
            status.phase = Phase::Standby;
            return Ok(());
        }
        let claim = port.compare_and_set(&volume, studiofs_meta::tier::TierChange::Claim);
        let Some(token) = claim.ok().and_then(|c| c.claimed) else {
            let _ = port.release_coordinator();
            return Err(Blocked::Authority);
        };
        lease.token = Some(token);
        let next = sample()?;
        if volume.cut().checked_add(1) != Some(next.cut()) {
            return Err(Blocked::Authority);
        }
        volume = next;
    }
    let token = lease.token.ok_or(Blocked::Authority)?;
    port.check_coordinator().map_err(|_| Blocked::Authority)?;
    port.validate(&volume, token)
        .map_err(|_| Blocked::Authority)?;
    let provider = vfs
        .data_write
        .tier_provider(caps.clone())
        .map_err(|_| Blocked::Provider)?;
    tokio::time::timeout(Duration::from_secs(8), provider.check_rule())
        .await
        .map_err(|_| Blocked::Provider)?
        .map_err(|_| Blocked::Provider)?;
    status.rustfs_1_1_0_verified = true;
    status.phase = Phase::Scanning;
    vfs.publish_tier(status.clone());
    let worker = Worker {
        port,
        token,
        store: &vfs.data_write,
        capabilities: caps,
    };
    let mut controller = connection.as_ref().map(Connection::controller);
    let result = worker
        .scheduled_cycle(controller.as_mut())
        .await
        .map_err(|e| match e {
            DispatchError::Provider(_) => Blocked::Provider,
            _ => Blocked::Authority,
        })?;
    let current = sample()?;
    if current.cut() != result.cut {
        status.phase = Phase::Reconciling;
        return Ok(());
    }
    status.phase = Phase::Observed;
    if result.demand_unavailable {
        status.blocked = Some(Blocked::Demand)
    } else if result.constrained {
        status.blocked = Some(Blocked::Protected)
    } else if result.decision == Decision::Refresh {
        status.blocked = Some(Blocked::Uncertain)
    }
    status.cut = Some(result.cut);
    status.oldest_unix = unix(result.observed);
    status.hot_bytes = Some(result.hot);
    status.remote_bytes = Some(result.remote);
    status.pending_bytes = Some(result.pending);
    status.unknown_bytes = Some(result.unknown);
    status.restored_keys = Some(result.restored);
    status.earliest_expiry_unix = result.expiry.and_then(unix);
    status.requested_cold_keys = Some(result.requested_cold);
    status.requested_hot_keys = Some(result.requested_hot);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    async fn expect_tls(postgres: bool) {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let url = if postgres {
            format!("postgres://fixture@{addr}/fixture?sslmode=require")
        } else {
            format!("rediss://{addr}/0")
        };
        let probe = async {
            let (mut socket, _) = listener.accept().await.unwrap();
            if postgres {
                assert_eq!(socket.read_u64().await.unwrap(), (8_u64 << 32) | 80877103);
                socket.write_all(b"S").await.unwrap();
            }
            assert_eq!(socket.read_u8().await.unwrap(), 22, "TLS handshake");
        };
        tokio::time::timeout(Duration::from_secs(5), async {
            tokio::select! {
                result = Connection::open(&url) => panic!("ended before handshake, connected={}", result.is_some()),
                () = probe => (),
            }
        }).await.unwrap();
    }

    #[tokio::test]
    async fn mounted_tier_requires_postgres_tls() {
        expect_tls(true).await;
    }

    #[tokio::test]
    async fn mounted_tier_requires_valkey_tls() {
        expect_tls(false).await;
    }

    #[test]
    fn mounted_tier_drains_when_backend_shuts_down_vfs_before_guard_drop() {
        let tmp = tempfile::tempdir().unwrap();
        let (rt, vfs, _meta) = crate::vfs::tests::make_unstarted_test_vfs(&tmp, "tier-shutdown");
        let (tx, rx) = tokio::sync::oneshot::channel();
        let guard = vfs.mounted_tier(rt.handle(), String::new(), rx);
        tx.send(()).unwrap();
        rt.block_on(vfs.shutdown(Duration::ZERO)).unwrap();
        assert!(guard.stop.is_cancelled());
        assert!(guard.task.peek().is_some());
        drop(guard);
    }

    #[test]
    fn mounted_tier_stops_before_readiness_and_bounds_local_evidence() {
        let tmp = tempfile::tempdir().unwrap();
        let (rt, vfs, _meta) = crate::vfs::tests::make_unstarted_test_vfs(&tmp, "tier-guard");
        let before = Arc::strong_count(&vfs);
        let (tx, rx) = tokio::sync::oneshot::channel();
        let guard = vfs.mounted_tier(rt.handle(), String::new(), rx);
        drop(guard);
        assert!(tx.send(()).is_err());
        assert_eq!(Arc::strong_count(&vfs), before);
        assert!(vfs.local_demand.get().is_none());
        assert_eq!(vfs.tier_status().phase, Phase::Disabled);
        let now = unix(SystemTime::now()).unwrap();
        for (oldest, expiry, expected) in [
            (now, Some(now + 8), now + 8),
            (now - 86400 + 12, None, now + 12),
        ] {
            vfs.publish_tier(TierStatus {
                phase: Phase::Observed,
                oldest_unix: Some(oldest),
                earliest_expiry_unix: expiry,
                ..Default::default()
            });
            let row = serde_json::to_value(vfs.tier_status()).unwrap();
            assert_eq!(row["valid_until_unix"], expected);
        }
    }
}
