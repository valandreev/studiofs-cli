//! Sidecar snapshots. No metadata head, publication, or policy writes.
use super::*;
use redis::aio::MultiplexedConnection;

/// Connections and their timeouts belong to the caller.
pub enum Controller<'a> {
    Postgres(&'a tokio_postgres::Client),
    Valkey(MultiplexedConnection),
}
#[derive(thiserror::Error, Debug, Eq, PartialEq)]
pub enum Error {
    #[error("demand controller unavailable")]
    Unavailable,
    #[error("invalid or oversized demand snapshot")]
    Invalid,
    #[error("demand controller busy or stale snapshot")]
    Busy,
}
pub(super) struct Batch {
    volume: Uuid,
    pub(super) stamp: i64,
    old: Vec<u8>,
    new: Vec<u8>,
}
impl Controller<'_> {
    /// Run once on a dedicated advisory schema. Valkey needs no setup.
    pub async fn initialize(&self) -> Result<(), Error> {
        if let Self::Postgres(pg) = self {
            pg.batch_execute(
                "CREATE TABLE IF NOT EXISTS studiofs_demand_v1 (
            volume text PRIMARY KEY, body bytea NOT NULL CHECK(octet_length(body)<=65536))",
            )
            .await
            .map_err(|_| Error::Unavailable)?;
        }
        Ok(())
    }
    async fn load(&mut self, volume: Uuid) -> Result<(View, Vec<u8>), Error> {
        let start = Instant::now();
        let (stamp, body): (i64, Vec<u8>) = match self {
            Self::Postgres(pg) => {
                let row = pg
                    .query_one(
                        "SELECT floor(extract(epoch FROM clock_timestamp())*1000)::bigint,
                coalesce((SELECT body FROM studiofs_demand_v1 WHERE volume=$1),''::bytea)",
                        &[&volume.to_string()],
                    )
                    .await
                    .map_err(|_| Error::Unavailable)?;
                (
                    row.try_get(0).map_err(|_| Error::Invalid)?,
                    row.try_get(1).map_err(|_| Error::Invalid)?,
                )
            }
            Self::Valkey(conn) => redis::cmd("EVAL")
                .arg(
                    "
                local t=redis.call('TIME')
                if redis.call('STRLEN',KEYS[1])>65536 then return redis.error_reply('oversize') end
                return {t[1]*1000+math.floor(t[2]/1000),redis.call('GET',KEYS[1]) or ''}",
                )
                .arg(1)
                .arg(format!("studiofs:demand:v1:{volume}"))
                .query_async(conn)
                .await
                .map_err(|_| Error::Unavailable)?,
        };
        let mut peers = Vec::new();
        let mut rest = body.as_slice();
        if !rest.is_empty() {
            rest = rest.get(16..).ok_or(Error::Invalid)?;
        }
        while !rest.is_empty() {
            if peers.len() >= PEERS {
                return Err(Error::Invalid);
            }
            let (peer, next) =
                postcard::take_from_bytes::<Peer>(rest).map_err(|_| Error::Invalid)?;
            if peers.iter().any(|p: &Peer| p.session == peer.session)
                || peer.rows.iter().flatten().any(|row| {
                    row.age > row.span
                        || matches!(row.key, RangeKey::Write { session, .. } if session != peer.session)
                })
            {
                return Err(Error::Invalid);
            }
            peers.push(peer);
            rest = next;
        }
        Ok((
            View {
                peers,
                stamp,
                start,
            },
            body,
        ))
    }
    /// One bounded controller round trip for many local point queries.
    pub async fn read(&mut self, volume: Uuid) -> Result<View, Error> {
        Ok(self.load(volume).await?.0)
    }
    pub(super) async fn prepare(&mut self, r: &Reporter) -> Result<Option<Batch>, Error> {
        let (mut view, old) = self.load(r.volume).await?;
        let stamp = view.stamp;
        // Idle reporters must not renew their place in the bounded peer set.
        // Previously submitted evidence keeps its original expiry.
        let snapshot = r.snapshot(Instant::now(), stamp);
        if snapshot.rows.iter().all(Option::is_none) {
            return Ok(None);
        }
        view.peers.retain(|p| {
            p.session != r.session && (0..60000).contains(&stamp.saturating_sub(p.stamp))
        });
        if view.peers.len() >= PEERS {
            return Err(Error::Busy);
        }
        view.peers.push(snapshot);
        // Fresh revision prevents ABA even when two snapshots have identical counts.
        let mut new = Uuid::new_v4().as_bytes().to_vec();
        for peer in view.peers {
            new.extend(postcard::to_stdvec(&peer).map_err(|_| Error::Invalid)?);
        }
        if new.len() > LIMIT {
            return Err(Error::Invalid);
        }
        Ok(Some(Batch {
            volume: r.volume,
            stamp,
            old,
            new,
        }))
    }
    /// Call periodically outside callbacks. On conflict, skip until the next tick.
    pub async fn publish(&mut self, r: &Reporter) -> Result<(), Error> {
        let _guard = r.publishing.try_lock().map_err(|_| Error::Busy)?;
        let Some(batch) = self.prepare(r).await? else {
            return Ok(());
        };
        if self.commit(&batch).await? {
            Ok(())
        } else {
            Err(Error::Busy)
        }
    }
    pub(super) async fn commit(&mut self, batch: &Batch) -> Result<bool, Error> {
        // Compare the entire bounded predecessor atomically. Only the first
        // successor wins, even after a lost reply or out-of-order delivery.
        let Batch {
            volume,
            stamp,
            old,
            new,
        } = batch;
        match self {
            Self::Postgres(pg) => {
                let volume = volume.to_string();
                let changed = if old.is_empty() {
                    pg.execute("INSERT INTO studiofs_demand_v1(volume,body)
                        SELECT $1::text,$2::bytea WHERE
                        floor(extract(epoch FROM clock_timestamp())*1000)::bigint - $3::bigint BETWEEN 0 AND 5000
                        ON CONFLICT DO NOTHING",
                        &[&volume, new, stamp],
                    ).await
                } else {
                    pg.execute("UPDATE studiofs_demand_v1 SET body=$2 WHERE volume=$1 AND body=$4 AND
                        floor(extract(epoch FROM clock_timestamp())*1000)::bigint - $3::bigint BETWEEN 0 AND 5000",
                        &[&volume, new, stamp, old],
                    ).await
                }
                .map_err(|_| Error::Unavailable)?;
                Ok(changed == 1)
            }
            Self::Valkey(conn) => redis::cmd("EVAL")
                .arg(
                    "
                local t=redis.call('TIME')
                local age=t[1]*1000+math.floor(t[2]/1000)-tonumber(ARGV[1])
                if age<0 or age>5000 or redis.call('STRLEN',KEYS[1])>65536 then return 0 end
                if (redis.call('GET',KEYS[1]) or '')~=ARGV[2] then return 0 end
                redis.call('SET',KEYS[1],ARGV[3],'PX',60000)
                return 1",
                )
                .arg(1)
                .arg(format!("studiofs:demand:v1:{volume}"))
                .arg(*stamp)
                .arg(old)
                .arg(new)
                .query_async(conn)
                .await
                .map_err(|_| Error::Unavailable),
        }
    }
}
