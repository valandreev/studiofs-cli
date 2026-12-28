#![cfg_attr(
    not(test),
    expect(
        dead_code,
        reason = "Expansion requires the closed ADR 0024 protection gate"
    )
)]
//! Opt-in expansion only. Nothing here runs in the normal migration chain.
use crate::pg_engine::migrations::SCHEMA_ADVISORY_LOCK;
use crate::shared_metadata::byos::*;
use tokio_postgres::{Client, Transaction};

impl From<tokio_postgres::Error> for Error {
    fn from(_: tokio_postgres::Error) -> Self {
        Self::Storage
    }
}

async fn expand(client: &mut Client, _permit: &Protection) -> Result<()> {
    let tx = client.transaction().await?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SCHEMA_ADVISORY_LOCK])
        .await?;
    tx.batch_execute(
        "
CREATE TABLE IF NOT EXISTS byos_v1_state (
 vol bigint PRIMARY KEY REFERENCES volumes(vol) ON DELETE CASCADE,
 schema_version smallint NOT NULL CHECK(schema_version=1),
 revision bigint NOT NULL CHECK(revision>=0),
 floor bigint NOT NULL CHECK(floor BETWEEN 0 AND revision),
 checkpoint_head bigint NOT NULL CHECK(checkpoint_head>=0),
 image bytea NOT NULL
);
CREATE TABLE IF NOT EXISTS byos_v1_stream (
 vol bigint REFERENCES byos_v1_state(vol) ON DELETE CASCADE,
 revision bigint NOT NULL CHECK(revision>0),
 record bytea NOT NULL,
 PRIMARY KEY(vol,revision)
);",
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

struct Pg<'a> {
    client: &'a mut Client,
    volume: Id,
    _permit: &'a Protection,
}
impl Backend for Pg<'_> {
    fn execute<'a>(&'a mut self, ctx: &'a RemoteCallContext, command: Command<'a>) -> Call<'a> {
        Box::pin(async move {
            let remaining = ctx.remaining().ok_or(Error::Unavailable)?;
            tokio::select! {
                biased;
                _ = ctx.cancel.cancelled() => Err(Error::Unavailable),
                result = tokio::time::timeout(remaining, self.run(command)) => {
                    result.map_err(|_| Error::Unavailable)?
                },
            }
        })
    }
}
fn sql(n: u64) -> Result<i64> {
    n.try_into().map_err(|_| Error::Exhausted)
}
fn counter(n: i64) -> Result<u64> {
    n.try_into().map_err(|_| Error::Corrupt)
}

async fn load(tx: &Transaction<'_>, vol: i64, volume: Id, head: u64) -> Result<Stream> {
    let row = tx
        .query_opt(
            "SELECT schema_version, revision, floor, checkpoint_head, image
 FROM byos_v1_state WHERE vol=$1 FOR UPDATE",
            &[&vol],
        )
        .await?
        .ok_or(Error::Unavailable)?;
    if row.try_get::<_, i16>(0)? != 1 {
        return Err(Error::Unavailable);
    }
    let revision = counter(row.try_get(1)?)?;
    let floor = counter(row.try_get(2)?)?;
    let cut = Cut {
        volume,
        head: counter(row.try_get(3)?)?,
        revision: floor,
    };
    let checkpoint = Image::restore(cut, row.try_get(4)?)?;
    let mut tail = Vec::new();
    for row in tx
        .query(
            "SELECT revision,record FROM byos_v1_stream WHERE vol=$1 ORDER BY revision",
            &[&vol],
        )
        .await?
    {
        if counter(row.try_get(0)?)? != floor + tail.len() as u64 + 1 {
            return Err(Error::Corrupt);
        }
        tail.push(row.try_get(1)?);
    }
    Ok(Stream {
        checkpoint,
        head: Cut {
            volume,
            head,
            revision,
        },
        tail,
    })
}
impl Pg<'_> {
    async fn run(&mut self, command: Command<'_>) -> Result<Reply> {
        let tx = self.client.transaction().await?;
        let vol: i64 = tx
            .query_one(
                "SELECT vol FROM volumes WHERE uuid=$1",
                &[&uuid::Uuid::from_bytes(self.volume).to_string()],
            )
            .await?
            .try_get(0)?;
        // Match ordinary publication's lease -> metadata_state -> extension order.
        // Even a missing lease may resolve a previously committed receipt.
        let locked = if let Command::Apply(_, a) = command {
            tx.query_opt(
                "SELECT 1 FROM client_sessions WHERE vol=$1 AND session_id=$2 FOR SHARE",
                &[&vol, &a.fence.session_id.to_string()],
            )
            .await?
            .is_some()
        } else {
            false
        };
        let row = tx
            .query_one(
                "SELECT version, metadata_format_version, write_requirement, publication_epoch
 FROM metadata_state WHERE vol=$1 FOR UPDATE",
                &[&vol],
            )
            .await?;
        let head = counter(row.try_get(0)?)?;
        if let Command::Restore(cut, baseline, data) = command {
            if cut.volume != self.volume || cut.head != head {
                return Err(Error::Conflict);
            }
            let data = Image::import(cut, baseline, data)?.export()?;
            let insert = "INSERT INTO byos_v1_state
                          (vol,schema_version,revision,floor,checkpoint_head,image)
                          VALUES ($1,1,$2,$2,$3,$4) ON CONFLICT DO NOTHING";
            let inserted = tx
                .execute(insert, &[&vol, &sql(cut.revision)?, &sql(head)?, &data])
                .await?;
            if inserted != 1 {
                return Err(Error::Conflict);
            }
            tx.commit().await?;
            return Ok(Reply::Stored);
        }
        let stream = load(&tx, vol, self.volume, head).await?;
        let mut image = stream.current()?;
        let reply = match command {
            Command::Read => Reply::Stream(stream),
            Command::Checkpoint => {
                let update = "UPDATE byos_v1_state SET floor=revision,
                              checkpoint_head=$2,image=$3 WHERE vol=$1";
                tx.execute(update, &[&vol, &sql(head)?, &image.export()?])
                    .await?;
                tx.execute("DELETE FROM byos_v1_stream WHERE vol=$1", &[&vol])
                    .await?;
                Reply::Stored
            }
            Command::Apply(r, a) => {
                if let Some(id) = image.receipt(r)? {
                    return Ok(Reply::Applied(id));
                }
                if !locked {
                    return Err(Error::Denied);
                }
                a.validate(r)?;
                let event = image.prepare(r)?;
                image.advance(&event)?;
                // Reject growth that would make a checkpoint or portable recovery impossible.
                image.portable(&[])?;
                let f = &a.fence;
                if i32::from(row.try_get::<_, i16>(1)?) != i32::from(f.expected_format_version)
                    || i32::from(row.try_get::<_, i16>(2)?) > i32::from(f.write_requirement)
                    || counter(row.try_get(3)?)? != f.policy_epoch
                {
                    return Err(Error::Denied);
                }
                let revision = sql(event.revision)?;
                tx.execute(
                    "INSERT INTO byos_v1_stream(vol,revision,record) VALUES ($1,$2,$3)",
                    &[&vol, &revision, &event.wire()?],
                )
                .await?;
                if tx
                    .execute(
                        "UPDATE byos_v1_state SET revision=$2 WHERE vol=$1 AND revision=$3
AND EXISTS (SELECT 1 FROM client_sessions s WHERE s.vol=$1 AND session_id=$4 AND owner=$5
 AND fencing_token=$6 AND policy_epoch=$7 AND lease_expires_at>clock_timestamp())
AND COALESCE((SELECT policy_epoch FROM volume_protocol WHERE vol=$1),0)=$7",
                        &[
                            &vol,
                            &revision,
                            &sql(r.expected.revision)?,
                            &f.session_id.to_string(),
                            &f.session_owner,
                            &f.session_fencing_token,
                            &sql(f.policy_epoch)?,
                        ],
                    )
                    .await?
                    != 1
                {
                    return Err(Error::Denied);
                }
                Reply::Applied(event.identity)
            }
            Command::Restore(..) => return Err(Error::Conflict),
        };
        tx.commit().await?;
        Ok(reply)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::shared_metadata::byos::tests::*;
    #[tokio::test]
    #[ignore = "requires isolated loopback PG port in SFS1179_PORT"]
    async fn postgres_contract() {
        let port = std::env::var("SFS1179_PORT")
            .unwrap()
            .parse::<u16>()
            .unwrap();
        let (mut client, connection) = tokio_postgres::Config::new()
            .host("127.0.0.1")
            .port(port)
            .user("postgres")
            .connect(tokio_postgres::NoTls)
            .await
            .unwrap();
        let task = tokio::spawn(connection);
        let schema = format!("fixture_{}", uuid::Uuid::new_v4().simple());
        client.batch_execute(&format!("CREATE SCHEMA {schema}; SET search_path TO {schema};
CREATE TABLE volumes(vol bigint primary key,uuid text);
INSERT INTO volumes VALUES (1,'01010101-0101-0101-0101-010101010101');
CREATE TABLE metadata_state(vol bigint primary key,version bigint,metadata_format_version smallint,write_requirement smallint,publication_epoch bigint);
INSERT INTO metadata_state VALUES (1,4,7,1,1);
CREATE TABLE client_sessions(vol bigint,session_id text,owner text,fencing_token bigint,policy_epoch bigint,lease_expires_at timestamptz);
INSERT INTO client_sessions VALUES (1,'02020202-0202-0202-0202-020202020202','fixture',1,1,now()+interval '1 hour');
CREATE TABLE volume_protocol(vol bigint,policy_epoch bigint);
INSERT INTO volume_protocol VALUES (1,1);")).await.unwrap();
        let permit = Protection::Disposable;
        expand(&mut client, &permit).await.unwrap();
        expand(&mut client, &permit).await.unwrap();
        let (mut second, connection) = tokio_postgres::Config::new()
            .host("127.0.0.1")
            .port(port)
            .user("postgres")
            .connect(tokio_postgres::NoTls)
            .await
            .unwrap();
        let other = tokio::spawn(connection);
        second
            .batch_execute(&format!("SET search_path TO {schema}"))
            .await
            .unwrap();
        let mut first = Pg {
            client: &mut client,
            volume: start().volume,
            _permit: &permit,
        };
        let mut peer = Pg {
            client: &mut second,
            volume: start().volume,
            _permit: &permit,
        };
        contract(&mut first, &mut peer).await;
        let ctx = context();
        let s = read(&mut first, &ctx).await;
        let r = Request {
            id: [18; 16],
            expected: s.cut,
            ..attach()
        };
        peer.client
            .batch_execute("UPDATE metadata_state SET version=5")
            .await
            .unwrap();
        assert_eq!(
            submit(&mut first, &ctx, &r, &authority(&r)).await,
            Err(Error::Conflict)
        );
        let r = Request {
            expected: Cut { head: 5, ..s.cut },
            ..r
        };
        peer.client
            .batch_execute("UPDATE client_sessions SET fencing_token=2")
            .await
            .unwrap();
        assert_eq!(
            submit(&mut first, &ctx, &r, &authority(&r)).await,
            Err(Error::Denied)
        );
        assert_eq!(read(&mut peer, &ctx).await.cut, r.expected);
        peer.client
            .batch_execute("UPDATE client_sessions SET fencing_token=1")
            .await
            .unwrap();
        submit(&mut first, &ctx, &r, &authority(&r)).await.unwrap();
        peer.client
            .batch_execute("DELETE FROM byos_v1_stream")
            .await
            .unwrap();
        assert!(matches!(
            first.execute(&ctx, Command::Read).await,
            Err(Error::Corrupt)
        ));
        drop(second);
        other.await.unwrap().unwrap();
        drop(client);
        task.await.unwrap().unwrap();
    }
}

#[cfg(all(test, feature = "redis"))]
#[path = "../redis_engine/byos/portable.rs"]
mod portable;
