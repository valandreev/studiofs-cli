//! Opt-in expansion only. Nothing here runs in the normal migration chain.
use crate::pg_engine::migrations::SCHEMA_ADVISORY_LOCK;
use crate::shared_metadata::byos::*;
use tokio_postgres::{Client, Transaction};
pub(super) mod credentials;

impl From<tokio_postgres::Error> for Error {
    fn from(_: tokio_postgres::Error) -> Self {
        Self::Storage
    }
}

fn expansion_failure(error: tokio_postgres::Error) -> Error {
    if error.code() == Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE) {
        Error::Conflict
    } else {
        Error::Storage
    }
}

pub(super) async fn expand(client: &mut Client) -> Result<()> {
    let tx = client.transaction().await?;
    // Match the migration lock budget, including the schema advisory lock.
    // A busy snapshot catalog must leave the opt-in expansion retryable.
    tx.batch_execute("SET LOCAL lock_timeout = '2s'").await?;
    tx.execute("SELECT pg_advisory_xact_lock($1)", &[&SCHEMA_ADVISORY_LOCK])
        .await
        .map_err(expansion_failure)?;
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
CREATE TABLE IF NOT EXISTS byos_v1_credentials (
 vol bigint NOT NULL REFERENCES byos_v1_state(vol) ON DELETE CASCADE,
 attachment bytea NOT NULL CHECK(octet_length(attachment)=16),
 generation bigint NOT NULL CHECK(generation>0),
 cred_ref bytea NOT NULL CHECK(octet_length(cred_ref)=16),
 nonce bytea NOT NULL CHECK(octet_length(nonce)=24),
 body bytea NOT NULL CHECK(octet_length(body) BETWEEN 4 AND 131072),
 tag bytea NOT NULL CHECK(octet_length(tag)=16),
 PRIMARY KEY(vol,attachment),
 UNIQUE(vol,generation)
);
CREATE TABLE IF NOT EXISTS byos_v1_stream (
 vol bigint REFERENCES byos_v1_state(vol) ON DELETE CASCADE,
 revision bigint NOT NULL CHECK(revision>0),
 record bytea NOT NULL,
 PRIMARY KEY(vol,revision)
);",
    )
    .await
    .map_err(expansion_failure)?;
    // Install the optional snapshot extension under the same schema lock.
    // A second activated volume can reuse a complete installation. A partial
    // installation must not silently produce a legacy snapshot.
    let columns: i64 = tx
        .query_one(
            "SELECT count(*) FROM pg_attribute
             WHERE NOT attisdropped AND (
                (attrelid='snapshot_catalog'::regclass AND attname IN
                    ('root_revision','root_volume','root_proof','root_request'))
                OR (attrelid='snapshot_source_checkpoints'::regclass AND attname='root_manifest'))",
            &[],
        )
        .await
        .map_err(expansion_failure)?
        .get(0);
    match columns {
        0 => tx
            .batch_execute(super::schema::SNAPSHOT_ROOTS_SQL)
            .await
            .map_err(expansion_failure)?,
        5 => {}
        _ => return Err(Error::Corrupt),
    }
    tx.commit().await?;
    Ok(())
}

pub(super) async fn check_publication(
    tx: &Transaction<'_>,
    vol: i64,
    version: i64,
    cut: crate::shared_metadata::types::AttachmentCut,
) -> crate::MetaResult<Option<crate::shared_metadata::SharedMetadataError>> {
    use crate::MetaError;
    use crate::shared_metadata::SharedMetadataError::CasConflict;
    let found = u64::try_from(version.saturating_sub(1))
        .map_err(|_| MetaError::Storage("invalid publication head".into()))?;
    if found != cut.head {
        return Ok(Some(CasConflict {
            resource: "attachment_head",
            expected: cut.head,
            found,
        }));
    }
    let failure = |_| MetaError::Storage("cannot verify attachment revision".into());
    let expanded: bool = tx.query_one(HAS_STATE, &[]).await.map_err(failure)?.get(0);
    let revision = if expanded {
        tx.query_opt(
            "SELECT revision FROM byos_v1_state WHERE vol=$1 FOR SHARE",
            &[&vol],
        )
        .await
        .map_err(failure)?
        .map(|row| {
            u64::try_from(row.get::<_, i64>(0))
                .map_err(|_| MetaError::Storage("invalid attachment revision".into()))
        })
        .transpose()?
    } else {
        None
    };
    Ok((revision != cut.revision).then_some(CasConflict {
        resource: "attachment_revision",
        expected: cut.revision.unwrap_or_default(),
        found: revision.unwrap_or_default(),
    }))
}

pub(super) struct Pg<'a> {
    pub(super) client: &'a mut Client,
    pub(super) volume: Id,
    pub(super) seal: &'a mut credentials::Seal<'a>,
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

pub(super) const HAS_STATE: &str =
    "SELECT to_regclass(quote_ident(current_schema()) || '.byos_v1_state') IS NOT NULL";

pub(super) async fn revision(client: &Client, vol: i64) -> Result<u64> {
    if !client
        .query_one(HAS_STATE, &[])
        .await?
        .try_get::<_, bool>(0)?
    {
        return Err(Error::Absent);
    }
    let row = client
        .query_opt(
            "SELECT revision FROM byos_v1_state WHERE vol=$1 AND schema_version=1",
            &[&vol],
        )
        .await?
        .ok_or(Error::Absent)?;
    counter(row.try_get(0)?)
}

pub(super) async fn load(
    tx: &Transaction<'_>,
    vol: i64,
    volume: Id,
    head: u64,
    lock: bool,
) -> Result<Stream> {
    let expanded: bool = tx.query_one(HAS_STATE, &[]).await?.try_get(0)?;
    if !expanded {
        return Err(Error::Absent);
    }
    let query = if lock {
        "SELECT schema_version,revision,floor,checkpoint_head,image FROM byos_v1_state WHERE vol=$1 FOR UPDATE"
    } else {
        "SELECT schema_version,revision,floor,checkpoint_head,image FROM byos_v1_state WHERE vol=$1"
    };
    let row = tx.query_opt(query, &[&vol]).await?.ok_or(Error::Absent)?;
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
    // Every peer polls this. One repeatable snapshot gives a consistent cut
    // without queueing behind, or blocking, ordinary publication.
    async fn sample(&mut self) -> Result<Stream> {
        let tx = self
            .client
            .build_transaction()
            .isolation_level(tokio_postgres::IsolationLevel::RepeatableRead)
            .read_only(true)
            .start()
            .await?;
        let row = tx
            .query_one(
                "SELECT v.vol,m.version FROM volumes v JOIN metadata_state m ON m.vol=v.vol
                 WHERE v.uuid=$1",
                &[&uuid::Uuid::from_bytes(self.volume).to_string()],
            )
            .await?;
        let vol = row.try_get(0)?;
        let head = counter(row.try_get(1)?)?;
        let stream = load(&tx, vol, self.volume, head, false).await?;
        stream.current()?;
        tx.commit().await?;
        Ok(stream)
    }

    /// Current ordinary head, for the first empty image of a volume.
    pub(super) async fn head(&mut self) -> Result<u64> {
        let row = self
            .client
            .query_one(
                "SELECT m.version FROM volumes v JOIN metadata_state m ON m.vol=v.vol
                 WHERE v.uuid=$1",
                &[&uuid::Uuid::from_bytes(self.volume).to_string()],
            )
            .await?;
        counter(row.try_get(0)?)
    }

    pub(super) async fn run(&mut self, command: Command<'_>) -> Result<Reply> {
        if matches!(command, Command::Read) {
            return Ok(Reply::Stream(self.sample().await?));
        }
        let tx = self.client.transaction().await?;
        // Acquire the parent key-share lock before metadata_state on Restore so
        // the FK insert into byos_v1_state matches admin load/destroy's
        // volumes -> metadata_state lock order.
        let select_vol = if matches!(command, Command::Restore(..)) {
            "SELECT vol FROM volumes WHERE uuid=$1 FOR KEY SHARE"
        } else {
            "SELECT vol FROM volumes WHERE uuid=$1"
        };
        let vol: i64 = tx
            .query_one(
                select_vol,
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
        let stream = load(&tx, vol, self.volume, head, true).await?;
        let mut image = stream.current()?;
        let reply = match command {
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

                let f = &a.fence;
                if i32::from(row.try_get::<_, i16>(1)?) != i32::from(f.expected_format_version)
                    || i32::from(row.try_get::<_, i16>(2)?) > i32::from(f.write_requirement)
                    || counter(row.try_get(3)?)? != f.policy_epoch
                {
                    return Err(Error::Denied);
                }
                credentials::change(&tx, vol, &image, r, event.identity, self.seal).await?;
                image.advance(&event)?;
                // Reject growth that would make recovery impossible.
                image.portable(&[])?;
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
                // Peers wake through the ordinary metadata channel. Delivery
                // is transactional and the periodic poll covers a lost hint.
                tx.execute(
                    "SELECT pg_notify($1, $2)",
                    &[
                        &crate::pg_engine::PgMetaEngine::metadata_notify_channel(vol),
                        &head.to_string(),
                    ],
                )
                .await?;
                Reply::Applied(event.identity)
            }
            Command::Read | Command::Restore(..) => return Err(Error::Conflict),
        };
        tx.commit().await?;
        Ok(reply)
    }
}

#[cfg(test)]
pub(super) mod tests {
    use super::*;
    use crate::shared_metadata::byos::tests::*;
    use studiofs_data::crypto::{VolumeMasterKey, byos::Sealed};
    pub(in crate::pg_engine) async fn fixture_apply(
        client: &mut Client,
        vol: i64,
        r: &Request,
    ) -> Image {
        let a = authority(r);
        client.execute("INSERT INTO client_sessions(vol,session_id,owner,build,capabilities,policy_epoch,fencing_token,heartbeat_at,lease_expires_at)
           VALUES ($1,$2,$3,'fixture','{}',1,1,now(),now()+interval '1 hour')", &[&vol,&a.fence.session_id.to_string(),&a.fence.session_owner]).await.unwrap();
        let mut pg = Pg {
            client,
            volume: start().volume,
            seal: &mut seal,
        };
        if let Operation::Retire(id) = r.op {
            assert!(matches!(
                credentials::fetch(
                    &mut pg,
                    &context(),
                    r.expected,
                    &r.slot,
                    id,
                    crate::schema::AccessLevel::ReadOnly
                )
                .await,
                Err(Error::MissingCredential)
            ));
        }
        submit(&mut pg, r, &a).await.unwrap();
        read(&mut pg).await
    }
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
CREATE TABLE snapshot_catalog(vol bigint);
CREATE TABLE snapshot_source_checkpoints(vol bigint);
INSERT INTO volumes VALUES (1,'01010101-0101-0101-0101-010101010101');
CREATE TABLE metadata_state(vol bigint primary key,version bigint,metadata_format_version smallint,write_requirement smallint,publication_epoch bigint);
INSERT INTO metadata_state VALUES (1,4,7,1,1);
CREATE TABLE client_sessions(vol bigint,session_id text,owner text,fencing_token bigint,policy_epoch bigint,lease_expires_at timestamptz);
INSERT INTO client_sessions VALUES (1,'02020202-0202-0202-0202-020202020202','fixture',1,1,now()+interval '1 hour');
CREATE TABLE volume_protocol(vol bigint,policy_epoch bigint);
INSERT INTO volume_protocol VALUES (1,1);")).await.unwrap();
        // Another tenant later on search_path cannot supply our optional table.
        let probe = client.transaction().await.unwrap();
        probe.batch_execute(&format!("CREATE SCHEMA {schema}_other; CREATE TABLE {schema}_other.byos_v1_state(fake int); SET LOCAL search_path TO {schema}, {schema}_other")).await.unwrap();
        assert!(matches!(
            load(&probe, 1, start().volume, 4, false).await,
            Err(Error::Absent)
        ));
        assert!(
            check_publication(
                &probe,
                1,
                5,
                crate::shared_metadata::types::AttachmentCut {
                    head: 4,
                    revision: None,
                },
            )
            .await
            .unwrap()
            .is_none()
        );
        probe.rollback().await.unwrap();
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
        // Hold a reader on the last table in the expansion. The catalog
        // columns and partial index have already been created when it blocks.
        client
            .batch_execute(
                "INSERT INTO snapshot_catalog SELECT 1 FROM generate_series(1,10000);
            INSERT INTO snapshot_source_checkpoints SELECT 1 FROM generate_series(1,256)",
            )
            .await
            .unwrap();
        let reader = second.transaction().await.unwrap();
        reader
            .batch_execute("LOCK snapshot_source_checkpoints IN ACCESS SHARE MODE")
            .await
            .unwrap();
        let result = tokio::time::timeout(std::time::Duration::from_secs(6), expand(&mut client))
            .await
            .expect("expansion must bound its lock wait while the reader is active");
        assert!(
            matches!(result, Err(Error::Conflict)),
            "retryable activation refusal"
        );
        let clean: bool = client
            .query_one(
                "SELECT to_regclass('byos_v1_state') IS NULL
              AND to_regclass('snapshot_root_request') IS NULL
              AND NOT EXISTS (SELECT FROM pg_attribute WHERE attrelid='snapshot_catalog'::regclass
                AND attname='root_revision')",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert!(clean, "lock timeout must roll back the whole expansion");
        reader.rollback().await.unwrap();
        expand(&mut client).await.unwrap();
        expand(&mut client).await.unwrap();
        let rows: i64 = client
            .query_one(
                "SELECT count(*) FROM snapshot_catalog WHERE root_request IS NULL",
                &[],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(rows, 10000);
        // Reproduce admin restore's parent lock, then prove the waiting
        // first insert has not already acquired the metadata row.
        let pid: i32 = second
            .query_one("SELECT pg_backend_pid()", &[])
            .await
            .unwrap()
            .get(0);
        let admin = client.transaction().await.unwrap();
        admin
            .query_one("SELECT vol FROM volumes WHERE vol=1 FOR UPDATE", &[])
            .await
            .unwrap();
        let insert = async {
            let mut db = Pg {
                client: &mut second,
                volume: start().volume,
                seal: &mut seal,
            };
            let data = Image::empty(start()).portable(b"base").unwrap();
            db.run(Command::Restore(start(), b"base", &data))
                .await
                .unwrap();
        };
        let probe = async {
            loop {
                let blocked: bool = admin
                    .query_one(
                        "SELECT pg_backend_pid() = ANY(pg_blocking_pids($1))",
                        &[&pid],
                    )
                    .await
                    .unwrap()
                    .get(0);
                if blocked {
                    break;
                }
                tokio::task::yield_now().await;
            }
            admin
                .query_one(
                    "SELECT vol FROM metadata_state WHERE vol=1 FOR UPDATE NOWAIT",
                    &[],
                )
                .await
                .expect("extension took metadata before parent");
            admin.commit().await.unwrap();
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            tokio::join!(insert, probe);
        })
        .await
        .unwrap();
        client
            .execute("DELETE FROM byos_v1_state", &[])
            .await
            .unwrap();
        let mut first = Pg {
            client: &mut client,
            volume: start().volume,
            seal: &mut seal,
        };
        let mut peer = Pg {
            client: &mut second,
            volume: start().volume,
            seal: &mut seal,
        };
        contract(&mut first, &mut peer).await;
        let s = read(&mut first).await;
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
            submit(&mut first, &r, &authority(&r)).await,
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
            submit(&mut first, &r, &authority(&r)).await,
            Err(Error::Denied)
        );
        assert_eq!(read(&mut peer).await.cut, r.expected);
        peer.client
            .batch_execute("UPDATE client_sessions SET fencing_token=1")
            .await
            .unwrap();
        let rows: i64 = peer
            .client
            .query_one("SELECT count(*) FROM byos_v1_credentials", &[])
            .await
            .unwrap()
            .get(0);
        assert_eq!(rows, 0);
        let id = submit(&mut first, &r, &authority(&r)).await.unwrap();
        let active = read(&mut peer).await;
        use crate::schema::AccessLevel;
        assert!(matches!(
            credentials::fetch(
                &mut peer,
                &context(),
                active.cut,
                &r.slot,
                id,
                AccessLevel::NoAccess
            )
            .await,
            Err(Error::Denied)
        ));
        let encrypted = credentials::fetch(
            &mut peer,
            &context(),
            active.cut,
            &r.slot,
            id,
            AccessLevel::ReadOnly,
        )
        .await
        .unwrap();
        let dump = active.portable(b"base").unwrap();
        let checkpoint = active.export().unwrap();
        let Reply::Stream(stream) = peer.execute(&context(), Command::Read).await.unwrap() else {
            panic!()
        };
        for bytes in stream.tail.iter().chain([&dump, &checkpoint]) {
            for secret in [
                &[93; 37][..],
                &[31; 19][..],
                &encrypted.body,
                &encrypted.tag,
                &encrypted.nonce,
            ] {
                assert!(!bytes.windows(secret.len()).any(|b| b == secret));
            }
        }
        let key = binding(credentials::Key {
            volume: start().volume,
            attachment: id.attachment,
            generation: id.generation,
            reference: active.credential(&r.slot, id).unwrap(),
        });
        let opened = key
            .open_fetched(
                &VolumeMasterKey::from_bytes([42; 32]),
                Sealed {
                    nonce: encrypted.nonce,
                    body: encrypted.body,
                    tag: encrypted.tag,
                },
            )
            .unwrap();
        assert!(opened.parts() == (&[31; 19][..], &[93; 37][..]));
        let retry = submit(&mut first, &r, &authority(&r)).await.unwrap();
        assert_eq!(retry, id);
        let retire = Request {
            id: [19; 16],
            expected: active.cut,
            op: Operation::Retire(id),
            ..r.clone()
        };
        let mut denied = authority(&retire);
        denied.fence.session_fencing_token = 99;
        assert_eq!(
            submit(&mut first, &retire, &denied).await,
            Err(Error::Denied)
        );
        credentials::fetch(
            &mut peer,
            &context(),
            active.cut,
            &r.slot,
            id,
            AccessLevel::ReadOnly,
        )
        .await
        .unwrap();
        submit(&mut first, &retire, &authority(&retire))
            .await
            .unwrap();
        assert_eq!(
            peer.client
                .query_one("SELECT count(*) FROM byos_v1_credentials", &[])
                .await
                .unwrap()
                .get::<_, i64>(0),
            0
        );
        peer.client
            .batch_execute("DELETE FROM byos_v1_stream")
            .await
            .unwrap();
        assert!(matches!(
            first.execute(&context(), Command::Read).await,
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

#[test]
fn optional_attachment_probes_are_schema_scoped() {
    for source in [
        include_str!("admin/attachments.rs"),
        include_str!("snapshot_control/roots.rs"),
    ] {
        assert!(!source.contains("to_regclass('byos_v1_state')"));
    }
}
