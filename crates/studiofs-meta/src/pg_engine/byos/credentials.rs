//! Only this table receives sealed bytes. Never derive Debug or Serialize.
use super::*;
use crate::schema::AccessLevel;

pub(in crate::pg_engine) use crate::shared_metadata::byos::credentials::*;
pub(super) async fn change(
    tx: &Transaction<'_>,
    vol: i64,
    before: &Image,
    r: &Request,
    id: Identity,
    seal: &mut Seal<'_>,
) -> Result<()> {
    let generation = sql(id.generation)?;
    let attachment = id.attachment.as_slice();
    match &r.op {
        Operation::Attach { credential, .. } => {
            let sealed = seal(Key::new(before.cut.volume, id, *credential))?;
            let insert = "INSERT INTO byos_v1_credentials
                          (vol,attachment,generation,cred_ref,nonce,body,tag)
                          VALUES ($1,$2,$3,$4,$5,$6,$7) ON CONFLICT DO NOTHING";
            let inserted = tx
                .execute(
                    insert,
                    &[
                        &vol,
                        &attachment,
                        &generation,
                        &credential.as_slice(),
                        &sealed.nonce.as_slice(),
                        &sealed.body,
                        &sealed.tag.as_slice(),
                    ],
                )
                .await?;
            if inserted != 1 {
                return Err(Error::Conflict);
            }
        }
        Operation::Retire(_) => {
            let reference = before.credential(&r.slot, id)?;
            // A restored root can be retired with no provider key. Refuse
            // corrupt bindings instead of silently leaving an orphan.
            let delete = "DELETE FROM byos_v1_credentials
                          WHERE vol=$1 AND attachment=$2 RETURNING generation,cred_ref";
            if let Some(row) = tx.query_opt(delete, &[&vol, &attachment]).await?
                && (row.try_get::<_, i64>(0)? != generation
                    || row.try_get::<_, &[u8]>(1)? != reference)
            {
                return Err(Error::Corrupt);
            }
        }
    }
    Ok(())
}

// A caller must obtain a fresh ACL decision at this exact namespace cut.
// No slot enumeration, discovery, bootstrap, or checkpoint reads credentials.
pub(in crate::pg_engine) async fn fetch(
    pg: &mut Pg<'_>,
    ctx: &RemoteCallContext,
    cut: Cut,
    slot: &Slot,
    id: Identity,
    access: AccessLevel,
) -> Result<Envelope> {
    if access == AccessLevel::NoAccess {
        return Err(Error::Denied);
    }
    let read = async {
        let tx = pg.client.transaction().await?;
        let row = tx
            .query_one(
                "SELECT v.vol,m.version FROM volumes v JOIN metadata_state m ON m.vol=v.vol
           WHERE v.uuid=$1 FOR SHARE OF m",
                &[&uuid::Uuid::from_bytes(pg.volume).to_string()],
            )
            .await?;
        let vol = row.try_get(0)?;
        let head = counter(row.try_get(1)?)?;
        let image = load(&tx, vol, pg.volume, head, false).await?.current()?;
        if image.cut != cut {
            return Err(Error::Conflict);
        }
        let reference = image.credential(slot, id)?;
        let select = "SELECT nonce,body,tag FROM byos_v1_credentials
                      WHERE vol=$1 AND attachment=$2 AND generation=$3 AND cred_ref=$4";
        let row = tx
            .query_opt(
                select,
                &[
                    &vol,
                    &id.attachment.as_slice(),
                    &sql(id.generation)?,
                    &reference.as_slice(),
                ],
            )
            .await?
            .ok_or(Error::MissingCredential)?;
        let result = Envelope {
            nonce: row
                .try_get::<_, &[u8]>(0)?
                .try_into()
                .map_err(|_| Error::Corrupt)?,
            body: row.try_get(1)?,
            tag: row
                .try_get::<_, &[u8]>(2)?
                .try_into()
                .map_err(|_| Error::Corrupt)?,
        };
        tx.commit().await?;
        Ok(result)
    };
    tokio::select! {
        biased;
        _ = ctx.cancel.cancelled() => Err(Error::Unavailable),
        result = tokio::time::timeout(ctx.remaining().ok_or(Error::Unavailable)?, read) => {
            result.map_err(|_| Error::Unavailable)?
        },
    }
}
