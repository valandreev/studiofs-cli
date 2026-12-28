use super::*;
use crate::shared_metadata::byos::tests::*;
use redis::AsyncCommands;

async fn connect() -> MultiplexedConnection {
    let port = std::env::var("SFS1180_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    redis::Client::open(("127.0.0.1", port))
        .unwrap()
        .get_multiplexed_async_connection()
        .await
        .unwrap()
}
async fn peer(db: &Valkey) -> Valkey {
    Valkey {
        conn: connect().await,
        keys: db.keys.clone(),
        state: db.state.clone(),
        volume: db.volume,
        _permit: Protection::Disposable,
    }
}

async fn fixture() -> Valkey {
    let prefix = RedisKeyPrefix::new(uuid::Uuid::new_v4().simple().to_string()).unwrap();
    let mut db = Valkey::new(
        connect().await,
        &prefix,
        1,
        start().volume,
        Protection::Disposable,
    )
    .unwrap();
    db.conn
        .hset_multiple::<_, _, _, ()>(
            &db.keys.meta,
            &[
                ("volume_id", "1"),
                ("state", "active"),
                ("uuid", &db.volume.to_string()),
                ("version", "4"),
                ("publication_epoch", "1"),
                ("metadata_format_version", "7"),
                ("write_requirement", "1"),
            ],
        )
        .await
        .unwrap();
    db.conn
        .hset::<_, _, _, ()>(&db.keys.proto, "policy_epoch", 1)
        .await
        .unwrap();
    let f = authority(&attach()).fence;
    db.conn.hset::<_,_,_,()>(&db.keys.sess_data, f.session_id.to_string(),
        r#"{"owner":"fixture","active":true,"policy_epoch":1,"fencing_token":1,"lease_expires_at_ms":4000000000000}"#).await.unwrap();
    db
}
#[tokio::test]
#[ignore = "requires disposable Valkey on SFS1180_PORT"]
async fn valkey_contract() {
    let mut first = fixture().await;
    let mut peer = peer(&first).await;
    contract(&mut first, &mut peer).await;
    let ctx = context();
    let end = read(&mut peer, &ctx).await;
    let r = Request {
        id: [18; 16],
        expected: end.cut,
        ..attach()
    };
    let mut a = authority(&r);
    a.fence.session_fencing_token = 2;
    assert_eq!(submit(&mut first, &ctx, &r, &a).await, Err(Error::Denied));
    assert_eq!(read(&mut peer, &ctx).await, end);
    let valid = authority(&r);
    let (one, two) = tokio::join!(
        submit(&mut first, &ctx, &r, &valid),
        submit(&mut peer, &ctx, &r, &valid)
    );
    let identity = one.unwrap();
    assert_eq!(two, Ok(identity));
    peer.conn
        .hset::<_, _, _, ()>(&peer.keys.meta, "version", 5)
        .await
        .unwrap();
    assert_eq!(submit(&mut first, &ctx, &r, &a).await, Ok(identity));
    assert_eq!(read(&mut peer, &ctx).await.cut.head, 5);
}

#[cfg(feature = "postgres")]
pub(crate) async fn round_trip(pg: &mut dyn Backend) {
    let ctx = context();
    let mut source = fixture().await;
    let mut destination = fixture().await;
    let mut peer = peer(&source).await;
    contract(&mut source, &mut peer).await;
    let r = Request {
        id: [22; 16],
        expected: read(&mut source, &ctx).await.cut,
        ..attach()
    };
    let id = submit(&mut source, &ctx, &r, &authority(&r)).await.unwrap();
    let image = read(&mut source, &ctx).await;
    let bytes = image.portable(b"ordinary").unwrap();
    assert!(matches!(
        pg.execute(&ctx, Command::Restore(image.cut, b"wrong", &bytes))
            .await,
        Err(Error::Corrupt)
    ));
    pg.execute(&ctx, Command::Restore(image.cut, b"ordinary", &bytes))
        .await
        .unwrap();
    let restored = read(pg, &ctx).await;
    assert_eq!(restored, image);
    let mut active_copy = fixture().await;
    let bytes = restored.portable(b"ordinary").unwrap();
    active_copy
        .execute(&ctx, Command::Restore(restored.cut, b"ordinary", &bytes))
        .await
        .unwrap();
    assert_eq!(read(&mut active_copy, &ctx).await, image);
    assert_eq!(submit(pg, &ctx, &r, &authority(&r)).await, Ok(id));
    let retire = Request {
        id: [23; 16],
        expected: image.cut,
        op: Operation::Retire(id),
        ..attach()
    };
    submit(pg, &ctx, &retire, &authority(&retire))
        .await
        .unwrap();
    let end = read(pg, &ctx).await;
    let bytes = end.portable(b"ordinary").unwrap();
    destination
        .execute(&ctx, Command::Restore(end.cut, b"ordinary", &bytes))
        .await
        .unwrap();
    assert_eq!(read(&mut destination, &ctx).await, end);
    assert_eq!(
        submit(&mut destination, &ctx, &retire, &authority(&retire)).await,
        Ok(id)
    );
}

#[tokio::test]
#[ignore = "requires disposable Valkey on SFS1180_PORT"]
async fn atomic_refusal() {
    let mut db = fixture().await;
    let ctx = context();

    db.conn.lpush::<_, _, ()>(&db.state, "wrong").await.unwrap();
    assert!(matches!(
        db.execute(&ctx, Command::Read).await,
        Err(Error::Corrupt)
    ));
    assert_eq!(
        db.conn
            .lpop::<_, Option<String>>(&db.state, None)
            .await
            .unwrap()
            .as_deref(),
        Some("wrong")
    );
    let mut peer = peer(&db).await;
    contract(&mut db, &mut peer).await;
    let r = Request {
        id: [25; 16],
        expected: read(&mut db, &ctx).await.cut,
        ..attach()
    };
    let a = authority(&r);
    let before: Vec<u8> = db.conn.get(&db.state).await.unwrap();
    // Interleave an ordinary publish after staging a checkpoint at H.
    let mut stale = db.script("checkpoint");
    let image = read(&mut db, &ctx).await;
    let compact = encode(&Stream {
        head: image.cut,
        checkpoint: image,
        tail: vec![],
    })
    .unwrap();
    stale.arg(4).arg(&before).arg(&compact);
    peer.conn
        .hset::<_, _, _, ()>(&peer.keys.meta, "version", 5)
        .await
        .unwrap();
    assert_eq!(db.eval(stale).await, Err(Error::Conflict));
    assert_eq!(db.conn.get::<_, Vec<u8>>(&db.state).await.unwrap(), before);
    peer.conn
        .hset::<_, _, _, ()>(&peer.keys.meta, "version", 4)
        .await
        .unwrap();
    for (field, bad, good) in [
        ("version", "9007199254740992", "4"),
        ("publication_epoch", "2", "1"),
        ("write_requirement", "2", "1"),
        ("metadata_format_version", "8", "7"),
        ("state", "destroying", "active"),
    ] {
        db.conn
            .hset::<_, _, _, ()>(&db.keys.meta, field, bad)
            .await
            .unwrap();
        assert!(submit(&mut db, &ctx, &r, &a).await.is_err());
        assert_eq!(db.conn.get::<_, Vec<u8>>(&db.state).await.unwrap(), before);
        db.conn
            .hset::<_, _, _, ()>(&db.keys.meta, field, good)
            .await
            .unwrap();
    }
    db.conn
        .hset::<_, _, _, ()>(&db.keys.proto, "policy_epoch", 2)
        .await
        .unwrap();
    assert_eq!(submit(&mut db, &ctx, &r, &a).await, Err(Error::Denied));
    assert_eq!(db.conn.get::<_, Vec<u8>>(&db.state).await.unwrap(), before);
    db.conn
        .hset::<_, _, _, ()>(&db.keys.proto, "policy_epoch", 1)
        .await
        .unwrap();
    db.conn
        .set::<_, _, ()>(&db.keys.sess_data, "wrong")
        .await
        .unwrap();
    assert_eq!(submit(&mut db, &ctx, &r, &a).await, Err(Error::Corrupt));
    assert_eq!(db.conn.get::<_, Vec<u8>>(&db.state).await.unwrap(), before);
    db.conn
        .set::<_, _, ()>(&db.state, &before[..before.len() - 1])
        .await
        .unwrap();
    assert!(matches!(
        db.execute(&ctx, Command::Checkpoint).await,
        Err(Error::Corrupt)
    ));
    assert_eq!(
        db.conn.get::<_, Vec<u8>>(&db.state).await.unwrap(),
        before[..before.len() - 1]
    );
}
