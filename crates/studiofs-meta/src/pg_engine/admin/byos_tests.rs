use super::*;
use crate::pg_engine::byos::{expand, tests::fixture_apply};
use crate::shared_metadata::byos::Operation;
use crate::shared_metadata::byos::tests::{attach, start};
use crate::shared_metadata::byos::{Image, Protection};

async fn fixture() -> PgMetadataAdminBackend {
    let port = std::env::var("SFS1179_PORT")
        .unwrap()
        .parse::<u16>()
        .unwrap();
    let (client, conn) = tokio_postgres::Config::new()
        .host("127.0.0.1")
        .port(port)
        .user("postgres")
        .connect(tokio_postgres::NoTls)
        .await
        .unwrap();
    let task = tokio::spawn(async move {
        conn.await
            .map_err(|_| MetaError::Storage("fixture closed".into()))
    });
    let schema = format!("admin_{}", uuid::Uuid::new_v4().simple());
    client
        .batch_execute(&format!(
            "CREATE SCHEMA {schema}; SET search_path TO {schema}"
        ))
        .await
        .unwrap();
    PgMetadataAdminBackend {
        client,
        connection_task: AdminConnectionTask(task),
        destroy: None,
    }
}
#[tokio::test]
#[ignore = "requires isolated loopback PG port in SFS1179_PORT"]
async fn byos_admin_round_trip() {
    let mut source = fixture().await;
    let uuid = uuid::Uuid::from_bytes(start().volume).to_string();
    let format = crate::pg_engine::tests::format_info("fixture", &uuid, "", 1);
    let identity =
        validate_volume_crypto_provisioning(format.block_size, &format.encryption).unwrap();
    let vol = source
        .create_volume("fixture", &uuid, true, &identity)
        .await
        .unwrap();
    let checkpoint = postcard::to_stdvec(&crate::snapshot::ServingCheckpoint::default()).unwrap();
    source
        .seed_initial_metadata_state(vol, &checkpoint, &serde_json::to_vec(&format).unwrap())
        .await
        .unwrap();
    let ordinary = source.export_volume(vol).await.unwrap();
    let permit = Protection::Disposable;
    expand(&mut source.client, &permit).await.unwrap();
    assert_eq!(source.export_volume(vol).await.unwrap(), ordinary);
    let mut request = attach();
    request.expected.head = 0;
    let initial = Image::empty(request.expected);
    source
        .client
        .execute(
            "INSERT INTO byos_v1_state VALUES ($1,1,0,0,0,$2)",
            &[&vol, &initial.export().unwrap()],
        )
        .await
        .unwrap();
    let image = fixture_apply(&mut source.client, vol, &request).await;
    assert_eq!(
        source
            .client
            .query_one("SELECT count(*) FROM byos_v1_credentials", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        1
    );
    assert!(
        source.export_volume(vol).await.is_err(),
        "ordinary export silently dropped attachment"
    );
    let (export, pair) = export_inner(&mut source.client, vol, Some(&permit))
        .await
        .unwrap();
    let pair = pair.unwrap();
    assert_eq!(ordinary, export);
    assert!(
        source
            .restore_volume(attachments::Rows(&ordinary).restore())
            .await
            .is_err()
    );
    let mut dst = fixture().await;
    dst.provision_schema().await.unwrap();
    // An unsupported target fails after ordinary inserts. No partial registration survives.
    assert!(
        attachments::paired_restore(&mut dst.client, &export, &pair, &permit)
            .await
            .is_err()
    );
    assert_eq!(
        dst.client
            .query_one("SELECT count(*) FROM volumes", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    expand(&mut dst.client, &permit).await.unwrap();
    let mut changed = export.clone();
    changed.state.generation += 1;
    assert!(
        attachments::paired_restore(&mut dst.client, &changed, &pair, &permit)
            .await
            .is_err()
    );
    let restored = attachments::paired_restore(&mut dst.client, &export, &pair, &permit)
        .await
        .unwrap();
    assert!(
        attachments::paired_restore(&mut dst.client, &export, &pair, &permit)
            .await
            .is_err()
    );
    let tx = dst.client.transaction().await.unwrap();
    let actual = crate::pg_engine::byos::load(&tx, restored, start().volume, 0, false)
        .await
        .unwrap()
        .current()
        .unwrap();
    assert_eq!(actual, image);
    assert_eq!(
        tx.query_one("SELECT count(*) FROM byos_v1_credentials", &[])
            .await
            .unwrap()
            .get::<_, i64>(0),
        0
    );
    tx.commit().await.unwrap();
    request.id = [20; 16];
    request.expected = actual.cut;
    request.op = Operation::Retire(actual.identity(&request.slot).unwrap());
    let retired = fixture_apply(&mut dst.client, restored, &request).await;
    assert_eq!(retired.cut.revision, 2);
    Box::new(dst).close().await.unwrap();
    Box::new(source).close().await.unwrap();
}
