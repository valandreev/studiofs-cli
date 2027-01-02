// Loaded under pg_engine::byos for private access to the gated adapter.
use super::*;
use crate::shared_metadata::byos::tests::*;

#[tokio::test]
#[ignore = "requires disposable PostgreSQL and Valkey on SFS1179_PORT and SFS1180_PORT"]
async fn portable_round_trip() {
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
    expand(&mut client).await.unwrap();
    let mut pg = Pg {
        client: &mut client,
        volume: start().volume,
        seal: &mut seal,
    };
    crate::redis_engine::byos::tests::round_trip(&mut pg).await;
    drop(client);
    task.await.unwrap().unwrap();
}
