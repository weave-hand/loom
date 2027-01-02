//! The engine's Flight `handshake` must actually answer: it is query-api's
//! dependency-free "is the engine serving?" probe (#694). The negative case
//! (engine gone -> the client errors) lives in query-api's `health_e2e`,
//! which owns the readiness check built on this call.

use control_plane_postgres::fixture::PgFixture;
use engine_wire::flight::FlightSqlClient;
use loom_test_flight::spawn_flight_uds;

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handshake_succeeds_against_a_live_engine() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("warehouse");
    let eng = spawn_flight_uds(fx, &db, &wh.path().display().to_string()).await;

    let client = FlightSqlClient::connect(&eng.sock).await.expect("connect");
    client.handshake().await.expect("live engine handshakes");
}
