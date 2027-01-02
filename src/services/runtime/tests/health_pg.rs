//! The acceptance case from #694: `/readyz` against a REAL pooled Postgres —
//! 200 live, 503 with the cluster stopped (naming `postgres`), 200 again once
//! it returns; `/livez` stays 200 throughout.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use control_plane_postgres::fixture::PgFixture;
use http_body_util::BodyExt;
use service_runtime::{health_routes, pg_ready_check};
use tower::ServiceExt;

async fn get(router: axum::Router, path: &str) -> (StatusCode, serde_json::Value) {
    let res = router
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn readyz_tracks_the_cluster_and_recovers_after_the_cluster_returns() {
    let mut fx = PgFixture::start();
    let pool = fx.pool_for("postgres").await;
    let check = pg_ready_check(pool);

    let (status, body) = get(health_routes(vec![check.clone()]), "/readyz").await;
    assert_eq!(status, StatusCode::OK, "live cluster: {body}");
    let (status, _) = get(health_routes(vec![check.clone()]), "/livez").await;
    assert_eq!(status, StatusCode::OK);

    fx.stop();
    let (status, body) = get(health_routes(vec![check.clone()]), "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["failed"][0]["dependency"], "postgres");
    assert_eq!(
        body["failed"][0]["error"], "connection check failed",
        "the wire detail must stay redacted: /readyz is unauthenticated and may be \
         externally routed, so a sqlx error (which can name the DB user, host or \
         socket path) must go to the log, never the body"
    );
    let (status, _) = get(health_routes(vec![check.clone()]), "/livez").await;
    assert_eq!(status, StatusCode::OK, "/livez must not depend on postgres");

    fx.resume();
    let (status, body) = get(health_routes(vec![check]), "/readyz").await;
    assert_eq!(status, StatusCode::OK, "readiness must not latch: {body}");
}
