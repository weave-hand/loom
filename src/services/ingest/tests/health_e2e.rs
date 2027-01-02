//! ingest's COMPOSED app answers `/livez` and `/readyz` with no session token
//! (#694), while the governed data plane in the same router still 401s: the
//! probes are merged as siblings of the auth routes, outside
//! `service_runtime::protect`.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use control_plane_postgres::fixture::PgFixture;
use e2e_support::{app_state, ipc_bytes, merged_app, sample_batch};
use http_body_util::BodyExt;
use tower::ServiceExt;

async fn send(app: axum::Router, req: Request<Body>) -> (StatusCode, Option<serde_json::Value>) {
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).ok())
}

fn probe(path: &str, token: Option<&str>) -> Request<Body> {
    let mut b = Request::builder().uri(path);
    if let Some(t) = token {
        b = b.header("authorization", format!("Bearer {t}"));
    }
    b.body(Body::empty()).unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn livez_and_readyz_need_no_session_token() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    // `_wh` is the warehouse TempDir — binding it keeps the Iceberg warehouse
    // alive for the whole test.
    let (pg, _pool, _wh, state) = app_state(fx, &db).await;

    for path in ["/livez", "/readyz"] {
        let (status, body) = send(merged_app(state.clone(), pg.clone()), probe(path, None)).await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{path} must need no token: {body:?}"
        );
    }

    // The same composed router still gates the data plane. POST, not GET:
    // `/datasets/:schema/:table` is registered POST-only, so a GET would 405
    // and the assertion would pass whether or not `protect` gates anything.
    let req = Request::builder()
        .method("POST")
        .uri("/datasets/s/t")
        .body(Body::from(ipc_bytes(&sample_batch())))
        .unwrap();
    let (status, _) = send(merged_app(state, pg), req).await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "the governed plane must stay gated in the same router"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn livez_and_readyz_ignore_a_garbage_bearer_token() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let (pg, _pool, _wh, state) = app_state(fx, &db).await;

    for path in ["/livez", "/readyz"] {
        let (status, _) = send(
            merged_app(state.clone(), pg.clone()),
            probe(path, Some("not-a-real-token")),
        )
        .await;
        assert_eq!(
            status,
            StatusCode::OK,
            "{path} with a bad token must not 401"
        );
    }
}
