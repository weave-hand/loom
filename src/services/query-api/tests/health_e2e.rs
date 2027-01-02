//! query-api's `/readyz` has two dependencies (#694): the control-plane pool
//! and a Flight handshake against the engine's UDS. Both up → 200; the engine
//! gone → 503 naming `engine`; `/livez`, checked once the engine is already
//! gone and `/readyz` has already gone 503, still reports 200 with no token
//! (liveness must not regress just because a readiness dependency failed),
//! while the governed plane in the same router still 401s.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use control_plane_postgres::fixture::PgFixture;
use e2e_support::{NoServing, probe_app};
use engine_wire::flight::FlightSqlClient;
use http_body_util::BodyExt;
use loom_test_flight::spawn_flight_uds;
use service_runtime::{READY_CHECK_TIMEOUT, ReadyCheck, pg_ready_check};
use tower::ServiceExt;

async fn get(router: axum::Router, path: &str) -> (StatusCode, Option<serde_json::Value>) {
    let res = router
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).ok())
}

/// An engine standing on its own runtime, on its own thread, so that taking it
/// away is a REAL disappearance.
///
/// `EngineGuard::drop` only calls `JoinHandle::abort` on tonic's *accept* loop,
/// and tonic serves each accepted connection on its own spawned task — so a
/// channel that is already established keeps being answered after the guard is
/// dropped. (Measured: with the engine on the test's runtime, the handshake
/// check stayed green for a full 10 s after `drop(eng)`.) Dropping the engine's
/// whole runtime kills those per-connection tasks as well, which is what a dead
/// engine process does to a client's channel.
struct RemoteEngine {
    sock: String,
    stop: tokio::sync::oneshot::Sender<()>,
    thread: std::thread::JoinHandle<()>,
}

impl RemoteEngine {
    async fn spawn(fx: &'static PgFixture, db: String, warehouse: String) -> Self {
        let (sock_tx, sock_rx) = tokio::sync::oneshot::channel();
        let (stop, stop_rx) = tokio::sync::oneshot::channel();
        let thread = std::thread::Builder::new()
            .name("health-e2e-engine".to_owned())
            .spawn(move || {
                let rt = tokio::runtime::Builder::new_multi_thread()
                    .worker_threads(2)
                    .enable_all()
                    .build()
                    .expect("engine runtime");
                rt.block_on(async move {
                    let eng = spawn_flight_uds(fx, &db, &warehouse).await;
                    sock_tx
                        .send(eng.sock.clone())
                        .expect("hand over the socket");
                    let _stopped = stop_rx.await;
                    // Guard drop: abort the accept loop and delete the socket dir.
                });
                // `rt` drops here, killing every connection task with it.
            })
            .expect("spawn the engine thread");
        let sock = sock_rx.await.expect("the engine's socket path");
        Self { sock, stop, thread }
    }

    /// Take the engine away and wait until its runtime is fully torn down.
    async fn kill(self) {
        let Self { stop, thread, .. } = self;
        let _sent = stop.send(());
        tokio::task::spawn_blocking(move || thread.join())
            .await
            .expect("join the engine thread")
            .expect("the engine thread panicked");
    }
}

/// Poll `check` until it reports the dependency unusable, under a HARD deadline
/// of 10 × [`READY_CHECK_TIMEOUT`] — never a fixed sleep, never an uncapped
/// loop. `false` means it never failed, which the caller asserts on.
async fn goes_bad(check: &Arc<dyn ReadyCheck>) -> bool {
    let deadline = tokio::time::Instant::now() + 10 * READY_CHECK_TIMEOUT;
    loop {
        // A timeout counts as "not ready" too — that is exactly how the
        // `/readyz` handler scores an over-budget check.
        let ready = tokio::time::timeout(READY_CHECK_TIMEOUT, check.check())
            .await
            .is_ok_and(|r| r.is_ok());
        if !ready {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn engine_check_fails_once_the_engine_is_gone() {
    let fx = PgFixture::shared();
    let (cp, db) = fx.fresh_db().await;
    let cp = Arc::new(cp);
    let pool = fx.pool_for(&db).await;
    let wh = tempfile::tempdir().expect("warehouse");
    let eng = RemoteEngine::spawn(fx, db, wh.path().display().to_string()).await;

    let flight = FlightSqlClient::connect(eng.sock.clone())
        .await
        .expect("connect");
    let engine_check = query_api::health::engine_ready_check(flight);
    let checks: Vec<Arc<dyn ReadyCheck>> = vec![pg_ready_check(pool), engine_check.clone()];
    let app = || probe_app(cp.clone(), Arc::new(NoServing), checks.clone());

    let (status, body) = get(app(), "/readyz").await;
    assert_eq!(status, StatusCode::OK, "both dependencies up: {body:?}");

    let (status, _) = get(app(), "/objects/Widget").await;
    assert_eq!(
        status,
        StatusCode::UNAUTHORIZED,
        "the governed plane must stay gated in the same router"
    );

    eng.kill().await;
    assert!(
        goes_bad(&engine_check).await,
        "the engine check never failed within 10 × READY_CHECK_TIMEOUT of the engine going away"
    );

    let (status, body) = get(app(), "/readyz").await;
    let body = body.expect("503 body is JSON");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["status"], "unready");
    assert_eq!(body["failed"][0]["dependency"], "engine");
    assert_eq!(
        body["failed"][0]["error"], "handshake failed",
        "the wire detail must stay redacted: /readyz is unauthenticated and may be \
         externally routed, so the tonic error (which names the engine's socket path) \
         must go to the log, never the body"
    );

    let (status, _) = get(app(), "/livez").await;
    assert_eq!(
        status,
        StatusCode::OK,
        "/livez must not depend on the engine"
    );
}
