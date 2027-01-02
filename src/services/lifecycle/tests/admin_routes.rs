//! The admin listener's route contract: two routes, unauthenticated, and
//! readiness that actually flips.
//!
//! The `/metrics` case is the scope pin: loom pushes metrics over OTLP and
//! serves no scrape endpoint, so a future "while we're here, add /metrics"
//! change has to delete an assertion rather than slip in.

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use loom_lifecycle::{Readiness, admin_router};
use tower::ServiceExt;

/// `GET path` against a fresh clone of the router (`oneshot` consumes it).
async fn get(router: &Router, path: &str) -> StatusCode {
    router
        .clone()
        .oneshot(
            Request::builder()
                .uri(path)
                .body(Body::empty())
                .expect("request builds"),
        )
        .await
        .expect("router is infallible")
        .status()
}

#[tokio::test]
async fn healthz_is_ok_regardless_of_readiness() {
    let readiness = Readiness::new();
    let app = admin_router(readiness.clone());

    // Liveness answers 200 for as long as the listener serves — before readiness
    // and after. A liveness probe that tracked readiness would restart a process
    // that is merely still starting up.
    assert_eq!(get(&app, "/healthz").await, StatusCode::OK);
    readiness.mark_ready();
    assert_eq!(get(&app, "/healthz").await, StatusCode::OK);
}

#[tokio::test]
async fn readyz_is_503_until_marked_then_200() {
    let readiness = Readiness::new();
    let app = admin_router(readiness.clone());

    assert!(!readiness.is_ready());
    assert_eq!(
        get(&app, "/readyz").await,
        StatusCode::SERVICE_UNAVAILABLE,
        "an unready process must not be routed traffic"
    );

    readiness.mark_ready();

    assert!(readiness.is_ready());
    assert_eq!(get(&app, "/readyz").await, StatusCode::OK);
}

/// No `Authorization` header is sent anywhere in this file; these are the probe
/// endpoints a kubelet hits, and a kubelet carries no loom credential.
#[tokio::test]
async fn both_routes_are_unauthenticated() {
    let readiness = Readiness::new();
    readiness.mark_ready();
    let app = admin_router(readiness);

    for path in ["/healthz", "/readyz"] {
        let status = get(&app, path).await;
        assert_ne!(status, StatusCode::UNAUTHORIZED, "{path} demanded auth");
        assert_ne!(status, StatusCode::FORBIDDEN, "{path} demanded auth");
        assert_eq!(status, StatusCode::OK, "{path}");
    }
}

/// Scope pin: the admin listener is NOT a scrape endpoint, and carries nothing
/// beyond the two probe routes.
#[tokio::test]
async fn nothing_else_is_served() {
    let readiness = Readiness::new();
    readiness.mark_ready();
    let app = admin_router(readiness);

    for path in ["/metrics", "/", "/healthz/extra", "/debug"] {
        assert_eq!(
            get(&app, path).await,
            StatusCode::NOT_FOUND,
            "{path} must not be served by the admin listener"
        );
    }
}
