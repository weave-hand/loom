//! The fail-closed paths in `service_runtime` must log the backend fault they
//! swallow — `error_response`'s bodyless 500, the `/admin/*` gate's 403, and
//! `auth.rs`'s own bare-status 500 arms (`require_auth`, the login path, and
//! the rest). Status and body bytes are unchanged — only the log is new.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Router, middleware};
use control_plane_core::{ControlPlaneError, LockoutPolicy, SubjectId};
use control_plane_memory::MemoryControlPlane;
use control_plane_testkit::{DelegatingControlPlane, FaultAcl, FaultAuth};
use http_body_util::BodyExt;
use service_runtime::{AdminState, AuthState, Subject, login_routes, protect, require_admin};
use tower::ServiceExt;
use tracing_test::traced_test;

#[tokio::test]
#[traced_test]
async fn error_response_logs_a_server_fault_and_stays_bodyless() {
    let e = ControlPlaneError::Backend("pool-exhausted-boom".into());
    let resp = service_runtime::error_response(&e);
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty(), "server-error branch stays bodyless");
    assert!(logs_contain("pool-exhausted-boom"));
    // Pin the message too: two sites now emit the same `error = %e` field shape,
    // so the detail alone would be satisfied by the other one. The message is
    // what a log-based alert keys on.
    assert!(logs_contain("control-plane fault"));
}

/// A client-error variant carries its message to the caller and must NOT be
/// logged as a server fault — the log is for faults, not for 400s.
#[tokio::test]
#[traced_test]
async fn error_response_does_not_log_a_client_error() {
    let e = ControlPlaneError::Validation("bad-role-name".into());
    let resp = service_runtime::error_response(&e);
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(
        !logs_contain("bad-role-name"),
        "client errors are not operator faults"
    );
}

fn boom() -> ControlPlaneError {
    ControlPlaneError::Backend("acl-backend-down-boom".into())
}

#[tokio::test]
#[traced_test]
async fn admin_gate_logs_a_lookup_fault_and_still_403s() {
    let state = AdminState {
        // The gate never touches `auth` on this path; a fresh memory CP is enough.
        auth: Arc::new(MemoryControlPlane::new(Duration::from_millis(300))),
        cp: Arc::new(
            DelegatingControlPlane::new(Arc::new(MemoryControlPlane::new(Duration::from_millis(
                300,
            ))))
            .with_acl(Arc::new(FaultAcl::new(boom))),
        ),
    };
    let app = Router::new()
        .route("/admin/ping", get(|| async { "pong" }))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_admin))
        .with_state(state);
    let mut req = Request::builder()
        .uri("/admin/ping")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut()
        .insert(Subject(SubjectId("alice".into())));
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        std::str::from_utf8(&body).unwrap(),
        "forbidden",
        "body contract unchanged"
    );
    assert!(
        logs_contain("acl-backend-down-boom"),
        "the swallowed fault must reach the operator"
    );
    assert!(
        logs_contain("admin role lookup fault"),
        "the message identifies which fail-closed arm fired"
    );
}

// ---------------------------------------------------------------------------
// auth.rs's own bare-status arms
// ---------------------------------------------------------------------------

fn auth_boom() -> ControlPlaneError {
    ControlPlaneError::Backend("auth-backend-down-boom".into())
}

fn fault_auth_state() -> AuthState {
    AuthState::new(
        Arc::new(FaultAuth::new(auth_boom)),
        Duration::from_secs(3600),
        LockoutPolicy::default(),
    )
}

/// `require_auth` is the gate every authenticated request passes. Under a
/// backend outage it returned a silent, bodyless 500 — the fault now reaches
/// the operator, with the wire response byte-identical.
#[tokio::test]
#[traced_test]
async fn require_auth_logs_a_resolve_fault_and_stays_bodyless() {
    let app = protect(
        Router::new().route("/ping", get(|| async { "pong" })),
        fault_auth_state(),
    );
    let req = Request::builder()
        .uri("/ping")
        .header("authorization", "Bearer some-token")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty(), "the bare-status 500 stays bodyless");
    assert!(
        logs_contain("auth-backend-down-boom"),
        "the swallowed fault must reach the operator"
    );
    assert!(logs_contain("control-plane fault"));
}

/// The login path's credential lookup is the other load-bearing arm: a Postgres
/// outage made every login a silent bodyless 500.
#[tokio::test]
#[traced_test]
async fn login_logs_a_credential_lookup_fault_and_stays_bodyless() {
    let app = login_routes(fault_auth_state());
    let req = Request::builder()
        .method("POST")
        .uri("/auth/login")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"username":"alice","password":"hunter2"}"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty(), "the bare-status 500 stays bodyless");
    assert!(
        logs_contain("auth-backend-down-boom"),
        "the swallowed fault must reach the operator"
    );
    assert!(logs_contain("control-plane fault"));
}
