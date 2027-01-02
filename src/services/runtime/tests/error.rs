//! The shared internal-fault contract: opaque 500 body, detail logged
//! server-side at render time, context logged with it.

use axum::http::StatusCode;
use axum::response::IntoResponse;
use http_body_util::BodyExt;
use service_runtime::Fault;
use tracing_test::traced_test;

async fn render(f: Fault) -> (StatusCode, String) {
    let resp = f.into_response();
    let status = resp.status();
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn renders_opaque_500() {
    let (status, body) = render(Fault::new("widget read fault", "detail-boom")).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body, "internal error");
}

#[tokio::test]
async fn detail_never_reaches_the_body() {
    let (_, body) = render(Fault::new(
        "widget read fault",
        "secret-table.secret_column",
    ))
    .await;
    assert!(
        !body.contains("secret-table"),
        "detail must not leak to the client"
    );
}

/// A realistic sqlx/ControlPlaneError Display is multi-line and quoted; it must
/// not corrupt the opaque body.
#[tokio::test]
async fn gnarly_detail_still_renders_clean() {
    let (status, body) = render(Fault::new("widget read fault", "line one\nline \"two\"")).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body, "internal error");
}

#[tokio::test]
#[traced_test]
async fn logs_detail_and_context_at_render() {
    let (_, _) = render(Fault::new("widget read fault", "detail-boom")).await;
    assert!(
        logs_contain("detail-boom"),
        "detail must be logged for operators"
    );
    assert!(
        logs_contain("widget read fault"),
        "context must be logged with it"
    );
}

/// The fault event rides a fixed `loom::fault` target, deliberately not the
/// calling service's (or this module's) path, so operator greps and `RUST_LOG`
/// directives stay stable across services and refactors.
#[tokio::test]
#[traced_test]
async fn event_target_is_pinned_to_loom_fault() {
    let (_, _) = render(Fault::new("widget read fault", "detail-boom")).await;
    assert!(
        logs_contain("loom::fault"),
        "the fault event must be emitted under the fixed loom::fault target"
    );
}

/// ingest carries an unrendered `Fault` inside its error variant, so construction
/// must be silent — logging belongs to `into_response`, once.
#[tokio::test]
#[traced_test]
async fn construction_does_not_log() {
    let f = Fault::new("widget read fault", "detail-boom");
    assert!(!logs_contain("detail-boom"), "Fault::new must not log");
    assert!(
        !logs_contain("widget read fault"),
        "Fault::new must not log the context either"
    );
    drop(f);
}
