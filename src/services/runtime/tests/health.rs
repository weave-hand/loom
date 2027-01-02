//! `/livez` + `/readyz` route behaviour over stub dependencies. Pure: a router
//! and `tower::ServiceExt::oneshot`, no Postgres, no engine.

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use http_body_util::BodyExt;
use service_runtime::{ReadyCheck, health_routes};
use tower::ServiceExt;

struct Stub {
    name: &'static str,
    outcome: Result<(), String>,
    delay: Duration,
}

#[async_trait::async_trait]
impl ReadyCheck for Stub {
    fn name(&self) -> &'static str {
        self.name
    }
    async fn check(&self) -> Result<(), String> {
        tokio::time::sleep(self.delay).await;
        self.outcome.clone()
    }
}

fn ok(name: &'static str) -> Arc<dyn ReadyCheck> {
    Arc::new(Stub {
        name,
        outcome: Ok(()),
        delay: Duration::ZERO,
    })
}

fn bad(name: &'static str, detail: &str) -> Arc<dyn ReadyCheck> {
    Arc::new(Stub {
        name,
        outcome: Err(detail.to_string()),
        delay: Duration::ZERO,
    })
}

async fn get(checks: Vec<Arc<dyn ReadyCheck>>, path: &str) -> (StatusCode, serde_json::Value) {
    let res = health_routes(checks)
        .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn livez_is_200_even_when_a_dependency_is_failing() {
    let (status, body) = get(vec![bad("postgres", "down")], "/livez").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({"status": "ok"}));
}

#[tokio::test]
async fn readyz_is_200_when_every_check_passes() {
    let (status, body) = get(vec![ok("postgres"), ok("engine")], "/readyz").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body, serde_json::json!({"status": "ready"}));
}

#[tokio::test]
async fn readyz_is_503_naming_the_failing_dependency() {
    let (status, body) = get(
        vec![bad("postgres", "pool closed"), ok("engine")],
        "/readyz",
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body,
        serde_json::json!({
            "status": "unready",
            "failed": [{"dependency": "postgres", "error": "pool closed"}]
        })
    );
}

#[tokio::test]
async fn readyz_names_every_failing_dependency() {
    let (status, body) = get(vec![bad("postgres", "a"), bad("engine", "b")], "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        body["failed"],
        serde_json::json!([
            {"dependency": "postgres", "error": "a"},
            {"dependency": "engine", "error": "b"}
        ])
    );
}

#[tokio::test]
async fn readyz_times_out_a_hanging_dependency() {
    let hung: Arc<dyn ReadyCheck> = Arc::new(Stub {
        name: "postgres",
        outcome: Ok(()),
        delay: service_runtime::READY_CHECK_TIMEOUT * 5,
    });
    let (status, body) = get(vec![hung], "/readyz").await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["failed"][0]["dependency"], "postgres");
    assert!(
        body["failed"][0]["error"]
            .as_str()
            .unwrap()
            .contains("timed out"),
        "the detail must say it timed out: {body}"
    );
}

/// The chart's probe `timeoutSeconds` is derived from this value
/// (n_deps x READY_CHECK_TIMEOUT, 2 checks on query-api => 2s < 3s).
/// Changing it requires revisiting deploy/chart/chart/templates/*.yaml.
#[test]
fn ready_check_timeout_is_one_second() {
    assert_eq!(service_runtime::READY_CHECK_TIMEOUT, Duration::from_secs(1));
}
