//! Unauthenticated liveness + readiness probes shared by every loom service.
//!
//! `GET /livez` answers 200 as long as the process is serving HTTP at all — it
//! touches no dependency, so a kubelet restart is triggered only by a truly
//! wedged process, never by a Postgres blip. `GET /readyz` evaluates every
//! registered [`ReadyCheck`] and answers 200 only when all of them pass;
//! otherwise 503 with a body that names each failing dependency.
//!
//! **Mounted outside [`protect`](crate::protect).** `protect` applies its authn
//! gate with axum's `route_layer`, which covers only the routes declared on the
//! router it wraps — routes `.merge`d afterwards stay un-gated. So
//! [`health_routes`] returns a plain `Router` that each service merges as a
//! sibling of `login_routes`, and the probes need no bearer token. That is
//! deliberate: a kubelet has no credentials, and the bodies carry no secrets
//! (dependency names and connection-error text only).
//!
//! **No `#[utoipa::path]`, absent from every `ApiDoc`.** These are
//! infrastructure probes for the orchestrator, not part of loom's public API
//! surface, so they are deliberately missing from the OpenAPI document.
//!
//! **Timeout budget.** Each check is bounded by [`READY_CHECK_TIMEOUT`] and the
//! checks run sequentially with no short-circuit (the body must name *all*
//! failing dependencies), so the worst case for one `/readyz` request is
//! `n_deps × READY_CHECK_TIMEOUT`. A deployment's probe `timeoutSeconds` must
//! exceed that product, or the orchestrator gives up before the handler can
//! report which dependency is down.

use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;

/// Per-dependency bound on a single [`ReadyCheck::check`] call.
///
/// This is the *only* home for the readiness timeout: [`readyz`] wraps every
/// check in it, so no `ReadyCheck` implementation carries a timeout of its own
/// and every dependency inherits the same bound by construction.
pub const READY_CHECK_TIMEOUT: Duration = Duration::from_secs(1);

/// One dependency `/readyz` interrogates.
///
/// Implementations do the bare minimum round-trip needed to prove the
/// dependency is usable and must NOT apply a timeout themselves — see
/// [`READY_CHECK_TIMEOUT`].
#[async_trait::async_trait]
pub trait ReadyCheck: Send + Sync {
    /// Stable dependency name reported in the 503 body.
    fn name(&self) -> &'static str;
    /// `Err(detail)` when the dependency is not usable.
    async fn check(&self) -> Result<(), String>;
}

/// Readiness of the control-plane Postgres, via the service's own pool.
struct PgReadyCheck {
    pool: sqlx::PgPool,
}

#[async_trait::async_trait]
impl ReadyCheck for PgReadyCheck {
    fn name(&self) -> &'static str {
        "postgres"
    }

    async fn check(&self) -> Result<(), String> {
        // Deliberately the non-macro `sqlx::query_scalar`, NOT `query_scalar!`:
        // a `&'static str` literal satisfies sqlx 0.9's `SqlSafeStr` directly
        // (no `AssertSqlSafe` needed) and the runtime API never consults the
        // committed `.sqlx` offline cache, so this probe adds no cache entry to
        // keep fresh. `select 1` is `int4`, hence `i32`. Please do not "fix"
        // this into the compile-time macro.
        sqlx::query_scalar::<_, i32>("select 1")
            .fetch_one(&self.pool)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}

/// A [`ReadyCheck`] that round-trips `select 1` on `pool`, reported as
/// dependency `postgres`.
#[must_use = "the check must be registered with health_routes to have any effect"]
pub fn pg_ready_check(pool: sqlx::PgPool) -> Arc<dyn ReadyCheck> {
    Arc::new(PgReadyCheck { pool })
}

type Checks = Arc<Vec<Arc<dyn ReadyCheck>>>;

/// The unauthenticated probe router: `GET /livez` + `GET /readyz`.
///
/// Merge it into a service's router as a sibling of the gated routes — see the
/// module docs for why it must not be wrapped in [`protect`](crate::protect).
#[must_use = "the returned Router must be used to serve requests"]
pub fn health_routes(checks: Vec<Arc<dyn ReadyCheck>>) -> Router {
    Router::new()
        .route("/livez", get(livez))
        .route("/readyz", get(readyz))
        .with_state(Arc::new(checks))
}

/// Liveness: the process is up and serving. No dependency is consulted.
async fn livez() -> Response {
    (
        StatusCode::OK,
        axum::Json(serde_json::json!({ "status": "ok" })),
    )
        .into_response()
}

/// Readiness: every registered dependency answered within
/// [`READY_CHECK_TIMEOUT`].
async fn readyz(State(checks): State<Checks>) -> Response {
    let mut failed = Vec::new();
    // Every check is evaluated — no short-circuit — so the body can name all
    // failing dependencies, in registration order.
    for check in checks.iter() {
        let detail = match tokio::time::timeout(READY_CHECK_TIMEOUT, check.check()).await {
            Ok(Ok(())) => continue,
            Ok(Err(detail)) => detail,
            Err(_elapsed) => {
                format!("timed out after {}ms", READY_CHECK_TIMEOUT.as_millis())
            }
        };
        failed.push(serde_json::json!({
            "dependency": check.name(),
            "error": detail,
        }));
    }

    if failed.is_empty() {
        tracing::debug!("readyz: all dependencies ready");
        return (
            StatusCode::OK,
            axum::Json(serde_json::json!({ "status": "ready" })),
        )
            .into_response();
    }

    tracing::warn!(failed = %failed.len(), "readyz: dependencies not ready");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        axum::Json(serde_json::json!({ "status": "unready", "failed": failed })),
    )
        .into_response()
}
