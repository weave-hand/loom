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
//! deliberate: a kubelet has no credentials.
//!
//! **Probe bodies are redacted.** Because `/readyz` is unauthenticated — and
//! with `gateway.enabled=true` the chart's `gateway.matchPath: /` routes that
//! prefix straight at the service port, so it is reachable from outside the
//! cluster with no credentials — the wire detail a [`ReadyCheck`] returns must
//! stay free of connection strings, credentials, hostnames and socket paths.
//! The *full* error goes to the log (`tracing::warn!`), where an operator with
//! cluster access can read it; the body carries only the dependency name and a
//! fixed, content-free detail.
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
/// This is the *only* home for the readiness timeout: `readyz` wraps every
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
    ///
    /// `detail` is echoed verbatim into the unauthenticated `/readyz` body, so
    /// it MUST NOT carry connection strings, credentials, hostnames or socket
    /// paths — return a fixed, content-free string and log the real error with
    /// `tracing::warn!` instead. Redaction is the implementation's duty: it is
    /// the only party that holds the secret, and the router cannot tell a safe
    /// detail from an unsafe one.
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
        match sqlx::query_scalar::<_, i32>("select 1")
            .fetch_one(&self.pool)
            .await
        {
            Ok(_) => Ok(()),
            Err(e) => {
                // The sqlx error can name the DB user, host or socket path
                // ("password authentication failed for user \"loom\"", "No such
                // file or directory"). /readyz is unauthenticated and may be
                // externally routed, so the real error goes to the log only and
                // the wire gets a fixed, content-free detail.
                tracing::warn!(dependency = self.name(), error = %e, "readyz: postgres check failed");
                Err("connection check failed".to_owned())
            }
        }
    }
}

/// A [`ReadyCheck`] that round-trips `select 1` on `pool`, reported as
/// dependency `postgres`.
#[must_use = "the check must be registered with health_routes to have any effect"]
pub fn pg_ready_check(pool: sqlx::PgPool) -> Arc<dyn ReadyCheck> {
    Arc::new(PgReadyCheck { pool })
}

/// Readiness flip on process shutdown: fails from the instant
/// [`loom_lifecycle::Shutdown::signalled`] resolves.
///
/// This is expressed as an ordinary [`ReadyCheck`] rather than a branch inside
/// `readyz` so `health_routes`, the 503 status and the `failed:[{dependency,error}]`
/// body shape all stay unchanged — the router has no idea this check is any
/// different from `postgres`. Register it **first** in the checks vector so
/// `shutdown` leads the `failed` list, matching the fact that it is the very
/// first dependency to go unready on SIGTERM.
///
/// Must NOT be registered on the admin listener's `/readyz`
/// ([`loom_lifecycle::admin_router`]) — that listener serves the worker and
/// engine, and nothing routes HTTP traffic on their readiness, so wiring a
/// shutdown flip there would add ceremony with no consumer.
struct ShutdownReadyCheck {
    sd: loom_lifecycle::Shutdown,
}

#[async_trait::async_trait]
impl ReadyCheck for ShutdownReadyCheck {
    fn name(&self) -> &'static str {
        "shutdown"
    }

    async fn check(&self) -> Result<(), String> {
        // Deliberately no `tracing::warn!` here, unlike `PgReadyCheck`: this
        // fires on EVERY `/readyz` poll of a terminating pod for the whole
        // pre-drain delay window, and `Shutdown::driven_by`'s background watch
        // task already logs once, at INFO, when the signal itself arrives —
        // duplicating that per-poll would flood the log for no new information.
        if self.sd.is_signalled() {
            Err("shutting down".to_owned())
        } else {
            Ok(())
        }
    }
}

/// A [`ReadyCheck`] that fails with dependency `shutdown` once `sd` has seen
/// SIGINT/SIGTERM, so `/readyz` turns 503 the instant shutdown is signalled —
/// the earliest honest moment to tell kube-proxy and the gateway to stop
/// routing here, while the process itself keeps serving for the pre-drain
/// delay (see [`loom_lifecycle::Shutdown::draining`]).
#[must_use = "the check must be registered with health_routes to have any effect"]
pub fn shutdown_ready_check(sd: &loom_lifecycle::Shutdown) -> Arc<dyn ReadyCheck> {
    Arc::new(ShutdownReadyCheck { sd: sd.clone() })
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
                // This WARN must live HERE, not in the `ReadyCheck` impl. The
                // per-implementation `tracing::warn!` sits inside `check()`, and
                // `timeout` DROPS that future the instant the budget expires —
                // so a hung dependency's own future is cancelled before it can
                // log anything. Without this line the only record of a timeout
                // is the aggregate `failed = N` count below, which names no
                // dependency at all: with query-api's two checks an operator
                // sees `failed=1` and has a coin flip between postgres and the
                // engine, on exactly the wedged-dependency case the 1s bound
                // exists to surface. Do NOT "de-duplicate" this against the
                // impl's warn — they cover disjoint paths (failure vs timeout),
                // and collapsing them is what created the hole. The name is a
                // `&'static str` constant and never secret, so logging it is
                // consistent with the redaction rule, which redacts error
                // *text*, not dependency names.
                tracing::warn!(dependency = check.name(), "readyz: check timed out");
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

    // Every failing dependency has already produced its own named WARN — from
    // `PgReadyCheck::check` (and any other `ReadyCheck` impl) on the failure
    // path, or from the timeout arm above on the cancellation path — so an
    // operator can always tell WHICH dependency is down from the log. Logging
    // at `warn` here too would double every failing poll to two WARN lines.
    // Keep this one at `info` so a probe flap is one WARN per failing
    // dependency, not two per poll. This aggregate deliberately carries only a
    // count; the names come from the per-dependency lines.
    tracing::info!(failed = failed.len(), "readyz: dependencies not ready");
    (
        StatusCode::SERVICE_UNAVAILABLE,
        axum::Json(serde_json::json!({ "status": "unready", "failed": failed })),
    )
        .into_response()
}
