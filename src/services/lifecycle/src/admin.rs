//! The admin listener: an unauthenticated `GET /healthz` + `GET /readyz` pair on
//! a second port, enabled by `LOOM_ADMIN_ADDR`.
//!
//! It exists because the worker and the engine have **no HTTP surface at all**,
//! so neither is probeable: the chart could only assert that the worker
//! container had no probes. This is their first probeable endpoint, and it lives
//! beside [`crate::Shutdown`] because "is this process past startup and still
//! serving?" is a process-lifecycle question, not a metrics one.
//!
//! Deliberately **not** dependency-probing. Readiness that actually checks
//! Postgres and the engine Flight handshake belongs on each service's main port
//! and is specified separately (#694); duplicating it here would be two
//! implementations of one idea. `/readyz` here answers only: has this process
//! finished binding and started serving?
//!
//! Two routes and nothing else — in particular **no `/metrics`**: metrics are
//! pushed over OTLP, not scraped (see `docs/system-capabilities/observability.md`).

use std::collections::HashMap;
use std::future::Future;
use std::net::SocketAddr;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

use axum::Router;
use axum::extract::State;
use axum::http::StatusCode;
use axum::routing::get;
use loom_config::ConfigError;

/// Env key naming the admin listener's bind address. Absent ⇒ no admin
/// listener is bound at all.
pub const ADMIN_ADDR_VAR: &str = "LOOM_ADMIN_ADDR";

/// The process's readiness flag, shared between the thing that becomes ready
/// (the main listener/socket/worker loop) and the `/readyz` handler.
///
/// Cheap to clone — one `Arc<AtomicBool>`. Starts **not ready**: a process that
/// forgets to call [`Readiness::mark_ready`] reports 503 forever rather than
/// claiming a readiness it never reached.
#[derive(Clone, Debug, Default)]
pub struct Readiness(Arc<AtomicBool>);

impl Readiness {
    /// A fresh, not-yet-ready flag.
    #[must_use]
    pub fn new() -> Readiness {
        Readiness(Arc::new(AtomicBool::new(false)))
    }

    /// Flip to ready. Called once the process's own listener/socket is serving.
    ///
    /// `Release`/`Acquire` rather than `Relaxed`: everything the caller set up
    /// before flipping the flag must be visible to the handler thread that
    /// observes it.
    pub fn mark_ready(&self) {
        self.0.store(true, Ordering::Release);
    }

    /// Whether [`Readiness::mark_ready`] has been called.
    #[must_use]
    pub fn is_ready(&self) -> bool {
        self.0.load(Ordering::Acquire)
    }
}

/// Read the admin bind address from the env snapshot.
///
/// Absent ⇒ `None` ⇒ the listener is not served. A **present but malformed**
/// value is a startup error naming the key, never a silent fallback — the same
/// no-lossy-`.ok()` rule as every other tuning seam.
///
/// An *empty* value counts as absent, because a templated deployment that
/// renders `LOOM_ADMIN_ADDR=""` means "no admin listener", not "bind the empty
/// string" (the same rule `LOOM_OTLP_ENDPOINT` uses).
pub fn admin_addr(vars: &HashMap<String, String>) -> Result<Option<SocketAddr>, ConfigError> {
    let Some(raw) = vars.get(ADMIN_ADDR_VAR) else {
        return Ok(None);
    };
    if raw.trim().is_empty() {
        return Ok(None);
    }
    raw.parse()
        .map(Some)
        .map_err(|e| loom_config::invalid(ADMIN_ADDR_VAR, e))
}

/// The admin router: `GET /healthz` and `GET /readyz`, unauthenticated, and
/// nothing else.
//
// No `#[must_use]` here: `axum::Router` already carries one, so adding a second
// trips clippy::double_must_use (the same reason `Shutdown::signalled` omits it).
pub fn admin_router(readiness: Readiness) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .with_state(readiness)
}

/// Liveness: 200 for as long as this listener is serving. It deliberately
/// checks nothing — a liveness probe that can fail for a downstream reason
/// restarts a healthy process.
async fn healthz() -> StatusCode {
    StatusCode::OK
}

/// Readiness: 200 once the process is serving, 503 before.
async fn readyz(State(readiness): State<Readiness>) -> StatusCode {
    if readiness.is_ready() {
        StatusCode::OK
    } else {
        StatusCode::SERVICE_UNAVAILABLE
    }
}

/// Bind `bind` **now**, then spawn the admin serve loop.
///
/// The bind is eager and awaited here so an operator who explicitly asked for
/// the port gets a hard startup failure (port in use, permission) rather than a
/// silently-down listener — the same shape as `query-api`'s optional Flight
/// export listener. Serving itself is detached: the admin surface must never
/// gate or outlive the service's real work.
///
/// Call this **after** the migrate gate, so the one-shot migrator (which returns
/// before serving anything) never binds a port.
pub async fn spawn_admin(
    bind: SocketAddr,
    readiness: Readiness,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), std::io::Error> {
    let listener = tokio::net::TcpListener::bind(bind).await?;
    tracing::info!(%bind, "admin listener serving /healthz and /readyz");
    let router = admin_router(readiness);
    drop(tokio::spawn(async move {
        if let Err(e) = serve_on(listener, router, shutdown).await {
            tracing::error!(error = %e, "admin listener exited");
        }
    }));
    Ok(())
}

/// The single serve call both entry points share.
///
/// `axum::serve(..).with_graceful_shutdown(..)` directly, rather than
/// `service_runtime::serve_with_shutdown` — that function is exactly this, and
/// depending on `service_runtime` from here would pull the control plane into
/// the zero-pool `worker-bin`'s closure.
async fn serve_on(
    listener: tokio::net::TcpListener,
    router: Router,
    shutdown: impl Future<Output = ()> + Send + 'static,
) -> Result<(), std::io::Error> {
    axum::serve(listener, router)
        .with_graceful_shutdown(shutdown)
        .await
}
