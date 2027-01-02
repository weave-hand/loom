//! query-api's second readiness dependency: the **engine** (#694).
//!
//! query-api is a zero-DataFusion wire client — every governed read is served by
//! the engine over internal Flight SQL — so "ready to serve traffic" means *both*
//! the control-plane Postgres (covered by `service_runtime::pg_ready_check`) and a
//! reachable engine. This module supplies the latter as a
//! [`ReadyCheck`](service_runtime::ReadyCheck) named `engine`, whose whole
//! implementation is
//! [`FlightSqlClient::handshake`](engine_wire::flight::FlightSqlClient::handshake):
//! the engine answers it from a fixed `HandshakeResponse::default()`, touching no
//! Postgres and no catalog, so it proves "the engine is serving" and nothing more.
//!
//! **One cached client, deliberately.** `serve` connects a single
//! `FlightSqlClient` at startup and this check reuses it for the process
//! lifetime. That is correct *because* the client's tonic `Channel` (built by
//! `engine_wire::uds_channel` via `connect_with_connector`) re-dials on demand:
//! the same cached client reports `Unavailable` once the engine goes away and
//! recovers on its own once the engine comes back, so readiness never latches.
//! Re-dialling per probe would be the expensive option — a fresh connect every
//! 10s for no extra signal — which the spec rules out.
//!
//! **The wire detail is redacted.** `/readyz` is unauthenticated and, with the
//! chart's `gateway.matchPath: /`, externally routable; a tonic transport error
//! names the engine's UDS path. So the real error goes to the log
//! (`tracing::warn!`) and the body carries only the dependency name plus a fixed,
//! content-free detail — the same contract `PgReadyCheck` follows, as the
//! `ReadyCheck::check` docs require.

use std::sync::Arc;

use engine_wire::flight::FlightSqlClient;
use service_runtime::ReadyCheck;

/// Readiness of the engine's internal Flight plane, via a single handshake on a
/// cached client (see the module docs for why one client suffices).
struct EngineReadyCheck {
    client: FlightSqlClient,
}

#[async_trait::async_trait]
impl ReadyCheck for EngineReadyCheck {
    fn name(&self) -> &'static str {
        "engine"
    }

    async fn check(&self) -> Result<(), String> {
        // No timeout here: `service_runtime::readyz` bounds every check by
        // `READY_CHECK_TIMEOUT`, and `ReadyCheck` implementations must not carry
        // one of their own.
        match self.client.handshake().await {
            Ok(()) => Ok(()),
            Err(e) => {
                // The tonic/transport error names the engine's socket path
                // ("transport error: No such file or directory (os error 2)"),
                // which must not reach the unauthenticated `/readyz` body.
                tracing::warn!(dependency = self.name(), error = %e, "readyz: engine handshake failed");
                Err("handshake failed".to_owned())
            }
        }
    }
}

/// A [`ReadyCheck`] that round-trips a Flight handshake on `client`, reported as
/// dependency `engine`.
#[must_use = "the check must be registered with health_routes to have any effect"]
pub fn engine_ready_check(client: FlightSqlClient) -> Arc<dyn ReadyCheck> {
    Arc::new(EngineReadyCheck { client })
}
