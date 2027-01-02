//! Process lifecycle shared by every loom binary: graceful shutdown (signal
//! source + bounded drain) and the admin `/healthz`/`/readyz` listener.
//!
//! Still **Postgres-free**, which is the constraint that matters: the zero-pool
//! `worker-bin` depends on this crate directly and must not pull the control
//! plane into its closure. What the admin listener added is `axum` — a web
//! framework, not a database — so the zero-pool guard
//! (`//src/services/worker/BUCK`) is unaffected. Readiness lives here rather
//! than in `loom_observability` because "is this process past startup and
//! serving?" is a lifecycle question that sits beside [`Shutdown`], and keeping
//! axum out of `loom_observability` keeps it out of the control-plane tree,
//! which depends on that crate for job metrics.
//!
//! `service_runtime` re-exports the shutdown surface for the binaries that
//! already depend on it.
//!
//! Tracing/logging initialisation used to live here as `init_tracing`; it moved
//! to `loom_observability::init_observability`, which installs the same
//! subscriber and additionally owns the optional OTLP metrics pipeline. There is
//! no shim — one entry point, not two.

mod admin;
mod shutdown;

pub use admin::{ADMIN_ADDR_VAR, Readiness, admin_addr, admin_router, spawn_admin};
pub use shutdown::{
    DEFAULT_SHUTDOWN_DELAY_MS, DEFAULT_SHUTDOWN_TIMEOUT_MS, Shutdown, run_bounded, shutdown_delay,
    shutdown_signal, shutdown_timeout,
};
