//! loom's observability seam: process logging plus an optional OTLP metrics
//! push pipeline, and the single place every metric is named.
//!
//! A deliberately leaf crate — a peer of `loom-config`, with no axum, no
//! Postgres and no service dependency — so the control plane, the services, the
//! zero-pool worker binary and the standalone composite can all reach it.
//! `service_runtime` re-exports [`init_observability`], [`ObservabilityConfig`]
//! and [`Observability`] so binaries that already depend on it keep one import.
//!
//! # Ordering constraint (load-bearing)
//!
//! `opentelemetry::global::meter()` returns a `Meter` bound to the provider
//! installed **at call time**; upstream is explicit that "if the global
//! MeterProvider is changed after getting Meter instances from these calls, the
//! Meter instances returned will not reflect the change". So every instrument
//! must be built *after* [`init_observability`] has run. Binaries init first
//! thing in `main`; instruments are built later, inside `serve()` /
//! `Worker::run` / the engine's governed query path.

mod config;
mod instruments;
mod logging_exporter;

pub use config::{
    DEFAULT_EXPORT_TIMEOUT_MS, DEFAULT_INTERVAL_MS, DEFAULT_SHUTDOWN_TIMEOUT_MS,
    ObservabilityConfig,
};
pub use instruments::{
    ATTR_HTTP_METHOD, ATTR_HTTP_ROUTE, ATTR_HTTP_STATUS_CLASS, ATTR_JOB_KIND, ATTR_JOB_OUTCOME,
    ATTR_JOB_STATE, ATTR_QUERY_OUTCOME, HTTP_COUNT, HTTP_DURATION, HttpMetrics, JOB_DURATION,
    JOB_FINISHED, JOB_STARTED, JobMetrics, JobOutcome, KNOWN_HTTP_METHODS, KNOWN_JOB_KINDS,
    METER_NAME, OTHER_HTTP_METHOD, QUERY_COUNT, QUERY_DURATION, QUERY_ROWS, QUEUE_DEPTH,
    QueryMetrics, QueryOutcome, QueueMetrics, QueueState, UNKNOWN_JOB_KIND,
};
pub use logging_exporter::{LOG_EVERY, LoggingExporter};

use std::time::Duration;

use opentelemetry_otlp::{MetricExporter, WithExportConfig};
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};

/// Install process logging and (when configured) the OTLP metrics pipeline.
///
/// The logging layer is always installed — behaviour identical to the
/// `init_tracing` this replaced: `RUST_LOG` env filter, default `info`, and
/// `try_init`-idempotent so a second call from a test harness or re-entrant
/// path does not panic.
///
/// Metrics are OFF unless `cfg.otlp_endpoint` is set. When off, nothing else
/// happens at all: no exporter, no reader thread, no global meter provider, no
/// socket. When on, an exporter build failure is logged and leaves metrics off
/// — it must never abort startup.
///
/// The returned handle flushes on drop, so every exit path (including the
/// migrate-and-exit early returns in `ingest`/`query-api`/`standalone`) is
/// covered; [`Observability::shutdown`] is the explicit form.
///
/// # Call this from INSIDE the tokio runtime
///
/// When an endpoint is configured, the OTLP gRPC channel is built eagerly
/// (`connect_lazy`), and tonic spawns that channel's buffer-worker task on the
/// *current* runtime — `tokio::spawn` outside a runtime panics. Every loom
/// binary calls this from the body of its `#[tokio::main]` fn, which satisfies
/// that. A caller on a bare thread with an endpoint set would panic here; with
/// no endpoint there is nothing to spawn and any thread is fine.
///
/// The same fact is why the runtime must be MULTI-threaded (the default for
/// `#[tokio::main]`): the periodic reader runs on its own OS thread and drives
/// the export with `futures_executor::block_on`, so the channel worker has to be
/// polled by some *other* runtime thread for the request to make progress.
#[must_use]
pub fn init_observability(cfg: &ObservabilityConfig) -> Observability {
    init_logging();
    let Some(endpoint) = cfg.otlp_endpoint.as_deref() else {
        return Observability {
            provider: None,
            shutdown_timeout: cfg.shutdown_timeout,
        };
    };
    match build_provider(cfg, endpoint) {
        Ok(provider) => {
            opentelemetry::global::set_meter_provider(provider.clone());
            tracing::info!(
                endpoint,
                service_name = cfg.service_name,
                interval_ms = cfg.interval.as_millis(),
                "otlp metrics export enabled"
            );
            Observability {
                provider: Some(provider),
                shutdown_timeout: cfg.shutdown_timeout,
            }
        }
        Err(e) => {
            tracing::error!(
                endpoint,
                error = %e,
                "could not build the otlp metric exporter; metrics stay disabled"
            );
            Observability {
                provider: None,
                shutdown_timeout: cfg.shutdown_timeout,
            }
        }
    }
}

/// Install the `tracing-subscriber` fmt layer. Uses `RUST_LOG` (default `info`)
/// and is idempotent.
fn init_logging() {
    use tracing_subscriber::{EnvFilter, fmt};
    let filter = EnvFilter::try_from_default_env().unwrap_or_else(|_| EnvFilter::new("info"));
    drop(fmt().with_env_filter(filter).try_init());
}

/// Build the OTLP exporter → periodic reader → meter provider chain.
fn build_provider(
    cfg: &ObservabilityConfig,
    endpoint: &str,
) -> Result<SdkMeterProvider, opentelemetry_otlp::ExporterBuildError> {
    // `with_endpoint`/`with_timeout` come from the `WithExportConfig` trait, not
    // from inherent methods — hence the import above.
    let exporter = MetricExporter::builder()
        .with_tonic()
        .with_endpoint(endpoint.to_owned())
        .with_timeout(cfg.export_timeout)
        .build()?;
    // The decorator is what makes a down collector diagnosable at all; see
    // `logging_exporter`.
    let reader = PeriodicReader::builder(LoggingExporter::new(exporter))
        .with_interval(cfg.interval)
        .build();
    Ok(SdkMeterProvider::builder()
        .with_reader(reader)
        .with_resource(
            Resource::builder()
                .with_service_name(cfg.service_name.clone())
                .build(),
        )
        .build())
}

/// Handle to the installed metrics pipeline. Flushes on drop.
pub struct Observability {
    /// `None` when metrics are disabled or the exporter failed to build.
    provider: Option<SdkMeterProvider>,
    shutdown_timeout: Duration,
}

impl Observability {
    /// Whether the OTLP metrics pipeline is running.
    #[must_use]
    pub fn is_enabled(&self) -> bool {
        self.provider.is_some()
    }

    /// Flush and tear down the metrics pipeline, bounded by
    /// `cfg.shutdown_timeout`. Equivalent to dropping the handle; kept as the
    /// explicit form for tests and for call sites that want the flush to happen
    /// at a named point.
    pub fn shutdown(mut self) {
        self.flush_bounded();
    }

    /// The bounded final flush. Safe to call twice — the second call is a no-op
    /// because the provider has been taken.
    ///
    /// Two upstream facts shape this, and both are why `cfg.shutdown_timeout` is
    /// NOT handed to `SdkMeterProvider::shutdown_with_timeout`:
    ///
    /// 1. That method binds its `_timeout` argument and **ignores it**
    ///    (`meter_provider.rs`), after which `PeriodicReader::shutdown` blocks on
    ///    a hard-coded 5s carrying a literal `// TODO: Make this timeout
    ///    configurable`. Passing our knob through would look configurable while
    ///    giving every deployment a fixed 5s stall on a hung collector.
    /// 2. The SDK warns that calling `shutdown()` from a tokio runtime thread
    ///    may deadlock, and says to use a separate thread or `spawn_blocking`.
    ///
    /// A detached `std::thread` plus `recv_timeout` satisfies both at once: off
    /// the runtime thread, and bounded by *our* knob below the SDK's 5s. On
    /// timeout we log and return, abandoning the thread — the process is exiting.
    fn flush_bounded(&mut self) {
        let Some(provider) = self.provider.take() else {
            return;
        };
        let timeout = self.shutdown_timeout;
        let (tx, rx) = std::sync::mpsc::channel();
        let spawned = std::thread::Builder::new()
            .name("loom-otel-shutdown".to_owned())
            .spawn(move || {
                drop(tx.send(provider.shutdown()));
            });
        match spawned {
            Ok(_handle) => match rx.recv_timeout(timeout) {
                Ok(Ok(())) => tracing::debug!("otlp metrics flushed and shut down"),
                Ok(Err(e)) => {
                    tracing::warn!(error = %e, "otlp metrics shutdown reported a failure")
                }
                Err(_) => tracing::warn!(
                    timeout_ms = timeout.as_millis(),
                    "otlp metrics shutdown timed out; abandoning the final flush"
                ),
            },
            Err(e) => tracing::warn!(
                error = %e,
                "could not spawn the otlp shutdown thread; skipping the final flush"
            ),
        }
    }
}

impl Drop for Observability {
    fn drop(&mut self) {
        self.flush_bounded();
    }
}
