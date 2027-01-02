//! `ObservabilityConfig`: the `LOOM_OTLP_*` knobs, parsed strictly.
//!
//! Every value is read through `loom_config`'s overlay/parse helpers, so a
//! present-but-malformed value is a startup error naming the key rather than a
//! silent fallback (the same no-lossy-`.ok()` rule as every other tuning seam).

use std::collections::HashMap;
use std::time::Duration;

use loom_config::{ConfigError, parse_var};

/// Export interval default (ms) — matches the OTel SDK's own 60s default.
pub const DEFAULT_INTERVAL_MS: u64 = 60_000;
/// Per-export timeout default (ms) — matches the OTLP spec's 10s default.
pub const DEFAULT_EXPORT_TIMEOUT_MS: u64 = 10_000;
/// Bound on the final flush at process exit (ms). Deliberately well under the
/// SDK's hard-coded 5s reader-shutdown wait (see `Observability::shutdown`).
pub const DEFAULT_SHUTDOWN_TIMEOUT_MS: u64 = 2_000;

/// How this process exports metrics. `otlp_endpoint == None` means metrics are
/// OFF — no exporter, no reader thread, no global meter provider.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ObservabilityConfig {
    /// `LOOM_OTLP_ENDPOINT` — the collector's gRPC address (e.g.
    /// `http://otel-collector:4317`). Absent (or empty) ⇒ metrics off.
    pub otlp_endpoint: Option<String>,
    /// `LOOM_OTLP_INTERVAL_MS` — how often the periodic reader exports.
    pub interval: Duration,
    /// `LOOM_OTLP_TIMEOUT_MS` — per-export deadline handed to the OTLP exporter.
    pub export_timeout: Duration,
    /// `LOOM_SERVICE_NAME` — the `service.name` resource attribute; defaults to
    /// the per-binary name passed to [`ObservabilityConfig::from_map`].
    pub service_name: String,
    /// `LOOM_OTLP_SHUTDOWN_TIMEOUT_MS` — bound on the final flush at exit.
    pub shutdown_timeout: Duration,
}

impl ObservabilityConfig {
    /// Parse the `LOOM_OTLP_*` knobs out of an env snapshot.
    ///
    /// `default_service_name` is the per-binary fallback (`loom-ingest`,
    /// `loom-query-api`, `loom-worker`, `loom-engine`, `loom`) used when
    /// `LOOM_SERVICE_NAME` is unset.
    pub fn from_map(
        vars: &HashMap<String, String>,
        default_service_name: &str,
    ) -> Result<Self, ConfigError> {
        let interval_ms: u64 = parse_var(vars, "LOOM_OTLP_INTERVAL_MS", DEFAULT_INTERVAL_MS)?;
        let timeout_ms: u64 = parse_var(vars, "LOOM_OTLP_TIMEOUT_MS", DEFAULT_EXPORT_TIMEOUT_MS)?;
        let shutdown_ms: u64 = parse_var(
            vars,
            "LOOM_OTLP_SHUTDOWN_TIMEOUT_MS",
            DEFAULT_SHUTDOWN_TIMEOUT_MS,
        )?;
        // An empty value counts as absent: a Helm/compose template that renders
        // `LOOM_OTLP_ENDPOINT=""` means "no collector", not "export to ''".
        let otlp_endpoint = vars
            .get("LOOM_OTLP_ENDPOINT")
            .map(|raw| raw.trim().to_owned())
            .filter(|raw| !raw.is_empty());
        let service_name = vars
            .get("LOOM_SERVICE_NAME")
            .cloned()
            .unwrap_or_else(|| default_service_name.to_owned());
        Ok(Self {
            otlp_endpoint,
            interval: Duration::from_millis(interval_ms),
            export_timeout: Duration::from_millis(timeout_ms),
            service_name,
            shutdown_timeout: Duration::from_millis(shutdown_ms),
        })
    }

    /// Whether this configuration turns metrics on at all.
    #[must_use]
    pub fn metrics_enabled(&self) -> bool {
        self.otlp_endpoint.is_some()
    }
}
