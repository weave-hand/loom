//! A `PushMetricExporter` decorator that makes export failures visible.
//!
//! Why this exists: the SDK reports a failed periodic export through its own
//! `otel_*` internal-logs path, which is compiled out unless
//! `opentelemetry_sdk`'s `internal-logs`/`spec_unstable_metrics_views` logging
//! feature set is enabled — and loom builds the SDK with `features =
//! ["metrics"]` only. Without this wrapper a misconfigured endpoint or a down
//! collector is **completely silent**: no metrics and no diagnostic.
//!
//! So: delegate everything, and on `Err` emit a `tracing::warn!` at most once per
//! [`LOG_EVERY`], counting the suppressed failures into the next message. That is
//! the "logged (rate-limited) and otherwise ignored" posture the spec asks for —
//! a failed export never propagates back into the application.

use std::sync::atomic::{AtomicU64, Ordering};
use std::time::{Duration, Instant};

use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::Temporality;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;

/// Minimum spacing between two export-failure warnings.
pub const LOG_EVERY: Duration = Duration::from_secs(60);

/// Sentinel for "never logged yet" in `last_logged_secs`. `0` cannot be used —
/// it is a legitimate elapsed value for a failure in the first second of the
/// process, which is exactly when a misconfigured endpoint fails.
const NEVER: u64 = u64::MAX;

/// Wraps an exporter and rate-limits a `tracing::warn!` on export failure.
pub struct LoggingExporter<E> {
    inner: E,
    /// Baseline for the monotonic clock: `Instant` is not atomically storable,
    /// so failures are timestamped as whole seconds since this point.
    start: Instant,
    last_logged_secs: AtomicU64,
    suppressed: AtomicU64,
}

impl<E> LoggingExporter<E> {
    /// Wrap `inner`.
    #[must_use]
    pub fn new(inner: E) -> Self {
        Self {
            inner,
            start: Instant::now(),
            last_logged_secs: AtomicU64::new(NEVER),
            suppressed: AtomicU64::new(0),
        }
    }

    /// Log this failure, or count it as suppressed.
    fn note_failure(&self, operation: &'static str, error: &impl core::fmt::Display) {
        let now = self.start.elapsed().as_secs();
        let last = self.last_logged_secs.load(Ordering::Relaxed);
        let due = last == NEVER || now.saturating_sub(last) >= LOG_EVERY.as_secs();
        // The CAS is what makes concurrent exporters agree on who logs; a loser
        // falls through to the suppressed counter rather than double-logging.
        if due
            && self
                .last_logged_secs
                .compare_exchange(last, now, Ordering::SeqCst, Ordering::Relaxed)
                .is_ok()
        {
            let suppressed = self.suppressed.swap(0, Ordering::Relaxed);
            tracing::warn!(
                operation,
                error = %error,
                suppressed,
                "otlp metric export failed; metrics for this interval are lost"
            );
        } else {
            self.suppressed.fetch_add(1, Ordering::Relaxed);
        }
    }
}

impl<E: PushMetricExporter> PushMetricExporter for LoggingExporter<E> {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let result = self.inner.export(metrics).await;
        if let Err(ref e) = result {
            self.note_failure("export", e);
        }
        result
    }

    fn force_flush(&self) -> OTelSdkResult {
        let result = self.inner.force_flush();
        if let Err(ref e) = result {
            self.note_failure("force_flush", e);
        }
        result
    }

    fn shutdown_with_timeout(&self, timeout: Duration) -> OTelSdkResult {
        self.inner.shutdown_with_timeout(timeout)
    }

    fn temporality(&self) -> Temporality {
        self.inner.temporality()
    }
}
