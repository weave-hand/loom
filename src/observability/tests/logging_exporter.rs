//! Export failures must be visible, and rate-limited.
//!
//! The SDK's own report of a failed export goes to its `otel_*` internal-logs
//! path, which loom's `features = ["metrics"]` build does not compile in — so
//! without the `LoggingExporter` decorator a down collector is completely
//! silent. These tests assert both halves: the warning is emitted carrying the
//! underlying error, and a storm of failures produces exactly ONE warning rather
//! than one line per failure.

use std::time::Duration;

use loom_observability::LoggingExporter;
use metrics_test_support::FailingExporter;
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::data::ResourceMetrics;
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider};
use tracing_test::traced_test;

const FAILURE_MESSAGE: &str = "otlp metric export failed";

/// Build a provider whose exports always fail through the decorator.
fn failing_provider(detail: &str) -> SdkMeterProvider {
    let exporter = LoggingExporter::new(FailingExporter::new(detail));
    let reader = PeriodicReader::builder(exporter)
        .with_interval(Duration::from_secs(3600))
        .build();
    SdkMeterProvider::builder().with_reader(reader).build()
}

#[tokio::test]
#[traced_test]
async fn a_failed_export_is_logged_with_its_cause() {
    let exporter = LoggingExporter::new(FailingExporter::new("collector refused the connection"));
    assert!(exporter.export(&ResourceMetrics::default()).await.is_err());

    // Assert on the message/field content, not the test fn name: #[traced_test]
    // names the captured span after the fn, which would make a name-substring
    // assertion trivially true.
    assert!(logs_contain(FAILURE_MESSAGE));
    assert!(
        logs_contain("collector refused the connection"),
        "the warning must carry the underlying cause, or it is undiagnosable"
    );
    assert!(logs_contain("operation=\"export\""));
}

/// The decorator must not swallow the error either: a failed export still
/// propagates to whoever asked for the flush.
#[test]
fn a_failed_export_still_propagates_through_the_reader() {
    let provider = failing_provider("collector is down");
    // An instrument with a recorded value, so the export carries data.
    provider
        .meter("loom")
        .u64_counter("loom.test.counter")
        .build()
        .add(1, &[]);
    assert!(
        provider.force_flush().is_err(),
        "a failing exporter must surface as a failed flush"
    );
}

#[tokio::test]
#[traced_test]
async fn repeated_failures_inside_the_window_are_suppressed() {
    // Drive the decorator directly: the rate limiter is per-exporter state, and
    // going through a reader would conflate it with the reader's scheduling.
    let exporter = LoggingExporter::new(FailingExporter::new("still down"));
    let metrics = ResourceMetrics::default();
    for _ in 0..5 {
        assert!(exporter.export(&metrics).await.is_err());
    }

    logs_assert(|lines: &[&str]| {
        let warnings = lines
            .iter()
            .filter(|line| line.contains(FAILURE_MESSAGE))
            .count();
        if warnings == 1 {
            Ok(())
        } else {
            Err(format!(
                "expected exactly one rate-limited warning for 5 failures, got {warnings}"
            ))
        }
    });
    // The one line that was emitted is the FIRST failure, so nothing had been
    // suppressed yet; the other four are counted into the next window's message.
    assert!(logs_contain("suppressed=0"));
}
