//! The ordering constraint: an instrument built from a `Meter` taken BEFORE the
//! global provider is installed records into a no-op and is lost; one built
//! after records.
//!
//! Upstream is explicit about this ("if the global MeterProvider is changed
//! after getting Meter instances from these calls, the Meter instances returned
//! will not reflect the change"), and it is the reason every loom binary runs
//! `init_observability` first thing in `main` while instruments are built later
//! inside `serve()` / `Worker::run`. This test is what catches an instrument
//! holder that quietly grabs its meter too early — or a `*Metrics::new` that
//! reaches for `global::meter` instead of using the meter it was handed.
//!
//! Own test binary: it installs a process-global meter provider.

use loom_observability::{HTTP_COUNT, HTTP_DURATION, HttpMetrics};
use metrics_test_support::{StubExporter, provider_with};

#[test]
fn an_instrument_built_before_init_records_nothing() {
    // Taken while the global provider is still the default no-op.
    let early_meter = opentelemetry::global::meter("loom");

    let (exporter, collected) = StubExporter::new();
    let provider = provider_with(exporter);
    opentelemetry::global::set_meter_provider(provider.clone());

    let late_meter = opentelemetry::global::meter("loom");

    // Phase 1: only the early instrument exists and records. Nothing must reach
    // the stub — counted as data points, because an instrument that is merely
    // registered can still surface as a metric with an empty series list.
    let early = HttpMetrics::new(&early_meter);
    early.record("/objects/{type}", "GET", 200, 0.01);
    provider.force_flush().unwrap();
    let early_points: usize = collected
        .all()
        .iter()
        .filter(|m| m.name == HTTP_COUNT || m.name == HTTP_DURATION)
        .map(|m| m.points)
        .sum();
    assert_eq!(
        early_points,
        0,
        "an instrument built before the provider was installed still exported: {:?}",
        collected.all()
    );

    // Phase 2: an instrument built from the post-init meter does reach the stub —
    // which is what proves phase 1 was not vacuous.
    collected.clear();
    let late = HttpMetrics::new(&late_meter);
    late.record("/objects/{type}", "GET", 200, 0.01);
    provider.force_flush().unwrap();
    let count = collected
        .find(HTTP_COUNT)
        .expect("an instrument built after init must export");
    assert_eq!(count.points, 1);
}
