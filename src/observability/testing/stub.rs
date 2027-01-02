#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    clippy::let_underscore_must_use,
    clippy::unused_result_ok,
    clippy::map_err_ignore,
    clippy::unreachable,
    reason = "test/fixture harness code, not a production path"
)]
//! Shared in-memory `PushMetricExporter` for metrics tests.
//!
//! `PushMetricExporter` is an AFIT trait (`fn export(&self, …) -> impl Future +
//! Send`), so it is not object-safe and cannot be boxed — every test crate that
//! wants to see what was recorded needs its own concrete stub. Four test sites
//! across three crates need one, so it lives here once rather than four times
//! (the `//src/services/query-api:e2e-support` pattern).
//!
//! Usage:
//!
//! ```ignore
//! let (exporter, collected) = StubExporter::new();
//! let provider = provider_with(exporter);
//! let metrics = HttpMetrics::new(&provider.meter("loom"));
//! metrics.record("/objects/{type}", "GET", 200, 0.01);
//! provider.force_flush().unwrap();
//! assert!(collected.find(HTTP_COUNT).is_some());
//! ```

use std::collections::BTreeSet;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use opentelemetry_sdk::error::OTelSdkResult;
use opentelemetry_sdk::metrics::data::{AggregatedMetrics, MetricData, ResourceMetrics};
use opentelemetry_sdk::metrics::exporter::PushMetricExporter;
use opentelemetry_sdk::metrics::{PeriodicReader, SdkMeterProvider, Temporality};

/// One exported instrument, flattened to what a test wants to assert on.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CollectedMetric {
    /// Instrument name, e.g. `http.server.request.duration`.
    pub name: String,
    /// Instrument unit, e.g. `s`.
    pub unit: String,
    /// Every attribute KEY seen across this instrument's data points — the
    /// cardinality contract, asserted as an exact set.
    pub attr_keys: BTreeSet<String>,
    /// Every attribute (key, value) pair seen. Lets a test assert the clamped
    /// label values (`unknown` job kinds, `<unmatched>` routes, status classes)
    /// without re-walking the SDK data model.
    pub attrs: BTreeSet<(String, String)>,
    /// Number of data points (i.e. distinct series) in this export.
    pub points: usize,
}

/// A readable handle on everything the paired [`StubExporter`] has received.
#[derive(Clone, Debug, Default)]
pub struct Collected {
    sink: Arc<Mutex<Vec<CollectedMetric>>>,
}

impl Collected {
    /// Every metric collected so far, in export order.
    #[must_use]
    pub fn all(&self) -> Vec<CollectedMetric> {
        self.sink.lock().unwrap().clone()
    }

    /// The first collected metric with this name, if any.
    #[must_use]
    pub fn find(&self, name: &str) -> Option<CollectedMetric> {
        self.all().into_iter().find(|m| m.name == name)
    }

    /// The set of instrument names collected so far.
    #[must_use]
    pub fn names(&self) -> BTreeSet<String> {
        self.all().into_iter().map(|m| m.name).collect()
    }

    /// Drop everything collected so far (so a test can flush in phases).
    pub fn clear(&self) {
        self.sink.lock().unwrap().clear();
    }
}

/// An exporter that records what it is handed instead of sending it anywhere.
#[derive(Debug)]
pub struct StubExporter {
    sink: Arc<Mutex<Vec<CollectedMetric>>>,
}

impl StubExporter {
    /// Build an exporter and a handle to read what it collects.
    #[must_use]
    pub fn new() -> (Self, Collected) {
        let sink = Arc::new(Mutex::new(Vec::new()));
        (
            Self {
                sink: Arc::clone(&sink),
            },
            Collected { sink },
        )
    }
}

impl PushMetricExporter for StubExporter {
    async fn export(&self, metrics: &ResourceMetrics) -> OTelSdkResult {
        let mut sink = self.sink.lock().unwrap();
        for scope in metrics.scope_metrics() {
            for metric in scope.metrics() {
                let (attr_keys, attrs, points) = match metric.data() {
                    AggregatedMetrics::F64(d) => flatten(d),
                    AggregatedMetrics::U64(d) => flatten(d),
                    AggregatedMetrics::I64(d) => flatten(d),
                };
                sink.push(CollectedMetric {
                    name: metric.name().to_owned(),
                    unit: metric.unit().to_owned(),
                    attr_keys,
                    attrs,
                    points,
                });
            }
        }
        Ok(())
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

/// An exporter whose every export fails — for asserting the failure-logging path.
#[derive(Debug, Default)]
pub struct FailingExporter {
    /// Message carried in the returned `InternalFailure`.
    pub detail: String,
}

impl FailingExporter {
    /// Build one that fails with `detail`.
    #[must_use]
    pub fn new(detail: &str) -> Self {
        Self {
            detail: detail.to_owned(),
        }
    }
}

impl PushMetricExporter for FailingExporter {
    async fn export(&self, _metrics: &ResourceMetrics) -> OTelSdkResult {
        Err(opentelemetry_sdk::error::OTelSdkError::InternalFailure(
            self.detail.clone(),
        ))
    }

    fn force_flush(&self) -> OTelSdkResult {
        Ok(())
    }

    fn shutdown_with_timeout(&self, _timeout: Duration) -> OTelSdkResult {
        Ok(())
    }

    fn temporality(&self) -> Temporality {
        Temporality::Cumulative
    }
}

/// Wire an exporter into a `PeriodicReader`-backed provider.
///
/// The interval is deliberately long: tests drive export with an explicit
/// `provider.force_flush()` so the assertion point is deterministic rather than
/// racing a timer.
#[must_use]
pub fn provider_with<E: PushMetricExporter>(exporter: E) -> SdkMeterProvider {
    let reader = PeriodicReader::builder(exporter)
        .with_interval(Duration::from_secs(3600))
        .build();
    SdkMeterProvider::builder().with_reader(reader).build()
}

/// Walk one instrument's data points, collecting attribute keys, (key, value)
/// pairs and the series count.
fn flatten<T>(data: &MetricData<T>) -> (BTreeSet<String>, BTreeSet<(String, String)>, usize) {
    let mut keys = BTreeSet::new();
    let mut attrs = BTreeSet::new();
    let mut points = 0;
    macro_rules! walk {
        ($iter:expr) => {
            for point in $iter {
                points += 1;
                for kv in point.attributes() {
                    keys.insert(kv.key.as_str().to_owned());
                    attrs.insert((kv.key.as_str().to_owned(), kv.value.as_str().into_owned()));
                }
            }
        };
    }
    match data {
        MetricData::Gauge(g) => walk!(g.data_points()),
        MetricData::Sum(s) => walk!(s.data_points()),
        MetricData::Histogram(h) => walk!(h.data_points()),
        MetricData::ExponentialHistogram(h) => walk!(h.data_points()),
    }
    (keys, attrs, points)
}
