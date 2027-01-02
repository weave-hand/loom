//! The HTTP metrics middleware's cardinality contract: a request is recorded
//! against its route *template*, never its expanded path, and an unrouted
//! request buckets under one constant.

use std::collections::BTreeSet;
use std::sync::Arc;

use axum::Router;
use axum::body::Body;
use axum::extract::{Path, Request};
use axum::http::StatusCode;
use axum::routing::get;
use metrics_test_support::{CollectedMetric, StubExporter, provider_with};
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;
use service_runtime::{HttpMetrics, METER_NAME, UNMATCHED_ROUTE, with_http_metrics};
use tower::ServiceExt;

const ROUTE: &str = "/objects/:type_name";
const ATTR_ROUTE: &str = "http.route";
const ATTR_METHOD: &str = "http.request.method";
const ATTR_STATUS_CLASS: &str = "loom.http.status_class";
const HTTP_COUNT: &str = "loom.http.server.request.count";
const HTTP_DURATION: &str = "http.server.request.duration";

async fn objects(Path(type_name): Path<String>) -> String {
    type_name
}

/// A router carrying exactly one templated route, wrapped by the middleware
/// under test.
fn app(metrics: Arc<HttpMetrics>) -> Router {
    with_http_metrics(Router::new().route(ROUTE, get(objects)), metrics)
}

/// A stub-backed provider plus the recorder the middleware will use.
fn harness() -> (
    SdkMeterProvider,
    metrics_test_support::Collected,
    Arc<HttpMetrics>,
) {
    let (exporter, collected) = StubExporter::new();
    let provider = provider_with(exporter);
    let metrics = Arc::new(HttpMetrics::new(&provider.meter(METER_NAME)));
    (provider, collected, metrics)
}

async fn get_path(metrics: Arc<HttpMetrics>, uri: &str) -> StatusCode {
    app(metrics)
        .oneshot(
            Request::builder()
                .uri(uri)
                .body(Body::empty())
                .expect("request builds"),
        )
        .await
        .expect("router is infallible")
        .status()
}

/// Every value recorded for `key` across this instrument's data points.
fn values(metric: &CollectedMetric, key: &str) -> BTreeSet<String> {
    metric
        .attrs
        .iter()
        .filter(|(k, _)| k == key)
        .map(|(_, v)| v.clone())
        .collect()
}

fn metric(collected: &metrics_test_support::Collected, name: &str) -> CollectedMetric {
    collected.find(name).unwrap_or_else(|| {
        panic!(
            "expected {name} to be exported, got {:?}",
            collected.names()
        )
    })
}

/// THE cardinality regression test: two requests differing only in the path
/// parameter must collapse into ONE time series keyed by the route template.
#[tokio::test]
async fn distinct_path_params_share_one_series() {
    let (provider, collected, metrics) = harness();

    assert_eq!(
        get_path(metrics.clone(), "/objects/customer").await,
        StatusCode::OK
    );
    assert_eq!(
        get_path(metrics.clone(), "/objects/order").await,
        StatusCode::OK
    );
    provider.force_flush().expect("flush");

    for name in [HTTP_COUNT, HTTP_DURATION] {
        let m = metric(&collected, name);
        assert_eq!(
            values(&m, ATTR_ROUTE),
            BTreeSet::from([ROUTE.to_owned()]),
            "{name} must record the route template only"
        );
        assert_eq!(m.points, 1, "{name} must hold exactly one series");
    }
}

/// The attribute contract: route template, clamped method, and the status class
/// derived from the raw code.
#[tokio::test]
async fn records_method_and_status_class() {
    let (provider, collected, metrics) = harness();

    assert_eq!(get_path(metrics, "/objects/customer").await, StatusCode::OK);
    provider.force_flush().expect("flush");

    let m = metric(&collected, HTTP_COUNT);
    assert_eq!(
        m.attr_keys,
        BTreeSet::from([
            ATTR_ROUTE.to_owned(),
            ATTR_METHOD.to_owned(),
            ATTR_STATUS_CLASS.to_owned(),
        ]),
        "exactly the three contracted attribute keys"
    );
    assert_eq!(values(&m, ATTR_METHOD), BTreeSet::from(["GET".to_owned()]));
    assert_eq!(
        values(&m, ATTR_STATUS_CLASS),
        BTreeSet::from(["2xx".to_owned()])
    );
}

/// An unrouted request carries no `MatchedPath`; it must bucket under the
/// constant rather than its raw (client-controlled) path.
#[tokio::test]
async fn unrouted_request_buckets_under_the_constant() {
    let (provider, collected, metrics) = harness();

    assert_eq!(
        get_path(metrics, "/nope/deadbeef").await,
        StatusCode::NOT_FOUND
    );
    provider.force_flush().expect("flush");

    let m = metric(&collected, HTTP_COUNT);
    assert_eq!(
        values(&m, ATTR_ROUTE),
        BTreeSet::from([UNMATCHED_ROUTE.to_owned()]),
        "a 404 records the placeholder, never the raw path"
    );
    assert_eq!(
        values(&m, ATTR_STATUS_CLASS),
        BTreeSet::from(["4xx".to_owned()])
    );
}
