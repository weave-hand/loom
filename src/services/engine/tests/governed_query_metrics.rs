//! The governed-query counting adapter (`engine::query_metrics::CountingStream`).
//!
//! Driven over a synthetic `futures::stream::iter` of `RecordBatch`es rather
//! than through `do_get_governed_sql`: the governed execution path needs a
//! Postgres + object-store fixture (that is `:governed-flight`'s job), while the
//! adapter is the part that can silently regress — and it is where the two
//! non-obvious invariants live:
//!
//! 1. recording happens from `Drop`, so a client that disconnects mid-stream is
//!    still counted (`dropped_early_is_still_recorded`), and
//! 2. recording happens from `Drop` *only*, so a fully-consumed stream is
//!    counted once rather than twice (`nothing_is_recorded_before_drop`).
//!
//! The stub exporter flattens data points to names/units/attributes and does not
//! expose the recorded VALUES, so the row sum is asserted through the adapter's
//! own `rows_seen()` (the value `Drop` passes to `QueryMetrics::record`) and the
//! number of records is asserted through the before/after-drop point counts.

use std::sync::Arc;
use std::time::Instant;

use arrow_array::{Int64Array, RecordBatch};
use arrow_flight::error::FlightError;
use arrow_schema::{DataType, Field, Schema};
use engine::query_metrics::{CountingStream, GovernedBatchStream};
use futures::StreamExt;
use loom_observability::{
    ATTR_QUERY_OUTCOME, METER_NAME, QUERY_COUNT, QUERY_DURATION, QUERY_ROWS, QueryMetrics,
    QueryOutcome,
};
use metrics_test_support::{Collected, StubExporter, provider_with};
use opentelemetry::metrics::MeterProvider;
use opentelemetry_sdk::metrics::SdkMeterProvider;

/// A single-column batch of `rows` rows.
fn batch(rows: usize) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("n", DataType::Int64, false)]));
    let col = Int64Array::from((0..rows as i64).collect::<Vec<_>>());
    RecordBatch::try_new(schema, vec![Arc::new(col)]).unwrap()
}

fn iter_stream(items: Vec<Result<RecordBatch, FlightError>>) -> GovernedBatchStream {
    Box::pin(futures::stream::iter(items))
}

/// A stub-exporter-backed provider plus the `QueryMetrics` the adapter records
/// into. Deliberately NOT the process-wide `governed_query_metrics()` handle:
/// injecting the metrics is what makes the adapter unit-testable at all.
fn harness() -> (SdkMeterProvider, Collected, Arc<QueryMetrics>) {
    let (exporter, collected) = StubExporter::new();
    let provider = provider_with(exporter);
    let metrics = Arc::new(QueryMetrics::new(&provider.meter(METER_NAME)));
    (provider, collected, metrics)
}

/// Data points exported for `name` (0 when the instrument has no measurements).
fn points(collected: &Collected, name: &str) -> usize {
    collected.find(name).map_or(0, |m| m.points)
}

/// Assert the three governed-query instruments each carry exactly one series,
/// attributed to `outcome`.
fn assert_recorded_once(collected: &Collected, outcome: QueryOutcome) {
    for name in [QUERY_COUNT, QUERY_DURATION, QUERY_ROWS] {
        let m = collected
            .find(name)
            .unwrap_or_else(|| panic!("{name} was not exported; got {:?}", collected.names()));
        assert_eq!(m.points, 1, "{name} should carry exactly one series");
        assert!(
            m.attrs
                .contains(&(ATTR_QUERY_OUTCOME.to_owned(), outcome.as_str().to_owned())),
            "{name} should be attributed {}, got {:?}",
            outcome.as_str(),
            m.attrs
        );
    }
}

/// (a) Normal end: every row seen is summed, and the outcome is success.
#[tokio::test]
async fn normal_end_sums_rows_and_records_success() {
    let (provider, collected, metrics) = harness();
    let mut stream = CountingStream::new(
        iter_stream(vec![Ok(batch(3)), Ok(batch(2)), Ok(batch(7))]),
        Arc::clone(&metrics),
        Instant::now(),
    );

    let mut delivered = 0;
    while let Some(item) = stream.next().await {
        delivered += item.unwrap().num_rows();
    }
    assert_eq!(delivered, 12, "the adapter must pass every batch through");
    assert_eq!(
        stream.rows_seen(),
        12,
        "rows must accumulate across batches"
    );
    assert_eq!(stream.outcome(), QueryOutcome::Success);

    drop(stream);
    provider.force_flush().unwrap();
    assert_recorded_once(&collected, QueryOutcome::Success);
}

/// (a, second half) Recording happens from `Drop` ONLY. A stream polled to
/// completion must have recorded NOTHING yet — which is what makes "exactly one
/// record per query" true: a recorder that fired at end-of-stream *and* on drop
/// would double-count every successful query, and that is invisible to a
/// value-blind exporter unless the before-drop state is pinned here.
#[tokio::test]
async fn nothing_is_recorded_before_drop() {
    let (provider, collected, metrics) = harness();
    let mut stream = CountingStream::new(
        iter_stream(vec![Ok(batch(4))]),
        Arc::clone(&metrics),
        Instant::now(),
    );
    while let Some(item) = stream.next().await {
        item.unwrap();
    }

    provider.force_flush().unwrap();
    assert_eq!(
        points(&collected, QUERY_COUNT),
        0,
        "end-of-stream must not record; only Drop may, got {:?}",
        collected.all()
    );
    collected.clear();

    drop(stream);
    provider.force_flush().unwrap();
    assert_eq!(points(&collected, QUERY_COUNT), 1);
}

/// (b) An error item makes the query a failure, and the failure latches even
/// though the stream keeps yielding afterwards.
#[tokio::test]
async fn an_error_item_records_failure() {
    let (provider, collected, metrics) = harness();
    let mut stream = CountingStream::new(
        iter_stream(vec![
            Ok(batch(5)),
            Err(FlightError::ProtocolError("boom".to_owned())),
            Ok(batch(1)),
        ]),
        Arc::clone(&metrics),
        Instant::now(),
    );
    while let Some(_item) = stream.next().await {}
    assert_eq!(stream.outcome(), QueryOutcome::Failure);
    assert_eq!(
        stream.rows_seen(),
        6,
        "rows before AND after the error count"
    );

    drop(stream);
    provider.force_flush().unwrap();
    assert_recorded_once(&collected, QueryOutcome::Failure);
}

/// (c) THE reason recording lives in `Drop`: a client that abandons the stream
/// after one batch — a disconnect, or a caller that gives up — is still counted,
/// with the rows it actually received. Move the recording to the
/// `Poll::Ready(None)` branch and this test reports zero series.
#[tokio::test]
async fn dropped_early_is_still_recorded() {
    let (provider, collected, metrics) = harness();
    let mut stream = CountingStream::new(
        iter_stream(vec![Ok(batch(9)), Ok(batch(100)), Ok(batch(100))]),
        Arc::clone(&metrics),
        Instant::now(),
    );

    // Consume ONE batch, then walk away without polling to completion.
    let first = stream.next().await.unwrap().unwrap();
    assert_eq!(first.num_rows(), 9);
    assert_eq!(
        stream.rows_seen(),
        9,
        "only the rows actually delivered are counted"
    );

    provider.force_flush().unwrap();
    assert_eq!(
        points(&collected, QUERY_COUNT),
        0,
        "nothing is recorded while the stream is still alive"
    );

    drop(stream);
    provider.force_flush().unwrap();
    // An abandoned stream is not the engine failing, so it stays a success with a
    // partial row count — the point is that it is COUNTED at all.
    assert_recorded_once(&collected, QueryOutcome::Success);
}
