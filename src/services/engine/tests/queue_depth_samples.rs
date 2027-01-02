//! The queue-depth gauge's zero-fill (`engine::scheduler::depth_samples` /
//! `record_depth`).
//!
//! Deliberately NOT a Postgres-fixture test of `depth_loop` itself. The loop is
//! `interval` + `select!` + one `queue_depth()` call — the shape three loops in
//! this module already share — while the part that can silently regress, and the
//! reason this slice exists, is the expansion of a sparse `queue_depth` result
//! into a complete sample set:
//!
//! `Queue::queue_depth` returns **only non-empty buckets and never zero-fills**,
//! and an OpenTelemetry synchronous gauge **retains its last recorded value**.
//! Put those two facts together and a naive sampler reports a drained queue's
//! final non-zero depth forever. Every assertion below pins the fix: the FULL
//! `KNOWN_JOB_KINDS × {available, running}` set is recorded on every tick, with
//! an explicit `0` for every bucket the query did not return.
//!
//! The stub exporter flattens data points to names/units/attributes and does not
//! expose recorded VALUES, so counts are asserted through `depth_samples` (the
//! values `record_depth` passes to the gauge) while the exporter pins the series
//! set and the attribute contract.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use control_plane_core::{KNOWN_JOB_KINDS, QueueDepth};
use engine::scheduler::{depth_samples, record_depth};
use loom_observability::{
    ATTR_JOB_KIND, ATTR_JOB_STATE, METER_NAME, QUEUE_DEPTH, QueueMetrics, QueueState,
};
use metrics_test_support::{Collected, StubExporter, provider_with};
use opentelemetry::metrics::MeterProvider;

/// Every `(kind, state)` bucket the gauge must carry on every tick.
fn bucket_count() -> usize {
    KNOWN_JOB_KINDS.len() * 2
}

fn row(kind: &str, state: &str, count: i64) -> QueueDepth {
    QueueDepth {
        kind: kind.to_owned(),
        state: state.to_owned(),
        count,
    }
}

/// Flatten samples to an order-insensitive `(kind, state) -> count` map, so the
/// assertions are about VALUES rather than iteration order.
fn as_map(samples: &[(&'static str, QueueState, u64)]) -> BTreeMap<(String, String), u64> {
    samples
        .iter()
        .map(|(kind, state, count)| (((*kind).to_owned(), state.as_str().to_owned()), *count))
        .collect()
}

/// The complete expected map: every known kind in both states at `0`, with
/// `overrides` applied. Built from the closed kind set independently of the
/// implementation's own iteration.
fn expected(overrides: &[(&str, QueueState, u64)]) -> BTreeMap<(String, String), u64> {
    let mut map = BTreeMap::new();
    for kind in KNOWN_JOB_KINDS {
        for state in [QueueState::Available, QueueState::Running] {
            map.insert(((*kind).to_owned(), state.as_str().to_owned()), 0_u64);
        }
    }
    for (kind, state, count) in overrides {
        let key = ((*kind).to_owned(), state.as_str().to_owned());
        assert!(
            map.contains_key(&key),
            "test bug: {key:?} is not a known bucket"
        );
        map.insert(key, *count);
    }
    map
}

/// Record `rows` through a stub-exporter-backed gauge and return what was
/// exported for `loom.queue.depth`.
fn exported(rows: &[QueueDepth]) -> metrics_test_support::CollectedMetric {
    let (exporter, collected): (StubExporter, Collected) = StubExporter::new();
    let provider = provider_with(exporter);
    let metrics = QueueMetrics::new(&provider.meter(METER_NAME));
    record_depth(&metrics, rows);
    provider.force_flush().unwrap();
    collected.find(QUEUE_DEPTH).unwrap_or_else(|| {
        panic!(
            "{QUEUE_DEPTH} was not exported; got {:?}",
            collected.names()
        )
    })
}

/// (a) + (b) A kind present in the rows reports its real count — and EVERY other
/// known kind × state reports exactly `0`. The full expected map is asserted,
/// not a `contains`: a sampler that recorded only the non-empty buckets would
/// satisfy any "contains the real count" check while leaving the other 16
/// buckets stale forever.
#[test]
fn present_kinds_report_their_count_and_everything_else_reports_zero() {
    let rows = vec![
        row("transform", "available", 7),
        row("transform", "running", 2),
        row("gc_table", "running", 1),
    ];

    let samples = depth_samples(&rows);
    assert_eq!(
        samples.len(),
        bucket_count(),
        "every known kind must be sampled in both states, exactly once"
    );
    assert_eq!(
        as_map(&samples),
        expected(&[
            ("transform", QueueState::Available, 7),
            ("transform", QueueState::Running, 2),
            ("gc_table", QueueState::Running, 1),
        ]),
        "the queried buckets must carry their real count and every other bucket must be 0"
    );

    // And the same set reaches the gauge: one series per bucket, under exactly
    // the two closed-set attribute keys.
    let metric = exported(&rows);
    assert_eq!(metric.points, bucket_count());
    assert_eq!(
        metric.attr_keys,
        BTreeSet::from([ATTR_JOB_KIND.to_owned(), ATTR_JOB_STATE.to_owned()])
    );
}

/// (c) A fully drained queue — `queue_depth` returns an empty `Vec`, not zeros —
/// still produces a full set of explicit zeros. This is the exact production
/// scenario the stale-gauge bug shows up in: the queue empties and the gauge
/// must fall to 0 rather than freeze at its last reading.
#[test]
fn an_empty_result_still_reports_a_zero_for_every_bucket() {
    let samples = depth_samples(&[]);
    assert_eq!(samples.len(), bucket_count());
    assert_eq!(as_map(&samples), expected(&[]));
    assert!(
        samples.iter().all(|(_, _, count)| *count == 0),
        "a drained queue must report 0, not nothing: {samples:?}"
    );

    assert_eq!(exported(&[]).points, bucket_count());
}

/// (d) A state string outside the closed set (a `failed` row slipping through, a
/// future state, a corrupt column) must not panic and must not mint a series:
/// a bucket outside the zero-filled set would never be refreshed to 0, so it
/// would go stale exactly the way this whole function exists to prevent. Same
/// for an unrecognised kind.
#[test]
fn an_unrecognised_state_or_kind_is_skipped_not_recorded() {
    let rows = vec![
        row("transform", "wedged", 99),
        row("transform", "failed", 42),
        row("no_such_kind", "available", 13),
        row("gc_table", "available", 3),
    ];

    let samples = depth_samples(&rows);
    assert_eq!(samples.len(), bucket_count(), "no extra buckets");
    assert_eq!(
        as_map(&samples),
        expected(&[("gc_table", QueueState::Available, 3)]),
        "only the recognised bucket counts; the rest stay 0"
    );

    let metric = exported(&rows);
    assert_eq!(metric.points, bucket_count());
    let states: BTreeSet<&str> = metric
        .attrs
        .iter()
        .filter(|(key, _)| key == ATTR_JOB_STATE)
        .map(|(_, value)| value.as_str())
        .collect();
    assert_eq!(
        states,
        BTreeSet::from(["available", "running"]),
        "no bogus state label may reach the gauge"
    );
    assert!(
        !metric
            .attrs
            .contains(&(ATTR_JOB_KIND.to_owned(), "no_such_kind".to_owned())),
        "an unknown kind must not mint a series: {:?}",
        metric.attrs
    );
}

/// The loop's cadence knob is in MILLISECONDS, as `_MS` says — the neighbouring
/// `EngineTuning` knobs are all `_SECS`, so a copy-paste `from_secs` here would
/// turn a 15-second default into a 15 000-second one (over four hours) with no
/// other symptom.
#[test]
fn the_tick_knob_is_milliseconds() {
    let default = engine::EngineTuning::from_map(&HashMap::new()).unwrap();
    assert_eq!(
        default.queue_depth_tick,
        std::time::Duration::from_millis(15_000)
    );

    let set = engine::EngineTuning::from_map(&HashMap::from([(
        "LOOM_ENGINE_QUEUE_DEPTH_TICK_MS".to_owned(),
        "250".to_owned(),
    )]))
    .unwrap();
    assert_eq!(set.queue_depth_tick, std::time::Duration::from_millis(250));
}
