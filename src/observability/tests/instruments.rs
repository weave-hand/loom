//! The metric contract: instrument names, units, and the EXACT set of attribute
//! keys each one carries.
//!
//! Asserting the key set (rather than just a count) is what pins the cardinality
//! rule — a raw path, dataset name or subject sneaking in as "just one more
//! label" shows up here as an unexpected key. Also pins the job-kind clamp: an
//! unrecognised kind must land on the literal `unknown`, never mint a series of
//! its own.

use std::collections::BTreeSet;

use loom_observability::{
    ATTR_HTTP_METHOD, ATTR_HTTP_ROUTE, ATTR_HTTP_STATUS_CLASS, ATTR_JOB_KIND, ATTR_JOB_OUTCOME,
    ATTR_JOB_STATE, ATTR_QUERY_OUTCOME, HTTP_COUNT, HTTP_DURATION, HttpMetrics, JOB_DURATION,
    JOB_FINISHED, JOB_STARTED, JobMetrics, JobOutcome, KNOWN_JOB_KINDS, METER_NAME, QUERY_COUNT,
    QUERY_DURATION, QUERY_ROWS, QUEUE_DEPTH, QueryMetrics, QueryOutcome, QueueMetrics, QueueState,
    UNKNOWN_JOB_KIND,
};
use metrics_test_support::{Collected, CollectedMetric, StubExporter, provider_with};
use opentelemetry::metrics::MeterProvider;

fn keys(names: &[&str]) -> BTreeSet<String> {
    names.iter().map(|n| (*n).to_owned()).collect()
}

fn metric(collected: &Collected, name: &str) -> CollectedMetric {
    collected
        .find(name)
        .unwrap_or_else(|| panic!("{name} was not exported; got {:?}", collected.names()))
}

/// Drive every recorder once, flush, and hand back what the exporter saw.
fn drive() -> Collected {
    let (exporter, collected) = StubExporter::new();
    let provider = provider_with(exporter);
    let meter = provider.meter(METER_NAME);

    HttpMetrics::new(&meter).record("/objects/{type}", "GET", 204, 0.012);
    let jobs = JobMetrics::new(&meter);
    jobs.started("flush_table");
    jobs.finished("flush_table", JobOutcome::Success, 1.25);
    QueueMetrics::new(&meter).record("gc_table", QueueState::Available, 7);
    QueryMetrics::new(&meter).record(QueryOutcome::Success, 0.4, 128);

    provider.force_flush().unwrap();
    collected
}

#[test]
fn http_instruments_carry_exactly_route_method_and_status_class() {
    let collected = drive();
    let count = metric(&collected, HTTP_COUNT);
    let duration = metric(&collected, HTTP_DURATION);
    let expected = keys(&[ATTR_HTTP_ROUTE, ATTR_HTTP_METHOD, ATTR_HTTP_STATUS_CLASS]);
    assert_eq!(count.attr_keys, expected);
    assert_eq!(duration.attr_keys, expected);
    assert_eq!(count.unit, "1");
    assert_eq!(duration.unit, "s");
}

#[test]
fn http_records_the_status_class_not_the_code() {
    let collected = drive();
    let count = metric(&collected, HTTP_COUNT);
    assert!(
        count
            .attrs
            .contains(&(ATTR_HTTP_STATUS_CLASS.to_owned(), "2xx".to_owned())),
        "expected a 2xx class attribute, got {:?}",
        count.attrs
    );
    assert!(
        !count.attrs.iter().any(|(_, v)| v == "204"),
        "the literal status code must never be recorded: {:?}",
        count.attrs
    );
}

#[test]
fn job_instruments_carry_exactly_kind_and_outcome() {
    let collected = drive();
    assert_eq!(
        metric(&collected, JOB_STARTED).attr_keys,
        keys(&[ATTR_JOB_KIND]),
        "the start counter has no outcome yet"
    );
    let expected = keys(&[ATTR_JOB_KIND, ATTR_JOB_OUTCOME]);
    assert_eq!(metric(&collected, JOB_FINISHED).attr_keys, expected);
    assert_eq!(metric(&collected, JOB_DURATION).attr_keys, expected);
    assert_eq!(metric(&collected, JOB_STARTED).unit, "1");
    assert_eq!(metric(&collected, JOB_DURATION).unit, "s");
}

#[test]
fn queue_depth_carries_exactly_kind_and_state() {
    let collected = drive();
    let depth = metric(&collected, QUEUE_DEPTH);
    assert_eq!(depth.attr_keys, keys(&[ATTR_JOB_KIND, ATTR_JOB_STATE]));
    assert_eq!(depth.unit, "1");
}

#[test]
fn query_instruments_carry_exactly_the_outcome() {
    let collected = drive();
    let expected = keys(&[ATTR_QUERY_OUTCOME]);
    assert_eq!(metric(&collected, QUERY_COUNT).attr_keys, expected);
    assert_eq!(metric(&collected, QUERY_DURATION).attr_keys, expected);
    assert_eq!(metric(&collected, QUERY_ROWS).attr_keys, expected);
    assert_eq!(metric(&collected, QUERY_DURATION).unit, "s");
    assert_eq!(metric(&collected, QUERY_ROWS).unit, "1");
}

/// A kind reaching the worker loop comes from a DB row, and the dispatch match
/// has an "unknown job kind" fall-through — so a rogue enqueue must not be able
/// to mint a series of its own.
#[test]
fn an_unrecognised_job_kind_is_clamped_to_unknown() {
    let (exporter, collected) = StubExporter::new();
    let provider = provider_with(exporter);
    let meter = provider.meter(METER_NAME);
    let jobs = JobMetrics::new(&meter);

    jobs.started("definitely-not-a-real-kind");
    jobs.finished("definitely-not-a-real-kind", JobOutcome::Panic, 0.1);
    provider.force_flush().unwrap();

    for name in [JOB_STARTED, JOB_FINISHED, JOB_DURATION] {
        let m = metric(&collected, name);
        assert!(
            m.attrs
                .contains(&(ATTR_JOB_KIND.to_owned(), UNKNOWN_JOB_KIND.to_owned())),
            "{name} did not clamp the kind: {:?}",
            m.attrs
        );
        assert!(
            !m.attrs
                .iter()
                .any(|(_, v)| v == "definitely-not-a-real-kind"),
            "{name} recorded the raw kind: {:?}",
            m.attrs
        );
    }
}

#[test]
fn a_known_job_kind_is_recorded_verbatim() {
    let (exporter, collected) = StubExporter::new();
    let provider = provider_with(exporter);
    let meter = provider.meter(METER_NAME);
    JobMetrics::new(&meter).started("typed-transform");
    provider.force_flush().unwrap();
    assert!(
        metric(&collected, JOB_STARTED)
            .attrs
            .contains(&(ATTR_JOB_KIND.to_owned(), "typed-transform".to_owned()))
    );
}

/// Drift guard. This crate is a leaf and must not depend on
/// `control-plane/core`, so it carries its own copy of the closed job-kind set;
/// the *test* may depend on core, and does, so the copy cannot silently rot.
#[test]
fn the_job_kind_set_matches_the_control_plane() {
    assert_eq!(
        KNOWN_JOB_KINDS.iter().copied().collect::<BTreeSet<_>>(),
        control_plane_core::KNOWN_JOB_KINDS
            .iter()
            .copied()
            .collect::<BTreeSet<_>>(),
        "loom_observability::KNOWN_JOB_KINDS has drifted from control_plane_core::KNOWN_JOB_KINDS"
    );
}
