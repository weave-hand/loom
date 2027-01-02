//! `Worker::run` is loom's job-metrics seam. These tests drive the real loop
//! over the in-memory control plane (no Postgres fixture) with a stub-backed
//! global meter provider, and assert what it emitted.
//!
//! Why this seam and not `services/worker`'s dispatcher: only this loop can see
//! a **contained handler panic** as an outcome — by the time the dispatcher
//! returns, a panicking handler has already unwound past it. The `panic` case
//! below is the one that would be impossible to record anywhere else, so it is
//! the load-bearing assertion here.
//!
//! One test function, deliberately: `opentelemetry::global::set_meter_provider`
//! is process-global, and libtest runs test functions on parallel threads, so a
//! second `#[tokio::test]` in this binary would race this one's provider. The
//! helpers below are therefore helpers, not sibling tests.

use std::collections::BTreeSet;
use std::sync::Arc;
use std::sync::atomic::{AtomicU32, Ordering};
use std::time::Duration;

use control_plane_core::{JobFailure, NewJob, Queue};
use control_plane_memory::MemoryControlPlane;
use control_plane_worker::Worker;
use loom_observability::{
    ATTR_JOB_KIND, ATTR_JOB_OUTCOME, JOB_DURATION, JOB_FINISHED, JOB_STARTED,
};
use metrics_test_support::{Collected, CollectedMetric, StubExporter, provider_with};
use tokio_util::sync::CancellationToken;

const LOCK_TIMEOUT: Duration = Duration::from_millis(300);

/// One job kind per outcome, all drawn from the closed `KNOWN_JOB_KINDS` set so
/// nothing is clamped to `unknown`. Distinct kinds are what make "one series per
/// job" equal "one observation per job".
const OK_KIND: &str = "flush_table";
const RETRY_KIND: &str = "gc_table";
const ABANDON_KIND: &str = "compact_table";
const PANIC_KIND: &str = "transform";

const KINDS: [&str; 4] = [OK_KIND, RETRY_KIND, ABANDON_KIND, PANIC_KIND];

fn job(kind: &str) -> NewJob {
    NewJob {
        kind: kind.into(),
        payload: serde_json::json!({}),
        run_at: None,
        priority: 0,
    }
}

fn set(pairs: &[(&str, &str)]) -> BTreeSet<(String, String)> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

fn keys(ks: &[&str]) -> BTreeSet<String> {
    ks.iter().map(|k| (*k).to_owned()).collect()
}

/// Look an instrument up by name, reporting everything that *was* collected when
/// it is missing.
fn metric(collected: &Collected, name: &str) -> CollectedMetric {
    collected
        .find(name)
        .unwrap_or_else(|| panic!("{name} not recorded; saw {:?}", collected.names()))
}

/// What the stub handler does for each seeded kind — one per terminal outcome.
fn handler_result(kind: &str) -> Result<(), JobFailure> {
    match kind {
        OK_KIND => Ok(()),
        // A long delay keeps the retried job's `run_at` beyond this test's
        // window, so it is dequeued exactly once and the per-job counts stay
        // exact.
        RETRY_KIND => Err(JobFailure::retry(
            Duration::from_secs(600),
            "retry this one",
        )),
        ABANDON_KIND => Err(JobFailure::abandon("give up on this one")),
        // Contained by `catch_unwind` in the loop; the default hook prints to
        // stderr first — expected noise.
        _ => panic!("handler blew up"),
    }
}

/// Seed one job per terminal outcome, run the real loop until they have drained,
/// then shut it down. Returns the number of handler entries observed — panic
/// included (incremented before the panic), so "4 series" cannot be a retried
/// job masquerading as a fresh one.
async fn drain_one_job_per_outcome() -> u32 {
    let cp = MemoryControlPlane::new(LOCK_TIMEOUT);
    for kind in KINDS {
        cp.enqueue(job(kind)).await.unwrap();
    }

    let runs = Arc::new(AtomicU32::new(0));
    let r = Arc::clone(&runs);

    let token = CancellationToken::new();
    let t = token.clone();
    let kinds: Vec<String> = KINDS.iter().map(|k| (*k).to_string()).collect();
    let worker =
        Worker::new(cp.clone(), "w1", LOCK_TIMEOUT).with_poll_interval(Duration::from_millis(20));
    let handle = tokio::spawn(async move {
        worker
            .run(&kinds, t, move |j| {
                let r = Arc::clone(&r);
                async move {
                    r.fetch_add(1, Ordering::SeqCst);
                    handler_result(&j.kind)
                }
            })
            .await
    });

    tokio::time::sleep(Duration::from_millis(400)).await;
    token.cancel();
    handle.await.unwrap().unwrap();
    runs.load(Ordering::SeqCst)
}

/// `loom.job.finished`: all four outcomes, one series per job.
fn assert_finished(collected: &Collected) {
    let finished = metric(collected, JOB_FINISHED);
    assert_eq!(
        finished.attr_keys,
        keys(&[ATTR_JOB_KIND, ATTR_JOB_OUTCOME]),
        "the finished counter's attribute keys are exactly the kind/outcome contract"
    );
    assert_eq!(
        finished.attrs,
        set(&[
            (ATTR_JOB_KIND, OK_KIND),
            (ATTR_JOB_KIND, RETRY_KIND),
            (ATTR_JOB_KIND, ABANDON_KIND),
            (ATTR_JOB_KIND, PANIC_KIND),
            (ATTR_JOB_OUTCOME, "success"),
            (ATTR_JOB_OUTCOME, "retry"),
            (ATTR_JOB_OUTCOME, "abandon"),
            (ATTR_JOB_OUTCOME, "panic"),
        ]),
        "all four outcome values recorded, and nothing else"
    );
    assert_eq!(
        finished.points, 4,
        "one finished series per job, not a merged or duplicated one"
    );
    assert_eq!(finished.unit, "1");
}

/// `loom.job.started`: once per job, kind only.
fn assert_started(collected: &Collected) {
    let started = metric(collected, JOB_STARTED);
    assert_eq!(
        started.attr_keys,
        keys(&[ATTR_JOB_KIND]),
        "a dequeue has no outcome yet, so kind is the only attribute"
    );
    assert_eq!(
        started.attrs,
        set(&[
            (ATTR_JOB_KIND, OK_KIND),
            (ATTR_JOB_KIND, RETRY_KIND),
            (ATTR_JOB_KIND, ABANDON_KIND),
            (ATTR_JOB_KIND, PANIC_KIND),
        ]),
        "started fires for every kind, panicking one included"
    );
    assert_eq!(started.points, 4, "started fires once per job");
}

/// `loom.job.duration`: exactly one observation per job.
fn assert_duration(collected: &Collected) {
    let duration = metric(collected, JOB_DURATION);
    assert_eq!(
        duration.attr_keys,
        keys(&[ATTR_JOB_KIND, ATTR_JOB_OUTCOME]),
        "duration carries the same attribute contract as finished"
    );
    assert_eq!(
        duration.points, 4,
        "exactly one duration observation per job — the panicking job included"
    );
    assert_eq!(duration.unit, "s");
}

/// Drain one job per terminal outcome — `Ok(())`, a retryable failure, a
/// terminal failure, and a handler that panics — and assert the loop recorded
/// all four, once each.
#[tokio::test]
async fn records_every_job_outcome_once() {
    let (exporter, collected): (StubExporter, Collected) = StubExporter::new();
    let provider = provider_with(exporter);
    // Installed BEFORE `run`: the loop takes its `Meter` from the global
    // provider on entry, so an install after this point would not be seen.
    opentelemetry::global::set_meter_provider(provider.clone());

    assert_eq!(
        drain_one_job_per_outcome().await,
        4,
        "each of the four jobs ran exactly once"
    );

    provider.force_flush().unwrap();

    assert_finished(&collected);
    assert_started(&collected);
    assert_duration(&collected);
}
