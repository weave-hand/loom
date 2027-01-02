//! A configured-but-unreachable collector must not break the process.
//!
//! The endpoint points at `http://127.0.0.1:1` — a port nothing listens on.
//! Startup still succeeds with metrics enabled (an unreachable collector is a
//! runtime condition, not a config error), recording calls still return, and the
//! final flush returns inside OUR configured bound rather than the SDK's
//! hard-coded 5s reader-shutdown wait. That last assertion is what proves
//! `Observability::shutdown`'s own timeout is the one in force.
//!
//! Own test binary: it installs a process-global meter provider.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use loom_observability::{
    HttpMetrics, JobMetrics, JobOutcome, METER_NAME, ObservabilityConfig, init_observability,
};

/// `PeriodicReader::shutdown` blocks on a hard-coded `Duration::from_secs(5)`
/// (carrying a literal `// TODO: Make this timeout configurable`). Our flush
/// must come back well inside that, or the knob is decorative.
const SDK_HARD_CODED_SHUTDOWN_WAIT: Duration = Duration::from_secs(5);

fn cfg() -> ObservabilityConfig {
    let mut vars = HashMap::new();
    vars.insert(
        "LOOM_OTLP_ENDPOINT".to_owned(),
        "http://127.0.0.1:1".to_owned(),
    );
    vars.insert("LOOM_OTLP_INTERVAL_MS".to_owned(), "3600000".to_owned());
    vars.insert("LOOM_OTLP_TIMEOUT_MS".to_owned(), "200".to_owned());
    vars.insert("LOOM_OTLP_SHUTDOWN_TIMEOUT_MS".to_owned(), "500".to_owned());
    ObservabilityConfig::from_map(&vars, "loom-test").unwrap()
}

#[tokio::test]
async fn a_dead_collector_neither_fails_startup_nor_blocks_exit() {
    let cfg = cfg();
    assert!(cfg.metrics_enabled());

    let obs = init_observability(&cfg);
    assert!(
        obs.is_enabled(),
        "an unreachable endpoint is a runtime condition, not a startup failure"
    );

    // Recording must be infallible from the caller's point of view.
    let meter = opentelemetry::global::meter(METER_NAME);
    let http = HttpMetrics::new(&meter);
    let jobs = JobMetrics::new(&meter);
    for _ in 0..100 {
        http.record("/objects/{type}", "GET", 200, 0.004);
        jobs.started("flush_table");
        jobs.finished("flush_table", JobOutcome::Success, 0.5);
    }

    // The final flush has to talk to the dead collector; it must come back
    // bounded by cfg.shutdown_timeout, not by the SDK's 5s.
    let started = Instant::now();
    obs.shutdown();
    let elapsed = started.elapsed();
    assert!(
        elapsed < SDK_HARD_CODED_SHUTDOWN_WAIT,
        "shutdown against a dead collector took {elapsed:?}, i.e. it is the SDK's \
         hard-coded {SDK_HARD_CODED_SHUTDOWN_WAIT:?} wait in force, not \
         LOOM_OTLP_SHUTDOWN_TIMEOUT_MS"
    );
}
