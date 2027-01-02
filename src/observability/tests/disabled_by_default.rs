//! Metrics are OFF unless an endpoint is configured — and "off" means no
//! machinery, not just a `false` flag.
//!
//! `is_enabled()` alone would pass even if `init_observability` built an
//! exporter and started the periodic reader, so this test also asserts the
//! reader's OS thread does not exist. That thread is the observable proof, and
//! it is why this file owns its own test binary: a sibling test that turned
//! metrics on would make the scan vacuous.

use std::collections::HashMap;
use std::time::{Duration, Instant};

use loom_observability::{ObservabilityConfig, init_observability};

/// The SDK names the periodic reader's thread
/// `OpenTelemetry.Metrics.PeriodicReader` (`periodic_reader.rs`). Linux truncates
/// a thread name to 15 bytes in `/proc/<pid>/task/<tid>/comm`, so match on the
/// prefix that survives rather than the full string.
const READER_THREAD_PREFIX: &str = "OpenTelemetry";

fn running_thread_names() -> Vec<String> {
    let mut names = Vec::new();
    let tasks = std::fs::read_dir("/proc/self/task").expect("procfs must be readable");
    for task in tasks {
        let path = task.expect("task dir entry").path().join("comm");
        if let Ok(comm) = std::fs::read_to_string(&path) {
            names.push(comm.trim_end().to_owned());
        }
    }
    names
}

fn reader_thread_running() -> bool {
    running_thread_names()
        .iter()
        .any(|name| name.starts_with(READER_THREAD_PREFIX))
}

#[test]
fn no_endpoint_means_no_exporter_machinery_at_all() {
    // Sanity: the scan is looking at a real, populated procfs.
    assert!(
        !running_thread_names().is_empty(),
        "thread scan found nothing — the assertion below would be vacuous"
    );
    assert!(
        !reader_thread_running(),
        "a periodic reader thread existed before init; this test cannot prove anything"
    );

    let cfg = ObservabilityConfig::from_map(&HashMap::new(), "loom-test").unwrap();
    assert!(!cfg.metrics_enabled());

    let obs = init_observability(&cfg);
    assert!(!obs.is_enabled(), "metrics must default to off");
    assert!(
        !reader_thread_running(),
        "init_observability started a periodic reader thread with no endpoint configured: {:?}",
        running_thread_names()
    );

    // And the disabled handle must not stall the process on the way out.
    let started = Instant::now();
    obs.shutdown();
    assert!(
        started.elapsed() < Duration::from_millis(500),
        "shutdown on the disabled path took {:?}",
        started.elapsed()
    );
}
