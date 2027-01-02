//! `init_observability` installs a process-global tracing subscriber, so a
//! second call — from a test harness, a re-entrant path, or the standalone
//! composite booting a service in-process — must not panic.
//!
//! Replaces `loom_lifecycle`'s `init_tracing` idempotence test. Own test binary:
//! the subscriber is process-global state.

use std::collections::HashMap;

use loom_observability::{ObservabilityConfig, init_observability};

#[test]
fn double_init_does_not_panic() {
    let cfg = ObservabilityConfig::from_map(&HashMap::new(), "loom-test").unwrap();
    let first = init_observability(&cfg);
    let second = init_observability(&cfg);
    assert!(!first.is_enabled());
    assert!(!second.is_enabled());
    first.shutdown();
    second.shutdown();
}
