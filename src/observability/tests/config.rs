//! `ObservabilityConfig` parsing: defaults, strict rejection of malformed
//! values, overrides, and the metrics-off default.

use std::collections::HashMap;
use std::time::Duration;

use loom_observability::ObservabilityConfig;

fn vars(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_owned(), (*v).to_owned()))
        .collect()
}

#[test]
fn defaults_when_nothing_is_set() {
    let cfg = ObservabilityConfig::from_map(&vars(&[]), "loom-ingest").unwrap();
    assert_eq!(cfg.otlp_endpoint, None);
    assert_eq!(cfg.interval, Duration::from_millis(60_000));
    assert_eq!(cfg.export_timeout, Duration::from_millis(10_000));
    assert_eq!(cfg.shutdown_timeout, Duration::from_millis(2_000));
    assert_eq!(cfg.service_name, "loom-ingest");
}

#[test]
fn metrics_are_off_without_an_endpoint() {
    let cfg = ObservabilityConfig::from_map(&vars(&[]), "loom").unwrap();
    assert!(!cfg.metrics_enabled());
}

#[test]
fn metrics_are_on_with_an_endpoint() {
    let cfg = ObservabilityConfig::from_map(
        &vars(&[("LOOM_OTLP_ENDPOINT", "http://collector:4317")]),
        "loom",
    )
    .unwrap();
    assert!(cfg.metrics_enabled());
    assert_eq!(cfg.otlp_endpoint.as_deref(), Some("http://collector:4317"));
}

#[test]
fn an_empty_endpoint_counts_as_absent() {
    let cfg =
        ObservabilityConfig::from_map(&vars(&[("LOOM_OTLP_ENDPOINT", "  ")]), "loom").unwrap();
    assert!(!cfg.metrics_enabled());
}

#[test]
fn every_duration_knob_is_read() {
    let cfg = ObservabilityConfig::from_map(
        &vars(&[
            ("LOOM_OTLP_INTERVAL_MS", "1500"),
            ("LOOM_OTLP_TIMEOUT_MS", "250"),
            ("LOOM_OTLP_SHUTDOWN_TIMEOUT_MS", "75"),
        ]),
        "loom",
    )
    .unwrap();
    assert_eq!(cfg.interval, Duration::from_millis(1500));
    assert_eq!(cfg.export_timeout, Duration::from_millis(250));
    assert_eq!(cfg.shutdown_timeout, Duration::from_millis(75));
}

#[test]
fn service_name_override_wins_over_the_binary_default() {
    let cfg =
        ObservabilityConfig::from_map(&vars(&[("LOOM_SERVICE_NAME", "custom")]), "loom-worker")
            .unwrap();
    assert_eq!(cfg.service_name, "custom");
}

/// A present-but-malformed value must be a startup error NAMING the key, never a
/// silent fallback to the default.
#[test]
fn a_non_numeric_interval_is_an_error_naming_the_key() {
    let err = ObservabilityConfig::from_map(&vars(&[("LOOM_OTLP_INTERVAL_MS", "abc")]), "loom")
        .expect_err("a non-numeric interval must fail startup");
    let msg = err.to_string();
    assert!(
        msg.contains("LOOM_OTLP_INTERVAL_MS"),
        "error must name the offending key, got: {msg}"
    );
}

#[test]
fn a_negative_interval_is_an_error_naming_the_key() {
    let err = ObservabilityConfig::from_map(&vars(&[("LOOM_OTLP_INTERVAL_MS", "-1")]), "loom")
        .expect_err("a negative interval must fail startup");
    assert!(err.to_string().contains("LOOM_OTLP_INTERVAL_MS"));
}

#[test]
fn a_malformed_export_timeout_is_an_error_naming_the_key() {
    let err = ObservabilityConfig::from_map(&vars(&[("LOOM_OTLP_TIMEOUT_MS", "1.5")]), "loom")
        .expect_err("a non-integer timeout must fail startup");
    assert!(err.to_string().contains("LOOM_OTLP_TIMEOUT_MS"));
}

#[test]
fn a_malformed_shutdown_timeout_is_an_error_naming_the_key() {
    let err =
        ObservabilityConfig::from_map(&vars(&[("LOOM_OTLP_SHUTDOWN_TIMEOUT_MS", "soon")]), "loom")
            .expect_err("a non-numeric shutdown timeout must fail startup");
    assert!(err.to_string().contains("LOOM_OTLP_SHUTDOWN_TIMEOUT_MS"));
}
