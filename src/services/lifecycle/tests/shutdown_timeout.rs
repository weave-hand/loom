//! `LOOM_SHUTDOWN_TIMEOUT_MS`/`LOOM_SHUTDOWN_DELAY_MS` parse: default, override,
//! and a strict failure on a malformed value (no silent fallback — the same
//! fail-loud rule as loom's other tuning seams).
use std::collections::HashMap;
use std::time::Duration;

fn map(pairs: &[(&str, &str)]) -> HashMap<String, String> {
    pairs
        .iter()
        .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
        .collect()
}

#[test]
fn defaults_to_twenty_seconds() {
    assert_eq!(
        loom_lifecycle::shutdown_timeout(&map(&[])).unwrap(),
        Duration::from_millis(20_000)
    );
}

#[test]
fn env_overrides_the_default() {
    let vars = map(&[("LOOM_SHUTDOWN_TIMEOUT_MS", "1500")]);
    assert_eq!(
        loom_lifecycle::shutdown_timeout(&vars).unwrap(),
        Duration::from_millis(1500)
    );
}

#[test]
fn a_malformed_value_fails_startup() {
    let vars = map(&[("LOOM_SHUTDOWN_TIMEOUT_MS", "soon")]);
    assert!(loom_lifecycle::shutdown_timeout(&vars).is_err());
}

#[test]
fn the_default_is_under_the_kubernetes_grace_period() {
    // The whole point of the bound: exit on our own terms before the container
    // runtime SIGKILLs us at the end of its 30s default grace period. Both sides
    // are consts, so clippy flags a bare `assert!` as trivially-constant; wrapping
    // it in a `const` block is its own suggested fix and keeps the check live.
    const { assert!(loom_lifecycle::DEFAULT_SHUTDOWN_TIMEOUT_MS < 30_000) }
}

#[test]
fn the_delay_defaults_to_zero() {
    assert_eq!(
        loom_lifecycle::shutdown_delay(&map(&[])).unwrap(),
        Duration::ZERO
    );
}

#[test]
fn env_overrides_the_delay() {
    let vars = map(&[("LOOM_SHUTDOWN_DELAY_MS", "5000")]);
    assert_eq!(
        loom_lifecycle::shutdown_delay(&vars).unwrap(),
        Duration::from_millis(5000)
    );
}

#[test]
fn a_malformed_delay_fails_startup() {
    assert!(loom_lifecycle::shutdown_delay(&map(&[("LOOM_SHUTDOWN_DELAY_MS", "soon")])).is_err());
    assert!(loom_lifecycle::shutdown_delay(&map(&[("LOOM_SHUTDOWN_DELAY_MS", "-1")])).is_err());
}

#[test]
fn the_binary_default_delay_is_zero() {
    // Only the chart's two routed HTTP services pay a pre-drain delay; the
    // worker, the engine, the standalone composite and an interactive ^C must be
    // unchanged by this PR. The chart's 5s value and its fit inside the 30s grace
    // period are pinned by deploy/chart/tests/render_assertions.sh, NOT here — a
    // bare `5_000` literal in this crate would assert nothing about either.
    const { assert!(loom_lifecycle::DEFAULT_SHUTDOWN_DELAY_MS == 0) }
}
