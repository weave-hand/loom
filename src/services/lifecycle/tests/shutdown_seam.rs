//! The `Shutdown` seam: one signal fans out to every serve future, and the drain
//! deadline bounds how long the process waits for in-flight work once it fires.
use std::time::Duration;

use loom_lifecycle::{Shutdown, run_bounded};
use tracing_test::traced_test;

const BOUND: Duration = Duration::from_millis(150);

#[tokio::test]
async fn signalled_resolves_once_the_driving_future_resolves() {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let sd = Shutdown::driven_by(async move { drop(rx.await) }, BOUND);

    let a = sd.signalled();
    let b = sd.signalled();
    tx.send(()).unwrap();

    // Every handed-out future resolves — the seam fans one signal out to many.
    tokio::time::timeout(Duration::from_secs(5), async {
        a.await;
        b.await;
    })
    .await
    .expect("signalled() futures did not resolve after the signal fired");
}

#[tokio::test]
async fn the_drain_deadline_does_not_fire_before_the_signal() {
    let sd = Shutdown::driven_by(std::future::pending::<()>(), Duration::from_millis(10));
    // Well past the bound, but the signal never fired, so the deadline must not.
    let early = tokio::time::timeout(Duration::from_millis(200), sd.drain_deadline()).await;
    assert!(early.is_err(), "the drain deadline fired before the signal");
}

#[tokio::test]
async fn run_bounded_returns_the_work_result_when_work_finishes_first() {
    let sd = Shutdown::driven_by(std::future::ready(()), Duration::from_secs(30));
    let out: Result<(), &str> = run_bounded(&sd, Box::pin(async { Err("serve failed") })).await;
    assert_eq!(out, Err("serve failed"), "the work's own result must win");
}

// `run_bounded`'s `select!` is `biased;` so already-completed work wins over a
// deadline that fired in the same tick. Cancel the token BEFORE calling
// `run_bounded` (rather than relying on `driven_by`'s background task to race
// it) so `sd.drain_deadline()` is Ready on its very first poll too — with a
// `Duration::ZERO` bound, `token.cancelled()` and the trailing zero-length
// `sleep` both resolve without registering a waiter, so both the work arm and
// the deadline arm are simultaneously ready on the first poll of `select!`.
// Without `biased;` (or with the arms reordered), `select!` picks a ready
// branch at random, so this would flake rather than fail outright.
#[tokio::test]
async fn run_bounded_prefers_ready_work_over_a_deadline_that_fired_in_the_same_tick() {
    let sd = Shutdown::driven_by(std::future::pending(), Duration::ZERO);
    sd.token().cancel();
    let out: Result<(), &str> = run_bounded(&sd, Box::pin(async { Err("work won") })).await;
    assert_eq!(
        out,
        Err("work won"),
        "biased select must prefer already-ready work over the deadline arm"
    );
}

// The bound is only useful if it is loud: an operator seeing a pod exit needs to
// know work was severed rather than drained. `#[traced_test]` captures the span
// for this test; assert on the MESSAGE, not the fn name (which would be trivially
// present — see the note in postgres/tests/fixture_timing.rs).
//
// ATTRIBUTE ORDER MATTERS: `#[tokio::test]` FIRST, `#[traced_test]` SECOND — the
// tracing-test macro must wrap the already-async-transformed fn. Both existing
// users in the tree do it this way (ingest/tests/api_error.rs:108-109,
// query-api/tests/serving_fault_logging.rs); the reverse order does not capture.
#[tokio::test]
#[traced_test]
async fn run_bounded_gives_up_on_stuck_work_after_the_bound_and_says_so() {
    let sd = Shutdown::driven_by(std::future::ready(()), BOUND);
    let started = std::time::Instant::now();

    // Work that never completes — a job wedged past the grace period.
    let out: Result<(), &str> = tokio::time::timeout(
        Duration::from_secs(5),
        run_bounded(&sd, Box::pin(std::future::pending())),
    )
    .await
    .expect("run_bounded hung past its own bound");

    assert_eq!(
        out,
        Ok(()),
        "an expired drain exits cleanly, not with an error"
    );
    assert!(
        started.elapsed() >= BOUND,
        "run_bounded gave up before the bound elapsed: {:?}",
        started.elapsed()
    );
    assert!(
        logs_contain("graceful shutdown timed out"),
        "an expired drain must log loudly that work was severed"
    );
}

const DELAY: Duration = Duration::from_millis(200);

#[tokio::test]
async fn draining_does_not_resolve_before_the_signal_plus_the_delay() {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let sd = Shutdown::driven_by(async move { drop(rx.await) }, BOUND).with_delay(DELAY);
    let draining = sd.draining();
    tx.send(()).unwrap();

    // signalled() is immediate; draining() must still be pending well inside the delay.
    tokio::time::timeout(Duration::from_secs(5), sd.signalled())
        .await
        .expect("signalled() must resolve at the signal, not at signal + delay");
    assert!(
        tokio::time::timeout(DELAY / 2, draining).await.is_err(),
        "draining() resolved before the delay elapsed"
    );
}

#[tokio::test]
async fn draining_resolves_after_the_delay() {
    let sd = Shutdown::driven_by(std::future::ready(()), BOUND).with_delay(DELAY);
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(5), sd.draining())
        .await
        .expect("draining() never resolved");
    assert!(
        started.elapsed() >= DELAY,
        "draining() short-changed the delay"
    );
}

#[tokio::test]
async fn with_a_zero_delay_draining_matches_signalled() {
    // The binary default. Worker, engine, standalone and ^C must be unchanged.
    let sd = Shutdown::driven_by(std::future::ready(()), BOUND);
    assert_eq!(sd.delay(), Duration::ZERO);
    tokio::time::timeout(Duration::from_millis(500), sd.draining())
        .await
        .expect("a zero-delay draining() must resolve as promptly as signalled()");
}

#[tokio::test]
async fn the_drain_bound_is_measured_after_the_delay() {
    let sd = Shutdown::driven_by(std::future::ready(()), BOUND).with_delay(DELAY);
    let started = std::time::Instant::now();
    tokio::time::timeout(Duration::from_secs(5), sd.drain_deadline())
        .await
        .expect("drain_deadline never fired");
    assert!(
        started.elapsed() >= DELAY + BOUND,
        "the drain bound was measured from the signal, not from the end of the delay: {:?}",
        started.elapsed()
    );
}

#[tokio::test]
async fn is_signalled_reports_the_signal_not_the_delay() {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let sd = Shutdown::driven_by(async move { drop(rx.await) }, BOUND).with_delay(DELAY);
    assert!(!sd.is_signalled(), "not signalled yet");
    tx.send(()).unwrap();
    sd.signalled().await;
    assert!(sd.is_signalled(), "is_signalled must flip at the signal");
}

// Without this, a draining pod emits no record of having received SIGTERM at
// all (the only other two log lines in this module are the handler-registration
// failure and the drain-timeout, neither of which fires on a normal drain).
// `#[traced_test]` names the captured span after this fn, so assert on the
// MESSAGE/FIELD content, not the fn name — same gotcha as the test above.
#[tokio::test]
#[traced_test]
async fn driven_by_logs_once_when_the_signal_arrives_with_the_delay_and_bound() {
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();
    let sd = Shutdown::driven_by(async move { drop(rx.await) }, BOUND).with_delay(DELAY);
    tx.send(()).unwrap();

    tokio::time::timeout(Duration::from_secs(5), sd.signalled())
        .await
        .expect("signalled() never resolved");
    // The background task logs right after `signal.await`, which races the
    // token cancellation `signalled()` awaits on the very same line — give it
    // a moment to actually emit before asserting.
    tokio::time::sleep(Duration::from_millis(20)).await;

    assert!(
        logs_contain("shutdown signalled"),
        "driven_by must log once when the signal arrives"
    );
    assert!(
        logs_contain(&format!("delay_ms={}", DELAY.as_millis())),
        "the logged event must carry the configured delay"
    );
    assert!(
        logs_contain(&format!("timeout_ms={}", BOUND.as_millis())),
        "the logged event must carry the configured bound"
    );
}
