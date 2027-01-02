//! Acceptance test for the pre-drain delay: `/readyz` answers 503 on a brand
//! new connection for the whole delay window after SIGTERM, and the listener
//! is only dropped once the window closes.
//!
//! This is observable ONLY because [`service_runtime::serve_with_shutdown`]
//! is wired to `Shutdown::draining()` rather than `Shutdown::signalled()`:
//! axum 0.7's `with_graceful_shutdown` drops the TCP listener the instant its
//! shutdown future resolves, while letting already-accepted connections run
//! to completion. `draining()` holds that future pending for `delay` past the
//! signal, so the listener — and therefore a fresh `/readyz` probe — stays
//! answerable through the whole window. A kubelet always dials a *new*
//! connection for each liveness/readiness probe, never reusing one, which is
//! exactly the case this test exercises.
//!
//! Like `serve_shutdown.rs`, this test drives the server over a real socket
//! instead of an in-process router call, because the listener-drop behaviour
//! only exists at that layer. The two tests are complementary, not
//! duplicative: `serve_shutdown.rs` proves the drain is graceful (an
//! in-flight request survives shutdown and `serve` waits for it); this one
//! proves readiness stays reachable *through* the pre-drain delay before the
//! listener closes at all.
use std::time::Duration;

use axum::{Router, routing::get};
use service_runtime::Shutdown;
use tokio::io::{AsyncReadExt as _, AsyncWriteExt as _};
use tokio::time::sleep;

/// Pre-drain delay: how long the listener is held open past the signal.
const DELAY: Duration = Duration::from_millis(400);
/// The `/slow` handler's sleep: long enough that the signal lands mid-request
/// and that the drain-bound (30s) never comes into play in this test. Kept
/// well clear of the pre-drain window's close (signal + `DELAY` ≈ 450ms) so
/// `assert_serve_still_draining`'s check — which lands at ≈550ms — has a real
/// margin against `/slow` resolving out from under it under scheduler
/// contention, rather than the ~350ms margin a tighter value would leave.
const SLOW: Duration = Duration::from_millis(1800);

#[tokio::test]
async fn readyz_answers_503_through_the_delay_then_refuses() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (tx, rx) = tokio::sync::oneshot::channel::<()>();

    let sd = Shutdown::driven_by(async move { drop(rx.await) }, Duration::from_secs(30))
        .with_delay(DELAY);

    let router = Router::new()
        .route(
            "/slow",
            get(|| async {
                sleep(SLOW).await;
                "done"
            }),
        )
        .merge(service_runtime::health_routes(vec![
            service_runtime::shutdown_ready_check(&sd),
        ]));

    // `serve` must be wired to `sd.draining()`, not `sd.signalled()` — that is
    // exactly the distinction this test pins, and the sabotage in the task
    // report flips this one word to prove it.
    let mut serve = tokio::spawn(async move {
        service_runtime::serve_with_shutdown(listener, router, sd.draining()).await
    });

    // t≈0: fire off the slow request. It won't get a response until t≈900ms.
    let client = tokio::spawn(async move {
        let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
        // `Connection: close` both terminates `read_to_end` on the response
        // (rather than blocking on an idle keep-alive socket) and, just as
        // importantly, lets this connection's task finish and drop its
        // handle once the response is written — axum's graceful shutdown
        // cannot complete while a connection task is still alive, so without
        // this header `serve` would never return even after the drain.
        stream
            .write_all(b"GET /slow HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
            .await
            .unwrap();
        let mut body = Vec::new();
        stream.read_to_end(&mut body).await.unwrap();
        String::from_utf8_lossy(&body).into_owned()
    });

    // t≈50ms: signal shutdown while `/slow` is in flight. The delay window
    // now runs to t≈450ms.
    sleep(Duration::from_millis(50)).await;
    tx.send(()).unwrap();

    // t≈100ms: well inside the window (signal has certainly propagated, and
    // ~350ms of window remain). A brand-new connection must see /readyz as
    // 503 with the shutdown dependency named, and a second brand-new
    // connection must still see /livez as 200 — the process is alive and
    // still accepting, only not ready.
    sleep(Duration::from_millis(50)).await;
    assert_probes_mid_drain(addr).await;

    // From t≈100ms, sleep the full DELAY again, landing at t≈500ms — ~50ms
    // past the t≈450ms window close, with well over a second still left
    // before `/slow` answers at t≈1800ms. Deliberately not sleeping to land
    // at exactly t≈450ms: axum only drops the listener when its accept
    // `select!` next polls, so a wake-up at the exact boundary is a coin flip
    // between "already dropped" and "not yet" — landing 50ms past it removes
    // that race (a timer-wheel deadline separation, serviced in order, not a
    // margin that contention could erode) while still leaving a wide margin
    // before `/slow` would otherwise resolve and confound the ordering
    // assertion below.
    sleep(DELAY).await;
    assert_fresh_dial_refused(addr).await;

    // Still well inside `/slow`'s 1800ms sleep (we're at t≈500ms): if `serve`
    // had already returned, that would mean the drain did not wait for the
    // in-flight request, which the ordering assertion below would then be
    // unable to distinguish from a correct-but-coincidentally-late response.
    assert_serve_still_draining(&mut serve).await;

    assert_drain_finishes(client, serve).await;
}

/// Assert the in-window probe states: a brand-new `/readyz` connection sees
/// 503 naming the shutdown dependency, and a second brand-new `/livez`
/// connection still sees 200 — the process is alive and still accepting,
/// only not ready.
async fn assert_probes_mid_drain(addr: std::net::SocketAddr) {
    let readyz_body = probe(addr, "/readyz").await;
    assert!(
        readyz_body.contains("503 Service Unavailable"),
        "expected 503 inside the pre-drain window, got: {readyz_body}"
    );
    assert!(
        readyz_body.contains("shutdown") && readyz_body.contains("shutting down"),
        "expected the shutdown dependency's name and detail in the body, got: {readyz_body}"
    );

    let livez_body = probe(addr, "/livez").await;
    assert!(
        livez_body.contains("200 OK") && livez_body.contains("ok"),
        "expected /livez to stay 200 inside the pre-drain window, got: {livez_body}"
    );
}

/// Assert a fresh dial is refused once the pre-drain window has closed —
/// the listener itself is gone, not just answering unready.
async fn assert_fresh_dial_refused(addr: std::net::SocketAddr) {
    let refused = tokio::net::TcpStream::connect(addr).await;
    assert_eq!(
        refused.as_ref().err().map(std::io::Error::kind),
        Some(std::io::ErrorKind::ConnectionRefused),
        "expected a fresh connection to be refused (ConnectionRefused) once the \
         pre-drain window closed, got: {refused:?}"
    );
}

/// Assert `serve` has not yet returned. If it had, the drain would not have
/// waited for the in-flight `/slow` request, which [`assert_drain_finishes`]
/// would then be unable to distinguish from a correct-but-coincidentally-late
/// response.
async fn assert_serve_still_draining(
    serve: &mut tokio::task::JoinHandle<Result<(), service_runtime::RuntimeError>>,
) {
    assert!(
        tokio::time::timeout(Duration::from_millis(50), serve)
            .await
            .is_err(),
        "serve returned before the in-flight /slow request completed"
    );
}

/// Assert the in-flight `/slow` request completed successfully (the drain
/// did not sever it) and that `serve` then joins `Ok` — a graceful drain.
async fn assert_drain_finishes(
    client: tokio::task::JoinHandle<String>,
    serve: tokio::task::JoinHandle<Result<(), service_runtime::RuntimeError>>,
) {
    let body = tokio::time::timeout(Duration::from_secs(5), client)
        .await
        .expect("the in-flight /slow request never completed")
        .unwrap();
    assert!(
        body.contains("200 OK") && body.contains("done"),
        "the in-flight /slow request was severed by shutdown: {body}"
    );

    let joined = tokio::time::timeout(Duration::from_secs(5), serve)
        .await
        .expect("serve_with_shutdown did not return after the drain");
    assert!(joined.unwrap().is_ok(), "a graceful drain returns Ok");
}

/// Open a brand-new connection to `addr` and GET `path`, returning the raw
/// response text. Each call is its own connection — never reused — matching
/// how a kubelet dials each liveness/readiness probe.
async fn probe(addr: std::net::SocketAddr, path: &str) -> String {
    let mut stream = tokio::net::TcpStream::connect(addr).await.unwrap();
    stream
        .write_all(
            format!("GET {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n")
                .as_bytes(),
        )
        .await
        .unwrap();
    let mut body = Vec::new();
    stream.read_to_end(&mut body).await.unwrap();
    String::from_utf8_lossy(&body).into_owned()
}
