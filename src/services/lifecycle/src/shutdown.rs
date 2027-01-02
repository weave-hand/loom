//! Process shutdown: the signal source every loom binary listens on.
//!
//! Container runtimes send **SIGTERM**; an interactive `^C` sends SIGINT. A binary
//! that listens for only one of them is SIGKILLed at the end of its termination
//! grace period, severing in-flight work — the defect this module exists to
//! prevent. One definition, used by all of them.

use std::future::Future;

/// Register the SIGINT and SIGTERM streams **now**, returning a future that
/// resolves when either fires.
///
/// Registration is eager and synchronous on purpose: until a listener exists the
/// kernel's default disposition for SIGTERM is *terminate the process*, so a
/// helper that only registers when its future is first polled leaves a startup
/// window in which a SIGTERM kills the process outright — exactly the failure this
/// module exists to prevent, and a real one during fast rolling restarts.
///
/// Must be called from within a tokio runtime (the signal driver lives there).
pub(crate) fn register_signals() -> std::io::Result<impl Future<Output = ()> + Send + 'static> {
    use tokio::signal::unix::{SignalKind, signal};
    let mut term = signal(SignalKind::terminate())?;
    let mut int = signal(SignalKind::interrupt())?;
    Ok(async move {
        tokio::select! {
            _ = term.recv() => {}
            _ = int.recv() => {}
        }
    })
}

/// Resolve on SIGINT or SIGTERM.
///
/// If the handlers cannot be registered this returns immediately rather than
/// panicking: a process that cannot listen for shutdown degrades to "shut down
/// now" instead of refusing to run.
pub async fn shutdown_signal() {
    if let Ok(signals) = register_signals() {
        signals.await;
    }
}

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use loom_config::ConfigError;
use tokio_util::sync::CancellationToken;

/// Default drain bound, in milliseconds. Comfortably under Kubernetes' 30 s
/// default termination grace period, so the process exits on its own terms
/// rather than being SIGKILLed with work in flight.
pub const DEFAULT_SHUTDOWN_TIMEOUT_MS: u64 = 20_000;

/// Read the drain bound from the env snapshot (`LOOM_SHUTDOWN_TIMEOUT_MS`,
/// default [`DEFAULT_SHUTDOWN_TIMEOUT_MS`]). Strict parse: a malformed value
/// fails startup rather than silently falling back to the default.
pub fn shutdown_timeout(vars: &HashMap<String, String>) -> Result<Duration, ConfigError> {
    let mut ms = DEFAULT_SHUTDOWN_TIMEOUT_MS;
    loom_config::overlay_opt(vars, "LOOM_SHUTDOWN_TIMEOUT_MS", &mut ms)?;
    Ok(Duration::from_millis(ms))
}

/// Default pre-drain delay, in milliseconds. Zero: only the deploy chart's
/// routed HTTP services (query-api, ingest) set `LOOM_SHUTDOWN_DELAY_MS`
/// above zero so they can keep answering requests — and an honest `/readyz`
/// 503 — while kube-proxy and the gateway stop routing to the terminating
/// pod. Every other binary (worker, engine, the standalone composite, an
/// interactive `^C`) has no routing lag to wait out, so it must stay at zero.
pub const DEFAULT_SHUTDOWN_DELAY_MS: u64 = 0;

/// Read the pre-drain delay from the env snapshot (`LOOM_SHUTDOWN_DELAY_MS`,
/// default [`DEFAULT_SHUTDOWN_DELAY_MS`]). Strict parse: a malformed value
/// fails startup rather than silently falling back to the default — the same
/// rule as [`shutdown_timeout`].
pub fn shutdown_delay(vars: &HashMap<String, String>) -> Result<Duration, ConfigError> {
    let mut ms = DEFAULT_SHUTDOWN_DELAY_MS;
    loom_config::overlay_opt(vars, "LOOM_SHUTDOWN_DELAY_MS", &mut ms)?;
    Ok(Duration::from_millis(ms))
}

/// The process's shutdown seam: one signal source fanned out to every serve
/// future, plus the deadline that bounds the drain once the signal fires, plus
/// an optional pre-drain delay that holds the drain off for a fixed window
/// after the signal.
///
/// Cheap to clone (a `CancellationToken` handle, a `Duration` and an
/// `Arc<AtomicU64>`). `delay` is stored behind the atomic rather than a plain
/// `Duration` so that [`Shutdown::with_delay`] — called on the value returned
/// by [`Shutdown::install`]/[`Shutdown::driven_by`], after the background
/// watch task has already been spawned — can still update the figure that
/// task logs when the signal arrives; every clone shares the same cell.
#[derive(Clone, Debug)]
pub struct Shutdown {
    token: CancellationToken,
    bound: Duration,
    delay: Arc<AtomicU64>,
}

/// Read `cell` (milliseconds) as a [`Duration`].
fn load_delay(cell: &AtomicU64) -> Duration {
    Duration::from_millis(cell.load(Ordering::Relaxed))
}

impl Shutdown {
    /// Register the SIGINT/SIGTERM handlers and watch for them in a background
    /// task. `bound` is the drain deadline, measured from when the signal fires.
    ///
    /// Registration happens **before this returns**, so a signal arriving in the
    /// first instants of process life is caught rather than killing the process.
    /// Must be called from within a tokio runtime.
    ///
    /// If the handlers cannot be registered the seam degrades to "already
    /// signalled" — the same failure mode as [`shutdown_signal`]: a process that
    /// cannot listen for shutdown drains now rather than refusing to start.
    #[must_use]
    pub fn install(bound: Duration) -> Shutdown {
        match register_signals() {
            Ok(signals) => Shutdown::driven_by(signals, bound),
            Err(e) => {
                // This degradation makes the process drain immediately and exit 0,
                // which looks like a clean, intentional completion under
                // Kubernetes — with nothing else logged, an operator has no way to
                // tell "finished" from "could not listen for SIGTERM." Log it at
                // the same severity as the drain-timeout case so it is not silent.
                tracing::error!(
                    error = %e,
                    "failed to register SIGINT/SIGTERM handlers; shutting down immediately instead of listening for signals"
                );
                Shutdown::driven_by(std::future::ready(()), bound)
            }
        }
    }

    /// The same seam driven by an arbitrary future instead of process signals, so
    /// its semantics are testable without raising real signals.
    #[must_use]
    pub fn driven_by(
        signal: impl Future<Output = ()> + Send + 'static,
        bound: Duration,
    ) -> Shutdown {
        let token = CancellationToken::new();
        let sig = token.clone();
        let delay = Arc::new(AtomicU64::new(0));
        let delay_for_task = Arc::clone(&delay);
        drop(tokio::spawn(async move {
            signal.await;
            // The only record that this process ever saw a shutdown signal: log it
            // here, once, before `draining()`'s delay (if any) and `drain_deadline()`'s
            // bound (if in-flight work doesn't finish first) play out. Per-poll
            // callers (e.g. `/readyz`'s shutdown check) deliberately do not log again —
            // see the comment on `ShutdownReadyCheck::check` in
            // `runtime::health`.
            tracing::info!(
                delay_ms = delay_for_task.load(Ordering::Relaxed),
                timeout_ms = u64::try_from(bound.as_millis()).unwrap_or(u64::MAX),
                "shutdown signalled; draining after the delay, bounded by the timeout"
            );
            sig.cancel();
        }));
        Shutdown {
            token,
            bound,
            delay,
        }
    }

    /// Set the pre-drain delay. Consuming builder: call it right after
    /// [`Shutdown::install`]/[`Shutdown::driven_by`], before handing the seam
    /// to any serve future.
    ///
    /// Kept separate from `install`'s/`driven_by`'s own parameters rather than
    /// a third positional argument, so their five existing call sites need no
    /// change — only the two HTTP services that read `LOOM_SHUTDOWN_DELAY_MS`
    /// chain this on.
    #[must_use]
    pub fn with_delay(self, delay: Duration) -> Shutdown {
        let ms = u64::try_from(delay.as_millis()).unwrap_or(u64::MAX);
        self.delay.store(ms, Ordering::Relaxed);
        self
    }

    /// The underlying token, for components that already take one (the worker's
    /// dispatch loop).
    #[must_use]
    pub fn token(&self) -> CancellationToken {
        self.token.clone()
    }

    /// Resolves when shutdown is signalled. Hand one to each serve future.
    ///
    /// This is the **readiness** flip: it resolves at the signal itself, not
    /// after the pre-drain delay, so `/readyz` turns unhealthy the instant
    /// SIGTERM arrives — the earliest honest moment to tell kube-proxy and the
    /// gateway to stop routing here. Use [`Shutdown::draining`], not this, for
    /// the future that actually ends the serve loop: awaiting `signalled()`
    /// in a graceful-shutdown hook would close the listener immediately and
    /// make the delay pointless, since axum 0.7 stops accepting connections
    /// the instant that future resolves.
    //
    // No `#[must_use]` here: `Future` itself already carries one, so adding a
    // second trips clippy::double_must_use.
    pub fn signalled(&self) -> impl Future<Output = ()> + Send + 'static {
        let token = self.token.clone();
        async move { token.cancelled().await }
    }

    /// Resolves `delay` after the signal fires — never before.
    ///
    /// This is the **serve** future: wire it, not [`Shutdown::signalled`],
    /// into a listener's graceful-shutdown hook. While it is still pending the
    /// listener keeps accepting connections — so in-flight work can finish and
    /// a fresh probe dial still gets an honest `/readyz` 503 — for the window
    /// in which kube-proxy and the gateway may not yet have noticed this pod
    /// is terminating and pulled it from their routing tables. That does not
    /// mean the pod stays "in rotation" (it is dropped from ready endpoints at
    /// `deletionTimestamp`, before this future is even created) or that it can
    /// keep serving everything: a query-api pod in this window answers probes
    /// and anything servable without the engine, but its engine-backed reads
    /// fail, because the engine sidecar (no delay of its own) stops accepting
    /// at the signal. The delay defaults to zero ([`DEFAULT_SHUTDOWN_DELAY_MS`]),
    /// so only the chart's two HTTP services that opt in via `with_delay` pay
    /// it; every other caller sees `draining()` resolve exactly when
    /// `signalled()` does.
    //
    // No `#[must_use]` here either, for the same reason as `signalled`.
    pub fn draining(&self) -> impl Future<Output = ()> + Send + 'static {
        let token = self.token.clone();
        let delay = load_delay(&self.delay);
        async move {
            token.cancelled().await;
            tokio::time::sleep(delay).await;
        }
    }

    /// Resolves `delay + bound` after the signal fires — never before.
    ///
    /// The drain bound is measured from the signal, same as always, but now
    /// spans the pre-drain delay too: a caller that holds the listener open
    /// for `delay` before draining must not have that wait eat into its own
    /// drain budget, or the bound silently shrinks by `delay` for exactly the
    /// services that opted into a delay.
    //
    // No `#[must_use]` here either, for the same reason as `signalled`.
    pub fn drain_deadline(&self) -> impl Future<Output = ()> + Send + 'static {
        let token = self.token.clone();
        let total = load_delay(&self.delay) + self.bound;
        async move {
            token.cancelled().await;
            tokio::time::sleep(total).await;
        }
    }

    /// The configured drain bound.
    #[must_use]
    pub fn bound(&self) -> Duration {
        self.bound
    }

    /// The configured pre-drain delay.
    #[must_use]
    pub fn delay(&self) -> Duration {
        load_delay(&self.delay)
    }

    /// Whether shutdown has been signalled yet. A point-in-time snapshot for
    /// callers that need to branch synchronously (e.g. a readiness check
    /// answering a single HTTP request) rather than await [`Shutdown::signalled`].
    #[must_use]
    pub fn is_signalled(&self) -> bool {
        self.token.is_cancelled()
    }
}

/// Drive `work` — a serve loop already wired to `sd.signalled()` — to completion,
/// giving up `bound` after the shutdown signal fires.
///
/// `work` arrives boxed: a service's serve future is tens of KiB (it inlines the
/// whole call graph it awaits), and taking it by value would carry all of it in
/// this function's own future frame — and, transitively, in every caller's frame
/// that awaits `run_bounded` — tripping `clippy::large_futures`. A caller builds
/// it with `Box::pin(service::serve(...))`.
///
/// Abandoning wedged work (a job's lease then lapses and reclaim re-runs it) beats
/// being SIGKILLed past the container's grace period, so an expired drain is a
/// clean exit; it logs at ERROR because it means work was severed.
pub async fn run_bounded<E, F>(sd: &Shutdown, work: std::pin::Pin<Box<F>>) -> Result<(), E>
where
    F: Future<Output = Result<(), E>>,
{
    tokio::select! {
        // Prefer a completed drain over a deadline that fired in the same tick.
        biased;
        res = work => res,
        () = sd.drain_deadline() => {
            // `drain_deadline` fires at signal + delay + bound, so the true
            // give-up time is `delay_ms + timeout_ms`, not `timeout_ms` alone
            // — reporting `bound()` on its own under-reports by the delay on
            // exactly the path an operator most needs the real number (work
            // was severed). Named separately rather than pre-summed so the
            // line stays diagnosable: a non-zero `delay_ms` on a surprising
            // timeout points straight at `LOOM_SHUTDOWN_DELAY_MS`.
            tracing::error!(
                delay_ms = u64::try_from(sd.delay().as_millis()).unwrap_or(u64::MAX),
                timeout_ms = u64::try_from(sd.bound().as_millis()).unwrap_or(u64::MAX),
                "graceful shutdown timed out; exiting with work still in flight"
            );
            Ok(())
        }
    }
}
