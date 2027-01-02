//! A generic job-queue worker: a `dequeue → handle → complete/fail` loop with
//! `await_jobs` wakeups (LISTEN/NOTIFY for the pg adapter, a `Notify` for the
//! fake), a polling fallback, and graceful shutdown via a `CancellationToken`.
//!
//! Generic over any [`Queue`]; owns the queue by value (adapters are `Clone`).
//! `core` stays runtime-free — the worker carries the tokio dependency.
//!
//! This loop is also loom's job-metrics seam ([`loom_observability::JobMetrics`]):
//! it is kind-agnostic (every job kind, including the dispatcher's unknown-kind
//! fall-through), it is the only place that observes a *contained handler panic*
//! as an outcome, and both hosts — the worker binary and the standalone
//! composite — run through it.

use std::future::Future;
use std::panic::AssertUnwindSafe;
use std::time::{Duration, Instant};

use control_plane_core::{Job, JobFailure, Queue, Result, RetryPolicy};
use futures_util::FutureExt;
use loom_observability::{JobMetrics, JobOutcome, METER_NAME};
use tokio_util::sync::CancellationToken;
use tracing::Instrument;

/// Default polling fallback interval. NOTIFY drives normal latency; this bounds
/// the wait when a notification is missed or a lock expires for reclaim.
const DEFAULT_POLL_INTERVAL: Duration = Duration::from_secs(5);

/// A worker that processes jobs of the given kinds from a [`Queue`].
pub struct Worker<Q> {
    queue: Q,
    worker_id: String,
    poll_interval: Duration,
    heartbeat_interval: Duration,
}

/// What `catch_unwind` yields for a handler future: the handler's own result, or
/// the payload it unwound with. Named so the terminal-step signature below stays
/// readable (and inside `clippy::type_complexity`).
type HandlerOutcome =
    std::result::Result<std::result::Result<(), JobFailure>, Box<dyn std::any::Any + Send>>;

/// Best-effort extraction of a panic payload's message.
fn panic_message(panic: &(dyn std::any::Any + Send)) -> String {
    if let Some(s) = panic.downcast_ref::<&str>() {
        (*s).to_string()
    } else if let Some(s) = panic.downcast_ref::<String>() {
        s.clone()
    } else {
        "unknown panic".to_string()
    }
}

impl<Q: Queue + Send + Sync> Worker<Q> {
    /// Create a worker. `worker_id` stamps the lock (`locked_by`) so reclaim and
    /// observability can attribute in-flight jobs. `lease` MUST match the queue's
    /// configured `lock_timeout` — it is how long a claimed job stays locked
    /// without a heartbeat. The worker heartbeats the in-flight job every
    /// `lease / 3` (floored at 1ms) so a handler running longer than the lease is
    /// not reclaimed and double-executed.
    pub fn new(queue: Q, worker_id: impl Into<String>, lease: Duration) -> Self {
        Self {
            queue,
            worker_id: worker_id.into(),
            poll_interval: DEFAULT_POLL_INTERVAL,
            heartbeat_interval: (lease / 3).max(Duration::from_millis(1)),
        }
    }

    /// Override the polling fallback interval (mainly for tests).
    pub fn with_poll_interval(mut self, interval: Duration) -> Self {
        self.poll_interval = interval;
        self
    }

    /// Run the loop until `shutdown` is cancelled. Per iteration: claim a job and
    /// run `handler` (`Ok` → complete, `Err(JobFailure)` → fail with its policy);
    /// if none is available, wait for a wakeup or the poll interval. An in-flight
    /// job is always finished before shutdown returns; cancellation is only
    /// observed between jobs and while idle.
    pub async fn run<F, Fut>(
        &self,
        kinds: &[String],
        shutdown: CancellationToken,
        handler: F,
    ) -> Result<()>
    where
        F: Fn(Job) -> Fut + Send,
        Fut: Future<Output = std::result::Result<(), JobFailure>> + Send,
    {
        // The instruments are built HERE, inside `run`, and deliberately not in
        // `Worker::new` or at module scope: `opentelemetry::global::meter()`
        // returns a `Meter` bound to the provider installed *at call time*, and
        // upstream is explicit that a `Meter` taken before the global provider
        // is replaced will never reflect the replacement. A binary installs its
        // provider in `init_observability` at the top of `main` and only then
        // enters `run`, so building here is what binds to the real provider;
        // building any earlier would silently bind to the no-op one and record
        // nothing, forever, with no diagnostic.
        let metrics = JobMetrics::new(&opentelemetry::global::meter(METER_NAME));
        loop {
            if shutdown.is_cancelled() {
                break;
            }
            match self.queue.dequeue(kinds, &self.worker_id).await? {
                Some(job) => self.run_one_job(job, &metrics, &handler).await?,
                None => {
                    tokio::select! {
                        _ = shutdown.cancelled() => break,
                        r = self.queue.await_jobs(kinds, self.poll_interval) => { r?; }
                    }
                }
            }
        }
        Ok(())
    }

    /// Run one already-claimed job to its terminal queue call, inside the job
    /// span. Lifted verbatim out of [`Self::run`]'s `Some(job)` arm: the span is
    /// still built from the job before the handler moves it, the future is still
    /// `.instrument(span)`-wrapped, and the `?` here still propagates straight
    /// out of `run`'s loop.
    async fn run_one_job<F, Fut>(&self, job: Job, metrics: &JobMetrics, handler: &F) -> Result<()>
    where
        F: Fn(Job) -> Fut + Send,
        Fut: Future<Output = std::result::Result<(), JobFailure>> + Send,
    {
        let id = job.id;
        // `job` is MOVED into `handler(job)` below, so the terminal step can no
        // longer see it — the kind has to be captured here or the terminal
        // metrics cannot be labelled.
        let kind = job.kind.clone();
        let span = tracing::info_span!("job", job_id = ?id, kind = %job.kind);
        async {
            tracing::debug!("dequeued");
            metrics.started(&kind);
            // Run the handler while heartbeating the lease on a timer, so a
            // handler that outlives `lock_timeout` isn't reclaimed and
            // double-executed. The heartbeat is best-effort: a missed tick is
            // recoverable (the next tick retries; worst case the lease lapses
            // and reclaim does its job) — deliberately asymmetric with the
            // `?`-propagating dequeue/complete/fail.
            // catch_unwind contains a panicking handler so it fails the
            // job (Abandon) instead of tearing down the loop.
            let fut = AssertUnwindSafe(handler(job)).catch_unwind();
            tokio::pin!(fut);
            let mut hb = tokio::time::interval(self.heartbeat_interval);
            // Real wall-clock, heartbeat interleave included — this is
            // how long the job actually occupied a worker slot.
            let started_at = Instant::now();
            let outcome = loop {
                tokio::select! {
                    res = &mut fut => break res,
                    _ = hb.tick() => {
                        drop(self.queue.heartbeat(id).await);
                    }
                }
            };
            // Sampled before the terminal queue round trip, so the
            // histogram measures the handler and not the database.
            let secs = started_at.elapsed().as_secs_f64();
            self.finish_job(id, &kind, outcome, secs, metrics).await
        }
        .instrument(span)
        .await
    }

    /// Record the terminal metric for a finished handler and make the matching
    /// queue call. Each arm records BEFORE its `?`-propagating queue call: a
    /// control-plane error must not also cost us the metric for a job that
    /// demonstrably ran.
    async fn finish_job(
        &self,
        id: control_plane_core::JobId,
        kind: &str,
        outcome: HandlerOutcome,
        secs: f64,
        metrics: &JobMetrics,
    ) -> Result<()> {
        match outcome {
            Ok(Ok(())) => {
                tracing::info!("job completed");
                metrics.finished(kind, JobOutcome::Success, secs);
                self.queue.complete(id).await?;
            }
            Ok(Err(JobFailure { error, policy })) => {
                // `policy` is not `Copy`, and these patterns bind nothing, so
                // matching on it here does not move it out of the `fail`
                // call's way below.
                //
                // Abandon is terminal where a retry is not: the queue will
                // never run this job again. That's a different severity, so
                // it gets its own level rather than sharing the `warn!`
                // above. `finish_job` is kind-agnostic and this arm fires for
                // every abandon in the tree (a flush schema mismatch, a
                // stream_mv watermark supersession, a bad payload, an unknown
                // job kind, ...), so the message says only what is true of all
                // of them. It deliberately does NOT claim the work is stalled:
                // what happens next is per-kind and the opposite in different
                // kinds — a flush leaves `inline_mirror.inline_trigger.enqueued`
                // armed and so stops auto-flushing until an operator acts (see
                // docs/system-capabilities/stream.md's flush-recovery note),
                // whereas a stream_mv abandon marks its run `failed`, which
                // CLEARS the debounce gate, so the next source commit enqueues
                // a fresh job on its own. Asserting either one here would be a
                // lie about the other.
                let outcome = match policy {
                    RetryPolicy::Retry { .. } => {
                        tracing::warn!(error = %error, ?policy, "job failed");
                        JobOutcome::Retry
                    }
                    RetryPolicy::Abandon => {
                        tracing::error!(
                            error = %error,
                            kind = %kind,
                            "job abandoned: terminal failure, the job will not be retried"
                        );
                        JobOutcome::Abandon
                    }
                };
                metrics.finished(kind, outcome, secs);
                self.queue.fail(id, &error, policy).await?;
            }
            Err(panic) => {
                let msg = panic_message(&*panic);
                tracing::warn!(panic = %msg, "handler panic contained");
                metrics.finished(kind, JobOutcome::Panic, secs);
                self.queue
                    .fail(id, &format!("panic: {msg}"), RetryPolicy::Abandon)
                    .await?;
            }
        }
        Ok(())
    }
}
