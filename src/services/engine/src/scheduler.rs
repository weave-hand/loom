//! The transform + maintenance scheduler: the engine's background loop that
//! fires cron schedules for both transforms and scheduled maintenance jobs
//! (`gc_table`/`compact_table`). Each pass claims due definitions (the claim
//! itself advances `next_run_at`, so a crash after claiming skips the
//! occurrence rather than double-firing) and submits one `trigger: Schedule`
//! run (transforms) or one queue job (maintenance) per claim.
//!
//! It also hosts the engine's other periodic loops — reconciliation of stranded
//! runs and the queue-depth gauge — since all of them are spawned and cancelled
//! as one unit by [`BackgroundLoops`].

use std::sync::Arc;
use std::time::Duration;

use control_plane_core::{
    ControlPlane, KNOWN_JOB_KINDS, QueueDepth, RunState, RunTrigger, TransformRun,
};
use loom_observability::{METER_NAME, QueueMetrics, QueueState};
use time::OffsetDateTime;
use tokio_util::sync::CancellationToken;

/// One scheduler pass over transform schedules; returns how many runs were
/// submitted.
pub async fn tick(cp: &dyn ControlPlane, now: OffsetDateTime, limit: u32) -> usize {
    let due = match cp.transforms().claim_due_schedules(now, limit).await {
        Ok(due) => due,
        Err(e) => {
            tracing::warn!(error = %e, "scheduler: claim_due_schedules failed");
            return 0;
        }
    };
    let mut submitted = 0;
    for def in due {
        let run_id = uuid::Uuid::new_v4();
        let run = TransformRun {
            run_id,
            transform: Some(def.name.clone()),
            trigger: RunTrigger::Schedule,
            state: RunState::Queued,
            body: def.body.clone(),
            queued_at: OffsetDateTime::now_utc(),
            started_at: None,
            finished_at: None,
            snapshot_id: None,
            error: None,
        };
        match cp
            .transforms()
            .submit_run(run, def.body.to_job(run_id))
            .await
        {
            Ok(_) => submitted += 1,
            Err(e) => {
                // The occurrence is skipped (claim already advanced the clock).
                tracing::warn!(transform = %def.name.0, error = %e, "scheduler: submit_run failed");
            }
        }
    }
    submitted
}

/// One scheduler pass over maintenance job schedules (`gc_table`/
/// `compact_table`); returns how many jobs were newly enqueued. A firing
/// suppressed by dedup (an available job of the same `(kind, payload)`
/// already exists) still advances the schedule's clock but does not count
/// toward the return value; it is logged separately so operators can see the
/// suppression.
pub async fn maintenance_tick(cp: &dyn ControlPlane, now: OffsetDateTime, limit: u32) -> usize {
    let fired = match cp.queue().fire_due_job_schedules(now, limit).await {
        Ok(fired) => fired,
        Err(e) => {
            tracing::warn!(error = %e, "scheduler: fire_due_job_schedules failed");
            return 0;
        }
    };
    let mut submitted = 0;
    for f in fired {
        if f.job.is_some() {
            submitted += 1;
        } else {
            tracing::info!(schedule = %f.name, "scheduler: maintenance firing suppressed (dedup)");
        }
    }
    submitted
}

/// Tick every `every` until `cancel` fires, firing both transform schedules
/// (`tick`) and maintenance job schedules (`maintenance_tick`) on the same
/// cadence.
pub async fn scheduler_loop(cp: Arc<dyn ControlPlane>, every: Duration, cancel: CancellationToken) {
    let mut interval = tokio::time::interval(every);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = interval.tick() => {
                let n = tick(cp.as_ref(), OffsetDateTime::now_utc(), 32).await;
                if n > 0 {
                    tracing::info!(submitted = n, "scheduler: fired due transforms");
                }
                let m = maintenance_tick(cp.as_ref(), OffsetDateTime::now_utc(), 32).await;
                if m > 0 {
                    tracing::info!(submitted = m, "scheduler: fired due maintenance jobs");
                }
            }
        }
    }
}

/// Sweep stranded `Running` runs (a lost terminal report) every `every`, using
/// `grace` as the minimum age before a run is eligible, until `cancel` fires.
pub async fn reconcile_loop(
    cp: Arc<dyn ControlPlane>,
    every: Duration,
    grace: Duration,
    cancel: CancellationToken,
) {
    let mut interval = tokio::time::interval(every);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = interval.tick() => {
                let cutoff = OffsetDateTime::now_utc() - grace;
                match cp.transforms().reconcile_stranded_runs(cutoff).await {
                    Ok(ids) if !ids.is_empty() => {
                        tracing::info!(reconciled = ids.len(), "reconcile: swept stranded runs");
                    }
                    Ok(_) => {}
                    Err(e) => tracing::warn!(error = %e, "reconcile: sweep failed"),
                }
            }
        }
    }
}

/// The two *pending* queue states [`control_plane_core::Queue::queue_depth`]
/// reports on, in the order they are recorded. `failed` is terminal and
/// deliberately absent.
const DEPTH_STATES: [QueueState; 2] = [QueueState::Available, QueueState::Running];

/// Map a raw queue-state string onto the closed [`QueueState`] set, deriving the
/// match from `as_str` so the two can never drift apart. `None` for anything
/// else.
fn queue_state(state: &str) -> Option<QueueState> {
    DEPTH_STATES.into_iter().find(|s| s.as_str() == state)
}

/// Expand a [`control_plane_core::Queue::queue_depth`] result into the COMPLETE
/// sample set: every `KNOWN_JOB_KINDS × {available, running}` pair, carrying the
/// queried count where the query returned that bucket and an explicit `0`
/// everywhere else.
///
/// **The zero-fill is the whole point of this function.** `queue_depth` returns
/// only non-empty buckets and never zero-fills (its rustdoc is explicit: a kind
/// with no pending jobs is *absent*, a drained queue returns an empty `Vec`),
/// while an OpenTelemetry *synchronous* gauge retains its last recorded value.
/// So a loop that recorded just the returned rows would leave a drained kind
/// reporting its final non-zero depth forever — permanently, silently wrong for
/// the one queue metric operators alert on. Recording all
/// `len(KNOWN_JOB_KINDS) × 2` pairs on every tick is what makes zero observable;
/// the series set is closed and tiny, so there is no cardinality cost.
#[must_use]
pub fn depth_samples(rows: &[QueueDepth]) -> Vec<(&'static str, QueueState, u64)> {
    // Defensive, not paranoid: `kind` and `state` are database columns, so a
    // value outside either closed set is reachable without a code change here.
    // Such a row is logged and skipped rather than recorded under a made-up
    // label — a series outside the zero-filled set would never be refreshed to
    // 0 and so would itself go stale, which is the bug this function exists to
    // prevent.
    for row in rows {
        if queue_state(&row.state).is_none() {
            tracing::warn!(
                kind = %row.kind,
                state = %row.state,
                "queue depth: unrecognised queue state, bucket skipped"
            );
        } else if !KNOWN_JOB_KINDS.contains(&row.kind.as_str()) {
            tracing::warn!(
                kind = %row.kind,
                "queue depth: unrecognised job kind, bucket skipped"
            );
        }
    }

    let mut samples = Vec::with_capacity(KNOWN_JOB_KINDS.len() * DEPTH_STATES.len());
    for kind in KNOWN_JOB_KINDS {
        for state in DEPTH_STATES {
            let count = rows
                .iter()
                .find(|row| row.kind == *kind && row.state == state.as_str())
                // `COUNT(*)` is never negative; treat an impossible negative as
                // empty rather than panicking in a background loop.
                .map_or(0, |row| u64::try_from(row.count).unwrap_or(0));
            samples.push((*kind, state, count));
        }
    }
    samples
}

/// Record one full [`depth_samples`] set into `metrics`.
pub fn record_depth(metrics: &QueueMetrics, rows: &[QueueDepth]) {
    for (kind, state, count) in depth_samples(rows) {
        metrics.record(kind, state, count);
    }
}

/// Sample queue depth every `every` until `cancel` fires, recording the full
/// zero-filled gauge set each tick (see [`depth_samples`]).
///
/// The engine is the only process that holds a pooled control plane — the
/// zero-pool worker's engine-wire client inherits `queue_depth`'s refusing
/// default body — so this is the only place depth can be observed at all.
pub async fn depth_loop(cp: Arc<dyn ControlPlane>, every: Duration, cancel: CancellationToken) {
    // The instrument is built HERE, on task entry — not at load time, not in a
    // `static`/`LazyLock`. `opentelemetry::global::meter` returns a `Meter`
    // bound to the provider installed *at call time*, and upstream is explicit
    // that a `Meter` taken before the real provider is installed never reflects
    // the later change: it would record into the no-op provider forever. The
    // binary installs the provider in `init_observability` at the top of `main`,
    // well before `BackgroundLoops::spawn`, so binding it here is correct.
    let metrics = QueueMetrics::new(&opentelemetry::global::meter(METER_NAME));
    let mut interval = tokio::time::interval(every);
    interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    loop {
        tokio::select! {
            () = cancel.cancelled() => return,
            _ = interval.tick() => {
                match cp.queue().queue_depth().await {
                    Ok(rows) => record_depth(&metrics, &rows),
                    // A transient database blip must not end the loop: this is a
                    // spawned task, so returning here would stop the gauge for
                    // the rest of the process's life with nothing but one log
                    // line to say so. Log and tick again.
                    Err(e) => tracing::warn!(error = %e, "queue depth: sample failed"),
                }
            }
        }
    }
}

/// The engine's background loops (scheduler + reconcile + queue depth), owned as
/// one unit so the serve path cannot cancel one and forget the others — or, as it
/// previously did, skip them all when serve exits with an error.
pub struct BackgroundLoops {
    cancel: CancellationToken,
    scheduler: tokio::task::JoinHandle<()>,
    reconcile: tokio::task::JoinHandle<()>,
    depth: tokio::task::JoinHandle<()>,
}

impl BackgroundLoops {
    /// Spawn every loop against `cp`, ticking per `tuning`.
    #[must_use]
    pub fn spawn(cp: Arc<dyn ControlPlane>, tuning: &crate::EngineTuning) -> BackgroundLoops {
        // One token for all of them: they start and stop together, always.
        let cancel = CancellationToken::new();
        let scheduler = tokio::spawn(scheduler_loop(
            cp.clone(),
            tuning.scheduler_tick,
            cancel.clone(),
        ));
        let reconcile = tokio::spawn(reconcile_loop(
            cp.clone(),
            tuning.reconcile_tick,
            tuning.reconcile_grace,
            cancel.clone(),
        ));
        let depth = tokio::spawn(depth_loop(cp, tuning.queue_depth_tick, cancel.clone()));
        BackgroundLoops {
            cancel,
            scheduler,
            reconcile,
            depth,
        }
    }

    /// Cancel every loop and wait for them to exit.
    pub async fn stop(self) {
        self.cancel.cancel();
        drop(self.scheduler.await);
        drop(self.reconcile.await);
        drop(self.depth.await);
    }
}
