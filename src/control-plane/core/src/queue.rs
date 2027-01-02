//! The job-queue concern: typed job envelope + the `Queue` trait. Payloads are
//! opaque JSON; retry is caller-driven (`fail` takes a `RetryPolicy`).

use std::time::Duration;

use async_trait::async_trait;
use time::OffsetDateTime;
use uuid::Uuid;

use crate::error::{ControlPlaneError, Result};
use crate::job_schedule::JobSchedule;

/// Identifier for an enqueued job.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct JobId(pub Uuid);

/// A job to enqueue.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct NewJob {
    pub kind: String,
    pub payload: serde_json::Value,
    /// When the job becomes eligible. `None` => now.
    pub run_at: Option<OffsetDateTime>,
    /// Higher dequeued first.
    pub priority: i32,
}

/// Every job kind a worker dispatches — the define-time allowlist for action
/// `downstream` [`crate::JobTemplate`]s. Mirrors the worker's dispatch match: a kind an
/// action enqueues but no worker handles would deadlock the queue. The consts are
/// re-exported at the crate root, so `crate::<KIND>` resolves here.
pub const KNOWN_JOB_KINDS: &[&str] = &[
    crate::FLUSH_JOB_KIND,
    crate::GC_JOB_KIND,
    crate::COMPACT_JOB_KIND,
    crate::BUILD_VECTOR_INDEX_JOB_KIND,
    crate::STREAM_CONSOLIDATE_JOB_KIND,
    crate::TRANSFORM_JOB_KIND,
    crate::TYPED_TRANSFORM_JOB_KIND,
    crate::STREAM_MV_JOB_KIND,
    crate::ORPHAN_SWEEP_JOB_KIND,
];

/// A claimed job handed to a worker.
#[derive(Debug)]
pub struct Job {
    pub id: JobId,
    pub kind: String,
    pub payload: serde_json::Value,
    /// Number of times this job has been dequeued (this claim included). Callers
    /// use it to compute their own backoff.
    pub attempts: i32,
    pub run_at: OffsetDateTime,
}

/// What to do with a job after a failure. Caller-driven.
#[derive(Debug)]
pub enum RetryPolicy {
    /// Make the job available again after `delay`.
    Retry { delay: Duration },
    /// Move the job to a terminal `failed` state, retained for inspection.
    Abandon,
}

/// What a worker's job handler returns on failure: a message plus the
/// caller-driven [`RetryPolicy`] to apply.
#[derive(Debug)]
pub struct JobFailure {
    pub error: String,
    pub policy: RetryPolicy,
}

/// One `(kind, state)` bucket of the queue and how many jobs sit in it — the
/// row shape returned by [`Queue::queue_depth`]. `state` is the literal queue
/// state string (`"available"` or `"running"`), `kind` the job kind.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueueDepth {
    pub kind: String,
    pub state: String,
    pub count: i64,
}

/// A defined [`JobSchedule`] plus its derived next-fire time.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct JobScheduleStatus {
    pub schedule: JobSchedule,
    pub next_run_at: OffsetDateTime,
}

/// The outcome of one schedule considered by [`Queue::fire_due_job_schedules`]:
/// `job` is `Some` when a new job was enqueued, `None` when an available job
/// with the same `(kind, payload)` already existed and the firing was
/// suppressed (dedup) — the schedule's `next_run_at` still advances either way.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ScheduleFired {
    pub name: String,
    pub job: Option<JobId>,
}

impl JobFailure {
    /// A terminal failure: move the job to `failed`, retained for inspection.
    pub fn abandon(error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            policy: RetryPolicy::Abandon,
        }
    }

    /// A retryable failure: make the job available again after `delay`.
    pub fn retry(delay: std::time::Duration, error: impl Into<String>) -> Self {
        Self {
            error: error.into(),
            policy: RetryPolicy::Retry { delay },
        }
    }
}

#[async_trait]
pub trait Queue {
    /// Enqueue a job (autocommit). For transactional enqueue, use [`crate::Tx::enqueue`].
    async fn enqueue(&self, job: NewJob) -> Result<JobId>;
    /// Claim the next eligible job for one of `kinds`, marking it running under
    /// `worker`. Jobs are eligible when `available`, or `running` with an expired
    /// lock (crashed-worker reclaim).
    async fn dequeue(&self, kinds: &[String], worker: &str) -> Result<Option<Job>>;
    /// Remove a finished job.
    async fn complete(&self, id: JobId) -> Result<()>;
    /// Record a failure and apply `policy`.
    async fn fail(&self, id: JobId, error: &str, policy: RetryPolicy) -> Result<()>;
    /// Refresh the lock so a long-running job isn't reclaimed.
    async fn heartbeat(&self, id: JobId) -> Result<()>;
    /// Block until a job of one of `kinds` may have become available, or until
    /// `timeout` elapses — whichever comes first. A best-effort wakeup hint for
    /// workers: spurious early returns are allowed (the caller re-checks via
    /// `dequeue`), and the `timeout` is the polling fallback that bounds latency
    /// when a notification is missed.
    async fn await_jobs(&self, kinds: &[String], timeout: Duration) -> Result<()>;

    /// Current queue depth: one [`QueueDepth`] row per `(kind, state)` bucket
    /// over the two *pending* states, `available` and `running`. Terminal
    /// `failed` rows are not counted.
    ///
    /// **Only non-empty buckets are returned — this method never zero-fills.**
    /// It reports exactly what the queue holds, so a kind with no pending jobs
    /// is *absent* from the result rather than present with `count = 0`, and an
    /// entirely drained queue returns an empty `Vec`. A caller that needs a
    /// value for every bucket — notably a metrics gauge, which retains its last
    /// recorded value and would otherwise report a drained queue's final
    /// non-zero depth forever — **must zero-fill itself**, iterating its own
    /// known key set (e.g. [`KNOWN_JOB_KINDS`] × {`available`, `running`}) and
    /// recording `0` for every pair this method did not return.
    ///
    /// `state = 'running'` counts every row in that state, **including rows
    /// whose worker lock has lapsed** — a crashed worker's job still reads as
    /// `running` until some worker reclaims it, and [`Queue::dequeue`] treats
    /// such rows as eligible. So `running` means "claimed at some point and not
    /// yet finished", not "actively being worked".
    ///
    /// The default implementation refuses: an adapter without direct access to
    /// the queue table (the engine-wire client) has no business reading it.
    async fn queue_depth(&self) -> Result<Vec<QueueDepth>> {
        Err(ControlPlaneError::Backend(
            "queue_depth is not available over the engine-wire".into(),
        ))
    }

    /// Define or redefine (upsert) a named [`JobSchedule`]. Validated via
    /// [`crate::validate_job_schedule`] (`Validation` on a bad cron, an
    /// unschedulable kind, or a payload that fails to decode as that kind's
    /// typed job body). A redefine resets the clock: `next_run_at` is
    /// recomputed from now, discarding any prior schedule's progress.
    async fn define_job_schedule(&self, s: JobSchedule) -> Result<()>;
    /// All defined schedules, name-ordered, with their derived `next_run_at`.
    async fn list_job_schedules(&self) -> Result<Vec<JobScheduleStatus>>;
    /// Remove a named schedule. `NotFound` if unknown.
    async fn delete_job_schedule(&self, name: &str) -> Result<()>;
    /// Fire every schedule whose `next_run_at <= now`, at most `limit`
    /// (deterministic order), advancing each fired schedule's `next_run_at` to
    /// its next occurrence after `now` regardless of outcome. A firing that
    /// would duplicate an already-`available` job of the same `(kind,
    /// payload)` is suppressed (dedup) — the schedule still advances, but the
    /// returned [`ScheduleFired::job`] is `None`.
    async fn fire_due_job_schedules(
        &self,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<ScheduleFired>>;
}
