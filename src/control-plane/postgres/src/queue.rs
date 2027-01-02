use std::time::Duration;

use async_trait::async_trait;
use control_plane_core::{
    ControlPlaneError, Job, JobId, JobSchedule, JobScheduleStatus, NewJob, Queue, QueueDepth,
    Result, RetryPolicy, ScheduleFired, next_cron_occurrence, validate_job_schedule,
};
use time::OffsetDateTime;
use uuid::Uuid;

use crate::{PgControlPlane, backend};

pub(crate) async fn pg_insert<'e, E: sqlx::PgExecutor<'e>>(ex: E, job: &NewJob) -> Result<JobId> {
    let id = Uuid::new_v4();
    // Insert and fire the wakeup in a single statement: pg_notify inside a
    // transaction is buffered until commit, so a rolled-back enqueue is silent.
    // Channel is per-kind so workers only wake for kinds they handle.
    sqlx::query!(
        "with ins as ( \
             insert into queue.jobs (id, kind, payload, state, run_at, priority) \
             values ($1, $2, $3, 'available', coalesce($4, now()), $5) \
             returning kind) \
         select pg_notify('loom_queue:' || kind, '') from ins",
        id,
        &job.kind,
        &job.payload,
        job.run_at,
        job.priority,
    )
    .execute(ex)
    .await
    .map_err(backend)?;
    Ok(JobId(id))
}

/// Insert `job` only if no `state = 'available'` job with the same `(kind, payload)`
/// already exists. Returns the new `JobId` if inserted, `None` if deduplicated.
/// The `pg_notify` fires inside the CTE so it is buffered until the caller's
/// transaction commits — a rolled-back insert is silent.
pub(crate) async fn pg_insert_if_absent<'e, E: sqlx::PgExecutor<'e>>(
    ex: E,
    job: &NewJob,
) -> Result<Option<JobId>> {
    let id = Uuid::new_v4();
    // The outer SELECT selects only `pg_notify(...)` (void), not typed columns, so sqlx
    // treats this as a statement and `.execute()` + `.rows_affected()` work correctly.
    // `rows_affected()` reflects the number of rows produced by the outer SELECT, which
    // equals 1 iff the INSERT fired (the CTE `ins` has a row), 0 if deduplicated.
    let result = sqlx::query!(
        "with ins as ( \
             insert into queue.jobs (id, kind, payload, state, run_at, priority) \
             select $1, $2, $3, 'available', coalesce($4, now()), $5 \
             where not exists ( \
                 select 1 from queue.jobs \
                 where kind = $2 and payload = $3 and state = 'available') \
             returning kind) \
         select pg_notify('loom_queue:' || kind, '') from ins",
        id,
        &job.kind,
        &job.payload,
        job.run_at,
        job.priority,
    )
    .execute(ex)
    .await
    .map_err(backend)?;
    Ok((result.rows_affected() > 0).then_some(JobId(id)))
}

#[async_trait]
impl Queue for PgControlPlane {
    #[tracing::instrument(skip(self, job), level = "debug")]
    async fn enqueue(&self, job: NewJob) -> Result<JobId> {
        pg_insert(&self.pool, &job).await
    }

    #[tracing::instrument(skip(self), level = "debug")]
    async fn dequeue(&self, kinds: &[String], worker: &str) -> Result<Option<Job>> {
        let cutoff = OffsetDateTime::now_utc() - self.lock_timeout;
        let row = sqlx::query!(
            "update queue.jobs set state='running', locked_at=now(), locked_by=$1, \
                 attempts=attempts+1, updated_at=now() \
             where id = ( \
                 select id from queue.jobs \
                 where kind = any($2) and run_at <= now() \
                   and (state='available' or (state='running' and locked_at < $3)) \
                 order by priority desc, run_at asc \
                 for update skip locked limit 1) \
             returning id, kind, payload, attempts, run_at",
            worker,
            kinds,
            cutoff,
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        Ok(row.map(|r| Job {
            id: JobId(r.id),
            kind: r.kind,
            payload: r.payload,
            attempts: r.attempts,
            run_at: r.run_at,
        }))
    }

    #[tracing::instrument(skip(self), level = "debug")]
    async fn complete(&self, id: JobId) -> Result<()> {
        sqlx::query!("delete from queue.jobs where id = $1", id.0)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }

    #[tracing::instrument(skip(self), level = "debug")]
    async fn fail(&self, id: JobId, error: &str, policy: RetryPolicy) -> Result<()> {
        match policy {
            RetryPolicy::Retry { delay } => {
                let run_at = OffsetDateTime::now_utc() + delay;
                sqlx::query!(
                    "update queue.jobs set state='available', run_at=$2, locked_at=null, \
                         locked_by=null, last_error=$3, updated_at=now() where id=$1",
                    id.0,
                    run_at,
                    error,
                )
                .execute(&self.pool)
                .await
                .map_err(backend)?;
            }
            RetryPolicy::Abandon => {
                sqlx::query!(
                    "update queue.jobs set state='failed', locked_at=null, locked_by=null, \
                         last_error=$2, updated_at=now() where id=$1",
                    id.0,
                    error,
                )
                .execute(&self.pool)
                .await
                .map_err(backend)?;
            }
        }
        Ok(())
    }

    #[tracing::instrument(skip(self), level = "debug")]
    async fn heartbeat(&self, id: JobId) -> Result<()> {
        sqlx::query!("update queue.jobs set locked_at=now() where id=$1", id.0)
            .execute(&self.pool)
            .await
            .map_err(backend)?;
        Ok(())
    }

    async fn await_jobs(&self, kinds: &[String], timeout: Duration) -> Result<()> {
        let mut listener = sqlx::postgres::PgListener::connect_with(&self.pool)
            .await
            .map_err(backend)?;
        let channels: Vec<String> = kinds.iter().map(|k| format!("loom_queue:{k}")).collect();
        listener
            .listen_all(channels.iter().map(String::as_str))
            .await
            .map_err(backend)?;
        // A notification, or the polling-fallback timeout — whichever first.
        drop(tokio::time::timeout(timeout, listener.recv()).await);
        Ok(())
    }

    #[tracing::instrument(skip(self), level = "debug")]
    async fn queue_depth(&self) -> Result<Vec<QueueDepth>> {
        // One grouped scan of the pending states, index-supported by
        // `jobs_dequeue_idx (state, kind, run_at, priority)`. Only non-empty
        // buckets come back (see the trait doc: the caller zero-fills).
        let rows = sqlx::query!(
            "select kind, state, count(*) as job_count \
             from queue.jobs \
             where state in ('available', 'running') \
             group by kind, state \
             order by kind, state",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|r| QueueDepth {
                kind: r.kind,
                state: r.state,
                // `count(*)` is typed nullable by sqlx even though a grouped
                // count is never NULL; an absent count is an empty bucket.
                count: r.job_count.unwrap_or_default(),
            })
            .collect())
    }

    #[tracing::instrument(skip(self, s), level = "debug")]
    async fn define_job_schedule(&self, s: JobSchedule) -> Result<()> {
        validate_job_schedule(&s)?;
        let next_run_at = next_cron_occurrence(&s.cron, OffsetDateTime::now_utc())?;
        sqlx::query!(
            "insert into queue.schedule (name, kind, payload, cron, next_run_at) \
                 values ($1, $2, $3, $4, $5) \
             on conflict (name) do update set \
                 kind = excluded.kind, \
                 payload = excluded.payload, \
                 cron = excluded.cron, \
                 next_run_at = excluded.next_run_at",
            s.name,
            s.kind,
            s.payload,
            s.cron,
            next_run_at,
        )
        .execute(&self.pool)
        .await
        .map_err(backend)?;
        Ok(())
    }

    #[tracing::instrument(skip(self), level = "debug")]
    async fn list_job_schedules(&self) -> Result<Vec<JobScheduleStatus>> {
        let rows = sqlx::query!(
            "select name, kind, payload, cron, next_run_at from queue.schedule order by name",
        )
        .fetch_all(&self.pool)
        .await
        .map_err(backend)?;
        Ok(rows
            .into_iter()
            .map(|r| JobScheduleStatus {
                schedule: JobSchedule {
                    name: r.name,
                    kind: r.kind,
                    payload: r.payload,
                    cron: r.cron,
                },
                next_run_at: r.next_run_at,
            })
            .collect())
    }

    #[tracing::instrument(skip(self), level = "debug")]
    async fn delete_job_schedule(&self, name: &str) -> Result<()> {
        let row = sqlx::query!(
            "delete from queue.schedule where name = $1 returning name",
            name,
        )
        .fetch_optional(&self.pool)
        .await
        .map_err(backend)?;
        row.map(|_| ())
            .ok_or_else(|| ControlPlaneError::NotFound(format!("job schedule '{name}'")))
    }

    #[tracing::instrument(skip(self), level = "debug")]
    async fn fire_due_job_schedules(
        &self,
        now: OffsetDateTime,
        limit: u32,
    ) -> Result<Vec<ScheduleFired>> {
        let mut tx = self.pool.begin().await.map_err(backend)?;
        let rows = sqlx::query!(
            "select name, kind, payload, cron from queue.schedule \
             where next_run_at <= $1 \
             order by next_run_at, name \
             limit $2 \
             for update skip locked",
            now,
            i64::from(limit),
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(backend)?;
        let mut fired = Vec::with_capacity(rows.len());
        for r in rows {
            let next_run_at = next_cron_occurrence(&r.cron, now)?;
            sqlx::query!(
                "update queue.schedule set next_run_at = $2 where name = $1",
                &r.name,
                next_run_at,
            )
            .execute(&mut *tx)
            .await
            .map_err(backend)?;
            let job = pg_insert_if_absent(
                &mut *tx,
                &NewJob {
                    kind: r.kind,
                    payload: r.payload,
                    run_at: None,
                    priority: 0,
                },
            )
            .await?;
            fired.push(ScheduleFired { name: r.name, job });
        }
        tx.commit().await.map_err(backend)?;
        Ok(fired)
    }
}
