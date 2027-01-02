//! The worker's job handlers: parse a flush_table / gc_table / build_vector_index
//! / sweep_orphans job and run it over the wire. All of them are one shape —
//! deserialize the typed payload (parse error => Abandon), run one RPC, classify
//! the RPC's `ControlPlaneError` (`Validation`/`NotFound` => Abandon, the rest =>
//! Retry with backoff) — captured by `run_wire_job`.
use std::future::Future;

use control_plane_core::{
    BuildVectorIndexJob, ControlPlaneError, FlushJob, GcJob, Job, JobFailure, OrphanSweepJob,
};
use engine_wire::client::GrpcQueueClient;
use loom_config::WorkerTuning;

/// Classify an RPC's `ControlPlaneError` into a `JobFailure` policy. `Validation`
/// and `NotFound` are facts about the *request*, not the moment — the queue has
/// no attempt cap, so a retried deterministic refusal occupies a slot at the
/// capped backoff interval forever (#704) — so both abandon. `Conflict` is a lost
/// CAS (resolved by trying again) and `Backend` is opaque (we do not know what
/// went wrong), so both retry.
fn classify_wire_failure(
    what: &str,
    tuning: WorkerTuning,
    attempts: i32,
    e: ControlPlaneError,
) -> JobFailure {
    match e {
        ControlPlaneError::Validation(m) | ControlPlaneError::NotFound(m) => {
            JobFailure::abandon(format!("{what}: {m}"))
        }
        other => JobFailure::retry(tuning.backoff(attempts), format!("{what}: {other}")),
    }
}

/// Run a single-RPC wire job: parse `job.payload` as `P`, then call `rpc`.
/// A parse failure is terminal (`Abandon`); an RPC failure is classified by
/// `classify_wire_failure`. `what` names the job kind for both the parse-error
/// and RPC-error messages.
pub async fn run_wire_job<P, F, Fut>(
    job: Job,
    tuning: WorkerTuning,
    what: &str,
    rpc: F,
) -> std::result::Result<(), JobFailure>
where
    P: serde::de::DeserializeOwned,
    F: FnOnce(P) -> Fut,
    Fut: Future<Output = std::result::Result<(), ControlPlaneError>>,
{
    let payload: P = serde_json::from_value(job.payload)
        .map_err(|e| JobFailure::abandon(format!("bad {what} payload: {e}")))?;
    rpc(payload)
        .await
        .map_err(|e| classify_wire_failure(what, tuning, job.attempts, e))?;
    Ok(())
}

pub async fn handle_flush(
    flush: GrpcQueueClient,
    tuning: WorkerTuning,
    job: Job,
) -> std::result::Result<(), JobFailure> {
    run_wire_job(job, tuning, "flush", |FlushJob { schema, name }| async move {
        flush.flush_table(schema, name).await.map(|_| ())
    })
    .await
}

pub async fn handle_gc(
    engine: GrpcQueueClient,
    tuning: WorkerTuning,
    job: Job,
) -> std::result::Result<(), JobFailure> {
    run_wire_job(job, tuning, "gc", |GcJob { schema, name }| async move {
        let counts = engine.gc_table(schema.clone(), name.clone()).await?;
        tracing::info!(
            schema = %schema,
            table = %name,
            data_file_rows = counts.data_file_rows,
            inline_rows = counts.inline_rows,
            objects_deleted = counts.objects_deleted,
            held_by_mv_floor = counts.held_by_mv_floor,
            "gc_table reclaimed",
        );
        if counts.held_by_mv_floor > 0 {
            tracing::warn!(
                schema = %schema,
                table = %name,
                held_by_mv_floor = counts.held_by_mv_floor,
                "gc_table: the MV read-position floor held candidates back; see the engine log for the laggard MV",
            );
        }
        Ok::<(), ControlPlaneError>(())
    })
    .await
}

pub async fn handle_sweep_orphans(
    engine: GrpcQueueClient,
    tuning: WorkerTuning,
    job: Job,
) -> std::result::Result<(), JobFailure> {
    run_wire_job(
        job,
        tuning,
        "sweep_orphans",
        |OrphanSweepJob {}| async move { engine.sweep_orphans().await.map(|_| ()) },
    )
    .await
}

pub async fn handle_build_vector_index(
    client: GrpcQueueClient,
    tuning: WorkerTuning,
    job: Job,
) -> std::result::Result<(), JobFailure> {
    run_wire_job(
        job,
        tuning,
        "build_vector_index",
        |BuildVectorIndexJob {
             schema,
             name,
             index_name,
         }| async move {
            client
                .build_vector_index(schema, name, index_name)
                .await
                .map(|_| ())
        },
    )
    .await
}
