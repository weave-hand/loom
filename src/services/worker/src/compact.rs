//! The worker's compaction job handler: list a table's live files over the wire,
//! pick the small ones, stream them via Flight, rewrite coalesced to object store,
//! and commit the swap over CompactTable. Zero Postgres — the engine owns it.
//!
//! A CDC table's `__changelog` is framed (`loom_bucket`/`loom_offset`).
//! [`write_set`] splits the fetched batches by bucket group
//! (`bucket_group::partition_by_bucket`) so each output file stays
//! single-bucket, keeping every output file's `loom_bucket`/`loom_offset`
//! min/max bound tight — which can only tighten (never loosen) the
//! `PruningPredicate` a DataFusion scan over the changelog table builds from
//! per-file stats. That is a scan-efficiency and forward-safety property, not
//! a feed-correctness requirement: the feed's resume cursor filters above the
//! provider's full-table scan and never consults per-file stats. An unframed
//! table's batches are written undivided, as before.
use std::sync::Arc;

use arrow::array::RecordBatch;
use arrow::datatypes::SchemaRef;
use arrow::error::ArrowError;
use control_plane_core::{CompactJob, DataFile, Job, JobFailure, small_files};
use datafusion_io::{WriteConfig, absolute_data_files, write_dataset};
use engine_wire::client::GrpcQueueClient;
use engine_wire::flight::{FlightTableClient, FlightTicket};
use loom_config::WorkerTuning;
use store_config::WriteStore;

use crate::bucket_group::partition_by_bucket;

#[derive(Clone)]
pub struct CompactCtx {
    pub control: GrpcQueueClient,
    pub flight: FlightTableClient,
    pub write: Arc<WriteStore>,
    pub threshold_bytes: i64,
    pub write_cfg: WriteConfig,
    pub worker_tuning: WorkerTuning,
}

pub async fn handle_compact(ctx: &CompactCtx, job: Job) -> std::result::Result<(), JobFailure> {
    let attempts = job.attempts;
    let CompactJob { schema, name } = serde_json::from_value(job.payload)
        .map_err(|e| JobFailure::abandon(format!("bad compact payload: {e}")))?;

    let live = ctx
        .control
        .list_files(schema.clone(), name.clone())
        .await
        .map_err(|e| {
            JobFailure::retry(
                ctx.worker_tuning.backoff(attempts),
                format!("list_files: {e}"),
            )
        })?
        .files;
    let small = small_files(&live, ctx.threshold_bytes);
    if small.len() < 2 {
        return Ok(()); // no-op: nothing worth coalescing (converges).
    }
    let small_paths: Vec<String> = small.iter().map(|f| f.path.clone()).collect();

    let batches = ctx
        .flight
        .fetch(FlightTicket {
            schema: schema.clone(),
            name: name.clone(),
            files: small_paths.clone(),
        })
        .await
        .map_err(|e| {
            JobFailure::retry(
                ctx.worker_tuning.backoff(attempts),
                format!("flight fetch: {e}"),
            )
        })?;
    let Some(first) = batches.first() else {
        return Ok(());
    };
    let arrow_schema = first.schema();

    // A missing/mistyped `loom_bucket` column, or one absent from a later
    // batch, is a malformed delta — deterministic, so Abandon (a retry
    // cannot succeed).
    let writes = write_set(&batches)
        .map_err(|e| JobFailure::abandon(format!("partition by bucket: {e}")))?;

    let new_files = write_groups(ctx, &schema, &name, &arrow_schema, writes, attempts).await?;

    ctx.control
        .compact_table(schema, name, small_paths, &new_files)
        .await
        .map_err(|e| {
            JobFailure::retry(
                ctx.worker_tuning.backoff(attempts),
                format!("compact_table: {e}"),
            )
        })?;
    Ok(())
}

/// Resolve the write set for `batches`: one `(dir segment, group batches)` entry
/// per [`bucket_group::BucketGroup`](crate::bucket_group::BucketGroup) when the
/// fetched batches carry `loom_bucket` framing, or one entry covering all of
/// `batches` undivided for an unframed table, exactly as before. Each entry's
/// dir segment is built from its own fresh `uuid::Uuid::new_v4()`, so each
/// group writes into its own directory; `write_dataset` then lists that
/// directory to discover its own outputs.
fn write_set(batches: &[RecordBatch]) -> Result<Vec<(String, Vec<RecordBatch>)>, ArrowError> {
    match partition_by_bucket(batches)? {
        Some(groups) => Ok(groups
            .into_iter()
            .map(|g| {
                let run_id = uuid::Uuid::new_v4().to_string();
                let segment = g.dir_segment(&run_id);
                (segment, g.batches)
            })
            .collect()),
        None => {
            let run_id = uuid::Uuid::new_v4().to_string();
            Ok(vec![(run_id, batches.to_vec())])
        }
    }
}

/// Write each `(dir segment, group batches)` entry of `writes` under its own flat
/// `{schema}/{name}/{segment}` directory, collecting every call's
/// `absolute_data_files` into one `Vec<DataFile>` for the caller's single
/// `compact_table` commit.
async fn write_groups(
    ctx: &CompactCtx,
    schema: &str,
    name: &str,
    arrow_schema: &SchemaRef,
    writes: Vec<(String, Vec<RecordBatch>)>,
    attempts: i32,
) -> Result<Vec<DataFile>, JobFailure> {
    let mut new_files = Vec::new();
    for (segment, group_batches) in writes {
        let dir_prefix = format!("{schema}/{name}/{segment}");
        let written = write_dataset(
            ctx.write.store.clone(),
            &dir_prefix,
            arrow_schema.clone(),
            &group_batches,
            &ctx.write_cfg,
        )
        .await
        .map_err(|e| {
            JobFailure::retry(
                ctx.worker_tuning.backoff(attempts),
                format!("write_dataset: {e}"),
            )
        })?;
        new_files.extend(absolute_data_files(
            written,
            &ctx.write.root_url,
            schema,
            name,
        ));
    }
    Ok(new_files)
}
