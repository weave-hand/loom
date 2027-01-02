//! Collect the metrics of the physical plan that produced the returned batches.
use crate::governed::{bounded_runtime, governed_dataframe};
use crate::metering::{
    ConsumerPeak, IoMetrics, MeteredObjectStore, PeakMemoryPool, PgMetrics, PgScanMetrics,
};
use crate::serving::{EngineServingError, query_dataframe, to_serving};
use crate::{GovernedSqlLimits, governed_stream_error};
use arrow::array::RecordBatch;
use control_plane_core::GovernedCatalog;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use datafusion::execution::{
    context::{SessionConfig, SessionContext},
    memory_pool::{GreedyMemoryPool, MemoryPool, UnboundedMemoryPool},
    object_store::ObjectStoreUrl,
    runtime_env::RuntimeEnvBuilder,
};
use datafusion::physical_plan::{
    ExecutionPlan, common::collect, execute_stream, metrics::MetricValue,
};
use object_store::local::LocalFileSystem;
use serde::Serialize;
use std::sync::Arc;
use store_config::ServingStore;

#[derive(Debug, Default, Serialize)]
pub struct QueryExecutionStats {
    pub bytes_scanned: usize,
    pub output_rows: usize,
    pub files_opened: usize,
    pub row_groups_pruned_statistics: usize,
    pub row_groups_matched_statistics: usize,
    pub spill_bytes: usize,
    pub peak_memory_bytes: usize,
    pub consumer_peaks: Vec<ConsumerPeak>,
    /// Ordered operator tree. Excludes volatile file names and runtime counters.
    pub physical_plan_fingerprint: String,
}

impl QueryExecutionStats {
    fn visit(&mut self, plan: &dyn ExecutionPlan) {
        if let Some(metrics) = plan.metrics() {
            for metric in metrics.iter() {
                let value = metric.value();
                match value.name() {
                    "bytes_scanned" => self.bytes_scanned += value.as_usize(),
                    "files_opened" => self.files_opened += value.as_usize(),
                    "spilled_bytes" => self.spill_bytes += value.as_usize(),
                    "row_groups_pruned_statistics" => {
                        if let MetricValue::PruningMetrics {
                            pruning_metrics, ..
                        } = value
                        {
                            self.row_groups_pruned_statistics += pruning_metrics.pruned();
                            self.row_groups_matched_statistics += pruning_metrics.matched();
                        }
                    }
                    _ => {}
                }
            }
        }
        self.physical_plan_fingerprint.push_str(plan.name());
        self.physical_plan_fingerprint.push('(');
        for child in plan.children() {
            self.visit(child.as_ref());
        }
        self.physical_plan_fingerprint.push(')');
    }
}

#[derive(Debug, Serialize)]
pub struct QueryCostVector {
    pub io_metrics: IoMetrics,
    pub pg_metrics: PgMetrics,
    pub execution_stats: QueryExecutionStats,
    pub columns: Vec<String>,
}

type MeteredResult = Result<(Vec<RecordBatch>, QueryCostVector), EngineServingError>;

/// Execute on an isolated single-partition session for reproducible comparisons.
pub async fn execute_query_metered(
    catalog: &IcebergCatalog,
    sql: &str,
    store: Option<&ServingStore>,
) -> MeteredResult {
    run(catalog, sql, store, None, None).await
}

/// Use the same closed catalog, statement guard and fail-hard limits as the wire path.
pub async fn execute_governed_sql_metered(
    catalog: &IcebergCatalog,
    sql: &str,
    governed: &GovernedCatalog,
    store: Option<&ServingStore>,
    limits: &GovernedSqlLimits,
) -> MeteredResult {
    let future = run(catalog, sql, store, Some(governed), limits.memory_bytes);
    match limits
        .deadline
        .and_then(|d| tokio::time::Instant::now().checked_add(d))
    {
        Some(deadline) => tokio::time::timeout_at(deadline, future)
            .await
            .map_err(|_elapsed| {
                EngineServingError::ResourceExhausted(crate::sql_limits::DEADLINE_MSG.into())
            })?,
        None => future.await,
    }
}

async fn run(
    catalog: &IcebergCatalog,
    sql: &str,
    store: Option<&ServingStore>,
    governed: Option<&GovernedCatalog>,
    memory: Option<usize>,
) -> MeteredResult {
    let inner: Arc<dyn MemoryPool> = match memory {
        Some(bytes) => Arc::new(GreedyMemoryPool::new(bytes)),
        None => Arc::new(UnboundedMemoryPool::default()),
    };
    let pool = Arc::new(PeakMemoryPool::new(inner));
    let runtime = if memory.is_some() {
        bounded_runtime(pool.clone())
    } else {
        RuntimeEnvBuilder::new().with_memory_pool(pool.clone())
    };
    let pg = Arc::new(PgScanMetrics::default());
    let config = SessionConfig::new()
        .with_target_partitions(1)
        .with_extension(pg.clone());
    let ctx = SessionContext::new_with_config_rt(config, runtime.build_arc().map_err(to_serving)?);
    let local = Arc::new(MeteredObjectStore::new(Arc::new(LocalFileSystem::new())));
    let remote = store.map(|s| ServingStore {
        bucket: s.bucket.clone(),
        store: Arc::new(local.sharing_counters(s.store.clone())),
    });
    let df = match governed {
        None => query_dataframe(&ctx, catalog, sql, remote.as_ref(), None).await?,
        Some(policy) => governed_dataframe(&ctx, catalog, sql, policy, remote.as_ref()).await?,
    };
    // Registration installs the default local filesystem for every live table.
    // Replace it once before constructing the physical scans.
    ctx.register_object_store(ObjectStoreUrl::local_filesystem().as_ref(), local.clone());
    let classify = |e| governed_stream_error(&e);
    let plan = df.create_physical_plan().await.map_err(classify)?;
    let stream = execute_stream(plan.clone(), Arc::new(df.task_ctx())).map_err(classify)?;
    let batches = collect(stream).await.map_err(classify)?;
    let mut stats = QueryExecutionStats {
        output_rows: batches.iter().map(RecordBatch::num_rows).sum(),
        peak_memory_bytes: pool.peak_bytes(),
        consumer_peaks: pool.consumer_peaks(),
        ..Default::default()
    };
    stats.visit(plan.as_ref());
    let cost = QueryCostVector {
        io_metrics: local.snapshot(),
        pg_metrics: pg.snapshot(),
        execution_stats: stats,
        columns: plan
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().clone())
            .collect(),
    };
    Ok((batches, cost))
}
