//! Integration coverage for metered sessions and their resource limits.
use std::sync::Arc;

use control_plane_core::{GovernedCatalog, GovernedTable, TableRef};
use control_plane_postgres::fixture::{IcebergWriter, PgFixture};
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use datafusion::execution::memory_pool::{GreedyMemoryPool, MemoryConsumer, MemoryPool};
use engine_serving::{
    EngineServingError, GovernedSqlLimits, MeteredObjectStore, PeakMemoryPool,
    execute_governed_sql_metered, execute_query_metered,
};
use futures::TryStreamExt;
use object_store::{ObjectStore, ObjectStoreExt, memory::InMemory, path::Path};

#[tokio::test]
async fn store_distinguishes_ranges_from_whole_objects_and_metadata() {
    let store = MeteredObjectStore::new(Arc::new(InMemory::new()));
    let path = Path::from("orders");
    store.put(&path, "abcdefgh".into()).await.unwrap();
    store.head(&path).await.unwrap();
    assert_eq!(store.snapshot().bytes_read, 0);
    assert_eq!(
        store.get(&path).await.unwrap().bytes().await.unwrap().len(),
        8
    );
    store.get_range(&path, 1..4).await.unwrap();
    store.get_ranges(&path, &[0..1, 5..7]).await.unwrap();
    store.list(None).try_collect::<Vec<_>>().await.unwrap();
    store.list_with_delimiter(None).await.unwrap();
    let io = store.snapshot();
    assert_eq!((io.get_ops, io.get_range_ops, io.get_ranges_ops), (1, 1, 1));
    assert_eq!((io.head_ops, io.list_ops, io.bytes_read), (1, 2, 14));
    store.reset();
    assert_eq!(store.snapshot(), Default::default());
}

#[test]
fn reservations_preserve_limits_and_peaks_after_release() {
    let pool = Arc::new(PeakMemoryPool::new(Arc::new(GreedyMemoryPool::new(100))));
    let shared: Arc<dyn MemoryPool> = pool.clone();
    let a = MemoryConsumer::new("join").register(&shared);
    let b = MemoryConsumer::new("sort").register(&shared);
    a.try_grow(70).unwrap();
    assert!(b.try_grow(31).is_err());
    assert_eq!(pool.reserved(), 70);
    a.shrink(10);
    b.grow(30);
    drop((a, b));
    assert_eq!(pool.reserved(), 0);
    assert_eq!(pool.peak_bytes(), 90);
    let another = MemoryConsumer::new("join").register(&shared);
    another.try_grow(20).unwrap();
    let peaks = pool.consumer_peaks();
    assert_eq!(
        peaks
            .iter()
            .map(|p| (p.name.as_str(), p.peak_bytes))
            .collect::<Vec<_>>(),
        [("join", 20), ("join", 70), ("sort", 30)]
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn counts_inline_rows_and_drained_scans_for_both_paths() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let pool = fx.pool_for(&db).await;
    let writer = IcebergWriter::new(pool.clone(), fx.pg_dsn(&db));
    let cols = vec![
        ("id".into(), "long".into(), false),
        ("name".into(), "string".into(), false),
    ];
    writer.seed("sales", "items", &cols, &[5]).await;
    writer
        .inline(
            "sales",
            "items",
            &cols,
            &[(5, "pending"), (6, "next")],
            uuid::Uuid::new_v4(),
        )
        .await;
    let catalog = IcebergCatalog::new(pool);
    let sql = "SELECT id, name FROM sales.items ORDER BY id";
    let (expected, cost) = execute_query_metered(&catalog, sql, None).await.unwrap();
    assert_eq!(cost.execution_stats.output_rows, 7);
    assert_eq!(cost.pg_metrics.pg_queries, 1);
    assert_eq!(cost.pg_metrics.pg_rows_read, 2);
    assert!(cost.io_metrics.bytes_read > 0);
    assert!(cost.execution_stats.bytes_scanned > 0);
    assert_eq!(cost.execution_stats.files_opened, 1);
    assert!(cost.execution_stats.peak_memory_bytes > 0);
    assert!(
        cost.execution_stats
            .physical_plan_fingerprint
            .contains("SortExec")
    );
    let policy = GovernedCatalog {
        tables: vec![GovernedTable {
            table: TableRef {
                schema: "sales".into(),
                name: "items".into(),
            },
            row_filters: vec![],
            denied: vec![],
            masked: vec![],
        }],
    };
    let limits = GovernedSqlLimits::unbounded();
    let (actual, second) = execute_governed_sql_metered(&catalog, sql, &policy, None, &limits)
        .await
        .unwrap();
    assert_eq!(actual, expected);
    assert_eq!(second.pg_metrics, cost.pg_metrics);
    assert!(second.io_metrics.bytes_read > 0);
    assert!(matches!(
        execute_governed_sql_metered(&catalog, "DROP TABLE sales.items", &policy, None, &limits)
            .await,
        Err(EngineServingError::Plan(_))
    ));
    let limits = GovernedSqlLimits {
        memory_bytes: Some(1),
        deadline: None,
    };
    assert!(matches!(
        execute_governed_sql_metered(&catalog, sql, &policy, None, &limits).await,
        Err(EngineServingError::ResourceExhausted(_))
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn explicit_pg_metrics_count_filtered_rows_including_empty_results() {
    use control_plane_core::BaseType;
    use datafusion::arrow::datatypes::{DataType, Field, Schema};
    use datafusion::prelude::SessionContext;
    use engine_serving::{PgScanMetrics, PgTableProvider};

    let fx = PgFixture::shared();
    let metrics = Arc::new(PgScanMetrics::default());
    let provider = PgTableProvider::new(
        fx.pool_for("postgres").await,
        "(VALUES (1::bigint), (2::bigint)) AS events(id)".into(),
        Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)])),
        vec![BaseType::Long],
        None,
    )
    .with_metrics(metrics.clone());
    let ctx = SessionContext::new();
    ctx.register_table("events", Arc::new(provider)).unwrap();
    for sql in [
        "SELECT id FROM events WHERE id = 2",
        "SELECT id FROM events WHERE id = 3",
    ] {
        ctx.sql(sql).await.unwrap().collect().await.unwrap();
    }
    let snapshot = metrics.snapshot();
    assert_eq!(snapshot.pg_queries, 2);
    assert_eq!(snapshot.pg_rows_read, 1);
}
