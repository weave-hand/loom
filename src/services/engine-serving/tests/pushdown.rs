//! Verify the request crossing the governance boundary as well as the returned rows.
use std::sync::{Arc, Mutex};

use arrow::array::{Int64Array, RecordBatch, StringArray};
use arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use async_trait::async_trait;
use control_plane_core::{CompareOp, RowFilter, ScalarValue};
use control_plane_postgres::iceberg_catalog::FileWithStats;
use datafusion::catalog::{Session, TableProvider};
use datafusion::datasource::MemTable;
use datafusion::error::Result;
use datafusion::logical_expr::{TableProviderFilterPushDown, TableType};
use datafusion::physical_plan::{ExecutionPlan, collect};
use datafusion::prelude::{Expr, SessionContext, col, lit};
use engine_serving::{GovernedTableProvider, IcebergMirrorTableProvider, TablePolicy};
use parquet::arrow::ArrowWriter;

#[derive(Debug)]
struct Request {
    projection: Option<Vec<usize>>,
    filters: Vec<Expr>,
    limit: Option<usize>,
}

#[derive(Debug)]
struct Recorder {
    table: MemTable,
    request: Mutex<Option<Request>>,
}

#[async_trait]
impl TableProvider for Recorder {
    fn schema(&self) -> SchemaRef {
        self.table.schema()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(
        &self,
        filters: &[&Expr],
    ) -> Result<Vec<TableProviderFilterPushDown>> {
        Ok(vec![TableProviderFilterPushDown::Inexact; filters.len()])
    }
    async fn scan(
        &self,
        state: &dyn Session,
        projection: Option<&Vec<usize>>,
        filters: &[Expr],
        limit: Option<usize>,
    ) -> Result<Arc<dyn ExecutionPlan>> {
        *self.request.lock().unwrap() = Some(Request {
            projection: projection.cloned(),
            filters: filters.to_vec(),
            limit,
        });
        // Ignore all hints except projection. The policy must still hold.
        self.table.scan(state, projection, &[], None).await
    }
}

fn recorder() -> Arc<Recorder> {
    let schema = Arc::new(Schema::new(vec![
        Field::new("unused", DataType::Int64, false),
        Field::new("email", DataType::Utf8, false),
        Field::new("tenant", DataType::Int64, false),
        Field::new("id", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![0, 0, 0])),
            Arc::new(StringArray::from(vec!["a", "b", "c"])),
            Arc::new(Int64Array::from(vec![1, 2, 2])),
            Arc::new(Int64Array::from(vec![10, 20, 30])),
        ],
    )
    .unwrap();
    Arc::new(Recorder {
        table: MemTable::try_new(schema, vec![vec![batch]]).unwrap(),
        request: Mutex::default(),
    })
}

fn policy() -> TablePolicy {
    TablePolicy {
        denied: ["tenant".into()].into(),
        masked: ["email".into()].into(),
        row_filters: vec![RowFilter::Compare {
            property: "tenant".into(),
            op: CompareOp::Eq,
            value: ScalarValue::Int(2),
        }],
    }
}

#[tokio::test]
async fn pushes_only_visible_filters_and_rechecks_policy_before_limit() {
    let inner = recorder();
    let provider = GovernedTableProvider::new(inner.clone(), policy()).unwrap();
    let ctx = SessionContext::new();
    let visible = col("id").gt(lit(5_i64));
    let masked = col("email").eq(lit("***"));
    let filters = [
        visible.clone(),
        masked.clone(),
        visible.clone().or(masked),
        col("tenant").eq(lit(7_i64)),
    ];
    let plan = provider
        .scan(&ctx.state(), Some(&vec![2, 1]), &filters, Some(1))
        .await
        .unwrap();
    let request = inner.request.lock().unwrap().take().unwrap();
    assert_eq!(request.projection, Some(vec![2, 3]));
    assert_eq!(request.limit, None);
    assert_eq!(request.filters, vec![col("tenant").eq(lit(2_i64)), visible]);
    let batches = collect(plan, ctx.task_ctx()).await.unwrap();
    assert_eq!(batches.iter().map(RecordBatch::num_rows).sum::<usize>(), 1);
    let batch = &batches[0];
    assert_eq!(
        batch
            .schema()
            .fields()
            .iter()
            .map(|f| f.name().as_str())
            .collect::<Vec<_>>(),
        ["id", "email"]
    );
    assert_eq!(
        batch
            .column(0)
            .as_any()
            .downcast_ref::<Int64Array>()
            .unwrap()
            .value(0),
        20
    );
    assert_eq!(
        batch
            .column(1)
            .as_any()
            .downcast_ref::<StringArray>()
            .unwrap()
            .value(0),
        "***"
    );
}

#[tokio::test]
async fn masked_only_predicates_observe_the_marker_and_never_the_raw_value() {
    let ctx = SessionContext::new();
    let inner = recorder();
    let provider = GovernedTableProvider::new(inner.clone(), policy()).unwrap();
    ctx.register_table("orders", Arc::new(provider)).unwrap();
    for (literal, expected) in [("***", 2), ("b", 0)] {
        let sql = format!("SELECT email FROM orders WHERE email = '{literal}'");
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        assert_eq!(
            batches.iter().map(RecordBatch::num_rows).sum::<usize>(),
            expected
        );
        let request = inner.request.lock().unwrap().take().unwrap();
        assert_eq!(request.projection, Some(vec![2]));
        assert_eq!(request.filters, vec![col("tenant").eq(lit(2_i64))]);
    }
    assert!(ctx.sql("SELECT tenant FROM orders").await.is_err());
}

#[tokio::test]
async fn missing_evolved_field_behaves_as_null_for_pruning() {
    let dir = tempfile::tempdir().unwrap();
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("added", DataType::Int64, true),
    ]));
    let mut files = Vec::new();
    for id in [1_i64, 2] {
        let path = dir.path().join(format!("{id}.parquet"));
        let mut columns: Vec<arrow::array::ArrayRef> = vec![Arc::new(Int64Array::from(vec![id]))];
        let physical = if id == 1 {
            Arc::new(schema.project(&[0]).unwrap())
        } else {
            columns.push(Arc::new(Int64Array::from(vec![9])));
            schema.clone()
        };
        let mut writer = ArrowWriter::try_new(
            std::fs::File::create(&path).unwrap(),
            physical.clone(),
            None,
        )
        .unwrap();
        writer
            .write(&RecordBatch::try_new(physical, columns).unwrap())
            .unwrap();
        writer.close().unwrap();
        files.push(FileWithStats {
            path: format!("file://{}", path.display()),
            record_count: 1,
            file_size_bytes: i64::try_from(path.metadata().unwrap().len()).unwrap(),
            column_stats: vec![],
        });
    }
    let ctx = SessionContext::new();
    let table = IcebergMirrorTableProvider::try_new_with_schema(files, schema);
    ctx.register_table("orders", Arc::new(table)).unwrap();
    for (predicate, expected) in [
        ("added IS NULL", 1),
        ("added = 9", 2),
        ("added IS NOT NULL", 2),
    ] {
        let sql = format!("SELECT id FROM orders WHERE {predicate}");
        let batches = ctx.sql(&sql).await.unwrap().collect().await.unwrap();
        let ids: Vec<_> = batches
            .iter()
            .flat_map(|b| {
                b.column(0)
                    .as_any()
                    .downcast_ref::<Int64Array>()
                    .unwrap()
                    .iter()
            })
            .collect();
        assert_eq!(ids, [Some(expected)], "{predicate}");
    }
}
