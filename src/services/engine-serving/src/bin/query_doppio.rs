//! Run with scripts/query_doppio.py, which owns the fixture and measures the query child.
mod seed;

use arrow::array::RecordBatch;
use control_plane_core::{GovernedCatalog, GovernedTable};
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use datafusion::scalar::ScalarValue;
use engine_serving::{GovernedSqlLimits, execute_governed_sql_metered, execute_query_metered};
use seed::{at_least, table};
use serde_json::{Value, json};
use std::path::Path;
use std::time::{Duration, Instant};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

#[derive(Clone, Copy)]
enum Access {
    Direct,
    Governed,
}

use Access::{Direct, Governed};

// The expected cardinalities also guard the first baseline against empty scans.
const QUERIES: [(Access, usize, &str); 12] = [
    (
        Direct,
        8,
        "SELECT id, amount FROM bench.orders WHERE id BETWEEN 18501 AND 18508",
    ),
    (Direct, 1, "SELECT sum(amount) AS total FROM bench.orders"),
    (
        Direct,
        25,
        "SELECT customer_id, sum(amount) AS total FROM bench.orders GROUP BY customer_id ORDER BY total DESC, customer_id LIMIT 25",
    ),
    (
        Direct,
        512,
        "SELECT r.name, count(*) AS n FROM bench.orders o JOIN bench.customers c ON o.customer_id = c.id JOIN bench.regions r ON c.region_id = r.id GROUP BY r.name",
    ),
    (
        Direct,
        63,
        "WITH RECURSIVE walk(id, depth) AS (SELECT id, CAST(0 AS BIGINT) AS depth FROM bench.edges WHERE id = 1 UNION ALL SELECT e.id, w.depth + 1 AS depth FROM walk w JOIN bench.edges e ON e.parent_id = w.id WHERE w.depth < 5) SELECT id, depth FROM walk",
    ),
    (
        Direct,
        32,
        "SELECT id, amount FROM bench.recent WHERE id BETWEEN 25000 AND 25031",
    ),
    (
        Direct,
        21,
        "SELECT id, name FROM bench.events WHERE id BETWEEN 4080 AND 4100",
    ),
    (Governed, 1, "SELECT sum(amount) AS total FROM bench.orders"),
    (
        Governed,
        5,
        "SELECT id, email FROM bench.orders WHERE id BETWEEN 24572 AND 24580",
    ),
    (
        Governed,
        8,
        "SELECT id FROM bench.events WHERE id BETWEEN 4094 AND 4108 ORDER BY id LIMIT 8",
    ),
    (
        Governed,
        21,
        "SELECT id, email FROM bench.recent WHERE id BETWEEN 26780 AND 26800",
    ),
    (
        Governed,
        512,
        "SELECT c.region_id, sum(o.amount) AS total FROM bench.orders o JOIN bench.customers c ON o.customer_id = c.id GROUP BY c.region_id",
    ),
];

fn policies() -> GovernedCatalog {
    let tables = ["orders", "recent", "events", "customers"]
        .into_iter()
        .map(|name| {
            let mut entry = GovernedTable {
                table: table(name),
                row_filters: vec![],
                denied: vec![],
                masked: vec![],
            };
            match name {
                "orders" | "recent" => {
                    entry.row_filters.push(at_least("tenant", 12));
                    entry.denied.push("tenant".into());
                    entry.masked.push("email".into());
                }
                "events" => entry.row_filters.push(at_least("id", 4000)),
                _ => {}
            }
            entry
        })
        .collect();
    GovernedCatalog { tables }
}

// Fail on an unexpected type instead of weakening parity through string conversion.
fn rows(batches: &[RecordBatch]) -> Result<Vec<Vec<Value>>> {
    let mut result = Vec::new();
    for batch in batches {
        for index in 0..batch.num_rows() {
            let mut row = Vec::new();
            for column in batch.columns() {
                let value = ScalarValue::try_from_array(column, index)?;
                row.push(match value {
                    ScalarValue::Int64(v) => json!(v),
                    ScalarValue::UInt64(v) => json!(v),
                    ScalarValue::Utf8(v) | ScalarValue::Utf8View(v) | ScalarValue::LargeUtf8(v) => {
                        json!(v)
                    }
                    _ => {
                        return Err(format!("unexpected query type {:?}", value.data_type()).into());
                    }
                });
            }
            result.push(row);
        }
    }
    Ok(result)
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() -> Result<()> {
    let arg = std::env::args()
        .nth(1)
        .ok_or("expected --setup or an output directory")?;
    if arg == "--setup" {
        return seed::setup().await;
    }
    let catalog = IcebergCatalog::new(sqlx::PgPool::connect(&std::env::var("DOPPIO_DSN")?).await?);
    let governed = policies();
    let limits = GovernedSqlLimits {
        memory_bytes: Some(256 << 20),
        deadline: Some(Duration::from_secs(30)),
    };
    for (index, (access, count, sql)) in QUERIES.into_iter().enumerate() {
        let id = format!("Q{}", index + 1);
        for mode in ["cold", "warm"] {
            let start = Instant::now();
            let (batches, cost) = match access {
                Direct => execute_query_metered(&catalog, sql, None).await,
                Governed => {
                    execute_governed_sql_metered(&catalog, sql, &governed, None, &limits).await
                }
            }
            .map_err(|e| format!("{id} {mode} failed: {e}"))?;
            let elapsed_ms = start.elapsed().as_secs_f64() * 1000.0;
            if cost.execution_stats.output_rows != count {
                return Err(format!(
                    "{id} {mode}: expected {count} rows, got {}",
                    cost.execution_stats.output_rows
                )
                .into());
            }
            let record = json!({
                "id": id, "sql": sql, "mode": mode, "elapsed_ms": elapsed_ms,
                "io_metrics": cost.io_metrics, "pg_metrics": cost.pg_metrics,
                "execution_stats": cost.execution_stats, "columns": cost.columns,
                "rows": rows(&batches)?,
            });
            std::fs::write(
                Path::new(&arg).join(format!("{id}-{mode}.json")),
                serde_json::to_vec(&record)?,
            )?;
        }
    }
    Ok(())
}
