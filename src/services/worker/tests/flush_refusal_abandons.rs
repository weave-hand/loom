//! The wire-level proof for #704: a deterministic flush refusal must survive
//! `engine -> tonic::Status -> client -> run_wire_job` as an `Abandon`, not a
//! `Retry` — which no unit test can show, since the class-preserving mapping
//! only exists at the boundary between a real gRPC server and a real client.
//!
//! The divergence this drives: a table registered in the mirror with two
//! columns (`id`, `val`) but whose *physical* Iceberg table was created
//! directly through the raw `iceberg::Catalog` with only `id` — so
//! `ensure_iceberg_table`'s create-if-absent no-ops on it at flush time and
//! `checked_arrow_schema` refuses the mismatch. `create_iceberg_table` and its
//! `ice_field` helper are copied from
//! `postgres/tests/stream_physical_schema_agrees.rs:39-88` rather than shared:
//! that file's `stream_race_support` library declares no `visibility`, so it
//! is unreachable from `//src/services/worker`, and this branch does not own
//! `//src/control-plane/postgres/BUCK` to add one.
//! loom_fixture_test (Postgres).

use std::collections::HashMap;
use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use control_plane_core::{
    ColumnSpec, EventType, FLUSH_JOB_KIND, FlushJob, Job, JobId, LineageEvent, RetryPolicy, RunId,
    TableRef,
};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_flush::flush_table;
use control_plane_postgres::iceberg_inline::inline_append;
use control_plane_postgres::iceberg_mirror::{ensure_table, live_table_id, next_snapshot};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use engine_wire::client::GrpcQueueClient;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IceSchema, Type};
use iceberg::{Catalog, NamespaceIdent, TableCreation, TableIdent};
use loom_config::WorkerTuning;
use loom_test_flight::{EngineGuard, EngineOpts, spawn_engine_uds};
use loom_test_seed::local_sql_catalog;
use sqlx::PgPool;
use worker::handler::handle_flush;

// ---- helpers shared with `postgres/tests/stream_physical_schema_agrees.rs` ----

/// One Iceberg field for `spec`, mirroring what `ice_schema`/`primitive_from` build for
/// the three logical types this family uses (`long`/`integer`/`string`): `nullable` maps
/// to optional-vs-required, and `integer` to Iceberg `int`.
fn ice_field(id: i32, spec: &ColumnSpec) -> Arc<NestedField> {
    let ty = Type::Primitive(match spec.ty.as_str() {
        "long" => PrimitiveType::Long,
        "integer" => PrimitiveType::Int,
        "string" => PrimitiveType::String,
        other => panic!("test fixture has no iceberg mapping for {other:?}"),
    });
    Arc::new(if spec.nullable {
        NestedField::optional(id, &spec.name, ty)
    } else {
        NestedField::required(id, &spec.name, ty)
    })
}

/// Create the Iceberg namespace + table for `table` with exactly `cols` as its physical
/// schema — field ids sequential from 1 in `cols` order, exactly as `ice_schema` assigns
/// them. Deliberately bypasses `ensure_iceberg_table` (which is `pub(crate)` and would
/// pick the framing itself) and goes through the public `iceberg::Catalog`, so the test
/// can plant a schema that disagrees with the write it then drives. The location is left
/// unset so the catalog derives it from the warehouse, as production does.
async fn create_iceberg_table(catalog: &SqlCatalog, table: &TableRef, cols: &[ColumnSpec]) {
    let ns = NamespaceIdent::new(table.schema.clone());
    if !catalog
        .namespace_exists(&ns)
        .await
        .expect("namespace_exists")
    {
        catalog
            .create_namespace(&ns, HashMap::new())
            .await
            .expect("create_namespace");
    }
    let fields: Vec<Arc<NestedField>> = cols
        .iter()
        .enumerate()
        .map(|(i, c)| ice_field(i32::try_from(i).expect("field id") + 1, c))
        .collect();
    let schema = IceSchema::builder()
        .with_fields(fields)
        .build()
        .expect("iceberg schema");
    let creation = TableCreation::builder()
        .name(table.name.clone())
        .schema(schema)
        .build();
    catalog
        .create_table(&ns, creation)
        .await
        .expect("create_table");
}

// ---- test-local helpers ----------------------------------------------------

fn widget_ref() -> TableRef {
    TableRef {
        schema: "main".into(),
        name: "widget".into(),
    }
}

fn id_spec() -> ColumnSpec {
    ColumnSpec {
        name: "id".to_string(),
        ty: "long".to_string(),
        nullable: false,
    }
}

fn val_spec() -> ColumnSpec {
    ColumnSpec {
        name: "val".to_string(),
        ty: "long".to_string(),
        nullable: false,
    }
}

fn full_row_batch(id: i64, val: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(Int64Array::from(vec![val])),
        ],
    )
    .expect("full row batch")
}

fn lin() -> LineageEvent {
    LineageEvent {
        run_id: RunId(uuid::Uuid::new_v4()),
        event_type: EventType::Complete,
        event_time: time::OffsetDateTime::now_utc(),
        inputs: vec![],
        outputs: vec![],
        payload: serde_json::json!({ "source": "flush-refusal-abandons-test" }),
    }
}

fn flush_job(schema: &str, name: &str) -> Job {
    Job {
        id: JobId(uuid::Uuid::new_v4()),
        kind: FLUSH_JOB_KIND.to_string(),
        payload: serde_json::to_value(FlushJob {
            schema: schema.into(),
            name: name.into(),
        })
        .expect("serialize payload"),
        attempts: 1,
        run_at: time::OffsetDateTime::UNIX_EPOCH,
    }
}

/// Keep-alive bundle for the divergent-table fixture shared by the abandon test
/// and the armed-trigger test: the warehouse `TempDir` and the spawned engine
/// must outlive every RPC against `client`. Field order is drop order (Rust
/// drops struct fields top-to-bottom, unlike locals) — `_eng` is declared
/// before `_wh` so the engine's accept loop is aborted before its warehouse
/// directory is removed.
struct DivergentFixture {
    pool: PgPool,
    client: GrpcQueueClient,
    _eng: EngineGuard,
    _wh: tempfile::TempDir,
}

/// Build the divergent-table fixture per the task brief: register `main.widget`
/// in the mirror (via `ensure_table` + `next_snapshot`), create its physical
/// Iceberg table directly with only `id`, then inline-append one `(id, val)`
/// row with `flush_threshold = Some(1)` so the byte trigger arms (`Some` is
/// load-bearing: `bump_inline_trigger` — the only writer of the
/// `inline_trigger` row — runs only inside that gated block).
async fn setup_divergent_table(fx: &PgFixture) -> DivergentFixture {
    let (_cp, db) = fx.fresh_db().await;
    let pool = fx.pool_for(&db).await;
    let wh = tempfile::tempdir().expect("warehouse dir");
    let wh_str = wh.path().display().to_string();
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh_str).await;

    let table = widget_ref();
    let cols = vec![id_spec(), val_spec()];

    // 1. Register the table row in the mirror.
    let mut tx = pool.begin().await.expect("begin");
    let at0 = next_snapshot(&mut tx, None).await.expect("next_snapshot");
    ensure_table(&mut tx, &table.schema, &table.name, at0)
        .await
        .expect("ensure_table");
    tx.commit().await.expect("commit");

    // 2. Plant the physical divergence: `id` only.
    create_iceberg_table(&catalog, &table, &[id_spec()]).await;

    // 3. Arm the flush trigger. `inline_append` itself registers the mirror's
    // two-column projection (`live.is_empty()` branch), since nothing projected
    // columns in step 1.
    inline_append(
        &pool,
        &table,
        &cols,
        &full_row_batch(1, 100),
        lin(),
        Some(1),
        None,
    )
    .await
    .expect("inline append");

    let eng = spawn_engine_uds(
        fx,
        &db,
        &wh_str,
        EngineOpts {
            control: true,
            ..EngineOpts::default()
        },
    )
    .await;
    let client = GrpcQueueClient::connect(&eng.sock)
        .await
        .expect("connect control");

    DivergentFixture {
        pool,
        client,
        _eng: eng,
        _wh: wh,
    }
}

// ---- tests ------------------------------------------------------------------

/// The headline case: flushing a table whose physical Iceberg schema disagrees
/// with the mirror's must abandon, not retry — and the refusal text must
/// survive the wire intact.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_flush_into_a_divergent_table_abandons() {
    let fx = PgFixture::shared();
    let fixture = setup_divergent_table(fx).await;

    let err = handle_flush(
        fixture.client.clone(),
        WorkerTuning::default(),
        flush_job("main", "widget"),
    )
    .await
    .expect_err("the flush must be refused");
    assert!(
        matches!(err.policy, RetryPolicy::Abandon),
        "a deterministic refusal must not be retried; policy was {:?}, error {}",
        err.policy,
        err.error,
    );
    assert!(
        err.error.contains("physical schema disagrees:"),
        "the engine's refusal must survive the wire: {}",
        err.error,
    );
}

/// The behaviour change's real cost, asserted rather than assumed: the trigger
/// that enqueued this job stays armed, so the table stops auto-flushing.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_inline_trigger_stays_armed_after_the_abandon() {
    let fx = PgFixture::shared();
    let fixture = setup_divergent_table(fx).await;

    handle_flush(
        fixture.client.clone(),
        WorkerTuning::default(),
        flush_job("main", "widget"),
    )
    .await
    .expect_err("the flush must be refused");

    let mut conn = fixture.pool.acquire().await.expect("conn");
    let tid = live_table_id(&mut conn, "main", "widget")
        .await
        .expect("tid")
        .expect("live");
    let enqueued: bool = sqlx::query_scalar(
        "select enqueued from iceberg_mirror.inline_trigger where table_id = $1",
    )
    .bind(tid)
    .fetch_one(&fixture.pool)
    .await
    .expect("trigger row");
    assert!(
        enqueued,
        "an abandoned flush must leave the trigger armed for the operator"
    );
}

/// The control: a NON-deterministic fault on the SAME client and the SAME RPC
/// still retries. Without this the test above is also satisfied by "abandon
/// everything", which is strictly worse than the bug.
///
/// A second table, this one AGREEING with the mirror, is landed and flushed
/// directly (not over the wire) so it has a real Iceberg metadata file. That
/// file is then truncated, and a second inline row is appended to arm another
/// flush. The fault lands on the metadata READ, not the Parquet write:
/// `append_parquet_snapshot` reaches `catalog.load_table(&ident).map_err(backend)?`
/// (`iceberg_landing.rs:335`), and `SqlCatalog::load_table` does
/// `TableMetadata::read_from(fileio, metadata_location)`
/// (`iceberg_sql_catalog/catalog.rs:871`). `backend` (`postgres/src/lib.rs:136`)
/// makes that `ControlPlaneError::Backend` -> `Status::internal` -> `Backend` ->
/// `Retry`. Deliberately NOT broken on the write side:
/// `object_store::LocalFileSystem` recreates missing parent directories on
/// `put`, so a removed warehouse dir is not a reliable write-side fault.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transient_fault_still_retries() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let pool = fx.pool_for(&db).await;
    let wh = tempfile::tempdir().expect("warehouse dir");
    let wh_str = wh.path().display().to_string();
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh_str).await;

    let table = widget_ref();
    let cols = vec![id_spec(), val_spec()];

    // Seed + flush once directly (not over the wire) so the table agrees with
    // the mirror and has a real Iceberg metadata file to corrupt.
    inline_append(
        &pool,
        &table,
        &cols,
        &full_row_batch(1, 100),
        lin(),
        Some(1),
        None,
    )
    .await
    .expect("seed append");
    flush_table(&catalog, &pool, &table, RunId(uuid::Uuid::new_v4()))
        .await
        .expect("seed flush")
        .expect("seed flush produced a snapshot");

    // Corrupt the metadata file the NEXT flush's `load_table` will read.
    let ident = TableIdent::new(
        NamespaceIdent::new(table.schema.clone()),
        table.name.clone(),
    );
    let loaded = catalog.load_table(&ident).await.expect("load table");
    let ml = loaded
        .metadata_location()
        .expect("a flushed table has a metadata location")
        .to_string();
    let path = ml.strip_prefix("file://").unwrap_or(&ml);
    std::fs::write(path, b"not json").expect("corrupt metadata file");

    // Arm a second flush so the wire call has live inline rows to drain and
    // therefore reaches `append_parquet_snapshot` -> `load_table`.
    inline_append(
        &pool,
        &table,
        &cols,
        &full_row_batch(2, 200),
        lin(),
        Some(1),
        None,
    )
    .await
    .expect("second append");

    let eng = spawn_engine_uds(
        fx,
        &db,
        &wh_str,
        EngineOpts {
            control: true,
            ..EngineOpts::default()
        },
    )
    .await;
    let client = GrpcQueueClient::connect(&eng.sock)
        .await
        .expect("connect control");

    let err = handle_flush(client, WorkerTuning::default(), flush_job("main", "widget"))
        .await
        .expect_err("the metadata read must fail");
    assert!(
        matches!(err.policy, RetryPolicy::Retry { .. }),
        "policy was {:?}, error {}",
        err.policy,
        err.error,
    );
}
