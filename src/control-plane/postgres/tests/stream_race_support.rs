#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "shared fixture-test support library, not a production path"
)]
//! Shared fixture-test support for the direct-write (Parquet) stream-vs-batch test
//! family — `tests/stream_declare_vs_concurrent_create.rs` (the conversion guard
//! under a lost mirror-row create race), `tests/stream_create_race_schema.rs`
//! (#623: the Iceberg physical schema must agree with the committed mirror mode),
//! and `tests/stream_batch_land_reroute.rs`, plus `tests/stream_parquet_atomic.rs`
//! as the read-back consumer of the Parquet framing helpers below.
//!
//! The writer-shaped helpers ([`ice_batch`] / [`live_files_by_name`]) are shared with
//! `tests/drop_recreate_land_race.rs` (#701), which drives the `append_batches_*` writer
//! primitives directly rather than through `land`.
//!
//! The first two tests arrange the *same* race: connection A holds an uncommitted
//! `iceberg_mirror.table` insert for `s.t`, a stream-declaring `land` blocks on it,
//! and A commits once the lander is observably blocked — so the lander takes exactly
//! the lost-race path. Only the assertions differ. That arrangement plus the tiny
//! column/batch/lineage/limits builders is what lived twice; it lives here now.
//!
//! Extracted when the second test landed rather than left to a follow-up, for the
//! reason `gc_test_support.rs` records: the copy-paste-then-extract round trip is
//! more expensive than extracting at the moment the second copy appears.

use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;

use arrow_array::{Int32Array, Int64Array, RecordBatch, StringArray};
use arrow_schema::{DataType, Field, Schema};
use control_plane_core::{
    Catalog as _, ColumnSpec, ControlPlaneError, LineageEvent, MergeEngine, PageReq, SnapshotId,
    StreamTables as _, TableRef,
};
use control_plane_postgres::PgControlPlane;
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_landing::{InlineLimits, changelog_table_ref, land};
use control_plane_postgres::iceberg_mirror::{
    ProjectedColumn, ensure_table, next_snapshot, project_columns,
};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use iceberg::table::Table;
use iceberg::{Catalog, NamespaceIdent, TableIdent};
use loom_test_seed::local_sql_catalog;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use sqlx::PgPool;

/// The single `long` user column every test in this family lands.
pub fn columns() -> Vec<ColumnSpec> {
    vec![ColumnSpec {
        name: "id".into(),
        ty: "long".into(),
        nullable: false,
    }]
}

/// A schema + single batch of `rows` rows with one `id: long` column.
///
/// Non-empty MATTERS: `never_inline` forces the Parquet path by setting
/// `inline_byte_limit = 0`, and `land` routes inline iff `bytes <= inline_byte_limit` — an
/// empty batch has `bytes == 0` and would flip back to the inline path, silently testing
/// the wrong code path.
pub fn body(rows: i64) -> (Arc<Schema>, Vec<RecordBatch>) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![Arc::new(Int64Array::from((0..rows).collect::<Vec<_>>()))],
    )
    .expect("batch");
    (schema, vec![batch])
}

/// One non-empty row — `body(1)`. See [`body`] for why non-empty matters.
pub fn batch() -> (Arc<Schema>, Vec<RecordBatch>) {
    body(1)
}

pub fn lineage() -> LineageEvent {
    LineageEvent::completed(vec![], serde_json::json!({ "source": "test" }))
}

/// Direct-write (Parquet) limits: never inline, so the write takes `land_parquet` —
/// the path whose stream/batch mode decision this test family is about. See
/// [`batch`] for why the batch must stay non-empty.
pub fn never_inline() -> InlineLimits {
    InlineLimits {
        inline_byte_limit: 0,
        flush_byte_threshold: 0,
    }
}

/// The three reserved framing column names, as `framing_column_specs` fixes them.
pub const FRAMING: [&str; 3] = ["loom_change_kind", "loom_bucket", "loom_offset"];

/// Boot a fresh hermetic-fixture DB, a temp warehouse, the vendored `SqlCatalog`
/// over it, and a direct-query pool. Keep the returned `TempDir` alive in the
/// caller's scope: dropping it removes the warehouse directory the catalog's
/// `file://` URLs point at.
///
/// The catalog comes back in an `Arc` because `SqlCatalog` is NOT `Clone`
/// (`iceberg_sql_catalog/catalog.rs`) and these tests hand it to a spawned lander;
/// `&Arc<SqlCatalog>` derefs to the `&SqlCatalog` that `land` wants.
pub async fn harness(
    fx: &PgFixture,
) -> (
    PgControlPlane,
    String,
    tempfile::TempDir,
    Arc<SqlCatalog>,
    PgPool,
) {
    let (cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("warehouse");
    let catalog =
        Arc::new(local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string()).await);
    let pool = fx.pool_for(&db).await;
    (cp, db, wh, catalog, pool)
}

/// Barrier: block until some backend is waiting on another transaction's lock inside
/// an `iceberg_mirror.table` insert — i.e. the lander's mirror-row ensure is blocked
/// on our uncommitted row. Panics rather than hanging.
///
/// The bound is deliberately generous (30 s) to absorb a loaded CI box; the lander
/// now reaches the insert almost immediately (it is the claim transaction's second
/// statement), so the wait is normally sub-millisecond. Reads another backend's
/// `query` column, which is superuser-only — the fixture connects as `postgres`.
pub async fn await_ensure_table_blocked(pool: &PgPool) {
    for _ in 0..3000 {
        let blocked: i64 = sqlx::query_scalar(
            "select count(*) from pg_stat_activity \
             where datname = current_database() \
               and wait_event_type = 'Lock' \
               and wait_event = 'transactionid' \
               and query like 'insert into iceberg_mirror.table%'",
        )
        .fetch_one(pool)
        .await
        .expect("pg_stat_activity barrier probe");
        if blocked >= 1 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    panic!("the lander's mirror-row ensure never blocked on the concurrent creator");
}

/// Drive a stream-declaring `land` on `table` that LOSES the mirror-row create race
/// to a concurrent batch writer, and return the lander's result.
///
/// Deterministic, no sleeps: this opens a transaction that inserts the live
/// `iceberg_mirror.table` row for `table` and holds it uncommitted, spawns the
/// declaring lander, waits on [`await_ensure_table_blocked`] until the lander is
/// observably blocked on that row, then commits — so the lander is guaranteed to take
/// the lost-race path (`ensure_table_witnessed` resolves it to the winner's
/// `table_id` with `created == false`) rather than racing nondeterministically.
///
/// The winning writer here is a raw mirror-row insert, not a full `land` — the race
/// this family cares about is decided entirely by that row, and a raw insert is what
/// makes the interleaving deterministic.
pub async fn losing_stream_declare(
    pool: &PgPool,
    catalog: &Arc<SqlCatalog>,
    table: &TableRef,
    buckets: i32,
) -> Result<SnapshotId, ControlPlaneError> {
    let mut winner = pool.begin().await.expect("begin winner tx");
    let at = next_snapshot(&mut winner, None)
        .await
        .expect("winner snapshot");
    sqlx::query(
        "insert into iceberg_mirror.table (table_namespace, table_name, begin_snapshot) \
         values ($1, $2, $3)",
    )
    .bind(&table.schema)
    .bind(&table.name)
    .bind(at.0)
    .execute(&mut *winner)
    .await
    .expect("winner creates the mirror row");

    let (schema, batches) = batch();
    let pool_b = pool.clone();
    let cat_b = Arc::clone(catalog);
    let table_b = table.clone();
    let lander = tokio::spawn(async move {
        land(
            &pool_b,
            &cat_b,
            &table_b,
            &columns(),
            schema,
            batches,
            never_inline(),
            lineage(),
            Some(buckets),
        )
        .await
    });

    await_ensure_table_blocked(pool).await;
    winner.commit().await.expect("commit winner");
    lander.await.expect("join lander")
}

/// The shared batch seed for the `tests/drop_recreate_land_race.rs` family (#701): a
/// plain three-row Parquet `land` onto `table`, which creates the Iceberg table, the
/// live mirror row, and one live data file — the "before" state every test in that
/// family arranges its race against.
///
/// Extracted because all of those tests open with the identical call; the arguments are
/// fixed on purpose ([`columns`] / [`body`] / [`never_inline`] / [`lineage`] and no
/// stream declaration), so a test that needs a DIFFERENT seed must call `land` itself
/// rather than widen this.
pub async fn seed_land(pool: &PgPool, catalog: &SqlCatalog, table: &TableRef) {
    let (schema, batches) = body(3);
    land(
        pool,
        catalog,
        table,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        None,
    )
    .await
    .expect("the seed batch land must commit");
}

/// Field names of the Iceberg table's current physical schema, or `None` if the
/// Iceberg table does not exist at all. `table_exists` is a plain catalog SELECT and
/// does not require the namespace to exist, so "never created" comes back as `None`
/// rather than panicking.
pub async fn iceberg_field_names(catalog: &SqlCatalog, table: &TableRef) -> Option<Vec<String>> {
    let ident = TableIdent::new(
        NamespaceIdent::new(table.schema.clone()),
        table.name.clone(),
    );
    if !catalog.table_exists(&ident).await.expect("table_exists") {
        return None;
    }
    let loaded = catalog.load_table(&ident).await.expect("load_table");
    Some(
        loaded
            .metadata()
            .current_schema()
            .as_struct()
            .fields()
            .iter()
            .map(|f| f.name.clone())
            .collect(),
    )
}

/// A batch of `ids` under `ice`'s FIELD-ID-BEARING arrow schema — the shape the
/// `append_batches_*` writer primitives require. [`body`] builds a BARE arrow schema,
/// which `land` coerces internally but the primitives do not; production's coercion
/// helper (`iceberg_landing::coerce_batch_to_ice`) is `pub(crate)` and unreachable
/// from a test, so derive the schema the way `compact_trigger.rs:142-147` does.
pub fn ice_batch(ice: &Table, ids: Vec<i64>) -> RecordBatch {
    let arrow = Arc::new(
        iceberg::arrow::schema_to_arrow_schema(ice.metadata().current_schema())
            .expect("arrow schema"),
    );
    RecordBatch::try_new(arrow, vec![Arc::new(Int64Array::from(ids))]).expect("batch")
}

/// Live `iceberg_mirror.data_file` rows under whichever incarnation currently holds
/// `(schema, name)`. Both `end_snapshot is null` predicates are load-bearing: the
/// TABLE one makes this 0 when the name has no live row at all (the post-drop state),
/// and the DATA_FILE one excludes files a drop end-capped.
pub async fn live_files_by_name(pool: &PgPool, t: &TableRef) -> i64 {
    sqlx::query_scalar(
        "select count(*) from iceberg_mirror.data_file d \
         join iceberg_mirror.\"table\" tb on tb.table_id = d.table_id \
         where tb.table_namespace = $1 and tb.table_name = $2 \
           and tb.end_snapshot is null and d.end_snapshot is null",
    )
    .bind(&t.schema)
    .bind(&t.name)
    .fetch_one(pool)
    .await
    .expect("count live files by name")
}

/// Read every live Parquet file's `(id, loom_bucket, loom_offset)` rows at `at`, via
/// the real parquet reader — proving the framing is IN the written files. `id_col`
/// must name an `Int64` column present in the physical schema. Also asserts the
/// `loom_change_kind` framing column is present and always `"+I"` (`stamp_framing`
/// writes all `"+I"` — holds on both the log and CDC stream tiers this helper is
/// shared across).
pub async fn parquet_framing_by_id(
    ice: &IcebergCatalog,
    table: &TableRef,
    at: SnapshotId,
    id_col: &str,
) -> Vec<(i64, i32, i64)> {
    let files = ice
        .files(table, at, PageReq::unbounded())
        .await
        .expect("files");
    let mut out = Vec::new();
    for f in files.items {
        let path = f.path.strip_prefix("file://").unwrap_or(&f.path);
        let reader =
            ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("open parquet"))
                .expect("parquet reader")
                .build()
                .expect("build reader");
        for b in reader {
            let b = b.expect("batch");
            let id_idx = b.schema().index_of(id_col).expect("id col");
            let kind_idx = b
                .schema()
                .index_of("loom_change_kind")
                .expect("loom_change_kind col");
            let bucket_idx = b.schema().index_of("loom_bucket").expect("loom_bucket col");
            let offset_idx = b.schema().index_of("loom_offset").expect("loom_offset col");
            let idcol = b
                .column(id_idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("id col is Int64");
            let kcol = b
                .column(kind_idx)
                .as_any()
                .downcast_ref::<StringArray>()
                .expect("loom_change_kind is Utf8");
            let bcol = b
                .column(bucket_idx)
                .as_any()
                .downcast_ref::<Int32Array>()
                .expect("loom_bucket is Int32");
            let ocol = b
                .column(offset_idx)
                .as_any()
                .downcast_ref::<Int64Array>()
                .expect("loom_offset is Int64");
            for i in 0..b.num_rows() {
                assert_eq!(kcol.value(i), "+I", "insert change kind");
                out.push((idcol.value(i), bcol.value(i), ocol.value(i)));
            }
        }
    }
    out
}

/// Read every live Parquet file's `(loom_bucket, loom_offset)` rows at `at` — see
/// [`parquet_framing_by_id`]. Delegates with `"id"`: every caller of this function
/// lands through [`columns`], a single `id: long` column, so `index_of("id")`
/// always resolves and this tier's behavior is unchanged by the generalization.
pub async fn parquet_framing(
    ice: &IcebergCatalog,
    table: &TableRef,
    at: SnapshotId,
) -> Vec<(i32, i64)> {
    parquet_framing_by_id(ice, table, at, "id")
        .await
        .into_iter()
        .map(|(_, b, o)| (b, o))
        .collect()
}

/// Arrange, on the caller's STILL-OPEN transaction, the state a stream declaration's mode
/// claim leaves behind: a live `iceberg_mirror.table` row plus its `stream.stream_table`
/// registry row. Returns the mirror `table_id`.
///
/// This is deliberately a raw pair of inserts rather than a real declaring `land`: the
/// interleaving the #624 window is defined by — a batch lander blocked inside its claim's
/// mirror-row ensure while a declaration commits — can only be driven deterministically by
/// holding the winning row uncommitted, and these two rows are precisely what a committed
/// claim consists of (`claim_stream_mode` projects no columns and creates no Iceberg table).
/// `kind` defaults to `'log'` and `merge_engine` to `'last_row'`, so this is a plain log
/// declaration.
pub async fn committed_declaration(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    table: &TableRef,
    buckets: i32,
) -> i64 {
    let at = next_snapshot(&mut *tx, None).await.expect("claim snapshot");
    let tid: i64 = sqlx::query_scalar(
        "insert into iceberg_mirror.table (table_namespace, table_name, begin_snapshot) \
         values ($1, $2, $3) returning table_id",
    )
    .bind(&table.schema)
    .bind(&table.name)
    .bind(at.0)
    .fetch_one(&mut **tx)
    .await
    .expect("declaration creates the mirror row");
    sqlx::query("insert into stream.stream_table (table_id, bucket_count) values ($1, $2)")
        .bind(tid)
        .bind(buckets)
        .execute(&mut **tx)
        .await
        .expect("declaration creates the stream registry row");
    tid
}

/// Re-create the #703 POISONED deployment state for `table` and then declare it CDC
/// RAW, returning the base table's mirror `table_id`.
///
/// Arranges, in ONE committed transaction: live `iceberg_mirror.table` rows for both
/// `table` and its computed `<table>__changelog` sibling, created at the SAME snapshot
/// `at0`, plus a bare UNFRAMED `[id]` projection on the changelog's own
/// `iceberg_mirror.column` rows — the poison. Then, and only then, it declares CDC via
/// `declare_cdc` + `set_changelog_table_id`.
///
/// Two orderings are load-bearing, and getting either wrong makes a test built on this
/// pass while proving nothing:
///
///   * the poisoned column is projected at `at0`, the same snapshot both mirror rows
///     are created at, so it is live at whatever snapshot the guard reads as the
///     changelog's current one. A column planted at a later snapshot would be
///     invisible to the guard, and the test would go green without the guard doing
///     anything.
///   * the declaration is made RAW and AFTER the poison, bypassing every write-path
///     guard — the doors `pg_refuse_changelog_adoption` (inside `pg_first_declare`)
///     closed mean a real `cdc: Some(..)` declaration can no longer reach this state,
///     so a caller must then drive its write with `StreamDecl::None` and let the
///     committed registry answer.
///
/// `bucket_key` is `id` and the merge engine `MergeEngine::LastRow`; `buckets` is the
/// caller's, since the declared bucket count differs across this family.
pub async fn poisoned_changelog_declare(
    pool: &PgPool,
    cp: &PgControlPlane,
    table: &TableRef,
    buckets: i32,
) -> i64 {
    let clog = changelog_table_ref(table);
    let mut tx = pool.begin().await.expect("begin");
    let at0 = next_snapshot(&mut tx, None).await.expect("next_snapshot");
    let tid = ensure_table(&mut tx, &table.schema, &table.name, at0)
        .await
        .expect("ensure_table base");
    let clog_tid = ensure_table(&mut tx, &clog.schema, &clog.name, at0)
        .await
        .expect("ensure_table changelog");
    project_columns(
        &mut tx,
        clog_tid,
        at0,
        &[ProjectedColumn {
            order: 0,
            name: "id".into(),
            iceberg_type: "long".into(),
            nullable: false,
        }],
    )
    .await
    .expect("project_columns: poison the changelog mirror");
    tx.commit().await.expect("commit");

    cp.declare_cdc(tid, buckets, "id", MergeEngine::LastRow)
        .await
        .expect("declare_cdc");
    cp.set_changelog_table_id(tid, clog_tid)
        .await
        .expect("set_changelog_table_id");
    tid
}

/// Each bucket's offsets, sorted, must be exactly `0..n` (gapless, no duplicates).
pub fn assert_gapless_per_bucket(offsets: &[(i32, i64)]) {
    assert!(!offsets.is_empty(), "expected some framed rows");
    let mut by_bucket: HashMap<i32, Vec<i64>> = HashMap::new();
    for (b, o) in offsets {
        by_bucket.entry(*b).or_default().push(*o);
    }
    for (bucket, mut os) in by_bucket {
        os.sort_unstable();
        let want: Vec<i64> = (0..os.len() as i64).collect();
        assert_eq!(os, want, "bucket {bucket} offsets must be gapless: {os:?}");
    }
}
