//! A BULK (direct-to-Parquet) CDC land must dual-write: the base table AND its
//! `<base>__changelog` sibling.
//!
//! The inline route already dual-writes at flush (`stream_cdc_dual_flush.rs`
//! covers `flush_locked`'s CDC branch). The bulk route — `land_parquet_stream`,
//! taken whenever the landed bytes exceed `inline_byte_limit` — stamps framing
//! onto the batch and appends it to the base only, so the rows never reach the
//! changelog table and therefore never reach the subscribe feed (whose tiers are
//! the changelog's Parquet plus `inline_<tid>`, never the base's files).
//!
//! `stamp_framing` hardcodes `"+I"` for every row, so a bulk land is inserts
//! only: there is no `-U` to filter out and the two legs must write the SAME
//! rows — which is exactly what this test asserts.
//!
//! loom_fixture_test (Postgres).

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use control_plane_core::{Catalog, MergeEngine, PageReq, TableRef};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_inline::inline_table_name;
use control_plane_postgres::iceberg_landing::{CdcDecl, changelog_table_ref, land_cdc};
use control_plane_postgres::iceberg_mirror::live_table_id;
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use control_plane_postgres::read_files_as_batches;
use end_cap_seed::{batch, columns, lineage, tref};
use loom_test_seed::{cold_limits, local_sql_catalog};

/// `(loom_change_kind, id, loom_bucket, loom_offset)` for every row across a
/// table's decoded Parquet — the framing + identity tuple the base and the
/// changelog must agree on, sorted so the comparison is order-insensitive.
fn rows(batches: &[RecordBatch]) -> Vec<(String, i64, i32, i64)> {
    let mut out = Vec::new();
    for b in batches {
        let kind_idx = b.schema().index_of("loom_change_kind").expect("kind col");
        let id_idx = b.schema().index_of("id").expect("id col");
        let bucket_idx = b.schema().index_of("loom_bucket").expect("bucket col");
        let offset_idx = b.schema().index_of("loom_offset").expect("offset col");
        let kinds = b
            .column(kind_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("loom_change_kind is a string column");
        let ids = b
            .column(id_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        let buckets = b
            .column(bucket_idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("loom_bucket is Int32");
        let offsets = b
            .column(offset_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("loom_offset is Int64");
        for i in 0..b.num_rows() {
            out.push((
                kinds.value(i).to_string(),
                ids.value(i),
                buckets.value(i),
                offsets.value(i),
            ));
        }
    }
    out.sort();
    out
}

/// Read every live file of `table` at its current snapshot and decode it to the
/// `(kind, id, bucket, offset)` tuples — `None` when the table has no current
/// snapshot at all, which for the changelog is itself a failure mode.
async fn live_rows(
    ice: &IcebergCatalog,
    catalog: &SqlCatalog,
    table: &TableRef,
) -> Option<(usize, Vec<(String, i64, i32, i64)>)> {
    let snap = ice.current_snapshot(table).await.ok()?;
    let files = ice
        .files(table, snap.id, PageReq::unbounded())
        .await
        .expect("files at the current snapshot");
    let paths: Vec<String> = files.items.into_iter().map(|f| f.path).collect();
    let n = paths.len();
    let (_schema, batches) = read_files_as_batches(catalog, table, &paths)
        .await
        .expect("decode parquet");
    Some((n, rows(&batches)))
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_cdc_land_writes_base_and_changelog() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("warehouse");
    let pool = fx.pool_for(&db).await;
    let catalog: SqlCatalog =
        local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string()).await;
    let table = tref("main", "widget");

    // Seed exactly as `cdc_parquet_typed_delta.rs::seed_parquet_cdc` does: a CDC
    // `main.widget` whose FIRST land is forced straight to Parquet, via
    // `cold_limits()` (`inline_byte_limit: 0`, so every write is over the limit).
    let (schema, batches) = batch(2); // ids 0..2, labels row-0/row-1
    land_cdc(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        cold_limits(),
        lineage(&table),
        None,
        Some(CdcDecl {
            buckets: 1,
            bucket_key: "id".into(),
            merge_engine: MergeEngine::LastRow,
        }),
        &[],
    )
    .await
    .expect("land cdc to parquet");

    // --- Premise: framing IS in the mirror, inline storage is NOT provisioned ---
    let mut conn = pool.acquire().await.expect("conn");
    let tid = live_table_id(&mut conn, &table.schema, &table.name)
        .await
        .expect("tid")
        .expect("live tid");
    let framing: i64 = sqlx::query_scalar(
        "select count(*) from iceberg_mirror.column where table_id = $1 \
         and end_snapshot is null \
         and column_name in ('loom_change_kind', 'loom_bucket', 'loom_offset')",
    )
    .bind(tid)
    .fetch_one(&mut *conn)
    .await
    .expect("count framing columns");
    assert_eq!(framing, 3, "a parquet-landed CDC table must carry framing");
    let inline: Option<String> = sqlx::query_scalar("select to_regclass($1)::text")
        .bind(inline_table_name(tid))
        .fetch_one(&mut *conn)
        .await
        .expect("to_regclass");
    assert!(
        inline.is_none(),
        "the parquet land must NOT have provisioned inline storage"
    );
    drop(conn);

    // --- The base table: the stamped `+I` rows, as today ---
    let ice = IcebergCatalog::new(pool.clone());
    let (base_file_count, base_rows) = live_rows(&ice, &catalog, &table)
        .await
        .expect("the bulk land must advance the base table's snapshot");
    assert!(
        base_file_count > 0,
        "the bulk land must write base parquet files"
    );
    assert_eq!(
        base_rows.len(),
        2,
        "the base holds the two landed `+I` rows: {base_rows:?}"
    );

    // --- The changelog sibling: the SAME rows, on the same land ---
    let clog = changelog_table_ref(&table);
    let clog_read = live_rows(&ice, &catalog, &clog).await;
    assert!(
        clog_read.is_some(),
        "a bulk CDC land must advance the changelog table's snapshot too, \
         but `{}.{}` has no current snapshot",
        clog.schema,
        clog.name,
    );
    let (clog_file_count, clog_rows) = clog_read.expect("asserted just above");
    assert!(
        clog_file_count > 0,
        "a bulk CDC land must write changelog parquet files, but `{}.{}` has none \
         at its current snapshot",
        clog.schema,
        clog.name,
    );
    assert_eq!(
        clog_rows, base_rows,
        "the changelog must carry exactly the rows the base leg wrote \
         (a bulk land is `+I`-only, so the two legs write the SAME rows): \
         changelog={clog_rows:?} base={base_rows:?}"
    );
}
