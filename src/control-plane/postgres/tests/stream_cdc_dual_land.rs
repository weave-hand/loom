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
//! rows — which is what the tests here assert, over three shapes: the ordinary
//! `cdc: Some(..)` land, the `StreamDecl::None` re-land of an already-declared
//! table, and the refusal against a #703-poisoned changelog mirror.
//!
//! loom_fixture_test (Postgres).

use arrow_array::{Array, Int32Array, Int64Array, RecordBatch, StringArray};
use control_plane_core::{
    BucketOffsets, Catalog, ControlPlaneError, Lineage, MergeEngine, PageReq, StreamTables,
    TableRef,
};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_landing::{changelog_table_ref, land_cdc};
use control_plane_postgres::iceberg_mirror::{ensure_table, live_columns_for, next_snapshot};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use control_plane_postgres::read_files_as_batches;
use end_cap_seed::{ParquetCdc, batch, columns, lineage, seed_parquet_cdc, tref};
use loom_test_seed::{cold_limits, local_sql_catalog};
use stream_race_support::poisoned_changelog_declare;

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

    // The shared seed (`end_cap_seed::seed_parquet_cdc`): a CDC `main.widget` over 1
    // bucket whose FIRST land — 2 rows, ids 0..2 — is forced straight to Parquet. It
    // also asserts this land's premise: framing IS in the mirror, inline storage is
    // NOT provisioned.
    let ParquetCdc {
        pool,
        catalog,
        table,
        ..
    } = seed_parquet_cdc(fx, &db, &wh.path().display().to_string(), 2, 1).await;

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

/// Spec test 6: a bulk land carrying NO declaration of its own
/// (`cdc: None, stream_buckets: None` ⇒ `StreamDecl::None`) still dual-writes.
///
/// This is the reachable "declared elsewhere" case, and the reason CDC-ness is read
/// from the COMMITTED registry rather than from the call's `StreamDecl`:
/// `reconcile_stream_mode`'s `(None, existing)` arm answers from the registry with no
/// kind validation, so the land arrives carrying no CDC marker at all.
///
/// It also exercises the backstop create. `land_cdc` builds `<base>__changelog`'s
/// Iceberg metadata only when THIS call's decl is `Cdc`, so on this path the
/// changelog arrives with none and `resolve_changelog_target`'s own
/// `ensure_iceberg_table` is what makes it exist. Nothing sets
/// `changelog_table_id` here either, so the changelog witness runs with only its
/// uuid half — the documented `mirror_table_id: None` case.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_decl_none_bulk_land_of_a_declared_cdc_table_dual_writes() {
    let fx = PgFixture::shared();
    let (cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("warehouse");
    let pool = fx.pool_for(&db).await;
    let catalog: SqlCatalog =
        local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string()).await;
    let table = tref("main", "widget");

    // Declare CDC with NO land at all — so this land is the first write, and it
    // carries no declaration of its own.
    let mut tx = pool.begin().await.expect("begin");
    let at0 = next_snapshot(&mut tx, None).await.expect("next_snapshot");
    let tid = ensure_table(&mut tx, &table.schema, &table.name, at0)
        .await
        .expect("ensure_table");
    tx.commit().await.expect("commit");
    cp.declare_cdc(tid, 1, "id", MergeEngine::LastRow)
        .await
        .expect("declare_cdc");

    let (schema, batches) = batch(2);
    let lin = lineage(&table);
    let run = lin.run_id;
    land_cdc(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        cold_limits(),
        lin,
        None,
        None,
        &[],
    )
    .await
    .expect("decl-none bulk land");

    let ice = IcebergCatalog::new(pool.clone());
    let (_base_files, base_rows) = live_rows(&ice, &catalog, &table)
        .await
        .expect("the bulk land must advance the base table's snapshot");
    assert_eq!(
        base_rows.len(),
        2,
        "the base holds both rows: {base_rows:?}"
    );

    let clog = changelog_table_ref(&table);
    let clog_read = live_rows(&ice, &catalog, &clog).await;
    assert!(
        clog_read.is_some(),
        "a `StreamDecl::None` bulk land of a DECLARED cdc table must still advance \
         `{}.{}`'s snapshot",
        clog.schema,
        clog.name,
    );
    let (clog_files, clog_rows) = clog_read.expect("asserted just above");
    assert!(
        clog_files > 0,
        "the decl-none bulk land must write changelog parquet files, but `{}.{}` has \
         none at its current snapshot",
        clog.schema,
        clog.name,
    );
    assert_eq!(
        clog_rows, base_rows,
        "the changelog must carry exactly the rows the base leg wrote: \
         changelog={clog_rows:?} base={base_rows:?}"
    );

    // Same-commit witness, the `stream_cdc_dual_flush` shape: ONE lineage emit per
    // append (base + changelog) under this land's single run_id. Atomicity itself is
    // STRUCTURAL — both appends call `append_batches_on_tx` on the one `tx` the land
    // commits once (`stage_stream_appends`) — not re-provable by fault injection here.
    let events = cp
        .events_for(&run, PageReq::unbounded())
        .await
        .expect("lineage events for the land's run_id");
    assert_eq!(
        events.items.len(),
        2,
        "one lineage emit per append (base + changelog), same run_id: {:?}",
        events.items
    );
}

/// An already-POISONED changelog mirror (#703: a live, UNFRAMED `[id]` projection on
/// the changelog's own `iceberg_mirror.column` rows) makes the bulk CDC land refuse
/// by name, having committed nothing on either leg — and the refusal names the
/// BULK-LAND path, not the CDC flush that used to be `refuse_unframed_changelog`'s
/// only caller.
///
/// WHAT THIS PROVES, precisely: the refusal happens in `resolve_changelog_target`,
/// which runs PRE-LOOP — before `assign_row_framing` reserves an offset run and
/// before either `append_batches_on_tx` leg runs. So the assertions below (no base
/// snapshot advance, no offset consumed, no changelog files, no lineage, the poisoned
/// column list untouched) prove "refused before anything was reserved or written".
///
/// WHAT IT DOES NOT PROVE: two-leg rollback — "the base append staged, the changelog
/// append then failed, and BOTH rolled back". Nothing here injects a fault between the
/// two appends. That atomicity is STRUCTURAL, as the note at the end of
/// `a_decl_none_bulk_land_of_a_declared_cdc_table_dual_writes` records: both legs call
/// `append_batches_on_tx` on the single `tx` `stage_stream_appends` is handed and the
/// land commits once, so there is no interleaving for a test to drive.
///
/// Two orderings are load-bearing, and getting either wrong makes this test pass
/// while proving nothing:
///
///   * the CDC declaration is made RAW (`declare_cdc` + `set_changelog_table_id`)
///     AFTER the poison, and the land then passes `cdc: None` — the
///     `StreamDecl::None` re-land `claim_stream_mode` answers from the committed
///     registry. Planting the poison and landing with `cdc: Some(..)` instead is
///     refused by `pg_refuse_changelog_adoption` inside `pg_first_declare`, so the
///     land never reaches `land_parquet_stream` and the dual-write goes unexercised.
///   * the poisoned column is projected at `at0`, the SAME snapshot `ensure_table`
///     allocates for both mirror rows, so it is live at whatever snapshot the
///     pre-flight reads as the changelog's current one.
///
/// NOTE what is deliberately NOT asserted: `current_snapshot(&clog)` is `Ok` here,
/// because this recipe creates the changelog's mirror row and `current_snapshot`
/// needs only a live mirror row plus any snapshot row — never committed files. That
/// `Ok` is itself the proof the pre-flight is genuinely reached: the
/// tolerate-`NotFound` branch cannot swallow it, so `live_columns_for` really does
/// see the poison. What must be untouched is the changelog's FILES and its column
/// list.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_cdc_land_with_a_poisoned_changelog_mirror_is_refused_before_reserving_anything() {
    let fx = PgFixture::shared();
    let (cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("warehouse");
    let pool = fx.pool_for(&db).await;
    let catalog: SqlCatalog =
        local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string()).await;
    let table = tref("main", "widget");
    let clog = changelog_table_ref(&table);

    // Both mirror rows at ONE snapshot, plus the poison, committed together — and the
    // declaration after it, raw. One bucket here; see the doc comment above and
    // `poisoned_changelog_declare` for why each half of that ordering is load-bearing.
    let tid = poisoned_changelog_declare(&pool, &cp, &table, 1).await;

    let ice = IcebergCatalog::new(pool.clone());
    let base_before = ice
        .current_snapshot(&table)
        .await
        .expect("the test planted the base mirror row")
        .id;
    let offset_before = cp.peek_offset(tid, 0).await.expect("peek_offset");

    let (schema, batches) = batch(2);
    let lin = lineage(&table);
    let run = lin.run_id;
    let res = land_cdc(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        cold_limits(),
        lin,
        None,
        // `StreamDecl::None`: answered from the committed registry.
        None,
        &[],
    )
    .await;

    let want_name = format!("{}.{}", clog.schema, clog.name);
    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg))
                 if msg.contains("bulk cdc land:") && msg.contains(&want_name)),
        "the #703 refusal must carry the BULK-LAND context prefix (`bulk cdc land:`) \
         and name {want_name}; got {res:?}"
    );
    assert!(
        !matches!(&res, Err(ControlPlaneError::Validation(msg)) if msg.contains("cdc flush:")),
        "the refusal must name the path it actually came from, not the flush: {res:?}"
    );

    // Nothing committed on the changelog leg.
    let snap = ice
        .current_snapshot(&clog)
        .await
        .expect("the test planted the changelog mirror row");
    let files = ice
        .files(&clog, snap.id, PageReq::unbounded())
        .await
        .expect("changelog files");
    assert!(
        files.items.is_empty(),
        "a refused land must commit NO changelog files: {:?}",
        files.items
    );
    let mut conn = pool.acquire().await.expect("conn");
    let cols_now: Vec<String> = live_columns_for(&mut conn, &clog, snap.id)
        .await
        .expect("live changelog columns")
        .into_iter()
        .map(|c| c.name)
        .collect();
    drop(conn);
    assert_eq!(
        cols_now,
        vec!["id".to_string()],
        "the refused land must leave the poisoned column list exactly as planted — \
         not project framing onto it"
    );

    // And nothing on the base leg either: no snapshot, no offset run, no lineage.
    assert_eq!(
        ice.current_snapshot(&table)
            .await
            .expect("base snapshot")
            .id,
        base_before,
        "the base mirror snapshot must not advance for a refused land"
    );
    assert_eq!(
        cp.peek_offset(tid, 0).await.expect("peek_offset"),
        offset_before,
        "no offset run may be reserved for a refused land (the pre-flight runs \
         BEFORE `assign_row_framing`)"
    );
    assert!(
        cp.events_for(&run, PageReq::unbounded())
            .await
            .expect("lineage events for the refused run_id")
            .items
            .is_empty(),
        "a refused land emits no lineage"
    );
}
