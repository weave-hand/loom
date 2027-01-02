//! #700 (fixed on this tree): the bulk direct-write Parquet path (`land`/`land_cdc` →
//! `land_parquet_stream`) used to bucket every stream row round-robin (`row_index %
//! bucket_count`) via its own separate framing primitive, while the inline path hashed
//! the declared CDC identity (`iceberg_inline::cdc_bucket`). A CDC key's events therefore
//! scattered across buckets on the bulk tier, and since `loom_offset` is a PER-BUCKET
//! sequence, the read/consolidate fold (`partition by <identity> order by loom_offset`)
//! could return the wrong "current" row. The fix deleted that separate primitive and
//! replaced both tiers' call sites with one shared primitive, `assign_row_framing` /
//! `assign_row_framing_with_meta`, whose per-row bucket math is the single
//! `bucket_for_row` both tiers reach, so they can no longer drift.
//!
//! This file pins that regression: the tests below are the failing/guard tests that
//! caught the bug and the behavior that must NOT change — no production code changes.
//! Cases (a), (b), (e) failed on the pre-fix tree; (c), (d) passed throughout (guards,
//! not provers — see their doc comments). loom_fixture_test (Postgres).

use std::sync::Arc;

use arrow_array::{Int32Array, Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use control_plane_core::{
    Catalog as _, ColumnSpec, MergeEngine, PageReq, SnapshotId, StreamTables, TableRef,
};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_inline::inline_append;
use control_plane_postgres::iceberg_landing::{CdcDecl, InlineLimits, land, land_cdc};
use control_plane_postgres::iceberg_mirror::{ensure_table, next_snapshot};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use control_plane_postgres::read_files_as_batches;
use stream_race_support::{
    assert_gapless_per_bucket, body, columns, harness, lineage, never_inline, parquet_framing,
    parquet_framing_by_id,
};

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

/// A two-column `(id long, val long)` spec — cases (a)/(b) need a `val` column to
/// observe per-row identity/ordering that the shared single-column
/// `stream_race_support::columns()` cannot.
fn cdc_cols() -> Vec<ColumnSpec> {
    vec![id_spec(), val_spec()]
}

/// A single batch of `(id, val)` pairs, in row order.
fn cdc_batch(rows: &[(i64, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let vals: Vec<i64> = rows.iter().map(|(_, v)| *v).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .expect("cdc batch")
}

/// `(id, val, loom_bucket, loom_offset)` for every live row of `table` at `at`,
/// read back through the real Parquet files. Local to this file (only case (b)
/// needs `val`; every other case reads framing via `parquet_framing`/
/// `parquet_framing_by_id`) — modeled on `stream_cdc_dual_flush.rs`'s `rows()`.
async fn bulk_rows(
    catalog: &SqlCatalog,
    ice: &IcebergCatalog,
    table: &TableRef,
    at: SnapshotId,
) -> Vec<(i64, i64, i32, i64)> {
    let files = ice
        .files(table, at, PageReq::unbounded())
        .await
        .expect("files");
    let paths: Vec<String> = files.items.into_iter().map(|f| f.path).collect();
    let (_schema, batches) = read_files_as_batches(catalog, table, &paths)
        .await
        .expect("read bulk batches");
    let mut out = Vec::new();
    for b in &batches {
        let id_idx = b.schema().index_of("id").expect("id col");
        let val_idx = b.schema().index_of("val").expect("val col");
        let bucket_idx = b.schema().index_of("loom_bucket").expect("bucket col");
        let offset_idx = b.schema().index_of("loom_offset").expect("offset col");
        let ids = b
            .column(id_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("id is Int64");
        let vals = b
            .column(val_idx)
            .as_any()
            .downcast_ref::<Int64Array>()
            .expect("val is Int64");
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
                ids.value(i),
                vals.value(i),
                buckets.value(i),
                offsets.value(i),
            ));
        }
    }
    out
}

/// Declare `table` as a CDC table (buckets 4, keyed on `id`, `LastRow`) via a raw
/// `ensure_table` + `StreamTables::declare_cdc` — mirrors `stream_cdc_bucket.rs`'s
/// setup exactly. Returns the mirror `table_id`.
async fn declare_cdc_table(
    cp: &control_plane_postgres::PgControlPlane,
    pool: &sqlx::PgPool,
    table: &TableRef,
) -> i64 {
    let mut tx = pool.begin().await.expect("begin declare tx");
    let at0 = next_snapshot(&mut tx, None).await.expect("next_snapshot");
    let tid = ensure_table(&mut tx, &table.schema, &table.name, at0)
        .await
        .expect("ensure_table");
    tx.commit().await.expect("commit declare tx");
    cp.declare_cdc(tid, 4, "id", MergeEngine::LastRow)
        .await
        .expect("declare_cdc");
    tid
}

/// (a) A CDC identity's bucket must agree between the inline tier (hashes the
/// identity) and the bulk Parquet tier (used to round-robin by row index — the
/// core #700 bug). `id = 7` was chosen empirically: `hash(7) % 4 == 2`, a non-zero
/// bucket, so this case cannot pass vacuously by both tiers happening to agree on
/// bucket 0.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn one_identity_gets_the_same_bucket_inline_and_via_parquet() {
    let fx = PgFixture::shared();
    let (cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = TableRef {
        schema: "s".into(),
        name: "cdc_parity".into(),
    };
    let id = 7i64;

    let tid = declare_cdc_table(&cp, &pool, &table).await;

    inline_append(
        &pool,
        &table,
        &cdc_cols(),
        &cdc_batch(&[(id, 0)]),
        lineage(),
        None,
        None,
    )
    .await
    .expect("inline seed");

    let inline_bucket: i32 = sqlx::query_scalar(sqlx::AssertSqlSafe(format!(
        "select loom_bucket from iceberg_mirror.inline_{tid} where \"id\" = $1"
    )))
    .bind(id)
    .fetch_one(&pool)
    .await
    .expect("inline bucket readback");
    assert_ne!(
        inline_bucket, 0,
        "premise: hash({id}) % 4 must be non-zero, or this case would pass vacuously \
         (round-robin's first row also lands in bucket 0)"
    );

    let batch = cdc_batch(&[(id, 0)]);
    let schema = batch.schema();
    let snap = land(
        &pool,
        &catalog,
        &table,
        &cdc_cols(),
        schema,
        vec![batch],
        InlineLimits {
            inline_byte_limit: 0,
            flush_byte_threshold: i64::MAX,
        },
        lineage(),
        None,
    )
    .await
    .expect("bulk land of the same identity");

    let ice = IcebergCatalog::new(pool.clone());
    let framing = parquet_framing_by_id(&ice, &table, snap, "id").await;
    let &(_, parquet_bucket, _) = framing
        .iter()
        .find(|(fid, ..)| *fid == id)
        .unwrap_or_else(|| panic!("id {id} not found in bulk framing: {framing:?}"));
    assert_eq!(
        parquet_bucket, inline_bucket,
        "id {id} must land in the SAME bucket inline ({inline_bucket}) and via bulk \
         Parquet ({parquet_bucket}) — a CDC key's whole history must stay in one bucket"
    );
}

/// (b) A duplicate identity appearing twice in ONE bulk batch must share a single
/// bucket, and the offsets handed to its two rows must reflect row order (the
/// val=1 row is row 0) with no gap — exactly one contiguous two-offset run.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_duplicate_identity_in_one_bulk_batch_shares_a_bucket_in_row_order() {
    let fx = PgFixture::shared();
    let (cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = TableRef {
        schema: "s".into(),
        name: "cdc_dup_bulk".into(),
    };

    declare_cdc_table(&cp, &pool, &table).await;

    let batch = cdc_batch(&[(7, 1), (7, 2)]);
    let schema = batch.schema();
    let snap = land(
        &pool,
        &catalog,
        &table,
        &cdc_cols(),
        schema,
        vec![batch],
        never_inline(),
        lineage(),
        None,
    )
    .await
    .expect("bulk land of a duplicate identity");

    let ice = IcebergCatalog::new(pool.clone());
    let rows = bulk_rows(&catalog, &ice, &table, snap).await;
    let of = |v: i64| {
        *rows
            .iter()
            .find(|(id, val, ..)| *id == 7 && *val == v)
            .unwrap_or_else(|| panic!("row id=7 val={v} not found: {rows:?}"))
    };
    let (_, _, b1, o1) = of(1);
    let (_, _, b2, o2) = of(2);
    assert_eq!(
        b1, b2,
        "id=7's two rows (one bulk batch) must share ONE bucket: {rows:?}"
    );
    assert!(
        o1 < o2,
        "row 0 (val=1) must get the LOWER offset than row 1 (val=2): {rows:?}"
    );
    let mut offs = [o1, o2];
    offs.sort_unstable();
    assert_eq!(
        offs,
        [0i64, 1i64],
        "the two rows must take one contiguous reserved run, no gap: {rows:?}"
    );
}

/// (c) GUARD, NOT A PROVER: per-bucket offsets stay gapless across a bulk CDC
/// write of several distinct identities. Round-robin bucketing, the pre-fix
/// behaviour, was ALSO gapless — every row still gets a bucket and every bucket's
/// offsets are still `0..n` — so this case would have passed regardless of #700.
/// It exists to stay green across the fix, not to demonstrate it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_cdc_offsets_stay_gapless_per_bucket() {
    let fx = PgFixture::shared();
    let (cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = TableRef {
        schema: "s".into(),
        name: "cdc_bulk_gapless".into(),
    };

    declare_cdc_table(&cp, &pool, &table).await;

    let (schema, batches) = body(9);
    let snap = land(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        None,
    )
    .await
    .expect("bulk land of several distinct identities");

    let ice = IcebergCatalog::new(pool.clone());
    let framing = parquet_framing(&ice, &table, snap).await;
    assert_eq!(framing.len(), 9, "every row framed: {framing:?}");
    assert_gapless_per_bucket(&framing);
}

/// (d) The byte-identity regression guard for the LOG (non-CDC) Parquet path: a
/// log table's bucket is still `row_index % bucket_count`, the intended v1
/// simplification for tables with no identity column to hash. This must pass
/// BOTH before and after a #700 fix — a fix changes CDC bucketing only, never log
/// bucketing — and its job is to stay green.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_log_table_on_the_parquet_path_is_still_round_robin() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = TableRef {
        schema: "s".into(),
        name: "log_round_robin".into(),
    };

    let (schema, batches) = body(4);
    let snap = land(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        Some(4),
    )
    .await
    .expect("bulk land of a fresh log stream table");

    let ice = IcebergCatalog::new(pool.clone());
    let framing = parquet_framing_by_id(&ice, &table, snap, "id").await;
    assert_eq!(framing.len(), 4, "every row framed: {framing:?}");
    for &(id, bucket, _offset) in &framing {
        let want = i32::try_from(id.rem_euclid(4)).expect("id % 4 fits i32");
        assert_eq!(
            bucket, want,
            "id {id} must land in bucket id % 4 = {want} on the log path: {framing:?}"
        );
    }
}

/// (e) A CDC declare whose `bucket_key` is not among the landed columns must be a
/// loud error, never a silent success. Reachable in exactly one shape: a single
/// first `land_cdc` that both declares the `CdcDecl` and passes `columns` that
/// omit the bucket key (a later land's `checked_arrow_schema`/`align_to_columns`
/// would refuse the shrunken schema before ever reaching the primitive — see the
/// plan brief). Before the fix, the bulk path's own (now-deleted) framing primitive
/// never read `bucket_key` at all, so the land SUCCEEDED instead of erroring; today
/// the bulk path calls the same `assign_row_framing` primitive the inline tier uses,
/// which does read `bucket_key`, so this case now errors as it should — the
/// regression this test pins.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_cdc_declare_whose_bucket_key_is_not_in_columns_is_a_loud_error() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = TableRef {
        schema: "s".into(),
        name: "cdc_missing_key".into(),
    };

    // The wire batch carries ONLY the declared column ("val") — `val_only` below
    // must match it exactly, or `align_to_columns` errors on a declared-but-absent
    // column before this case ever reaches the primitive this test is about.
    let val_only = vec![val_spec()];
    let val_schema = Arc::new(Schema::new(vec![Field::new("val", DataType::Int64, false)]));
    let val_batch = RecordBatch::try_new(
        val_schema.clone(),
        vec![Arc::new(Int64Array::from(vec![10i64]))],
    )
    .expect("val-only batch");

    let result = land_cdc(
        &pool,
        &catalog,
        &table,
        &val_only,
        val_schema,
        vec![val_batch],
        never_inline(),
        lineage(),
        None,
        Some(CdcDecl {
            buckets: 4,
            bucket_key: "id".into(),
            merge_engine: MergeEngine::LastRow,
        }),
        &[],
    )
    .await;

    match result {
        Err(e) => {
            let msg = e.to_string();
            assert!(
                msg.contains("bucket_key"),
                "expected the error to name `bucket_key`, got: {msg}"
            );
        }
        Ok(snap) => panic!(
            "expected land_cdc to LOUDLY refuse a CdcDecl whose bucket_key ('id') is \
             absent from the declared columns (['val']), but it SUCCEEDED (snapshot \
             {snap:?}) — assign_row_framing must read bucket_key"
        ),
    }
}
