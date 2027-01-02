//! #731 (RED): a bulk CDC land — one whose body exceeds `inline_byte_limit`, so
//! `land_cdc` routes to the direct-to-Parquet `land_parquet_stream` path instead
//! of the inline tier — writes its stamped `+I` rows ONLY to the base table's
//! Parquet. The changelog feed reads exactly two tiers (`<base>__changelog`'s
//! files ∪ the live `inline_<tid>` tail), and a bulk-landed row is in neither,
//! so a subscriber never sees it.
//!
//! This test lands 3 rows over the bulk path and scans the feed from the
//! earliest position. It must see 3 `+I` events at offsets 0..3; today it sees
//! zero.
//!
//! loom_fixture_test (Postgres + LocalFsStorage warehouse).

use std::collections::BTreeMap;

use control_plane_core::{MergeEngine, RunId, TableRef};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_landing::{CdcDecl, land_cdc};
use engine_serving::TablePolicy;
use engine_serving::feed::changelog_feed_scan;
use loom_test_seed::{cold_limits, id_val_batch, id_val_columns, local_sql_catalog, test_lineage};

/// Rows landed in the single bulk write.
const ROWS: i64 = 3;

/// A bulk (direct-to-Parquet) CDC land is visible in the changelog feed: its
/// stamped `+I` rows arrive at per-bucket offsets 0..N, ordered and gapless.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_cdc_land_reaches_changelog_feed() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let pool = fx.pool_for(&db).await;
    let wh = tempfile::tempdir().expect("warehouse");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string()).await;

    let table = TableRef {
        schema: "main".into(),
        name: "widget".into(),
    };
    let ids: Vec<i64> = (0..ROWS).collect();
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let (schema, batches) = id_val_batch(&ids, &vals);

    // `cold_limits()` is `inline_byte_limit: 0`, so every row is over the limit
    // and the land takes the direct-write Parquet stream path.
    land_cdc(
        &pool,
        &catalog,
        &table,
        &id_val_columns(),
        schema,
        batches,
        cold_limits(),
        test_lineage(RunId(uuid::Uuid::new_v4()), &table),
        None,
        Some(CdcDecl {
            buckets: 1,
            bucket_key: "id".into(),
            merge_engine: MergeEngine::LastRow,
        }),
        &[],
    )
    .await
    .expect("bulk cdc land");

    // A POPULATED start map: `changelog_feed_scan` short-circuits to an empty
    // page when `positions` is empty, which would pass vacuously.
    let earliest: BTreeMap<i32, i64> = BTreeMap::from([(0, 0)]);
    let page = changelog_feed_scan(
        &IcebergCatalog::new(pool.clone()),
        &table,
        None,
        &earliest,
        100,
        &TablePolicy::default(),
    )
    .await
    .expect("changelog feed scan");

    let got: Vec<(i32, i64, String)> = page
        .events
        .iter()
        .map(|e| (e.bucket, e.offset, e.change_kind.clone()))
        .collect();
    assert_eq!(
        page.events.len(),
        usize::try_from(ROWS).expect("ROWS fits usize"),
        "a bulk cdc land must reach the changelog feed: got {got:?}"
    );

    // Ordered and gapless per bucket: one bucket, offsets 0..ROWS, all inserts.
    let want: Vec<(i32, i64, String)> = (0..ROWS).map(|off| (0, off, "+I".to_string())).collect();
    assert_eq!(got, want, "bulk +I rows at gapless offsets 0..{ROWS}");

    drop(wh);
}
