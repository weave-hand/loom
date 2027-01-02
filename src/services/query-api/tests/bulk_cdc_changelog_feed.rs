//! #731 at the feed: a bulk CDC land — one whose body exceeds
//! `inline_byte_limit`, so `land_cdc` routes to the direct-to-Parquet
//! `land_parquet_stream` path instead of the inline tier — must reach the
//! changelog subscribe feed. The feed reads exactly two tiers
//! (`<base>__changelog`'s files ∪ the live `inline_<tid>` tail), and before the
//! dual-write a bulk-landed row was in NEITHER, so a subscriber never saw it.
//!
//! Three properties are pinned here:
//!   * a pure bulk land reaches the feed at gapless offsets `0..N`;
//!   * a MIXED history (inline → bulk → typed update → flush) reads back as one
//!     ordered, duplicate-free sequence, and `limit: 2` paging across the tier
//!     boundary concatenates to exactly the unpaged read;
//!   * after the page, the subscriber's resume position reaches the offset
//!     ALLOCATOR's high-water, so the engine's caught-up fast path stops falling
//!     through forever.
//!
//! loom_fixture_test (Postgres + LocalFsStorage warehouse).

use std::collections::BTreeMap;

use control_plane_core::{MergeEngine, RunId, TableRef};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_flush::flush_table;
use control_plane_postgres::iceberg_inline::{current_inline_version, write_inline_delta};
use control_plane_postgres::iceberg_landing::{CdcDecl, InlineLimits, land_cdc};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use control_plane_postgres::stream::changelog_positions_latest;
use engine_serving::TablePolicy;
use engine_serving::feed::changelog_feed_scan;
use loom_test_seed::{
    cold_limits, hot_limits, id_val_batch, id_val_columns, local_sql_catalog, test_lineage,
};

// `keys` / `assert_ordered_gapless` are the suite's existing feed-shape assertions
// (`stream_subscribe_scan`), reused rather than re-copied here.
use crate::stream_subscribe_scan::{assert_ordered_gapless, keys};

/// Rows landed in the single bulk write.
const ROWS: i64 = 3;

/// A fresh database holding the single-bucket CDC `main.widget` every test here
/// lands into, plus the warehouse the Parquet lives under.
struct World {
    pool: sqlx::PgPool,
    catalog: SqlCatalog,
    table: TableRef,
    /// Warehouse guard — held so the landed Parquet outlives the reads.
    _wh: tempfile::TempDir,
}

/// A fresh db + warehouse-backed catalog, with `main.widget` not yet landed (the
/// first [`land_ids`] call declares it CDC).
async fn cdc_world(fx: &PgFixture) -> World {
    let (_cp, db) = fx.fresh_db().await;
    let pool = fx.pool_for(&db).await;
    let wh = tempfile::tempdir().expect("warehouse");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string()).await;
    World {
        pool,
        catalog,
        table: TableRef {
            schema: "main".into(),
            name: "widget".into(),
        },
        _wh: wh,
    }
}

/// Land `ids` (value `id * 10`) into the world's CDC table under `limits`:
/// `cold_limits()` is `inline_byte_limit: 0`, so every row is over the limit and
/// the land takes the direct-write Parquet (BULK) path; `hot_limits()` keeps the
/// rows in the inline tier until a flush. One bucket, keyed on `id` — the
/// redeclare on a later call is idempotent.
async fn land_ids(w: &World, ids: &[i64], limits: InlineLimits) {
    let vals: Vec<i64> = ids.iter().map(|i| i * 10).collect();
    let (schema, batches) = id_val_batch(ids, &vals);
    land_cdc(
        &w.pool,
        &w.catalog,
        &w.table,
        &id_val_columns(),
        schema,
        batches,
        limits,
        test_lineage(RunId(uuid::Uuid::new_v4()), &w.table),
        None,
        Some(CdcDecl {
            buckets: 1,
            bucket_key: "id".into(),
            merge_engine: MergeEngine::LastRow,
        }),
        &[],
    )
    .await
    .expect("cdc land");
}

/// A POPULATED start map. `changelog_feed_scan` short-circuits to an empty page
/// when `positions` is empty, which would pass every assertion here vacuously.
fn earliest() -> BTreeMap<i32, i64> {
    BTreeMap::from([(0, 0)])
}

/// A bulk (direct-to-Parquet) CDC land is visible in the changelog feed: its
/// stamped `+I` rows arrive at per-bucket offsets 0..N, ordered and gapless.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn bulk_cdc_land_reaches_changelog_feed() {
    let fx = PgFixture::shared();
    let w = cdc_world(fx).await;
    land_ids(&w, &(0..ROWS).collect::<Vec<_>>(), cold_limits()).await;

    let page = changelog_feed_scan(
        &IcebergCatalog::new(w.pool.clone()),
        &w.table,
        None,
        &earliest(),
        100,
        &TablePolicy::default(),
    )
    .await
    .expect("changelog feed scan");

    let got = keys(&page.events);
    assert_eq!(
        page.events.len(),
        usize::try_from(ROWS).expect("ROWS fits usize"),
        "a bulk cdc land must reach the changelog feed: got {got:?}"
    );

    // Ordered and gapless per bucket: one bucket, offsets 0..ROWS, all inserts.
    let want: Vec<(i32, i64, String)> = (0..ROWS).map(|off| (0, off, "+I".to_string())).collect();
    assert_eq!(got, want, "bulk +I rows at gapless offsets 0..{ROWS}");
}

/// The feed over a MIXED history: an inline run, then a bulk run, then a typed
/// update (inline again), then a flush. The bulk run sits BETWEEN two inline runs,
/// so the scan's disjoint union really interleaves the two tiers rather than
/// concatenating them — and a lost bulk run shows up as a GAP, not just a short
/// read. Paging with `limit: 2` walks straight across the tier boundary.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn the_feed_unions_inline_and_bulk_tiers_without_gap_or_duplicate() {
    let fx = PgFixture::shared();
    let w = cdc_world(fx).await;

    // Offsets 0,1 — INLINE (`inline_<tid>`, the feed's second tier).
    land_ids(&w, &[0, 1], hot_limits()).await;
    // Offsets 2,3 — BULK (base Parquet; only the changelog dual-write puts these
    // in the feed at all, which is #731).
    land_ids(&w, &[2, 3], cold_limits()).await;
    // Offsets 4,5 — a typed UPDATE of the inline id=0: the (-U, +U) pair, inline.
    let cols = id_val_columns();
    let (_s, before) = id_val_batch(&[0], &[0]);
    let version = current_inline_version(&w.pool, &w.table, &cols, "id", &before[0])
        .await
        .expect("inline version");
    let (_s, after) = id_val_batch(&[0], &[999]);
    write_inline_delta(
        &w.pool,
        &w.table,
        &cols,
        "id",
        false,
        &after[0],
        Some((&cols, &before[0])),
        test_lineage(RunId(uuid::Uuid::new_v4()), &w.table),
        version,
        None,
        &[],
    )
    .await
    .expect("typed update");

    let ice = IcebergCatalog::new(w.pool.clone());
    let open = TablePolicy::default();
    let start = earliest();

    let all = changelog_feed_scan(&ice, &w.table, None, &start, 100, &open)
        .await
        .expect("mixed-tier scan");
    let all_keys = keys(&all.events);
    assert_eq!(
        all.events.len(),
        6,
        "2 inline +I, 2 BULK +I, then the update's -U/+U: {all_keys:?}"
    );
    assert_ordered_gapless(&all.events, &start);
    let unique: std::collections::BTreeSet<(i32, i64)> =
        all.events.iter().map(|e| (e.bucket, e.offset)).collect();
    assert_eq!(
        unique.len(),
        all.events.len(),
        "no (bucket, offset) delivered twice across the tiers: {all_keys:?}"
    );
    let kinds: Vec<&str> = all.events.iter().map(|e| e.change_kind.as_str()).collect();
    assert_eq!(
        kinds,
        vec!["+I", "+I", "+I", "+I", "-U", "+U"],
        "the bulk run's inserts sit between the inline inserts and the update pair"
    );

    // `limit: 2` walks the boundary: page 2 is the inline/bulk seam (offsets 2,3),
    // page 3 the bulk/inline seam (4,5). The concatenation must be the unpaged read.
    let mut paged: Vec<(i32, i64, String)> = Vec::new();
    let mut from = start.clone();
    loop {
        let page = changelog_feed_scan(&ice, &w.table, None, &from, 2, &open)
            .await
            .expect("paged scan");
        if page.events.is_empty() {
            break;
        }
        paged.extend(keys(&page.events));
        from = page.next;
    }
    assert_eq!(
        paged, all_keys,
        "limit=2 paging across the tier boundary concatenates to the unpaged read"
    );

    // The flush moves the inline tail into the changelog's files. The bulk run is
    // ALREADY there, so the union must still read as the same six events — a
    // re-delivered bulk run would show up here as a duplicate.
    flush_table(&w.catalog, &w.pool, &w.table, RunId(uuid::Uuid::new_v4()))
        .await
        .expect("flush")
        .expect("the inline tail flushed something");
    let flushed = changelog_feed_scan(&ice, &w.table, None, &start, 100, &open)
        .await
        .expect("post-flush scan");
    assert_eq!(
        keys(&flushed.events),
        all_keys,
        "after the flush every event is in the changelog files: same sequence, no dup, no loss"
    );
}

/// After the feed delivers a bulk land, the subscriber's resume position reaches
/// the offset ALLOCATOR's high-water (`changelog_positions_latest`, which reads
/// `bucket_offset.next` — exactly what the engine's caught-up fast path compares a
/// subscriber against). Before the dual-write the feed delivered nothing, so
/// `next` came back as the caller's own start positions and an idle subscriber
/// looked permanently behind, rescanning every poll forever.
///
/// Deliberately scoped to ONE bucket and ONE page: `changelog_positions_latest`
/// emits every bucket `0..bucket_count` while `next` carries only the caller's
/// keys ∪ the delivered buckets, so a multi-bucket comparison would be a statement
/// about key sets rather than about catch-up.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_bulk_land_lets_a_subscriber_reach_the_allocator_high_water() {
    let fx = PgFixture::shared();
    let w = cdc_world(fx).await;
    land_ids(&w, &(0..ROWS).collect::<Vec<_>>(), cold_limits()).await;

    let page = changelog_feed_scan(
        &IcebergCatalog::new(w.pool.clone()),
        &w.table,
        None,
        &earliest(),
        100,
        &TablePolicy::default(),
    )
    .await
    .expect("changelog feed scan");
    let latest = changelog_positions_latest(&w.pool, &w.table)
        .await
        .expect("latest positions")
        .expect("a declared cdc table has positions");

    assert_eq!(
        latest,
        BTreeMap::from([(0, ROWS)]),
        "premise: the allocator handed out {ROWS} offsets in bucket 0"
    );
    assert_eq!(
        page.next, latest,
        "a consumer that reads the page is CAUGHT UP with the allocator: \
         next={:?} allocator={latest:?}",
        page.next,
    );
}
