//! #624: `land_parquet`'s stream-vs-batch routing must come from COMMITTED state, so a
//! plain batch land that races a first declaration writes FRAMED rows.
//!
//! The routing decision used to be a read-only probe of `stream.stream_table` on a separate
//! pooled connection, taken BEFORE the landing transaction opened. A plain batch land
//! (`decl = None`) whose probe saw no declaration committed to `append_parquet_snapshot` —
//! which never calls `reconcile_stream_mode` and never stamps framing — before its
//! transaction even began. If a concurrent stream declaration then committed first, the
//! batch lander's own `ensure_table` resolved to the winner's `table_id`, but its ROUTE was
//! already chosen: it appended unframed rows into what was now a declared stream table.
//!
//! `claim_stream_mode` commits the mode before any physical work, so the same interleaving
//! now re-routes the batch land onto the stream path instead. The assertion here is
//! deliberately on the Parquet CONTENT, not on a successful commit: a commit-only assertion
//! passed under the old code too, with unframed rows, which is the whole bug.
//!
//! Deterministic, no sleeps — the `pg_stat_activity` barrier from `stream_race_support`:
//! the declaration's mirror row is held uncommitted until the batch lander is observably
//! blocked on it inside its claim transaction, then committed.
//! loom_fixture_test (Postgres).

use control_plane_core::TableRef;
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_landing::land;
use stream_race_support::{
    FRAMING, assert_gapless_per_bucket, await_ensure_table_blocked, body, columns,
    committed_declaration, harness, iceberg_field_names, lineage, never_inline, parquet_framing,
};

/// Rows the batch lander writes. 6 over 2 buckets gives each bucket a 3-long offset run, so
/// `assert_gapless_per_bucket` is a real assertion rather than a single-row tautology.
const ROWS: i64 = 6;
const BUCKETS: i32 = 2;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_land_racing_a_declaration_writes_framed_rows() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = TableRef {
        schema: "s".into(),
        name: "t".into(),
    };

    // The winning declaration's committed claim, held uncommitted for now.
    let mut winner = pool.begin().await.expect("begin winner tx");
    committed_declaration(&mut winner, &table, BUCKETS).await;

    // The batch lander: `decl = None`, against a table it cannot yet see.
    let (schema, batches) = body(ROWS);
    let pool_b = pool.clone();
    let cat_b = std::sync::Arc::clone(&catalog);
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
            None,
        )
        .await
    });

    // Block until the lander's claim is observably waiting on the declaration's mirror row,
    // then let the declaration commit — so the lander is guaranteed to take the re-route
    // path rather than racing nondeterministically.
    await_ensure_table_blocked(&pool).await;
    winner.commit().await.expect("commit the declaration");

    let snap = lander
        .await
        .expect("join lander")
        .expect("a batch land that observes a committed declaration must succeed");

    // THE ASSERTION THIS TEST EXISTS FOR (#624): framed rows, read back out of the written
    // Parquet. A successful commit alone proves nothing — that is what the bug looked like.
    let ice = IcebergCatalog::new(pool.clone());
    let framing = parquet_framing(&ice, &table, snap).await;
    assert_eq!(
        framing.len(),
        usize::try_from(ROWS).expect("row count fits"),
        "every row of the re-routed batch land must be framed; got {framing:?}"
    );
    assert_gapless_per_bucket(&framing);
    assert!(
        framing.iter().all(|(b, _)| *b >= 0 && *b < BUCKETS),
        "every bucket must be in range 0..{BUCKETS}; got {framing:?}"
    );

    // ... and the physical schema it wrote them into carries the framing columns.
    let names = iceberg_field_names(&catalog, &table)
        .await
        .expect("the re-routed land created the Iceberg table");
    for f in FRAMING {
        assert!(
            names.iter().any(|n| n == f),
            "the re-routed land must write into a framing schema, missing {f}: {names:?}"
        );
    }

    // The registry still says what the declaration declared — the batch land joined the
    // stream table, it did not redeclare or convert anything.
    let bucket_count: Option<i32> = sqlx::query_scalar(
        "select st.bucket_count from stream.stream_table st \
         join iceberg_mirror.table t on t.table_id = st.table_id \
         where t.table_namespace = $1 and t.table_name = $2 and t.end_snapshot is null",
    )
    .bind(&table.schema)
    .bind(&table.name)
    .fetch_optional(&pool)
    .await
    .expect("read the stream registry");
    assert_eq!(
        bucket_count,
        Some(BUCKETS),
        "the declaration's bucket count must survive the re-routed batch land"
    );
}
