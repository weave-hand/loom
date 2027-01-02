//! A CDC table's `__changelog` Iceberg table under small-file compaction (#480):
//! the changelog is framed (`loom_bucket`/`loom_offset`/`loom_change_kind`), and
//! `handle_compact` writes one coalesced file PER bucket. That split is a
//! scan-efficiency and forward-safety property — it keeps each output file's
//! `loom_bucket`/`loom_offset` min/max bound tight, which can only tighten
//! (never loosen) the `PruningPredicate` a DataFusion scan over the changelog
//! table builds from per-file stats — not a feed-correctness requirement: the
//! feed's resume cursor filters above the provider's full-table scan and
//! never consults per-file stats.
//!
//! `changelog_small_files_coalesce_one_file_per_bucket` proves the per-bucket split
//! itself: single-bucket outputs, one file per distinct bucket, and row-set identity
//! across the rewrite.
//!
//! `changelog_feed_cursor_spans_compaction` is a GUARD, not a prover: it stays green
//! even under an undivided single-file coalesce, because one file still carries
//! every row at the right `(bucket, offset)` and the feed's ordered read does not
//! care how many physical files back a bucket — consistent with the split being a
//! scan-efficiency/forward-safety property rather than a feed-correctness one. Its
//! value is catching a READ regression on the rewritten files (the feed reads
//! through `IcebergMirrorTableProvider`, name-based with no field-id remap) — not
//! proving the per-bucket split exists. See Step 5b's sabotage for what does
//! discriminate it: dropping a bucket's output file from the commit.
//!
//! Narrowing: the spec asks for a `GET /objects/{type}/changes` cursor; this
//! exercises the gRPC `changelog_feed` RPC underneath it. query-api's HTTP cursor
//! encode/decode (`query-api/src/subscribe.rs:15-18`) is not covered — a worker-crate
//! test cannot boot query-api.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use arrow_array::{Array, Int32Array, Int64Array, StringArray};
use control_plane_core::{
    COMPACT_JOB_KIND, Catalog as _, ColumnSpec, CompactJob, Job, JobId, MergeEngine, PageReq,
    RunId, SnapshotId, TableRef,
};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_flush::flush_table;
use control_plane_postgres::iceberg_inline::inline_append;
use control_plane_postgres::iceberg_landing::{
    CdcDecl, InlineLimits, changelog_table_ref, land_cdc,
};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use control_plane_postgres::read_files_as_batches;
use engine_wire::client::{GrpcQueueClient, WirePolicy};
use engine_wire::flight::FlightTableClient;
use fixture_support::{id_spec, lin, rows_batch, val_spec};
use loom_test_flight::{EngineGuard, EngineOpts, spawn_engine_uds};
use loom_test_seed::local_sql_catalog;
use store_config::{ObjectStoreConfig, build_write_store};
use worker::compact::{CompactCtx, handle_compact};

// ---- seeding ----------------------------------------------------------------

/// The `(id, val)` column spec `land_cdc`/`inline_append` land against.
fn cols() -> Vec<ColumnSpec> {
    vec![id_spec(), val_spec()]
}

/// Everything a test needs kept alive: the warehouse dir and the spawned engine
/// must outlive the test body, so they live on this struct rather than being
/// dropped at the end of a helper fn.
struct Seeded {
    wh: tempfile::TempDir,
    eng: EngineGuard,
    catalog: SqlCatalog,
    ice: IcebergCatalog,
    changelog: TableRef,
}

/// Declare `main.widget` CDC (2 buckets, keyed on `id`, last-row merge) via the real
/// `land_cdc` path (the lone `declare_cdc` backstop does not set `changelog_table_id`,
/// which the feed resolves through), seeded with a one-row declare body well clear of
/// the flush ids below so the changelog itself starts empty (`inline_byte_limit: 0`
/// sends that row straight to base Parquet). Then three inline-append + flush rounds
/// — `(1,2)`, `(3,4)`, `(5,6)` — each producing exactly one changelog Parquet file
/// (one `append_batches_on_tx`, one batch): three small files across (at
/// `bucket_count = 2`) buckets `{0, 1}` per `advisory_key_for_id`, chosen so rounds 1
/// and 3 each span both buckets in a single file and round 2 is single-bucket.
async fn seed(fx: &'static PgFixture) -> Seeded {
    let (_cp, db) = fx.fresh_db().await;
    let pool = fx.pool_for(&db).await;
    let wh = tempfile::tempdir().expect("warehouse dir");
    let wh_str = wh.path().display().to_string();
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh_str).await;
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
    let ice = IcebergCatalog::new(pool.clone());
    let base = TableRef {
        schema: "main".into(),
        name: "widget".into(),
    };
    let changelog = changelog_table_ref(&base);

    let declare_batch = rows_batch(&[(100, 9_999)]);
    let declare_schema = declare_batch.schema();
    land_cdc(
        &pool,
        &catalog,
        &base,
        &cols(),
        declare_schema,
        vec![declare_batch],
        InlineLimits {
            inline_byte_limit: 0,
            flush_byte_threshold: i64::MAX,
        },
        lin("compact-changelog-e2e"),
        None,
        Some(CdcDecl {
            buckets: 2,
            bucket_key: "id".into(),
            merge_engine: MergeEngine::LastRow,
        }),
        &[],
    )
    .await
    .expect("land cdc");

    for (a, b) in [(1_i64, 2_i64), (3, 4), (5, 6)] {
        let batch = rows_batch(&[(a, a * 10), (b, b * 10)]);
        inline_append(
            &pool,
            &base,
            &cols(),
            &batch,
            lin("compact-changelog-e2e"),
            None,
            None,
        )
        .await
        .expect("inline append");
        flush_table(&catalog, &pool, &base, RunId(uuid::Uuid::new_v4()))
            .await
            .expect("flush");
    }

    Seeded {
        wh,
        eng,
        catalog,
        ice,
        changelog,
    }
}

fn make_compact_job(schema: &str, name: &str) -> Job {
    Job {
        id: JobId(uuid::Uuid::new_v4()),
        kind: COMPACT_JOB_KIND.to_string(),
        payload: serde_json::to_value(CompactJob {
            schema: schema.into(),
            name: name.into(),
        })
        .expect("compact job payload"),
        attempts: 0,
        run_at: time::OffsetDateTime::now_utc(),
    }
}

async fn build_ctx(eng: &EngineGuard, wh_str: &str) -> (CompactCtx, GrpcQueueClient) {
    let mut env_map = std::collections::HashMap::new();
    env_map.insert("LOOM_WAREHOUSE_URI".to_string(), format!("file://{wh_str}"));
    let store_cfg = ObjectStoreConfig::parse_from_env(&env_map).expect("store config");
    let write = Arc::new(build_write_store(&store_cfg).expect("write store"));

    let control = GrpcQueueClient::connect(&eng.sock)
        .await
        .expect("connect control");
    let feed_client = control.clone();
    let flight = FlightTableClient::connect(&eng.sock)
        .await
        .expect("connect flight");

    let ctx = CompactCtx {
        control,
        flight,
        write,
        threshold_bytes: 10 * 1024 * 1024,
        write_cfg: datafusion_io::WriteConfig::default(),
        worker_tuning: loom_config::WorkerTuning::default(),
    };
    (ctx, feed_client)
}

// ---- readback helpers ---------------------------------------------------------

/// Every live file's path at `at`.
async fn live_paths(ice: &IcebergCatalog, t: &TableRef, at: SnapshotId) -> Vec<String> {
    let files = ice.files(t, at, PageReq::unbounded()).await.expect("files");
    files.items.into_iter().map(|f| f.path).collect()
}

/// The distinct `loom_bucket` values carried by one file's rows.
async fn file_buckets(catalog: &SqlCatalog, t: &TableRef, path: &str) -> BTreeSet<i32> {
    let (_schema, batches) = read_files_as_batches(catalog, t, &[path.to_string()])
        .await
        .expect("read file");
    let mut out = BTreeSet::new();
    for b in &batches {
        let idx = b.schema().index_of("loom_bucket").expect("bucket col");
        let col = b
            .column(idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .expect("loom_bucket is Int32");
        for i in 0..col.len() {
            if !col.is_null(i) {
                out.insert(col.value(i));
            }
        }
    }
    out
}

/// `(loom_change_kind, id, val, loom_bucket, loom_offset)` for every live row of
/// `t` at `at`, read back through the real Parquet files.
async fn changelog_rows(
    catalog: &SqlCatalog,
    ice: &IcebergCatalog,
    t: &TableRef,
    at: SnapshotId,
) -> Vec<(String, i64, i64, i32, i64)> {
    let paths = live_paths(ice, t, at).await;
    let (_schema, batches) = read_files_as_batches(catalog, t, &paths)
        .await
        .expect("read changelog batches");
    let mut out = Vec::new();
    for b in &batches {
        let kind_idx = b.schema().index_of("loom_change_kind").expect("kind col");
        let id_idx = b.schema().index_of("id").expect("id col");
        let val_idx = b.schema().index_of("val").expect("val col");
        let bucket_idx = b.schema().index_of("loom_bucket").expect("bucket col");
        let offset_idx = b.schema().index_of("loom_offset").expect("offset col");
        let kinds = b
            .column(kind_idx)
            .as_any()
            .downcast_ref::<StringArray>()
            .expect("loom_change_kind is Utf8");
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
                kinds.value(i).to_string(),
                ids.value(i),
                vals.value(i),
                buckets.value(i),
                offsets.value(i),
            ));
        }
    }
    out
}

// ---- tests ----------------------------------------------------------------

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changelog_small_files_coalesce_one_file_per_bucket() {
    let fx = PgFixture::shared();
    let s = seed(fx).await;

    let before = s
        .ice
        .current_snapshot(&s.changelog)
        .await
        .expect("snapshot before");
    let before_paths = live_paths(&s.ice, &s.changelog, before.id).await;
    assert_eq!(
        before_paths.len(),
        3,
        "fixture is vacuous: expected 3 pre-compaction changelog files, got {}",
        before_paths.len()
    );

    let before_rows = changelog_rows(&s.catalog, &s.ice, &s.changelog, before.id).await;
    let input_buckets: BTreeSet<i32> = before_rows.iter().map(|r| r.3).collect();
    assert!(
        input_buckets.len() >= 2,
        "fixture is vacuous: expected >= 2 distinct buckets across the pre-compaction \
         rows, got {input_buckets:?}"
    );

    let mut saw_multi_bucket_file = false;
    for p in &before_paths {
        if file_buckets(&s.catalog, &s.changelog, p).await.len() >= 2 {
            saw_multi_bucket_file = true;
            break;
        }
    }
    assert!(
        saw_multi_bucket_file,
        "fixture is vacuous: expected at least one pre-compaction input file to carry \
         two buckets"
    );

    let wh_str = s.wh.path().display().to_string();
    let (ctx, _feed_client) = build_ctx(&s.eng, &wh_str).await;

    handle_compact(&ctx, make_compact_job("main", "widget__changelog"))
        .await
        .expect("compact");

    let head = s
        .ice
        .current_snapshot(&s.changelog)
        .await
        .expect("snapshot after");
    let after_paths = live_paths(&s.ice, &s.changelog, head.id).await;

    // (c) single-bucket outputs, asserted BEFORE (a) so a sabotage that falls back
    // to one undivided write fails here, naming the actual defect.
    let mut observed_buckets: BTreeSet<i32> = BTreeSet::new();
    for p in &after_paths {
        let fb = file_buckets(&s.catalog, &s.changelog, p).await;
        assert_eq!(
            fb.len(),
            1,
            "output file {p} must carry exactly one bucket, got {fb:?}"
        );
        observed_buckets.extend(fb);
    }
    assert_eq!(
        observed_buckets, input_buckets,
        "the union of per-output-file buckets must equal the input bucket set"
    );

    // (a) one file per bucket, derived from the discovered precondition set — NOT
    // the literal 2 — since per-bucket grouping makes the output count equal the
    // distinct bucket count, independent of the input file count.
    assert_eq!(
        after_paths.len(),
        input_buckets.len(),
        "output file count must equal the distinct input bucket count"
    );
    assert_eq!(
        after_paths.len(),
        2,
        "this fixture's expected value: 2 buckets over ids 1-6 at bucket_count=2"
    );

    // (b) row identity: value-identity as a sorted multiset of
    // (change_kind, id, val, bucket, offset) — NOT byte-identical files, since a
    // rewrite can and does reorder rows across files.
    let mut before_sorted = before_rows.clone();
    before_sorted.sort();
    let mut after_rows = changelog_rows(&s.catalog, &s.ice, &s.changelog, head.id).await;
    after_rows.sort();
    assert_eq!(
        before_sorted, after_rows,
        "the rewrite must preserve the row set as a sorted multiset of \
         (change_kind, id, val, bucket, offset)"
    );

    // Time travel: the pre-compaction snapshot still lists the three originals.
    let files_then = live_paths(&s.ice, &s.changelog, before.id).await;
    assert_eq!(
        files_then.len(),
        3,
        "prior snapshot must retain the original three files (time travel)"
    );

    // Shape stability (not a no-op): both outputs are small, so a second
    // handle_compact actually runs and advances the snapshot — asserted FIRST, since
    // without it the three shape assertions below would be trivially satisfied by an
    // early return.
    handle_compact(&ctx, make_compact_job("main", "widget__changelog"))
        .await
        .expect("second compact");
    let head2 = s
        .ice
        .current_snapshot(&s.changelog)
        .await
        .expect("snapshot after second compact");
    assert_ne!(head2.id, head.id, "the second run actually committed");

    let after2_paths = live_paths(&s.ice, &s.changelog, head2.id).await;
    assert_eq!(
        after2_paths.len(),
        input_buckets.len(),
        "second run still produces one file per bucket"
    );
    for p in &after2_paths {
        let fb = file_buckets(&s.catalog, &s.changelog, p).await;
        assert_eq!(
            fb.len(),
            1,
            "second run's output file {p} must still carry exactly one bucket, got {fb:?}"
        );
    }
    let mut after2_rows = changelog_rows(&s.catalog, &s.ice, &s.changelog, head2.id).await;
    after2_rows.sort();
    assert_eq!(
        before_sorted, after2_rows,
        "second run still preserves the row set"
    );
}

/// GUARD, not a prover (see the module doc comment): stays green under an
/// undivided single-file coalesce, since the feed's ordered read does not care
/// how many physical files back a bucket. Its value is catching a read regression
/// on the rewritten files.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changelog_feed_cursor_spans_compaction() {
    let fx = PgFixture::shared();
    let s = seed(fx).await;

    let before = s
        .ice
        .current_snapshot(&s.changelog)
        .await
        .expect("snapshot before");
    let before_rows = changelog_rows(&s.catalog, &s.ice, &s.changelog, before.id).await;
    let buckets: BTreeSet<i32> = before_rows.iter().map(|r| r.3).collect();
    assert!(
        buckets.len() >= 2,
        "fixture is vacuous: expected >= 2 distinct buckets, got {buckets:?}"
    );

    let wh_str = s.wh.path().display().to_string();
    let (ctx, feed_client) = build_ctx(&s.eng, &wh_str).await;

    let positions: BTreeMap<i32, i64> = buckets.iter().map(|b| (*b, 0)).collect();

    let full = feed_client
        .changelog_feed(
            "main".to_string(),
            "widget".to_string(),
            &positions,
            100,
            &WirePolicy::default(),
        )
        .await
        .expect("full feed");
    assert_eq!(
        full.events.len(),
        6,
        "fixture is vacuous: expected all 6 flushed rows on the full feed \
         (the land_cdc declare row went to base Parquet, never the changelog), got {}",
        full.events.len()
    );

    let page = feed_client
        .changelog_feed(
            "main".to_string(),
            "widget".to_string(),
            &positions,
            2,
            &WirePolicy::default(),
        )
        .await
        .expect("short page");
    assert_eq!(
        page.events.len(),
        2,
        "short page returns exactly limit events"
    );

    handle_compact(&ctx, make_compact_job("main", "widget__changelog"))
        .await
        .expect("compact");

    let rest = feed_client
        .changelog_feed(
            "main".to_string(),
            "widget".to_string(),
            &page.next,
            100,
            &WirePolicy::default(),
        )
        .await
        .expect("resumed feed after compaction");
    assert!(
        !rest.events.is_empty(),
        "resuming past the first page after compaction must still see the remaining rows"
    );

    let combined: Vec<(i32, i64, String)> = page
        .events
        .iter()
        .chain(rest.events.iter())
        .map(|e| (e.bucket, e.offset, e.change_kind.clone()))
        .collect();
    let full_projected: Vec<(i32, i64, String)> = full
        .events
        .iter()
        .map(|e| (e.bucket, e.offset, e.change_kind.clone()))
        .collect();
    // The ordered compare is sound: the feed sorts by (loom_bucket, loom_offset), so
    // a limit-2 page is a genuine prefix in that order, and `next` excludes exactly
    // that prefix per bucket — concatenation reproduces the total order without
    // needing a sort here.
    assert_eq!(
        combined, full_projected,
        "page ++ rest, projected to (bucket, offset, change_kind), must equal the full \
         feed in order"
    );
}
