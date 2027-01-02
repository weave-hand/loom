//! Event-driven compaction auto-trigger (`iceberg_compact::maybe_enqueue_compact`,
//! wired at the tail of `SqlCatalog::write_mirror`): landing small files past a
//! configured threshold enqueues exactly one deduped `compact_table` job, with no
//! operator POST involved. Mirrors `tests/inline_flush_trigger.rs`'s trigger shape
//! and `worker/tests/compact_e2e.rs`'s land-small-Parquet-files setup.
//! loom_fixture_test (Postgres).

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use control_plane_core::{
    COMPACT_JOB_KIND, CompactJob, DataFile, DatasetId, EventType, FileFormat, LineageEvent, RunId,
    StreamTables, TableControlPlane, TableRef,
};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_compact::{CompactTriggerCfg, compact_table};
use control_plane_postgres::iceberg_control_plane::IcebergControlPlane;
use control_plane_postgres::iceberg_inline::set_has_shadow;
use control_plane_postgres::iceberg_landing::{CdcDecl, InlineLimits, land, land_cdc};
use control_plane_postgres::iceberg_mirror::{ensure_table, live_table_id, next_snapshot};
use control_plane_postgres::iceberg_sql_catalog::{CommitExtras, SqlCatalog};
use control_plane_postgres::iceberg_writer::append_batches_with_extras;
use iceberg::{Catalog as IceCatalog, NamespaceIdent, TableIdent};
use loom_test_seed::local_sql_catalog;

fn columns() -> Vec<control_plane_core::ColumnSpec> {
    vec![control_plane_core::ColumnSpec {
        name: "id".into(),
        ty: "long".into(),
        nullable: false,
    }]
}

/// A schema + single-row batch (`id: long`) — `land` now takes pre-decoded
/// batches, so build these directly rather than round-tripping through an
/// Arrow IPC encode/decode. One land call per file with `inline_byte_limit: 0`
/// forces the Parquet branch, so each land emits one small file.
fn ipc_body(id: i64) -> (Arc<Schema>, Vec<RecordBatch>) {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    let batch = RecordBatch::try_new(schema.clone(), vec![Arc::new(Int64Array::from(vec![id]))])
        .expect("batch");
    (schema, vec![batch])
}

/// A two-column `(id long, val long)` spec for landing directly against a CDC
/// BASE table (not its changelog) — a declared CDC base's schema is the same
/// shape the caller declares, so a plain single-column spec works just as well
/// here, but the second column makes each row distinguishable in case a future
/// reader wants to inspect content rather than just file count.
fn cdc_cols() -> Vec<control_plane_core::ColumnSpec> {
    vec![
        control_plane_core::ColumnSpec {
            name: "id".into(),
            ty: "long".into(),
            nullable: false,
        },
        control_plane_core::ColumnSpec {
            name: "val".into(),
            ty: "long".into(),
            nullable: false,
        },
    ]
}

/// A schema + single-row batch matching [`cdc_cols`] (`id: long, val: long`).
fn cdc_body(id: i64, val: i64) -> (Arc<Schema>, Vec<RecordBatch>) {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let batch = RecordBatch::try_new(
        schema.clone(),
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(Int64Array::from(vec![val])),
        ],
    )
    .expect("batch");
    (schema, vec![batch])
}

fn lineage(run: RunId, table: &TableRef) -> LineageEvent {
    LineageEvent {
        run_id: run,
        event_type: EventType::Complete,
        event_time: time::OffsetDateTime::now_utc(),
        inputs: vec![],
        outputs: vec![DatasetId::from(table).dataset_ref()],
        payload: serde_json::json!({ "source": "compact-trigger-test" }),
    }
}

fn small_limits() -> InlineLimits {
    InlineLimits {
        inline_byte_limit: 0,           // always write real Parquet
        flush_byte_threshold: i64::MAX, // no flush auto-enqueue
    }
}

async fn available_jobs(pool: &sqlx::PgPool) -> i64 {
    sqlx::query_scalar::<_, i64>(
        "select count(*) from queue.jobs where kind = $1 and state = 'available'",
    )
    .bind(COMPACT_JOB_KIND)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Land `n` one-row Parquet files against `table` through `catalog`.
async fn land_n_small(
    pool: &sqlx::PgPool,
    catalog: &control_plane_postgres::iceberg_sql_catalog::SqlCatalog,
    table: &TableRef,
    n: i64,
) {
    for id in 0..n {
        let (schema, batches) = ipc_body(id);
        land(
            pool,
            catalog,
            table,
            &columns(),
            schema,
            batches,
            small_limits(),
            lineage(RunId(uuid::Uuid::new_v4()), table),
            None,
        )
        .await
        .expect("land");
    }
}

/// Count the `available` `compact_table` jobs whose payload names exactly
/// `table` — `available_jobs` above counts the whole queue, which cannot tell a
/// skipped table apart from a sibling table's enqueue when one test seeds both.
async fn jobs_for(pool: &sqlx::PgPool, table: &TableRef) -> i64 {
    let payload = serde_json::to_value(CompactJob {
        schema: table.schema.clone(),
        name: table.name.clone(),
    })
    .unwrap();
    sqlx::query_scalar::<_, i64>(
        "select count(*) from queue.jobs \
         where kind = $1 and state = 'available' and payload = $2",
    )
    .bind(COMPACT_JOB_KIND)
    .bind(payload)
    .fetch_one(pool)
    .await
    .unwrap()
}

/// Append `n` one-row Parquet files onto an ALREADY-CREATED `table` via
/// [`append_batches_with_extras`] — the writer primitive
/// `iceberg_landing::append_parquet_snapshot` (and hence `land`) uses internally,
/// minus `land_parquet`'s `pg_refuse_stream_target` gate.
///
/// Why this exists: `land` now REFUSES a direct batch write addressed at a CDC
/// table's `<base>__changelog` (#624), so the changelog-skip test below can no
/// longer seed its subject through `land_n_small`. This helper writes the same
/// bytes one layer down while still committing through
/// `SqlCatalog::do_update_table` — i.e. through `commit_mirror_in_tx`, whose tail
/// is one of the only two places `maybe_enqueue_compact` is evaluated (the other
/// is `IcebergControlPlane`'s transform-commit seam, covered by
/// `transform_commit_triggers`). A mirror-only seed (`register_files` on a bare
/// tx) would bypass both and make the skip assertion vacuous.
///
/// The table is RELOADED per append so each `fast_append` starts from the current
/// pointer instead of burning a commit-conflict retry/backoff.
async fn append_n_small(catalog: &SqlCatalog, table: &TableRef, n: i64) {
    let ident = TableIdent::new(
        NamespaceIdent::new(table.schema.clone()),
        table.name.clone(),
    );
    for id in 0..n {
        let ice = catalog.load_table(&ident).await.expect("load_table");
        let arrow = Arc::new(
            iceberg::arrow::schema_to_arrow_schema(ice.metadata().current_schema())
                .expect("arrow schema"),
        );
        let batch =
            RecordBatch::try_new(arrow, vec![Arc::new(Int64Array::from(vec![id]))]).expect("batch");
        append_batches_with_extras(catalog, &ice, vec![batch], CommitExtras::default())
            .await
            .expect("append_batches_with_extras");
    }
}

/// Land one small Parquet file against `table`, declaring it a log stream of
/// `buckets` buckets at GENESIS — `buckets` rides this, the table's FIRST land
/// call (see `land`'s `stream_buckets` doc: it declares on first write).
/// Declaring at genesis, before any data ever lands, is legal both before and
/// after the not-over-existing-data stream/CDC declare guard (#625).
async fn land_genesis_stream(
    pool: &sqlx::PgPool,
    catalog: &control_plane_postgres::iceberg_sql_catalog::SqlCatalog,
    table: &TableRef,
    buckets: i32,
) {
    let (schema, batches) = ipc_body(0);
    land(
        pool,
        catalog,
        table,
        &columns(),
        schema,
        batches,
        small_limits(),
        lineage(RunId(uuid::Uuid::new_v4()), table),
        Some(buckets),
    )
    .await
    .expect("land");
}

/// A hand-built loom `DataFile` well under the trigger cfg's 1 MiB cutoff —
/// the register path is mirror-only, so the file need not physically exist.
fn small_data_file(path: &str) -> DataFile {
    DataFile {
        path: path.into(),
        path_is_relative: true,
        file_format: FileFormat::Parquet,
        record_count: 1,
        file_size_bytes: 10,
        column_stats: vec![],
        parquet_footer_size: None,
    }
}

fn trigger_cfg() -> CompactTriggerCfg {
    CompactTriggerCfg {
        small_file_bytes: 1 << 20, // 1 MiB — the test's tiny files all qualify
        min_small_files: 3,        // N = 3 keeps the test fast
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn below_threshold_enqueues_nothing() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    land_n_small(&pool, &catalog, &table, 2).await;
    assert_eq!(available_jobs(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn crossing_enqueues_exactly_one() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    land_n_small(&pool, &catalog, &table, 3).await;
    assert_eq!(available_jobs(&pool).await, 1);

    let payload: serde_json::Value = sqlx::query_scalar(
        "select payload from queue.jobs where kind = $1 and state = 'available'",
    )
    .bind(COMPACT_JOB_KIND)
    .fetch_one(&pool)
    .await
    .unwrap();
    let want = serde_json::to_value(CompactJob {
        schema: table.schema.clone(),
        name: table.name.clone(),
    })
    .unwrap();
    assert_eq!(
        payload, want,
        "dedup-coherent with the operator endpoint's payload shape"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn dedup_holds_past_threshold() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    land_n_small(&pool, &catalog, &table, 5).await;
    assert_eq!(available_jobs(&pool).await, 1, "debounced");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn large_files_do_not_count() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(CompactTriggerCfg {
            small_file_bytes: 1, // nothing qualifies
            min_small_files: 3,
        });
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    land_n_small(&pool, &catalog, &table, 5).await;
    assert_eq!(available_jobs(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn compact_commit_does_not_retrigger() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    land_n_small(&pool, &catalog, &table, 3).await;
    assert_eq!(
        available_jobs(&pool).await,
        1,
        "job present before compaction"
    );

    // Make the test genuinely DISCRIMINATING. Two masking effects would let a
    // wrongly-wired trigger (one that reached the compact commit path) pass
    // undetected, so neutralize both:
    //   1. Delete the pre-existing `available` job (as the worker would on
    //      dequeue) — otherwise pg_insert_if_absent's (kind, payload) dedup
    //      would silently absorb any spurious re-enqueue and the count would
    //      still read 1.
    //   2. Have the compaction leave >= min_small_files (3) LIVE small files —
    //      expire the 3 smalls and register 3 small replacements (each < the
    //      1 MiB cutoff). Artificial for a real compaction, but it constructs
    //      the exact count condition under which a wrongly-wired trigger WOULD
    //      fire. Correct behavior: the compact path bypasses write_mirror
    //      structurally, so it enqueues nothing regardless of count → 0.
    let small_paths: Vec<String> = sqlx::query_scalar(
        "select path from iceberg_mirror.data_file d \
         join iceberg_mirror.\"table\" t on t.table_id = d.table_id \
         where t.table_namespace = $1 and t.table_name = $2 \
           and d.end_snapshot is null",
    )
    .bind(&table.schema)
    .bind(&table.name)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        small_paths.len(),
        3,
        "three live small files before compaction"
    );

    // (1) Remove the land's job, mirroring the worker having dequeued it — so
    // dedup can no longer mask a spurious re-enqueue from the compact commit.
    sqlx::query("delete from queue.jobs where kind = $1 and state = 'available'")
        .bind(COMPACT_JOB_KIND)
        .execute(&pool)
        .await
        .unwrap();
    assert_eq!(
        available_jobs(&pool).await,
        0,
        "job cleared before compaction"
    );

    // (2) Register 3 small replacements (each 3 bytes < the 1 MiB cutoff), so
    // the post-commit live small-file count (3) is >= min_small_files — the
    // count condition a wrongly-wired trigger would fire on.
    let replacements: Vec<DataFile> = (0..3)
        .map(|i| DataFile {
            path: format!("{}/wh/t/compact-1/part-{i}.parquet", wh.path().display()),
            path_is_relative: false,
            file_format: FileFormat::Parquet,
            record_count: 1,
            file_size_bytes: 3, // < 1 MiB cutoff — still "small"
            column_stats: vec![],
            parquet_footer_size: None,
        })
        .collect();
    compact_table(&pool, &table, &small_paths, &replacements)
        .await
        .expect("compact")
        .expect("snapshot");

    // Correct: compact_table commits through register_files(WriteMode::Compact),
    // never write_mirror, so the trigger cannot fire from its own commit — even
    // with dedup neutralized AND the live small count back at/above threshold.
    // A regression wiring the trigger into the compact path would read 1 here.
    assert_eq!(
        available_jobs(&pool).await,
        0,
        "compaction's own commit does not re-trigger"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn disabled_catalog_enqueues_nothing() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    // No with_compact_trigger call: the default-off regression pin.
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string()).await;
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    land_n_small(&pool, &catalog, &table, 5).await;
    assert_eq!(available_jobs(&pool).await, 0);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn stream_table_skips() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    // Declare the table a stream at GENESIS — `buckets=4` rides the FIRST land,
    // before any data has landed — then keep landing to cross the threshold.
    land_genesis_stream(&pool, &catalog, &table, 4).await;
    land_n_small(&pool, &catalog, &table, 2).await;
    assert_eq!(
        available_jobs(&pool).await,
        0,
        "declared stream tables skip"
    );
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shadow_flagged_table_skips() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    land_n_small(&pool, &catalog, &table, 1).await;
    let mut conn = pool.acquire().await.expect("acquire");
    let tid = live_table_id(&mut conn, &table.schema, &table.name)
        .await
        .expect("live_table_id")
        .expect("table has a live row");
    set_has_shadow(&mut conn, tid)
        .await
        .expect("set_has_shadow");
    drop(conn);

    land_n_small(&pool, &catalog, &table, 2).await;
    assert_eq!(available_jobs(&pool).await, 0, "shadow-flagged tables skip");
}

/// #480: a table a CDC base's `changelog_table_id` points at is now ELIGIBLE for
/// the auto-trigger — `maybe_enqueue_compact`'s predicate dropped its
/// `s.changelog_table_id = $1` disjunct (the worker's compaction now coalesces
/// per-`loom_bucket` file sets, so a changelog's own small files are safe to
/// compact the same as any other table's).
///
/// The subject's files can no longer be seeded with `land_n_small`: since #624 a
/// direct batch `land` addressed at a CDC table's changelog is REFUSED
/// (`pg_refuse_stream_target`), and the legitimate changelog writer
/// (`iceberg_flush::flush_locked_cdc`) commits through `append_batches_on_tx`,
/// never through `land_parquet`. So the threshold-crossing write goes through
/// [`append_n_small`], one layer below the refusal but still through the same
/// `do_update_table` commit tail — the trigger IS evaluated.
///
/// The positive control (`wh.plain`, seeded by the identical two calls —
/// `land_n_small(2)` then `append_n_small(1)`) stays, but its purpose inverts:
/// it no longer guards vacuity of a `== 0` assertion on the subject. With both
/// tables now asserted `== 1`, the control instead guards the REVERSE failure
/// mode — a predicate bug broad enough to enqueue for every table regardless of
/// identity — by pinning that the subject's own job doesn't silently absorb or
/// duplicate the control's.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changelog_table_now_eligible() {
    let fx = PgFixture::shared();
    let (cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let base = TableRef {
        schema: "wh".into(),
        name: "base".into(),
    };
    let changelog = TableRef {
        schema: "wh".into(),
        name: "base__changelog".into(),
    };
    // The positive control: an ordinary table, in no way stream/CDC/shadow
    // related, driven through the identical seed mechanism.
    let plain = TableRef {
        schema: "wh".into(),
        name: "plain".into(),
    };

    // `base` must be declared CDC at GENESIS — before any data lands on it.
    // Mirrors `stream_cdc_dual_flush.rs`: an explicit tx for `ensure_table`
    // (its savepoint retry needs one) to get the empty mirror row + tid,
    // commit, THEN declare_cdc. `set_changelog_table_id` UPDATEs an existing
    // stream.stream_table row, so this declare is required regardless — base
    // never needs any landed data of its own for this test.
    let mut tx = pool.begin().await.expect("begin");
    let at0 = next_snapshot(&mut tx, None).await.expect("next_snapshot");
    let base_tid = ensure_table(&mut tx, &base.schema, &base.name, at0)
        .await
        .expect("ensure_table");
    tx.commit().await.expect("commit");
    cp.declare_cdc(base_tid, 1, "id", control_plane_core::MergeEngine::LastRow)
        .await
        .expect("declare_cdc");

    // Seed BOTH tables to 2 live small files — one under N=3, so nothing has
    // fired yet. The changelog land is still legal here: `changelog_table_id` is
    // NULL until the call below, so `pg_refuse_stream_target` has nothing to
    // match. These lands also CREATE each Iceberg table, which `append_n_small`
    // then loads.
    land_n_small(&pool, &catalog, &changelog, 2).await;
    land_n_small(&pool, &catalog, &plain, 2).await;
    assert_eq!(
        available_jobs(&pool).await,
        0,
        "both tables below threshold before the pointer is set"
    );

    // Point `base`'s stream_table row at `changelog`: from here the changelog is
    // a refused landing target, and the trigger must skip it.
    let mut conn = pool.acquire().await.expect("acquire");
    let changelog_tid = live_table_id(&mut conn, &changelog.schema, &changelog.name)
        .await
        .expect("live_table_id")
        .expect("changelog has a live row");
    drop(conn);
    cp.set_changelog_table_id(base_tid, changelog_tid)
        .await
        .expect("set_changelog_table_id");

    // The threshold-crossing write (2 -> 3 live small files), same mechanism on
    // both tables, AFTER the pointer is set.
    append_n_small(&catalog, &changelog, 1).await;
    append_n_small(&catalog, &plain, 1).await;

    assert_eq!(
        jobs_for(&pool, &changelog).await,
        1,
        "a changelog crossing the small-file threshold now enqueues"
    );
    assert_eq!(
        jobs_for(&pool, &plain).await,
        1,
        "positive control unchanged"
    );
    assert_eq!(
        available_jobs(&pool).await,
        2,
        "one job per table, queue-wide"
    );
}

/// A CDC BASE table itself — not its changelog — must still skip, even past
/// #480: it is still a row in `stream.stream_table` keyed by its OWN
/// `table_id` (`s.table_id = $1`), which the predicate never stopped checking;
/// only the `s.changelog_table_id = $1` disjunct (the changelog TARGET arm)
/// was dropped. `stream_table_skips` (above) already pins this for a declared
/// LOG stream; this test pins the same for a declared CDC base specifically,
/// since a CDC base's `stream_table` row additionally carries a
/// `changelog_table_id`, which is the exact column this task's predicate
/// change touches.
///
/// Seeding can't use `land_n_small`/`append_n_small` the way the changelog
/// tests do: those exist to route around `pg_refuse_stream_target`, which
/// refuses a `land_parquet` addressed at a declared changelog TARGET, not at a
/// CDC base itself. The base is a legal `land`/`land_cdc` target throughout —
/// `land` is how a CDC base is written in production — so this test declares
/// CDC at genesis through `land_cdc`'s own `cdc` param (precedent:
/// `stream_cdc_bucket_parquet.rs`'s `one_identity_gets_the_same_bucket_*`
/// case, which also lands straight onto a declared CDC base), then keeps
/// landing through the ordinary `land` entry point. Both calls route through
/// `land_parquet_stream` (never the batch `land_parquet` arm
/// `pg_refuse_stream_target` guards), so the trigger IS evaluated on the
/// base's own commit tail each time.
///
/// This is a regression pin, not a prover: it is GREEN BEFORE AND AFTER
/// #480's predicate change, since the base's own `table_id` disjunct was
/// never touched by that change.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn cdc_base_still_skips() {
    let fx = PgFixture::shared();
    let (_cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let base = TableRef {
        schema: "wh".into(),
        name: "cdcbase".into(),
    };
    // Positive control: an ordinary table seeded past the same threshold, so a
    // seeding regression (e.g. the base's lands silently failing to commit)
    // cannot make the `== 0` assertion below self-satisfying.
    let plain = TableRef {
        schema: "wh".into(),
        name: "plain".into(),
    };

    // Declare CDC AT GENESIS through `land_cdc`'s own `cdc` param — the base's
    // FIRST write, before any data has landed. This is the one land call that
    // carries the declaration; it also produces the base's first small file.
    let (schema, batches) = cdc_body(0, 0);
    land_cdc(
        &pool,
        &catalog,
        &base,
        &cdc_cols(),
        schema,
        batches,
        small_limits(),
        lineage(RunId(uuid::Uuid::new_v4()), &base),
        None,
        Some(CdcDecl {
            buckets: 2,
            bucket_key: "id".into(),
            merge_engine: control_plane_core::MergeEngine::LastRow,
        }),
        &[],
    )
    .await
    .expect("land_cdc genesis declare");

    // Three more ordinary `land` calls: 1 (genesis) + 3 = 4 live small files,
    // which EXCEEDS `trigger_cfg()`'s `min_small_files: 3`.
    for id in 1..4 {
        let (schema, batches) = cdc_body(id, id);
        land(
            &pool,
            &catalog,
            &base,
            &cdc_cols(),
            schema,
            batches,
            small_limits(),
            lineage(RunId(uuid::Uuid::new_v4()), &base),
            None,
        )
        .await
        .expect("land");
    }

    land_n_small(&pool, &catalog, &plain, 3).await;

    assert_eq!(
        jobs_for(&pool, &plain).await,
        1,
        "positive control: an ordinary table past the threshold DOES enqueue"
    );
    assert_eq!(
        jobs_for(&pool, &base).await,
        0,
        "a CDC base's own stream_table row (table_id = $1) still skips it, \
         independent of the dropped changelog_table_id disjunct"
    );
}

/// Defensive pin, not a reachable state: no production write path sets
/// `has_shadow` on a CDC changelog table today — a changelog's own
/// consolidation/flush owns that data, and shadow-flagging exists for
/// compaction's own rewrite-in-place bookkeeping on ordinary tables. This test
/// is a regression pin on the `has_shadow` clause surviving the predicate
/// split, NOT a prover that the predicate exercises `has_shadow`
/// specifically for a changelog: it is GREEN BEFORE AND AFTER #480's change,
/// and before the change it passes for the WRONG REASON — the old
/// `s.changelog_table_id = $1` disjunct already matched the changelog, so
/// `has_shadow` was never the deciding clause. The only proof this clause
/// actually survives the split is deleting it by hand and watching BOTH this
/// test and the untouched `shadow_flagged_table_skips` go red, which is how
/// this test was verified (not re-checked by CI on every run).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn shadow_flagged_changelog_still_skips() {
    let fx = PgFixture::shared();
    let (cp, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let base = TableRef {
        schema: "wh".into(),
        name: "base".into(),
    };
    let changelog = TableRef {
        schema: "wh".into(),
        name: "base__changelog".into(),
    };

    let mut tx = pool.begin().await.expect("begin");
    let at0 = next_snapshot(&mut tx, None).await.expect("next_snapshot");
    let base_tid = ensure_table(&mut tx, &base.schema, &base.name, at0)
        .await
        .expect("ensure_table");
    tx.commit().await.expect("commit");
    cp.declare_cdc(base_tid, 1, "id", control_plane_core::MergeEngine::LastRow)
        .await
        .expect("declare_cdc");

    land_n_small(&pool, &catalog, &changelog, 2).await;

    let mut conn = pool.acquire().await.expect("acquire");
    let changelog_tid = live_table_id(&mut conn, &changelog.schema, &changelog.name)
        .await
        .expect("live_table_id")
        .expect("changelog has a live row");
    drop(conn);
    cp.set_changelog_table_id(base_tid, changelog_tid)
        .await
        .expect("set_changelog_table_id");

    let mut conn = pool.acquire().await.expect("acquire");
    set_has_shadow(&mut conn, changelog_tid)
        .await
        .expect("set_has_shadow");
    drop(conn);

    // The threshold-crossing write (2 -> 3 live small files) AFTER both the
    // pointer and the shadow flag are set.
    append_n_small(&catalog, &changelog, 1).await;

    assert_eq!(
        jobs_for(&pool, &changelog).await,
        0,
        "a shadow-flagged changelog still skips (defensive pin, not reachable \
         through any production write path today — see doc comment)"
    );
}

/// `IcebergTx::commit` (the transform-worker commit seam) evaluates the same
/// trigger for every table in its `written` set: a single `append_files` call
/// registering 3 sub-cutoff files at one snapshot crosses the threshold and
/// enqueues exactly one job.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transform_commit_triggers() {
    let fx = PgFixture::shared();
    let (pg, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    let cp = IcebergControlPlane::new(pg, catalog);
    let mut tx = cp.begin_table().await.expect("begin_table");
    tx.create_table(&table, &columns())
        .await
        .expect("create_table");
    tx.append_files(
        &table,
        &[
            small_data_file("a.parquet"),
            small_data_file("b.parquet"),
            small_data_file("c.parquet"),
        ],
    )
    .await
    .expect("append_files");
    tx.commit().await.expect("commit").expect("snapshot");

    assert_eq!(
        available_jobs(&pool).await,
        1,
        "transform commit crossing the threshold triggers"
    );
}

/// `IcebergTx::compact_files` stages into `staged_compacts`, which is
/// structurally excluded from `written` — so its own commit must never
/// re-trigger, even when the coalesced replacements themselves are small and
/// at/above `min_small_files` (the exact count condition a wrongly-wired
/// trigger would fire on).
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn transform_compact_files_does_not_trigger() {
    let fx = PgFixture::shared();
    let (pg, db) = fx.fresh_db().await;
    let wh = tempfile::tempdir().expect("wh");
    let catalog = local_sql_catalog(fx.pg_dsn(&db), &wh.path().display().to_string())
        .await
        .with_compact_trigger(trigger_cfg());
    let pool = fx.pool_for(&db).await;
    let table = TableRef {
        schema: "wh".into(),
        name: "t".into(),
    };

    // Seed 2 live small files below N=3 via the additive land path (does not
    // itself trigger).
    land_n_small(&pool, &catalog, &table, 2).await;
    assert_eq!(
        available_jobs(&pool).await,
        0,
        "below threshold before compaction"
    );

    let small_paths: Vec<String> = sqlx::query_scalar(
        "select path from iceberg_mirror.data_file d \
         join iceberg_mirror.\"table\" t on t.table_id = d.table_id \
         where t.table_namespace = $1 and t.table_name = $2 \
           and d.end_snapshot is null",
    )
    .bind(&table.schema)
    .bind(&table.name)
    .fetch_all(&pool)
    .await
    .unwrap();
    assert_eq!(
        small_paths.len(),
        2,
        "two live small files before compaction"
    );

    // Discriminating: 3 coalesced replacement files (each below the cutoff),
    // so the post-commit live small-file count (3) is >= min_small_files —
    // the count condition a wrongly-wired trigger would fire on.
    let replacements: Vec<DataFile> = (0..3)
        .map(|i| DataFile {
            path: format!("{}/wh/t/compact-1/part-{i}.parquet", wh.path().display()),
            path_is_relative: false,
            file_format: FileFormat::Parquet,
            record_count: 1,
            file_size_bytes: 3,
            column_stats: vec![],
            parquet_footer_size: None,
        })
        .collect();

    let cp = IcebergControlPlane::new(pg, catalog);
    let mut tx = cp.begin_table().await.expect("begin_table");
    tx.compact_files(&table, &small_paths, &replacements)
        .await
        .expect("compact_files");
    tx.commit().await.expect("commit").expect("snapshot");

    assert_eq!(
        available_jobs(&pool).await,
        0,
        "IcebergTx::compact_files commit does not re-trigger"
    );
}
