//! The Parquet write must agree with the physical schema it loaded.
//!
//! `ensure_iceberg_table` is create-if-absent and no-ops on an existing table, so a table
//! whose physical schema disagrees with this write's framing decision is silently accepted.
//! `coerce_batch_to_ice` then iterates the ICEBERG field list, so the disagreement is not
//! caught: too few fields silently DROPS the stamped framing columns (unframed rows in a
//! declared stream table — #624's failure mode without any race), too many PANICS on
//! `batch.column(i)`. Both must be a `Validation` error instead.
//!
//! The same exposure sits on the CDC flush (`iceberg_flush::flush_locked_cdc` loads the base
//! AND the `__changelog` table and coerces against each), so that site is pinned here too.
//! loom_fixture_test (Postgres).

use std::fs::File;

use control_plane_core::{
    Catalog as _, ColumnSpec, ControlPlaneError, MergeEngine, PageReq, RunId, SnapshotId,
    StreamTables as _, TableRef,
};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_flush::flush_table;
use control_plane_postgres::iceberg_inline::{inline_append, write_inline_delta};
use control_plane_postgres::iceberg_landing::{
    CdcDecl, InlineLimits, changelog_table_ref, framing_column_specs, land, land_cdc,
};
use control_plane_postgres::iceberg_mirror::{ensure_table, next_snapshot};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use loom_test_seed::create_iceberg_table;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use stream_race_support::{
    body, columns, harness, iceberg_field_names, lineage, never_inline, poisoned_changelog_declare,
};

fn table_ref() -> TableRef {
    TableRef {
        schema: "s".into(),
        name: "t".into(),
    }
}

/// Inline-tier limits that always inline (never route to Parquet), copied verbatim from
/// `tests/stream_merge_declare.rs`.
fn always_inline() -> InlineLimits {
    InlineLimits {
        inline_byte_limit: usize::MAX,
        flush_byte_threshold: i64::MAX,
    }
}

/// Declare `table` CDC (2 buckets, keyed on `id`, last-row merge) via the real `land_cdc`
/// path, seeding it with a fresh 3-row body. Every caller in the "write addressed directly
/// at a CDC changelog" test family needs exactly this arrangement first: `land_cdc` is what
/// creates `<table>__changelog` WITH framing and stamps `table`'s registry row with
/// `changelog_table_id`, so the changelog exists and is addressable before the caller's own
/// (distinct) write attempt against it. Returns the changelog's `TableRef`
/// (`changelog_table_ref(table)`) since every caller addresses its write there.
///
/// `limits` is the caller's because the seeding land's TIER decides what state the
/// changelog's MIRROR arrives in, and that is load-bearing for one caller. `land_cdc`
/// creates the changelog's Iceberg metadata before it branches on the inline limit, and
/// `reconcile_stream_mode`'s first-declare arm stamps `changelog_table_id` on either tier
/// — so the changelog exists and is addressable either way. But only the `never_inline()`
/// (bulk) seed also DUAL-WRITES the changelog (#731), committing its framed projection;
/// an `always_inline()` seed leaves the changelog's mirror row present with ZERO live
/// columns, which is #703's actual production shape (a CDC table declared inline-first,
/// before its first flush) and the only state in which an unframed projection would be a
/// SILENT clobber rather than a column drop `reconcile_and_project` rejects anyway. See
/// [`a_small_inline_land_at_a_cdc_changelog_is_refused`], the one caller that needs it.
async fn declare_cdc_changelog(
    pool: &sqlx::PgPool,
    catalog: &SqlCatalog,
    table: &TableRef,
    limits: InlineLimits,
) -> TableRef {
    let (schema, batches) = body(3);
    land_cdc(
        pool,
        catalog,
        table,
        &columns(),
        schema,
        batches,
        limits,
        lineage(),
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
    changelog_table_ref(table)
}

/// Column names of every live Parquet file at `at`, read with the real Parquet reader —
/// the *file's* schema, not the table's, so it answers "did this write actually carry the
/// framing columns into storage?". Empty when the snapshot has no live files (the green
/// case, where the write was refused before any file was committed).
///
/// Deliberately tolerant (unlike `stream_race_support::parquet_framing`, which asserts the
/// framing columns are present): its whole job is to *report* a framing-less file.
async fn live_parquet_fields(
    ice: &IcebergCatalog,
    table: &TableRef,
    at: SnapshotId,
) -> Vec<String> {
    let files = ice
        .files(table, at, PageReq::unbounded())
        .await
        .expect("files");
    let mut out = Vec::new();
    for f in files.items {
        let path = f.path.strip_prefix("file://").unwrap_or(&f.path);
        let builder =
            ParquetRecordBatchReaderBuilder::try_new(File::open(path).expect("open parquet"))
                .expect("parquet reader");
        for field in builder.schema().fields() {
            out.push(field.name().clone());
        }
    }
    out
}

/// STREAM path, too FEW fields. A bare unframed Iceberg table with no live mirror row is a
/// documented leftover of a rolled-back multi-target write. A later stream-declaring land
/// passes the mode claim, no-ops the create, and then writes through an `ice_arrow` that
/// has no framing fields — so the stamped `loom_change_kind`/`loom_bucket`/`loom_offset`
/// are dropped on the floor while the offset run is still allocated and committed. That is
/// #624's headline failure mode, reached without any race: it must be refused instead.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_stream_land_into_an_unframed_table_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    // Plant the leftover: the user column only, no framing.
    create_iceberg_table(&catalog, &table, &columns()).await;

    let (schema, batches) = body(3);
    let res = land(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        Some(2),
    )
    .await;

    let fields = iceberg_field_names(&catalog, &table).await;
    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg))
                 if msg.contains("physical schema disagrees:")),
        "a stream land into an unframed table must be refused, not silently stripped of its \
         framing columns; got {res:?} against iceberg fields {fields:?}"
    );

    // And the refusal must leave nothing committed. `claim_stream_mode` commits the mirror
    // row AND its snapshot before any physical work, so that snapshot is guaranteed to
    // exist — asserted rather than `if let Ok(..)`-skipped, which would let the files check
    // below silently evaporate if the claim ever stopped committing.
    let ice = IcebergCatalog::new(pool.clone());
    let snap = ice
        .current_snapshot(&table)
        .await
        .expect("the committed mode claim must leave a snapshot to inspect");
    let files = ice
        .files(&table, snap.id, PageReq::unbounded())
        .await
        .expect("files");
    assert!(
        files.items.is_empty(),
        "the refused stream land must have committed no data files, got {:?}",
        files.items.iter().map(|f| &f.path).collect::<Vec<_>>()
    );
}

/// BATCH path, too MANY fields. The mirror image: a framed Iceberg table routed as batch
/// makes `coerce_batch_to_ice` call `batch.column(i)` for `i` past the batch's column
/// count, which PANICS rather than erroring. Reachable on any deployment still carrying a
/// table that diverged before the mode claim existed (#623).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_land_into_a_framed_table_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    // Plant the divergent table: the user column PLUS the three framing columns, in the
    // exact order and types `ensure_iceberg_table` would have built them in.
    let framed: Vec<ColumnSpec> = columns()
        .into_iter()
        .chain(framing_column_specs())
        .collect();
    create_iceberg_table(&catalog, &table, &framed).await;

    let (schema, batches) = body(3);
    let res = land(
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
    .await;

    let fields = iceberg_field_names(&catalog, &table).await;
    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg))
                 if msg.contains("physical schema disagrees:")),
        "a batch land into a framed table must be refused with a Validation error, not panic \
         indexing past the batch's columns; got {res:?} against iceberg fields {fields:?}"
    );
}

/// A direct BATCH land addressed at a CDC table's durable changelog (`<base>__changelog`).
/// `land_cdc` creates the changelog table WITH framing, and the registry's
/// `changelog_table_id` points `s.t`'s `stream.stream_table` row at it — but the
/// changelog table carries no `stream_table` row of its OWN, so `claim_stream_mode`
/// reads `effective == None` for it and a plain `land` at that ref takes the batch
/// branch. Before this fix `land_parquet`'s batch branch was the one write path that
/// never called `pg_refuse_stream_target` (`write_steps`, `IcebergTx::commit`, and
/// `overwrite_with_cap` all do), so this landed straight into framed storage. Must be
/// refused with the registry's `stream-table target refused:` prefix, not silently
/// accepted (`assert_physical_schema_agrees`'s `physical schema disagrees:` guard would
/// otherwise have been the only thing standing between this write and a panic/silent-drop
/// in `coerce_batch_to_ice`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_land_direct_at_a_cdc_changelog_table_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    // Establish the CDC declaration on the base table: this creates `s.t__changelog`
    // WITH framing and points `s.t`'s registry row at it via `changelog_table_id`.
    let clog = declare_cdc_changelog(&pool, &catalog, &table, never_inline()).await;

    // A plain BATCH land addressed directly at the changelog table.
    let (schema, batches) = body(3);
    let res = land(
        &pool,
        &catalog,
        &clog,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        None,
    )
    .await;

    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg))
                 if msg.contains("stream-table target refused:")),
        "a direct batch land at a CDC changelog table must be refused with the stream-table \
         refusal, not accepted; got {res:?}"
    );
}

/// CDC FLUSH path, too FEW fields on the CHANGELOG. `flush_locked_cdc` loads BOTH the base
/// and the `<base>__changelog` Iceberg tables and coerces a batch against each, against the
/// same framed `full_columns` view — so it carries `assert_physical_schema_agrees`'s
/// exposure twice over, at a site neither Parquet landing guard covers.
///
/// The arrangement is the generic one `assert_physical_schema_agrees` exists for, applied
/// to the changelog:
/// `ensure_iceberg_table` is create-if-absent and no-ops on an EXISTING table, and the
/// changelog's name is COMPUTED (`changelog_table_ref`), not reserved — so a CDC declaration
/// adopts whatever already sits under that name, framed or not. This test plants an unframed
/// table there directly, because the mechanism (adoption), not any one producer, is what the
/// guard has to cover. Every flush then coerces the full change feed down to the adopted
/// field list, silently DROPPING `loom_change_kind`/`loom_bucket`/`loom_offset` from the
/// durable changelog while the offsets stay allocated and end-capped. Must be refused with
/// the same `physical schema disagrees:` prefix instead.
///
/// NOT reachable via a refused CDC declare, despite that create preceding the mode claim:
/// `land_cdc` creates the changelog with `include_framing: true` hardcoded, so such an
/// orphan is always already correct — exactly as `iceberg_landing.rs`'s note says.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cdc_flush_into_an_unframed_changelog_is_refused() {
    let fx = PgFixture::shared();
    let (cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();
    let clog = changelog_table_ref(&table);

    // Plant an unframed table under the computed changelog name, with ONLY the user column
    // — the silent-drop direction, the one that commits bad data rather than erroring.
    // Planted before the declaration so every later create-if-absent (the declaration's and
    // the flush's) no-ops onto it, which is the adoption this guard has to survive.
    create_iceberg_table(&catalog, &clog, &columns()).await;

    // Declare `s.t` CDC keyed on `id`, exactly as `stream_cdc_dual_flush.rs` does:
    // `ensure_table` on an explicit tx (its savepoint retry requires one), commit,
    // then `declare_cdc`. No Iceberg table is created by the claim itself.
    let mut tx = pool.begin().await.expect("begin");
    let at0 = next_snapshot(&mut tx, None).await.expect("next_snapshot");
    let tid = ensure_table(&mut tx, &table.schema, &table.name, at0)
        .await
        .expect("ensure_table");
    tx.commit().await.expect("commit");
    cp.declare_cdc(tid, 2, "id", MergeEngine::LastRow)
        .await
        .expect("declare_cdc");

    // Inline rows for the flush to drain (a plain `+I` append, small enough to inline) —
    // the flush's CDC branch is only reached with live inline rows.
    let (_schema, batches) = body(3);
    inline_append(
        &pool,
        &table,
        &columns(),
        &batches[0],
        lineage(),
        None,
        None,
    )
    .await
    .expect("inline append");

    let res = flush_table(&catalog, &pool, &table, RunId(uuid::Uuid::new_v4())).await;

    // Diagnostics for the failing case: the planted changelog's Iceberg fields, and the
    // fields the changelog's committed Parquet actually carries (empty when refused).
    let ice = IcebergCatalog::new(pool.clone());
    let fields = iceberg_field_names(&catalog, &clog).await;
    let written = match ice.current_snapshot(&clog).await {
        Ok(snap) => live_parquet_fields(&ice, &clog, snap.id).await,
        Err(_) => Vec::new(),
    };

    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg))
                 if msg.contains("physical schema disagrees:")),
        "a CDC flush whose changelog table lacks the framing columns must be refused, not \
         silently stripped of its framing; got {res:?} against changelog iceberg fields \
         {fields:?}, changelog parquet fields {written:?}"
    );

    // And the refusal must leave the durable changelog with nothing committed. Asserted on
    // the mirror row itself, not on `written`: the changelog's row is written only inside
    // the commit tx that `checked_arrow_schema` preempts, so `current_snapshot` reports it
    // absent — which is exactly why `written` is `Vec::new()` above and why asserting
    // `written.is_empty()` could never fail. This form can: a half-written changelog leaves
    // a snapshot behind and turns the `NotFound` into an `Ok`.
    let snap = ice.current_snapshot(&clog).await;
    assert!(
        matches!(&snap, Err(ControlPlaneError::NotFound(name))
                 if name == &format!("{}.{}", clog.schema, clog.name)),
        "the refused CDC flush must have committed nothing for the changelog — not even a \
         mirror row — got {snap:?} (changelog parquet fields {written:?})"
    );
}

/// A SMALL (always-inline) land addressed directly at a CDC table's durable changelog
/// (#703). `land_cdc`'s inline branch (`inline_append_decl`, via `land`) historically had
/// no refusal for this target: it would register an UNFRAMED mirror schema for the
/// changelog's pre-existing (empty) mirror row — created by the CDC declare's
/// `ensure_table` stamp of `changelog_table_id` — permanently wedging the base table's CDC
/// drain (the flush loads the changelog's mirror columns, which this write just clobbered
/// with a bare, unframed projection). Must be refused with the registry's `stream-table
/// target refused:` prefix, leaving the changelog's mirror with zero live columns and the
/// base table's flush still working afterward.
///
/// Seeded with `always_inline()` deliberately: that is the production shape #703 is
/// about — a CDC table declared inline-first, whose changelog mirror row exists with no
/// columns yet because nothing has flushed. A `never_inline()` seed would dual-write the
/// changelog (#731) and leave its mirror already framed, in which state the clobber this
/// test guards is no longer silent (`reconcile_and_project` would see a column drop), so
/// the zero-column baseline is what makes the assertion below falsifiable.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_small_inline_land_at_a_cdc_changelog_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    // Establish the CDC declaration on the base table: creates `s.t__changelog` WITH
    // framing and stamps `changelog_table_id` on `s.t`'s registry row. Seeded on the
    // INLINE tier on purpose — see `declare_cdc_changelog` — so the changelog's mirror
    // row arrives with zero live columns, #703's real shape.
    let clog = declare_cdc_changelog(&pool, &catalog, &table, always_inline()).await;

    // A small (always-inline) land addressed directly at the changelog table.
    let (schema, batches) = body(3);
    let res = land(
        &pool,
        &catalog,
        &clog,
        &columns(),
        schema,
        batches,
        always_inline(),
        lineage(),
        None,
    )
    .await;

    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg))
                 if msg.contains("stream-table target refused:")),
        "a small inline land at a CDC changelog table must be refused with the stream-table \
         refusal, not accepted; got {res:?}"
    );

    // The refusal must leave the changelog's live mirror with ZERO columns — no unframed
    // projection committed on the way to the refusal. Zero is the baseline only because
    // this test's `declare_cdc_changelog` seed is the INLINE one: a `never_inline()` seed
    // dual-writes the changelog (#731) and leaves it already framed, in which state an
    // unframed projection is a column DROP that `reconcile_and_project` rejects anyway.
    // The empty mirror is the one state in which #703's clobber is SILENT, so it is the
    // state this guard has to be proven against.
    let live_cols: i64 = sqlx::query_scalar(sqlx::AssertSqlSafe(
        "select count(*) from iceberg_mirror.column c join iceberg_mirror.table t \
         on t.table_id = c.table_id \
         where t.table_namespace = $1 and t.table_name = $2 \
           and t.end_snapshot is null and c.end_snapshot is null",
    ))
    .bind(&clog.schema)
    .bind(&clog.name)
    .fetch_one(&pool)
    .await
    .expect("live column count for the changelog");
    assert_eq!(
        live_cols, 0,
        "the refused inline land must not have registered any live mirror columns for the \
         changelog, got {live_cols}"
    );

    // And the wedge must actually be gone: a normal flush of the BASE table must still
    // succeed after the refused write.
    let (_schema, seed_batches) = body(3);
    inline_append(
        &pool,
        &table,
        &columns(),
        &seed_batches[0],
        lineage(),
        None,
        None,
    )
    .await
    .expect("seed base inline rows");
    let flush_res = flush_table(&catalog, &pool, &table, RunId(uuid::Uuid::new_v4())).await;
    assert!(
        flush_res.is_ok(),
        "the base table's flush must still succeed after the refused changelog write — the \
         wedge must be gone, not merely reported; got {flush_res:?}"
    );

    // A SECOND flush, after the first has populated the changelog's mirror with the real
    // framed column set. `refuse_unframed_changelog`'s name comparison short-circuits on
    // `clog_live.is_empty()`, which is exactly the state every OTHER CDC test leaves the
    // changelog in after a single flush — so on the FLUSH path only a second flush against
    // a now-populated changelog's mirror actually runs the comparison for real (the bulk
    // land's pre-flight, `resolve_changelog_target`, is the other caller that reaches it
    // non-empty). Without this, a future
    // reordering of the user-then-framing column order in either `full_columns` or the
    // changelog's committed projection would wedge every CDC table after its first flush,
    // and the whole suite would stay green.
    let (_schema, more_batches) = body(3);
    inline_append(
        &pool,
        &table,
        &columns(),
        &more_batches[0],
        lineage(),
        None,
        None,
    )
    .await
    .expect("seed more base inline rows");
    let second_flush_res = flush_table(&catalog, &pool, &table, RunId(uuid::Uuid::new_v4())).await;
    assert!(
        second_flush_res.is_ok(),
        "a second flush, against the now-populated changelog mirror, must also succeed — \
         this is one of two paths that exercise refuse_unframed_changelog's name \
         comparison against a non-empty changelog (the other is the bulk land's \
         pre-flight, resolve_changelog_target); got {second_flush_res:?}"
    );
}

/// A direct `inline_append` addressed at a CDC table's durable changelog (#703) — the
/// thin-wrapper entrypoint `inline_append_decl` forwards for. Same refusal as the `land`
/// case above, exercised through the narrower primitive `inline_append`/`inline_append_mv`
/// forward to.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_direct_inline_append_at_a_cdc_changelog_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    let clog = declare_cdc_changelog(&pool, &catalog, &table, never_inline()).await;

    let (_schema, batches) = body(3);
    let res = inline_append(&pool, &clog, &columns(), &batches[0], lineage(), None, None).await;

    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg))
                 if msg.contains("stream-table target refused:")),
        "a direct inline_append at a CDC changelog table must be refused with the \
         stream-table refusal, not accepted; got {res:?}"
    );
}

/// A `write_inline_delta` addressed at a CDC table's durable changelog (#703) — the typed
/// UPDATE/DELETE inline primitive, whose own transaction needs the guard independently of
/// `inline_append_decl`'s. Pre-fix this does NOT return `Ok`: it clears `live_table_id`
/// (the CDC declare's `ensure_table` stamp left an empty mirror row for the changelog),
/// `pg_stream_meta_for_typed_write` returns `None` (no refusal there — the changelog
/// carries no `stream_table` row of its own), `full_live_column_specs` then returns an
/// empty vec, `ensure_inline_schema` creates `inline_<tid>` with reserved columns only, and
/// `read_max_version` queries an `id` column that does not exist on that reserved-only
/// table — a `ControlPlaneError::Backend` carrying a SQL error, not the `Validation` this
/// guard produces post-fix.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_write_inline_delta_at_a_cdc_changelog_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    let clog = declare_cdc_changelog(&pool, &catalog, &table, never_inline()).await;

    let (_schema, batches) = body(3);
    let res = write_inline_delta(
        &pool,
        &clog,
        &columns(),
        "id",
        false,
        &batches[0],
        None,
        lineage(),
        0,
        None,
        &[],
    )
    .await;

    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg))
                 if msg.contains("stream-table target refused:")),
        "a write_inline_delta at a CDC changelog table must be refused with the stream-table \
         refusal, not accepted; got {res:?}"
    );
}

/// A CDC declare whose computed changelog name (`s.t__changelog`) already names a REAL user
/// table — landed as a plain BATCH table before the CDC declare ever runs. `land_cdc` creates
/// the changelog's Iceberg metadata with create-if-absent (`ensure_iceberg_table(clog, …,
/// true)`), and `pg_first_declare`'s mirror resolve was a plain `ensure_table`, which ADOPTS
/// whatever already sits under that name — silently folding a pre-existing user table's data
/// into the changelog role. Must be refused, naming the changelog in the message, and must
/// leave `s.t`'s `stream.stream_table` row with no live changelog pointer (#703).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cdc_declare_over_a_pre_existing_changelog_named_table_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();
    let clog = changelog_table_ref(&table);

    // Plant the pre-existing user table under the NAME a CDC declare on `s.t` would compute
    // for its changelog — landed as an ordinary BATCH table, before any CDC declaration.
    let (schema, batches) = body(3);
    land(
        &pool,
        &catalog,
        &clog,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        None,
    )
    .await
    .expect("land the pre-existing changelog-named table");

    // Now declare `s.t` CDC: the first-declare path must refuse rather than adopt.
    let (schema, batches) = body(3);
    let res = land_cdc(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        None,
        Some(CdcDecl {
            buckets: 2,
            bucket_key: "id".into(),
            merge_engine: MergeEngine::LastRow,
        }),
        &[],
    )
    .await;

    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg)) if msg.contains("s.t__changelog")),
        "a CDC declare whose changelog name already names a real user table must be refused, \
         naming s.t__changelog; got {res:?}"
    );

    // The refused first-declare must not have stamped the changelog pointer on `s.t`'s
    // registry row. The refusal propagates via `?` out of `pg_first_declare`, which runs
    // inside the whole first-declare transaction, so the rejection rolls the entire attempt
    // back — including `pg_declare_cdc`'s own insert — leaving no row at all, not a row with
    // a NULL pointer. `assert!(clog_ptr.is_none())` is the stronger pin than accepting
    // `Some(None)` too: a `kind='cdc'` row with a NULL `changelog_table_id` is a
    // half-declared state the feed path cannot serve, and this assertion would catch the
    // refusal ever failing to roll the transaction back.
    let clog_ptr: Option<Option<i64>> = sqlx::query_scalar(sqlx::AssertSqlSafe(
        "select st.changelog_table_id from stream.stream_table st \
         join iceberg_mirror.table t on t.table_id = st.table_id \
         where t.table_namespace = $1 and t.table_name = $2 and t.end_snapshot is null",
    ))
    .bind(&table.schema)
    .bind(&table.name)
    .fetch_optional(&pool)
    .await
    .expect("query s.t's stream_table row");
    assert!(
        clog_ptr.is_none(),
        "a refused CDC declare must not leave s.t's stream_table row at all (the whole \
         first-declare transaction must roll back); got {clog_ptr:?}"
    );
}

/// Regression pin (#703, Review Focus #4/#5): a SECOND `land_cdc` on the same base table must
/// still succeed. The second land's `reconcile_stream_mode` takes the steady-state redeclare
/// arm (`(Some, Some)`) and never re-enters `pg_first_declare` at all — so this test pins
/// "the adoption guard was not wrongly hoisted to run on EVERY declare," not "the guard sits
/// inside the no-existing-row arm and correctly ignores the bare changelog": the redeclare
/// path never reaches the guard to be ignored by it.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_repeated_cdc_declare_does_not_trip_the_adoption_guard() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();
    let decl = Some(CdcDecl {
        buckets: 2,
        bucket_key: "id".into(),
        merge_engine: MergeEngine::LastRow,
    });

    let (schema, batches) = body(3);
    land_cdc(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        None,
        decl.clone(),
        &[],
    )
    .await
    .expect("land cdc");

    let (schema, batches) = body(3);
    land_cdc(
        &pool,
        &catalog,
        &table,
        &columns(),
        schema,
        batches,
        never_inline(),
        lineage(),
        None,
        decl,
        &[],
    )
    .await
    .expect("land cdc");
}

/// Diagnosis for an ALREADY-poisoned deployment (#703): the CDC flush must NAME an
/// already-unframed changelog mirror, not fail opaquely with the iceberg-evolution error.
/// The inline and declare guards close the doors that let a changelog's mirror go unframed
/// in the first place — this test re-creates the pre-fix POISONED state directly (the
/// inline door those guards closed can no longer be reached), by planting a bare `[id]`
/// mirror projection on the changelog's own `iceberg_mirror.column` rows, bypassing every
/// write-path guard.
///
/// Ordering is load-bearing: the poisoned column row is projected at `at0` — the SAME
/// snapshot `ensure_table` allocates for both the base and the changelog mirror rows, and
/// committed BEFORE `inline_append` ever runs. `live_columns` filters `begin_snapshot <=
/// current.id`, and `current` is the snapshot the flush enters with; a column planted at a
/// snapshot allocated after the base's last write would be invisible to the guard and this
/// test would pass for the wrong reason (green without the guard doing anything).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_cdc_flush_with_an_unframed_changelog_mirror_is_refused_by_name() {
    let fx = PgFixture::shared();
    let (cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();
    let clog = changelog_table_ref(&table);

    // Raw route: both mirror rows at one snapshot, the unframed `[id]` poison on the
    // changelog's, and only then the CDC declaration — all of it committed before the
    // base's inline rows exist, so the poison is live at whatever snapshot the flush
    // reads as `current`. See `poisoned_changelog_declare` for why each ordering matters.
    poisoned_changelog_declare(&pool, &cp, &table, 2).await;

    // Seed base inline rows AFTER the poison is committed, then flush.
    let (_schema, batches) = body(3);
    inline_append(
        &pool,
        &table,
        &columns(),
        &batches[0],
        lineage(),
        None,
        None,
    )
    .await
    .expect("inline append");

    let res = flush_table(&catalog, &pool, &table, RunId(uuid::Uuid::new_v4())).await;

    let want_name = format!("{}.{}", clog.schema, clog.name);
    assert!(
        matches!(&res, Err(ControlPlaneError::Validation(msg)) if msg.contains(&want_name)),
        "a CDC flush against an already-unframed changelog mirror must be refused by name \
         ({want_name}); got {res:?}"
    );
    assert!(
        !matches!(&res, Err(ControlPlaneError::Validation(msg))
                  if msg.contains("schema evolution unsupported:")),
        "the refusal must be the named #703 diagnosis, not the opaque iceberg schema-\
         evolution error the pre-fix flush produced; got {res:?}"
    );
}
