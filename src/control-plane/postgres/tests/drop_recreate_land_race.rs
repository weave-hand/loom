//! A land whose Iceberg table was dropped — and possibly recreated — under it must be
//! refused terminally, never projected under the NEW table.
//!
//! `drop_table` has no production caller yet: it becomes reachable the day a
//! drop-dataset endpoint ships, which is exactly why the guard is pinned here first
//! rather than after the endpoint makes the window live.
//!
//! Iceberg's own `UuidMatch` requirement does NOT catch this. `fast_append` emits it
//! (`transaction/snapshot.rs`), but `Transaction::do_commit` (`transaction/mod.rs`)
//! calls `catalog.load_table(ident)` and rebases its base onto the refreshed table
//! BEFORE generating requirements — so the requirement is derived from the RECREATED
//! table and passes trivially.
//!
//! The witness therefore works only because it is pinned OUTSIDE every retry loop:
//! `append_batches_with_extras` builds its `CommitExtrasCatalog` once, before
//! `commit_append_with_retry`, so the pinned uuid survives every reload — iceberg's
//! inner `do_commit` rebase, loom's own CAS-conflict retry, and the stream path's
//! caller-driven retry alike. The refusal is deliberately NOT retryable: every one of
//! those loops would otherwise rebase onto the recreated table and re-commit.
//!
//! Imports are by name only — all three support libs (`stream_race_support`,
//! `gc_test_support`, `end_cap_seed`) export a `columns`/`lineage`, so a glob
//! `use …::*` would be ambiguous.
//! loom_fixture_test (Postgres).

use control_plane_core::{ColumnSpec, TableRef};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_landing::framing_column_specs;
use control_plane_postgres::iceberg_mirror::{ensure_table_witnessed, mark_dropped, next_snapshot};
use control_plane_postgres::iceberg_sql_catalog::{
    CommitExtras, TABLE_IDENTITY_LOST_PREFIX, TableWitness,
};
use control_plane_postgres::iceberg_writer::{append_batches_on_tx, append_batches_with_extras};
use control_plane_postgres::mv_floor::EndCapIntent;
use control_plane_postgres::stream::{StreamDecl, reconcile_stream_mode};
use end_cap_seed::live_file_count;
use gc_test_support::live_tid;
use iceberg::table::Table;
use iceberg::{Catalog, ErrorKind, NamespaceIdent, TableIdent};
use loom_test_seed::create_iceberg_table;
use stream_race_support::{columns, harness, ice_batch, live_files_by_name, seed_land};

fn table_ref() -> TableRef {
    TableRef {
        schema: "s".into(),
        name: "t".into(),
    }
}

fn ident(t: &TableRef) -> TableIdent {
    TableIdent::new(NamespaceIdent::new(t.schema.clone()), t.name.clone())
}

/// The witness a real in-flight writer would carry: pinned from the handle it loaded
/// BEFORE the drop, with no mirror id (the batch path resolves that at commit time).
fn witness(stale: &Table) -> CommitExtras<'static> {
    CommitExtras {
        expect_table: Some(TableWitness {
            metadata_uuid: stale.metadata().uuid(),
            mirror_table_id: None,
        }),
        ..CommitExtras::default()
    }
}

/// The race: a writer loads the table, the table is dropped and a fresh one created
/// under the same name, and the writer then commits. Without the witness the commit
/// lands its Parquet under the NEW table's mirror row — a silent cross-identity write.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_land_whose_table_was_dropped_and_recreated_is_refused_terminally() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    seed_land(&pool, &catalog, &table).await;
    let tid_before = live_tid(&pool, &table.schema, &table.name).await;
    assert!(
        live_file_count(&pool, tid_before).await > 0,
        "the seed land left live files"
    );

    // The in-flight writer's handle, taken BEFORE the drop.
    let stale = catalog
        .load_table(&ident(&table))
        .await
        .expect("stale handle");

    catalog.drop_table(&ident(&table)).await.expect("drop");
    create_iceberg_table(&catalog, &table, &columns()).await;

    let res = append_batches_with_extras(
        &catalog,
        &stale,
        vec![ice_batch(&stale, vec![7, 8])],
        witness(&stale),
    )
    .await;

    let err = res.err().expect(
        "a land whose table was dropped and recreated must be refused, not projected \
         under the new table",
    );
    assert_eq!(
        err.kind(),
        ErrorKind::PreconditionFailed,
        "the refusal must NOT be CatalogCommitConflicts — all four retry loops would \
         rebase onto the recreated table: {err}"
    );
    assert!(
        err.to_string().contains(TABLE_IDENTITY_LOST_PREFIX),
        "got: {err}"
    );
    assert_eq!(
        live_files_by_name(&pool, &table).await,
        0,
        "the recreated table must carry none of the lost writer's files"
    );
}

/// The production batch `land` path never sets `expect_table` —
/// `append_parquet_snapshot` forwards the caller's `extras` verbatim — so #701 is armed
/// for it solely by the `.or_else` default inside `append_batches_with_extras`, which
/// pins the loaded handle's own uuid. This is the ONE test that fails if that default
/// is ever removed: every other test here hands the writer an explicit witness, so all
/// of them stay green with the default gone. Same arrangement as
/// `a_land_whose_table_was_dropped_and_recreated_is_refused_terminally`, which covers
/// the different property that a caller's *own* pin is honored.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn the_writer_primitive_arms_the_witness_for_an_unpinned_caller() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    seed_land(&pool, &catalog, &table).await;
    let tid_before = live_tid(&pool, &table.schema, &table.name).await;
    assert!(
        live_file_count(&pool, tid_before).await > 0,
        "the seed land left live files"
    );

    // The in-flight writer's handle, taken BEFORE the drop.
    let stale = catalog
        .load_table(&ident(&table))
        .await
        .expect("stale handle");

    catalog.drop_table(&ident(&table)).await.expect("drop");
    create_iceberg_table(&catalog, &table, &columns()).await;

    // No witness from the caller — exactly what `append_parquet_snapshot` passes.
    let res = append_batches_with_extras(
        &catalog,
        &stale,
        vec![ice_batch(&stale, vec![41, 42])],
        CommitExtras::default(),
    )
    .await;

    let err = res.err().expect(
        "the writer primitive must pin the loaded handle's identity itself, so an \
         unpinned caller is still refused rather than projected under the new table",
    );
    assert_eq!(
        err.kind(),
        ErrorKind::PreconditionFailed,
        "the `.or_else` default must arm the witness for a caller that sets none: {err}"
    );
    assert!(
        err.to_string().contains(TABLE_IDENTITY_LOST_PREFIX),
        "got: {err}"
    );
    assert_eq!(
        live_files_by_name(&pool, &table).await,
        0,
        "the recreated table must carry none of the unpinned writer's files"
    );
}

/// A bare drop (no recreate) is ALREADY terminal: `stage_commit`'s `load_table`
/// returns `no_such_table_err`. Pinned so a future "resurrect on absent pointer"
/// change cannot silently land files under a revived table.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_land_whose_table_was_dropped_with_no_recreate_projects_nothing() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    seed_land(&pool, &catalog, &table).await;
    let stale = catalog
        .load_table(&ident(&table))
        .await
        .expect("stale handle");
    catalog.drop_table(&ident(&table)).await.expect("drop");

    let res = append_batches_with_extras(
        &catalog,
        &stale,
        vec![ice_batch(&stale, vec![9])],
        witness(&stale),
    )
    .await;

    let err = res
        .err()
        .expect("a land onto a dropped table must be refused");
    // `load_table` on an absent pointer raises `no_such_table_err`
    // (`iceberg_sql_catalog/error.rs`), which is an `Unexpected` — crucially NOT the
    // retryable `CatalogCommitConflicts` — and nothing between here and there remaps
    // it. Deliberately NOT asserted on: that the message names the table. The fixture's
    // name is the single character `"t"`, which the static prefix "No such table"
    // already contains, so any such assertion passes even if the ident were never
    // interpolated.
    assert_eq!(
        err.kind(),
        ErrorKind::Unexpected,
        "an absent pointer is terminal, not a retryable conflict: {err}"
    );
    assert!(
        err.to_string().contains("No such table"),
        "the refusal must be `load_table`'s absent-pointer error; got: {err}"
    );
    assert_eq!(
        live_files_by_name(&pool, &table).await,
        0,
        "a dropped table must not be resurrected with this writer's files"
    );
}

/// The worst harm: a plain (unframed) batch writer's files projected under a table
/// that, in its new incarnation, is a DECLARED stream table — unframed rows in a
/// framed table, with the offset space left with a hole no MV can ever read.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_land_cannot_land_unframed_files_under_a_recreated_stream_table() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    seed_land(&pool, &catalog, &table).await;
    let stale = catalog
        .load_table(&ident(&table))
        .await
        .expect("stale handle");

    catalog.drop_table(&ident(&table)).await.expect("drop");

    // Recreate WITH framing. `augment_with_framing` is `pub(crate)`; chaining the
    // public `framing_column_specs` appends in the identical fixed order.
    let framed: Vec<ColumnSpec> = columns()
        .into_iter()
        .chain(framing_column_specs())
        .collect();
    create_iceberg_table(&catalog, &table, &framed).await;

    // Stream-declare the new incarnation, so it is a declared stream table with no data.
    let mut tx = pool.begin().await.expect("begin");
    let at = next_snapshot(&mut tx, None).await.expect("snapshot");
    let (tid_new, created) = ensure_table_witnessed(&mut tx, &table.schema, &table.name, at)
        .await
        .expect("ensure");
    reconcile_stream_mode(&mut tx, tid_new, &StreamDecl::Log(2), !created, &table, at)
        .await
        .expect("the recreated table has no data, so a first declare must be accepted");
    tx.commit().await.expect("commit the declaration");

    let res = append_batches_with_extras(
        &catalog,
        &stale,
        vec![ice_batch(&stale, vec![11])],
        witness(&stale),
    )
    .await;

    let err = res
        .err()
        .expect("an unframed batch write must not be projected under a declared stream table");
    assert_eq!(err.kind(), ErrorKind::PreconditionFailed, "got: {err}");
    assert!(
        err.to_string().contains(TABLE_IDENTITY_LOST_PREFIX),
        "got: {err}"
    );
    assert_eq!(
        live_file_count(&pool, tid_new).await,
        0,
        "the declared stream table must carry no unframed files"
    );
}

/// The witness must not break the overwhelmingly common case: a write whose table
/// nobody touched. Deliberately NOT a drop/recreate arrangement — asserting that a
/// raced write still succeeds would pin the very bug this issue closes.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_witnessed_commit_on_an_untouched_table_still_succeeds() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    seed_land(&pool, &catalog, &table).await;
    let ice = catalog.load_table(&ident(&table)).await.expect("load");
    let before = live_files_by_name(&pool, &table).await;

    append_batches_with_extras(
        &catalog,
        &ice,
        vec![ice_batch(&ice, vec![21])],
        witness(&ice),
    )
    .await
    .expect("a witnessed commit on an untouched table must still commit");

    assert_eq!(
        live_files_by_name(&pool, &table).await,
        before + 1,
        "the witnessed append must project exactly one new live file"
    );
}

/// The stream path allocates offsets under a `table_id` it resolves in its own tx,
/// then the commit tail re-resolves the row BY NAME (`write_mirror`'s `ensure_table`).
/// Under READ COMMITTED a mirror end-cap committed in between makes the tail resolve a
/// DIFFERENT row, so offsets and files would land under different incarnations. Driven
/// by `mark_dropped` directly, which moves the mirror generation WITHOUT deleting the
/// Iceberg pointer — the state Task 1's uuid compare cannot see.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_commit_whose_mirror_row_moved_under_it_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    seed_land(&pool, &catalog, &table).await;
    let tid_before = live_tid(&pool, &table.schema, &table.name).await;
    let ice = catalog.load_table(&ident(&table)).await.expect("load");

    // Move the mirror generation; the pointer stays intact.
    let mut conn = pool.acquire().await.expect("conn");
    let at = next_snapshot(&mut conn, None).await.expect("snapshot");
    mark_dropped(
        &mut conn,
        &table.schema,
        &table.name,
        at,
        &EndCapIntent::Destroying { reason: "test" },
    )
    .await
    .expect("mark_dropped");
    drop(conn);

    let mut tx = pool.begin().await.expect("begin");
    let res = append_batches_on_tx(
        &catalog,
        &ice,
        vec![ice_batch(&ice, vec![31])],
        CommitExtras {
            expect_table: Some(TableWitness {
                metadata_uuid: ice.metadata().uuid(),
                mirror_table_id: Some(tid_before),
            }),
            ..CommitExtras::default()
        },
        &mut tx,
    )
    .await;
    drop(tx.rollback().await);

    let err = res.err().expect(
        "a commit whose mirror row moved under it must be refused, not projected under \
         the new incarnation",
    );
    assert_eq!(
        err.kind(),
        ErrorKind::PreconditionFailed,
        "nothing remaps this error (TxCommitCatalog::update_table is pure delegation): {err}"
    );
    assert!(
        err.to_string().contains(TABLE_IDENTITY_LOST_PREFIX),
        "the refusal must survive the catalog wrap; got: {err}"
    );
}
