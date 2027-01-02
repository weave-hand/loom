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

use std::collections::HashMap;
use std::fs::File;
use std::sync::Arc;

use control_plane_core::{
    Catalog as _, ColumnSpec, ControlPlaneError, MergeEngine, PageReq, RunId, SnapshotId,
    StreamTables as _, TableRef,
};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_flush::flush_table;
use control_plane_postgres::iceberg_inline::inline_append;
use control_plane_postgres::iceberg_landing::{
    CdcDecl, changelog_table_ref, framing_column_specs, land, land_cdc,
};
use control_plane_postgres::iceberg_mirror::{ensure_table, next_snapshot};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IceSchema, Type};
use iceberg::{Catalog, NamespaceIdent, TableCreation};
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use stream_race_support::{body, columns, harness, iceberg_field_names, lineage, never_inline};

/// One Iceberg field for `spec`, mirroring what `ice_schema`/`primitive_from` build for
/// the three logical types this family uses (`long`/`integer`/`string`): `nullable` maps
/// to optional-vs-required, and `integer` to Iceberg `int`.
fn ice_field(id: i32, spec: &ColumnSpec) -> Arc<NestedField> {
    let ty = Type::Primitive(match spec.ty.as_str() {
        "long" => PrimitiveType::Long,
        "integer" => PrimitiveType::Int,
        "string" => PrimitiveType::String,
        other => panic!("test fixture has no iceberg mapping for {other:?}"),
    });
    Arc::new(if spec.nullable {
        NestedField::optional(id, &spec.name, ty)
    } else {
        NestedField::required(id, &spec.name, ty)
    })
}

/// Create the Iceberg namespace + table for `table` with exactly `cols` as its physical
/// schema — field ids sequential from 1 in `cols` order, exactly as `ice_schema` assigns
/// them. Deliberately bypasses `ensure_iceberg_table` (which is `pub(crate)` and would
/// pick the framing itself) and goes through the public `iceberg::Catalog`, so the test
/// can plant a schema that disagrees with the write it then drives. The location is left
/// unset so the catalog derives it from the warehouse, as production does.
async fn create_iceberg_table(catalog: &SqlCatalog, table: &TableRef, cols: &[ColumnSpec]) {
    let ns = NamespaceIdent::new(table.schema.clone());
    if !catalog
        .namespace_exists(&ns)
        .await
        .expect("namespace_exists")
    {
        catalog
            .create_namespace(&ns, HashMap::new())
            .await
            .expect("create_namespace");
    }
    let fields: Vec<Arc<NestedField>> = cols
        .iter()
        .enumerate()
        .map(|(i, c)| ice_field(i32::try_from(i).expect("field id") + 1, c))
        .collect();
    let schema = IceSchema::builder()
        .with_fields(fields)
        .build()
        .expect("iceberg schema");
    let creation = TableCreation::builder()
        .name(table.name.clone())
        .schema(schema)
        .build();
    catalog
        .create_table(&ns, creation)
        .await
        .expect("create_table");
}

fn table_ref() -> TableRef {
    TableRef {
        schema: "s".into(),
        name: "t".into(),
    }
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
/// accepted (Task 4's `physical schema disagrees:` guard would otherwise have been the
/// only thing standing between this write and a panic/silent-drop in
/// `coerce_batch_to_ice`).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn a_batch_land_direct_at_a_cdc_changelog_table_is_refused() {
    let fx = PgFixture::shared();
    let (_cp, _db, _wh, catalog, pool) = harness(fx).await;
    let table = table_ref();

    // Establish the CDC declaration on the base table: this creates `s.t__changelog`
    // WITH framing and points `s.t`'s registry row at it via `changelog_table_id`.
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
        Some(CdcDecl {
            buckets: 2,
            bucket_key: "id".into(),
            merge_engine: MergeEngine::LastRow,
        }),
        &[],
    )
    .await
    .expect("land cdc");

    // A plain BATCH land addressed directly at the changelog table.
    let clog = changelog_table_ref(&table);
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
/// same framed `full_columns` view — so it carries Task 4's exposure twice over, at a site
/// neither Parquet landing guard covers.
///
/// The arrangement is the generic one Task 4's guard exists for, applied to the changelog:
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
