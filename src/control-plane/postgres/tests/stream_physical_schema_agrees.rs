//! The Parquet write must agree with the physical schema it loaded.
//!
//! `ensure_iceberg_table` is create-if-absent and no-ops on an existing table, so a table
//! whose physical schema disagrees with this write's framing decision is silently accepted.
//! `coerce_batch_to_ice` then iterates the ICEBERG field list, so the disagreement is not
//! caught: too few fields silently DROPS the stamped framing columns (unframed rows in a
//! declared stream table — #624's failure mode without any race), too many PANICS on
//! `batch.column(i)`. Both must be a `Validation` error instead.
//! loom_fixture_test (Postgres).

use std::collections::HashMap;
use std::sync::Arc;

use control_plane_core::{
    Catalog as _, ColumnSpec, ControlPlaneError, MergeEngine, PageReq, TableRef,
};
use control_plane_postgres::fixture::PgFixture;
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use control_plane_postgres::iceberg_landing::{
    CdcDecl, changelog_table_ref, framing_column_specs, land, land_cdc,
};
use control_plane_postgres::iceberg_sql_catalog::SqlCatalog;
use iceberg::spec::{NestedField, PrimitiveType, Schema as IceSchema, Type};
use iceberg::{Catalog, NamespaceIdent, TableCreation};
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

    // And the refusal must leave nothing committed: no snapshot at all, or one with no
    // files. (The mode claim commits a mirror row, so a snapshot may exist.)
    let ice = IcebergCatalog::new(pool.clone());
    if let Ok(snap) = ice.current_snapshot(&table).await {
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
