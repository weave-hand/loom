//! The setup child owns the temporary warehouse and database until stdin closes.
use arrow::array::{ArrayRef, Int64Array, RecordBatch, StringArray};
use control_plane_core::{Catalog as _, CompareOp, RowFilter, ScalarValue, TableRef, ViewDef};
use control_plane_postgres::fixture::{IcebergWriter, PgFixture};
use control_plane_postgres::iceberg_catalog::IcebergCatalog;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{
    DefaultFileNameGenerator, DefaultLocationGenerator,
};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter as _, IcebergWriterBuilder};
use iceberg::{Catalog as _, NamespaceIdent, TableIdent};
use parquet::file::properties::WriterProperties;
use std::io::Write;
use std::sync::Arc;

use super::Result;

pub fn table(name: &str) -> TableRef {
    TableRef {
        schema: "bench".into(),
        name: name.into(),
    }
}

pub fn at_least(column: &str, value: i64) -> RowFilter {
    RowFilter::Compare {
        property: column.into(),
        op: CompareOp::Ge,
        value: ScalarValue::Int(value),
    }
}

pub async fn setup() -> Result<()> {
    let fixture = PgFixture::start();
    let (_cp, db) = fixture.fresh_db().await;
    let pool = fixture.pool_for(&db).await;
    let dsn = fixture.pg_dsn(&db);
    let writer = IcebergWriter::new(pool.clone(), dsn.clone());
    seed_table(
        &writer,
        "orders",
        &[
            "id",
            "customer_id",
            "tenant",
            "amount",
            "email",
            "address",
            "notes",
            "device",
            "tracking",
            "label",
        ],
        8192,
    )
    .await?;
    seed_table(&writer, "customers", &["id", "region_id", "name"], 1024).await?;
    seed_table(&writer, "regions", &["id", "name"], 128).await?;
    seed_table(&writer, "edges", &["id", "parent_id"], 128).await?;
    let columns = seed_table(&writer, "events", &["id", "name"], 1024).await?;
    let inline: Vec<_> = (4096..4352).map(|id| (id, "pending")).collect();
    writer
        .inline("bench", "events", &columns, &inline, uuid::Uuid::new_v4())
        .await;
    IcebergCatalog::new(pool)
        .define_view(ViewDef {
            view: table("recent"),
            base: table("orders"),
            columns: Some(vec![
                "id".into(),
                "amount".into(),
                "tenant".into(),
                "email".into(),
            ]),
            predicate: Some(at_least("id", 16384)),
        })
        .await?;
    writeln!(std::io::stdout(), "READY {dsn}")?;
    std::io::stdout().flush()?;
    std::io::stdin().read_line(&mut String::new())?;
    Ok(())
}

type Columns = Vec<(String, String, bool)>;

async fn seed_table(
    writer: &IcebergWriter,
    name: &str,
    fields: &[&str],
    size: usize,
) -> Result<Columns> {
    let columns: Columns = fields
        .iter()
        .map(|&field| {
            let ty = match field {
                "id" | "customer_id" | "region_id" | "tenant" | "amount" | "parent_id" => "long",
                _ => "string",
            };
            (field.into(), ty.into(), false)
        })
        .collect();
    // Let the shared fixture create the table. Use small, explicit row groups
    // here so even the dimension tables exercise Parquet pruning.
    writer.seed("bench", name, &columns, &[]).await;
    let catalog = writer.sql_catalog().await;
    let ident = TableIdent::new(NamespaceIdent::new("bench".into()), name.into());
    for file in 0..4 {
        let table = catalog.load_table(&ident).await?;
        let schema = table.metadata().current_schema().clone();
        let arrow = Arc::new(iceberg::arrow::schema_to_arrow_schema(&schema)?);
        let start = i64::try_from(file * size)?;
        let ids = start..start + i64::try_from(size)?;
        let arrays = fields
            .iter()
            .map(|&field| -> ArrayRef {
                let values = ids.clone().map(|id| match field {
                    "customer_id" => id.rem_euclid(4096),
                    "region_id" => id.rem_euclid(512),
                    "tenant" => id.div_euclid(2048),
                    "amount" => (id * 73).rem_euclid(10007),
                    "parent_id" => id.div_euclid(2),
                    _ => id,
                });
                match field {
                    "id" | "customer_id" | "region_id" | "tenant" | "amount" | "parent_id" => {
                        Arc::new(Int64Array::from_iter_values(values))
                    }
                    _ => Arc::new(StringArray::from_iter_values(
                        ids.clone().map(|i| format!("{field}-{i:08}-warehouse")),
                    )),
                }
            })
            .collect();
        let batch = RecordBatch::try_new(arrow, arrays)?;
        let props = WriterProperties::builder()
            .set_max_row_group_row_count(Some(size.div_euclid(4)))
            .build();
        let rolling = RollingFileWriterBuilder::new_with_default_file_size(
            ParquetWriterBuilder::new(props, schema),
            table.file_io().clone(),
            DefaultLocationGenerator::new(table.metadata())?,
            DefaultFileNameGenerator::new(
                format!("{name}-{file}"),
                None,
                iceberg::spec::DataFileFormat::Parquet,
            ),
        );
        let mut output = DataFileWriterBuilder::new(rolling).build(None).await?;
        output.write(batch).await?;
        let tx = Transaction::new(&table);
        tx.fast_append()
            .add_data_files(output.close().await?)
            .apply(tx)?
            .commit(&catalog)
            .await?;
    }
    Ok(columns)
}
