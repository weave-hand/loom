#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::panic,
    reason = "shared fixture-test support library, not a production path"
)]
//! Shared seed helpers for the worker fixture-test family (`road-terminal-rpc-failures`,
//! #704): the `(id: Long, val: Long)` column specs and Arrow batch builders, and the
//! canonical lineage event, previously hand-copied between
//! `stream_consolidate_job.rs` and `flush_refusal_abandons.rs`. Follows the house
//! pattern of `//src/services/query-api:e2e-support` — a `rust_library` whose
//! `crate_root` is a `tests/*.rs` file, consumed only from within this BUCK package.

use std::sync::Arc;

use arrow_array::{Int64Array, RecordBatch};
use arrow_schema::{DataType, Field, Schema};
use control_plane_core::{ColumnSpec, EventType, LineageEvent, RunId};

/// The `id: long` column spec the `(id, val)` fixture tables land.
pub fn id_spec() -> ColumnSpec {
    ColumnSpec {
        name: "id".to_string(),
        ty: "long".to_string(),
        nullable: false,
    }
}

/// The `val: long` column spec the `(id, val)` fixture tables land.
pub fn val_spec() -> ColumnSpec {
    ColumnSpec {
        name: "val".to_string(),
        ty: "long".to_string(),
        nullable: false,
    }
}

/// A one-row `(id: Int64, val: Int64)` Arrow batch.
pub fn full_row_batch(id: i64, val: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![id])),
            Arc::new(Int64Array::from(vec![val])),
        ],
    )
    .expect("full row batch")
}

/// A one-row `(id: Int64)` Arrow batch — the identity-only projection some CDC
/// lookups key on.
pub fn id_batch(v: i64) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(vec![v]))]).expect("id batch")
}

/// A multi-row `(id: Int64, val: Int64)` Arrow batch, in row order — the
/// `full_row_batch` shape generalized to N rows for callers that need several
/// rows in one write (e.g. one inline-append round landing two CDC identities).
pub fn rows_batch(rows: &[(i64, i64)]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new("val", DataType::Int64, false),
    ]));
    let ids: Vec<i64> = rows.iter().map(|(id, _)| *id).collect();
    let vals: Vec<i64> = rows.iter().map(|(_, v)| *v).collect();
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids)),
            Arc::new(Int64Array::from(vals)),
        ],
    )
    .expect("rows batch")
}

/// A minimal Complete lineage event with no inputs/outputs, tagged with `source`
/// so each test's payload still identifies which test wrote it.
pub fn lin(source: &str) -> LineageEvent {
    LineageEvent {
        run_id: RunId(uuid::Uuid::new_v4()),
        event_type: EventType::Complete,
        event_time: time::OffsetDateTime::now_utc(),
        inputs: vec![],
        outputs: vec![],
        payload: serde_json::json!({ "source": source }),
    }
}
