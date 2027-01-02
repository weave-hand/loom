//! Per-bucket row partitioning for compaction: splits a compaction's fetched
//! record batches row-wise by their `loom_bucket` value, so each coalesced
//! output Parquet file ends up single-bucket. A single input file already
//! spans buckets, which is why this partitions ROWS, not files.

use std::collections::{BTreeMap, BTreeSet};

use arrow::array::{Array, BooleanArray, Int32Array, RecordBatch};
use arrow::compute::filter_record_batch;
use arrow::error::ArrowError;

/// The CDC framing column carrying a row's bucket assignment. The worker
/// cannot reach the control-plane's authoritative `framing_column_specs()`
/// (`worker-bin` must keep zero Postgres in its dep closure), so this is a
/// second copy of the column name — kept as a single named constant rather
/// than a repeated literal to limit the drift risk to one place.
pub const BUCKET_COLUMN: &str = "loom_bucket";

/// One bucket's worth of rows, as the (possibly multiple) batch slices that
/// carry them, in input order.
#[derive(Debug)]
pub struct BucketGroup {
    pub bucket: Option<i32>,
    pub batches: Vec<RecordBatch>,
}

impl BucketGroup {
    /// A single path segment (no `/`) identifying this group's output
    /// directory, derived from a caller-supplied `run_id`.
    pub fn dir_segment(&self, run_id: &str) -> String {
        match self.bucket {
            Some(b) => format!("{run_id}-b{b}"),
            None => format!("{run_id}-bnull"),
        }
    }
}

/// Resolve `batch`'s `BUCKET_COLUMN` and downcast it to `Int32Array`.
///
/// `Err(ArrowError::SchemaError)` when the column is absent or is not
/// `Int32`, never a panic.
fn bucket_column(batch: &RecordBatch) -> Result<&Int32Array, ArrowError> {
    let bucket_idx = batch
        .schema()
        .index_of(BUCKET_COLUMN)
        .map_err(|e| ArrowError::SchemaError(format!("missing {BUCKET_COLUMN} column: {e}")))?;
    batch
        .column(bucket_idx)
        .as_any()
        .downcast_ref::<Int32Array>()
        .ok_or_else(|| ArrowError::SchemaError(format!("{BUCKET_COLUMN} is not Int32")))
}

/// The distinct non-null bucket values present in `col`, plus whether any
/// NULL is present.
fn distinct_buckets(col: &Int32Array) -> (BTreeSet<i32>, bool) {
    let mut distinct_non_null: BTreeSet<i32> = BTreeSet::new();
    let mut has_null = false;
    for i in 0..col.len() {
        if col.is_null(i) {
            has_null = true;
        } else {
            distinct_non_null.insert(col.value(i));
        }
    }
    (distinct_non_null, has_null)
}

/// Slice `batch` down to the rows whose `col` value matches `want`
/// (`Some(v)` for bucket `v`, `None` for the NULL bucket), dropping the
/// slice entirely when it has zero rows.
fn slice_matching(
    batch: &RecordBatch,
    col: &Int32Array,
    want: Option<i32>,
) -> Result<Option<RecordBatch>, ArrowError> {
    let mask: BooleanArray = (0..col.len())
        .map(|i| {
            Some(match want {
                Some(v) => !col.is_null(i) && col.value(i) == v,
                None => col.is_null(i),
            })
        })
        .collect();
    let slice = filter_record_batch(batch, &mask)?;
    if slice.num_rows() > 0 {
        Ok(Some(slice))
    } else {
        Ok(None)
    }
}

/// Partition `batches` row-wise by their `BUCKET_COLUMN` value.
///
/// Returns `Ok(None)` when `batches` is empty, or when the first batch's
/// schema has no `BUCKET_COLUMN` field (an unframed table) — the caller then
/// writes the batches undivided, as today. Otherwise returns one group per
/// distinct bucket value present, ascending by bucket with the NULL group
/// last; row order is preserved within a group and input batch order is
/// preserved across it. A per-batch slice with zero matching rows is omitted
/// from its group's `batches`; no group is ever empty.
///
/// A `BUCKET_COLUMN` that is not `Int32` is an `Err(ArrowError::SchemaError)`,
/// never a panic.
pub fn partition_by_bucket(
    batches: &[RecordBatch],
) -> Result<Option<Vec<BucketGroup>>, ArrowError> {
    let Some(first) = batches.first() else {
        return Ok(None);
    };
    if first.schema().index_of(BUCKET_COLUMN).is_err() {
        return Ok(None);
    }

    // None's Ord places it first, but the NULL group belongs last, so the
    // non-null buckets are grouped in a BTreeMap<i32, _> (ascending) and the
    // NULL rows are accumulated separately, then concatenated after.
    let mut by_bucket: BTreeMap<i32, Vec<RecordBatch>> = BTreeMap::new();
    let mut null_batches: Vec<RecordBatch> = Vec::new();

    for batch in batches {
        let bucket_col = bucket_column(batch)?;
        let (distinct_non_null, has_null) = distinct_buckets(bucket_col);

        for v in distinct_non_null {
            if let Some(slice) = slice_matching(batch, bucket_col, Some(v))? {
                by_bucket.entry(v).or_default().push(slice);
            }
        }

        if has_null && let Some(slice) = slice_matching(batch, bucket_col, None)? {
            null_batches.push(slice);
        }
    }

    let mut groups: Vec<BucketGroup> = by_bucket
        .into_iter()
        .map(|(bucket, batches)| BucketGroup {
            bucket: Some(bucket),
            batches,
        })
        .collect();
    if !null_batches.is_empty() {
        groups.push(BucketGroup {
            bucket: None,
            batches: null_batches,
        });
    }

    Ok(Some(groups))
}
