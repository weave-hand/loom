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
        let bucket_idx = batch
            .schema()
            .index_of(BUCKET_COLUMN)
            .map_err(|e| ArrowError::SchemaError(format!("missing {BUCKET_COLUMN} column: {e}")))?;
        let bucket_col = batch
            .column(bucket_idx)
            .as_any()
            .downcast_ref::<Int32Array>()
            .ok_or_else(|| ArrowError::SchemaError(format!("{BUCKET_COLUMN} is not Int32")))?;

        // Collect the distinct bucket values (plus a null flag) present in
        // this batch; masks are built per-value below.
        let mut distinct_non_null: BTreeSet<i32> = BTreeSet::new();
        let mut has_null = false;
        for i in 0..bucket_col.len() {
            if bucket_col.is_null(i) {
                has_null = true;
            } else {
                distinct_non_null.insert(bucket_col.value(i));
            }
        }

        for v in distinct_non_null {
            let mask: BooleanArray = (0..bucket_col.len())
                .map(|i| Some(!bucket_col.is_null(i) && bucket_col.value(i) == v))
                .collect();
            let slice = filter_record_batch(batch, &mask)?;
            if slice.num_rows() > 0 {
                by_bucket.entry(v).or_default().push(slice);
            }
        }

        if has_null {
            let mask: BooleanArray = (0..bucket_col.len())
                .map(|i| Some(bucket_col.is_null(i)))
                .collect();
            let slice = filter_record_batch(batch, &mask)?;
            if slice.num_rows() > 0 {
                null_batches.push(slice);
            }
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
