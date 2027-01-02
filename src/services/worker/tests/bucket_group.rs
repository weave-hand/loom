//! Tests for the per-bucket row-partitioning primitive (`worker::bucket_group`):
//! splits a compaction's fetched record batches row-wise by their
//! `loom_bucket` value, so each coalesced output file ends up single-bucket.

use std::sync::Arc;

use arrow::array::{Array, Int32Array, Int64Array, RecordBatch};
use arrow::datatypes::{DataType, Field, Schema};
use worker::bucket_group::{BUCKET_COLUMN, partition_by_bucket};

/// A batch over `[id: Int64 non-null, loom_bucket: Int32 nullable]`.
fn framed(ids: &[i64], buckets: &[Option<i32>]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(BUCKET_COLUMN, DataType::Int32, true),
    ]));
    RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(ids.to_vec())),
            Arc::new(Int32Array::from(buckets.to_vec())),
        ],
    )
    .expect("valid framed batch")
}

/// A batch over `[id: Int64 non-null]` — no framing column.
fn unframed(ids: &[i64]) -> RecordBatch {
    let schema = Arc::new(Schema::new(vec![Field::new("id", DataType::Int64, false)]));
    RecordBatch::try_new(schema, vec![Arc::new(Int64Array::from(ids.to_vec()))])
        .expect("valid unframed batch")
}

fn ids_of(b: &RecordBatch) -> Vec<i64> {
    b.column(0)
        .as_any()
        .downcast_ref::<Int64Array>()
        .expect("id column is Int64")
        .iter()
        .map(|v| v.expect("id is non-null"))
        .collect()
}

#[test]
fn an_empty_batch_slice_yields_none() {
    let result = partition_by_bucket(&[]).expect("no error on empty slice");
    assert!(result.is_none());
}

#[test]
fn unframed_schema_yields_none() {
    let batches = [unframed(&[1, 2, 3])];
    let result = partition_by_bucket(&batches).expect("no error on unframed schema");
    assert!(result.is_none());
}

#[test]
fn one_batch_spanning_two_buckets_splits_row_wise() {
    let batches = [framed(&[1, 2, 3, 4], &[Some(0), Some(1), Some(0), Some(1)])];
    let groups = partition_by_bucket(&batches)
        .expect("no error")
        .expect("framed schema yields groups");

    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].bucket, Some(0));
    let ids: Vec<i64> = groups[0].batches.iter().flat_map(ids_of).collect();
    assert_eq!(ids, vec![1, 3]);
    assert_eq!(groups[1].bucket, Some(1));
    let ids: Vec<i64> = groups[1].batches.iter().flat_map(ids_of).collect();
    assert_eq!(ids, vec![2, 4]);
}

#[test]
fn a_single_shared_bucket_yields_one_group_with_all_rows() {
    let batches = [framed(&[1, 2, 3], &[Some(0), Some(0), Some(0)])];
    let groups = partition_by_bucket(&batches)
        .expect("no error")
        .expect("framed schema yields groups");

    assert_eq!(groups.len(), 1);
    assert_eq!(groups[0].bucket, Some(0));
    let ids: Vec<i64> = groups[0].batches.iter().flat_map(ids_of).collect();
    assert_eq!(ids, vec![1, 2, 3]);
}

#[test]
fn groups_merge_across_batches_in_batch_order() {
    let batches = [
        framed(&[1, 2], &[Some(0), Some(1)]),
        framed(&[3, 4], &[Some(1), Some(0)]),
    ];
    let groups = partition_by_bucket(&batches)
        .expect("no error")
        .expect("framed schema yields groups");

    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].bucket, Some(0));
    let ids: Vec<i64> = groups[0].batches.iter().flat_map(ids_of).collect();
    assert_eq!(ids, vec![1, 4]);
    assert_eq!(groups[1].bucket, Some(1));
    let ids: Vec<i64> = groups[1].batches.iter().flat_map(ids_of).collect();
    assert_eq!(ids, vec![2, 3]);
}

#[test]
fn null_bucket_rows_form_their_own_last_group() {
    let batches = [framed(&[1, 2, 3], &[Some(1), None, Some(0)])];
    let groups = partition_by_bucket(&batches)
        .expect("no error")
        .expect("framed schema yields groups");

    let buckets: Vec<Option<i32>> = groups.iter().map(|g| g.bucket).collect();
    assert_eq!(buckets, vec![Some(0), Some(1), None]);
}

#[test]
fn batches_with_no_rows_for_a_bucket_are_dropped() {
    let batches = [framed(&[1], &[Some(0)]), framed(&[2], &[Some(1)])];
    let groups = partition_by_bucket(&batches)
        .expect("no error")
        .expect("framed schema yields groups");

    assert_eq!(groups.len(), 2);
    assert_eq!(groups[0].batches.len(), 1);
    assert_eq!(groups[1].batches.len(), 1);
}

#[test]
fn groups_are_ascending_by_bucket() {
    let batches = [framed(&[1, 2, 3, 4], &[Some(3), Some(1), Some(2), Some(0)])];
    let groups = partition_by_bucket(&batches)
        .expect("no error")
        .expect("framed schema yields groups");

    let buckets: Vec<Option<i32>> = groups.iter().map(|g| g.bucket).collect();
    assert_eq!(buckets, vec![Some(0), Some(1), Some(2), Some(3)]);
}

#[test]
fn a_non_int32_bucket_column_is_an_error() {
    let schema = Arc::new(Schema::new(vec![
        Field::new("id", DataType::Int64, false),
        Field::new(BUCKET_COLUMN, DataType::Int64, true),
    ]));
    let batch = RecordBatch::try_new(
        schema,
        vec![
            Arc::new(Int64Array::from(vec![1, 2])),
            Arc::new(Int64Array::from(vec![Some(0_i64), Some(1_i64)])),
        ],
    )
    .expect("valid batch with wrong-typed bucket column");

    let err = partition_by_bucket(&[batch]).expect_err("non-Int32 bucket column is an error");
    assert!(matches!(err, arrow::error::ArrowError::SchemaError(_)));
}

#[test]
fn dir_segment_is_a_single_path_segment() {
    use worker::bucket_group::BucketGroup;

    let some = BucketGroup {
        bucket: Some(3),
        batches: vec![],
    };
    assert_eq!(some.dir_segment("run"), "run-b3");
    assert!(!some.dir_segment("run").contains('/'));

    let none = BucketGroup {
        bucket: None,
        batches: vec![],
    };
    assert_eq!(none.dir_segment("run"), "run-bnull");
    assert!(!none.dir_segment("run").contains('/'));
}
