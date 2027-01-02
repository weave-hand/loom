//! Unit coverage for `commit_error`, the boundary classifier between the catalog's
//! lost-table-identity refusal and every other commit error. Pure logic, no fixture:
//! both tests build a real `iceberg::Error` and check how `commit_error` classifies
//! it, never asserting on the shared constant's literal text (producer and consumer
//! both read `TABLE_IDENTITY_LOST_PREFIX`, so that would restate a constant and
//! protect nothing).

use control_plane_core::ControlPlaneError;
use iceberg::{NamespaceIdent, TableIdent};

use control_plane_postgres::iceberg_sql_catalog::{
    TABLE_IDENTITY_LOST_PREFIX, commit_error, table_identity_lost_error,
};

#[test]
fn the_lost_identity_refusal_classifies_as_a_conflict() {
    let ident = TableIdent::new(NamespaceIdent::new("s".to_string()), "t".to_string());
    let e = table_identity_lost_error(&ident, "metadata uuid changed");
    match commit_error(e) {
        ControlPlaneError::Conflict(m) => {
            assert!(m.contains(TABLE_IDENTITY_LOST_PREFIX), "got: {m}");
            assert!(
                m.contains("was dropped or recreated during the write"),
                "got: {m}"
            );
            assert!(m.contains("s.t"), "the message must name the table: {m}");
            assert!(
                m.starts_with(TABLE_IDENTITY_LOST_PREFIX),
                "the Conflict message must START at the prefix — ingest echoes it \
                 verbatim to HTTP clients: {m}"
            );
            assert!(
                !m.contains("PreconditionFailed"),
                "the vendored crate's ErrorKind name must not reach an API client: {m}"
            );
        }
        other => panic!("expected Conflict, got {other:?}"),
    }
}

#[test]
fn every_other_commit_error_still_boxes_as_backend() {
    let e = iceberg::Error::new(
        iceberg::ErrorKind::CatalogCommitConflicts,
        "Commit conflicted for table: s.t",
    );
    assert!(
        matches!(commit_error(e), ControlPlaneError::Backend(_)),
        "a lost CAS must keep its Backend classification — the retry loops key on the \
         iceberg kind, and reclassifying it would change unrelated error paths"
    );
}
