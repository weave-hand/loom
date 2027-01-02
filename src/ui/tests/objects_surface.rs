//! Unit tests for the pure Objects-surface logic in `loom_ui_core::objects`: page
//! accumulation, the list query, the row/identity/field projections, and the list
//! pane's state selectors — which carry the empty/loading/error behaviour that the
//! component itself cannot be tested for (buck2's runner has no DOM, and the
//! component harness cannot reach the `app` crate).

use loom_ui_core::{
    ObjectsFooter, ObjectsListState, ObjectsPage, object_fields, object_index, object_ref,
    object_row_cells, objects_footer, objects_list_state, objects_page_query, parse_objects_page,
};
use serde_json::{Map, Value, json};

fn row(v: Value) -> Map<String, Value> {
    serde_json::from_value(v).expect("object literal")
}

#[test]
fn the_list_query_carries_the_limit_and_an_encoded_cursor() {
    assert_eq!(objects_page_query(50, None), "?limit=50");
    assert_eq!(
        objects_page_query(1, Some("cur42")),
        "?limit=1&cursor=cur42"
    );
    // The cursor is opaque server data arriving back through the URL: it must not be
    // able to inject another parameter into loom's own request.
    assert_eq!(
        objects_page_query(50, Some("a&b=c")),
        "?limit=50&cursor=a%26b%3Dc"
    );
    assert_eq!(
        objects_page_query(50, Some("")),
        "?limit=50",
        "an empty cursor is no cursor"
    );
}

#[test]
fn load_more_appends_rather_than_replaces() {
    let first = parse_objects_page(&json!({
        "objects": [ {"id": 1, "region": "CA"} ], "next": "cur1"
    }));
    let second = parse_objects_page(&json!({
        "objects": [ {"id": 2, "region": "NY"} ], "next": Value::Null
    }));
    let merged = first.appended(&second);
    assert_eq!(merged.rows.len(), 2, "the first page's rows are kept");
    assert_eq!(
        merged.rows.first().and_then(|r| r.get("id")),
        Some(&json!(1))
    );
    assert_eq!(
        merged.rows.get(1).and_then(|r| r.get("id")),
        Some(&json!(2))
    );
    assert_eq!(merged.next, None, "the newest page's cursor wins");
    assert_eq!(
        first.rows.len(),
        1,
        "appending does not mutate the accumulator"
    );
}

#[test]
fn appending_onto_an_empty_accumulator_is_the_first_page() {
    let page = parse_objects_page(&json!({ "objects": [ {"id": 7} ], "next": "c" }));
    assert_eq!(ObjectsPage::default().appended(&page), page);
}

#[test]
fn row_cells_follow_the_column_order_and_blank_missing_keys() {
    let columns = vec!["region".to_string(), "id".to_string(), "note".to_string()];
    let cells = object_row_cells(&row(json!({"id": 1, "region": "CA"})), &columns);
    assert_eq!(
        cells,
        vec!["CA", "1", ""],
        "the caller's column order wins over the map's own (sorted) key order"
    );
}

#[test]
fn an_object_is_referenced_and_found_by_its_identity_value() {
    let rows = vec![
        row(json!({"id": 1, "region": "CA"})),
        row(json!({"id": 2, "region": "NY"})),
    ];
    assert_eq!(
        rows.first().and_then(|r| object_ref(r, "id")),
        Some("1".to_string())
    );
    assert_eq!(object_index(&rows, "id", "2"), Some(1));
    assert_eq!(object_index(&rows, "id", "99"), None, "not on this page");
    // A type with no usable identity column cannot address a row.
    assert_eq!(rows.first().and_then(|r| object_ref(r, "nope")), None);
    assert_eq!(object_index(&rows, "nope", "1"), None);
}

#[test]
fn a_null_identity_cannot_address_a_row() {
    let rows = vec![row(json!({"id": Value::Null}))];
    assert_eq!(rows.first().and_then(|r| object_ref(r, "id")), None);
    assert_eq!(object_index(&rows, "id", ""), None);
}

#[test]
fn drawer_fields_are_every_property_in_sorted_key_order() {
    // loom's serde_json has no `preserve_order`, so Map is a BTreeMap and keys come
    // back sorted — NOT in wire order. The literal below is deliberately written out
    // of order so this pins the real behaviour instead of restating the input.
    let fields = object_fields(&row(json!({"region": "CA", "id": 1, "alpha": true})));
    assert_eq!(
        fields,
        vec![
            ("alpha".to_string(), "true".to_string()),
            ("id".to_string(), "1".to_string()),
            ("region".to_string(), "CA".to_string()),
        ]
    );
    assert!(object_fields(&Map::new()).is_empty());
}

#[test]
fn the_list_pane_reports_every_state() {
    // No type picked yet — before any fetch has a reason to run.
    assert_eq!(
        objects_list_state(false, false, None, 0),
        ObjectsListState::NoType
    );
    // First load of a picked type.
    assert_eq!(
        objects_list_state(true, true, None, 0),
        ObjectsListState::Loading
    );
    // The type has no instances.
    assert_eq!(
        objects_list_state(true, false, None, 0),
        ObjectsListState::Empty
    );
    // The first load failed.
    assert_eq!(
        objects_list_state(true, false, Some("boom"), 0),
        ObjectsListState::Error("boom".to_string())
    );
    // Rows loaded.
    assert_eq!(
        objects_list_state(true, false, None, 2),
        ObjectsListState::Rows
    );
}

#[test]
fn rows_from_a_previous_type_are_not_shown_once_the_selection_is_gone() {
    // Leaving the surface clears the selection; a page that was already loaded (or
    // one whose response lands late) must not render as a table belonging to nothing.
    assert_eq!(
        objects_list_state(false, false, None, 50),
        ObjectsListState::NoType
    );
}

#[test]
fn loaded_rows_are_never_replaced_by_a_load_more_failure_or_spinner() {
    // The whole point of accumulating pages: a failed or in-flight `Load more` must
    // not blank the table the user already has.
    assert_eq!(
        objects_list_state(true, true, None, 2),
        ObjectsListState::Rows
    );
    assert_eq!(
        objects_list_state(true, false, Some("boom"), 2),
        ObjectsListState::Rows
    );
    // …it is reported under the table instead.
    assert_eq!(objects_footer(true, None, true), ObjectsFooter::Loading);
    assert_eq!(
        objects_footer(false, Some("boom"), true),
        ObjectsFooter::Error("boom".to_string())
    );
    assert_eq!(objects_footer(false, None, true), ObjectsFooter::LoadMore);
    assert_eq!(
        objects_footer(false, None, false),
        ObjectsFooter::Nothing,
        "the last page offers nothing to load"
    );
}
