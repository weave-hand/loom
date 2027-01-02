//! Pure logic for the **Objects** surface: the `GET /objects/{type}` wire decode,
//! cursor-page accumulation, the row/identity/field projections the `ObjectsList`
//! and `ObjectsDrawer` components render, and the list pane's state selectors. No
//! web-sys — this is `rust_test`-able on the host, which is the only place the
//! surface's behaviour can be asserted (buck2's runner has no DOM, and the component
//! harness cannot reach the `app` crate where the components live).
//!
//! The surface has **two** selection levels: the type (the route's `selection`) and
//! one instance within it (the route's `?obj=`, an identity *property value*). A
//! type's instance columns are not known up front — they are the key union of the
//! loaded page ([`columns_from_objects`]) — so every projection here is driven by the
//! data, not by a declared schema.
//!
//! Key order note: loom's `serde_json` is built without `preserve_order`, so every
//! [`serde_json::Map`] here is a `BTreeMap` and iterates its keys **sorted**, not in
//! wire order.

use serde_json::{Map, Value};

/// One page of a governed object read: the decoded rows plus the forward cursor
/// (`None` = last page). Mirrors the `{ "objects": [...], "next": ... }` wire shape.
/// Also serves as the surface's **accumulator** — `Load more` folds each new page in
/// with [`ObjectsPage::appended`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct ObjectsPage {
    pub rows: Vec<Map<String, Value>>,
    pub next: Option<String>,
}

impl ObjectsPage {
    /// This accumulator with `page`'s rows appended and `page`'s cursor adopted.
    /// Appending (not replacing) is what makes `Load more` extend the table; the
    /// newest page's `next` is authoritative, so a `None` ends pagination.
    #[must_use]
    pub fn appended(&self, page: &ObjectsPage) -> ObjectsPage {
        let mut rows = self.rows.clone();
        rows.extend(page.rows.iter().cloned());
        ObjectsPage {
            rows,
            next: page.next.clone(),
        }
    }
}

/// Parse the `GET /objects/{type}` envelope. Total: missing/!array `objects` → no
/// rows; non-object members are skipped; missing/null `next` → `None`.
#[must_use]
pub fn parse_objects_page(body: &Value) -> ObjectsPage {
    let rows = body
        .get("objects")
        .and_then(Value::as_array)
        .map(|arr| arr.iter().filter_map(|v| v.as_object().cloned()).collect())
        .unwrap_or_default();
    let next = body
        .get("next")
        .and_then(Value::as_str)
        .map(ToOwned::to_owned);
    ObjectsPage { rows, next }
}

/// The union of object keys across `rows` — first-seen across rows, and sorted
/// within each row (loom's `serde_json` has no `preserve_order`, so a row's own key
/// iteration is a `BTreeMap`'s). Stable table columns either way.
#[must_use]
pub fn columns_from_objects(rows: &[Map<String, Value>]) -> Vec<String> {
    let mut cols = Vec::new();
    for row in rows {
        for k in row.keys() {
            if !cols.iter().any(|c| c == k) {
                cols.push(k.clone());
            }
        }
    }
    cols
}

/// Render a JSON value for a table cell / drawer field. Total, display-only.
#[must_use]
pub fn cell_to_string(v: &Value) -> String {
    match v {
        Value::Null => String::new(),
        Value::String(s) => s.clone(),
        Value::Bool(_) | Value::Number(_) => v.to_string(),
        Value::Array(_) | Value::Object(_) => serde_json::to_string(v).unwrap_or_default(),
    }
}

/// The `GET /objects/{type}` query string for one page: `?limit=N` plus the forward
/// `cursor` when continuing. The cursor is opaque server data that arrives back
/// through the URL fragment, so it is percent-encoded on the way out — an unencoded
/// `&`/`=` would inject extra parameters into loom's own request (the same hazard
/// `dataset_list_query` guards for `?project=`).
#[must_use]
pub fn objects_page_query(limit: u32, cursor: Option<&str>) -> String {
    let mut q = format!("?limit={limit}");
    if let Some(c) = cursor.filter(|c| !c.is_empty()) {
        q.push_str("&cursor=");
        q.push_str(&crate::route::pct_encode(c));
    }
    q
}

/// `row`'s display cells in `columns` order — a key the row does not carry renders
/// blank, because the columns are the union across the page and rows are sparse.
#[must_use]
pub fn object_row_cells(row: &Map<String, Value>, columns: &[String]) -> Vec<String> {
    columns
        .iter()
        .map(|c| row.get(c).map(cell_to_string).unwrap_or_default())
        .collect()
}

/// The `?obj=` value addressing `row`: the display string of its `identity`
/// property. `None` when the row carries no such property or its value is null —
/// such a row cannot be deep-linked (and a type with no declared identity has no
/// addressable instances at all).
#[must_use]
pub fn object_ref(row: &Map<String, Value>, identity: &str) -> Option<String> {
    match row.get(identity) {
        None | Some(Value::Null) => None,
        Some(v) => Some(cell_to_string(v)),
    }
}

/// The index in `rows` of the object whose `identity` property displays as `obj` —
/// what the table highlights and the drawer renders. `None` when the object is not in
/// the loaded pages (a deep link past the first page), mirroring how the Ontology
/// drawer gates on the type being present rather than showing a permanent "Loading…".
#[must_use]
pub fn object_index(rows: &[Map<String, Value>], identity: &str, obj: &str) -> Option<usize> {
    rows.iter()
        .position(|r| object_ref(r, identity).as_deref() == Some(obj))
}

/// The drawer's field list: `(property, display value)` for every key on the object,
/// in sorted key order (see this module's key-order note).
#[must_use]
pub fn object_fields(row: &Map<String, Value>) -> Vec<(String, String)> {
    row.iter()
        .map(|(k, v)| (k.clone(), cell_to_string(v)))
        .collect()
}

/// What the Objects list pane renders in place of the instance table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectsListState {
    /// No type picked yet — nothing has been asked for.
    NoType,
    /// The picked type's first page is in flight.
    Loading,
    /// The picked type has no instances.
    Empty,
    /// The first page failed.
    Error(String),
    /// Rows are loaded; render the table.
    Rows,
}

/// Decide what the list pane shows. `NoType` wins first — rows left over from a
/// previously selected type belong to nothing once the selection is gone. After that,
/// **loaded rows win**: once a page has arrived, a later `Load more` that is in flight
/// or has failed must not blank the table the user already has — that state is
/// reported by [`objects_footer`] underneath it instead.
#[must_use]
pub fn objects_list_state(
    has_type: bool,
    loading: bool,
    error: Option<&str>,
    row_count: usize,
) -> ObjectsListState {
    if !has_type {
        ObjectsListState::NoType
    } else if row_count > 0 {
        ObjectsListState::Rows
    } else if let Some(e) = error {
        ObjectsListState::Error(e.to_string())
    } else if loading {
        ObjectsListState::Loading
    } else {
        ObjectsListState::Empty
    }
}

/// The control strip under a loaded instance table.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ObjectsFooter {
    /// Last page, nothing in flight — no control.
    Nothing,
    /// A `Load more` is in flight.
    Loading,
    /// The last `Load more` failed; the loaded rows stay put.
    Error(String),
    /// A forward cursor exists — offer `Load more`.
    LoadMore,
}

/// Decide what sits under the table. Mirrors [`objects_list_state`]'s contract from
/// the other side: this is where a `Load more`'s progress and failure surface.
#[must_use]
pub fn objects_footer(loading: bool, error: Option<&str>, has_more: bool) -> ObjectsFooter {
    if loading {
        ObjectsFooter::Loading
    } else if let Some(e) = error {
        ObjectsFooter::Error(e.to_string())
    } else if has_more {
        ObjectsFooter::LoadMore
    } else {
        ObjectsFooter::Nothing
    }
}
