//! The Objects surface as an **instance browser** — the counterpart to Ontology,
//! which browses the semantic *model*. Two presentational components: `ObjectsList`
//! (a type picker plus a cursor-paged `DataTable` of that type's instances) fills the
//! Shell's `list` slot, and `ObjectsDrawer` (a single Object tab over one instance's
//! fields) fills its `drawer` slot. A type has no declared column list in the UI, so
//! the table's columns are the key union of the loaded page
//! (`loom_ui_core::columns_from_objects`) and each cell is rendered by
//! `cell_to_string`.
//!
//! Which of empty/loading/error/rows to render is decided by
//! `loom_ui_core::{objects_list_state, objects_footer}` and arrives as a prop — the
//! branching is unit-tested there because component rendering is not `rust_test`-able
//! (no DOM in buck2's runner). All interactive state and load effects live in
//! `Workspace` (`main.rs`).

use loom_ui_components::{Button, Column, DataTable, Panel, TabItem, TableRow, Tabs};
use loom_ui_core::{Align, ButtonVariant, ObjectsFooter, ObjectsListState};
use stylist::yew::styled_component;
use yew::prelude::*;

/// One instance row, already projected to display strings in column order by
/// `loom_ui_core::object_row_cells`.
#[derive(Clone, PartialEq)]
pub struct ObjectTableRow {
    pub values: Vec<String>,
}

impl TableRow for ObjectTableRow {
    fn cells(&self) -> Vec<Html> {
        self.values
            .iter()
            .map(|v| html! { <span>{ v.clone() }</span> })
            .collect()
    }
}

/// The table header: one start-aligned column per discovered property. Types are not
/// known to the UI, so there is nothing to right-align numerics by.
fn object_columns(columns: &[String]) -> Vec<Column> {
    columns
        .iter()
        .map(|c| Column {
            label: AttrValue::from(c.clone()),
            align: Align::Start,
        })
        .collect()
}

#[derive(Properties, PartialEq)]
pub struct ObjectsListProps {
    /// Every ontology type name (the picker's options).
    pub types: Vec<String>,
    /// The picked type, or `None` before one is picked.
    pub active_type: Option<String>,
    pub on_type: Callback<String>,
    /// The loaded page's column union.
    pub columns: Vec<String>,
    pub rows: Vec<ObjectTableRow>,
    pub state: ObjectsListState,
    pub footer: ObjectsFooter,
    pub on_more: Callback<()>,
    pub selected: Option<usize>,
    pub on_row: Callback<usize>,
}

/// The type picker (a chip per object type) plus the picked type's instance table.
#[styled_component(ObjectsList)]
pub fn objects_list(props: &ObjectsListProps) -> Html {
    let cls = css!(
        r#"
        .types { display: flex; flex-wrap: wrap; gap: 6px; margin-bottom: 10px; }
        .chip { padding: 3px 10px; border-radius: 999px; font-size: 12px;
                border: 1px solid var(--loom-border); background: transparent;
                color: var(--loom-text-mut); cursor: pointer; }
        .chip.active { border-color: var(--loom-accent); color: var(--loom-accent); }
        .more { margin-top: 10px; }
    "#
    );

    let picker = html! {
        <div class="types">
            { for props.types.iter().map(|name| {
                let active = props.active_type.as_deref() == Some(name.as_str());
                let on_type = props.on_type.clone();
                let pick = name.clone();
                let onclick = Callback::from(move |_: MouseEvent| on_type.emit(pick.clone()));
                html! {
                    <button class={classes!("chip", active.then_some("active"))} {onclick}>
                        { name.clone() }
                    </button>
                }
            }) }
        </div>
    };

    let on_more = props.on_more.clone();
    let footer = match &props.footer {
        ObjectsFooter::Nothing => Html::default(),
        ObjectsFooter::Loading => html! { <p>{ "Loading…" }</p> },
        ObjectsFooter::Error(m) => html! { <p class="error">{ m.clone() }</p> },
        ObjectsFooter::LoadMore => html! {
            <Button variant={ButtonVariant::Secondary}
                onclick={Callback::from(move |_: MouseEvent| on_more.emit(()))}>
                { "Load more" }
            </Button>
        },
    };

    let body = match &props.state {
        ObjectsListState::NoType => html! { <p>{ "Pick an object type." }</p> },
        ObjectsListState::Loading => html! { <p>{ "Loading…" }</p> },
        ObjectsListState::Empty => html! { <p>{ "No objects." }</p> },
        ObjectsListState::Error(m) => html! { <p class="error">{ m.clone() }</p> },
        ObjectsListState::Rows => html! {
            <>
                <DataTable<ObjectTableRow>
                    columns={object_columns(&props.columns)}
                    rows={props.rows.clone()}
                    selected={props.selected}
                    onrow={props.on_row.clone()}
                />
                <div class="more">{ footer }</div>
            </>
        },
    };

    html! {
        <Panel title="Objects">
            <div class={cls}>
                { picker }
                { body }
            </div>
        </Panel>
    }
}

#[derive(Properties, PartialEq)]
pub struct ObjectsDrawerProps {
    /// The open object's identity value — what `?obj=` carries.
    pub title: AttrValue,
    pub fields: Vec<(String, String)>,
    pub active_tab: AttrValue,
    pub on_tab: Callback<AttrValue>,
}

/// The detail drawer for the open object: one **Object** tab listing the instance's
/// fields. The tab vocabulary is deliberately one element in this slice — Links and
/// Schema tabs are #500.
#[styled_component(ObjectsDrawer)]
pub fn objects_drawer(props: &ObjectsDrawerProps) -> Html {
    let cls = css!(
        r#"
        padding: 4px 12px 12px;
        .field { display: flex; gap: 8px; align-items: baseline;
                 padding: 7px 0; border-bottom: 1px solid var(--loom-border); font-size: 13px; }
        .fname { color: var(--loom-accent); font-weight: 500; }
        .fval { font-family: ui-monospace, SFMono-Regular, Menlo, monospace;
                color: var(--loom-text); font-size: 12px; overflow-wrap: anywhere; }
        .empty { color: var(--loom-text-mut); font-size: 13px; padding: 8px 0; }
    "#
    );
    let tabs = vec![TabItem {
        id: "object".into(),
        label: "Object".into(),
    }];
    html! {
        <Panel title={props.title.clone()}>
            <Tabs tabs={tabs} active={props.active_tab.clone()} onselect={props.on_tab.clone()} />
            <div class={cls}>
                if props.fields.is_empty() {
                    <p class="empty">{ "No properties." }</p>
                } else {
                    { for props.fields.iter().map(|(k, v)| html! {
                        <div class="field">
                            <span class="fname">{ k.clone() }</span>
                            <span class="fval">{ v.clone() }</span>
                        </div>
                    }) }
                }
            </div>
        </Panel>
    }
}
