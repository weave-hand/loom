use control_plane_core::{
    ActionDef, ActionKind, ActionName, Aggregation, Assignment, Cardinality, ControlPlaneError,
    DerivedPropertyDef, IndexSpec, JobTemplate, LinkBacking, LinkDef, Metric, ObjectType, Ontology,
    PageReq, ParamDef, PropertyDef, TypeName, VectorIndexDef,
};

use crate::tref;

fn tn(s: &str) -> TypeName {
    TypeName(s.to_string())
}

async fn seed_customer<O: Ontology>(o: &O) -> ObjectType {
    let customer = ObjectType::build("Customer", ("main", "customer"))
        .prop_req("id", "Long")
        .prop_req("email", "EmailAddress")
        .identity("id")
        .version("id")
        .done();
    o.define_type(customer.clone())
        .await
        .expect("define Customer");
    customer
}

async fn seed_order<O: Ontology>(o: &O) -> ObjectType {
    let order = ObjectType::build("Order", ("main", "orders"))
        .prop_req("total", "Currency")
        .prop("note", "Text")
        .done();
    o.define_type(order.clone()).await.expect("define Order");
    order
}

async fn seed_document<O: Ontology>(o: &O) -> ObjectType {
    let doc = ObjectType::build("Document", ("main", "document"))
        .prop_req("id", "Long")
        .prop_req("embedding", "vector(8)")
        .prop("title", "Text")
        .identity("id")
        .done();
    o.define_type(doc.clone()).await.expect("define Document");
    doc
}

/// Contract for the `Ontology` read+write surface. Self-seeds via `define_*`
/// (loom owns the ontology schema), so it needs only an `Ontology` handle.
pub async fn ontology_contract<O: Ontology>(o: &O) {
    types_and_versioning_contract(o).await;
    constraints_and_derived_contract(o).await;
    links_contract(o).await;
    actions_contract(o).await;
    action_downstream_contract(o).await;
    vector_indexes_contract(o).await;
    descriptions_contract(o).await;
}

pub async fn types_and_versioning_contract<O: Ontology>(o: &O) {
    // define + get round-trips with ordered properties and the backing table.
    seed_customer(o).await;
    let order = seed_order(o).await;

    assert_eq!(
        o.get_type(&tn("Order")).await.unwrap(),
        order,
        "round-trips"
    );

    // identity round-trips (declared PK property name persists).
    let got_customer = o.get_type(&tn("Customer")).await.unwrap();
    assert_eq!(
        got_customer.identity.as_deref(),
        Some("id"),
        "declared identity persists through define_type/get_type"
    );
    // an undeclared identity stays None.
    assert_eq!(
        o.get_type(&tn("Order")).await.unwrap().identity,
        None,
        "an undeclared identity stays None"
    );
    // A declared version property round-trips through define_type/get_type.
    let versioned = o.get_type(&tn("Customer")).await.unwrap();
    assert_eq!(
        versioned.version.as_deref(),
        Some("id"),
        "declared version persists through define_type/get_type",
    );
    assert!(
        o.get_type(&tn("Order")).await.unwrap().version.is_none(),
        "an undeclared version stays None"
    );
    assert_eq!(
        o.get_type(&tn("Order"))
            .await
            .unwrap()
            .properties
            .iter()
            .map(|p| p.name.clone())
            .collect::<Vec<_>>(),
        vec!["total".to_string(), "note".to_string()],
        "property order preserved"
    );

    // resolve -> backing table.
    assert_eq!(
        o.resolve(&tn("Customer")).await.unwrap(),
        tref("main", "customer")
    );

    // list_types contains both.
    let names: std::collections::HashSet<String> = o
        .list_types(PageReq::unbounded())
        .await
        .unwrap()
        .into_iter()
        .map(|t| t.name.0)
        .collect();
    assert_eq!(
        names,
        ["Customer", "Order"]
            .iter()
            .map(|s| s.to_string())
            .collect()
    );

    // re-define replaces the property list (no stale properties).
    let order_v2 = ObjectType::build("Order", ("main", "orders"))
        .prop_req("total", "Currency")
        .done();
    o.define_type(order_v2).await.unwrap();
    assert_eq!(
        o.get_type(&tn("Order")).await.unwrap().properties.len(),
        1,
        "redefine replaces properties"
    );

    // --- Multi-step action (Order + LineItem, bind on step 1) ---
    // A two-step action persists ALL steps in the normalized per-step tables and
    // round-trips unchanged. Step 1 (`Order`) carries a `bind`; step 2 (`LineItem`)
    // carries its own params + a computed assignment. Both target types must exist.
    o.define_type(
        ObjectType::build("Order", ("main", "order"))
            .prop_req("id", "Long")
            .prop("status", "String")
            .done(),
    )
    .await
    .expect("define Order");
    o.define_type(
        ObjectType::build("LineItem", ("main", "line_item"))
            .prop_req("id", "Long")
            .prop("qty", "Long")
            .prop("total", "Double")
            .done(),
    )
    .await
    .expect("define LineItem");

    let place_order = ActionDef::build("placeOrder", "Order", ActionKind::Insert)
        .param_req("id", "Long")
        .assign("status", serde_json::json!("open"))
        .bind("order")
        .step("LineItem", ActionKind::Insert)
        .param_req("id", "Long")
        .param("qty", "Long")
        .assign_expr("total", "qty * 10")
        .done();
    assert_eq!(place_order.steps.len(), 2, "two steps built");
    o.define_action(place_order.clone())
        .await
        .expect("define multi-step action");
    assert_eq!(
        o.get_action(&ActionName("placeOrder".into()))
            .await
            .unwrap(),
        place_order,
        "multi-step action round-trips unchanged (both steps, bind preserved)",
    );
}

pub async fn constraints_and_derived_contract<O: Ontology>(o: &O) {
    // --- Model constraints: round-trip + define-time rejection. ---
    let constrained = ObjectType::build("Account", ("main", "account"))
        .add_prop(PropertyDef::new("id", "Long").required().constrained(
            control_plane_core::PropertyConstraints {
                range: Some(control_plane_core::RangeConstraint {
                    min: Some(1.0),
                    max: None,
                }),
                ..control_plane_core::PropertyConstraints::default()
            },
        ))
        .add_prop(PropertyDef::new("code", "String").required().constrained(
            control_plane_core::PropertyConstraints {
                length: Some(control_plane_core::LengthConstraint {
                    min: Some(2),
                    max: Some(8),
                }),
                pattern: Some("^[A-Z]+$".into()),
                one_of: None,
                range: None,
            },
        ))
        .prop("note", "String")
        .identity("id")
        .done();
    o.define_type(constrained.clone())
        .await
        .expect("define constrained type");
    assert_eq!(
        o.get_type(&tn("Account")).await.unwrap(),
        constrained,
        "constraints round-trip unchanged"
    );

    // A `range` on a string property is rejected at define time.
    let bad_range = ObjectType::build("BadRange", ("main", "bad_range"))
        .add_prop(PropertyDef::new("name", "String").constrained(
            control_plane_core::PropertyConstraints {
                range: Some(control_plane_core::RangeConstraint {
                    min: Some(0.0),
                    max: None,
                }),
                ..control_plane_core::PropertyConstraints::default()
            },
        ))
        .done();
    assert!(
        matches!(
            o.define_type(bad_range).await,
            Err(control_plane_core::ControlPlaneError::Validation(_))
        ),
        "range on a string property is a define-time Validation error"
    );

    // An invalid regex `pattern` is rejected at define time.
    let bad_regex = ObjectType::build("BadRegex", ("main", "bad_regex"))
        .add_prop(PropertyDef::new("code", "String").constrained(
            control_plane_core::PropertyConstraints {
                pattern: Some("(".into()),
                ..control_plane_core::PropertyConstraints::default()
            },
        ))
        .done();
    assert!(
        matches!(
            o.define_type(bad_regex).await,
            Err(control_plane_core::ControlPlaneError::Validation(_))
        ),
        "invalid regex is a define-time Validation error"
    );

    // --- Derived properties ---
    o.define_type(
        ObjectType::build("Account", ("main", "account"))
            .prop_req("id", "Long")
            .derived(DerivedPropertyDef::new(
                "txnCount",
                "Long",
                "transactions",
                Aggregation::Count,
            ))
            .derived(DerivedPropertyDef::new(
                "balance",
                "Double",
                "transactions",
                Aggregation::Sum("amount".into()),
            ))
            .done(),
    )
    .await
    .expect("define Account with derived");
    let got = o.get_type(&tn("Account")).await.unwrap();
    assert_eq!(
        got.derived
            .iter()
            .map(|d| d.name.clone())
            .collect::<Vec<_>>(),
        vec!["txnCount".to_string(), "balance".to_string()],
        "derived order preserved"
    );
    assert_eq!(got.derived[0].agg, Aggregation::Count);
    assert_eq!(got.derived[1].agg, Aggregation::Sum("amount".into()));
    // Redefine with fewer derived -> replaced.
    o.define_type(
        ObjectType::build("Account", ("main", "account"))
            .prop_req("id", "Long")
            .done(),
    )
    .await
    .unwrap();
    assert!(
        o.get_type(&tn("Account")).await.unwrap().derived.is_empty(),
        "redefine replaces derived"
    );

    // --- Surface-2: define-time validation of a derived property's aggregate
    // column against its link's target type (only when the link+target resolve).
    // Concrete target + link so Surface-2 validation resolves.
    o.define_type(
        ObjectType::build("Transaction", ("main", "txn"))
            .prop("id", "Long")
            .prop("amount", "Double")
            .prop("note", "String")
            .done(),
    )
    .await
    .expect("define Transaction");
    // define_link requires both endpoints to pre-exist; Account is defined above.
    o.define_link(LinkDef::fk(
        "transactions",
        "Account",
        "Transaction",
        Cardinality::Many,
        "id",
        "account_id",
    ))
    .await
    .expect("define transactions link");

    // resolvable link + UNDECLARED agg column (`nope` is not a Transaction property)
    // → Ok. A derived aggregate may read a catalog-only column the type doesn't declare;
    // best-effort validation SKIPS it (the ingest `bind` seam is the catalog-aware backstop).
    o.define_type(
        ObjectType::build("Account", ("main", "account"))
            .prop("id", "Long")
            .derived(DerivedPropertyDef::new(
                "x",
                "Double",
                "transactions",
                Aggregation::Sum("nope".into()),
            ))
            .done(),
    )
    .await
    .expect("undeclared agg column is skipped (best-effort)");

    // resolvable link + NON-NUMERIC agg column (note: String) under Sum → Validation.
    let non_numeric = o
        .define_type(
            ObjectType::build("Account", ("main", "account"))
                .prop("id", "Long")
                .derived(DerivedPropertyDef::new(
                    "x",
                    "String",
                    "transactions",
                    Aggregation::Sum("note".into()),
                ))
                .done(),
        )
        .await;
    assert!(
        matches!(
            non_numeric,
            Err(control_plane_core::ControlPlaneError::Validation(_))
        ),
        "Sum over non-numeric → Validation: {non_numeric:?}"
    );

    // valid Sum over a numeric column (amount: Double) → Ok.
    o.define_type(
        ObjectType::build("Account", ("main", "account"))
            .prop("id", "Long")
            .derived(DerivedPropertyDef::new(
                "balance",
                "Double",
                "transactions",
                Aggregation::Sum("amount".into()),
            ))
            .done(),
    )
    .await
    .expect("valid Sum over numeric column");

    // unresolvable link (target link undefined) → Ok (deferred; read path still omits).
    o.define_type(
        ObjectType::build("Account", ("main", "account"))
            .prop("id", "Long")
            .derived(DerivedPropertyDef::new(
                "y",
                "Double",
                "ghostlink",
                Aggregation::Sum("whatever".into()),
            ))
            .done(),
    )
    .await
    .expect("unresolvable link defers validation");
}

pub async fn links_contract<O: Ontology>(o: &O) {
    seed_customer(o).await;
    seed_order(o).await;

    // link between existing types, then read it back.
    let link = LinkDef::fk(
        "customer",
        "Order",
        "Customer",
        Cardinality::One,
        "customer_id",
        "id",
    );
    o.define_link(link.clone()).await.expect("define link");
    assert_eq!(
        o.links(&tn("Order"), PageReq::unbounded())
            .await
            .unwrap()
            .items,
        vec![link.clone()]
    );

    // re-define same (name, from) upserts (no duplicate; cardinality updated).
    o.define_link(LinkDef::fk(
        "customer",
        "Order",
        "Customer",
        Cardinality::Many,
        "customer_id",
        "id",
    ))
    .await
    .unwrap();
    let ls = o
        .links(&tn("Order"), PageReq::unbounded())
        .await
        .unwrap()
        .items;
    assert_eq!(ls.len(), 1, "link upsert, not duplicate");
    assert_eq!(ls[0].cardinality, Cardinality::Many, "cardinality updated");

    // many-to-many link with a join-table backing round-trips intact.
    let m2m = LinkDef::new(
        "items",
        "Customer",
        "Order",
        Cardinality::Many,
        LinkBacking::join_table(
            ("main", "customer_order"),
            "id",
            "customer_id",
            "order_id",
            "id",
        ),
    );
    o.define_link(m2m.clone()).await.expect("define m2m link");
    assert_eq!(
        o.links(&tn("Customer"), PageReq::unbounded())
            .await
            .unwrap()
            .items,
        vec![m2m.clone()],
        "join-table backing round-trips"
    );

    // inbound adjacency: links_to(X) returns links whose `to` is X — the inverse of
    // `links`. `customer` (Order -> Customer, upserted to Many above) is inbound to
    // Customer; `items` (Customer -> Order, join-table) is inbound to Order.
    let customer_link = LinkDef::fk(
        "customer",
        "Order",
        "Customer",
        Cardinality::Many,
        "customer_id",
        "id",
    );
    assert_eq!(
        o.links_to(&tn("Customer"), PageReq::unbounded())
            .await
            .unwrap()
            .items,
        vec![customer_link],
        "links_to returns inbound links (FK)"
    );
    assert_eq!(
        o.links_to(&tn("Order"), PageReq::unbounded())
            .await
            .unwrap()
            .items,
        vec![m2m.clone()],
        "links_to returns inbound links (join-table)"
    );

    // link to an undefined endpoint -> NotFound.
    assert!(
        matches!(
            o.define_link(LinkDef::fk(
                "ghost",
                "Order",
                "Ghost",
                Cardinality::One,
                "ghost_id",
                "id",
            ))
            .await,
            Err(control_plane_core::ControlPlaneError::NotFound(_))
        ),
        "link to undefined type is NotFound"
    );

    // unknown-type reads -> NotFound.
    let nope = tn("Nope");
    assert!(matches!(
        o.get_type(&nope).await,
        Err(control_plane_core::ControlPlaneError::NotFound(_))
    ));
    assert!(matches!(
        o.resolve(&nope).await,
        Err(control_plane_core::ControlPlaneError::NotFound(_))
    ));
    assert!(matches!(
        o.links(&nope, PageReq::unbounded()).await,
        Err(control_plane_core::ControlPlaneError::NotFound(_))
    ));
    assert!(matches!(
        o.links_to(&nope, PageReq::unbounded()).await,
        Err(control_plane_core::ControlPlaneError::NotFound(_))
    ));

    // --- delete_link: gone from reads, idempotent, re-definable ---
    // Uses the `customer` link (Order -> Customer) defined above; fetched before
    // deletion so the exact definition can be re-defined afterwards.
    let customer_link_def = o
        .links(&tn("Order"), PageReq::unbounded())
        .await
        .expect("links before delete")
        .items
        .into_iter()
        .find(|l| l.name == "customer")
        .expect("customer link in scope");
    o.delete_link(&tn("Order"), "customer")
        .await
        .expect("delete_link");
    assert!(
        !o.links(&tn("Order"), PageReq::unbounded())
            .await
            .expect("links after delete")
            .items
            .iter()
            .any(|l| l.name == "customer"),
        "deleted link no longer listed"
    );
    o.delete_link(&tn("Order"), "customer")
        .await
        .expect("delete_link is idempotent");
    o.define_link(customer_link_def.clone())
        .await
        .expect("re-define link after delete");
    assert!(
        o.links(&tn("Order"), PageReq::unbounded())
            .await
            .expect("links after re-define")
            .items
            .iter()
            .any(|l| l.name == "customer"),
        "re-defined link listed again"
    );

    // --- referrer guard: a derived property naming a link blocks its deletion ---
    // (Runs after the delete_link block re-defined `customer`, so it is present here.)
    let order_ty = o.get_type(&tn("Order")).await.expect("Order exists");
    let mut order_with_derived = order_ty.clone();
    // Count: no agg column, so Surface-2 validation is a no-op here.
    order_with_derived.derived = vec![DerivedPropertyDef::new(
        "customerCount",
        "Long",
        "customer",
        Aggregation::Count,
    )];
    o.define_type(order_with_derived)
        .await
        .expect("Order with derived");

    // derived_properties_referencing reports the referrer; [] for an unreferenced link.
    assert_eq!(
        o.derived_properties_referencing(&tn("Order"), "customer")
            .await
            .unwrap(),
        vec!["customerCount".to_string()],
    );
    assert!(
        o.derived_properties_referencing(&tn("Order"), "no_such_link")
            .await
            .unwrap()
            .is_empty()
    );

    // delete_link is BLOCKED with Conflict; the link is untouched.
    let blocked = o.delete_link(&tn("Order"), "customer").await;
    assert!(
        matches!(
            blocked,
            Err(control_plane_core::ControlPlaneError::Conflict(_))
        ),
        "referenced link 409s: {blocked:?}"
    );
    assert!(
        o.links(&tn("Order"), PageReq::unbounded())
            .await
            .unwrap()
            .items
            .iter()
            .any(|l| l.name == "customer"),
        "blocked delete left the link in place",
    );

    // Redefine Order WITHOUT the derived property → delete now succeeds, idempotent again.
    o.define_type(order_ty.clone())
        .await
        .expect("Order without derived");
    o.delete_link(&tn("Order"), "customer")
        .await
        .expect("delete after derived removed");
    o.delete_link(&tn("Order"), "customer")
        .await
        .expect("idempotent re-delete");
}

pub async fn actions_contract<O: Ontology>(o: &O) {
    // --- Actions ---
    // The target type must exist (FK in the pg adapter).
    o.define_type(
        ObjectType::build("Widget", ("main", "widget"))
            .prop_req("id", "Long")
            .prop("name", "String")
            .done(),
    )
    .await
    .expect("define Widget");

    let create_widget = ActionDef::single_step(
        ActionName("createWidget".into()),
        tn("Widget"),
        ActionKind::Insert,
        vec![
            ParamDef::new("id", "Long").required(),
            ParamDef::new("name", "String"),
        ],
        vec![],
    );
    o.define_action(create_widget.clone())
        .await
        .expect("define action");
    assert_eq!(
        o.get_action(&ActionName("createWidget".into()))
            .await
            .unwrap(),
        create_widget,
        "action round-trips"
    );
    assert_eq!(
        o.get_action(&ActionName("createWidget".into()))
            .await
            .unwrap()
            .steps[0]
            .parameters
            .iter()
            .map(|p| p.name.clone())
            .collect::<Vec<_>>(),
        vec!["id".to_string(), "name".to_string()],
        "parameter order preserved"
    );
    // Upsert replaces the parameter list.
    o.define_action(ActionDef::single_step(
        ActionName("createWidget".into()),
        tn("Widget"),
        ActionKind::Insert,
        vec![ParamDef::new("id", "Long").required()],
        vec![],
    ))
    .await
    .expect("redefine action");
    assert_eq!(
        o.get_action(&ActionName("createWidget".into()))
            .await
            .unwrap()
            .steps[0]
            .parameters
            .len(),
        1,
        "redefine replaces parameters"
    );
    // Unknown action -> NotFound.
    assert!(matches!(
        o.get_action(&ActionName("nope".into())).await,
        Err(ControlPlaneError::NotFound(_))
    ));

    // list_actions: full set in one page, name-ordered, faithful ActionDefs.
    let listed = o
        .list_actions(PageReq::unbounded())
        .await
        .expect("list_actions");
    assert!(listed.next.is_none(), "single full page");
    let names: Vec<&str> = listed.items.iter().map(|a| a.name.0.as_str()).collect();
    let mut sorted = names.clone();
    sorted.sort_unstable();
    // Byte-order comparison; the postgres `order by name` sorts under DB collation.
    // They agree for the ASCII action names this contract defines — keep it that way.
    assert_eq!(names, sorted, "list_actions is name-ordered");
    let widget = listed
        .items
        .iter()
        .find(|a| a.name.0 == "createWidget")
        .expect("createWidget listed");
    assert_eq!(
        *widget,
        o.get_action(&ActionName("createWidget".into()))
            .await
            .unwrap(),
        "listed ActionDef is faithful to get_action"
    );

    // --- Action param→property mapping (binds + constant assignments) ---
    o.define_type(
        ObjectType::build("Gadget", ("main", "gadget"))
            .prop_req("id", "Long")
            .prop("name", "String")
            .prop("status", "String")
            .done(),
    )
    .await
    .expect("define Gadget");

    let create_gadget = ActionDef::single_step(
        ActionName("createGadget".into()),
        tn("Gadget"),
        ActionKind::Insert,
        vec![
            ParamDef::new("id", "Long").required(),
            // Renamed: the operation param `displayName` writes the `name` property.
            ParamDef::new("displayName", "String").binds("name"),
        ],
        vec![Assignment::constant("status", serde_json::json!("active"))],
    );
    o.define_action(create_gadget.clone())
        .await
        .expect("define mapping action");
    assert_eq!(
        o.get_action(&ActionName("createGadget".into()))
            .await
            .unwrap(),
        create_gadget,
        "action round-trips with binds + constant assignments",
    );

    // Slice 2: an expression assignment round-trips through storage (define == get), alongside
    // a constant. (Evaluation is a query-api concern; the adapter only persists the source.)
    let computed = ActionDef::single_step(
        ActionName("computeGadget".into()),
        tn("Gadget"),
        ActionKind::Insert,
        vec![ParamDef::new("id", "Long").required()],
        vec![
            Assignment::constant("status", serde_json::json!("active")),
            Assignment::expr("name", "upper(\"g\")"),
        ],
    );
    o.define_action(computed.clone()).await.unwrap();
    assert_eq!(
        o.get_action(&ActionName("computeGadget".into()))
            .await
            .unwrap(),
        computed,
        "action round-trips with a computed (expr) assignment"
    );

    // Redefining with an empty mapping clears binds + assignments (upsert replaces both).
    o.define_action(ActionDef::single_step(
        ActionName("createGadget".into()),
        tn("Gadget"),
        ActionKind::Insert,
        vec![ParamDef::new("id", "Long").required()],
        vec![],
    ))
    .await
    .expect("redefine mapping action");
    let redef = o
        .get_action(&ActionName("createGadget".into()))
        .await
        .unwrap();
    assert!(
        redef.steps[0].assignments.is_empty(),
        "redefine clears assignments"
    );
    assert_eq!(
        redef.steps[0].parameters.len(),
        1,
        "redefine replaces parameters"
    );
    assert_eq!(
        redef.steps[0].parameters[0].binds, None,
        "redefine clears binds"
    );

    // --- delete_action: gone from get + list, idempotent, re-definable ---
    let create_widget_again = o
        .get_action(&ActionName("createWidget".into()))
        .await
        .expect("fetch action before delete");
    o.delete_action(&ActionName("createWidget".into()))
        .await
        .expect("delete_action");
    assert!(matches!(
        o.get_action(&ActionName("createWidget".into())).await,
        Err(ControlPlaneError::NotFound(_))
    ));
    assert!(
        !o.list_actions(PageReq::unbounded())
            .await
            .expect("list after delete")
            .items
            .iter()
            .any(|a| a.name.0 == "createWidget"),
        "deleted action not listed"
    );
    o.delete_action(&ActionName("createWidget".into()))
        .await
        .expect("delete_action is idempotent");
    o.define_action(create_widget_again)
        .await
        .expect("re-define action after delete");
    assert!(
        o.get_action(&ActionName("createWidget".into()))
            .await
            .is_ok(),
        "re-defined action readable"
    );
}

pub async fn action_downstream_contract<O: Ontology>(o: &O) {
    o.define_type(
        ObjectType::build("Gadget", ("main", "gadget"))
            .prop_req("id", "Long")
            .prop("name", "String")
            .prop("status", "String")
            .done(),
    )
    .await
    .expect("define Gadget");

    // --- Action downstream round-trip (slice 4) ---
    // An action WITH downstream templates round-trips unchanged on both adapters
    // (memory + postgres). `Gadget` is already seeded above with an `id` property,
    // so the `@self.id` payload ref passes define-time validation. Reuses the
    // single-step + chained `.downstream(...)` builder idiom (Task 1).
    let with_ds = ActionDef::single_step(
        ActionName("createGadgetWithJob".into()),
        tn("Gadget"),
        ActionKind::Insert,
        vec![ParamDef::new("id", "Long").required()],
        vec![],
    )
    .downstream(vec![JobTemplate {
        kind: "transform".into(),
        payload: serde_json::json!({ "gid": "@self.id" }),
    }]);
    o.define_action(with_ds.clone())
        .await
        .expect("define action with downstream");
    let got = o
        .get_action(&ActionName("createGadgetWithJob".into()))
        .await
        .expect("get action with downstream");
    assert_eq!(
        got.downstream, with_ds.downstream,
        "downstream round-trips unchanged on both adapters"
    );

    // Back-compat: an action WITHOUT downstream still round-trips with an empty vec
    // (the field's default), exercising the legacy/flat shape through both adapters.
    let plain = ActionDef::single_step(
        ActionName("createPlain".into()),
        tn("Gadget"),
        ActionKind::Insert,
        vec![ParamDef::new("id", "Long").required()],
        vec![],
    );
    assert!(
        plain.downstream.is_empty(),
        "freshly built action has no downstream by default"
    );
    o.define_action(plain.clone()).await.unwrap();
    let got_plain = o
        .get_action(&ActionName("createPlain".into()))
        .await
        .expect("get plain action");
    assert_eq!(got_plain, plain, "plain action round-trips unchanged");
    assert!(
        got_plain.downstream.is_empty(),
        "action without downstream returns empty downstream (back-compat)"
    );
}

pub async fn vector_indexes_contract<O: Ontology>(o: &O) {
    // --- vector index declarations -------------------------------------------
    seed_document(o).await;

    let by_sim = VectorIndexDef::new(
        "by_sim",
        "Document",
        "embedding",
        Metric::Cosine,
        IndexSpec::Hnsw {
            m: Some(16),
            ef_construction: Some(200),
        },
    );
    let by_cluster = VectorIndexDef::new(
        "by_cluster",
        "Document",
        "embedding",
        Metric::L2,
        IndexSpec::IvfFlat { nlist: Some(4) },
    );
    o.define_vector_index(by_sim.clone())
        .await
        .expect("define by_sim");
    o.define_vector_index(by_cluster.clone())
        .await
        .expect("define by_cluster");

    assert_eq!(
        o.get_vector_index(&tn("Document"), "by_sim").await.unwrap(),
        Some(by_sim.clone())
    );
    assert_eq!(
        o.get_vector_index(&tn("Document"), "by_cluster")
            .await
            .unwrap(),
        Some(by_cluster.clone())
    );
    assert_eq!(
        o.get_vector_index(&tn("Document"), "nope").await.unwrap(),
        None
    );

    let mut names: Vec<String> = o
        .vector_indexes_for(&tn("Document"))
        .await
        .unwrap()
        .into_iter()
        .map(|d| d.name)
        .collect();
    names.sort();
    assert_eq!(names, vec!["by_cluster".to_string(), "by_sim".to_string()]);

    // upsert replaces (exercises as_cols → from_label round-trip on the postgres adapter)
    let by_sim_v2 = VectorIndexDef::new(
        "by_sim",
        "Document",
        "embedding",
        Metric::L2,
        IndexSpec::Hnsw {
            m: Some(16),
            ef_construction: Some(200),
        },
    );
    o.define_vector_index(by_sim_v2.clone())
        .await
        .expect("redeclare by_sim");
    assert_eq!(
        o.get_vector_index(&tn("Document"), "by_sim").await.unwrap(),
        Some(by_sim_v2)
    );

    // validation: non-vector property and missing property both error
    let bad_prop = VectorIndexDef::new("bad", "Document", "title", Metric::Cosine, IndexSpec::Flat);
    assert!(
        o.define_vector_index(bad_prop).await.is_err(),
        "non-vector property rejected"
    );
    let missing = VectorIndexDef::new("bad2", "Document", "ghost", Metric::Cosine, IndexSpec::Flat);
    assert!(
        o.define_vector_index(missing).await.is_err(),
        "missing property rejected"
    );

    // unknown type -> NotFound (not Validation): the type, not the property,
    // is what is missing. Pins postgres to the memory adapter's answer.
    let unknown_type = VectorIndexDef::new(
        "bad3",
        "Ghost", // never defined in this contract
        "embedding",
        Metric::Cosine,
        IndexSpec::Flat,
    );
    assert!(
        matches!(
            o.define_vector_index(unknown_type).await,
            Err(ControlPlaneError::NotFound(_))
        ),
        "unknown type is NotFound, not Validation"
    );
}

pub async fn descriptions_contract<O: Ontology>(o: &O) {
    seed_order(o).await;
    seed_document(o).await;

    // --- descriptions: round-trip on all 7 declarable entities, undescribed
    // siblings stay None, and redefining without a description clears it. ---

    // object_type + property + derived_property, described and undescribed
    // siblings in the same define so redefine-replaces semantics don't erase
    // one while asserting the other.
    let described_type = ObjectType::build("DescribedType", ("main", "described_type"))
        .add_prop(
            PropertyDef::new("id", "Long")
                .required()
                .described("The primary key"),
        )
        .prop("plain", "String")
        .derived(
            DerivedPropertyDef::new("cnt", "Long", "widgets", Aggregation::Count)
                .described("Count of related widgets"),
        )
        .derived(DerivedPropertyDef::new(
            "plainCount",
            "Long",
            "widgets",
            Aggregation::Count,
        ))
        .described("A type with a description")
        .done();
    o.define_type(described_type.clone())
        .await
        .expect("define DescribedType");
    let got_described = o.get_type(&tn("DescribedType")).await.unwrap();
    assert_eq!(
        got_described.description.as_deref(),
        Some("A type with a description"),
        "object_type description round-trips"
    );
    assert_eq!(
        got_described.properties[0].description.as_deref(),
        Some("The primary key"),
        "property description round-trips"
    );
    assert_eq!(
        got_described.properties[1].description, None,
        "undescribed property sibling stays None"
    );
    assert_eq!(
        got_described.derived[0].description.as_deref(),
        Some("Count of related widgets"),
        "derived_property description round-trips"
    );
    assert_eq!(
        got_described.derived[1].description, None,
        "undescribed derived_property sibling stays None"
    );

    // A type defined without `.described(...)` stays None (reusing Order, already
    // seeded and redefined several times above with no description attached).
    assert_eq!(
        o.get_type(&tn("Order")).await.unwrap().description,
        None,
        "type with no description stays None"
    );

    // link: described + undescribed sibling, both self-links on DescribedType.
    let described_link = LinkDef::fk(
        "described_link",
        "DescribedType",
        "DescribedType",
        Cardinality::One,
        "id",
        "id",
    )
    .described("A described self-link");
    let plain_link = LinkDef::fk(
        "plain_link",
        "DescribedType",
        "DescribedType",
        Cardinality::One,
        "id",
        "id",
    );
    o.define_link(described_link.clone())
        .await
        .expect("define described link");
    o.define_link(plain_link.clone())
        .await
        .expect("define plain link");
    let described_type_links = o
        .links(&tn("DescribedType"), PageReq::unbounded())
        .await
        .unwrap()
        .items;
    assert_eq!(
        described_type_links
            .iter()
            .find(|l| l.name == "described_link")
            .expect("described_link present")
            .description
            .as_deref(),
        Some("A described self-link"),
        "link description round-trips"
    );
    assert_eq!(
        described_type_links
            .iter()
            .find(|l| l.name == "plain_link")
            .expect("plain_link present")
            .description,
        None,
        "undescribed link sibling stays None"
    );

    // action + action_param: described + undescribed sibling param in one action.
    let described_action = ActionDef::single_step(
        ActionName("describedAction".into()),
        tn("DescribedType"),
        ActionKind::Insert,
        vec![
            ParamDef::new("id", "Long")
                .required()
                .described("The id param"),
            ParamDef::new("plain", "String"),
        ],
        vec![],
    )
    .described("An action with a description");
    o.define_action(described_action.clone())
        .await
        .expect("define described action");
    let got_described_action = o
        .get_action(&ActionName("describedAction".into()))
        .await
        .unwrap();
    assert_eq!(
        got_described_action, described_action,
        "action + param descriptions round-trip"
    );
    assert_eq!(
        got_described_action.description.as_deref(),
        Some("An action with a description"),
        "action description round-trips"
    );
    assert_eq!(
        got_described_action.steps[0].parameters[0]
            .description
            .as_deref(),
        Some("The id param"),
        "action_param description round-trips"
    );
    assert_eq!(
        got_described_action.steps[0].parameters[1].description, None,
        "undescribed action_param sibling stays None"
    );

    // An action defined without `.described(...)` stays None.
    let plain_action = ActionDef::single_step(
        ActionName("plainAction".into()),
        tn("DescribedType"),
        ActionKind::Insert,
        vec![ParamDef::new("id", "Long").required()],
        vec![],
    );
    o.define_action(plain_action.clone())
        .await
        .expect("define plain action");
    assert_eq!(
        o.get_action(&ActionName("plainAction".into()))
            .await
            .unwrap()
            .description,
        None,
        "action with no description stays None"
    );

    // vector_index_definition: described + undescribed sibling on Document
    // (already seeded above with an `embedding` vector property).
    let described_index = VectorIndexDef::new(
        "by_sim_described",
        "Document",
        "embedding",
        Metric::Cosine,
        IndexSpec::Flat,
    )
    .described("A described vector index");
    let plain_index = VectorIndexDef::new(
        "by_plain",
        "Document",
        "embedding",
        Metric::Cosine,
        IndexSpec::Flat,
    );
    o.define_vector_index(described_index.clone())
        .await
        .expect("define described index");
    o.define_vector_index(plain_index.clone())
        .await
        .expect("define plain index");
    assert_eq!(
        o.get_vector_index(&tn("Document"), "by_sim_described")
            .await
            .unwrap(),
        Some(described_index),
        "vector_index_definition description round-trips"
    );
    assert_eq!(
        o.get_vector_index(&tn("Document"), "by_plain")
            .await
            .unwrap()
            .and_then(|v| v.description),
        None,
        "undescribed vector_index_definition sibling stays None"
    );

    // --- clear-on-redefine: redefining without `.described(...)` clears a
    // previously-set description (type + property together, since `define_type`
    // replaces both in the same write). ---
    let cleared_type = ObjectType::build("DescribedType", ("main", "described_type"))
        .add_prop(PropertyDef::new("id", "Long").required())
        .prop("plain", "String")
        .done();
    o.define_type(cleared_type)
        .await
        .expect("redefine DescribedType without description");
    let got_cleared = o.get_type(&tn("DescribedType")).await.unwrap();
    assert_eq!(
        got_cleared.description, None,
        "redefining without a description clears the type's description"
    );
    assert_eq!(
        got_cleared.properties[0].description, None,
        "redefining without a description clears the property's description"
    );
}
