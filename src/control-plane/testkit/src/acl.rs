use control_plane_core::{
    Acl, Action, CompareOp, ControlPlaneError, Decision, Effect, Ontology, PageReq, Policy,
    PolicyTarget, RoleId, RolePolicy, RowFilter, ScalarValue, SubjectId, TableRef, TypeName,
};

use crate::define_min_type;

fn sid(s: &str) -> SubjectId {
    SubjectId(s.to_string())
}

fn rid(s: &str) -> RoleId {
    RoleId(s.to_string())
}

fn ttype(s: &str) -> PolicyTarget {
    PolicyTarget::Type(TypeName(s.to_string()))
}

fn ttable(s: &str, n: &str) -> PolicyTarget {
    PolicyTarget::Table(TableRef {
        schema: s.to_string(),
        name: n.to_string(),
    })
}

/// Seeds the shared base state every `acl_contract` sub-contract needs: the
/// Type prelude (grant/set_policy reject Type targets that don't exist, so
/// every Type a sub-contract references as a grant/policy target must be
/// defined first) and the alice/reader subject-role spine. Idempotent on
/// every adapter (`define_subject`/`define_role` are `on conflict do
/// nothing`; `define_type` is an upsert), so calling it from every
/// sub-contract on a shared plane (as `acl_contract` does) is safe, and
/// calling it alone seeds a fresh plane identically for isolated runs.
/// Deliberately does NOT assign `writer` to alice: `policies_contract` and
/// `unassign_contract` each seed `writer` themselves.
async fn seed_acl_base<A: Acl + Ontology>(a: &A) {
    // grant/set_policy now reject Type targets that don't exist, so every Type
    // this contract references as a grant/policy target must be defined first.
    // Customer carries the properties the row-filter assertions use; the rest
    // only need to exist (their policies use row_filter: None / unvalidated cols).
    define_min_type(
        a,
        "Customer",
        &["tenant", "is_public", "owner", "region", "active"],
    )
    .await;
    for t in ["Invoice", "Ticket", "Widget", "Gadget"] {
        define_min_type(a, t, &[]).await;
    }

    a.define_subject(&sid("alice")).await.unwrap();
    a.define_role(&rid("reader")).await.unwrap();
    a.assign_role(&sid("alice"), &rid("reader")).await.unwrap();
}

/// Contract for the `Acl` ops. `a` must be freshly empty.
pub async fn acl_contract<A: Acl + Ontology>(a: &A) {
    subjects_roles_grants_contract(a).await;
    policies_contract(a).await;
    list_policies_contract(a).await;
    deny_override_contract(a).await;
    inheritance_contract(a).await;
    set_policy_validation_contract(a).await;
    grants_and_roles_of_contract(a).await;
    unassign_contract(a).await;
}

pub async fn subjects_roles_grants_contract<A: Acl + Ontology>(a: &A) {
    seed_acl_base(a).await;

    // --- has_role: direct membership only ---
    assert!(
        a.has_role(&sid("alice"), &rid("reader")).await.unwrap(),
        "alice was assigned reader"
    );
    assert!(
        !a.has_role(&sid("alice"), &rid("writer")).await.unwrap(),
        "alice not assigned writer yet"
    );
    assert!(
        !a.has_role(&sid("ghost"), &rid("reader")).await.unwrap(),
        "unknown subject → false, not error"
    );
    assert!(
        !a.has_role(&sid("alice"), &rid("no-such-role"))
            .await
            .unwrap(),
        "unknown role → false, not error"
    );

    // --- list_roles: all defined roles, sorted ---
    let roles = a.list_roles().await.unwrap();
    assert!(
        roles.contains(&rid("reader")),
        "list_roles includes a defined role"
    );
    assert!(
        roles.windows(2).all(|w| w[0].0 <= w[1].0),
        "list_roles is sorted by id ascending"
    );

    a.grant(
        &rid("reader"),
        Action::Read,
        ttype("Customer"),
        Effect::Allow,
    )
    .await
    .unwrap();

    assert_eq!(
        a.check(&sid("alice"), Action::Read, &ttype("Customer"))
            .await
            .unwrap(),
        Decision::Allow
    );
    assert_eq!(
        a.check(&sid("alice"), Action::Write, &ttype("Customer"))
            .await
            .unwrap(),
        Decision::Deny,
        "ungranted action denied"
    );
    assert_eq!(
        a.check(&sid("alice"), Action::Read, &ttype("Order"))
            .await
            .unwrap(),
        Decision::Deny,
        "different target denied"
    );
    assert_eq!(
        a.check(&sid("nobody"), Action::Read, &ttype("Customer"))
            .await
            .unwrap(),
        Decision::Deny,
        "unknown subject denied, not error"
    );

    // grant idempotent; one revoke clears it
    a.grant(
        &rid("reader"),
        Action::Read,
        ttype("Customer"),
        Effect::Allow,
    )
    .await
    .unwrap();
    a.revoke(&rid("reader"), Action::Read, &ttype("Customer"))
        .await
        .unwrap();
    assert_eq!(
        a.check(&sid("alice"), Action::Read, &ttype("Customer"))
            .await
            .unwrap(),
        Decision::Deny,
        "single revoke clears double grant"
    );

    // --- role union over two roles, with a Table target ---
    a.define_role(&rid("writer")).await.unwrap();
    a.assign_role(&sid("alice"), &rid("writer")).await.unwrap();
    a.grant(
        &rid("reader"),
        Action::Read,
        ttable("main", "raw"),
        Effect::Allow,
    )
    .await
    .unwrap();
    a.grant(
        &rid("writer"),
        Action::Write,
        ttable("main", "raw"),
        Effect::Allow,
    )
    .await
    .unwrap();
    assert_eq!(
        a.check(&sid("alice"), Action::Read, &ttable("main", "raw"))
            .await
            .unwrap(),
        Decision::Allow
    );
    assert_eq!(
        a.check(&sid("alice"), Action::Write, &ttable("main", "raw"))
            .await
            .unwrap(),
        Decision::Allow
    );
    a.revoke(&rid("reader"), Action::Read, &ttable("main", "raw"))
        .await
        .unwrap();
    assert_eq!(
        a.check(&sid("alice"), Action::Read, &ttable("main", "raw"))
            .await
            .unwrap(),
        Decision::Deny,
        "revoking one role's grant leaves nothing for Read"
    );
    assert_eq!(
        a.check(&sid("alice"), Action::Write, &ttable("main", "raw"))
            .await
            .unwrap(),
        Decision::Allow,
        "the other role's grant still effective"
    );

    // --- referential integrity on assign_role ---
    assert!(matches!(
        a.assign_role(&sid("ghost"), &rid("reader")).await,
        Err(ControlPlaneError::NotFound(_))
    ));
    assert!(matches!(
        a.assign_role(&sid("alice"), &rid("ghost")).await,
        Err(ControlPlaneError::NotFound(_))
    ));
}

pub async fn policies_contract<A: Acl + Ontology>(a: &A) {
    seed_acl_base(a).await;
    a.define_role(&rid("writer")).await.unwrap();
    a.assign_role(&sid("alice"), &rid("writer")).await.unwrap();

    // --- policies: nested filter + deny columns round-trip ---
    let filter = RowFilter::And(vec![
        RowFilter::Compare {
            property: "tenant".into(),
            op: CompareOp::Eq,
            value: ScalarValue::Text("acme".into()),
        },
        RowFilter::Or(vec![
            RowFilter::Compare {
                property: "is_public".into(),
                op: CompareOp::Eq,
                value: ScalarValue::Bool(true),
            },
            RowFilter::Compare {
                property: "owner".into(),
                op: CompareOp::Eq,
                value: ScalarValue::Text("alice".into()),
            },
        ]),
        RowFilter::Not(Box::new(RowFilter::Compare {
            property: "region".into(),
            op: CompareOp::In,
            value: ScalarValue::List(vec![
                ScalarValue::Text("EU".into()),
                ScalarValue::Text("UK".into()),
            ]),
        })),
    ]);
    let pol = Policy {
        target: ttype("Customer"),
        row_filter: Some(filter),
        deny_columns: vec!["ssn".into(), "dob".into()],
        mask_columns: vec![],
    };
    a.set_policy(&rid("reader"), Action::Read, pol.clone())
        .await
        .unwrap();

    let got = a
        .policies_for(
            &sid("alice"),
            Action::Read,
            &ttype("Customer"),
            PageReq::unbounded(),
        )
        .await
        .unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(
        got.items[0], pol,
        "nested filter + deny columns round-trip intact"
    );

    // upsert replaces (no duplicate); None row_filter round-trips as None
    let pol2 = Policy {
        target: ttype("Customer"),
        row_filter: None,
        deny_columns: vec![],
        mask_columns: vec![],
    };
    a.set_policy(&rid("reader"), Action::Read, pol2.clone())
        .await
        .unwrap();
    let got = a
        .policies_for(
            &sid("alice"),
            Action::Read,
            &ttype("Customer"),
            PageReq::unbounded(),
        )
        .await
        .unwrap();
    assert_eq!(got.len(), 1, "upsert, not duplicate");
    assert_eq!(got.items[0], pol2);
    assert!(
        got.items[0].row_filter.is_none(),
        "None row_filter stays None"
    );

    // two roles -> two policies for the same target, no merge
    let pol_w = Policy {
        target: ttype("Customer"),
        row_filter: Some(RowFilter::Compare {
            property: "active".into(),
            op: CompareOp::Eq,
            value: ScalarValue::Bool(true),
        }),
        deny_columns: vec![],
        mask_columns: vec![],
    };
    a.set_policy(&rid("writer"), Action::Read, pol_w.clone())
        .await
        .unwrap();
    let got = a
        .policies_for(
            &sid("alice"),
            Action::Read,
            &ttype("Customer"),
            PageReq::unbounded(),
        )
        .await
        .unwrap();
    assert_eq!(got.len(), 2, "both roles' policies returned, no merge");
    assert!(got.items.contains(&pol2) && got.items.contains(&pol_w));

    // target kinds don't bleed; unknown subject -> empty
    assert!(
        a.policies_for(
            &sid("alice"),
            Action::Read,
            &ttable("main", "raw"),
            PageReq::unbounded()
        )
        .await
        .unwrap()
        .is_empty(),
        "a Type policy is not returned for a Table target"
    );
    assert!(
        a.policies_for(
            &sid("nobody"),
            Action::Read,
            &ttype("Customer"),
            PageReq::unbounded()
        )
        .await
        .unwrap()
        .is_empty()
    );

    // clear_policy removes only the named (role, target)
    a.clear_policy(&rid("reader"), Action::Read, &ttype("Customer"))
        .await
        .unwrap();
    let got = a
        .policies_for(
            &sid("alice"),
            Action::Read,
            &ttype("Customer"),
            PageReq::unbounded(),
        )
        .await
        .unwrap();
    assert_eq!(got.items, vec![pol_w], "only the writer policy remains");

    // mask_columns round-trips (stored + returned, distinct from deny_columns).
    // Uses a fresh target (Invoice) no other assertion touches, via `reader`
    // (still assigned to alice), so the returned vec is exactly this one policy.
    let pol_mask = Policy {
        target: ttype("Invoice"),
        row_filter: None,
        deny_columns: vec!["ssn".into()],
        mask_columns: vec!["email".into(), "phone".into()],
    };
    a.set_policy(&rid("reader"), Action::Read, pol_mask.clone())
        .await
        .expect("set_policy with mask_columns");
    let got_mask = a
        .policies_for(
            &sid("alice"),
            Action::Read,
            &ttype("Invoice"),
            PageReq::unbounded(),
        )
        .await
        .expect("policies_for after mask set");
    assert_eq!(
        got_mask.items,
        vec![pol_mask],
        "mask_columns must round-trip alongside deny_columns",
    );

    // --- action scoping: read and write policies are independent ---
    // Distinct Read and Write policies on the SAME (role, target). row_filter: None so no
    // ontology validation is needed; the point is storage keyed by action.
    let ticket_read = Policy {
        target: ttype("Ticket"),
        row_filter: None,
        deny_columns: vec!["priority".into()],
        mask_columns: vec![],
    };
    let ticket_write = Policy {
        target: ttype("Ticket"),
        row_filter: None,
        deny_columns: vec!["assignee".into()],
        mask_columns: vec![],
    };
    a.set_policy(&rid("reader"), Action::Read, ticket_read.clone())
        .await
        .unwrap();
    a.set_policy(&rid("reader"), Action::Write, ticket_write.clone())
        .await
        .unwrap();
    // A Read query returns only the Read policy; a Write query only the Write policy.
    let r = a
        .policies_for(
            &sid("alice"),
            Action::Read,
            &ttype("Ticket"),
            PageReq::unbounded(),
        )
        .await
        .unwrap();
    assert_eq!(
        r.items,
        vec![ticket_read.clone()],
        "Read query returns only the Read-scoped policy"
    );
    let w = a
        .policies_for(
            &sid("alice"),
            Action::Write,
            &ttype("Ticket"),
            PageReq::unbounded(),
        )
        .await
        .unwrap();
    assert_eq!(
        w.items,
        vec![ticket_write.clone()],
        "Write query returns only the Write-scoped policy"
    );
    // clear_policy is action-scoped: clearing Read leaves Write intact.
    a.clear_policy(&rid("reader"), Action::Read, &ttype("Ticket"))
        .await
        .unwrap();
    assert!(
        a.policies_for(
            &sid("alice"),
            Action::Read,
            &ttype("Ticket"),
            PageReq::unbounded()
        )
        .await
        .unwrap()
        .is_empty(),
        "Read policy cleared"
    );
    assert_eq!(
        a.policies_for(
            &sid("alice"),
            Action::Write,
            &ttype("Ticket"),
            PageReq::unbounded()
        )
        .await
        .unwrap()
        .items,
        vec![ticket_write],
        "Write policy survives clearing the Read policy"
    );
}

pub async fn deny_override_contract<A: Acl + Ontology>(a: &A) {
    seed_acl_base(a).await;

    // --- deny-override (deny wins over allow) ---
    a.define_role(&rid("blocked"))
        .await
        .expect("define blocked");
    a.assign_role(&sid("alice"), &rid("blocked"))
        .await
        .expect("assign blocked");
    a.grant(
        &rid("reader"),
        Action::Read,
        ttype("Customer"),
        Effect::Allow,
    )
    .await
    .expect("re-allow reader");
    a.grant(
        &rid("blocked"),
        Action::Read,
        ttype("Customer"),
        Effect::Deny,
    )
    .await
    .expect("deny via blocked");
    assert_eq!(
        a.check(&sid("alice"), Action::Read, &ttype("Customer"))
            .await
            .expect("check deny-override"),
        Decision::Deny,
        "a Deny grant in any of the subject's roles overrides Allow",
    );
    // Remove the deny -> Allow is restored.
    a.revoke(&rid("blocked"), Action::Read, &ttype("Customer"))
        .await
        .expect("revoke deny");
    assert_eq!(
        a.check(&sid("alice"), Action::Read, &ttype("Customer"))
            .await
            .expect("check after revoke"),
        Decision::Allow,
        "revoking the deny restores Allow",
    );
    // Upsert flips effect: granting Deny on the existing Allow key denies.
    a.grant(
        &rid("reader"),
        Action::Read,
        ttype("Customer"),
        Effect::Deny,
    )
    .await
    .expect("flip reader to deny");
    assert_eq!(
        a.check(&sid("alice"), Action::Read, &ttype("Customer"))
            .await
            .expect("check after flip"),
        Decision::Deny,
        "re-granting the same key with Deny upserts the effect",
    );
}

pub async fn set_policy_validation_contract<A: Acl + Ontology>(a: &A) {
    seed_acl_base(a).await;

    // --- set_policy write-time validation ---
    let malformed = Policy {
        target: ttype("Customer"),
        row_filter: Some(RowFilter::Compare {
            property: "region".into(),
            op: CompareOp::In,
            value: ScalarValue::Text("EU".into()), // In needs a list -> malformed
        }),
        deny_columns: vec![],
        mask_columns: vec![],
    };
    assert!(matches!(
        a.set_policy(&rid("reader"), Action::Read, malformed).await,
        Err(ControlPlaneError::Validation(_)),
    ));
    let unknown_prop = Policy {
        target: ttype("Customer"),
        row_filter: Some(RowFilter::Compare {
            property: "not_a_property".into(),
            op: CompareOp::Eq,
            value: ScalarValue::Int(1),
        }),
        deny_columns: vec![],
        mask_columns: vec![],
    };
    assert!(matches!(
        a.set_policy(&rid("reader"), Action::Read, unknown_prop)
            .await,
        Err(ControlPlaneError::Validation(_)),
    ));
    let undefined_type = Policy {
        target: ttype("NoSuchType"),
        row_filter: Some(RowFilter::Compare {
            property: "x".into(),
            op: CompareOp::Eq,
            value: ScalarValue::Int(1),
        }),
        deny_columns: vec![],
        mask_columns: vec![],
    };
    assert!(matches!(
        a.set_policy(&rid("reader"), Action::Read, undefined_type)
            .await,
        Err(ControlPlaneError::Validation(_)),
    ));
    let table_ok = Policy {
        target: ttable("main", "raw"),
        row_filter: Some(RowFilter::Compare {
            property: "anything".into(),
            op: CompareOp::Eq,
            value: ScalarValue::Int(1),
        }),
        deny_columns: vec![],
        mask_columns: vec![],
    };
    a.set_policy(&rid("reader"), Action::Read, table_ok)
        .await
        .expect("table-target structural ok");
}

pub async fn list_policies_contract<A: Acl + Ontology>(a: &A) {
    seed_acl_base(a).await;

    // --- list_policies: role-scoped read-back, ordered by (action, target-key) ---
    a.define_role(&rid("auditor")).await.unwrap();
    let p_widget_write = Policy {
        target: ttype("Widget"),
        row_filter: None,
        deny_columns: vec!["cost".into()],
        mask_columns: vec![],
    };
    let p_gadget_read = Policy {
        target: ttype("Gadget"),
        row_filter: None,
        deny_columns: vec![],
        mask_columns: vec!["name".into()],
    };
    let p_table_read = Policy {
        target: ttable("main", "widget"),
        row_filter: None,
        deny_columns: vec![],
        mask_columns: vec![],
    };
    // Insert out of order to prove the listing sorts.
    a.set_policy(&rid("auditor"), Action::Write, p_widget_write.clone())
        .await
        .unwrap();
    a.set_policy(&rid("auditor"), Action::Read, p_gadget_read.clone())
        .await
        .unwrap();
    a.set_policy(&rid("auditor"), Action::Read, p_table_read.clone())
        .await
        .unwrap();
    let listed = a
        .list_policies(&rid("auditor"), PageReq::unbounded())
        .await
        .unwrap();
    // Order: action ("read" < "write"), then target kind ("table" < "type"), then a, b.
    assert_eq!(
        listed.items,
        vec![
            RolePolicy {
                action: Action::Read,
                policy: p_table_read
            },
            RolePolicy {
                action: Action::Read,
                policy: p_gadget_read
            },
            RolePolicy {
                action: Action::Write,
                policy: p_widget_write.clone()
            },
        ],
        "list_policies returns the role's policies ordered by (action, target-key)"
    );
    // clear shrinks the listing; other rows untouched
    a.clear_policy(&rid("auditor"), Action::Read, &ttype("Gadget"))
        .await
        .unwrap();
    let listed = a
        .list_policies(&rid("auditor"), PageReq::unbounded())
        .await
        .unwrap();
    assert_eq!(listed.len(), 2, "cleared policy no longer listed");
    // unknown role -> NotFound (mirrors list_grants)
    assert!(matches!(
        a.list_policies(&rid("no-such-role"), PageReq::unbounded())
            .await,
        Err(ControlPlaneError::NotFound(_))
    ));
    // a policy with a row_filter round-trips through the listing intact
    let p_filtered = Policy {
        target: ttype("Customer"),
        row_filter: Some(RowFilter::Compare {
            property: "region".into(),
            op: CompareOp::Eq,
            value: ScalarValue::Text("emea".into()),
        }),
        deny_columns: vec![],
        mask_columns: vec![],
    };
    a.set_policy(&rid("auditor"), Action::Read, p_filtered.clone())
        .await
        .unwrap();
    let listed = a
        .list_policies(&rid("auditor"), PageReq::unbounded())
        .await
        .unwrap();
    assert!(
        listed.items.contains(&RolePolicy {
            action: Action::Read,
            policy: p_filtered
        }),
        "row_filter survives the role-scoped listing"
    );

    // --- grant / set_policy on a missing role -> NotFound ---
    assert!(matches!(
        a.grant(&rid("ghost"), Action::Read, ttype("X"), Effect::Allow)
            .await,
        Err(ControlPlaneError::NotFound(_))
    ));
    assert!(matches!(
        a.set_policy(
            &rid("ghost"),
            Action::Read,
            Policy {
                target: ttype("X"),
                row_filter: None,
                deny_columns: vec![],
                mask_columns: vec![],
            },
        )
        .await,
        Err(ControlPlaneError::NotFound(_))
    ));
}

pub async fn inheritance_contract<A: Acl + Ontology>(a: &A) {
    seed_acl_base(a).await;

    // --- role inheritance: edge invariants ---
    a.define_role(&rid("h_parent"))
        .await
        .expect("define h_parent");
    a.define_role(&rid("h_child"))
        .await
        .expect("define h_child");
    assert!(matches!(
        a.add_role_inheritance(&rid("h_parent"), &rid("h_nonexistent"))
            .await,
        Err(ControlPlaneError::NotFound(_)),
    ));
    assert!(matches!(
        a.add_role_inheritance(&rid("h_parent"), &rid("h_parent"))
            .await,
        Err(ControlPlaneError::Conflict(_)),
    ));
    a.add_role_inheritance(&rid("h_parent"), &rid("h_child"))
        .await
        .expect("add edge");
    a.add_role_inheritance(&rid("h_parent"), &rid("h_child"))
        .await
        .expect("add edge idempotent");
    assert!(matches!(
        a.add_role_inheritance(&rid("h_child"), &rid("h_parent"))
            .await,
        Err(ControlPlaneError::Conflict(_)),
    ));
    a.remove_role_inheritance(&rid("h_parent"), &rid("h_child"))
        .await
        .expect("remove edge");
    a.remove_role_inheritance(&rid("h_parent"), &rid("h_child"))
        .await
        .expect("remove idempotent");

    // --- role inheritance: resolution through check/policies_for ---
    a.define_subject(&sid("h_user"))
        .await
        .expect("define h_user");
    a.define_role(&rid("senior")).await.expect("define senior");
    a.define_role(&rid("junior")).await.expect("define junior");
    a.define_role(&rid("base")).await.expect("define base");
    a.assign_role(&sid("h_user"), &rid("senior"))
        .await
        .expect("assign senior");
    a.add_role_inheritance(&rid("senior"), &rid("junior"))
        .await
        .expect("senior inherits junior");
    a.add_role_inheritance(&rid("junior"), &rid("base"))
        .await
        .expect("junior inherits base");

    a.grant(&rid("junior"), Action::Read, ttype("Widget"), Effect::Allow)
        .await
        .expect("junior allow");
    assert_eq!(
        a.check(&sid("h_user"), Action::Read, &ttype("Widget"))
            .await
            .expect("check inherited allow"),
        Decision::Allow,
        "senior inherits junior's allow grant",
    );
    a.grant(&rid("base"), Action::Read, ttype("Gadget"), Effect::Allow)
        .await
        .expect("base allow");
    assert_eq!(
        a.check(&sid("h_user"), Action::Read, &ttype("Gadget"))
            .await
            .expect("check transitive allow"),
        Decision::Allow,
        "inheritance is transitive (senior -> junior -> base)",
    );
    a.grant(&rid("base"), Action::Read, ttype("Widget"), Effect::Deny)
        .await
        .expect("base deny");
    assert_eq!(
        a.check(&sid("h_user"), Action::Read, &ttype("Widget"))
            .await
            .expect("check inherited deny"),
        Decision::Deny,
        "an inherited Deny wins over an inherited Allow",
    );
    a.set_policy(
        &rid("junior"),
        Action::Read,
        Policy {
            target: ttype("Widget"),
            row_filter: None,
            deny_columns: vec!["cost".into()],
            mask_columns: vec![],
        },
    )
    .await
    .expect("junior policy");
    let inh_pols = a
        .policies_for(
            &sid("h_user"),
            Action::Read,
            &ttype("Widget"),
            PageReq::unbounded(),
        )
        .await
        .expect("inherited policies_for");
    assert!(
        inh_pols
            .items
            .iter()
            .any(|p| p.deny_columns == vec!["cost".to_string()]),
        "policies_for returns an inherited policy",
    );
    a.remove_role_inheritance(&rid("senior"), &rid("junior"))
        .await
        .expect("remove senior->junior");
    assert_eq!(
        a.check(&sid("h_user"), Action::Read, &ttype("Gadget"))
            .await
            .expect("check after remove"),
        Decision::Deny,
        "removing the edge drops transitively-inherited grants",
    );
}

pub async fn grants_and_roles_of_contract<A: Acl + Ontology>(a: &A) {
    seed_acl_base(a).await;

    // --- list_grants: content, order, NotFound, reflects revoke ---
    let mgmt = RoleId("mgmt".into());
    a.define_role(&mgmt).await.expect("define mgmt");
    a.grant(
        &mgmt,
        Action::Read,
        PolicyTarget::Type(TypeName("Widget".into())),
        Effect::Allow,
    )
    .await
    .expect("grant read");
    a.grant(
        &mgmt,
        Action::Write,
        PolicyTarget::Type(TypeName("Widget".into())),
        Effect::Allow,
    )
    .await
    .expect("grant write");
    let grants = a
        .list_grants(&mgmt, PageReq::unbounded())
        .await
        .expect("list_grants");
    assert_eq!(grants.items.len(), 2);
    assert!(grants.next.is_none());
    assert_eq!(grants.items[0].action, Action::Read, "action-ordered");
    assert_eq!(grants.items[0].effect, Effect::Allow);
    assert_eq!(
        grants.items[0].target,
        PolicyTarget::Type(TypeName("Widget".into()))
    );
    assert!(matches!(
        a.list_grants(&RoleId("no-such-role".into()), PageReq::unbounded())
            .await,
        Err(ControlPlaneError::NotFound(_))
    ));
    a.revoke(
        &mgmt,
        Action::Write,
        &PolicyTarget::Type(TypeName("Widget".into())),
    )
    .await
    .expect("revoke");
    assert_eq!(
        a.list_grants(&mgmt, PageReq::unbounded())
            .await
            .expect("relist")
            .items
            .len(),
        1
    );

    // --- roles_of: after assign/unassign; NotFound on unknown subject ---
    let who = SubjectId("mgmt-user".into());
    a.define_subject(&who).await.expect("subject");
    a.assign_role(&who, &mgmt).await.expect("assign");
    let mine = a
        .roles_of(&who, PageReq::unbounded())
        .await
        .expect("roles_of");
    assert_eq!(mine.items, vec![mgmt.clone()]);
    a.unassign_role(&who, &mgmt).await.expect("unassign");
    assert!(
        a.roles_of(&who, PageReq::unbounded())
            .await
            .expect("empty")
            .items
            .is_empty()
    );
    assert!(matches!(
        a.roles_of(&SubjectId("no-such-subject".into()), PageReq::unbounded())
            .await,
        Err(ControlPlaneError::NotFound(_))
    ));

    // --- delete_role: cascade observed, idempotent, re-creatable ---
    a.assign_role(&who, &mgmt).await.expect("re-assign");
    a.delete_role(&mgmt).await.expect("delete");
    assert!(!a.has_role(&who, &mgmt).await.expect("membership gone"));
    assert!(!a.list_roles().await.expect("roles").contains(&mgmt));
    a.delete_role(&mgmt).await.expect("idempotent");
    a.define_role(&mgmt).await.expect("re-create after delete");
    assert!(
        a.list_grants(&mgmt, PageReq::unbounded())
            .await
            .expect("fresh")
            .items
            .is_empty(),
        "re-created role has no stale grants"
    );
}

pub async fn unassign_contract<A: Acl + Ontology>(a: &A) {
    seed_acl_base(a).await;
    a.define_role(&rid("writer")).await.unwrap();
    a.assign_role(&sid("alice"), &rid("writer")).await.unwrap();
    a.grant(
        &rid("writer"),
        Action::Write,
        ttable("main", "raw"),
        Effect::Allow,
    )
    .await
    .unwrap();

    // --- inverses are idempotent no-ops on absent rows ---
    a.unassign_role(&sid("alice"), &rid("never-assigned"))
        .await
        .unwrap();
    a.revoke(&rid("reader"), Action::Read, &ttype("Nothing"))
        .await
        .unwrap();
    a.clear_policy(&rid("reader"), Action::Read, &ttype("Nothing"))
        .await
        .unwrap();

    // unassign actually unassigns: alice loses writer -> Write on raw denied
    a.unassign_role(&sid("alice"), &rid("writer"))
        .await
        .unwrap();
    assert_eq!(
        a.check(&sid("alice"), Action::Write, &ttable("main", "raw"))
            .await
            .unwrap(),
        Decision::Deny,
        "unassigned role's grants no longer apply"
    );
}
