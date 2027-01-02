//! resolve_governed is the single governance prologue: coarse Read gate (deny-by-default,
//! BEFORE existence is revealed), type resolution with the OnMissing 404/403/internal knob,
//! and the folded row-filter/denied/masked policy.

use std::time::Duration;

use control_plane_core::{
    Acl, Action, CompareOp, ControlPlaneError, Effect, ObjectType, Ontology, Policy, PolicyTarget,
    RoleId, RowFilter, ScalarValue, SubjectId, TypeName,
};
use control_plane_memory::MemoryControlPlane;
use query_api::governed::{OnMissing, resolve_governed};
use query_api::handler::QueryError;

fn order_type() -> ObjectType {
    ObjectType::build("Order", ("main", "orders"))
        .prop_req("id", "Long")
        .prop("status", "String")
        .prop("secret", "String")
        .identity("id")
        .done()
}

async fn seeded() -> (MemoryControlPlane, SubjectId) {
    let cp = MemoryControlPlane::new(Duration::from_millis(300));
    cp.define_type(order_type()).await.unwrap();
    let analyst = SubjectId("analyst".into());
    let reader = RoleId("reader".into());
    cp.define_subject(&analyst).await.unwrap();
    cp.define_role(&reader).await.unwrap();
    cp.assign_role(&analyst, &reader).await.unwrap();
    cp.grant(
        &reader,
        Action::Read,
        PolicyTarget::Type(TypeName("Order".into())),
        Effect::Allow,
    )
    .await
    .unwrap();
    (cp, analyst)
}

#[tokio::test]
async fn ungranted_subject_is_forbidden_before_existence_is_revealed() {
    let (cp, _) = seeded().await;
    let nobody = SubjectId("nobody".into());
    cp.define_subject(&nobody).await.unwrap();
    // A type that does NOT exist: an ungranted subject still gets Forbidden, not
    // UnknownType — the deny-before-existence-leak invariant.
    let err = resolve_governed(
        &cp,
        &cp,
        &nobody,
        &TypeName("Ghost".into()),
        OnMissing::NotFound,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, QueryError::Forbidden));
}

#[tokio::test]
async fn granted_but_missing_type_maps_per_on_missing() {
    let (cp, analyst) = seeded().await;
    let reader = RoleId("reader".into());
    // MemoryControlPlane's `grant` validates that a `Type` target exists at grant time
    // (it has no type-deletion API to un-define it afterward), so define "Ghost" here
    // purely to satisfy that check. The `resolve_governed` calls below are given
    // `missing`, a second, empty `MemoryControlPlane` that never defines "Ghost",
    // instead of `&cp`, so at read time the type genuinely resolves to `NotFound`
    // — the granted-but-missing state `OnMissing` maps.
    cp.define_type(ObjectType::build("Ghost", ("main", "ghost")).done())
        .await
        .unwrap();
    cp.grant(
        &reader,
        Action::Read,
        PolicyTarget::Type(TypeName("Ghost".into())),
        Effect::Allow,
    )
    .await
    .unwrap();

    let missing = MemoryControlPlane::new(Duration::from_millis(300));

    let err = resolve_governed(
        &missing,
        &cp,
        &analyst,
        &TypeName("Ghost".into()),
        OnMissing::NotFound,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, QueryError::UnknownType(t) if t == "Ghost"));

    let err = resolve_governed(
        &missing,
        &cp,
        &analyst,
        &TypeName("Ghost".into()),
        OnMissing::Forbidden,
    )
    .await
    .unwrap_err();
    assert!(matches!(err, QueryError::Forbidden));

    let err = resolve_governed(
        &missing,
        &cp,
        &analyst,
        &TypeName("Ghost".into()),
        OnMissing::Internal,
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        QueryError::ControlPlane(ControlPlaneError::NotFound(_))
    ));
}

#[tokio::test]
async fn folds_row_filters_denied_and_masked_from_policy() {
    let (cp, analyst) = seeded().await;
    let reader = RoleId("reader".into());
    cp.set_policy(
        &reader,
        Action::Read,
        Policy {
            target: PolicyTarget::Type(TypeName("Order".into())),
            row_filter: Some(RowFilter::Compare {
                property: "status".into(),
                op: CompareOp::Eq,
                value: ScalarValue::Text("open".into()),
            }),
            deny_columns: vec!["secret".into()],
            mask_columns: vec!["status".into()],
        },
    )
    .await
    .unwrap();

    let g = resolve_governed(
        &cp,
        &cp,
        &analyst,
        &TypeName("Order".into()),
        OnMissing::NotFound,
    )
    .await
    .unwrap();
    assert_eq!(g.otype.name.0, "Order");
    assert_eq!(g.row_filters.len(), 1);
    assert!(g.denied.contains("secret"));
    assert!(g.masked.contains("status"));
    // allowed() = properties minus denied, in property order.
    assert_eq!(g.allowed(), vec!["id".to_string(), "status".to_string()]);
    // identity "id" is neither denied nor masked.
    assert!(!g.identity_governed());
}

#[tokio::test]
async fn identity_governed_when_identity_is_masked() {
    let (cp, analyst) = seeded().await;
    let reader = RoleId("reader".into());
    cp.set_policy(
        &reader,
        Action::Read,
        Policy {
            target: PolicyTarget::Type(TypeName("Order".into())),
            row_filter: None,
            deny_columns: vec![],
            mask_columns: vec!["id".into()],
        },
    )
    .await
    .unwrap();
    let g = resolve_governed(
        &cp,
        &cp,
        &analyst,
        &TypeName("Order".into()),
        OnMissing::NotFound,
    )
    .await
    .unwrap();
    assert!(g.identity_governed());
}
