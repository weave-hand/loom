//! /objects/{type}/changes gate + error surface, over the memory control plane
//! and a default (no-feed) ServingEngine -- the pre-stream failure paths that
//! need no Postgres:
//!   * 403 before existence for an ungranted subject (deny-before-existence);
//!   * 404 for a granted-but-unknown type;
//!   * 400 for a malformed cursor and for a cursor minted for another type;
//!   * 400 for ?fields= naming an unknown/denied column;
//!   * 501 when the engine does not serve the feed (the production wire client
//!     until the engine-wire hop lands -- see FUTURE).
//!
//! rust_test (no fixture).

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use control_plane_core::{
    Acl, Action, Effect, ObjectType, Ontology, PolicyTarget, RoleId, SubjectId, TableRef, TypeName,
};
use control_plane_memory::MemoryControlPlane;
use control_plane_testkit::DelegatingControlPlane;
use http_body_util::BodyExt;
use query_api::http::{AppState, router};
use query_api::serving::{ActionEngine, Rows, ServingEngine, ServingError, SqlValue};
use service_runtime::Subject;
use tower::ServiceExt;

struct StubServing;

#[async_trait]
impl ServingEngine for StubServing {
    async fn fetch_rows(
        &self,
        _sql: &str,
        _params: &[SqlValue],
        _at: Option<control_plane_core::SnapshotId>,
    ) -> Result<Rows, ServingError> {
        Ok(Rows::default())
    }
    // changelog_latest / changelog_feed / await_changelog keep the trait's
    // default `Err(Unsupported)` bodies -- this stub serves no feed.
}

struct StubAction;

#[async_trait]
impl ActionEngine for StubAction {
    async fn write_object(
        &self,
        _table: &TableRef,
        _columns: &[String],
        _values: &[SqlValue],
        _logical_types: &[String],
        _nullable: &[bool],
        _event: control_plane_core::LineageEvent,
        _jobs: &[control_plane_core::NewJob],
    ) -> std::result::Result<control_plane_core::SnapshotId, ServingError> {
        Ok(control_plane_core::SnapshotId(0))
    }

    async fn overwrite_table(
        &self,
        _table: &TableRef,
        _columns: &[String],
        _rows: &[Vec<SqlValue>],
        _logical_types: &[String],
        _nullable: &[bool],
        _event: control_plane_core::LineageEvent,
        _jobs: &[control_plane_core::NewJob],
    ) -> std::result::Result<control_plane_core::SnapshotId, ServingError> {
        Err(ServingError::Engine("overwrite_table unsupported".into()))
    }
}

fn widget_type() -> ObjectType {
    ObjectType::build("Widget", ("main", "widget"))
        .prop_req("id", "Long")
        .prop("name", "String")
        .identity("id")
        .done()
}

/// Seed the real memory control plane: "Widget" (granted to "reader") and
/// "Nope" (granted to "reader_all", but never registered in `gated`'s
/// ontology -- so it is 404 on read despite the grant). "stranger" is defined
/// with no grant at all.
async fn seeded() -> DelegatingControlPlane {
    let mem = MemoryControlPlane::new(Duration::from_millis(300));
    mem.define_type(widget_type()).await.unwrap();
    mem.define_type(ObjectType::build("Nope", ("main", "nope")).done())
        .await
        .unwrap();

    let reader = RoleId("reader".into());
    let reader_all = RoleId("reader_all".into());
    mem.define_role(&reader).await.unwrap();
    mem.define_role(&reader_all).await.unwrap();
    mem.grant(
        &reader,
        Action::Read,
        PolicyTarget::Type(TypeName("Widget".into())),
        Effect::Allow,
    )
    .await
    .unwrap();
    mem.grant(
        &reader_all,
        Action::Read,
        PolicyTarget::Type(TypeName("Nope".into())),
        Effect::Allow,
    )
    .await
    .unwrap();

    for (name, role) in [
        ("stranger", None),
        ("reader", Some(&reader)),
        ("reader_all", Some(&reader_all)),
    ] {
        let subject = SubjectId(name.into());
        mem.define_subject(&subject).await.unwrap();
        if let Some(role) = role {
            mem.assign_role(&subject, role).await.unwrap();
        }
    }

    // A second, narrower `MemoryControlPlane` stands in for the real plane as the
    // *ontology* override: `mem.grant()` above needed "Nope" to exist to pass its
    // grant-time type-existence check, but `gated` only ever defines "Widget", so
    // a read against "Nope" genuinely 404s at read time despite the grant. This
    // gives up the old `GatedOntology`'s `unreachable!` tripwires on every other
    // method -- an unexpected ontology call now returns real memory behaviour
    // (e.g. `NotFound` with different message text) instead of panicking.
    let gated = MemoryControlPlane::new(Duration::from_millis(300));
    gated.define_type(widget_type()).await.unwrap();
    DelegatingControlPlane::new(Arc::new(mem)).with_ontology(Arc::new(gated))
}

async fn get(uri: &str, subject: &str) -> (StatusCode, String) {
    let app = router(AppState {
        cp: Arc::new(seeded().await),
        serving: Arc::new(StubServing),
        action_engine: Arc::new(StubAction),
        default_limit: 1000,
        gc_retention: std::time::Duration::from_secs(7 * 24 * 3600),
        naming: query_api::lineage_filter::local_naming(),
    });
    let mut req = Request::builder().uri(uri).body(Body::empty()).unwrap();
    req.extensions_mut()
        .insert(Subject(SubjectId(subject.into())));
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let body = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8_lossy(&body).into_owned())
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn changes_route_gates_and_maps_errors() {
    // 403: no grant, existence not revealed.
    let (status, _) = get("/objects/Widget/changes", "stranger").await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // 404: granted subject, unknown type.
    let (status, _) = get("/objects/Nope/changes", "reader_all").await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 400: malformed cursor (fails before any engine call).
    let (status, _) = get("/objects/Widget/changes?cursor=%21%21", "reader").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 400: cursor minted for another type.
    let alien = query_api::subscribe::SubscribeCursor {
        t: "Other".into(),
        b: Default::default(),
    }
    .to_opaque();
    let (status, _) = get(&format!("/objects/Widget/changes?cursor={alien}"), "reader").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 400: unknown ?fields= column.
    let (status, _) = get("/objects/Widget/changes?fields=nope", "reader").await;
    assert_eq!(status, StatusCode::BAD_REQUEST);

    // 501: the default engine serves no feed (cursor omitted => earliest, which
    // probes changelog_latest first).
    let (status, _) = get("/objects/Widget/changes", "reader").await;
    assert_eq!(status, StatusCode::NOT_IMPLEMENTED);
}
