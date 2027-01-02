//! The two fail-closed paths in `service_runtime` must log the backend fault
//! they swallow. Status and body bytes are unchanged — only the log is new.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::extract::Request;
use axum::http::StatusCode;
use axum::routing::get;
use axum::{Router, middleware};
use control_plane_core::{
    Acl, Action, Auth, Catalog, ControlPlane, ControlPlaneError, Decision, Effect, Grant, Lineage,
    Ontology, Page, PageReq, Policy, PolicyTarget, Queue, Result as CpResult, RoleId, RolePolicy,
    SubjectId, Transforms, Tx,
};
use control_plane_memory::MemoryControlPlane;
use http_body_util::BodyExt;
use service_runtime::{AdminState, Subject, require_admin};
use tower::ServiceExt;
use tracing_test::traced_test;

#[tokio::test]
#[traced_test]
async fn error_response_logs_a_server_fault_and_stays_bodyless() {
    let e = ControlPlaneError::Backend("pool-exhausted-boom".into());
    let resp = service_runtime::error_response(&e);
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty(), "server-error branch stays bodyless");
    assert!(logs_contain("pool-exhausted-boom"));
    // Pin the message too: two sites now emit the same `error = %e` field shape,
    // so the detail alone would be satisfied by the other one. The message is
    // what a log-based alert keys on.
    assert!(logs_contain("control-plane fault"));
}

/// A client-error variant carries its message to the caller and must NOT be
/// logged as a server fault — the log is for faults, not for 400s.
#[tokio::test]
#[traced_test]
async fn error_response_does_not_log_a_client_error() {
    let e = ControlPlaneError::Validation("bad-role-name".into());
    let resp = service_runtime::error_response(&e);
    assert_eq!(resp.status(), StatusCode::BAD_REQUEST);
    assert!(
        !logs_contain("bad-role-name"),
        "client errors are not operator faults"
    );
}

fn boom() -> ControlPlaneError {
    ControlPlaneError::Backend("acl-backend-down-boom".into())
}

/// Every method faults. The gate only ever calls `has_role`, but the full
/// `Acl` surface is stubbed so `FaultAcl` satisfies the trait.
struct FaultAcl;

#[async_trait]
impl Acl for FaultAcl {
    async fn define_subject(&self, _id: &SubjectId) -> CpResult<()> {
        Err(boom())
    }
    async fn define_role(&self, _id: &RoleId) -> CpResult<()> {
        Err(boom())
    }
    async fn assign_role(&self, _subject: &SubjectId, _role: &RoleId) -> CpResult<()> {
        Err(boom())
    }
    async fn has_role(&self, _subject: &SubjectId, _role: &RoleId) -> CpResult<bool> {
        Err(boom())
    }
    async fn list_roles(&self) -> CpResult<Vec<RoleId>> {
        Err(boom())
    }
    async fn unassign_role(&self, _subject: &SubjectId, _role: &RoleId) -> CpResult<()> {
        Err(boom())
    }
    async fn add_role_inheritance(&self, _role: &RoleId, _inherits: &RoleId) -> CpResult<()> {
        Err(boom())
    }
    async fn remove_role_inheritance(&self, _role: &RoleId, _inherits: &RoleId) -> CpResult<()> {
        Err(boom())
    }
    async fn grant(
        &self,
        _role: &RoleId,
        _action: Action,
        _target: PolicyTarget,
        _effect: Effect,
    ) -> CpResult<()> {
        Err(boom())
    }
    async fn revoke(
        &self,
        _role: &RoleId,
        _action: Action,
        _target: &PolicyTarget,
    ) -> CpResult<()> {
        Err(boom())
    }
    async fn list_grants(&self, _role: &RoleId, _page: PageReq) -> CpResult<Page<Grant>> {
        Err(boom())
    }
    async fn roles_of(&self, _subject: &SubjectId, _page: PageReq) -> CpResult<Page<RoleId>> {
        Err(boom())
    }
    async fn delete_role(&self, _role: &RoleId) -> CpResult<()> {
        Err(boom())
    }
    async fn set_policy(&self, _role: &RoleId, _action: Action, _policy: Policy) -> CpResult<()> {
        Err(boom())
    }
    async fn clear_policy(
        &self,
        _role: &RoleId,
        _action: Action,
        _target: &PolicyTarget,
    ) -> CpResult<()> {
        Err(boom())
    }
    async fn list_policies(&self, _role: &RoleId, _page: PageReq) -> CpResult<Page<RolePolicy>> {
        Err(boom())
    }
    async fn check(
        &self,
        _subject: &SubjectId,
        _action: Action,
        _target: &PolicyTarget,
    ) -> CpResult<Decision> {
        Err(boom())
    }
    async fn policies_for(
        &self,
        _subject: &SubjectId,
        _action: Action,
        _target: &PolicyTarget,
        _page: PageReq,
    ) -> CpResult<Page<Policy>> {
        Err(boom())
    }
}

/// A `ControlPlane` that delegates every concern to an inner
/// [`MemoryControlPlane`] except `acl()`, which faults on every call.
struct FaultAclCp {
    inner: MemoryControlPlane,
    acl: FaultAcl,
}

#[async_trait]
impl ControlPlane for FaultAclCp {
    fn catalog(&self) -> &(dyn Catalog + Send + Sync) {
        self.inner.catalog()
    }
    fn ontology(&self) -> &(dyn Ontology + Send + Sync) {
        self.inner.ontology()
    }
    fn acl(&self) -> &(dyn Acl + Send + Sync) {
        &self.acl
    }
    fn lineage(&self) -> &(dyn Lineage + Send + Sync) {
        self.inner.lineage()
    }
    fn queue(&self) -> &(dyn Queue + Send + Sync) {
        self.inner.queue()
    }
    fn transforms(&self) -> &(dyn Transforms + Send + Sync) {
        self.inner.transforms()
    }
    fn auth(&self) -> &(dyn Auth + Send + Sync) {
        self.inner.auth()
    }
    async fn begin(&self) -> CpResult<Box<dyn Tx + Send>> {
        self.inner.begin().await
    }
}

#[tokio::test]
#[traced_test]
async fn admin_gate_logs_a_lookup_fault_and_still_403s() {
    let state = AdminState {
        // The gate never touches `auth` on this path; a fresh memory CP is enough.
        auth: Arc::new(MemoryControlPlane::new(Duration::from_millis(300))),
        cp: Arc::new(FaultAclCp {
            inner: MemoryControlPlane::new(Duration::from_millis(300)),
            acl: FaultAcl,
        }),
    };
    let app = Router::new()
        .route("/admin/ping", get(|| async { "pong" }))
        .route_layer(middleware::from_fn_with_state(state.clone(), require_admin))
        .with_state(state);
    let mut req = Request::builder()
        .uri("/admin/ping")
        .body(Body::empty())
        .unwrap();
    req.extensions_mut()
        .insert(Subject(SubjectId("alice".into())));
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::FORBIDDEN);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert_eq!(
        std::str::from_utf8(&body).unwrap(),
        "forbidden",
        "body contract unchanged"
    );
    assert!(
        logs_contain("acl-backend-down-boom"),
        "the swallowed fault must reach the operator"
    );
    assert!(
        logs_contain("admin role lookup fault"),
        "the message identifies which fail-closed arm fired"
    );
}
