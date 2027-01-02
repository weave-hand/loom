//! The fail-closed paths in `service_runtime` must log the backend fault they
//! swallow — `error_response`'s bodyless 500, the `/admin/*` gate's 403, and
//! `auth.rs`'s own bare-status 500 arms (`require_auth`, the login path, and
//! the rest). Status and body bytes are unchanged — only the log is new.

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
    LockoutPolicy, NewServiceAccount, NewUser, Ontology, Page, PageReq, PasswordCredential, Policy,
    PolicyTarget, Queue, Redacted, Result as CpResult, RoleId, RolePolicy, ServiceAccount,
    ServiceToken, SubjectId, Transforms, Tx, UserSummary,
};
use control_plane_memory::MemoryControlPlane;
use http_body_util::BodyExt;
use service_runtime::{AdminState, AuthState, Subject, login_routes, protect, require_admin};
use time::OffsetDateTime;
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

// ---------------------------------------------------------------------------
// auth.rs's own bare-status arms
// ---------------------------------------------------------------------------

fn auth_boom() -> ControlPlaneError {
    ControlPlaneError::Backend("auth-backend-down-boom".into())
}

/// Every `Auth` method faults. The paths under test touch only
/// `resolve_session` and `find_password_credential`, but the full surface is
/// stubbed so `FaultAuth` satisfies the trait.
struct FaultAuth;

#[async_trait]
impl Auth for FaultAuth {
    async fn create_user(&self, _user: &NewUser) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn find_password_credential(
        &self,
        _username: &str,
    ) -> CpResult<Option<PasswordCredential>> {
        Err(auth_boom())
    }
    async fn create_session(
        &self,
        _subject: &SubjectId,
        _token_sha256: &[u8; 32],
        _expires_at: OffsetDateTime,
    ) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn resolve_session(
        &self,
        _token_sha256: &[u8; 32],
        _now: OffsetDateTime,
    ) -> CpResult<Option<SubjectId>> {
        Err(auth_boom())
    }
    async fn revoke_session(&self, _token_sha256: &[u8; 32]) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn has_any_user(&self) -> CpResult<bool> {
        Err(auth_boom())
    }
    async fn is_bootstrap_sealed(&self) -> CpResult<bool> {
        Err(auth_boom())
    }
    async fn seal_bootstrap(&self) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn list_users(&self, _page: PageReq) -> CpResult<Page<UserSummary>> {
        Err(auth_boom())
    }
    async fn set_user_disabled(&self, _username: &str, _disabled: bool) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn update_password(
        &self,
        _subject: &SubjectId,
        _new_phc: &Redacted<String>,
    ) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn password_phc_for_subject(
        &self,
        _subject: &SubjectId,
    ) -> CpResult<Option<Redacted<String>>> {
        Err(auth_boom())
    }
    async fn revoke_subject_sessions(
        &self,
        _subject: &SubjectId,
        _keep: Option<&[u8; 32]>,
    ) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn record_failed_login(
        &self,
        _username: &str,
        _now: OffsetDateTime,
        _policy: LockoutPolicy,
    ) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn reset_failed_logins(&self, _username: &str) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn create_service_account(&self, _account: &NewServiceAccount) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn create_service_token(
        &self,
        _subject: &SubjectId,
        _token_sha256: &[u8; 32],
        _label: &str,
        _expires_at: OffsetDateTime,
    ) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn resolve_service_token(
        &self,
        _token_sha256: &[u8; 32],
        _now: OffsetDateTime,
    ) -> CpResult<Option<SubjectId>> {
        Err(auth_boom())
    }
    async fn revoke_service_token(&self, _token_sha256: &[u8; 32]) -> CpResult<()> {
        Err(auth_boom())
    }
    async fn list_service_tokens(
        &self,
        _subject: &SubjectId,
        _page: PageReq,
    ) -> CpResult<Page<ServiceToken>> {
        Err(auth_boom())
    }
    async fn list_service_accounts(&self, _page: PageReq) -> CpResult<Page<ServiceAccount>> {
        Err(auth_boom())
    }
}

fn fault_auth_state() -> AuthState {
    AuthState {
        auth: Arc::new(FaultAuth),
        session_ttl: Duration::from_secs(3600),
        lockout: LockoutPolicy::default(),
    }
}

/// `require_auth` is the gate every authenticated request passes. Under a
/// backend outage it returned a silent, bodyless 500 — the fault now reaches
/// the operator, with the wire response byte-identical.
#[tokio::test]
#[traced_test]
async fn require_auth_logs_a_resolve_fault_and_stays_bodyless() {
    let app = protect(
        Router::new().route("/ping", get(|| async { "pong" })),
        fault_auth_state(),
    );
    let req = Request::builder()
        .uri("/ping")
        .header("authorization", "Bearer some-token")
        .body(Body::empty())
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty(), "the bare-status 500 stays bodyless");
    assert!(
        logs_contain("auth-backend-down-boom"),
        "the swallowed fault must reach the operator"
    );
    assert!(logs_contain("control-plane fault"));
}

/// The login path's credential lookup is the other load-bearing arm: a Postgres
/// outage made every login a silent bodyless 500.
#[tokio::test]
#[traced_test]
async fn login_logs_a_credential_lookup_fault_and_stays_bodyless() {
    let app = login_routes(fault_auth_state());
    let req = Request::builder()
        .method("POST")
        .uri("/auth/login")
        .header("content-type", "application/json")
        .body(Body::from(r#"{"username":"alice","password":"hunter2"}"#))
        .unwrap();
    let resp = app.oneshot(req).await.unwrap();
    assert_eq!(resp.status(), StatusCode::INTERNAL_SERVER_ERROR);
    let body = resp.into_body().collect().await.unwrap().to_bytes();
    assert!(body.is_empty(), "the bare-status 500 stays bodyless");
    assert!(
        logs_contain("auth-backend-down-boom"),
        "the swallowed fault must reach the operator"
    );
    assert!(logs_contain("control-plane fault"));
}
