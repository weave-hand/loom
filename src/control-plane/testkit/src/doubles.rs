//! Shared test doubles for the seven-concern [`ControlPlane`] facade.
//!
//! `ControlPlane` bundles seven accessors (`catalog`, `ontology`, `acl`,
//! `lineage`, `queue`, `transforms`, `auth`) plus `begin()`. Swapping out a
//! single concern for a test double — "make `acl()` fault while everything
//! else behaves normally" — means re-implementing all seven accessors and
//! `begin()` on a new struct, even though six of them are pure pass-through.
//! Every caller that has needed this has hand-rolled its own copy of that
//! decorator.
//!
//! [`DelegatingControlPlane`] is that decorator, written once: it wraps an
//! `inner: Arc<dyn ControlPlane>` and lets a test override any subset of the
//! seven concerns via consuming builder setters, while every un-overridden
//! accessor — and `begin()`, always — falls through to `inner`.
//!
//! [`FaultAcl`] and [`FaultAuth`] are the two faulting doubles every fault-
//! injection test reaches for: every method of the `Acl`/`Auth` trait returns
//! `Err` from a caller-supplied factory, so a single `DelegatingControlPlane`
//! override is enough to make one concern fail while the rest of the facade
//! keeps working.

use std::sync::Arc;

use async_trait::async_trait;
use control_plane_core::{
    Acl, Action, Auth, Catalog, ControlPlane, ControlPlaneError, Decision, Effect, Grant, Lineage,
    LockoutPolicy, NewServiceAccount, NewUser, Ontology, Page, PageReq, PasswordCredential, Policy,
    PolicyTarget, Queue, Redacted, Result, RoleId, RolePolicy, ServiceAccount, ServiceToken,
    SubjectId, Transforms, Tx, UserSummary,
};

/// A [`ControlPlane`] that delegates each of the seven concerns to an `inner`
/// plane unless a test has overridden it. `begin()` always delegates to
/// `inner` and is never overridable — see its doc comment below.
pub struct DelegatingControlPlane {
    inner: Arc<dyn ControlPlane>,
    catalog: Option<Arc<dyn Catalog + Send + Sync>>,
    ontology: Option<Arc<dyn Ontology + Send + Sync>>,
    acl: Option<Arc<dyn Acl + Send + Sync>>,
    lineage: Option<Arc<dyn Lineage + Send + Sync>>,
    queue: Option<Arc<dyn Queue + Send + Sync>>,
    transforms: Option<Arc<dyn Transforms + Send + Sync>>,
    auth: Option<Arc<dyn Auth + Send + Sync>>,
}

impl DelegatingControlPlane {
    /// Wrap `inner` with no concerns overridden — every accessor, and
    /// `begin()`, reaches `inner` unchanged.
    #[must_use]
    pub fn new(inner: Arc<dyn ControlPlane>) -> Self {
        DelegatingControlPlane {
            inner,
            catalog: None,
            ontology: None,
            acl: None,
            lineage: None,
            queue: None,
            transforms: None,
            auth: None,
        }
    }

    /// Override `catalog()`; every other concern still reaches `inner`.
    #[must_use]
    pub fn with_catalog(mut self, catalog: Arc<dyn Catalog + Send + Sync>) -> Self {
        self.catalog = Some(catalog);
        self
    }

    /// Override `ontology()`; every other concern still reaches `inner`.
    #[must_use]
    pub fn with_ontology(mut self, ontology: Arc<dyn Ontology + Send + Sync>) -> Self {
        self.ontology = Some(ontology);
        self
    }

    /// Override `acl()`; every other concern still reaches `inner`.
    #[must_use]
    pub fn with_acl(mut self, acl: Arc<dyn Acl + Send + Sync>) -> Self {
        self.acl = Some(acl);
        self
    }

    /// Override `lineage()`; every other concern still reaches `inner`.
    #[must_use]
    pub fn with_lineage(mut self, lineage: Arc<dyn Lineage + Send + Sync>) -> Self {
        self.lineage = Some(lineage);
        self
    }

    /// Override `queue()`; every other concern still reaches `inner`. Note
    /// that `begin()` is NOT affected by this override — see its doc comment.
    #[must_use]
    pub fn with_queue(mut self, queue: Arc<dyn Queue + Send + Sync>) -> Self {
        self.queue = Some(queue);
        self
    }

    /// Override `transforms()`; every other concern still reaches `inner`.
    #[must_use]
    pub fn with_transforms(mut self, transforms: Arc<dyn Transforms + Send + Sync>) -> Self {
        self.transforms = Some(transforms);
        self
    }

    /// Override `auth()`; every other concern still reaches `inner`.
    #[must_use]
    pub fn with_auth(mut self, auth: Arc<dyn Auth + Send + Sync>) -> Self {
        self.auth = Some(auth);
        self
    }
}

#[async_trait]
impl ControlPlane for DelegatingControlPlane {
    fn catalog(&self) -> &(dyn Catalog + Send + Sync) {
        self.catalog
            .as_deref()
            .unwrap_or_else(|| self.inner.catalog())
    }

    fn ontology(&self) -> &(dyn Ontology + Send + Sync) {
        self.ontology
            .as_deref()
            .unwrap_or_else(|| self.inner.ontology())
    }

    fn acl(&self) -> &(dyn Acl + Send + Sync) {
        self.acl.as_deref().unwrap_or_else(|| self.inner.acl())
    }

    fn lineage(&self) -> &(dyn Lineage + Send + Sync) {
        self.lineage
            .as_deref()
            .unwrap_or_else(|| self.inner.lineage())
    }

    fn queue(&self) -> &(dyn Queue + Send + Sync) {
        self.queue.as_deref().unwrap_or_else(|| self.inner.queue())
    }

    fn transforms(&self) -> &(dyn Transforms + Send + Sync) {
        self.transforms
            .as_deref()
            .unwrap_or_else(|| self.inner.transforms())
    }

    fn auth(&self) -> &(dyn Auth + Send + Sync) {
        self.auth.as_deref().unwrap_or_else(|| self.inner.auth())
    }

    /// Always delegates to `inner` and is deliberately NOT overridable: unlike
    /// the seven accessors above, there is no `with_begin`/override field. A
    /// swapped `queue()` does not change where `begin()`-staged work lands —
    /// work staged in the `Tx` this returns reaches `inner`'s queue even when
    /// `queue()` itself has been overridden to point at a different plane.
    async fn begin(&self) -> Result<Box<dyn Tx + Send>> {
        self.inner.begin().await
    }
}

/// A faulting [`Acl`] double: every method returns `Err((self.fault)())`. The
/// factory is re-invoked on every call (not cached), since `ControlPlaneError`
/// is not `Clone`.
pub struct FaultAcl<F> {
    fault: F,
}

impl<F> FaultAcl<F>
where
    F: Fn() -> ControlPlaneError + Send + Sync + 'static,
{
    /// Build a double whose every `Acl` method returns `Err(fault())`.
    pub fn new(fault: F) -> Self {
        FaultAcl { fault }
    }
}

#[async_trait]
impl<F> Acl for FaultAcl<F>
where
    F: Fn() -> ControlPlaneError + Send + Sync + 'static,
{
    async fn define_subject(&self, _id: &SubjectId) -> Result<()> {
        Err((self.fault)())
    }
    async fn define_role(&self, _id: &RoleId) -> Result<()> {
        Err((self.fault)())
    }
    async fn assign_role(&self, _subject: &SubjectId, _role: &RoleId) -> Result<()> {
        Err((self.fault)())
    }
    async fn has_role(&self, _subject: &SubjectId, _role: &RoleId) -> Result<bool> {
        Err((self.fault)())
    }
    async fn list_roles(&self) -> Result<Vec<RoleId>> {
        Err((self.fault)())
    }
    async fn unassign_role(&self, _subject: &SubjectId, _role: &RoleId) -> Result<()> {
        Err((self.fault)())
    }
    async fn add_role_inheritance(&self, _role: &RoleId, _inherits: &RoleId) -> Result<()> {
        Err((self.fault)())
    }
    async fn remove_role_inheritance(&self, _role: &RoleId, _inherits: &RoleId) -> Result<()> {
        Err((self.fault)())
    }
    async fn grant(
        &self,
        _role: &RoleId,
        _action: Action,
        _target: PolicyTarget,
        _effect: Effect,
    ) -> Result<()> {
        Err((self.fault)())
    }
    async fn revoke(&self, _role: &RoleId, _action: Action, _target: &PolicyTarget) -> Result<()> {
        Err((self.fault)())
    }
    async fn list_grants(&self, _role: &RoleId, _page: PageReq) -> Result<Page<Grant>> {
        Err((self.fault)())
    }
    async fn roles_of(&self, _subject: &SubjectId, _page: PageReq) -> Result<Page<RoleId>> {
        Err((self.fault)())
    }
    async fn delete_role(&self, _role: &RoleId) -> Result<()> {
        Err((self.fault)())
    }
    async fn set_policy(&self, _role: &RoleId, _action: Action, _policy: Policy) -> Result<()> {
        Err((self.fault)())
    }
    async fn clear_policy(
        &self,
        _role: &RoleId,
        _action: Action,
        _target: &PolicyTarget,
    ) -> Result<()> {
        Err((self.fault)())
    }
    async fn list_policies(&self, _role: &RoleId, _page: PageReq) -> Result<Page<RolePolicy>> {
        Err((self.fault)())
    }
    async fn check(
        &self,
        _subject: &SubjectId,
        _action: Action,
        _target: &PolicyTarget,
    ) -> Result<Decision> {
        Err((self.fault)())
    }
    async fn policies_for(
        &self,
        _subject: &SubjectId,
        _action: Action,
        _target: &PolicyTarget,
        _page: PageReq,
    ) -> Result<Page<Policy>> {
        Err((self.fault)())
    }
}

/// A faulting [`Auth`] double: every method returns `Err((self.fault)())`. The
/// factory is re-invoked on every call (not cached), since `ControlPlaneError`
/// is not `Clone`.
pub struct FaultAuth<F> {
    fault: F,
}

impl<F> FaultAuth<F>
where
    F: Fn() -> ControlPlaneError + Send + Sync + 'static,
{
    /// Build a double whose every `Auth` method returns `Err(fault())`.
    pub fn new(fault: F) -> Self {
        FaultAuth { fault }
    }
}

#[async_trait]
impl<F> Auth for FaultAuth<F>
where
    F: Fn() -> ControlPlaneError + Send + Sync + 'static,
{
    async fn create_user(&self, _user: &NewUser) -> Result<()> {
        Err((self.fault)())
    }
    async fn find_password_credential(
        &self,
        _username: &str,
    ) -> Result<Option<PasswordCredential>> {
        Err((self.fault)())
    }
    async fn create_session(
        &self,
        _subject: &SubjectId,
        _token_sha256: &[u8; 32],
        _expires_at: time::OffsetDateTime,
    ) -> Result<()> {
        Err((self.fault)())
    }
    async fn resolve_session(
        &self,
        _token_sha256: &[u8; 32],
        _now: time::OffsetDateTime,
    ) -> Result<Option<SubjectId>> {
        Err((self.fault)())
    }
    async fn revoke_session(&self, _token_sha256: &[u8; 32]) -> Result<()> {
        Err((self.fault)())
    }
    async fn has_any_user(&self) -> Result<bool> {
        Err((self.fault)())
    }
    async fn is_bootstrap_sealed(&self) -> Result<bool> {
        Err((self.fault)())
    }
    async fn seal_bootstrap(&self) -> Result<()> {
        Err((self.fault)())
    }
    async fn list_users(&self, _page: PageReq) -> Result<Page<UserSummary>> {
        Err((self.fault)())
    }
    async fn set_user_disabled(&self, _username: &str, _disabled: bool) -> Result<()> {
        Err((self.fault)())
    }
    async fn update_password(
        &self,
        _subject: &SubjectId,
        _new_phc: &Redacted<String>,
    ) -> Result<()> {
        Err((self.fault)())
    }
    async fn password_phc_for_subject(
        &self,
        _subject: &SubjectId,
    ) -> Result<Option<Redacted<String>>> {
        Err((self.fault)())
    }
    async fn revoke_subject_sessions(
        &self,
        _subject: &SubjectId,
        _keep: Option<&[u8; 32]>,
    ) -> Result<()> {
        Err((self.fault)())
    }
    async fn record_failed_login(
        &self,
        _username: &str,
        _now: time::OffsetDateTime,
        _policy: LockoutPolicy,
    ) -> Result<()> {
        Err((self.fault)())
    }
    async fn reset_failed_logins(&self, _username: &str) -> Result<()> {
        Err((self.fault)())
    }
    async fn create_service_account(&self, _account: &NewServiceAccount) -> Result<()> {
        Err((self.fault)())
    }
    async fn create_service_token(
        &self,
        _subject: &SubjectId,
        _token_sha256: &[u8; 32],
        _label: &str,
        _expires_at: time::OffsetDateTime,
    ) -> Result<()> {
        Err((self.fault)())
    }
    async fn resolve_service_token(
        &self,
        _token_sha256: &[u8; 32],
        _now: time::OffsetDateTime,
    ) -> Result<Option<SubjectId>> {
        Err((self.fault)())
    }
    async fn revoke_service_token(&self, _token_sha256: &[u8; 32]) -> Result<()> {
        Err((self.fault)())
    }
    async fn list_service_tokens(
        &self,
        _subject: &SubjectId,
        _page: PageReq,
    ) -> Result<Page<ServiceToken>> {
        Err((self.fault)())
    }
    async fn list_service_accounts(&self, _page: PageReq) -> Result<Page<ServiceAccount>> {
        Err((self.fault)())
    }
}
