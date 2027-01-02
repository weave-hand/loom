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
///
/// `TableControlPlane` is deliberately not implemented here; wrap the inner
/// plane directly if a test needs `begin_table`.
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

    /// Override `lineage()`; every other concern still reaches `inner`. Note
    /// that `begin()` is NOT affected by this override — see its doc comment.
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
    /// the seven accessors above, there is no `with_begin`/override field. Any
    /// work staged on the returned `Tx` — `enqueue` and `emit` alike — reaches
    /// `inner`'s queue/lineage even when `queue()`/`lineage()` have themselves
    /// been overridden to point at a different plane.
    async fn begin(&self) -> Result<Box<dyn Tx + Send>> {
        self.inner.begin().await
    }
}

/// Generates a whole `#[async_trait] impl $trait for $ty<F>` from a declarative
/// list of method signatures, each followed by `;` instead of a body. Every
/// generated method's body is the single faulting expression
/// `Err((self.fault)())` — the shared behavior of every method on both
/// [`FaultAcl`] and [`FaultAuth`].
///
/// This is the "whole-item" `macro_rules!` shape, not the "single-method-inside
/// a hand-written impl" shape: `macro_rules!` expands this invocation to a
/// complete, ordinary `impl` item *before* `#[async_trait]` ever runs, so the
/// attribute proc-macro sees an ordinary impl it can process normally. (The
/// other shape — invoking a `macro_rules!` for just one method's body inside a
/// hand-written `#[async_trait] impl { ... }` — does not work: the attribute
/// macro runs first and sees unexpanded macro-call tokens instead of methods.)
///
/// Every method signature is still listed explicitly, in trait-declaration
/// order, so the set of implemented methods is as visible here as it was
/// written out longhand — only the repeated `{ Err((self.fault)()) }` body and
/// `async fn` ceremony is collapsed. If `Acl`/`Auth` ever gains a method with
/// a default body, it must be listed here explicitly too, since the compiler
/// will not flag a defaulted method as missing from this list.
///
/// The matcher only accepts `&self`, non-generic methods; a `&mut self`
/// method or one with its own generics/lifetimes fails to match with an
/// opaque `no rules expected this token` error pointing at the signature
/// list, not at the actual cause.
macro_rules! faulting_impl {
    (
        impl $trait:ident for $ty:ident<F> {
            $(
                async fn $method:ident(&self $(, $arg:ident : $argty:ty)* $(,)?) -> $ret:ty;
            )*
        }
    ) => {
        #[async_trait]
        impl<F> $trait for $ty<F>
        where
            F: Fn() -> ControlPlaneError + Send + Sync + 'static,
        {
            $(
                async fn $method(&self, $($arg: $argty),*) -> $ret {
                    Err((self.fault)())
                }
            )*
        }
    };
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

faulting_impl! {
    impl Acl for FaultAcl<F> {
        async fn define_subject(&self, _id: &SubjectId) -> Result<()>;
        async fn define_role(&self, _id: &RoleId) -> Result<()>;
        async fn assign_role(&self, _subject: &SubjectId, _role: &RoleId) -> Result<()>;
        async fn has_role(&self, _subject: &SubjectId, _role: &RoleId) -> Result<bool>;
        async fn list_roles(&self) -> Result<Vec<RoleId>>;
        async fn unassign_role(&self, _subject: &SubjectId, _role: &RoleId) -> Result<()>;
        async fn add_role_inheritance(&self, _role: &RoleId, _inherits: &RoleId) -> Result<()>;
        async fn remove_role_inheritance(&self, _role: &RoleId, _inherits: &RoleId) -> Result<()>;
        async fn grant(
            &self,
            _role: &RoleId,
            _action: Action,
            _target: PolicyTarget,
            _effect: Effect,
        ) -> Result<()>;
        async fn revoke(&self, _role: &RoleId, _action: Action, _target: &PolicyTarget) -> Result<()>;
        async fn list_grants(&self, _role: &RoleId, _page: PageReq) -> Result<Page<Grant>>;
        async fn roles_of(&self, _subject: &SubjectId, _page: PageReq) -> Result<Page<RoleId>>;
        async fn delete_role(&self, _role: &RoleId) -> Result<()>;
        async fn set_policy(&self, _role: &RoleId, _action: Action, _policy: Policy) -> Result<()>;
        async fn clear_policy(
            &self,
            _role: &RoleId,
            _action: Action,
            _target: &PolicyTarget,
        ) -> Result<()>;
        async fn list_policies(&self, _role: &RoleId, _page: PageReq) -> Result<Page<RolePolicy>>;
        async fn check(
            &self,
            _subject: &SubjectId,
            _action: Action,
            _target: &PolicyTarget,
        ) -> Result<Decision>;
        async fn policies_for(
            &self,
            _subject: &SubjectId,
            _action: Action,
            _target: &PolicyTarget,
            _page: PageReq,
        ) -> Result<Page<Policy>>;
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

faulting_impl! {
    impl Auth for FaultAuth<F> {
        async fn create_user(&self, _user: &NewUser) -> Result<()>;
        async fn find_password_credential(
            &self,
            _username: &str,
        ) -> Result<Option<PasswordCredential>>;
        async fn create_session(
            &self,
            _subject: &SubjectId,
            _token_sha256: &[u8; 32],
            _expires_at: time::OffsetDateTime,
        ) -> Result<()>;
        async fn resolve_session(
            &self,
            _token_sha256: &[u8; 32],
            _now: time::OffsetDateTime,
        ) -> Result<Option<SubjectId>>;
        async fn revoke_session(&self, _token_sha256: &[u8; 32]) -> Result<()>;
        async fn has_any_user(&self) -> Result<bool>;
        async fn is_bootstrap_sealed(&self) -> Result<bool>;
        async fn seal_bootstrap(&self) -> Result<()>;
        async fn list_users(&self, _page: PageReq) -> Result<Page<UserSummary>>;
        async fn set_user_disabled(&self, _username: &str, _disabled: bool) -> Result<()>;
        async fn update_password(
            &self,
            _subject: &SubjectId,
            _new_phc: &Redacted<String>,
        ) -> Result<()>;
        async fn password_phc_for_subject(
            &self,
            _subject: &SubjectId,
        ) -> Result<Option<Redacted<String>>>;
        async fn revoke_subject_sessions(
            &self,
            _subject: &SubjectId,
            _keep: Option<&[u8; 32]>,
        ) -> Result<()>;
        async fn record_failed_login(
            &self,
            _username: &str,
            _now: time::OffsetDateTime,
            _policy: LockoutPolicy,
        ) -> Result<()>;
        async fn reset_failed_logins(&self, _username: &str) -> Result<()>;
        async fn create_service_account(&self, _account: &NewServiceAccount) -> Result<()>;
        async fn create_service_token(
            &self,
            _subject: &SubjectId,
            _token_sha256: &[u8; 32],
            _label: &str,
            _expires_at: time::OffsetDateTime,
        ) -> Result<()>;
        async fn resolve_service_token(
            &self,
            _token_sha256: &[u8; 32],
            _now: time::OffsetDateTime,
        ) -> Result<Option<SubjectId>>;
        async fn revoke_service_token(&self, _token_sha256: &[u8; 32]) -> Result<()>;
        async fn list_service_tokens(
            &self,
            _subject: &SubjectId,
            _page: PageReq,
        ) -> Result<Page<ServiceToken>>;
        async fn list_service_accounts(&self, _page: PageReq) -> Result<Page<ServiceAccount>>;
    }
}
