//! Tests for `control_plane_testkit::doubles`: `DelegatingControlPlane` and the
//! faulting `Acl`/`Auth` doubles.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use control_plane_core::{
    Acl, Action, Auth, ControlPlane, ControlPlaneError, NewJob, PolicyTarget, Queue, RoleId,
    SubjectId, TypeName,
};
use control_plane_memory::MemoryControlPlane;
use control_plane_testkit::{DelegatingControlPlane, FaultAcl, FaultAuth};
use time::OffsetDateTime;

const LOCK: Duration = Duration::from_millis(300);

fn job(kind: &str) -> NewJob {
    NewJob {
        kind: kind.into(),
        payload: serde_json::json!({}),
        run_at: None,
        priority: 0,
    }
}

fn boom() -> ControlPlaneError {
    ControlPlaneError::Backend("kit-boom".into())
}

/// The seven accessors as thin data addresses, in facade order. `MemoryControlPlane`'s
/// accessors return `self`, so the address behind `&dyn Ontology` is the plane's own —
/// which is what makes "did this accessor return the override or the inner?" checkable.
fn addrs(cp: &dyn ControlPlane) -> [*const (); 7] {
    [
        std::ptr::from_ref(cp.catalog()).cast::<()>(),
        std::ptr::from_ref(cp.ontology()).cast::<()>(),
        std::ptr::from_ref(cp.acl()).cast::<()>(),
        std::ptr::from_ref(cp.lineage()).cast::<()>(),
        std::ptr::from_ref(cp.queue()).cast::<()>(),
        std::ptr::from_ref(cp.transforms()).cast::<()>(),
        std::ptr::from_ref(cp.auth()).cast::<()>(),
    ]
}

/// A plane with no overrides must be indistinguishable from its inner.
#[tokio::test]
async fn undecorated_delegator_passes_the_facade_contract() {
    let cp = DelegatingControlPlane::new(Arc::new(MemoryControlPlane::new(LOCK)));
    control_plane_testkit::control_plane_facade_contract(&cp).await;
}

/// The override faults; every other concern, and `begin()`, still work.
#[tokio::test]
async fn acl_override_faults_while_the_rest_of_the_facade_works() {
    let cp = DelegatingControlPlane::new(Arc::new(MemoryControlPlane::new(LOCK)))
        .with_acl(Arc::new(FaultAcl::new(boom)));
    let err = cp.acl().list_roles().await.unwrap_err();
    assert_eq!(
        err.to_string(),
        "kit-boom",
        "the factory's error reaches the caller"
    );
    assert!(matches!(err, ControlPlaneError::Backend(_)));
    cp.queue().enqueue(job("kit")).await.unwrap();
    let tx = cp.begin().await.unwrap();
    tx.rollback().await.unwrap();
}

/// `ControlPlaneError` is not `Clone`: the factory must run on every call, so three
/// separate calls each produce a distinct message rather than one call's result
/// being cached and reused. A stateless factory (e.g. `boom`) can't distinguish
/// per-call invocation from cache-once-and-reuse, so the factory here is stateful:
/// it stamps each error with an incrementing call ordinal.
#[tokio::test]
async fn the_fault_factory_runs_on_every_call() {
    let calls = Arc::new(AtomicUsize::new(0));
    let counter = calls.clone();
    let acl = FaultAcl::new(move || {
        let n = counter.fetch_add(1, Ordering::SeqCst);
        ControlPlaneError::Backend(format!("kit-boom-{n}").into())
    });
    let subject = SubjectId("s".into());
    assert_eq!(
        acl.list_roles().await.unwrap_err().to_string(),
        "kit-boom-0"
    );
    assert_eq!(
        acl.check(
            &subject,
            Action::Read,
            &PolicyTarget::Type(TypeName("T".into()))
        )
        .await
        .unwrap_err()
        .to_string(),
        "kit-boom-1",
    );
    assert_eq!(
        acl.has_role(&subject, &RoleId("r".into()))
            .await
            .unwrap_err()
            .to_string(),
        "kit-boom-2",
    );
    assert_eq!(
        calls.load(Ordering::SeqCst),
        3,
        "the factory ran exactly once per call, not once total"
    );
}

/// Each setter swaps exactly one accessor; the other six still reach inner.
#[tokio::test]
async fn each_setter_swaps_only_its_own_concern() {
    let inner = Arc::new(MemoryControlPlane::new(LOCK));
    let over = Arc::new(MemoryControlPlane::new(LOCK));
    let inner_addr = Arc::as_ptr(&inner).cast::<()>();
    let over_addr = Arc::as_ptr(&over).cast::<()>();

    type Setter = fn(DelegatingControlPlane, Arc<MemoryControlPlane>) -> DelegatingControlPlane;
    let setters: [(&str, Setter); 7] = [
        ("catalog", |cp, o| cp.with_catalog(o)),
        ("ontology", |cp, o| cp.with_ontology(o)),
        ("acl", |cp, o| cp.with_acl(o)),
        ("lineage", |cp, o| cp.with_lineage(o)),
        ("queue", |cp, o| cp.with_queue(o)),
        ("transforms", |cp, o| cp.with_transforms(o)),
        ("auth", |cp, o| cp.with_auth(o)),
    ];
    for (i, (name, set)) in setters.iter().enumerate() {
        let cp = set(DelegatingControlPlane::new(inner.clone()), over.clone());
        for (j, got) in addrs(&cp).iter().enumerate() {
            let want = if i == j { over_addr } else { inner_addr };
            assert!(
                std::ptr::eq(*got, want),
                "with_{name}: accessor #{j} points at the wrong plane",
            );
        }
    }
}

/// `begin()` is NOT overridable: work staged in a transaction reaches the INNER
/// plane's queue even when `queue()` is swapped for a second plane.
#[tokio::test]
async fn begin_delegates_to_inner_even_with_an_overridden_queue() {
    let inner = Arc::new(MemoryControlPlane::new(LOCK));
    let other = Arc::new(MemoryControlPlane::new(LOCK));
    let cp = DelegatingControlPlane::new(inner.clone()).with_queue(other.clone());
    let mut tx = cp.begin().await.unwrap();
    tx.enqueue(job("begin-kit")).await.unwrap();
    let snap = tx.commit().await.unwrap();
    assert!(snap.is_none(), "a queue-only commit allocates no snapshot");
    let kinds = ["begin-kit".to_string()];
    assert!(
        other.dequeue(&kinds, "w").await.unwrap().is_none(),
        "begin() must NOT stage into the overridden queue",
    );
    assert!(
        inner.dequeue(&kinds, "w").await.unwrap().is_some(),
        "begin() always delegates to inner",
    );
}

/// The Auth double faults on the methods the runtime's auth gate touches.
#[tokio::test]
async fn fault_auth_returns_the_factory_error() {
    let auth = FaultAuth::new(boom);
    assert_eq!(
        auth.resolve_session(&[0u8; 32], OffsetDateTime::now_utc())
            .await
            .unwrap_err()
            .to_string(),
        "kit-boom",
    );
    assert_eq!(
        auth.find_password_credential("alice")
            .await
            .unwrap_err()
            .to_string(),
        "kit-boom",
    );
    assert_eq!(
        auth.has_any_user().await.unwrap_err().to_string(),
        "kit-boom"
    );
}
