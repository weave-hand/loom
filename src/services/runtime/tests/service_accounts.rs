use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::Body;
use axum::extract::Request;
use axum::http::{StatusCode, header::AUTHORIZATION};
use control_plane_core::{ADMIN_ROLE, Acl, Auth, ControlPlane, RoleId, SubjectId};
use control_plane_memory::MemoryControlPlane;
use http_body_util::BodyExt;
use service_runtime::{AuthState, service_account_routes, token_sha256};
use time::OffsetDateTime;
use tower::ServiceExt;

const ADMIN: &str = "root";
const MAX_TTL: Duration = Duration::from_secs(90 * 24 * 3600);

fn state(cp: Arc<MemoryControlPlane>) -> AuthState {
    AuthState::new(
        cp,
        Duration::from_secs(3600),
        service_runtime::LockoutPolicy::default(),
    )
}

/// Seed a session token for `subject` and return the bearer value.
async fn session_for(cp: &MemoryControlPlane, subject: &str, token: &str) {
    cp.create_session(
        &SubjectId(subject.into()),
        &token_sha256(token),
        OffsetDateTime::now_utc() + time::Duration::hours(1),
    )
    .await
    .unwrap();
}

/// Seed a session for `subject` AND grant it the reserved `admin` role — the
/// gate `service_account_routes` now checks (`ADMIN_ROLE`), mirroring
/// `crate::admin::require_admin`.
async fn admin_session_for(cp: &MemoryControlPlane, subject: &str, token: &str) {
    session_for(cp, subject, token).await;
    let sid = SubjectId(subject.into());
    cp.define_subject(&sid).await.unwrap();
    let role = RoleId(ADMIN_ROLE.to_string());
    cp.define_role(&role).await.unwrap();
    cp.assign_role(&sid, &role).await.unwrap();
}

/// Seed an admin session whose expiry is computed from `expires_at` instead of
/// wall-clock `now` — for tests that run on an injected clock, so the whole
/// test has one time source.
async fn admin_session_at(
    cp: &MemoryControlPlane,
    subject: &str,
    token: &str,
    expires_at: OffsetDateTime,
) {
    cp.create_session(&SubjectId(subject.into()), &token_sha256(token), expires_at)
        .await
        .unwrap();
    let sid = SubjectId(subject.into());
    cp.define_subject(&sid).await.unwrap();
    let role = RoleId(ADMIN_ROLE.to_string());
    cp.define_role(&role).await.unwrap();
    cp.assign_role(&sid, &role).await.unwrap();
}

fn app(cp: Arc<MemoryControlPlane>) -> Router {
    let cp_dyn: Arc<dyn ControlPlane> = cp.clone();
    service_account_routes(state(cp), cp_dyn, MAX_TTL)
}

/// The same service-account router, on a clock the test drives.
fn app_at(cp: Arc<MemoryControlPlane>, clock: &service_runtime::TestClock) -> Router {
    let cp_dyn: Arc<dyn ControlPlane> = cp.clone();
    let auth = state(cp).with_clock(Arc::new(clock.clone()));
    service_account_routes(auth, cp_dyn, MAX_TTL)
}

async fn send(
    app: Router,
    method: &str,
    uri: &str,
    bearer: Option<&str>,
    body: &str,
) -> (StatusCode, String) {
    let mut req = Request::builder().method(method).uri(uri);
    if !body.is_empty() {
        req = req.header("content-type", "application/json");
    }
    if let Some(b) = bearer {
        req = req.header(AUTHORIZATION, format!("Bearer {b}"));
    }
    let res = app
        .oneshot(req.body(Body::from(body.to_string())).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = res.into_body().collect().await.unwrap().to_bytes();
    (status, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn admin_creates_account_and_mints_token_once() {
    let cp = Arc::new(MemoryControlPlane::new(Duration::from_millis(300)));
    admin_session_for(&cp, ADMIN, "admin-tok").await;

    // create account
    let (st, _) = send(
        app(cp.clone()),
        "POST",
        "/auth/service-accounts",
        Some("admin-tok"),
        r#"{"name":"etl"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    // mint token → plaintext returned once
    let (st, body) = send(
        app(cp.clone()),
        "POST",
        "/auth/service-accounts/etl/tokens",
        Some("admin-tok"),
        r#"{"label":"primary","ttl_secs":3600}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let token = v["token"].as_str().unwrap();
    // the minted token resolves to the account
    assert_eq!(
        cp.resolve_service_token(&token_sha256(token), OffsetDateTime::now_utc())
            .await
            .unwrap(),
        Some(SubjectId("etl".into()))
    );
    // list never re-derives the plaintext
    let (st, list) = send(
        app(cp),
        "GET",
        "/auth/service-accounts/etl/tokens",
        Some("admin-tok"),
        "",
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        !list.contains(token),
        "list must not leak the plaintext token"
    );
}

/// `mint_token` stamps the token's expiry from the injected clock, so the
/// returned `expires_at` is exactly `clock.now() + ttl` — no wall-clock slack.
#[tokio::test]
async fn mint_token_expiry_comes_from_the_injected_clock() {
    let cp = Arc::new(MemoryControlPlane::new(Duration::from_millis(300)));
    let t0 = OffsetDateTime::from_unix_timestamp(1_700_000_000).unwrap();
    admin_session_at(&cp, ADMIN, "admin-tok", t0 + time::Duration::hours(1)).await;
    let clock = service_runtime::TestClock::new(t0);

    let (st, _) = send(
        app_at(cp.clone(), &clock),
        "POST",
        "/auth/service-accounts",
        Some("admin-tok"),
        r#"{"name":"etl"}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK);

    let (st, body) = send(
        app_at(cp, &clock),
        "POST",
        "/auth/service-accounts/etl/tokens",
        Some("admin-tok"),
        r#"{"label":"primary","ttl_secs":3600}"#,
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    assert_eq!(
        v["expires_at"].as_i64().unwrap(),
        (t0 + time::Duration::hours(1)).unix_timestamp(),
        "expiry is stamped from the injected clock, not wall time"
    );
}

#[tokio::test]
async fn non_admin_is_403_on_every_management_route() {
    let cp = Arc::new(MemoryControlPlane::new(Duration::from_millis(300)));
    session_for(&cp, "not-admin", "user-tok").await;
    for (method, uri, body) in [
        ("POST", "/auth/service-accounts", r#"{"name":"x"}"#),
        ("GET", "/auth/service-accounts", ""),
        (
            "POST",
            "/auth/service-accounts/x/tokens",
            r#"{"label":"l","ttl_secs":10}"#,
        ),
        ("GET", "/auth/service-accounts/x/tokens", ""),
        ("DELETE", "/auth/service-accounts/x/tokens/00", ""),
    ] {
        let (st, _) = send(app(cp.clone()), method, uri, Some("user-tok"), body).await;
        assert_eq!(
            st,
            StatusCode::FORBIDDEN,
            "{method} {uri} must be admin-only"
        );
    }
}

#[tokio::test]
async fn unauthenticated_is_401() {
    let cp = Arc::new(MemoryControlPlane::new(Duration::from_millis(300)));
    let (st, _) = send(app(cp), "GET", "/auth/service-accounts", None, "").await;
    assert_eq!(st, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn mint_over_max_ttl_is_400() {
    let cp = Arc::new(MemoryControlPlane::new(Duration::from_millis(300)));
    admin_session_for(&cp, ADMIN, "admin-tok").await;
    send(
        app(cp.clone()),
        "POST",
        "/auth/service-accounts",
        Some("admin-tok"),
        r#"{"name":"etl"}"#,
    )
    .await;
    let over = MAX_TTL.as_secs() + 1;
    let (st, _) = send(
        app(cp),
        "POST",
        "/auth/service-accounts/etl/tokens",
        Some("admin-tok"),
        &format!(r#"{{"label":"l","ttl_secs":{over}}}"#),
    )
    .await;
    assert_eq!(st, StatusCode::BAD_REQUEST);
}

#[tokio::test]
async fn revoke_makes_token_stop_resolving() {
    let cp = Arc::new(MemoryControlPlane::new(Duration::from_millis(300)));
    admin_session_for(&cp, ADMIN, "admin-tok").await;
    send(
        app(cp.clone()),
        "POST",
        "/auth/service-accounts",
        Some("admin-tok"),
        r#"{"name":"etl"}"#,
    )
    .await;
    let (_, body) = send(
        app(cp.clone()),
        "POST",
        "/auth/service-accounts/etl/tokens",
        Some("admin-tok"),
        r#"{"label":"primary","ttl_secs":3600}"#,
    )
    .await;
    let v: serde_json::Value = serde_json::from_str(&body).unwrap();
    let token = v["token"].as_str().unwrap().to_string();
    let token_id = v["token_id"].as_str().unwrap().to_string();
    // live before revoke
    assert!(
        cp.resolve_service_token(&token_sha256(&token), OffsetDateTime::now_utc())
            .await
            .unwrap()
            .is_some()
    );
    // revoke via the hex id
    let (st, _) = send(
        app(cp.clone()),
        "DELETE",
        &format!("/auth/service-accounts/etl/tokens/{token_id}"),
        Some("admin-tok"),
        "",
    )
    .await;
    assert_eq!(st, StatusCode::OK);
    assert!(
        cp.resolve_service_token(&token_sha256(&token), OffsetDateTime::now_utc())
            .await
            .unwrap()
            .is_none(),
        "a revoked token no longer resolves"
    );
}

#[tokio::test]
async fn management_closed_without_admin_role() {
    let cp = Arc::new(MemoryControlPlane::new(Duration::from_millis(300)));
    // A verified session that does NOT hold the reserved `admin` role ⇒ 403, even
    // for the subject named "root" — the gate checks the role, not the username.
    session_for(&cp, ADMIN, "admin-tok").await;
    let (st, _) = send(
        app(cp),
        "GET",
        "/auth/service-accounts",
        Some("admin-tok"),
        "",
    )
    .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
}
