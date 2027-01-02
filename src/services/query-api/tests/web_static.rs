use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::routing::get;
use query_api::web_static::{parse_allowed_origins, with_cors, with_static};
use tower::ServiceExt;

fn write_index(dir: &std::path::Path) {
    std::fs::write(dir.join("index.html"), "<!doctype html><title>loom</title>").unwrap();
}

#[tokio::test]
async fn serves_index_at_root_when_dir_set() {
    let tmp = std::env::temp_dir().join(format!("loomui-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    write_index(&tmp);
    let app = with_static(Router::new(), Some(tmp.clone()));
    let res = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
    assert!(
        std::str::from_utf8(&body)
            .unwrap()
            .contains("<title>loom</title>"),
        "root must serve index.html, got {body:?}"
    );
    let _cleanup = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn unknown_route_is_404_with_ui_enabled() {
    let tmp = std::env::temp_dir().join(format!("loomui-404-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    write_index(&tmp);
    // Router with NO /readyz route, UI enabled.
    let app = with_static(Router::new(), Some(tmp.clone()));
    for path in ["/readyz", "/objects/nope/extra"] {
        let res = app
            .clone()
            .oneshot(Request::builder().uri(path).body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(
            res.status(),
            StatusCode::NOT_FOUND,
            "{path} must 404, not serve index.html"
        );
        let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
        assert!(
            body.is_empty(),
            "{path} 404 must carry no body, got {body:?}"
        );
    }
    let _cleanup = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn unmatched_non_get_is_405_not_200() {
    let tmp = std::env::temp_dir().join(format!("loomui-405-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    write_index(&tmp);
    let app = with_static(Router::new(), Some(tmp.clone()));
    let res = app
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/readyz")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::METHOD_NOT_ALLOWED);
    let _cleanup = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn real_file_is_served_with_its_own_bytes() {
    let tmp = std::env::temp_dir().join(format!("loomui-file-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    write_index(&tmp);
    std::fs::write(tmp.join("config.js"), "window.LOOM_CONFIG={};").unwrap();
    let app = with_static(Router::new(), Some(tmp.clone()));
    let res = app
        .oneshot(
            Request::builder()
                .uri("/config.js")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"window.LOOM_CONFIG={};");
    let _cleanup = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn nested_real_file_is_served_with_its_own_bytes() {
    let tmp = std::env::temp_dir().join(format!("loomui-nested-{}", std::process::id()));
    std::fs::create_dir_all(tmp.join("sub")).unwrap();
    write_index(&tmp);
    std::fs::write(tmp.join("sub").join("x.js"), "export const x = 1;").unwrap();
    let app = with_static(Router::new(), Some(tmp.clone()));
    let res = app
        .oneshot(
            Request::builder()
                .uri("/sub/x.js")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
    assert_eq!(&body[..], b"export const x = 1;");
    let _cleanup = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn root_with_query_string_still_serves_index() {
    let tmp = std::env::temp_dir().join(format!("loomui-query-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    write_index(&tmp);
    let app = with_static(Router::new(), Some(tmp.clone()));
    let res = app
        .oneshot(
            Request::builder()
                .uri("/?component=x")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), 1024).await.unwrap();
    assert!(
        std::str::from_utf8(&body)
            .unwrap()
            .contains("<title>loom</title>"),
        "root must still serve index.html, got {body:?}"
    );
    let _cleanup = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn real_api_route_is_not_shadowed_by_fallback() {
    let tmp = std::env::temp_dir().join(format!("loomui-api-{}", std::process::id()));
    std::fs::create_dir_all(&tmp).unwrap();
    write_index(&tmp);
    let api = Router::new().route("/objects/foo", get(|| async { "api" }));
    let app = with_static(api, Some(tmp.clone()));
    let res = app
        .oneshot(
            Request::builder()
                .uri("/objects/foo")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::OK);
    let body = axum::body::to_bytes(res.into_body(), 64).await.unwrap();
    assert_eq!(&body[..], b"api");
    let _cleanup = std::fs::remove_dir_all(&tmp);
}

#[tokio::test]
async fn no_dir_means_404_at_root() {
    let app = with_static(Router::new(), None);
    let res = app
        .oneshot(Request::builder().uri("/").body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(res.status(), StatusCode::NOT_FOUND);
}

#[test]
fn parse_origins_splits_and_trims() {
    assert_eq!(parse_allowed_origins(""), Vec::<String>::new());
    assert_eq!(
        parse_allowed_origins("https://a.example, https://b.example"),
        vec![
            "https://a.example".to_string(),
            "https://b.example".to_string()
        ]
    );
}

#[tokio::test]
async fn preflight_from_allowed_origin_gets_cors_headers() {
    let origins = vec!["https://ui.example".to_string()];
    let app = with_cors(
        axum::Router::new().route("/auth/login", axum::routing::post(|| async { "" })),
        &origins,
    );
    let res = app
        .oneshot(
            axum::http::Request::builder()
                .method("OPTIONS")
                .uri("/auth/login")
                .header("origin", "https://ui.example")
                .header("access-control-request-method", "POST")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(
        res.headers().get("access-control-allow-origin").unwrap(),
        "https://ui.example"
    );
}

#[tokio::test]
async fn empty_origins_adds_no_cors_layer() {
    let app = with_cors(
        axum::Router::new().route("/auth/login", axum::routing::post(|| async { "" })),
        &[],
    );
    let res = app
        .oneshot(
            axum::http::Request::builder()
                .method("OPTIONS")
                .uri("/auth/login")
                .header("origin", "https://ui.example")
                .header("access-control-request-method", "POST")
                .body(axum::body::Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert!(res.headers().get("access-control-allow-origin").is_none());
}
