//! Gap 0022: `/livez`, `/readyz` and `x-request-id` propagation.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use tantra_runtime_api_rest::{AppState, api_router_with};
use tower::util::ServiceExt;

async fn get(state: AppState, uri: &str, id: Option<&str>) -> (StatusCode, Option<String>, String) {
    let mut req = Request::builder().uri(uri);
    if let Some(id) = id {
        req = req.header("x-request-id", id);
    }
    let res = api_router_with(state)
        .oneshot(req.body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let rid = res
        .headers()
        .get("x-request-id")
        .map(|v| v.to_str().unwrap().to_owned());
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, rid, String::from_utf8(bytes.to_vec()).unwrap())
}

#[tokio::test]
async fn livez_needs_no_dependency() {
    let (status, _, body) = get(AppState::default(), "/livez", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body.contains("alive"));
}

#[tokio::test]
async fn readyz_is_ready_without_configured_dependencies() {
    let (status, _, body) = get(AppState::default(), "/readyz", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn readyz_is_503_when_the_lakehouse_root_is_unreadable() {
    let state = AppState::default().with_lakehouse_root("/nonexistent/tantra-lakehouse-root");
    let (status, _, body) = get(state, "/readyz", None).await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert!(body.contains("lakehouse"));
}

#[tokio::test]
async fn request_id_is_propagated_or_generated() {
    let (_, rid, _) = get(AppState::default(), "/livez", Some("abc-123")).await;
    assert_eq!(rid.as_deref(), Some("abc-123"));
    let (_, rid, _) = get(AppState::default(), "/livez", None).await;
    assert_eq!(rid.unwrap().len(), 36);
    let (_, rid, _) = get(AppState::default(), "/livez", Some("bad id with spaces")).await;
    assert_ne!(rid.as_deref(), Some("bad id with spaces"));
}
