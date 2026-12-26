//! `GET /capabilities` is derived from the single route registry and agrees with the router.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::Value;
use tantra_runtime_server::{api_endpoints, api_router};
use tower::util::ServiceExt;

async fn call(method: &str, uri: &str) -> (StatusCode, Value) {
    let res = api_router()
        .oneshot(
            Request::builder()
                .method(method)
                .uri(v2(uri))
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn strings(value: &Value) -> Vec<String> {
    value
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v.as_str().unwrap().to_owned())
        .collect()
}

fn is_streaming_or_ws(path: &str) -> bool {
    matches!(
        path,
        "/stream" | "/ws/chat" | "/ws/live" | "/acp" | "/backtests/{id}/events"
    ) || path.starts_with("/ws/")
}

fn concrete_uri(path: &str) -> String {
    path.split('/')
        .map(|seg| {
            if seg.starts_with('{') && seg.ends_with('}') {
                match seg {
                    "{order_id}" => "ord1",
                    "{name}" => "main",
                    _ => "X.NSE",
                }
            } else {
                seg
            }
        })
        .collect::<Vec<_>>()
        .join("/")
}

#[tokio::test]
async fn capabilities_list_every_registry_endpoint_in_order() {
    let (status, body) = call("GET", "/capabilities").await;
    assert_eq!(status, StatusCode::OK);
    let manifest = &body["data"]["capabilities"];
    let want: Vec<String> = api_endpoints()
        .into_iter()
        .map(|(m, p)| format!("{m} {p}"))
        .collect();
    assert_eq!(strings(&manifest["endpoints"]), want);
}

#[tokio::test]
async fn the_not_implemented_flags_are_empty_and_match_router() {
    let (_, body) = call("GET", "/capabilities").await;
    let flagged = strings(&body["data"]["capabilities"]["not_implemented"]);
    assert!(flagged.is_empty(), "expected no not_implemented routes");
    let mut probed = Vec::new();
    for (method, path) in api_endpoints() {
        if is_streaming_or_ws(&path) {
            continue;
        }
        let uri = concrete_uri(&path);
        let (status, _) = call(&method, &uri).await;
        assert_ne!(status, StatusCode::METHOD_NOT_ALLOWED, "{method} {path}");
        if status == StatusCode::NOT_IMPLEMENTED {
            probed.push(format!("{method} {path}"));
        }
    }
    assert_eq!(flagged, probed);
}

#[test]
fn strategy_and_run_routes_are_in_api_endpoints() {
    let endpoints = api_endpoints();
    for (method, path) in [
        ("POST", "/strategies"),
        ("GET", "/strategies"),
        ("POST", "/backtests"),
        ("GET", "/backtests/{id}"),
        ("GET", "/backtests/{id}/journal"),
        ("POST", "/sweeps"),
        ("GET", "/sweeps/{id}"),
    ] {
        assert!(
            endpoints.iter().any(|(m, p)| m == method && p == path),
            "{method} {path} must be present in api_endpoints()"
        );
    }
}

#[tokio::test]
async fn probing_the_routes_answers_non_501_and_writes_nothing() {
    let dir = std::path::Path::new(env!("CARGO_TARGET_TMPDIR")).join("capabilities-probe-journals");
    let _ = std::fs::remove_dir_all(&dir);
    let state = tantra_runtime_server::AppState::default()
        .with_journals_dir(&dir, tantra_runtime_server::RunServiceConfig::default())
        .unwrap();
    let router = tantra_runtime_server::api_router_with(state);
    for (method, path) in api_endpoints() {
        if is_streaming_or_ws(&path) {
            continue;
        }
        let uri = concrete_uri(&path);
        let res = router
            .clone()
            .oneshot(
                Request::builder()
                    .method(method.as_str())
                    .uri(v2(&uri))
                    .header("content-type", "application/json")
                    .body(Body::from("{}"))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_ne!(res.status(), StatusCode::NOT_IMPLEMENTED, "{method} {path}");
    }
    let written = std::fs::read_dir(&dir).map_or(0, Iterator::count);
    let _ = std::fs::remove_dir_all(&dir);
    assert_eq!(written, 0, "the probe wrote into the journals root");
}

fn v2(uri: &str) -> String {
    if uri.starts_with("/api/") {
        uri.to_string()
    } else {
        format!("/api/v2{uri}")
    }
}
