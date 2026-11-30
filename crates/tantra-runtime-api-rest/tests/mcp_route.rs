//! `POST/DELETE /api/v2/mcp` (runtime plan 0014 B3) through the production router.

use std::collections::HashMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use serde_json::{Value, json};
use tantra_agent_llm::ScriptedFakeLlm;
use tantra_runtime_api_rest::chat_portfolio::SessionCallers;
use tantra_runtime_api_rest::{
    AppState, ChatRuntime, LlmProviderRegistry, McpSessions, ToolRuntime, api_router_with,
};
use tower::util::ServiceExt;

fn router() -> (axum::Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().expect("tmp");
    let registry = LlmProviderRegistry::new(Arc::new(ScriptedFakeLlm::new("m")), HashMap::new());
    let chat = ChatRuntime::with_provider_registry(registry).expect("chat");
    let state = AppState::default()
        .with_dossiers_dir(dir.path())
        .with_chat_agent(chat);
    (api_router_with(state), dir)
}

async fn send(
    router: &axum::Router,
    method: Method,
    session: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Option<String>, Value) {
    send_as(router, None, method, session, body).await
}

async fn send_as(
    router: &axum::Router,
    token: Option<&str>,
    method: Method,
    session: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Option<String>, Value) {
    let mut req = Request::builder().method(method).uri("/api/v2/mcp");
    if let Some(t) = token {
        req = req.header("authorization", format!("Bearer {t}"));
    }
    if let Some(s) = session {
        req = req.header("mcp-session-id", s);
    }
    if body.is_some() {
        req = req.header("content-type", "application/json");
    }
    let body = body
        .map(|b| Body::from(b.to_string()))
        .unwrap_or_else(Body::empty);
    let resp = router
        .clone()
        .oneshot(req.body(body).expect("req"))
        .await
        .expect("resp");
    let status = resp.status();
    let sid = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let bytes = axum::body::to_bytes(resp.into_body(), 4 * 1024 * 1024)
        .await
        .expect("body");
    let v = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, sid, v)
}

fn rpc(id: u64, method: &str, params: Value) -> Value {
    json!({"jsonrpc":"2.0","id":id,"method":method,"params":params})
}

async fn init(router: &axum::Router) -> String {
    let (status, sid, body) = send(
        router,
        Method::POST,
        None,
        Some(rpc(1, "initialize", json!({"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}))),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(
        body["result"]["capabilities"].get("prompts").is_some(),
        "{body}"
    );
    sid.expect("session header")
}

#[tokio::test]
async fn initialize_opens_session() {
    let (router, _d) = router();
    let sid = init(&router).await;
    assert!(!sid.is_empty());
}

#[tokio::test]
async fn tools_list_requires_header_and_lists_quant_tools() {
    let (router, _d) = router();
    let (status, _, _) = send(
        &router,
        Method::POST,
        None,
        Some(rpc(2, "tools/list", json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::BAD_REQUEST);
    let sid = init(&router).await;
    let (status, _, body) = send(
        &router,
        Method::POST,
        Some(&sid),
        Some(rpc(2, "tools/list", json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let names: Vec<&str> = body["result"]["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names.contains(&"tantra_portfolio_optimize"), "{names:?}");
    assert!(names.contains(&"publish_research_dossier"), "{names:?}");
}

#[tokio::test]
async fn price_derivatives_uses_real_engine() {
    let (router, _d) = router();
    let sid = init(&router).await;
    let (status, _, body) = send(
        &router,
        Method::POST,
        Some(&sid),
        Some(rpc(
            3,
            "tools/call",
            json!({"name":"tantra_price_derivatives","arguments":{"spot":"100","strike":"100","t_years":"1","risk_free_rate":"0.05","volatility":"0.2","option_type":"call"}}),
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let price = body["result"]["structuredContent"]["data"]["price"].as_str();
    assert!(price.is_some_and(|p| !p.is_empty()), "{body}");
}

#[tokio::test]
async fn sessions_are_caller_scoped() {
    let callers = SessionCallers::new();
    let sessions = McpSessions::new();
    let key = sessions.open("alice", &callers).await.expect("open");
    assert!(sessions.touch(&key, "bob").await.is_none());
    assert!(sessions.touch(&key, "alice").await.is_some());
    assert!(!sessions.close(&key, "bob", &callers).await);
    assert!(sessions.close(&key, "alice", &callers).await);
}

#[tokio::test]
async fn delete_closes_session() {
    let (router, _d) = router();
    let sid = init(&router).await;
    let (status, _, _) = send(&router, Method::DELETE, Some(&sid), None).await;
    assert_eq!(status, StatusCode::NO_CONTENT);
    let (status, _, _) = send(
        &router,
        Method::POST,
        Some(&sid),
        Some(rpc(2, "tools/list", json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn notification_is_accepted() {
    let (router, _d) = router();
    let sid = init(&router).await;
    let (status, _, _) = send(
        &router,
        Method::POST,
        Some(&sid),
        Some(json!({"jsonrpc":"2.0","method":"notifications/initialized","params":{}})),
    )
    .await;
    assert_eq!(status, StatusCode::ACCEPTED);
}

#[tokio::test]
async fn no_tool_runtime_is_503() {
    let router = api_router_with(AppState::default());
    let (status, _, body) = send(
        &router,
        Method::POST,
        None,
        Some(rpc(1, "initialize", json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(body["error"]["context"]["reason"], "mcp_not_configured");
}

#[tokio::test]
async fn mcp_works_without_chat() {
    let dir = tempfile::tempdir().expect("tmp");
    let state = AppState::default()
        .with_dossiers_dir(dir.path())
        .with_tool_runtime(Arc::new(ToolRuntime::presentation_only()));
    assert!(state.chat.is_none());
    let router = api_router_with(state);
    let sid = init(&router).await;
    let (status, _, body) = send(
        &router,
        Method::POST,
        Some(&sid),
        Some(rpc(2, "tools/list", json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let names: Vec<&str> = body["result"]["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    assert!(names.contains(&"tantra_portfolio_optimize"), "{names:?}");
    assert!(names.contains(&"publish_research_dossier"), "{names:?}");
}

#[tokio::test]
async fn per_caller_session_quota_is_enforced() {
    let callers = SessionCallers::new();
    let sessions = McpSessions::new();
    let limit = tantra_runtime_api_rest::MAX_MCP_SESSIONS_PER_CALLER;
    for _ in 0..limit {
        sessions
            .open("alice", &callers)
            .await
            .expect("within quota");
    }
    assert_eq!(
        sessions.open("alice", &callers).await,
        Err("mcp_caller_session_limit")
    );
    // Another caller is unaffected.
    assert!(sessions.open("bob", &callers).await.is_ok());
}

fn token_toml(entries: &[(&str, &str, &str)]) -> String {
    use sha2::{Digest, Sha256};
    let mut out = String::new();
    for (id, plain, scopes) in entries {
        let hash = hex::encode(Sha256::digest(plain.as_bytes()));
        out.push_str(&format!(
            "[[tokens]]\ntoken_id = \"{id}\"\ntoken_hash = \"sha256:{hash}\"\nscopes = [{scopes}]\nlabel = \"{id}\"\ncreated_at = \"2026-01-01T00:00:00Z\"\n"
        ));
    }
    out
}

#[tokio::test]
async fn another_caller_cannot_use_or_delete_a_session() {
    let dir = tempfile::tempdir().expect("tmp");
    let scopes = "\"read\", \"trade\"";
    let tokens = dir.path().join("tokens.toml");
    std::fs::write(
        &tokens,
        token_toml(&[
            ("alice", "alice-secret", scopes),
            ("bob", "bob-secret", scopes),
        ]),
    )
    .expect("write tokens");
    let state = AppState::default()
        .with_dossiers_dir(dir.path())
        .with_tool_runtime(Arc::new(ToolRuntime::presentation_only()));
    let mut config = tantra_runtime_api_rest::ApiConfig::default();
    config.auth.tokens_file = Some(tokens);
    let router = tantra_runtime_api_rest::api_router_with_config(state, &config).expect("router");

    let (status, sid, body) = send_as(
        &router,
        Some("alice-secret"),
        Method::POST,
        None,
        Some(rpc(1, "initialize", json!({"protocolVersion":"2024-11-05","capabilities":{},"clientInfo":{"name":"t","version":"1"}}))),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let sid = sid.expect("session header");

    let list = || Some(rpc(2, "tools/list", json!({})));
    let (status, _, body) = send_as(
        &router,
        Some("bob-secret"),
        Method::POST,
        Some(&sid),
        list(),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND, "{body}");
    assert_eq!(body["error"]["context"]["reason"], "mcp_session_not_found");
    let (status, _, _) = send_as(
        &router,
        Some("bob-secret"),
        Method::DELETE,
        Some(&sid),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);
    let (status, _, body) = send_as(
        &router,
        Some("alice-secret"),
        Method::POST,
        Some(&sid),
        list(),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let (status, _, _) = send_as(&router, None, Method::POST, Some(&sid), list()).await;
    assert_eq!(status, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn idle_sessions_are_pruned_by_prune_idle() {
    let callers = SessionCallers::new();
    let sessions = McpSessions::new();
    let key = sessions.open("alice", &callers).await.expect("open");
    assert_eq!(sessions.prune_idle(chrono::Utc::now(), &callers).await, 0);
    assert!(sessions.touch(&key, "alice").await.is_some());
    let later = chrono::Utc::now() + chrono::Duration::minutes(31);
    assert_eq!(sessions.prune_idle(later, &callers).await, 1);
    assert!(sessions.touch(&key, "alice").await.is_none());
}

#[tokio::test]
async fn library_run_job_and_loop_tools_are_wired() {
    let dir = tempfile::tempdir().expect("tmp");
    let state = AppState::default()
        .with_dossiers_dir(dir.path())
        .with_tool_runtime(Arc::new(ToolRuntime::presentation_only()));
    let router = api_router_with(state);
    let sid = init(&router).await;
    let (status, _, listed) = send(
        &router,
        Method::POST,
        Some(&sid),
        Some(rpc(2, "tools/list", json!({}))),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let names: Vec<&str> = listed["result"]["tools"]
        .as_array()
        .expect("tools")
        .iter()
        .filter_map(|t| t["name"].as_str())
        .collect();
    for want in [
        "tantra_library_search",
        "get_backtest_run",
        "strategy_loop_eval",
    ] {
        assert!(names.contains(&want), "{want} missing: {names:?}");
    }
    let calls = [
        ("tantra_library_search", json!({"query": "rsi"})),
        ("get_backtest_run", json!({"run_id": "does-not-exist"})),
        ("strategy_loop_eval", json!({})),
    ];
    for (i, (tool, args)) in calls.into_iter().enumerate() {
        let (status, _, body) = send(
            &router,
            Method::POST,
            Some(&sid),
            Some(rpc(
                10 + i as u64,
                "tools/call",
                json!({"name": tool, "arguments": args}),
            )),
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{tool}: {body}");
        assert!(
            !body.to_string().contains("not configured"),
            "{tool} reached an unwired port: {body}"
        );
    }
}
