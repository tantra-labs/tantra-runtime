//! `GET /api/v2/acp` — ACP agent WebSocket (agent plan 0019 Phase 2), exercised through the
//! real production router (`api_router_with`) so the mounted path is what clients use.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use futures::{SinkExt, StreamExt};
use serde_json::{Value, json};
use tantra_agent_core::SessionId;
use tantra_agent_llm::ScriptedFakeLlm;
use tantra_runtime_api_rest::{
    AppState, ChatRuntime, DEFAULT_USER_ID, LlmProviderRegistry, api_router_with,
};
use tokio_tungstenite::tungstenite::Message;
use tokio_tungstenite::{MaybeTlsStream, connect_async};

type WsStream = tokio_tungstenite::WebSocketStream<MaybeTlsStream<tokio::net::TcpStream>>;

async fn serve(state: AppState) -> std::net::SocketAddr {
    let router = api_router_with(state);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    tokio::spawn(async move {
        axum::serve(listener, router).await.unwrap();
    });
    addr
}

async fn next_json(ws: &mut WsStream) -> Value {
    loop {
        let msg = tokio::time::timeout(Duration::from_secs(10), ws.next())
            .await
            .expect("timeout")
            .expect("closed")
            .expect("ws error");
        if let Message::Text(t) = msg {
            return serde_json::from_str(&t).expect("json");
        }
    }
}

async fn call(ws: &mut WsStream, id: u64, method: &str, params: Value) -> (Value, String) {
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string(),
    ))
    .await
    .unwrap();
    let mut text = String::new();
    loop {
        let v = next_json(ws).await;
        if v.get("id") == Some(&json!(id)) {
            assert!(v.get("error").is_none(), "json-rpc error: {v}");
            return (v, text);
        }
        if v["method"] == "session/update"
            && v["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
        {
            if let Some(t) = v["params"]["update"]["content"]["text"].as_str() {
                text.push_str(t);
            }
        }
    }
}

#[tokio::test]
async fn test_acp_initialize_new_session_prompt() {
    let llm = Arc::new(ScriptedFakeLlm::new("default-llm"));
    llm.push_text_response("hello from acp");
    let registry = LlmProviderRegistry::new(llm, HashMap::new());
    let chat = ChatRuntime::with_provider_registry(registry).expect("chat");
    let addr = serve(AppState::default().with_chat_agent(chat)).await;
    let (mut ws, _) = connect_async(format!("ws://{addr}/api/v2/acp"))
        .await
        .expect("connect");

    let (init, _) = call(
        &mut ws,
        1,
        "initialize",
        json!({"protocolVersion":1,"clientCapabilities":{}}),
    )
    .await;
    assert!(init["result"]["protocolVersion"].is_number());

    let (new, _) = call(
        &mut ws,
        2,
        "session/new",
        json!({"cwd":"/","mcpServers":[]}),
    )
    .await;
    let sid = new["result"]["sessionId"]
        .as_str()
        .expect("sessionId")
        .to_owned();

    let (done, text) = call(
        &mut ws,
        3,
        "session/prompt",
        json!({"sessionId":sid,"prompt":[{"type":"text","text":"hi"}]}),
    )
    .await;
    assert_eq!(done["result"]["stopReason"], "end_turn");
    assert!(text.contains("hello from acp"), "got: {text:?}");
}

#[tokio::test]
async fn test_acp_without_chat_returns_503() {
    let addr = serve(AppState::default()).await;
    let err = connect_async(format!("ws://{addr}/api/v2/acp"))
        .await
        .expect_err("handshake must fail");
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status().as_u16(), 503);
        }
        other => panic!("expected HTTP error, got {other:?}"),
    }
}

#[tokio::test]
async fn test_acp_session_is_bound_to_caller_and_released_on_close() {
    let llm = Arc::new(ScriptedFakeLlm::new("default-llm"));
    let registry = LlmProviderRegistry::new(llm, HashMap::new());
    let chat = ChatRuntime::with_provider_registry(registry).expect("chat");
    let callers = chat.session_callers();
    let addr = serve(AppState::default().with_chat_agent(chat)).await;
    let (mut ws, _) = connect_async(format!("ws://{addr}/api/v2/acp?workspace=w1"))
        .await
        .expect("connect");
    call(
        &mut ws,
        1,
        "initialize",
        json!({"protocolVersion":1,"clientCapabilities":{}}),
    )
    .await;
    let (new, _) = call(
        &mut ws,
        2,
        "session/new",
        json!({"cwd":"/","mcpServers":[]}),
    )
    .await;
    let sid = SessionId(
        new["result"]["sessionId"]
            .as_str()
            .expect("sessionId")
            .parse::<uuid::Uuid>()
            .expect("uuid session id"),
    );
    assert_eq!(
        callers.caller_of(sid).await.as_deref(),
        Some(DEFAULT_USER_ID)
    );

    ws.close(None).await.expect("close");
    drop(ws);
    let mut released = false;
    for _ in 0..50 {
        if callers.caller_of(sid).await.is_none() {
            released = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert!(released, "binding must be released when the socket closes");
}

#[tokio::test]
async fn test_acp_workspace_with_slash_is_refused() {
    let llm = Arc::new(ScriptedFakeLlm::new("default-llm"));
    let registry = LlmProviderRegistry::new(llm, HashMap::new());
    let chat = ChatRuntime::with_provider_registry(registry).expect("chat");
    let addr = serve(AppState::default().with_chat_agent(chat)).await;
    let err = connect_async(format!("ws://{addr}/api/v2/acp?workspace=a%2Fb"))
        .await
        .expect_err("handshake must fail");
    match err {
        tokio_tungstenite::tungstenite::Error::Http(resp) => {
            assert_eq!(resp.status().as_u16(), 422);
        }
        other => panic!("expected HTTP error, got {other:?}"),
    }
}

async fn call_raw(ws: &mut WsStream, id: u64, method: &str, params: Value) -> Value {
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string(),
    ))
    .await
    .unwrap();
    loop {
        let v = next_json(ws).await;
        if v.get("id") == Some(&json!(id)) {
            return v;
        }
    }
}

#[tokio::test]
async fn test_acp_session_load_is_scoped_to_workspace() {
    let llm = Arc::new(ScriptedFakeLlm::new("default-llm"));
    llm.push_text_response("persisted reply");
    let registry = LlmProviderRegistry::new(llm, HashMap::new());
    let chat = ChatRuntime::with_provider_registry(registry).expect("chat");
    let addr = serve(AppState::default().with_chat_agent(chat)).await;
    let init = json!({"protocolVersion":1,"clientCapabilities":{}});

    let (mut ws, _) = connect_async(format!("ws://{addr}/api/v2/acp?workspace=a"))
        .await
        .expect("connect");
    call(&mut ws, 1, "initialize", init.clone()).await;
    let (new, _) = call(
        &mut ws,
        2,
        "session/new",
        json!({"cwd":"/","mcpServers":[]}),
    )
    .await;
    let sid = new["result"]["sessionId"].as_str().expect("id").to_owned();
    call(
        &mut ws,
        3,
        "session/prompt",
        json!({"sessionId":sid,"prompt":[{"type":"text","text":"hi"}]}),
    )
    .await;
    ws.close(None).await.expect("close");
    drop(ws);

    let load = json!({"sessionId":sid,"cwd":"/","mcpServers":[]});
    let (mut ws_b, _) = connect_async(format!("ws://{addr}/api/v2/acp?workspace=b"))
        .await
        .expect("connect");
    call(&mut ws_b, 1, "initialize", init.clone()).await;
    let v = call_raw(&mut ws_b, 2, "session/load", load.clone()).await;
    assert!(
        v.get("error").is_some(),
        "other workspace must be refused: {v}"
    );
    ws_b.close(None).await.expect("close");
    drop(ws_b);

    // Same caller, same workspace: loads at once (bindings are refcounted per caller, so a
    // binding the previous connection may still hold does not block it).
    let (mut ws_a, _) = connect_async(format!("ws://{addr}/api/v2/acp?workspace=a"))
        .await
        .expect("connect");
    call(&mut ws_a, 1, "initialize", init).await;
    let (v, text) = call_with_text(&mut ws_a, 10, "session/load", load.clone()).await;
    assert!(v.get("error").is_none(), "same workspace must load: {v}");
    assert!(text.contains("persisted reply"), "replay: {text:?}");
}

async fn call_with_text(
    ws: &mut WsStream,
    id: u64,
    method: &str,
    params: Value,
) -> (Value, String) {
    ws.send(Message::Text(
        json!({"jsonrpc":"2.0","id":id,"method":method,"params":params}).to_string(),
    ))
    .await
    .unwrap();
    let mut text = String::new();
    loop {
        let v = next_json(ws).await;
        if v.get("id") == Some(&json!(id)) {
            return (v, text);
        }
        if v["method"] == "session/update"
            && v["params"]["update"]["sessionUpdate"] == "agent_message_chunk"
        {
            if let Some(t) = v["params"]["update"]["content"]["text"].as_str() {
                text.push_str(t);
            }
        }
    }
}
