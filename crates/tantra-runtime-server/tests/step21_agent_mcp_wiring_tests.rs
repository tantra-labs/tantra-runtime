//! Step 21 Phase 2 integration tests:
//! - `tantra-runtime` gap 0049: session-attested `data_ref_ids` on `DossierSinkPort`
//! - `tantra-runtime` gap 0047: external MCP `report_research_step` -> `/api/v2/stream` + chat `ToolFinished`
//! - `tantra-agent` gap 0021: `TraderLoopActor` + `SqliteDecisionAuditStore` + MCP `explain_decision`
//! - `tantra-agent` gap 0025: `tantra.jsonc` specialist registry and per-model `CoordinationMode`

use std::collections::{HashMap, VecDeque};
use std::path::Path;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{TimeZone, Utc};
use futures::{SinkExt, StreamExt};
use http_body_util::BodyExt;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_agent_chat::{
    CallId, CoordinationMode, InMemorySessionStore, SessionEvent, ToolContext, ToolOutcome,
    ToolRegistry, TurnId,
};
use tantra_agent_core::{
    AgentBudget, AgentSpec, DecisionParser, DossierSinkPort, OutputContract, SessionId,
};
use tantra_agent_llm::{LlmError, LlmProvider};
use tantra_agent_replay::DecisionAuditReader;
use tantra_agent_trader_loop::{SamplingFingerprint, TraderConfig};
use tantra_core::{
    AlgoId, Decision, Exchange, InstrumentId, OrderSide, Price, PriceBand, Quantity,
};
use tantra_market_store::ports::PortResult;
use tantra_market_store::wire::{QuoteTick, UnixNanos};
use tantra_research::{ResearchDossier, VerificationStatus};
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits, RiskStrictness};
use tantra_runtime_engine::runtime::market_feed::ports::QuoteReader;
use tantra_runtime_server::chat::{ChatRuntime, LlmProviderRegistry, publish_tool_progress};
use tantra_runtime_server::dossier_sink::RuntimeDossierSink;
use tantra_runtime_server::dossiers::ResearchStepStatus;
use tantra_runtime_server::specialists::{apply_specialists, load_specialists_from_paths};
use tantra_runtime_server::trader_loop::{TraderLoopActor, normalize_sqlite_url};
use tantra_runtime_server::{
    ApiConfig, AppState, AuthConfig, JwtClaims, JwtConfig, ToolRuntime, api_router_with,
    api_router_with_config, serve_with_config,
};
use tokio_tungstenite::connect_async;
use tokio_tungstenite::tungstenite::Message as WsMessage;
use tower::ServiceExt;

// ---------------------------------------------------------------------------
// Shared test helpers
// ---------------------------------------------------------------------------

const TEST_JWT_SECRET: &[u8] = b"step21-phase2-hmac-secret-key-32b!";
const TEST_ISSUER: &str = "tantra";
const TEST_AUDIENCE: &str = "tantra-api";

fn jwt_api_config() -> ApiConfig {
    let mut cfg = ApiConfig::default();
    cfg.auth = AuthConfig {
        tokens_file: None,
        audit_log_path: None,
        audit_max_bytes: None,
        jwt_config: Some(JwtConfig {
            hmac_secret: Some(TEST_JWT_SECRET.to_vec()),
            rsa_public_key: None,
            issuer: TEST_ISSUER.to_string(),
            audience: TEST_AUDIENCE.to_string(),
        }),
    };
    cfg
}

fn mint_jwt(sub: &str) -> String {
    let claims: JwtClaims = serde_json::from_value(json!({
        "sub": sub,
        "exp": (Utc::now().timestamp() + 3600) as usize,
        "iat": Utc::now().timestamp() as usize,
        "iss": TEST_ISSUER,
        "aud": TEST_AUDIENCE,
        "jti": format!("jti-{sub}"),
        "scopes": ["read", "write", "trade", "admin"],
    }))
    .expect("valid JwtClaims");
    jsonwebtoken::encode(
        &jsonwebtoken::Header::default(),
        &claims,
        &jsonwebtoken::EncodingKey::from_secret(TEST_JWT_SECRET),
    )
    .expect("mint test jwt")
}

async fn post_mcp(
    router: &axum::Router,
    bearer: Option<&str>,
    session_id: Option<&str>,
    payload: Value,
) -> (StatusCode, Option<String>, Value) {
    let mut builder = Request::builder()
        .method("POST")
        .uri("/api/v2/mcp")
        .header("content-type", "application/json")
        .header("accept", "application/json, text/event-stream");
    if let Some(token) = bearer {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    if let Some(sid) = session_id {
        builder = builder.header("mcp-session-id", sid);
    }
    let resp = router
        .clone()
        .oneshot(builder.body(Body::from(payload.to_string())).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let sid = resp
        .headers()
        .get("mcp-session-id")
        .and_then(|v| v.to_str().ok())
        .map(str::to_owned);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body: Value = if bytes.is_empty() {
        Value::Null
    } else {
        serde_json::from_slice(&bytes).unwrap_or_else(|_| {
            let text = String::from_utf8_lossy(&bytes);
            text.lines()
                .find_map(|l| l.strip_prefix("data: "))
                .and_then(|d| serde_json::from_str(d).ok())
                .unwrap_or_else(|| json!({ "raw": text.to_string() }))
        })
    };
    (status, sid, body)
}

async fn init_mcp_session(router: &axum::Router, bearer: Option<&str>) -> String {
    let (status, sid, _body) = post_mcp(
        router,
        bearer,
        None,
        json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "initialize",
            "params": {
                "protocolVersion": "2025-03-26",
                "capabilities": {},
                "clientInfo": { "name": "step21-test", "version": "0.1.0" }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    sid.expect("initialize must return mcp-session-id")
}

fn sample_dossier_with_refs(
    n: u128,
    data_ref_ids: Vec<String>,
    backtest_run_ids: Vec<String>,
) -> ResearchDossier {
    let v = json!({
        "dossier_id": format!("00000000-0000-4000-8000-{n:012}"),
        "use_case": "custom_research",
        "question": "Is RELIANCE valuation supported by cash flow?",
        "summary": "Cash flow growth supports current multiple.",
        "receipt": {
            "receipt_id": format!("00000000-0000-4000-8000-{:012}", n + 1000),
            "as_of_ist": "2026-11-27T15:30:00+05:30",
            "fee_schedule_id": "nse-equity-2026",
            "status": "verified",
            "data_ref_ids": data_ref_ids,
            "backtest_run_ids": backtest_run_ids,
        }
    });
    serde_json::from_value(v).expect("valid ResearchDossier JSON")
}

// ---------------------------------------------------------------------------
// 1. Runtime Gap 0049 — Attested data refs on DossierSinkPort (all 4 cases)
// ---------------------------------------------------------------------------

#[tokio::test]
async fn gap_0049_mcp_publish_with_session_resolved_data_refs_verifies() {
    let dir = tempfile::tempdir().unwrap();
    let tools = Arc::new(ToolRuntime::presentation_only());
    let state = AppState::default()
        .with_dossiers_dir(dir.path().join("dossiers"))
        .with_tool_runtime(Arc::clone(&tools));
    let router = api_router_with(state);

    let mcp_sid = init_mcp_session(&router, None).await;

    // Discover the MCP tools and invoke an option-pricing or allocation tool in the same MCP
    // session so the MCP server registers a session-scoped `data_ref_id` in DataReferenceStore.
    let (l_status, _, list_body) = post_mcp(
        &router,
        None,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/list",
            "params": {}
        }),
    )
    .await;
    assert_eq!(l_status, StatusCode::OK, "tools/list failed: {list_body}");
    let tool_names: Vec<String> = list_body["result"]["tools"]
        .as_array()
        .unwrap_or_else(|| panic!("missing tools array: {list_body}"))
        .iter()
        .filter_map(|t| t["name"].as_str().map(str::to_owned))
        .collect();

    fn find_ref_id(v: &Value) -> Option<String> {
        match v {
            Value::String(s)
                if s.starts_with("$tantra/ref/")
                    || s.starts_with("ref_")
                    || s.starts_with("dref_") =>
            {
                Some(s.clone())
            }
            Value::Object(map) => {
                for key in ["ref_id", "data_ref_id", "reference_id", "data_ref"] {
                    if let Some(s) = map.get(key).and_then(Value::as_str)
                        && !s.is_empty()
                    {
                        return Some(s.to_string());
                    }
                }
                map.values().find_map(find_ref_id)
            }
            Value::Array(arr) => arr.iter().find_map(find_ref_id),
            _ => None,
        }
    }

    // Invoke `tantra_price_derivatives` in the same MCP session so the MCP server registers a
    // session-scoped data reference in its DataReferenceStore.
    let (g_status, _, g_body) = post_mcp(
        &router,
        None,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "tantra_price_derivatives",
                "arguments": {
                    "spot": dec!(2500),
                    "strike": dec!(2500),
                    "t_years": dec!(0.25),
                    "risk_free_rate": dec!(0.065),
                    "volatility": dec!(0.20),
                    "option_type": "call"
                }
            }
        }),
    )
    .await;
    assert_eq!(
        g_status,
        StatusCode::OK,
        "derivatives HTTP failed: {g_body}"
    );
    assert!(
        g_body.get("error").is_none(),
        "derivatives RPC error: {g_body}"
    );
    let g_text = g_body["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("missing tool text in {g_body}"));
    let g_env: Value = serde_json::from_str(g_text).expect("tool JSON envelope");

    let ref_id = if let Some(id) = find_ref_id(&g_env) {
        id
    } else {
        // Fallback: invoke `tantra_indicator_compute` with a large series in case small payloads
        // are inlined without a ref handle.
        let ind_schema = list_body["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .find(|t| t["name"].as_str() == Some("tantra_indicator_compute"))
            .cloned()
            .unwrap_or(Value::Null);
        let closes: Vec<i64> = (0..400).map(|i| 2400 + i).collect();
        let (_, _, ind_body) = post_mcp(
            &router,
            None,
            Some(&mcp_sid),
            json!({
                "jsonrpc": "2.0",
                "id": 20,
                "method": "tools/call",
                "params": {
                    "name": "tantra_indicator_compute",
                    "arguments": {
                        "indicator": "SMA",
                        "prices": closes,
                        "close": closes,
                        "values": closes,
                        "params": { "length": 20 },
                        "period": 20,
                        "length": 20
                    }
                }
            }),
        )
        .await;
        let ind_text = ind_body["result"]["content"][0]["text"]
            .as_str()
            .unwrap_or("");
        let ind_env: Value = serde_json::from_str(ind_text).unwrap_or(Value::Null);
        find_ref_id(&ind_env).unwrap_or_else(|| {
            let mc_schema = list_body["result"]["tools"]
                .as_array()
                .unwrap()
                .iter()
                .find(|t| t["name"].as_str() == Some("tantra_monte_carlo"))
                .cloned()
                .unwrap_or(Value::Null);
            panic!(
                "expected ref_id in derivatives ({g_env}) or indicator ({ind_body}, schema: {ind_schema}, mc_schema: {mc_schema}, tools: {tool_names:?})"
            )
        })
    };

    let dossier = sample_dossier_with_refs(101, vec![ref_id.clone()], vec![]);
    let dossier_id = dossier.dossier_id();

    let (status, _, call_body) = post_mcp(
        &router,
        None,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "publish_research_dossier",
                "arguments": {
                    "dossier": serde_json::to_value(&dossier).unwrap()
                }
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "MCP body: {call_body}");
    assert_ne!(
        call_body["result"]["isError"],
        json!(true),
        "publish_research_dossier failed: {call_body}"
    );
    let text = call_body["result"]["content"][0]["text"]
        .as_str()
        .expect("tool text content");
    let envelope: Value = serde_json::from_str(text).expect("json tool output");
    let effective = envelope["data"]["effective_status"]
        .as_str()
        .or_else(|| envelope["effective_status"].as_str());
    assert_eq!(
        effective,
        Some("verified"),
        "expected effective_status == verified, got: {envelope}"
    );

    // Confirm via GET /api/v2/research/dossiers/:id
    let get_resp = router
        .clone()
        .oneshot(
            Request::builder()
                .method("GET")
                .uri(format!("/api/v2/research/dossiers/{dossier_id}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(get_resp.status(), StatusCode::OK);
    let get_bytes = get_resp.into_body().collect().await.unwrap().to_bytes();
    let get_json: Value = serde_json::from_slice(&get_bytes).unwrap();
    assert_eq!(
        get_json["data"]["server_check"]["status"],
        json!("verified")
    );
    assert_eq!(
        get_json["data"]["server_check"]["checked"],
        json!([format!("data_ref:{ref_id}")])
    );
    assert_eq!(get_json["data"]["server_check"]["unverifiable"], json!([]));
}

#[tokio::test]
async fn gap_0049_uncited_attested_ids_are_ignored() {
    let dir = tempfile::tempdir().unwrap();
    let tools = Arc::new(ToolRuntime::presentation_only());
    let state = Arc::new(
        AppState::default()
            .with_dossiers_dir(dir.path().join("dossiers"))
            .with_tool_runtime(Arc::clone(&tools)),
    );
    let callers = tools.session_callers();
    let session = SessionId::new();
    assert!(callers.register(session, "alice").await);

    let sink = RuntimeDossierSink::for_state(&state, callers);
    let dossier = sample_dossier_with_refs(102, vec!["ref_cited".to_string()], vec![]);
    let published = sink
        .publish_dossier(
            Some(session),
            dossier,
            &[
                "ref_cited".to_string(),
                "ref_uncited_1".to_string(),
                "ref_uncited_2".to_string(),
            ],
        )
        .await
        .expect("publish succeeds");

    assert_eq!(published.effective_status, VerificationStatus::Verified);
    assert_eq!(published.checked, vec!["data_ref:ref_cited".to_string()]);
    assert!(published.unverifiable.is_empty());
}

#[tokio::test]
async fn gap_0049_rest_post_dossier_never_self_attests_data_refs() {
    let dir = tempfile::tempdir().unwrap();
    let state = AppState::default().with_dossiers_dir(dir.path().join("dossiers"));
    let router = api_router_with(state);

    let dossier = sample_dossier_with_refs(103, vec!["ref_client_claimed".to_string()], vec![]);
    let resp = router
        .oneshot(
            Request::builder()
                .method("POST")
                .uri("/api/v2/research/dossiers")
                .header("content-type", "application/json")
                .body(Body::from(serde_json::to_vec(&dossier).unwrap()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(resp.status(), StatusCode::CREATED);
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    let body: Value = serde_json::from_slice(&bytes).unwrap();
    assert_eq!(
        body["data"]["server_check"]["status"],
        json!("partial_unavailable")
    );
    assert_eq!(body["data"]["server_check"]["checked"], json!([]));
    let unverifiable = body["data"]["server_check"]["unverifiable"]
        .as_array()
        .unwrap();
    assert_eq!(unverifiable.len(), 1);
    assert!(
        unverifiable[0]
            .as_str()
            .unwrap()
            .contains("data_ref:ref_client_claimed")
    );
}

#[tokio::test]
async fn gap_0049_receipt_citing_backtest_run_stays_partial_unavailable() {
    let dir = tempfile::tempdir().unwrap();
    let tools = Arc::new(ToolRuntime::presentation_only());
    let state_no_runs = Arc::new(
        AppState::default()
            .with_dossiers_dir(dir.path().join("dossiers"))
            .with_tool_runtime(Arc::clone(&tools)),
    );
    let callers = tools.session_callers();
    let session = SessionId::new();
    assert!(callers.register(session, "alice").await);

    let sink = RuntimeDossierSink::for_state(&state_no_runs, callers);
    let dossier = sample_dossier_with_refs(
        104,
        vec!["ref_attested".to_string()],
        vec!["run_12345".to_string()],
    );
    let published = sink
        .publish_dossier(Some(session), dossier, &["ref_attested".to_string()])
        .await
        .expect("publish succeeds");

    assert_eq!(
        published.effective_status,
        VerificationStatus::PartialUnavailable
    );
    assert!(
        published
            .checked
            .contains(&"data_ref:ref_attested".to_string())
    );
    assert!(
        published
            .unverifiable
            .iter()
            .any(|u| u.contains("run_12345")),
        "expected backtest run reason in unverifiable, got {:?}",
        published.unverifiable
    );
}

// ---------------------------------------------------------------------------
// 2. Runtime Gap 0047 — External MCP research progress + chat ToolFinished
// ---------------------------------------------------------------------------

#[tokio::test]
async fn gap_0047_mcp_report_research_step_streams_only_to_session_owner() {
    let dir = tempfile::tempdir().unwrap();
    let tools = Arc::new(ToolRuntime::presentation_only());
    let state = AppState::default()
        .with_dossiers_dir(dir.path().join("dossiers"))
        .with_tool_runtime(Arc::clone(&tools));
    let api_cfg = jwt_api_config();

    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let addr = listener.local_addr().unwrap();
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let server_state = state.clone();
    let server_cfg = api_cfg.clone();
    let server_task = tokio::spawn(async move {
        serve_with_config(listener, server_state, &server_cfg, async move {
            let _ = stop_rx.await;
        })
        .await
    });

    let alice_token = mint_jwt("alice");
    let bob_token = mint_jwt("bob");

    let connect_research_ws = |token: String| async move {
        let req = tokio_tungstenite::tungstenite::http::Request::builder()
            .uri(format!("ws://{addr}/api/v2/stream"))
            .header("Host", addr.to_string())
            .header("Authorization", format!("Bearer {token}"))
            .header("Connection", "Upgrade")
            .header("Upgrade", "websocket")
            .header("Sec-WebSocket-Version", "13")
            .header(
                "Sec-WebSocket-Key",
                tokio_tungstenite::tungstenite::handshake::client::generate_key(),
            )
            .body(())
            .unwrap();
        let (mut ws, _) = connect_async(req).await.expect("ws connect");
        ws.send(WsMessage::Text(
            json!({"op": "subscribe", "channel": "research"}).to_string(),
        ))
        .await
        .unwrap();
        loop {
            let frame = tokio::time::timeout(Duration::from_secs(3), ws.next())
                .await
                .expect("ws subscribe ack timeout")
                .expect("ws subscribe stream")
                .expect("ws subscribe frame");
            if let WsMessage::Text(text) = frame {
                let v: Value = serde_json::from_str(&text).unwrap();
                assert_ne!(v["type"], json!("error"), "stream subscribe rejected: {v}");
                if v["type"] == json!("ack") && v["channel"] == json!("research") {
                    break;
                }
            }
        }
        ws
    };

    let mut alice_ws = connect_research_ws(alice_token.clone()).await;
    let mut bob_ws = connect_research_ws(bob_token.clone()).await;

    let router = api_router_with_config(state, &api_cfg).unwrap();
    let alice_mcp_sid = init_mcp_session(&router, Some(&alice_token)).await;

    for (id, step, status_str, msg, frac) in [
        (
            2,
            "fetch_fundamentals",
            "running",
            "Fetching ratios",
            Some(json!("0.5")),
        ),
        (
            3,
            "fetch_fundamentals",
            "completed",
            "Ratios ready",
            Some(json!("1")),
        ),
        (4, "backtest_check", "failed", "Missing bars", None),
    ] {
        let mut args = json!({
            "step": step,
            "status": status_str,
            "message": msg,
        });
        if let Some(f) = frac {
            args["fraction"] = f;
        }
        let (http_status, _, body) = post_mcp(
            &router,
            Some(&alice_token),
            Some(&alice_mcp_sid),
            json!({
                "jsonrpc": "2.0",
                "id": id,
                "method": "tools/call",
                "params": {
                    "name": "report_research_step",
                    "arguments": args
                }
            }),
        )
        .await;
        assert_eq!(http_status, StatusCode::OK, "MCP call failed: {body}");
        assert_ne!(body["result"]["isError"], json!(true), "tool error: {body}");
    }

    let mut received = Vec::new();
    while received.len() < 3 {
        let frame = tokio::time::timeout(Duration::from_secs(3), alice_ws.next())
            .await
            .expect("alice ws timeout")
            .expect("alice ws stream")
            .expect("alice ws frame");
        if let WsMessage::Text(text) = frame {
            let v: Value = serde_json::from_str(&text).unwrap();
            if v["type"] == json!("event")
                && v["channel"] == json!("research")
                && v["data"]["event"] == json!("research_step_progress")
            {
                received.push(v["data"].clone());
            }
        }
    }
    assert_eq!(received[0]["status"], json!("running"));
    assert_eq!(received[0]["step"], json!("fetch_fundamentals"));
    assert_eq!(received[0]["version"], json!(1));
    let reported_sid = received[0]["session_id"]
        .as_str()
        .expect("non-empty session_id on research_step_progress");
    assert!(!reported_sid.is_empty());
    assert_eq!(received[1]["status"], json!("completed"));
    assert_eq!(received[1]["session_id"], json!(reported_sid));
    assert_eq!(received[2]["status"], json!("failed"));
    assert_eq!(received[2]["step"], json!("backtest_check"));
    assert_eq!(received[2]["session_id"], json!(reported_sid));

    let bob_next = tokio::time::timeout(Duration::from_millis(200), bob_ws.next()).await;
    if let Ok(Some(Ok(WsMessage::Text(text)))) = bob_next {
        let v: Value = serde_json::from_str(&text).unwrap();
        assert_ne!(
            v["data"]["event"],
            json!("research_step_progress"),
            "Bob must never receive Alice's research progress: {v}"
        );
    }

    let _ = alice_ws.close(None).await;
    let _ = bob_ws.close(None).await;
    let _ = stop_tx.send(());
    let _ = tokio::time::timeout(Duration::from_secs(3), server_task).await;
}

#[test]
fn gap_0047_publish_tool_progress_maps_running_completed_and_failed() {
    let state = AppState::default();
    let mut rx = state.research_progress.subscribe();
    let session = SessionId::new();
    let turn = TurnId(1);

    publish_tool_progress(
        &state,
        "alice",
        Some(session),
        &SessionEvent::ToolProgress {
            turn,
            call_id: CallId("call_abc".to_string()),
            message: "Scanning universe".to_string(),
            fraction: Some(dec!(0.25)),
        },
    );
    let ev1 = rx.try_recv().expect("running progress event");
    assert_eq!(ev1.owner, "alice");
    assert_eq!(ev1.step, "call_abc");
    assert_eq!(ev1.status, ResearchStepStatus::Running);
    assert_eq!(ev1.fraction, Some(dec!(0.25)));

    publish_tool_progress(
        &state,
        "alice",
        Some(session),
        &SessionEvent::ToolFinished {
            turn,
            call_id: CallId("call_abc".to_string()),
            name: "screener_run".to_string(),
            outcome: ToolOutcome::Success,
            elapsed_ms: 42,
            display: None,
            blocks: vec![],
            raw_output: None,
        },
    );
    let ev2 = rx.try_recv().expect("completed progress event");
    assert_eq!(ev2.status, ResearchStepStatus::Completed);
    assert_eq!(ev2.message, "screener_run completed");
    assert_eq!(ev2.fraction, Some(Decimal::ONE));

    publish_tool_progress(
        &state,
        "alice",
        Some(session),
        &SessionEvent::ToolFinished {
            turn,
            call_id: CallId("call_abc".to_string()),
            name: "screener_run".to_string(),
            outcome: ToolOutcome::Error("timeout contacting feed".to_string()),
            elapsed_ms: 100,
            display: None,
            blocks: vec![],
            raw_output: None,
        },
    );
    let ev3 = rx.try_recv().expect("failed progress event");
    assert_eq!(ev3.status, ResearchStepStatus::Failed);
    assert_eq!(ev3.message, "timeout contacting feed");
    assert_eq!(ev3.fraction, None);
}

// ---------------------------------------------------------------------------
// 3. Agent Gap 0021 — TraderLoopActor + SqliteDecisionAuditStore + explain_decision
// ---------------------------------------------------------------------------

struct StaticQuoteReader {
    quotes: HashMap<InstrumentId, QuoteTick>,
}

#[async_trait]
impl QuoteReader for StaticQuoteReader {
    async fn read_quote(
        &self,
        instrument: &InstrumentId,
        _as_of: Option<UnixNanos>,
    ) -> PortResult<Option<QuoteTick>> {
        Ok(self.quotes.get(instrument).cloned())
    }
}

struct ScriptedTraderProvider {
    model: String,
    raw_replies: Mutex<VecDeque<String>>,
    seen_chat_requests: Mutex<Vec<tantra_agent_llm::ChatRequest>>,
}

impl ScriptedTraderProvider {
    fn new(model: &str, raw_replies: Vec<String>) -> Self {
        Self {
            model: model.to_string(),
            raw_replies: Mutex::new(VecDeque::from(raw_replies)),
            seen_chat_requests: Mutex::new(Vec::new()),
        }
    }

    fn seen_chat_requests(&self) -> Vec<tantra_agent_llm::ChatRequest> {
        self.seen_chat_requests.lock().unwrap().clone()
    }
}

#[async_trait]
impl LlmProvider for ScriptedTraderProvider {
    fn model_name(&self) -> &str {
        &self.model
    }

    fn context_window(&self) -> usize {
        32_768
    }

    async fn generate(&self, _prompt: &str) -> Result<(String, Decision), LlmError> {
        let raw = self
            .raw_replies
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| LlmError::Capability("no more scripted replies".to_string()))?;
        let decision = DecisionParser::new()
            .parse_str(&raw)
            .map_err(|e| LlmError::Capability(format!("parse failed: {e}")))?;
        Ok((raw, decision))
    }

    async fn chat_stream(
        &self,
        request: &tantra_agent_llm::ChatRequest,
    ) -> Result<
        std::pin::Pin<
            Box<
                dyn futures::Stream<Item = Result<tantra_agent_llm::ChatStreamEvent, LlmError>>
                    + Send
                    + 'static,
            >,
        >,
        LlmError,
    > {
        self.seen_chat_requests
            .lock()
            .unwrap()
            .push(request.clone());
        let raw = self
            .raw_replies
            .lock()
            .unwrap()
            .pop_front()
            .ok_or_else(|| LlmError::Capability("no more scripted chat replies".to_string()))?;
        Ok(Box::pin(futures::stream::iter(vec![Ok(
            tantra_agent_llm::ChatStreamEvent::TextDelta { text: raw },
        )])))
    }
}

#[tokio::test]
async fn agent_0021_trader_loop_persists_to_sqlite_and_mcp_explains_decision() {
    let dir = tempfile::tempdir().unwrap();
    let db_file = dir.path().join("decision_audit.sqlite");
    let raw_db_path = db_file.to_str().unwrap();
    assert!(normalize_sqlite_url(raw_db_path).starts_with("sqlite://"));

    let instrument = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let now = Utc.with_ymd_and_hms(2026, 12, 26, 10, 0, 0).unwrap();

    let expected_decision = Decision::PlaceOrder {
        instrument: instrument.clone(),
        side: OrderSide::Buy,
        qty: Quantity::new(dec!(10)),
        price_limit: Some(Price::new(dec!(2505.00))),
        algo_id: AlgoId("ALGO_MOMENTUM_01".to_string()),
        rationale: Some("Breakout above VWAP with volume confirmation".to_string()),
    };
    let decision_json_str = serde_json::to_string(&expected_decision).unwrap();

    let llm = Arc::new(ScriptedTraderProvider::new(
        "trader-v1",
        vec![decision_json_str],
    ));

    let risk_limits = RiskLimits {
        strictness: RiskStrictness::FailClosed,
        ..RiskLimits::default()
    };

    let trader_cfg = TraderConfig {
        name: "test-trader".to_string(),
        universe: vec![instrument.to_string()],
        llm,
        risk_limits: risk_limits.clone(),
    };

    let sampling = SamplingFingerprint {
        temperature: dec!(0),
        seed: 42,
    };

    let mut risk = RiskEngine::new(risk_limits, OtrConfig::default());
    let band = PriceBand::try_new(
        Price::new(dec!(2400.00)),
        Price::new(dec!(2600.00)),
        Price::new(dec!(2500.00)),
    )
    .unwrap();
    let _ = risk.register_algo_by(
        &tantra_risk::OperatorId::new("test-operator").unwrap(),
        &AlgoId("ALGO_MOMENTUM_01".to_string()),
        now,
    );
    risk.set_price_band(instrument.clone(), band);
    let risk_engine = Arc::new(tokio::sync::Mutex::new(risk));

    let ts = UnixNanos::from_datetime(now);
    let mut quotes_map = HashMap::new();
    quotes_map.insert(
        instrument.clone(),
        QuoteTick::new(
            instrument.clone(),
            Price::new(dec!(2499.50)),
            Price::new(dec!(2500.50)),
            Quantity::new(dec!(100)),
            Quantity::new(dec!(100)),
            ts,
            ts,
        ),
    );
    let quotes: Arc<dyn QuoteReader> = Arc::new(StaticQuoteReader { quotes: quotes_map });

    let (actor, audit_store) =
        TraderLoopActor::connect_sqlite(trader_cfg, raw_db_path, sampling, risk_engine, quotes)
            .await
            .expect("connect sqlite decision audit store");

    let market_context = r#"{"symbol":"NSE:RELIANCE","vwap":"2498.00","rsi_14":"61.5"}"#;
    let decision = actor
        .run_turn(&instrument, now, market_context)
        .await
        .expect("run_turn succeeds");
    assert!(matches!(decision, Decision::PlaceOrder { .. }));

    let tools = Arc::new(ToolRuntime::presentation_only_with_decision_audit(Some(
        audit_store as Arc<dyn DecisionAuditReader>,
    )));
    let state = AppState::default().with_tool_runtime(tools);
    let router = api_router_with(state);
    let mcp_sid = init_mcp_session(&router, None).await;

    // Inspect `explain_decision` schema from `tools/list` so we pass the exact property names.
    let (_, _, list_body) = post_mcp(
        &router,
        None,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 10,
            "method": "tools/list",
            "params": {}
        }),
    )
    .await;
    let explain_schema = list_body["result"]["tools"]
        .as_array()
        .unwrap()
        .iter()
        .find(|t| t["name"].as_str() == Some("explain_decision"))
        .cloned()
        .unwrap_or_else(|| panic!("explain_decision missing from tools/list: {list_body}"));
    let props = explain_schema["inputSchema"]["properties"]
        .as_object()
        .unwrap_or_else(|| panic!("explain_decision missing properties: {explain_schema}"));
    let seq_key = ["sequence_number", "sequence", "seq"]
        .into_iter()
        .find(|k| props.contains_key(*k))
        .unwrap_or_else(|| panic!("no sequence key in explain_decision schema: {explain_schema}"));
    let hash_key = ["record_hash", "hash", "decision_hash"]
        .into_iter()
        .find(|k| props.contains_key(*k))
        .unwrap_or_else(|| panic!("no hash key in explain_decision schema: {explain_schema}"));

    // 1) Query `explain_decision` by sequence (0-indexed in SqliteDecisionAuditStore)
    let mut seq_args = serde_json::Map::new();
    seq_args.insert(seq_key.to_string(), json!(0));
    let (status1, _, body1) = post_mcp(
        &router,
        None,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": "tools/call",
            "params": {
                "name": "explain_decision",
                "arguments": Value::Object(seq_args)
            }
        }),
    )
    .await;
    assert_eq!(
        status1,
        StatusCode::OK,
        "explain_decision HTTP error: {body1}"
    );
    assert!(
        body1.get("error").is_none(),
        "explain_decision RPC error: {body1} (schema: {explain_schema})"
    );
    assert_ne!(
        body1["result"]["isError"],
        json!(true),
        "explain_decision tool error: {body1} (schema: {explain_schema})"
    );
    let text1 = body1["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("missing explain_decision text in {body1}"));
    let explained1: Value = serde_json::from_str(text1).expect("explain_decision json");
    let data1 = if explained1.get("data").is_some() {
        &explained1["data"]
    } else {
        &explained1
    };
    let record_hash = data1["record_hash"]
        .as_str()
        .or_else(|| data1["record"]["record_hash"].as_str())
        .unwrap_or_else(|| panic!("missing record_hash in {explained1}"))
        .to_string();

    // 2) Query `explain_decision` by record_hash
    let mut hash_args = serde_json::Map::new();
    hash_args.insert(hash_key.to_string(), json!(record_hash));
    let (status2, _, body2) = post_mcp(
        &router,
        None,
        Some(&mcp_sid),
        json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": "tools/call",
            "params": {
                "name": "explain_decision",
                "arguments": Value::Object(hash_args)
            }
        }),
    )
    .await;
    assert_eq!(
        status2,
        StatusCode::OK,
        "explain_decision HTTP error: {body2}"
    );
    assert!(
        body2.get("error").is_none(),
        "explain_decision RPC error: {body2}"
    );
    assert_ne!(
        body2["result"]["isError"],
        json!(true),
        "explain_decision tool error: {body2}"
    );
    let text2 = body2["result"]["content"][0]["text"]
        .as_str()
        .unwrap_or_else(|| panic!("missing explain_decision text in {body2}"));
    let explained2: Value = serde_json::from_str(text2).expect("explain_decision json");
    let data2 = if explained2.get("data").is_some() {
        &explained2["data"]
    } else {
        &explained2
    };

    for data in [data1, data2] {
        let s = data.to_string();
        assert!(s.contains(&record_hash), "missing record_hash in {data}");
        assert!(s.contains("42"), "missing sampling seed 42 in {data}");
        assert!(
            s.contains("ALGO_MOMENTUM_01"),
            "missing decision algo_id in {data}"
        );
        assert!(s.contains("2498.00"), "missing market context in {data}");
        assert_eq!(
            data["risk_check"]["status"],
            json!("passed"),
            "unexpected risk_check in {data}"
        );
        assert_eq!(data["chain_verified"], json!(true));
        assert_eq!(data["prompt_verified"], json!(true));
    }
}

// ---------------------------------------------------------------------------
// 4. Agent Gap 0025 — tantra.jsonc specialists & per-model CoordinationMode
// ---------------------------------------------------------------------------

fn write_specialist_jsonc(dir: &Path) -> std::path::PathBuf {
    let spec = AgentSpec {
        id: "risk_auditor".to_string(),
        description: "Audits portfolio tail risk".to_string(),
        system_prompt: "You are the Risk Auditor specialist. Return strict JSON.".to_string(),
        model: None,
        tools: vec!["research_calc".to_string()],
        budget: AgentBudget {
            max_rounds: 3,
            max_output_tokens: 4096,
            wall_clock_secs: 30,
        },
        prompt: None,
        output: OutputContract {
            schema_id: "risk_audit_v1".to_string(),
        },
    };
    let spec_json = serde_json::to_string_pretty(&spec).unwrap();
    let path = dir.join("tantra.jsonc");
    std::fs::write(
        &path,
        format!(
            r#"{{
            // Specialist registry + per-model coordination
            "specialists": [{spec_json}],
            "coordination": {{
                "default": "delegate",
                "models": {{
                    "inline-model": "inline"
                }}
            }}
        }}"#
        ),
    )
    .unwrap();
    path
}

#[tokio::test]
async fn agent_0025_specialists_delegate_and_inline_modes_from_jsonc() {
    let dir = tempfile::tempdir().unwrap();
    let jsonc_path = write_specialist_jsonc(dir.path());
    let loaded = load_specialists_from_paths(&[jsonc_path]).expect("load specialists");
    assert_eq!(loaded.specs.len(), 1);
    assert_eq!(loaded.specs[0].id, "risk_auditor");
    assert_eq!(
        loaded.coordination.mode_for("default-model"),
        CoordinationMode::Delegate
    );
    assert_eq!(
        loaded.coordination.mode_for("inline-model"),
        CoordinationMode::Inline
    );

    // Build parent ToolRegistry with both an allowlisted tool (`research_calc`) and a
    // non-allowlisted tool (`present_view`).
    let mut base_registry = ToolRegistry::new();
    tantra_agent_chat_tools::catalog::register_presentation_tools(&mut base_registry);
    base_registry.register(Arc::new(
        tantra_agent_chat_tools::ResearchCalcTool::with_fee_schedule(
            tantra_runtime_engine::runtime::quant_adapters::india_fee_schedule(),
        ),
    ));

    // 1. Delegate mode: mounts `delegate_risk_auditor`, runs bounded child turn with
    //    intersection allowlist (`research_calc` only), and validates JSON OutputContract.
    let child_provider = Arc::new(ScriptedTraderProvider::new(
        "default-model",
        vec![r#"{"verdict":"PASS","score":95}"#.to_string()],
    ));
    let session_store: Arc<dyn tantra_agent_core::SessionStore> =
        Arc::new(InMemorySessionStore::new());

    let mut delegate_registry = base_registry.clone();
    let (mode, prompt, delegate_toolset) = apply_specialists(
        &mut delegate_registry,
        &loaded,
        "default-model",
        child_provider.clone(),
        Arc::clone(&session_store),
        "Base coordinator prompt.",
    );
    assert_eq!(mode, CoordinationMode::Delegate);
    assert_eq!(prompt, "Base coordinator prompt.");
    let delegate_tool = delegate_toolset
        .get("delegate_risk_auditor")
        .expect("delegate_risk_auditor must be mounted");

    let (ev_tx, _ev_rx) = tokio::sync::mpsc::channel(16);
    let ctx = ToolContext::new(None, TurnId(1), CallId("del_1".to_string()), ev_tx);
    let output = delegate_tool
        .execute(json!({"task": "Audit current NIFTY exposure"}), ctx)
        .await
        .expect("delegate tool execution succeeds");
    assert!(
        output.payload.to_string().contains("PASS"),
        "expected validated contract output, got: {:?}",
        output.payload
    );

    // Verify child turn saw ONLY `research_calc` (never `present_view` or `delegate_*`).
    let seen = child_provider.seen_chat_requests();
    assert_eq!(seen.len(), 1);
    let child_tool_names: Vec<&str> = seen[0].tools.iter().map(|t| t.name.as_str()).collect();
    assert_eq!(child_tool_names, vec!["research_calc"]);

    // 2. Inline mode via ChatRuntime::from_parts_with_specialists + apply_specialists
    let inline_provider: Arc<dyn LlmProvider> =
        Arc::new(ScriptedTraderProvider::new("inline-model", vec![]));
    let mut overrides = HashMap::new();
    overrides.insert("inline-model".to_string(), Arc::clone(&inline_provider));
    let providers = LlmProviderRegistry::new(child_provider, overrides);
    let chat_runtime = ChatRuntime::from_parts_with_specialists(
        Arc::new(ToolRuntime::presentation_only()),
        providers,
        Arc::clone(&session_store),
        loaded.clone(),
    )
    .expect("build ChatRuntime with specialists");
    assert_eq!(chat_runtime.specialists().specs.len(), 1);

    let mut inline_registry = base_registry;
    let (inline_mode, merged_prompt, filtered_tools) = apply_specialists(
        &mut inline_registry,
        &loaded,
        "inline-model",
        inline_provider,
        session_store,
        "Base coordinator prompt.",
    );
    assert_eq!(inline_mode, CoordinationMode::Inline);
    assert!(merged_prompt.contains("Base coordinator prompt."));
    assert!(
        merged_prompt.contains("You are the Risk Auditor specialist."),
        "merged prompt missing specialist instructions: {merged_prompt}"
    );
    assert!(filtered_tools.get("research_calc").is_some());
    assert!(filtered_tools.get("present_view").is_none());
}
