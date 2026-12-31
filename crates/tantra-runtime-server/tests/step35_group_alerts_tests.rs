//! Step 35 integration tests (`tantra-runtime` plan 0007 Phases B–E + `tantra-agent` plan 0013):
//! - CRUD lifecycle for `/api/v2/alerts/rules` (`POST`, `GET`, `PATCH`, `POST /snooze`, `DELETE`)
//!   and caller-scoped tenant isolation (foreign caller -> 404).
//! - Built-in presets (`GET /api/v2/alerts/presets`) and pack subscription
//!   (`POST /api/v2/alerts/presets/subscribe`).
//! - `ScreenEdge` evaluation (`Enter` on first match, no duplicate on second run, `Exit` when
//!   condition clears).
//! - Events & digests (`GET /api/v2/alerts/events`, `GET /api/v2/alerts/digests`,
//!   `POST /api/v2/alerts/digests/preferences`).
//! - `ToolRuntime::build_mcp` attaches `ScreenerPort`, `UniversePort`, `AlertRulePort`, and
//!   `WatchlistPort`.

use std::sync::{Arc, RwLock};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{Datelike as _, NaiveDate, Utc};
use serde_json::{Value, json};
use sha2::{Digest as _, Sha256};
use tantra_core::PortResult;
use tantra_core::{Exchange, InstrumentId};
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits};
use tantra_runtime_api::SharedLedger;
use tantra_runtime_engine::portfolio::profile_store::ProfileStore;
use tantra_runtime_engine::runtime::market_feed::ports::{
    BarReader, DepthReader, InstrumentMaster, QuoteReader, StoreBarRequest,
};
use tantra_runtime_engine::runtime::market_feed::wire::{
    BarAggregation, BarSpecification, PriceType, UnixNanos,
};
use tantra_runtime_engine::runtime::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::alerts::evaluate_owner_alerts;
use tantra_runtime_server::{
    ApiConfig, AppState, ToolRuntime, api_router_with, api_router_with_config,
};
use tower::util::ServiceExt;

fn ts_for(date: NaiveDate) -> UnixNanos {
    let dt = date.and_hms_opt(10, 0, 0).expect("valid time").and_utc();
    UnixNanos::from_datetime(dt)
}

fn build_reader_with_close(symbol: &str, closes: &[f64]) -> Arc<DatasetReader> {
    let spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
    let mut builder =
        ColumnarSliceBuilder::new(InstrumentId::try_new(Exchange::Nse, symbol).unwrap(), spec);
    let mut cur = NaiveDate::from_ymd_opt(2025, 6, 2).unwrap();
    let mut i = 0usize;
    while i < closes.len() {
        let wd = cur.weekday();
        if wd != chrono::Weekday::Sat && wd != chrono::Weekday::Sun {
            let c = closes[i];
            builder
                .push(ts_for(cur), c - 2.0, c + 5.0, c - 5.0, c, 200_000.0)
                .unwrap();
            i += 1;
        }
        cur = cur.succ_opt().unwrap();
    }
    let dataset = Dataset::from_slices(vec![builder.finish().unwrap()]).unwrap();
    Arc::new(DatasetReader::from_dataset(dataset))
}

/// Mutable BarReader so a test can swap bars between evaluation runs to trigger Enter -> Exit.
#[derive(Clone)]
struct SwappableBarReader {
    inner: Arc<RwLock<Arc<DatasetReader>>>,
}

impl SwappableBarReader {
    fn new(reader: Arc<DatasetReader>) -> Self {
        Self {
            inner: Arc::new(RwLock::new(reader)),
        }
    }

    fn swap(&self, reader: Arc<DatasetReader>) {
        *self.inner.write().unwrap() = reader;
    }
}

#[async_trait::async_trait]
impl InstrumentMaster for SwappableBarReader {
    async fn list_instruments(
        &self,
    ) -> PortResult<Vec<tantra_runtime_server::market_feed::wire::Instrument>> {
        let r = self.inner.read().unwrap().clone();
        r.list_instruments().await
    }

    async fn get_instrument(
        &self,
        id: &InstrumentId,
    ) -> PortResult<Option<tantra_runtime_server::market_feed::wire::Instrument>> {
        let r = self.inner.read().unwrap().clone();
        r.get_instrument(id).await
    }
}

#[async_trait::async_trait]
impl BarReader for SwappableBarReader {
    async fn read_bars(&self, request: &StoreBarRequest) -> PortResult<Vec<tantra_core::Bar>> {
        let r = self.inner.read().unwrap().clone();
        r.read_bars(request).await
    }
}

#[async_trait::async_trait]
impl QuoteReader for SwappableBarReader {
    async fn read_quote(
        &self,
        id: &InstrumentId,
        as_of: Option<UnixNanos>,
    ) -> PortResult<Option<tantra_runtime_server::market_feed::wire::QuoteTick>> {
        let r = self.inner.read().unwrap().clone();
        r.read_quote(id, as_of).await
    }
}

#[async_trait::async_trait]
impl DepthReader for SwappableBarReader {
    async fn read_depth(
        &self,
        id: &InstrumentId,
        levels: usize,
    ) -> PortResult<tantra_runtime_server::market_feed::ports::DepthSnapshot> {
        let r = self.inner.read().unwrap().clone();
        r.read_depth(id, levels).await
    }
}

async fn test_state_with_db(reader: Arc<SwappableBarReader>) -> AppState {
    let db = tantra_runtime_persistence::Database::connect("sqlite::memory:")
        .await
        .unwrap();
    tantra_runtime_persistence::migrate(&db).await.unwrap();
    AppState::new(
        reader.clone() as Arc<dyn InstrumentMaster>,
        reader.clone() as Arc<dyn BarReader>,
        reader.clone() as Arc<dyn QuoteReader>,
        reader as Arc<dyn DepthReader>,
    )
    .with_database(db)
}

async fn request_v2(
    app: &Router,
    method: &str,
    uri: &str,
    token: Option<&str>,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("/api/v2{uri}"))
        .header("content-type", "application/json");
    if let Some(tok) = token {
        builder = builder.header("authorization", format!("Bearer {tok}"));
    }
    let req = match body {
        Some(v) => builder.body(Body::from(v.to_string())).unwrap(),
        None => builder.body(Body::empty()).unwrap(),
    };
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1_048_576)
        .await
        .unwrap();
    let parsed: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, parsed)
}

fn token_toml(entries: &[(&str, &str, &str)]) -> String {
    entries
        .iter()
        .map(|(id, plain, scopes)| {
            let hex = hex::encode(Sha256::digest(plain.as_bytes()));
            format!(
                "[[tokens]]\ntoken_id = \"{id}\"\ntoken_hash = \"sha256:{hex}\"\nscopes = [{scopes}]\nlabel = \"t\"\ncreated_at = \"2026-01-01T00:00:00Z\"\n"
            )
        })
        .collect()
}

fn authed_app(state: AppState) -> (Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens.toml");
    std::fs::write(
        &path,
        token_toml(&[
            ("alice", "alice-secret", "\"read\", \"trade\""),
            ("bob", "bob-secret", "\"read\", \"trade\""),
        ]),
    )
    .unwrap();
    let mut config = ApiConfig::default();
    config.auth.tokens_file = Some(path);
    (api_router_with_config(state, &config).unwrap(), dir)
}

#[tokio::test]
async fn alerts_rules_crud_snooze_and_tenant_isolation() {
    let reader = Arc::new(SwappableBarReader::new(build_reader_with_close(
        "RELIANCE",
        &[100.0, 110.0, 120.0],
    )));
    let state = test_state_with_db(reader).await;
    let (app, _tokens_dir) = authed_app(state);

    // 1. Create rule as alice
    let create_body = json!({
        "name": "Reliance Breakout",
        "workspace_id": "ws-1",
        "universes": [{ "kind": "explicit", "instruments": [{ "symbol": "RELIANCE", "exchange": "NSE" }] }],
        "condition": {
            "kind": "screen_edge",
            "screen": {
                "kind": "inline",
                "filters": {
                    "operator": "AND",
                    "items": [{ "metric": { "key": "close" }, "op": "gt", "value": "115" }]
                }
            },
            "trigger": "enter"
        },
        "frequency": "daily",
        "delivery": {
            "mode": "live",
            "channels": [{ "kind": "in_app_ws" }],
            "cooldown_secs": 0
        }
    });
    let (status, created) = request_v2(
        &app,
        "POST",
        "/alerts/rules",
        Some("alice-secret"),
        Some(create_body),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create: {created}");
    let rule_id = created["data"]["id"].as_str().unwrap().to_owned();
    assert_eq!(created["data"]["owner"], "alice");

    // 2. List rules as alice vs bob
    let (status, alice_list) =
        request_v2(&app, "GET", "/alerts/rules", Some("alice-secret"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(alice_list["data"]["rules"].as_array().unwrap().len(), 1);

    let (status, bob_list) =
        request_v2(&app, "GET", "/alerts/rules", Some("bob-secret"), None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(bob_list["data"]["rules"].as_array().unwrap().len(), 0);

    // 3. Patch as bob -> 404
    let (status, _) = request_v2(
        &app,
        "PATCH",
        &format!("/alerts/rules/{rule_id}"),
        Some("bob-secret"),
        Some(json!({ "name": "Hijack" })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    // 4. Patch as alice -> 200
    let (status, patched) = request_v2(
        &app,
        "PATCH",
        &format!("/alerts/rules/{rule_id}"),
        Some("alice-secret"),
        Some(json!({ "name": "Reliance Breakout v2" })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "patch: {patched}");
    assert_eq!(patched["data"]["name"], "Reliance Breakout v2");

    // 5. Snooze as bob -> 404; as alice -> 200
    let (status, _) = request_v2(
        &app,
        "POST",
        &format!("/alerts/rules/{rule_id}/snooze"),
        Some("bob-secret"),
        Some(json!({ "minutes": 30 })),
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, snoozed) = request_v2(
        &app,
        "POST",
        &format!("/alerts/rules/{rule_id}/snooze"),
        Some("alice-secret"),
        Some(json!({ "minutes": 30 })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "snooze: {snoozed}");
    assert!(snoozed["data"]["snoozed_until"].is_string());

    // 6. Delete as bob -> 404; as alice -> 200
    let (status, _) = request_v2(
        &app,
        "DELETE",
        &format!("/alerts/rules/{rule_id}"),
        Some("bob-secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::NOT_FOUND);

    let (status, _) = request_v2(
        &app,
        "DELETE",
        &format!("/alerts/rules/{rule_id}"),
        Some("alice-secret"),
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
}

#[tokio::test]
async fn alerts_presets_list_and_subscribe() {
    let reader = Arc::new(SwappableBarReader::new(build_reader_with_close(
        "TCS",
        &[3000.0, 3100.0],
    )));
    let state = test_state_with_db(reader).await;
    let app = api_router_with(state);

    let (status, presets) = request_v2(&app, "GET", "/alerts/presets", None, None).await;
    assert_eq!(status, StatusCode::OK, "presets: {presets}");
    let list = presets["data"]["presets"].as_array().unwrap();
    assert!(list.len() >= 9);
    let ids: Vec<&str> = list.iter().filter_map(|p| p["id"].as_str()).collect();
    for expected in [
        "daily_move_5pct",
        "near_52w_high",
        "golden_cross_50_200",
        "price_above_sma50",
        "volume_shocker",
        "above_pivot_r1",
        "qvm_high_durability",
        "upcoming_corporate_action",
        "results_declared",
    ] {
        assert!(ids.contains(&expected), "missing preset {expected}");
    }

    let (status, sub) = request_v2(
        &app,
        "POST",
        "/alerts/presets/subscribe",
        None,
        Some(json!({
            "pack_id": "golden_cross_50_200",
            "universes": [{ "kind": "explicit", "instruments": [{ "symbol": "TCS", "exchange": "NSE" }] }],
            "workspace_id": "ws-alpha"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "subscribe: {sub}");
    assert_eq!(sub["data"]["name"], "Golden Cross (50/200 SMA)");
    assert_eq!(sub["data"]["workspace_id"], "ws-alpha");
}

#[tokio::test]
async fn screen_edge_enter_dedup_exit_events_and_digests() {
    let reader = Arc::new(SwappableBarReader::new(build_reader_with_close(
        "INFY",
        &[1500.0, 1600.0],
    )));
    let state = test_state_with_db(reader.clone()).await;
    let app = api_router_with(state.clone());

    // Update digest preferences to hourly_digest
    let (status, prefs) = request_v2(
        &app,
        "POST",
        "/alerts/digests/preferences",
        None,
        Some(json!({
            "mode": "hourly_digest",
            "channels": [{ "kind": "in_app_ws" }],
            "quiet_start_ist": "22:00",
            "quiet_end_ist": "08:00"
        })),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "prefs: {prefs}");
    assert_eq!(prefs["data"]["mode"], "hourly_digest");

    // Create a ScreenEdge rule with trigger = "both" and delivery = "hourly_digest"
    let (status, created) = request_v2(
        &app,
        "POST",
        "/alerts/rules",
        None,
        Some(json!({
            "name": "INFY > 1550",
            "universes": [{ "kind": "explicit", "instruments": [{ "symbol": "INFY", "exchange": "NSE" }] }],
            "condition": {
                "kind": "screen_edge",
                "screen": {
                    "kind": "inline",
                    "filters": {
                        "operator": "AND",
                        "items": [{ "metric": { "key": "close" }, "op": "gt", "value": "1550" }]
                    }
                },
                "trigger": "both"
            },
            "frequency": "m15",
            "delivery": {
                "mode": "hourly_digest",
                "channels": [{ "kind": "in_app_ws" }],
                "cooldown_secs": 0
            }
        })),
    )
    .await;
    assert_eq!(status, StatusCode::CREATED, "create: {created}");

    let owner = created["data"]["owner"].as_str().unwrap().to_owned();
    let t0 = Utc::now();

    // 1st evaluation: close = 1600 > 1550 -> Enter fires!
    let ev1 = evaluate_owner_alerts(&state, &owner, t0).await.unwrap();
    assert_eq!(ev1.len(), 1);
    assert_eq!(ev1[0].trigger_kind, "enter");

    // 2nd evaluation with same bars: no duplicate event!
    let ev2 = evaluate_owner_alerts(&state, &owner, t0).await.unwrap();
    assert!(ev2.is_empty(), "expected no duplicate on 2nd run");

    // Swap bars so close drops to 1400 < 1550 -> Exit fires!
    reader.swap(build_reader_with_close("INFY", &[1500.0, 1400.0]));
    let ev3 = evaluate_owner_alerts(&state, &owner, t0).await.unwrap();
    assert_eq!(ev3.len(), 1);
    assert_eq!(ev3[0].trigger_kind, "exit");

    // Verify GET /alerts/events returns both events
    let (status, events_resp) = request_v2(&app, "GET", "/alerts/events", None, None).await;
    assert_eq!(status, StatusCode::OK, "events: {events_resp}");
    assert_eq!(events_resp["data"]["events"].as_array().unwrap().len(), 2);

    // Verify GET /alerts/digests returns updated preferences and 2 pending digest items
    let (status, digests_resp) = request_v2(&app, "GET", "/alerts/digests", None, None).await;
    assert_eq!(status, StatusCode::OK, "digests: {digests_resp}");
    assert_eq!(digests_resp["data"]["preferences"]["mode"], "hourly_digest");
    assert_eq!(digests_resp["data"]["pending"].as_array().unwrap().len(), 2);
}

#[tokio::test]
async fn tool_runtime_wires_screener_universe_alert_and_watchlist_ports_on_mcp() {
    let reader = Arc::new(SwappableBarReader::new(build_reader_with_close(
        "RELIANCE",
        &[2400.0, 2450.0, 2500.0],
    )));
    let state = test_state_with_db(reader.clone()).await;

    let risk = tantra_risk::SharedRiskEngine::new(RiskEngine::new(
        RiskLimits::default(),
        OtrConfig::default(),
    ));
    let tmp = tempfile::tempdir().unwrap();
    let profiles = Arc::new(ProfileStore::new(tmp.path().join("profiles")));
    let ledger = Arc::new(SharedLedger::default());

    let runtime = ToolRuntime::from_parts(
        reader.clone() as Arc<dyn InstrumentMaster>,
        reader.clone() as Arc<dyn BarReader>,
        reader.clone() as Arc<dyn QuoteReader>,
        reader as Arc<dyn DepthReader>,
        risk,
        profiles.clone(),
        ledger,
        tmp.path(),
        None,
    )
    .unwrap();
    let mcp = runtime.mcp();

    // Bind AppState via api_router_with so weak loop_cell resolves in ports
    let bound_state = state
        .with_profiles_dir(tmp.path().join("profiles"))
        .with_tool_runtime(Arc::new(runtime));
    let _app = api_router_with(bound_state);

    // 1. ScreenerPort: screen_catalog
    let cat_res = mcp.call_tool("screen_catalog", json!({})).await.unwrap();
    assert_eq!(cat_res["status"], "ok", "screen_catalog: {cat_res}");
    assert!(
        !cat_res["data"]["presets"].as_array().unwrap().is_empty(),
        "expected non-empty screen_catalog"
    );

    // 2. UniversePort: universe_resolve
    let uni_res = mcp
        .call_tool("universe_resolve", json!({ "name": "NIFTY50" }))
        .await
        .unwrap();
    assert_eq!(uni_res["status"], "ok", "universe_resolve: {uni_res}");

    // 3. AlertRulePort: alert_preset_list + alert_rule_create
    let preset_res = mcp.call_tool("alert_preset_list", json!({})).await.unwrap();
    assert_eq!(
        preset_res["status"], "ok",
        "alert_preset_list: {preset_res}"
    );
    assert!(
        !preset_res["data"]["presets"].as_array().unwrap().is_empty(),
        "expected non-empty alert presets"
    );

    let session = Some(tantra_agent_core::SessionId::new());
    let rule_res = mcp
        .call_tool_in_session(
            "alert_rule_create",
            json!({
                "name": "MCP Reliance Alert",
                "universes": ["RELIANCE.NSE"],
                "condition": {
                    "kind": "screen_edge",
                    "preset_id": "price_above_sma50"
                },
                "frequency": "1d"
            }),
            session,
        )
        .await
        .unwrap();
    assert_eq!(rule_res["status"], "ok", "alert_rule_create: {rule_res}");

    // 4. WatchlistPort: watchlist_create + watchlist_list
    let wl_create = mcp
        .call_tool_in_session(
            "watchlist_create",
            json!({
                "name": "Core Tech",
                "instruments": ["NSE:RELIANCE"]
            }),
            session,
        )
        .await
        .unwrap();
    assert_eq!(wl_create["status"], "ok", "watchlist_create: {wl_create}");

    let wl_list = mcp
        .call_tool_in_session("watchlist_list", json!({}), session)
        .await
        .unwrap();
    assert_eq!(wl_list["status"], "ok", "watchlist_list: {wl_list}");
    assert_eq!(wl_list["data"]["watchlists"].as_array().unwrap().len(), 1);
}
