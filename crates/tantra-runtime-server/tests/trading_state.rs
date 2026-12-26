//! `GET` / `PUT /trading-state`: the operator route that changes the trading state at runtime
//! (ADR 0018 decision 7). The state is shared by every clone of the `AppState`, so the order
//! gate and `POST /positions/close` see a change on the very next request.

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind};
use tantra_risk::HaltCause;
use tantra_runtime_api::TradingState;
use tantra_runtime_engine::runtime::clock::FixedWallClock;
use tantra_runtime_persistence::{DEFAULT_GATE_ID, Database, RiskSnapshotStore};
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::orders::REST_ALGO_ID;
use tantra_runtime_server::{ApiConfig, AppState, api_router_with, api_router_with_config};
use tower::util::ServiceExt;

fn iid() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "X").unwrap()
}

/// A bar on `X.NSE` at event time `ts`; feeding it to the state fills working
/// market orders at its open.
fn bar(ts: u64, open: f64) -> tantra_core::Bar {
    let px =
        tantra_core::Price::try_new(rust_decimal::Decimal::from_f64_retain(open).unwrap()).unwrap();
    tantra_core::Bar {
        instrument: iid(),
        open: px,
        high: px,
        low: px,
        close: px,
        volume: tantra_core::Quantity::from_u64(1000),
        timestamp: chrono::DateTime::from_timestamp_nanos(ts as i64),
        interval: tantra_core::Timeframe::M1,
    }
}

fn state() -> AppState {
    let id = iid();
    let spec = BarSpecification::new(1, BarAggregation::Minute, PriceType::Last);
    let mut builder = ColumnarSliceBuilder::new(id.clone(), spec);
    builder
        .push(UnixNanos::from_u64(1), 100.0, 100.0, 100.0, 100.0, 1.0)
        .unwrap();
    let dataset = Dataset::from_slices(vec![builder.finish().unwrap()]).unwrap();
    let instrument = Instrument::try_new(
        id,
        InstrumentKind::Equity,
        Currency::Inr,
        dec!(25),
        dec!(0.05),
    )
    .unwrap();
    AppState::from_reader(DatasetReader::new(dataset, vec![instrument]))
}

async fn send(
    app: Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    token: Option<&str>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(v2(uri));
    if let Some(t) = token {
        builder = builder.header("authorization", format!("Bearer {t}"));
    }
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let res = app.oneshot(builder.body(body).unwrap()).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    let parsed = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| panic!("{uri}: non-JSON body {:?}", String::from_utf8_lossy(&bytes)));
    (status, parsed)
}

async fn call(app: &Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    send(app.clone(), method, uri, body, None).await
}

async fn put_state(app: &Router, body: Value) -> (StatusCode, Value) {
    call(app, Method::PUT, "/trading-state", Some(body)).await
}

/// A market order; `key` is its idempotency key (a repeat of a key is a no-op duplicate).
fn order(side: &str, key: &str) -> Value {
    json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": side,
        "qty": 25.0,
        "client_order_id": key,
    })
}

#[tokio::test]
async fn get_returns_the_configured_state() {
    let app = api_router_with(state().with_trading_state(TradingState::Reducing));
    let (status, body) = call(&app, Method::GET, "/trading-state", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["state"], json!("reducing"));
}

#[tokio::test]
async fn get_defaults_to_active() {
    let app = api_router_with(state());
    let (_, body) = call(&app, Method::GET, "/trading-state", None).await;
    assert_eq!(body["data"]["state"], json!("active"));
}

#[tokio::test]
async fn put_changes_the_state_and_reports_the_previous_one() {
    let app = api_router_with(state());
    let (status, body) = put_state(&app, json!({"state": "halted", "reason": "drill"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"],
        json!({"state": "halted", "previous": "active"})
    );

    let (_, body) = call(&app, Method::GET, "/trading-state", None).await;
    assert_eq!(body["data"]["state"], json!("halted"));
}

#[tokio::test]
async fn put_is_idempotent() {
    let app = api_router_with(state());
    put_state(&app, json!({"state": "reducing"})).await;
    let (status, body) = put_state(&app, json!({"state": "reducing"})).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"],
        json!({"state": "reducing", "previous": "reducing"})
    );
}

#[tokio::test]
async fn every_transition_is_allowed() {
    let app = api_router_with(state());
    let all = ["active", "reducing", "halted"];
    for from in all {
        for to in all {
            put_state(&app, json!({"state": from})).await;
            let (status, body) = put_state(&app, json!({"state": to})).await;
            assert_eq!(status, StatusCode::OK, "{from} -> {to}: {body}");
            assert_eq!(body["data"], json!({"state": to, "previous": from}));
        }
    }
}

#[tokio::test]
async fn invalid_state_is_422() {
    let app = api_router_with(state());
    let (status, body) = put_state(&app, json!({"state": "paused"})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], json!("validation_invalid_request"));
    let (status, _) = put_state(&app, json!({})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, _) = put_state(&app, json!({"state": "halted", "bogus": 1})).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    // Nothing changed.
    let (_, body) = call(&app, Method::GET, "/trading-state", None).await;
    assert_eq!(body["data"]["state"], json!("active"));
}

#[tokio::test]
async fn the_order_gate_follows_the_runtime_state() {
    let app = api_router_with(state());

    let (status, body) = call(&app, Method::POST, "/orders", Some(order("buy", "o1"))).await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // Reducing: an opening order (flat ledger -> everything opens) is refused. The operator
    // rules have dedicated ADR 0018 codes: reduce-only refusal is `risk_reduce_only_violation`,
    // named by its rule in the context.
    put_state(&app, json!({"state": "reducing"})).await;
    let (status, body) = call(&app, Method::POST, "/orders", Some(order("buy", "o2"))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], json!("risk_reduce_only_violation"));
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("reduce_only_violation")
    );

    // Halted: refused.
    put_state(&app, json!({"state": "halted"})).await;
    let (status, body) = call(&app, Method::POST, "/orders", Some(order("buy", "o3"))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], json!("risk_trading_halted"));
    assert_eq!(body["error"]["context"]["reason"], json!("global_halted"));

    // Back to active: accepted again.
    put_state(&app, json!({"state": "active"})).await;
    let (status, body) = call(&app, Method::POST, "/orders", Some(order("sell", "o4"))).await;
    assert_eq!(status, StatusCode::OK, "{body}");
}

#[tokio::test]
async fn close_is_allowed_when_reducing() {
    let st = state();
    let app = api_router_with(st.clone());
    // A resting limit at 102 is filled when the next bar prints at 101 (marketable); the
    // ledger position follows.
    let mut body = order("buy", "o5");
    body["order_type"] = json!("limit");
    body["price"] = json!(102.0);
    let (status, _) = call(&app, Method::POST, "/orders", Some(body)).await;
    assert_eq!(status, StatusCode::OK);
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    assert_eq!(st.orders.position(&iid()), dec!(25.0));

    put_state(&app, json!({"state": "reducing"})).await;
    let (status, body) = call(&app, Method::POST, "/positions/close", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(st.orders.position(&iid()), dec!(0.0));
}

#[tokio::test]
async fn clones_of_the_state_share_the_trading_state() {
    let st = state();
    let app = api_router_with(st.clone());
    put_state(&app, json!({"state": "halted"})).await;
    assert_eq!(st.trading_state(), TradingState::Halted);
}

// Both routes are operator routes: scope write:orders, the strictest scope ADR 0023 defines.

// sha256("test")
const TEST_HASH: &str = "9f86d081884c7d659a2feaa0c55ad015a3bf4f1b2b0b822cd15d6c15b0f00a08";

fn authed(scopes: &str) -> (Router, tempfile::TempDir) {
    authed_state(scopes, state())
}

/// An authed router over an explicit state, so a test can configure it further.
fn authed_state(scopes: &str, st: AppState) -> (Router, tempfile::TempDir) {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("tokens.toml");
    std::fs::write(
        &path,
        format!(
            "[[tokens]]\ntoken_id = \"t1\"\ntoken_hash = \"sha256:{TEST_HASH}\"\n\
             scopes = [{scopes}]\nlabel = \"t\"\ncreated_at = \"2026-01-01T00:00:00Z\"\n"
        ),
    )
    .unwrap();
    let mut config = ApiConfig::default();
    config.auth.tokens_file = Some(path);
    (api_router_with_config(st, &config).unwrap(), dir)
}

#[tokio::test]
async fn auth_requires_a_token() {
    let (app, _dir) = authed("\"write:orders\"");
    let body = Some(json!({"state": "halted"}));
    let (s, v) = send(app.clone(), Method::PUT, "/trading-state", body, None).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED, "{v}");
    let (s, _) = send(app, Method::GET, "/trading-state", None, None).await;
    assert_eq!(s, StatusCode::UNAUTHORIZED);
}

#[tokio::test]
async fn auth_refuses_insufficient_scope() {
    let (app, _dir) = authed("\"read:market\", \"research\"");
    let body = Some(json!({"state": "halted"}));
    let (s, v) = send(
        app.clone(),
        Method::PUT,
        "/trading-state",
        body,
        Some("test"),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    assert_eq!(v["error"]["code"], json!("forbidden"));
    assert_eq!(v["error"]["context"]["required_scope"], json!("admin"));
    let (s, _) = send(app, Method::GET, "/trading-state", None, Some("test")).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn auth_accepts_the_admin_scope() {
    let (app, _dir) = authed("\"admin\"");
    let body = Some(json!({"state": "halted"}));
    let (s, v) = send(
        app.clone(),
        Method::PUT,
        "/trading-state",
        body,
        Some("test"),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(v["data"], json!({"state": "halted", "previous": "active"}));
    let (s, v) = send(app, Method::GET, "/trading-state", None, Some("test")).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(v["data"]["state"], json!("halted"));
}

#[tokio::test]
async fn write_orders_alone_can_no_longer_change_the_state() {
    let (app, _dir) = authed("\"write:orders\", \"read:account\"");
    let body = Some(json!({"state": "halted"}));
    let (s, v) = send(
        app.clone(),
        Method::PUT,
        "/trading-state",
        body,
        Some("test"),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    assert_eq!(v["error"]["code"], json!("forbidden"));
    let (s, _) = send(app, Method::GET, "/trading-state", None, Some("test")).await;
    assert_eq!(s, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn admin_scope_does_not_imply_write_orders() {
    let (app, _dir) = authed("\"admin\"");
    let (s, v) = send(
        app,
        Method::POST,
        "/orders",
        Some(order("buy", "k1")),
        Some("test"),
    )
    .await;
    assert_eq!(s, StatusCode::FORBIDDEN, "{v}");
    assert_eq!(v["error"]["code"], json!("forbidden"));
}

// ---- the operator journal (ADR 0018 decision 7) ----

/// Every line of `path` parsed as JSON, `[]` if the file does not exist.
fn journal(path: &std::path::Path) -> Vec<Value> {
    match std::fs::read_to_string(path) {
        Err(_) => Vec::new(),
        Ok(text) => text
            .lines()
            .map(|line| serde_json::from_str(line).unwrap_or_else(|e| panic!("{line}: {e}")))
            .collect(),
    }
}

#[tokio::test]
async fn a_change_is_journaled_and_a_no_op_is_not() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("operator.ndjson");
    let app = api_router_with(state().with_operator_journal(path.clone()));

    let (s, _) = put_state(&app, json!({"state": "halted", "reason": "drill"})).await;
    assert_eq!(s, StatusCode::OK);
    // Setting the state it is already in changes nothing and writes nothing.
    let (s, _) = put_state(&app, json!({"state": "halted"})).await;
    assert_eq!(s, StatusCode::OK);
    let (s, _) = put_state(&app, json!({"state": "active"})).await;
    assert_eq!(s, StatusCode::OK);

    let lines = journal(&path);
    assert_eq!(lines.len(), 2, "only the two real changes");
    assert_eq!(lines[0]["event"], json!("trading_state.change"));
    assert_eq!(lines[0]["from"], json!("active"));
    assert_eq!(lines[0]["to"], json!("halted"));
    assert_eq!(lines[0]["reason"], json!("drill"));
    assert!(
        lines[0]["ts"].as_str().unwrap().contains('T'),
        "an RFC 3339 timestamp: {}",
        lines[0]["ts"]
    );
    assert_eq!(lines[1]["from"], json!("halted"));
    assert_eq!(lines[1]["to"], json!("active"));
    assert!(
        lines[1].get("reason").is_none(),
        "omitted when the request carried none"
    );
}

/// The operator's halt on top of the gate's own daily-loss halt is recorded as the operator's:
/// kept in the gate, persisted and journaled, and a new trading day does not lift it. Saying it
/// again changes nothing.
#[tokio::test]
async fn an_operator_halt_on_a_daily_loss_halt_is_recorded_and_kept() {
    use chrono::TimeZone;
    let day3 = chrono::Utc.with_ymd_and_hms(2026, 12, 3, 10, 0, 0).unwrap();
    let day4 = chrono::Utc.with_ymd_and_hms(2026, 12, 4, 10, 0, 0).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("operator.ndjson");
    let db = Database::connect("sqlite::memory:").await.unwrap();
    tantra_runtime_persistence::migrate(&db).await.unwrap();
    let store = RiskSnapshotStore::new(&db);
    let st = state()
        .with_clock(std::sync::Arc::new(FixedWallClock(day3)))
        .with_risk_snapshots(store.clone())
        .with_operator_journal(path.clone());
    st.risk_engine.with(|e| {
        let mut l = e.limits().clone();
        l.max_daily_loss = Some(dec!(100));
        e.set_limits(l);
        e.record_pnl(REST_ALGO_ID, dec!(-100), day3);
    });
    let app = api_router_with(st.clone());

    // An opening order trips the daily-loss halt.
    let (s, body) = call(&app, Method::POST, "/orders", Some(order("buy", "o1"))).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        st.risk_engine.read(|e| e.global_halt_cause()),
        Some(HaltCause::DailyLoss)
    );

    // The operator halts too: the answer keeps its shape, the halt is now the operator's.
    let (s, body) = put_state(&app, json!({"state": "halted", "reason": "desk"})).await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(
        body["data"],
        json!({"state": "halted", "previous": "halted"})
    );
    assert_eq!(
        st.risk_engine.read(|e| e.global_halt_cause()),
        Some(HaltCause::Operator)
    );
    let lines = journal(&path);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["reason"], json!("desk"));
    let persisted = store.load(DEFAULT_GATE_ID).await.unwrap().unwrap();
    assert_eq!(persisted.global_halt_cause, Some(HaltCause::Operator));

    // The same halt again is a no-op: nothing more is journaled.
    let (s, _) = put_state(&app, json!({"state": "halted", "reason": "desk"})).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(journal(&path).len(), 1);

    // A new trading day does not lift it.
    st.risk_engine.roll_to(day4);
    assert_eq!(st.trading_state(), TradingState::Halted);
    assert_eq!(
        st.risk_engine.read(|e| e.global_halt_cause()),
        Some(HaltCause::Operator)
    );
}

#[tokio::test]
async fn a_no_op_alone_creates_no_journal_file() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("operator.ndjson");
    let app = api_router_with(state().with_operator_journal(path.clone()));
    let (s, _) = put_state(&app, json!({"state": "active"})).await;
    assert_eq!(s, StatusCode::OK);
    assert!(!path.exists(), "the file is created on the first change");
}

#[tokio::test]
async fn the_journal_records_who_changed_the_state() {
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("operator.ndjson");
    let (app, _tokens) = authed_state("\"admin\"", state().with_operator_journal(path.clone()));
    let (s, v) = send(
        app,
        Method::PUT,
        "/trading-state",
        Some(json!({"state": "halted", "reason": "auth test"})),
        Some("test"),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");

    let lines = journal(&path);
    assert_eq!(lines.len(), 1, "{lines:?}");
    assert_eq!(lines[0]["token_id"], json!("t1"));
    assert_eq!(lines[0]["reason"], json!("auth test"));
}

#[tokio::test]
async fn an_unconfigured_journal_writes_no_file() {
    let app = api_router_with(state());
    let (s, _) = put_state(&app, json!({"state": "halted"})).await;
    assert_eq!(s, StatusCode::OK);
    // Nothing to assert but that the change still succeeded with no journal path.
    let (_, v) = call(&app, Method::GET, "/trading-state", None).await;
    assert_eq!(v["data"]["state"], json!("halted"));
}

fn v2(uri: &str) -> String {
    if uri.starts_with("/api/") {
        uri.to_string()
    } else {
        format!("/api/v2{uri}")
    }
}

/// Builds a state whose daily-loss halt is in force (tripped by a buying order), with an
/// operator journal at the returned path.
async fn daily_loss_halted() -> (AppState, Router, std::path::PathBuf, tempfile::TempDir) {
    use chrono::TimeZone;
    let day3 = chrono::Utc.with_ymd_and_hms(2026, 12, 3, 10, 0, 0).unwrap();
    let dir = tempfile::tempdir().unwrap();
    let path = dir.path().join("operator.ndjson");
    let st = state()
        .with_clock(std::sync::Arc::new(FixedWallClock(day3)))
        .with_operator_journal(path.clone());
    st.risk_engine.with(|e| {
        let mut l = e.limits().clone();
        l.max_daily_loss = Some(dec!(100));
        e.set_limits(l);
        e.record_pnl(REST_ALGO_ID, dec!(-100), day3);
    });
    let app = api_router_with(st.clone());
    let (s, body) = call(&app, Method::POST, "/orders", Some(order("buy", "o1"))).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        st.risk_engine.read(|e| e.global_halt_cause()),
        Some(HaltCause::DailyLoss)
    );
    (st, app, path, dir)
}

#[tokio::test]
async fn active_under_a_limit_halt_answers_409_without_override() {
    let (st, app, path, _dir) = daily_loss_halted().await;
    let (s, body) = put_state(&app, json!({"state": "active"})).await;
    assert_eq!(s, StatusCode::CONFLICT, "{body}");
    let text = body.to_string();
    assert!(text.contains("limit_halt_in_force"), "{text}");
    assert!(text.contains("daily_loss"), "{text}");
    assert_eq!(st.trading_state(), TradingState::Halted);
    assert!(journal(&path).is_empty());
}

#[tokio::test]
async fn reducing_under_a_limit_halt_answers_409_without_override() {
    let (st, app, path, _dir) = daily_loss_halted().await;
    let (s, body) = put_state(&app, json!({"state": "reducing"})).await;
    assert_eq!(s, StatusCode::CONFLICT, "{body}");
    assert_eq!(st.trading_state(), TradingState::Halted);
    assert!(journal(&path).is_empty());
}

#[tokio::test]
async fn override_lifts_a_limit_halt_to_active() {
    let (st, app, _path, _dir) = daily_loss_halted().await;
    let (s, body) = put_state(
        &app,
        json!({"state": "active", "override_limit_halt": true}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(st.trading_state(), TradingState::Active);
    assert_eq!(st.risk_engine.read(|e| e.global_halt_cause()), None);
}

#[tokio::test]
async fn override_lifts_a_limit_halt_to_reducing() {
    let (st, app, _path, _dir) = daily_loss_halted().await;
    let (s, body) = put_state(
        &app,
        json!({"state": "reducing", "override_limit_halt": true}),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{body}");
    assert_eq!(st.trading_state(), TradingState::Reducing);
}

#[tokio::test]
async fn an_unknown_field_is_still_rejected() {
    let app = api_router_with(state());
    let (s, _) = put_state(&app, json!({"state": "active", "bogus": true})).await;
    assert!(s.is_client_error(), "{s}");
}
