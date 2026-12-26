//! The single shared risk gate (root ADR 0008 §3, tantra-risk gap 0010): REST operator state is
//! the engine's global state, and the gate snapshots/restores across restarts.

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::{DateTime, TimeZone, Utc};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind};
use tantra_risk::{GlobalState, RestoreScope};
use tantra_runtime_api::TradingState;
use tantra_runtime_engine::runtime::clock::FixedWallClock;
use tantra_runtime_persistence::{Database, RiskSnapshotStore};
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::risk_persistence::spawn_risk_snapshotter;
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

fn iid() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "X").unwrap()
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

/// A market order; `key` is its idempotency key (a repeat of a key is a no-op duplicate).
fn order(side: &str, key: &str) -> Value {
    json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": side,
        "qty": 25.0,
        "client_order_id": key,
    })
}

fn at(h: u32, d: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, d, h, 0, 0).unwrap()
}

async fn store() -> RiskSnapshotStore {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    tantra_runtime_persistence::migrate(&db).await.unwrap();
    RiskSnapshotStore::new(&db)
}

#[tokio::test]
async fn put_halted_halts_the_shared_engine_with_the_reason() {
    let s = state();
    let app = api_router_with(s.clone());
    let (status, body) = call(
        &app,
        Method::PUT,
        "/trading-state",
        Some(json!({"state": "halted", "reason": "kill"})),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(!s.risk_engine.status().accepting_orders);
    let reason = s.risk_engine.read(|e| match e.global_state() {
        GlobalState::Halted { reason, .. } => Some(reason.clone()),
        _ => None,
    });
    assert_eq!(reason.as_deref(), Some("kill"));
}

#[tokio::test]
async fn a_direct_engine_halt_is_one_kill_switch_for_rest() {
    let s = state();
    let app = api_router_with(s.clone());
    s.risk_engine.with(|e| e.halt_global("desk", at(10, 3)));
    let (_, body) = call(&app, Method::GET, "/trading-state", None).await;
    assert_eq!(body["data"]["state"], json!("halted"));
    let (status, body) = call(&app, Method::POST, "/orders", Some(order("buy", "k1"))).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], json!("risk_trading_halted"));
}

#[test]
fn clones_share_the_same_engine() {
    let s = state();
    let c = s.clone();
    assert!(s.risk_engine.same_engine(&c.risk_engine));
    c.set_trading_state(TradingState::Reducing);
    assert_eq!(s.trading_state(), TradingState::Reducing);
}

#[tokio::test]
async fn halt_and_state_survive_a_restart_on_the_same_day() {
    let store = store().await;
    let a = state().with_risk_snapshots(store.clone());
    a.set_trading_state_with_reason(TradingState::Halted, Some("persist me"));
    a.risk_engine.with(|e| e.record_realized_loss(dec!(123)));
    assert!(a.persist_risk_snapshot(at(10, 3)).await.unwrap());

    let b = state().with_risk_snapshots(store);
    let scope = b.restore_risk_snapshot(at(12, 3)).await.unwrap();
    assert_eq!(scope, Some(RestoreScope::Full));
    assert_eq!(b.trading_state(), TradingState::Halted);
    assert_eq!(b.risk_engine.read(|e| e.daily_loss()), dec!(123));
}

#[tokio::test]
async fn next_day_restore_keeps_halts_but_not_daily_loss() {
    let store = store().await;
    let a = state().with_risk_snapshots(store.clone());
    a.set_trading_state(TradingState::Halted);
    a.risk_engine.with(|e| e.record_realized_loss(dec!(123)));
    a.persist_risk_snapshot(at(10, 3)).await.unwrap();

    let b = state().with_risk_snapshots(store);
    let scope = b.restore_risk_snapshot(at(10, 4)).await.unwrap();
    assert_eq!(scope, Some(RestoreScope::HaltsOnly));
    assert_eq!(b.trading_state(), TradingState::Halted);
    assert_eq!(b.risk_engine.read(|e| e.daily_loss()), dec!(0));
}

#[tokio::test]
async fn restore_without_store_or_snapshot_is_none() {
    assert_eq!(
        state().restore_risk_snapshot(at(10, 3)).await.unwrap(),
        None
    );
    assert!(!state().persist_risk_snapshot(at(10, 3)).await.unwrap());
    let empty = state().with_risk_snapshots(store().await);
    assert_eq!(empty.restore_risk_snapshot(at(10, 3)).await.unwrap(), None);
}

/// The scope a snapshot taken at `taken` gets when restored at `now`, through the store.
async fn restored_scope(taken: DateTime<Utc>, now: DateTime<Utc>) -> Option<RestoreScope> {
    let store = store().await;
    let a = state().with_risk_snapshots(store.clone());
    a.persist_risk_snapshot(taken).await.unwrap();
    let b = state().with_risk_snapshots(store);
    b.restore_risk_snapshot(now).await.unwrap()
}

#[tokio::test]
async fn restore_scope_changes_at_ist_midnight() {
    let utc = |h, m, s| Utc.with_ymd_and_hms(2026, 12, 3, h, m, s).unwrap();
    // 18:30:00Z is 00:00 IST the next day.
    assert_eq!(
        restored_scope(utc(18, 29, 59), utc(18, 30, 0)).await,
        Some(RestoreScope::HaltsOnly)
    );
    assert_eq!(
        restored_scope(utc(18, 30, 0), utc(23, 0, 0)).await,
        Some(RestoreScope::Full)
    );
    assert_eq!(
        restored_scope(utc(3, 0, 0), utc(18, 29, 59)).await,
        Some(RestoreScope::Full)
    );
}

/// With the clock already on the next IST day, the snapshotter rolls the gate by itself: the
/// day's limit halt and loss are gone with no order sent.
#[tokio::test]
async fn the_snapshotter_rolls_the_day_without_an_order() {
    let s = state().with_clock(std::sync::Arc::new(FixedWallClock(at(10, 4))));
    s.risk_engine.with(|e| {
        let mut l = e.limits().clone();
        l.max_daily_loss = Some(dec!(50));
        e.set_limits(l);
        e.record_pnl("x", dec!(-50), at(10, 3));
        e.halt_global_for_breach("loss", at(10, 3));
    });
    assert!(!s.risk_engine.status().accepting_orders);

    let snapshotter = spawn_risk_snapshotter(s.clone(), std::time::Duration::from_millis(10));
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !s.risk_engine.status().accepting_orders && std::time::Instant::now() < deadline {
        tokio::time::sleep(std::time::Duration::from_millis(10)).await;
    }
    snapshotter.stop().await;
    assert!(s.risk_engine.status().accepting_orders);
    assert_eq!(s.risk_engine.read(|e| e.daily_loss()), dec!(0));
}

#[tokio::test]
async fn health_reports_the_risk_gate() {
    let app = api_router_with(state());
    let (status, body) = call(&app, Method::GET, "/health", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["risk"]["accepting_orders"], json!(true));
    assert_eq!(body["data"]["risk_persistence"], json!("disabled"));
}

fn v2(uri: &str) -> String {
    if uri.starts_with("/api/") {
        uri.to_string()
    } else {
        format!("/api/v2{uri}")
    }
}

// Review finding (root ADR 0008): a slow save of an older snapshot must never land after the
// save of a newer halt. Saves are serialized and snapshot inside the lock, so after any mix of
// concurrent persists the store holds the latest gate state.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_persists_never_overwrite_a_newer_halt() {
    let store = store().await;
    let a = state().with_risk_snapshots(store.clone());
    let mut tasks = Vec::new();
    for _ in 0..16 {
        let s = a.clone();
        tasks.push(tokio::spawn(async move {
            s.persist_risk_snapshot(Utc::now()).await
        }));
    }
    a.set_trading_state_with_reason(TradingState::Halted, Some("kill"));
    a.persist_risk_snapshot(Utc::now()).await.unwrap();
    for t in tasks {
        t.await.unwrap().unwrap();
    }
    let persisted = store
        .load(tantra_runtime_persistence::DEFAULT_GATE_ID)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(persisted.global_state, GlobalState::Halted { .. }));
}
