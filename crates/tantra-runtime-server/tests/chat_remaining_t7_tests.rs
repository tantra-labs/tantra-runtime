//! Remaining T7 wiring tests (docs/gaps/0006 design decision + docs/gaps/0007 items 17–19):
//! the REST order flow populates the shared ledger the chat portfolio/tax tools read; the
//! strategy store answers CRUD; the trade-intent sink enqueues into the jobs registry.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_agent_chat_tools::ports::strategy_store::{
    StrategyParameterSpec, StrategySpec, StrategyStore,
};
use tantra_agent_chat_tools::ports::tax::TaxReportReader;
use tantra_agent_chat_tools::ports::trade_intent::{
    IntentOrderType, IntentOrigin, TradeIntent, TradeIntentSink, TradeIntentState, TradeMode,
};
use tantra_core::{
    AccountId, Currency, Exchange, InstrumentId, InstrumentKind, OrderSide, Price, Quantity,
};
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits, SharedRiskEngine};
use tantra_runtime_engine::jobs::{FileJobRegistry, JobStatus};
use tantra_runtime_server::chat_strategy_store::FeedStrategyStore;
use tantra_runtime_server::chat_tax::FeedTaxReportReader;
use tantra_runtime_server::chat_trade::FeedTradeIntentSink;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{AppState, api_router_with};
use tempfile::tempdir;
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

async fn call(app: Router, method: Method, uri: &str, body: Option<Value>) -> (StatusCode, Value) {
    let mut builder = Request::builder().method(method).uri(v2(uri));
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
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[tokio::test]
async fn order_flow_populates_the_shared_ledger_and_tax_reader() {
    let st = state();
    // Buy 25 at a resting limit, filled when the next bar prints at 101 (marketable).
    let buy = json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": "buy", "qty": 25.0, "client_order_id": "o1",
        "order_type": "limit", "price": 101.0,
    });
    let (s, _) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/orders",
        Some(buy),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();

    // The shared ledger (docs/gaps/0006) now holds the default account, the approved order
    // (advanced to Filled), and the opened position the chat portfolio tools read.
    let acct = AccountId::from("rest-api");
    let account = st
        .shared_ledger
        .account(&acct)
        .expect("order flow opens the default account");
    assert_eq!(account.cash, tantra_core::Money::inr(dec!(-2525)));
    let positions = st.shared_ledger.open_lots(&acct);
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].quantity, Quantity::try_new(dec!(25)).unwrap());
    assert_eq!(positions[0].entry_price, Price::try_new(dec!(101)).unwrap());

    // The order row advanced to Filled alongside the REST ledger.
    let orders = st.shared_ledger.closed_lots(&acct); // (empty — no sells yet)
    assert!(orders.is_empty());

    // Sell the full position (the 25-lot size) at a resting limit above the market; the next
    // bar at 103 fills it, so the FIFO match realizes (103 - 101) × 25 = 50, visible through
    // the tax reader.
    let sell = json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": "sell", "qty": 25.0, "client_order_id": "s1",
        "order_type": "limit", "price": 103.0,
    });
    let (s, _) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/orders",
        Some(sell),
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    st.advance_market(&[bar(2_000, 103.0)]).unwrap();

    let tax = FeedTaxReportReader::new(st.shared_ledger.clone());
    let closed = tax.closed_lots(&acct, Default::default()).await.unwrap();
    assert_eq!(closed.len(), 1);
    assert_eq!(closed[0].instrument, iid());
    assert_eq!(closed[0].entry_price, Price::try_new(dec!(101)).unwrap());
    assert_eq!(closed[0].exit_price, Price::try_new(dec!(103)).unwrap());
    assert_eq!(closed[0].realized_pnl, tantra_core::Money::inr(dec!(50)));
    assert_eq!(closed[0].quantity, Quantity::try_new(dec!(25)).unwrap());

    // Cash: -2525 (buy) + 2575 (sell) = 50.
    assert_eq!(
        st.shared_ledger.account(&acct).unwrap().cash,
        tantra_core::Money::inr(dec!(50))
    );
}

#[tokio::test]
async fn strategy_store_answers_crud() {
    let store = FeedStrategyStore::new();
    let spec = StrategySpec {
        strategy_id: "turtle_breakout".to_string(),
        name: "Turtle Breakout".to_string(),
        instruments: vec!["NSE:NIFTY50-INDEX".to_string()],
        parameters: vec![StrategyParameterSpec {
            name: "atr_period".to_string(),
            default: "14".to_string(),
            min: "5".to_string(),
            max: "30".to_string(),
            step: "1".to_string(),
        }],
        created_at: chrono::Utc::now(),
        updated_at: chrono::Utc::now(),
    };

    let saved = store.save_strategy(&spec).await.unwrap();
    assert_eq!(saved.strategy_id, "turtle_breakout");

    let listed = store.list_strategies().await.unwrap();
    assert_eq!(listed.len(), 1);

    let got = store.get_strategy("turtle_breakout").await.unwrap();
    assert_eq!(got.name, "Turtle Breakout");
    assert!(store.get_strategy("missing").await.is_err());

    assert!(store.delete_strategy("turtle_breakout").await.unwrap());
    assert!(store.get_strategy("turtle_breakout").await.is_err());
}

fn gate(register: bool) -> SharedRiskEngine {
    let mut e = RiskEngine::new(
        RiskLimits {
            strictness: tantra_risk::RiskStrictness::Permissive,
            ..RiskLimits::default()
        },
        OtrConfig::default(),
    );
    if register {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &tantra_core::AlgoId::new("ops-algo"),
            chrono::Utc::now(),
        );
    }
    SharedRiskEngine::new(e)
}

fn intent() -> TradeIntent {
    TradeIntent::new(
        iid(),
        OrderSide::Buy,
        IntentOrderType::Market,
        Quantity::try_new(dec!(25)).unwrap(),
        None,
        TradeMode::Paper,
        Some("test intent".to_string()),
    )
    .unwrap()
}

fn new_registry() -> (tempfile::TempDir, Arc<Mutex<FileJobRegistry>>) {
    let dir = tempdir().unwrap();
    let path = dir.path().join("jobs.json");
    let registry = Arc::new(Mutex::new(FileJobRegistry::load_or_create(&path).unwrap()));
    (dir, registry)
}

#[tokio::test]
async fn trade_intent_sink_enqueues_into_the_jobs_registry() {
    let (_dir, registry) = new_registry();
    let sink = FeedTradeIntentSink::new(Some(registry.clone()), Some(gate(true)), "ops-algo");

    let status = sink.propose_trade(&intent(), &session("s0")).await.unwrap();
    assert_eq!(status.state, TradeIntentState::PendingApproval);
    assert!(status.intent_id.is_some());

    let registry = registry.lock().unwrap();
    let jobs = registry.list_jobs();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].status, JobStatus::PendingApproval);
    let m = &jobs[0].metadata;
    assert_eq!(m.get("kind").map(String::as_str), Some("trade-intent"));
    assert_eq!(m.get("algo_id").map(String::as_str), Some("ops-algo"));
    assert_eq!(m.get("mode").map(String::as_str), Some("paper"));
    assert_eq!(m.get("x-papertrading").map(String::as_str), Some("true"));
    assert_eq!(m.get("instrument").map(String::as_str), Some("NSE:X"));
    assert_eq!(
        m.get("model_rationale").map(String::as_str),
        Some("test intent")
    );
    assert!(!jobs[0].goal.contains("test intent"));
}

#[tokio::test]
async fn trade_intent_sink_refuses_unregistered_algo_without_touching_live_counters() {
    let (_dir, registry) = new_registry();
    let engine = gate(false);
    let sink = FeedTradeIntentSink::new(Some(registry.clone()), Some(engine.clone()), "ops-algo");
    let status = sink.propose_trade(&intent(), &session("s0")).await.unwrap();
    assert_eq!(status.state, TradeIntentState::RiskRejected);
    assert!(status.intent_id.is_none());
    assert!(registry.lock().unwrap().list_jobs().is_empty());
    assert_eq!(engine.read(|e| e.total_refusals()), 0);
}

#[tokio::test]
async fn trade_intent_sink_fails_closed_without_a_gate() {
    let (_dir, registry) = new_registry();
    let sink = FeedTradeIntentSink::new(Some(registry.clone()), None, "ops-algo");
    let res = sink.propose_trade(&intent(), &session("s0")).await;
    assert!(res.is_err());
    assert!(registry.lock().unwrap().list_jobs().is_empty());
}

fn session(id: &str) -> IntentOrigin {
    IntentOrigin {
        session_id: Some(id.to_string()),
    }
}

#[tokio::test]
async fn trade_intent_sink_refuses_intents_without_a_session() {
    let (_dir, registry) = new_registry();
    let sink = FeedTradeIntentSink::new(Some(registry.clone()), Some(gate(true)), "ops-algo");
    let status = sink
        .propose_trade(&intent(), &IntentOrigin::default())
        .await
        .unwrap();
    assert_eq!(status.state, TradeIntentState::RiskRejected);
    assert!(registry.lock().unwrap().list_jobs().is_empty());
}

#[tokio::test]
async fn trade_intent_sink_caps_pending_intents_per_session() {
    let (_dir, registry) = new_registry();
    let sink = FeedTradeIntentSink::new(Some(registry.clone()), Some(gate(true)), "ops-algo");
    let s1 = IntentOrigin {
        session_id: Some("s1".into()),
    };
    for _ in 0..5 {
        let st = sink.propose_trade(&intent(), &s1).await.unwrap();
        assert_eq!(st.state, TradeIntentState::PendingApproval);
    }
    let st = sink.propose_trade(&intent(), &s1).await.unwrap();
    assert_eq!(st.state, TradeIntentState::RiskRejected);
    let s2 = IntentOrigin {
        session_id: Some("s2".into()),
    };
    let st = sink.propose_trade(&intent(), &s2).await.unwrap();
    assert_eq!(st.state, TradeIntentState::PendingApproval);
}

fn v2(uri: &str) -> String {
    if uri.starts_with("/api/") {
        uri.to_string()
    } else {
        format!("/api/v2{uri}")
    }
}
