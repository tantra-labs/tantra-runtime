//! Step 31 integration tests:
//! 1. `GET /api/v2/strategies` exposes `builtin` with `equal_weight_lot_sip` and `core_swing_rotation`.
//! 2. `POST /api/v2/backtests` validates/applies `params` (422 on invalid) and resolves `portfolio_id`.
//! 3. `POST /api/v2/portfolios/{id}/rebalance` with `execute: true` places paper orders and returns `dry_run: false`.

mod support;

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{
    Currency, Exchange, InstrumentId, Money, PortfolioMode, PortfolioPosition, PortfolioSource,
    PositionSide, Price, Quantity,
};
use tantra_ledger::portfolio::Product;
use tantra_runtime_server::{
    AppState, FilePortfolioStore, PortfolioAccountRecord, PortfolioDocument, PortfolioHeldPosition,
    PortfolioRepository, RunServiceConfig, api_router_with,
};
use tower::util::ServiceExt;

fn px(d: Decimal) -> Price {
    Price::try_new(d).unwrap()
}

fn qty(d: Decimal) -> Quantity {
    Quantity::try_new(d).unwrap()
}

fn id(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

fn held(sym: &str, side: PositionSide, quantity: Decimal, avg: Decimal) -> PortfolioHeldPosition {
    PortfolioHeldPosition {
        position: PortfolioPosition {
            instrument: id(sym),
            side,
            quantity: qty(quantity),
            avg_price: px(avg),
            unrealized_pnl: Money::zero_inr(),
            realized_pnl: Money::zero_inr(),
        },
        product: Product::Delivery,
        group_name: None,
        tags: vec![],
        strategy_id: None,
    }
}

fn doc(positions: Vec<PortfolioHeldPosition>) -> PortfolioDocument {
    PortfolioDocument {
        revision: 0,
        base_currency: Currency::Inr,
        accounts: vec![PortfolioAccountRecord {
            id: "main".to_owned(),
            name: "main".to_owned(),
            mode: PortfolioMode::Paper,
            source: PortfolioSource::Simulated,
            broker: None,
            currency: Currency::Inr,
            cash: Money::inr(dec!(10000)),
            leverage: Decimal::ONE,
            margin_used: Money::zero_inr(),
            margin_available: Money::zero_inr(),
            positions,
            greeks: None,
        }],
        trades: vec![],
        ..PortfolioDocument::default()
    }
}

async fn get(app: &axum::Router, uri: &str) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("GET")
        .uri(uri)
        .body(Body::empty())
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

async fn post(app: &axum::Router, uri: &str, body: Value) -> (StatusCode, Value) {
    let req = Request::builder()
        .method("POST")
        .uri(uri)
        .header("content-type", "application/json")
        .body(Body::from(body.to_string()))
        .unwrap();
    let res = app.clone().oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
    (status, json)
}

#[tokio::test]
async fn get_strategies_returns_builtin_with_parameter_specs() {
    let app = api_router_with(AppState::default());
    let (status, body) = get(&app, "/api/v2/strategies").await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    let builtin = body["data"]["builtin"]
        .as_array()
        .expect("builtin must be an array");
    let names: Vec<&str> = builtin.iter().filter_map(|s| s["name"].as_str()).collect();
    assert!(
        names.contains(&"equal_weight_lot_sip"),
        "missing equal_weight_lot_sip in {names:?}"
    );
    assert!(
        names.contains(&"core_swing_rotation"),
        "missing core_swing_rotation in {names:?}"
    );
    let lot_sip = builtin
        .iter()
        .find(|s| s["name"] == "equal_weight_lot_sip")
        .unwrap();
    assert!(
        !lot_sip["parameters"]
            .as_array()
            .expect("parameters array")
            .is_empty()
    );
    let swing = builtin
        .iter()
        .find(|s| s["name"] == "core_swing_rotation")
        .unwrap();
    assert!(
        !swing["parameters"]
            .as_array()
            .expect("parameters array")
            .is_empty()
    );
}

#[tokio::test]
async fn post_backtests_validates_params_and_resolves_portfolio_id() {
    let dir = tempfile::tempdir().unwrap();
    let portfolios_dir = dir.path().join("portfolios");
    std::fs::create_dir_all(&portfolios_dir).unwrap();

    FilePortfolioStore::new(&portfolios_dir)
        .put(
            "default",
            "core",
            0,
            doc(vec![held("TCS", PositionSide::Long, dec!(10), dec!(3500))]),
            chrono::Utc::now(),
        )
        .await
        .unwrap();

    let scratch = support::Scratch::new("step31-backtest");
    let clock = support::FakeClock::at(support::T0);
    let service = support::start_service(
        Arc::new(support::store(scratch.journals(), &clock)),
        support::real_executor(),
        RunServiceConfig::default(),
    );
    let state = AppState::default()
        .with_portfolios_dir(&portfolios_dir)
        .with_run_service(service);
    let app = api_router_with(state);

    // Invalid parameter -> 422
    let (status, body) = post(
        &app,
        "/api/v2/backtests",
        json!({
            "strategy": "equal_weight_lot_sip",
            "universe": "TCS.NSE",
            "start": "2024-01-01",
            "end": "2024-06-01",
            "bar_spec": "1d",
            "initial_capital": "100000",
            "seed": 42,
            "params": { "unknown_param": 123 }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");

    // Valid params + portfolio_id (infers universe and initial_capital from portfolio)
    let (status, body) = post(
        &app,
        "/api/v2/backtests",
        json!({
            "strategy": "equal_weight_lot_sip",
            "portfolio_id": "core",
            "start": "2024-01-01",
            "end": "2024-06-01",
            "bar_spec": "1d",
            "seed": 42,
            "params": { "lots": 1 }
        }),
    )
    .await;
    assert!(
        status == StatusCode::OK || status == StatusCode::ACCEPTED,
        "expected 200/202, got {status}: {body}"
    );
    assert!(body["data"]["run_id"].is_string(), "body: {body}");
}

#[tokio::test]
async fn post_portfolio_rebalance_execute_true_places_paper_orders() {
    let dir = tempfile::tempdir().unwrap();
    FilePortfolioStore::new(dir.path())
        .put(
            "default",
            "core",
            0,
            doc(vec![held("TCS", PositionSide::Long, dec!(1), dec!(3500))]),
            chrono::Utc::now(),
        )
        .await
        .unwrap();

    let reader = support::fixture_reader();
    let state = AppState::new(reader.clone(), reader.clone(), reader.clone(), reader)
        .with_portfolios_dir(dir.path());
    let app = api_router_with(state);

    let (status, body) = post(
        &app,
        "/api/v2/portfolios/core/rebalance",
        json!({
            "execute": true
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert_eq!(body["data"]["dry_run"], Value::Bool(false), "body: {body}");
    let executed = body["data"]["executed_orders"]
        .as_array()
        .expect("executed_orders must be an array");
    assert!(!executed.is_empty(), "expected executed orders: {body}");
    for ord in executed {
        assert_eq!(ord["status"], "accepted", "order: {ord}");
        assert!(ord["order_id"].is_string(), "order: {ord}");
    }
}
