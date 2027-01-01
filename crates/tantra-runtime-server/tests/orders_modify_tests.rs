//! `PATCH /orders/{id}` and `POST /orders/cancel-all` against the paper exchange
//! (tantra-runtime gap 0080, plan 0020, wave 2).

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind};
use tantra_runtime_api::TradingState;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

fn iid() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "X").unwrap()
}

/// One instrument `X.NSE` (INR equity, lot 25, tick 0.05) with one bar closing at 100. The
/// dataset bar only feeds the bar *reader*: the paper exchange holds no depth until a bar is
/// pushed into it with `advance_market`.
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

/// A flat bar on `X.NSE` at event time `ts`, close `open`, volume 1000. Feeding it to the
/// exchange seeds synthetic depth at `open` with that volume (a 1000-lot book participates up
/// to a 500-lot cap per order).
fn bar(ts: u64, open: f64) -> tantra_core::Bar {
    let px = tantra_core::Price::try_new(Decimal::from_f64_retain(open).unwrap()).unwrap();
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

fn order(side: &str, qty: f64, id: &str, limit: Option<f64>) -> Value {
    let mut body = json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": side,
        "qty": qty,
        "client_order_id": id,
    });
    if let Some(px) = limit {
        body["order_type"] = json!("limit");
        body["price"] = json!(px);
    }
    body
}

#[allow(dead_code)]
fn status_of(state: &AppState, id: &str) -> String {
    serde_json::to_value(state.orders.get(id).unwrap()).unwrap()["status"]
        .as_str()
        .unwrap()
        .to_owned()
}

fn row(state: &AppState, id: &str) -> Value {
    serde_json::to_value(state.orders.get(id).unwrap()).unwrap()
}

fn num(v: &Value) -> f64 {
    if let Some(n) = v.as_f64() {
        n
    } else if let Some(s) = v.as_str() {
        s.parse::<f64>().unwrap()
    } else {
        panic!("not a number: {v}")
    }
}

fn stop_limit(id: &str, trigger: f64, limit: f64) -> Value {
    let mut body = order("sell", 25.0, id, Some(limit));
    body["order_type"] = json!("stop_limit");
    body["trigger_price"] = json!(trigger);
    body
}

async fn place(st: &AppState, body: Value) {
    let (s, v) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/orders",
        Some(body),
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
}

async fn patch(st: &AppState, id: &str, body: Value) -> (StatusCode, Value) {
    call(
        api_router_with(st.clone()),
        Method::PATCH,
        &format!("/orders/{id}"),
        Some(body),
    )
    .await
}

#[tokio::test]
async fn patch_price_and_qty_update_a_resting_limit() {
    let st = state();
    place(&st, order("buy", 25.0, "m1", Some(90.0))).await;
    let (s, v) = patch(&st, "m1", json!({"price": "91"})).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(num(&row(&st, "m1")["price"]), 91.0);
    let (s, v) = patch(&st, "m1", json!({"qty": "50"})).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    assert_eq!(num(&row(&st, "m1")["quantity"]), 50.0);
    let (s, got) = call(api_router_with(st.clone()), Method::GET, "/orders/m1", None).await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(num(&got["data"]["price"]), 91.0);
}

#[tokio::test]
async fn patch_stop_limit_trigger_and_limit() {
    let st = state();
    place(&st, stop_limit("m2", 95.0, 94.0)).await;
    let (s, v) = patch(&st, "m2", json!({"trigger_price": "96"})).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let (s, v) = patch(&st, "m2", json!({"price": "93"})).await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let text = row(&st, "m2")["order_type"].to_string();
    assert!(text.contains("96") && text.contains("93"), "{text}");
}

#[tokio::test]
async fn patch_validation_errors_are_422() {
    let st = state();
    place(&st, order("buy", 25.0, "v1", Some(90.0))).await;
    let (s, _) = patch(&st, "v1", json!({"trigger_price": "91"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let (s, _) = patch(&st, "v1", json!({})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let (s, _) = patch(&st, "v1", json!({"bogus": "1"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let (s, _) = patch(&st, "v1", json!({"price": "0"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    let (s, v) = patch(&st, "v1", json!({"price": "90.03"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(v["error"]["code"], "risk_tick_size_violation", "{v}");
}

#[tokio::test]
async fn patch_unknown_id_is_404_and_filled_row_is_409() {
    let st = state();
    let (s, _) = patch(&st, "nope", json!({"price": "91"})).await;
    assert_eq!(s, StatusCode::NOT_FOUND);
    place(&st, order("buy", 25.0, "f1", Some(90.0))).await;
    st.advance_market(&[bar(2_000, 85.0)]).unwrap();
    assert_eq!(status_of(&st, "f1"), "filled");
    let (s, _) = patch(&st, "f1", json!({"price": "91"})).await;
    assert_eq!(s, StatusCode::CONFLICT);
}

#[tokio::test]
async fn cancel_all_cancels_only_working_orders() {
    let st = state();
    place(&st, order("buy", 25.0, "c1", Some(80.0))).await;
    place(&st, order("buy", 25.0, "c2", Some(81.0))).await;
    place(&st, order("buy", 25.0, "c3", Some(95.0))).await;
    st.advance_market(&[bar(2_000, 94.0)]).unwrap();
    assert_eq!(status_of(&st, "c3"), "filled");
    let (s, v) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/orders/cancel-all",
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK, "{v}");
    let mut ids: Vec<String> = v["data"]["cancelled"]
        .as_array()
        .unwrap()
        .iter()
        .map(|x| x.as_str().unwrap().to_owned())
        .collect();
    ids.sort();
    assert_eq!(ids, ["c1", "c2"]);
    assert_eq!(status_of(&st, "c1"), "cancelled");
    assert_eq!(status_of(&st, "c2"), "cancelled");
    let (_, v) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/orders/cancel-all",
        None,
    )
    .await;
    assert!(v["data"]["cancelled"].as_array().unwrap().is_empty());
}

/// A modify is refused while trading is halted or reduce-only (fail closed; tantra-runtime
/// gap 0080, plan 0020).
#[tokio::test]
async fn patch_is_refused_when_halted_or_reduce_only() {
    let st = state();
    place(&st, order("buy", 25.0, "h1", Some(90.0))).await;
    st.set_trading_state(TradingState::Halted);
    let (s, v) = patch(&st, "h1", json!({"qty": "50"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    assert_eq!(v["error"]["code"], "risk_trading_halted", "{v}");
    st.set_trading_state(TradingState::Reducing);
    let (s, v) = patch(&st, "h1", json!({"price": "89"})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
    assert_eq!(v["error"]["code"], "risk_reduce_only_violation", "{v}");
    assert_eq!(num(&row(&st, "h1")["quantity"]), 25.0);
    assert_eq!(num(&row(&st, "h1")["price"]), 90.0);
}

/// A sell stop-limit whose limit is above its trigger is refused now that stops reach the
/// risk gate as stop orders, not as limits at the trigger (tantra-runtime gap 0080 W2).
#[tokio::test]
async fn sell_stop_limit_with_limit_above_trigger_is_refused() {
    let st = state();
    let (s, v) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/orders",
        Some(stop_limit("bad1", 95.0, 96.0)),
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{v}");
}

#[tokio::test]
async fn valid_stop_limit_still_places() {
    let st = state();
    place(&st, stop_limit("s1", 95.0, 94.0)).await;
    assert_ne!(status_of(&st, "s1"), "rejected");
}

fn v2(uri: &str) -> String {
    format!("/api/v2{uri}")
}
