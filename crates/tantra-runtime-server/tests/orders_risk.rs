//! `POST /orders`, `DELETE /orders/{id}` and `POST /positions/close` through the real
//! router: the risk gate of ADR 0018 decision 7 (E2-S2 r5b) and the approval queue
//! (E5-S4, E11-S7).
//!
//! No network and no wall clock: the state is an in-memory dataset plus one instrument.

use axum::Router;
use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind, OrderSide, TimeInForce};
use tantra_risk::HaltCause;
use tantra_runtime_api::TradingState;
use tantra_runtime_engine::runtime::clock::WallClock;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, QuoteTick, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::orders::{Order, OrderStatus, OrderType, REST_ALGO_ID};
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

fn px(d: rust_decimal::Decimal) -> tantra_core::Price {
    tantra_core::Price::try_new(d).unwrap()
}

fn qty(d: rust_decimal::Decimal) -> tantra_core::Quantity {
    tantra_core::Quantity::try_new(d).unwrap()
}

fn instrument_id() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "X").unwrap()
}

/// A flat bar on `X.NSE` at event time `ts`, close `close`, volume 1000. Feeding it to the
/// state seeds the paper exchange's feed depth (plan 0005 D1): market orders fill against it.
fn bar(ts: u64, close: f64) -> tantra_core::Bar {
    let px = tantra_core::Price::try_new(Decimal::from_f64_retain(close).unwrap()).unwrap();
    tantra_core::Bar {
        instrument: instrument_id(),
        open: px,
        high: px,
        low: px,
        close: px,
        volume: tantra_core::Quantity::from_u64(1000),
        timestamp: chrono::DateTime::from_timestamp_nanos(ts as i64),
        interval: tantra_core::Timeframe::M1,
    }
}

/// One instrument `X.NSE` (INR equity, lot 25, tick 0.05) with one bar closing at
/// 100; the bar store derives bid = ask = 100, so `reference_price` is 100.
fn state() -> AppState {
    let id = instrument_id();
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
    let parsed = serde_json::from_slice(&bytes)
        .unwrap_or_else(|_| panic!("{uri}: non-JSON body {:?}", String::from_utf8_lossy(&bytes)));
    (status, parsed)
}

fn order(symbol: &str, exchange: &str, side: &str, qty: f64, limit: Option<f64>) -> Value {
    let mut body = json!({
        "instrument_id": {"symbol": symbol, "exchange": exchange},
        "side": side,
        "qty": qty,
    });
    if let Some(px) = limit {
        body["order_type"] = json!("limit");
        body["price"] = json!(px);
    }
    body
}

#[tokio::test]
async fn order_refused_by_risk() {
    // An instrument the master does not know is refused and named.
    let (status, body) = call(
        api_router_with(state()),
        Method::POST,
        "/orders",
        Some(order("Z", "NSE", "buy", 25.0, None)),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], json!("risk_instrument_unknown"));
    assert_eq!(
        body["error"]["context"]["rule"],
        json!("instrument_unknown")
    );
    assert!(body["data"].is_null());

    // A quantity that is not a lot multiple is a typed shape refusal with numbers.
    let (status, body) = call(
        api_router_with(state()),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 30.0, Some(100.0))),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], json!("risk_lot_multiple_violation"));
    assert_eq!(body["error"]["context"]["rule"], json!("lot_multiple"));
    assert_eq!(body["error"]["context"]["lot"], json!(25.0));

    // A price off the tick grid is refused with the field and tick.
    let (status, body) = call(
        api_router_with(state()),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, Some(100.03))),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], json!("risk_tick_size_violation"));
    assert_eq!(body["error"]["context"]["rule"], json!("tick_size"));
    assert_eq!(body["error"]["context"]["field"], json!("price"));
    assert_eq!(body["error"]["context"]["reason"], json!("off_tick"));
}

#[tokio::test]
async fn post_order_flows_to_sim_only() {
    // An approved order answers with its ledger row and is recorded, so
    // `GET /orders` reads it back with the rest of the ledger. A market order fills as soon
    // as the exchange has feed depth, so the row reads `filled`.
    let st = state();
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let app = api_router_with(st.clone());
    let mut placed = order("X", "NSE", "buy", 25.0, None);
    placed["client_order_id"] = json!("post-flow");
    let (status, body) = call(app.clone(), Method::POST, "/orders", Some(placed)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["order_id"], json!("post-flow"));
    assert_eq!(body["data"]["status"], json!("filled"));

    let (status, body) = call(app, Method::GET, "/orders", None).await;
    assert_eq!(status, StatusCode::OK);
    let orders = body["data"]["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0]["order_id"], json!("post-flow"));
    assert_eq!(
        orders[0]["instrument_id"],
        json!({"symbol": "X", "exchange": "NSE"})
    );
    assert_eq!(orders[0]["side"], json!("buy"));
    assert_eq!(
        orders[0]["quantity"]
            .as_str()
            .unwrap()
            .parse::<rust_decimal::Decimal>()
            .unwrap(),
        rust_decimal::Decimal::from(25)
    );
    assert_eq!(orders[0]["status"], json!("filled"));
}

#[tokio::test]
async fn a_repeated_idempotency_key_returns_the_first_row_and_adds_nothing() {
    let st = state();
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let app = api_router_with(st.clone());
    let mut placed = order("X", "NSE", "buy", 25.0, None);
    placed["client_order_id"] = json!("dup-key");
    for _ in 0..2 {
        let (status, body) = call(app.clone(), Method::POST, "/orders", Some(placed.clone())).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["data"]["order_id"], json!("dup-key"));
        assert_eq!(body["data"]["status"], json!("filled"));
    }

    let (status, body) = call(app, Method::GET, "/orders", None).await;
    assert_eq!(status, StatusCode::OK);
    let orders = body["data"]["orders"].as_array().unwrap();
    assert_eq!(orders.len(), 1);
}

#[tokio::test]
async fn the_ledger_keeps_every_acknowledged_order_and_treats_unknown_filters_as_empty() {
    // One keyed order per idempotency key: ADR 0019 decision 3 deduplicates
    // on the client order id, so the two submits are two rows.
    let app = api_router_with(state());
    let mut n = 0;
    for (side, qty) in [("buy", 25.0), ("sell", 25.0)] {
        n += 1;
        let mut body = order("X", "NSE", side, qty, Some(100.0));
        body["client_order_id"] = json!(format!("key-{n}"));
        let (status, _) = call(app.clone(), Method::POST, "/orders", Some(body)).await;
        assert_eq!(status, StatusCode::OK);
    }

    let (status, body) = call(app.clone(), Method::GET, "/orders", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["orders"].as_array().unwrap().len(), 2);

    // An unknown query key is `validation_invalid_request`, never silently ignored.
    let (status, body) = call(app, Method::GET, "/orders?charger=1", None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], json!("validation_invalid_request"));
}

#[tokio::test]
async fn halted_refusal_precedes_instrument_lookup() {
    // Regression (ADR 0018 decision 4: the state rules are 1-2, unknown instrument
    // is 3). A halted engine reports why it is closed even for an unknown symbol.
    let app = api_router_with(state().with_trading_state(TradingState::Halted));
    let (status, body) = call(
        app,
        Method::POST,
        "/orders",
        Some(order("Z", "NSE", "buy", 25.0, None)),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], json!("risk_trading_halted"));
}

#[tokio::test]
async fn cancel_and_close_allowed_when_halted() {
    let app = api_router_with(state().with_trading_state(TradingState::Halted));

    // A placement is refused while halted.
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, Some(100.0))),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], json!("risk_trading_halted"));

    // Cancelling and closing cannot add exposure, so both are allowed while halted.
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders/o1/cancel",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("cancelled"));
    let (status, body) = call(app, Method::POST, "/positions/close", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("closing"));
}

#[tokio::test]
async fn approval_queue_holds_placements() {
    // When approval queue is enabled, POST /orders enqueues the order
    let app = api_router_with(state().with_approval_queue(10));
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, Some(100.0))),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("queued"));
    assert_eq!(body["data"]["queue_position"], json!(1));
    assert!(
        body["data"]["message"]
            .as_str()
            .unwrap()
            .contains("approval queue")
    );

    // GET /approvals returns the queued order
    let (status, body) = call(app.clone(), Method::GET, "/approvals", None).await;
    assert_eq!(status, StatusCode::OK);
    let queue = queue_items(&body);
    assert_eq!(queue.len(), 1);
    // A keyless order is queued under a fresh UUID, never a shared constant (design 0006 R2a).
    let queue_id = queue[0]["queue_id"].as_str().unwrap();
    assert!(
        uuid::Uuid::parse_str(queue_id).is_ok(),
        "queue_id {queue_id}"
    );
    assert_eq!(queue[0]["status"], json!("pending"));
    assert_eq!(queue[0]["instrument_id"], json!("X.NSE"));
    assert_eq!(queue[0]["side"], json!("buy"));
    assert_eq!(queue[0]["qty"], json!("25"));
    assert_eq!(queue[0]["price"], json!("100"));
}

#[tokio::test]
async fn approve_flows_through_risk_to_sim() {
    // Approve a queued order: it re-enters the risk stage, lands in the ledger
    // and answers with its row. It fills at once (the exchange already has depth).
    let st = state().with_approval_queue(10);
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let app = api_router_with(st);
    let mut placed = order("X", "NSE", "buy", 25.0, None);
    placed["client_order_id"] = json!("approve-flow");
    let (status, body) = call(app.clone(), Method::POST, "/orders", Some(placed)).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("queued"));

    // Approve it
    let (status, body) = decide_oldest(&app, "approve").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["order_id"], json!("approve-flow"));
    assert_eq!(body["data"]["status"], json!("filled"));

    // Queue is now empty
    let (status, body) = call(app, Method::GET, "/approvals", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pending_items(&body).len(), 0);
}

#[tokio::test]
async fn reject_removes_from_queue() {
    // Reject a queued order: it is removed and returns rejected status
    let app = api_router_with(state().with_approval_queue(10));
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, Some(100.0))),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("queued"));

    // Reject it
    let (status, body) = decide_oldest(&app, "reject").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("rejected"));
    assert_eq!(body["data"]["message"], json!("Order rejected by operator"));

    // Queue is now empty
    let (status, body) = call(app, Method::GET, "/approvals", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(pending_items(&body).len(), 0);
}

#[tokio::test]
async fn cancel_and_close_bypass_queue_even_when_halted() {
    // With approval queue enabled and trading halted
    let app = api_router_with(
        state()
            .with_approval_queue(10)
            .with_trading_state(TradingState::Halted),
    );

    // A placement is queued (not refused by risk because queue catches it first)
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, Some(100.0))),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("queued"));

    // Cancelling and closing bypass the queue entirely
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders/o1/cancel",
        Some(json!({})),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("cancelled"));
    let (status, body) = call(app, Method::POST, "/positions/close", None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("closing"));
}

#[tokio::test]
async fn approval_queue_full_returns_429() {
    // Queue with size 1: second placement returns 429
    let app = api_router_with(state().with_approval_queue(1));
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, Some(100.0))),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("queued"));

    // Second order should fail with queue full
    let (status, body) = call(
        app,
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, Some(100.0))),
    )
    .await;
    assert_eq!(status, StatusCode::TOO_MANY_REQUESTS);
    assert_eq!(body["error"]["code"], json!("rate_limited"));
    assert_eq!(
        body["error"]["context"]["reason"],
        json!("approval_queue_full")
    );
}

/// Seeds the write ledger with one filled buy of 25 on `X.NSE`, then runs the app in the
/// reduce-only state.
fn reducing_state_with_long_25() -> AppState {
    let state = state();
    seed(&state, "seed-1", OrderSide::Buy, 25.0);
    state.with_trading_state(TradingState::Reducing)
}

#[tokio::test]
async fn position_from_ledger_drives_reduce_only() {
    // The ledger shows a long 25: a sell of 25 reduces it and passes ...
    let app = api_router_with(reducing_state_with_long_25());
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "sell", 25.0, None)),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");

    // ... a buy would add exposure and is refused with the derived position ...
    let (status, body) = call(
        api_router_with(reducing_state_with_long_25()),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, None)),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], json!("risk_reduce_only_violation"));

    // ... and a sell larger than the position would flip it, so it is refused.
    let (status, _) = call(
        api_router_with(reducing_state_with_long_25()),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "sell", 50.0, None)),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn flat_ledger_refuses_everything_when_reducing() {
    let app = api_router_with(state().with_trading_state(TradingState::Reducing));
    let (status, _) = call(
        app,
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "sell", 25.0, None)),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

/// Seeds one working (submitted, unfilled) market order of `qty` on `X.NSE` with the given side.
fn seed_working(state: &AppState, id: &str, side: OrderSide, qty: f64) {
    state.orders.record(
        Order::new(
            id,
            instrument_id(),
            side,
            OrderType::Market,
            Decimal::from_f64_retain(qty).unwrap_or(dec!(0)),
            None,
            TimeInForce::Day,
            chrono::Utc::now(),
        )
        .with_status(OrderStatus::Submitted),
    );
}

/// Seeds one filled market order of `qty` on `X.NSE` with the given side: a held position.
fn seed(state: &AppState, id: &str, side: OrderSide, qty: f64) {
    let qty = Decimal::from_f64_retain(qty).unwrap_or(dec!(0));
    state.orders.record(
        Order::new(
            id,
            instrument_id(),
            side,
            OrderType::Market,
            qty,
            None,
            TimeInForce::Day,
            chrono::Utc::now(),
        )
        .with_status(OrderStatus::Filled)
        .with_fill(qty, dec!(100)),
    );
}

/// The ledger rows other than the seeded ones.
fn close_orders(state: &AppState) -> Vec<Order> {
    state
        .orders
        .list()
        .into_iter()
        .filter(|o| !o.order_id().starts_with("seed"))
        .collect()
}

#[tokio::test]
async fn close_of_a_long_position_sells_the_full_quantity() {
    let st = state();
    seed(&st, "seed-1", OrderSide::Buy, 50.0);
    // The closing market sell needs exchange depth (plan 0005 D1): seed a bar first.
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let (status, body) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/positions/close",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["status"], json!("closing"));
    let rows = close_orders(&st);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].side(), OrderSide::Sell);
    assert_eq!(rows[0].quantity(), dec!(50.0));
    assert_eq!(rows[0].order_type(), OrderType::Market);
    assert_eq!(st.orders.position(&instrument_id()), dec!(0.0));
}

#[tokio::test]
async fn close_of_a_short_position_buys_the_full_quantity() {
    let st = state();
    seed(&st, "seed-1", OrderSide::Sell, 25.0);
    // The closing market buy needs exchange depth (plan 0005 D1): seed a bar first.
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let (status, _) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/positions/close",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rows = close_orders(&st);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].side(), OrderSide::Buy);
    assert_eq!(rows[0].quantity(), dec!(25.0));
    assert_eq!(st.orders.position(&instrument_id()), dec!(0.0));
}

#[tokio::test]
async fn close_of_a_flat_ledger_generates_no_orders() {
    let st = state();
    seed(&st, "seed-1", OrderSide::Buy, 25.0);
    seed(&st, "seed-2", OrderSide::Sell, 25.0);
    let (status, body) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/positions/close",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("closing"));
    assert!(close_orders(&st).is_empty());
    assert_eq!(st.orders.list().len(), 2);
}

#[tokio::test]
async fn close_passes_the_reduce_only_gate_when_reducing() {
    let st = reducing_state_with_long_25();
    let (status, body) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/positions/close",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = close_orders(&st);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].side(), OrderSide::Sell);
    assert_eq!(rows[0].quantity(), dec!(25.0));
}

#[tokio::test]
async fn close_with_a_position_is_refused_when_halted() {
    let st = state().with_trading_state(TradingState::Halted);
    seed(&st, "seed-1", OrderSide::Buy, 25.0);
    let (status, body) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/positions/close",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["code"], json!("risk_trading_halted"));
    assert!(close_orders(&st).is_empty());
}

#[tokio::test]
async fn close_goes_through_the_approval_queue_when_enabled() {
    let st = state().with_approval_queue(10);
    seed(&st, "seed-1", OrderSide::Buy, 25.0);
    let app = api_router_with(st.clone());
    let (status, body) = call(app.clone(), Method::POST, "/positions/close", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    // Held, not yet in the ledger.
    assert!(close_orders(&st).is_empty());
    let (_, queue) = call(app.clone(), Method::GET, "/approvals", None).await;
    assert_eq!(queue_items(&queue).len(), 1);
    let (status, _) = decide_oldest(&app, "approve").await;
    assert_eq!(status, StatusCode::OK);
    let rows = close_orders(&st);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].side(), OrderSide::Sell);
    assert_eq!(rows[0].quantity(), dec!(25.0));
}

/// Price collar (ADR 0018 addendum): a pumped bar sets the reference, a wide live quote
/// sets the touch, and a market order whose touch is outside the collar is refused.
mod collar {
    use super::*;
    use tantra_risk::{RiskLimits, RiskStrictness};

    /// The REST collar is fed from quotes; nothing loads engine price bands yet, so these
    /// fixtures run the engine `Permissive` (tantra-runtime/docs/gaps/0039).
    fn limits(bps: u32) -> RiskLimits {
        RiskLimits {
            price_collar_bps: Some(bps),
            strictness: RiskStrictness::Permissive,
            ..Default::default()
        }
    }

    fn pumped(bps: Option<u32>, bid: Decimal, ask: Decimal) -> AppState {
        let mut st = state();
        if let Some(bps) = bps {
            st = st.with_risk_limits(limits(bps));
        }
        let live = st.live_quotes().expect("live store").clone();
        live.put_bar(&bar(2, 100.0));
        let t3 = UnixNanos::from_u64(3);
        live.put_quote(QuoteTick::new(
            instrument_id(),
            px(bid),
            px(ask),
            qty(dec!(0)),
            qty(dec!(0)),
            t3,
            t3,
        ));
        st
    }

    async fn place(st: AppState, side: &str) -> (StatusCode, Value) {
        call(
            api_router_with(st),
            Method::POST,
            "/orders",
            Some(order("X", "NSE", side, 25.0, None)),
        )
        .await
    }

    #[tokio::test]
    async fn off_by_default_a_wide_quote_is_accepted() {
        let (status, _) = place(pumped(None, dec!(90.0), dec!(110.0)), "buy").await;
        assert_eq!(status, StatusCode::OK);
    }

    #[tokio::test]
    async fn market_buy_beyond_the_collar_is_refused_on_the_ask() {
        // mid = 100 (reference), ask 103 -> 300 bps > 200.
        let (status, body) = place(pumped(Some(200), dec!(97.0), dec!(103.0)), "buy").await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"]["code"], json!("risk_price_collar"));
        assert_eq!(body["error"]["context"]["rule"], json!("price_collar"));
        assert_eq!(body["error"]["context"]["expected_price"], json!("103.0"));
        assert_eq!(body["error"]["context"]["collar_bps"], json!(200));
    }

    #[tokio::test]
    async fn market_sell_beyond_the_collar_is_refused_on_the_bid() {
        let (status, body) = place(pumped(Some(200), dec!(97.0), dec!(103.0)), "sell").await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"]["code"], json!("risk_price_collar"));
        assert_eq!(body["error"]["context"]["expected_price"], json!("97.0"));
    }

    /// The collar is exact decimal arithmetic: with reference 100 and a 10 bps collar, an ask of
    /// 100.1 deviates by exactly 10 bps (accepted, the comparison is strictly greater), and an
    /// ask one tick (0.01) further deviates by 11 bps (refused). f64 cannot hold 100.1 exactly.
    #[tokio::test]
    async fn the_collar_boundary_is_exact_in_decimal() {
        let (status, _) = place(pumped(Some(10), dec!(99.9), dec!(100.1)), "buy").await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = place(pumped(Some(10), dec!(99.9), dec!(100.1)), "sell").await;
        assert_eq!(status, StatusCode::OK);
        let (status, body) = place(pumped(Some(10), dec!(99.89), dec!(100.11)), "buy").await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"]["code"], json!("risk_price_collar"));
        assert_eq!(body["error"]["context"]["expected_price"], json!("100.11"));
        let (status, body) = place(pumped(Some(10), dec!(99.89), dec!(100.11)), "sell").await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(body["error"]["context"]["expected_price"], json!("99.89"));
    }

    /// Fail-closed limits (the serde default) refuse a collared market order whose engine
    /// price band was never loaded (tantra-risk gap 0006; loader is gap 0039).
    #[tokio::test]
    async fn fail_closed_collar_without_an_engine_band_is_refused() {
        let st = pumped(None, dec!(97.0), dec!(103.0)).with_risk_limits(RiskLimits {
            price_collar_bps: Some(400),
            ..Default::default()
        });
        let (status, body) = place(st, "buy").await;
        assert_ne!(status, StatusCode::OK);
        assert_eq!(
            body["error"]["context"]["reason"],
            json!("missing_reference_data")
        );
        assert_eq!(
            body["error"]["context"]["details"]["field"],
            json!("price_band")
        );
    }

    #[tokio::test]
    async fn within_the_collar_and_limit_orders_pass() {
        let (status, _) = place(pumped(Some(400), dec!(97.0), dec!(103.0)), "buy").await;
        assert_eq!(status, StatusCode::OK);
        let (status, _) = call(
            api_router_with(pumped(Some(200), dec!(97.0), dec!(103.0))),
            Method::POST,
            "/orders",
            Some(order("X", "NSE", "buy", 25.0, Some(100.0))),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
    }
}

/// A risk refusal with a caller key is a 422 *and* a `rejected` ledger row (ADR 0030): the
/// row names the refusal, and a repeat of the key answers with the same refusal, adding nothing.
#[tokio::test]
async fn a_keyed_risk_refusal_is_a_rejected_row_and_a_repeat_returns_the_same_422() {
    let app = api_router_with(state());
    let mut refused = order("X", "NSE", "buy", 30.0, Some(100.0));
    refused["client_order_id"] = json!("refused-1");
    let (first_status, first) =
        call(app.clone(), Method::POST, "/orders", Some(refused.clone())).await;
    assert_eq!(first_status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(first["error"]["code"], json!("risk_lot_multiple_violation"));

    let (status, body) = call(app.clone(), Method::GET, "/orders", None).await;
    assert_eq!(status, StatusCode::OK);
    let rows = body["data"]["orders"].as_array().unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0]["order_id"], json!("refused-1"));
    assert_eq!(rows[0]["status"], json!("rejected"));
    assert_eq!(
        rows[0]["reject_reason"]["code"],
        json!("risk_lot_multiple_violation")
    );
    assert!(
        rows[0]["reject_reason"]["message"]
            .as_str()
            .unwrap()
            .contains("lot_multiple")
    );

    // The repeat is the same refusal (status, code, context), not a 200 row and not a new row.
    let (again_status, again) = call(app.clone(), Method::POST, "/orders", Some(refused)).await;
    assert_eq!(again_status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(again["error"], first["error"]);
    let (_, body) = call(app, Method::GET, "/orders", None).await;
    assert_eq!(body["data"]["orders"].as_array().unwrap().len(), 1);
}

/// Without a `client_order_id` the route key is the shared placeholder `rest`, so recording a
/// refusal under it would poison every later keyless order: such a refusal stays unrecorded.
#[tokio::test]
async fn a_keyless_risk_refusal_leaves_no_row_and_does_not_poison_later_orders() {
    let st = state();
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let app = api_router_with(st.clone());
    let (status, _) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 30.0, Some(100.0))),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (_, body) = call(app.clone(), Method::GET, "/orders", None).await;
    assert!(body["data"]["orders"].as_array().unwrap().is_empty());

    let (status, body) = call(
        app,
        Method::POST,
        "/orders",
        Some(order("X", "NSE", "buy", 25.0, None)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("filled"));
}

/// A refused order moves no exposure: the rejected row is outside `OrderLedger::position`.
#[tokio::test]
async fn a_refused_row_adds_no_exposure() {
    let st = state();
    let app = api_router_with(st.clone());
    let mut refused = order("X", "NSE", "buy", 30.0, Some(100.0));
    refused["client_order_id"] = json!("refused-2");
    call(app, Method::POST, "/orders", Some(refused)).await;
    assert_eq!(st.orders.position(&instrument_id()), dec!(0.0));
}

/// `POST /positions/close` closes what a cancelled partial actually filled (it was exposure
/// the old full-quantity rule excluded once the row was cancelled).
#[tokio::test]
async fn close_covers_the_filled_part_of_a_cancelled_partial() {
    let st = state();
    seed_working(&st, "seed-1", OrderSide::Buy, 75.0);
    assert!(st.orders.apply_fill(
        "seed-1",
        dec!(25.0),
        dec!(100.0),
        dec!(25.0),
        chrono::Utc::now(),
        OrderStatus::PartiallyFilled
    ));
    st.orders.cancel("seed-1");
    assert_eq!(st.orders.position(&instrument_id()), dec!(25.0));
    let (status, body) = call(
        api_router_with(st.clone()),
        Method::POST,
        "/positions/close",
        None,
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = close_orders(&st);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].side(), OrderSide::Sell);
    assert_eq!(rows[0].quantity(), dec!(25.0));
}

// ---- closing orders under a daily-loss halt, the real clock, no interleaving ----

/// A clock a test moves by hand.
struct TestClock(std::sync::Mutex<chrono::DateTime<chrono::Utc>>);

impl TestClock {
    fn set(&self, to: chrono::DateTime<chrono::Utc>) {
        *self.0.lock().unwrap() = to;
    }
}

impl WallClock for TestClock {
    fn now(&self) -> chrono::DateTime<chrono::Utc> {
        *self.0.lock().unwrap()
    }
}

/// 10:00 UTC (15:30 IST) on 2026-12-`day`.
fn at(day: u32) -> chrono::DateTime<chrono::Utc> {
    use chrono::TimeZone;
    chrono::Utc
        .with_ymd_and_hms(2026, 12, day, 10, 0, 0)
        .unwrap()
}

/// A state on a hand-set clock (day 3), holding a filled long of `held`, with market depth, and
/// a daily loss at the limit.
fn lossy_state(held: f64) -> (AppState, std::sync::Arc<TestClock>) {
    let clock = std::sync::Arc::new(TestClock(std::sync::Mutex::new(at(3))));
    let st = state().with_clock(clock.clone());
    if held > 0.0 {
        seed(&st, "seed-1", OrderSide::Buy, held);
    }
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    st.risk_engine.with(|e| {
        let mut l = e.limits().clone();
        l.max_daily_loss = Some(dec!(100));
        e.set_limits(l);
        e.record_pnl(REST_ALGO_ID, dec!(-100), at(3));
    });
    (st, clock)
}

fn keyed(mut body: Value, key: &str) -> Value {
    body["client_order_id"] = json!(key);
    body
}

/// Trips the daily-loss halt with an opening order and checks it was refused.
async fn trip_daily_loss(st: &AppState, app: &Router) {
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(keyed(order("X", "NSE", "buy", 25.0, None), "open-1")),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(
        st.risk_engine.read(|e| e.global_halt_cause()),
        Some(HaltCause::DailyLoss)
    );
}

#[tokio::test]
async fn daily_loss_halt_refuses_opening_but_lets_the_held_quantity_close() {
    let (st, _) = lossy_state(25.0);
    let app = api_router_with(st.clone());
    trip_daily_loss(&st, &app).await;

    // Opening is refused with the gate's own reason, under the halt's code.
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(keyed(order("X", "NSE", "buy", 25.0, None), "open-2")),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], json!("risk_trading_halted"));
    assert_eq!(body["error"]["context"]["reason"], json!("global_halted"));
    let why = body["error"]["context"]["details"]["reason"]
        .as_str()
        .unwrap();
    assert!(why.contains("Daily loss"), "{why}");

    // More than is held would open a short: refused.
    let (status, _) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(keyed(order("X", "NSE", "sell", 50.0, None), "sell-big")),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);

    // The held quantity closes.
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(keyed(order("X", "NSE", "sell", 25.0, None), "sell-ok")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(st.orders.position(&instrument_id()), dec!(0));
}

#[tokio::test]
async fn a_second_closing_order_while_the_first_rests_is_refused() {
    let (st, _) = lossy_state(25.0);
    let app = api_router_with(st.clone());
    trip_daily_loss(&st, &app).await;

    // A limit sell far above the market rests unfilled.
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(keyed(
            order("X", "NSE", "sell", 25.0, Some(150.0)),
            "sell-1",
        )),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert_eq!(body["data"]["status"], json!("accepted"));
    let (status, _) = call(
        app,
        Method::POST,
        "/orders",
        Some(keyed(
            order("X", "NSE", "sell", 25.0, Some(150.0)),
            "sell-2",
        )),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn a_sell_against_only_an_unfilled_resting_buy_is_refused_under_the_halt() {
    let (st, _) = lossy_state(0.0);
    seed_working(&st, "seed-1", OrderSide::Buy, 25.0);
    let app = api_router_with(st.clone());
    trip_daily_loss(&st, &app).await;
    let (status, _) = call(
        app,
        Method::POST,
        "/orders",
        Some(keyed(order("X", "NSE", "sell", 25.0, None), "sell-1")),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn close_positions_works_under_a_daily_loss_halt() {
    let (st, _) = lossy_state(50.0);
    let app = api_router_with(st.clone());
    trip_daily_loss(&st, &app).await;
    let (status, body) = call(app, Method::POST, "/positions/close", None).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let rows = close_orders(&st)
        .into_iter()
        .filter(|o| o.order_id().starts_with("close-"))
        .collect::<Vec<_>>();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].side(), OrderSide::Sell);
    assert_eq!(rows[0].quantity(), dec!(50));
    assert_eq!(st.orders.position(&instrument_id()), dec!(0));
}

#[tokio::test]
async fn nothing_passes_an_operator_halt_not_even_a_close() {
    let (st, _) = lossy_state(25.0);
    st.set_trading_state_with_reason(TradingState::Halted, Some("desk"));
    let app = api_router_with(st.clone());
    let (status, body) = call(
        app.clone(),
        Method::POST,
        "/orders",
        Some(keyed(order("X", "NSE", "sell", 25.0, None), "sell-1")),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(body["error"]["code"], json!("risk_trading_halted"));
    assert_eq!(
        body["error"]["context"]["details"]["reason"],
        json!("operator halted trading")
    );
    let (status, _) = call(app, Method::POST, "/positions/close", None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(st.orders.position(&instrument_id()), dec!(25));
}

#[tokio::test]
async fn an_operator_halt_over_a_daily_loss_halt_refuses_a_close() {
    let (st, _) = lossy_state(25.0);
    let app = api_router_with(st.clone());
    trip_daily_loss(&st, &app).await;
    st.set_trading_state_with_reason(TradingState::Halted, Some("desk"));
    let (status, _) = call(
        app,
        Method::POST,
        "/orders",
        Some(keyed(order("X", "NSE", "sell", 25.0, None), "sell-1")),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
}

/// The gate's day follows the handlers' wall clock, never a quote's event time: a quote dated
/// tomorrow must not clear today's loss.
#[tokio::test]
async fn a_quote_dated_tomorrow_does_not_clear_todays_loss() {
    let (st, _) = lossy_state(0.0);
    let live = st.live_quotes().expect("live store").clone();
    live.put_bar(&bar(2, 100.0));
    let tomorrow = UnixNanos::from_u64(at(4).timestamp_nanos_opt().unwrap() as u64);
    live.put_quote(QuoteTick::new(
        instrument_id(),
        px(dec!(100.0)),
        px(dec!(100.0)),
        qty(dec!(0)),
        qty(dec!(0)),
        tomorrow,
        tomorrow,
    ));
    let app = api_router_with(st.clone());
    for key in ["a", "b"] {
        let (status, _) = call(
            app.clone(),
            Method::POST,
            "/orders",
            Some(keyed(order("X", "NSE", "buy", 25.0, None), key)),
        )
        .await;
        assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    }
    assert!(!st.risk_engine.status().accepting_orders);
}

#[tokio::test]
async fn trading_resumes_by_itself_on_the_next_ist_day() {
    let (st, clock) = lossy_state(0.0);
    let app = api_router_with(st.clone());
    trip_daily_loss(&st, &app).await;
    clock.set(at(4));
    let (status, body) = call(
        app,
        Method::POST,
        "/orders",
        Some(keyed(order("X", "NSE", "buy", 25.0, None), "next-day")),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    assert!(st.risk_engine.status().accepting_orders);
}

/// Two closing orders of one account sent together for the whole held quantity: exactly one
/// passes (the other finds nothing left to close).
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn two_concurrent_closing_orders_exactly_one_passes() {
    for round in 0..8 {
        let st = state().with_trading_state(TradingState::Reducing);
        seed(&st, "seed-1", OrderSide::Buy, 25.0);
        st.advance_market(&[bar(1_000, 101.0)]).unwrap();
        let app = api_router_with(st.clone());
        let send = |key: String| {
            let app = app.clone();
            async move {
                call(
                    app,
                    Method::POST,
                    "/orders",
                    Some(keyed(
                        order("X", "NSE", "sell", 25.0, Some(150.0)),
                        key.as_str(),
                    )),
                )
                .await
                .0
            }
        };
        let (a, b) = tokio::join!(
            tokio::spawn(send(format!("a-{round}"))),
            tokio::spawn(send(format!("b-{round}")))
        );
        let mut statuses = [a.unwrap(), b.unwrap()];
        statuses.sort();
        assert_eq!(
            statuses,
            [StatusCode::OK, StatusCode::UNPROCESSABLE_ENTITY],
            "round {round}"
        );
    }
}

/// The same order sent twice at once: both requests wait for the account's submission lock, so
/// both have already looked for the key and found nothing. It is placed once.
#[tokio::test]
async fn one_key_sent_twice_at_once_is_placed_once() {
    let st = state();
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let app = api_router_with(st.clone());
    let held = st.orders.submission_guard().await;
    let send = || {
        let body = keyed(order("X", "NSE", "sell", 25.0, Some(150.0)), "twice");
        tokio::spawn(call(app.clone(), Method::POST, "/orders", Some(body)))
    };
    let (a, b) = (send(), send());
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    assert!(st.orders.list().is_empty(), "both wait for the lock");
    drop(held);
    for sent in [a, b] {
        let (status, body) = sent.await.unwrap();
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["data"]["order_id"], json!("twice"));
    }
    let placed = st
        .orders
        .events_after(0, 100)
        .unwrap()
        .events
        .iter()
        .filter(|e| e.order.status() == OrderStatus::Submitted)
        .count();
    assert_eq!(placed, 1, "the order was recorded and submitted once");
}

/// A close waiting for approval, with the position sold meanwhile, must not open a short.
#[tokio::test]
async fn a_queued_close_is_refused_when_the_position_is_gone() {
    let st = state().with_approval_queue(10);
    seed(&st, "seed-1", OrderSide::Buy, 25.0);
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let app = api_router_with(st.clone());
    let (status, _) = call(app.clone(), Method::POST, "/positions/close", None).await;
    assert_eq!(status, StatusCode::OK);
    let (_, list) = call(app.clone(), Method::GET, "/approvals", None).await;
    let id = list["data"]["queue"][0]["queue_id"]
        .as_str()
        .unwrap()
        .to_string();

    seed(&st, "sold", OrderSide::Sell, 25.0);
    let uri = format!("/approvals/{id}/approve");
    let (status, body) = call(app, Method::POST, &uri, None).await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(st.orders.position(&instrument_id()), dec!(0));
}

/// The same without a queue: the position is sold while the close waits for the account lock.
#[tokio::test]
async fn a_waiting_close_is_refused_when_the_position_is_gone() {
    let st = state();
    seed(&st, "seed-1", OrderSide::Buy, 25.0);
    st.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let app = api_router_with(st.clone());
    let held = st.orders.submission_guard().await;
    let close = tokio::spawn(call(app, Method::POST, "/positions/close", None));
    tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    seed(&st, "sold", OrderSide::Sell, 25.0);
    drop(held);
    let (status, body) = close.await.unwrap();
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert_eq!(st.orders.position(&instrument_id()), dec!(0));
}

fn v2(uri: &str) -> String {
    if uri.starts_with("/api/") {
        uri.to_string()
    } else {
        format!("/api/v2{uri}")
    }
}

fn queue_items(body: &Value) -> Vec<Value> {
    let d = &body["data"];
    d.as_array()
        .or_else(|| d["queue"].as_array())
        .or_else(|| d["approvals"].as_array())
        .or_else(|| d["items"].as_array())
        .cloned()
        .unwrap_or_default()
}

/// Only the still-pending entries (decided ones stay listed with a final status).
fn pending_items(body: &Value) -> Vec<Value> {
    queue_items(body)
        .into_iter()
        .filter(|i| i["status"] == json!("pending"))
        .collect()
}

fn queue_item_id(item: &Value) -> String {
    item["id"]
        .as_str()
        .or_else(|| item["queue_id"].as_str())
        .unwrap()
        .to_string()
}

/// Approve or reject the oldest pending approval (`verb` is `approve` or `reject`).
async fn decide_oldest(app: &Router, verb: &str) -> (StatusCode, Value) {
    let (_, q) = call(app.clone(), Method::GET, "/approvals", None).await;
    let id = queue_item_id(&pending_items(&q)[0]);
    call(
        app.clone(),
        Method::POST,
        &format!("/approvals/{id}/{verb}"),
        Some(json!({})),
    )
    .await
}
