//! `GET /api/v2/orders/events` (gap 0055): the caller-scoped, cursor-drained order row-change
//! log a live gateway uses for `drain_events`.

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{Currency, InstrumentKind};
use tantra_runtime_engine::testing::fixtures::any_instrument;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

fn state() -> AppState {
    let id = any_instrument();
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

async fn call(
    st: &AppState,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("/api/v2{uri}"));
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let res = api_router_with(st.clone())
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn limit_order(id: &str) -> Value {
    json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": "buy", "qty": 25.0, "client_order_id": id,
        "order_type": "limit", "price": 99.0,
    })
}

#[tokio::test]
async fn events_follow_the_order_lifecycle_and_resume_from_a_cursor() {
    let st = state();
    let (s, _) = call(&st, Method::GET, "/orders/events", None).await;
    assert_eq!(s, StatusCode::OK);

    call(&st, Method::POST, "/orders", Some(limit_order("o1"))).await;
    let (_, first) = call(&st, Method::GET, "/orders/events", None).await;
    let events = first["data"]["events"].as_array().unwrap();
    assert!(!events.is_empty(), "{first}");
    assert_eq!(events[0]["seq"], json!(1));
    assert_eq!(events.last().unwrap()["order"]["order_id"], json!("o1"));
    assert_eq!(first["data"]["dropped"], json!(false));
    let cursor = first["data"]["next_after"].as_u64().unwrap();
    assert_eq!(cursor, events.last().unwrap()["seq"].as_u64().unwrap());

    // Nothing new since the cursor.
    let (_, idle) = call(
        &st,
        Method::GET,
        &format!("/orders/events?after={cursor}"),
        None,
    )
    .await;
    assert!(idle["data"]["events"].as_array().unwrap().is_empty());
    assert_eq!(idle["data"]["next_after"], json!(cursor));

    // A cancel is a new, later event for the same order.
    call(&st, Method::POST, "/orders/o1/cancel", Some(json!({}))).await;
    let (_, after) = call(
        &st,
        Method::GET,
        &format!("/orders/events?after={cursor}"),
        None,
    )
    .await;
    let events = after["data"]["events"].as_array().unwrap();
    assert_eq!(events.len(), 1, "{after}");
    assert_eq!(events[0]["order"]["status"], json!("cancelled"));
    assert!(events[0]["seq"].as_u64().unwrap() > cursor);
}

#[tokio::test]
async fn events_page_is_capped_and_queries_are_strict() {
    let st = state();
    call(&st, Method::POST, "/orders", Some(limit_order("o1"))).await;
    call(&st, Method::POST, "/orders/o1/cancel", Some(json!({}))).await;
    let (_, page) = call(&st, Method::GET, "/orders/events?limit=1", None).await;
    assert_eq!(page["data"]["events"].as_array().unwrap().len(), 1);

    let (s, _) = call(&st, Method::GET, "/orders/events?bogus=1", None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn cursor_ahead_of_the_newest_event_is_refused() {
    let st = state();
    // Empty log: any positive cursor is in the future.
    let (s, body) = call(&st, Method::GET, "/orders/events?after=5", None).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
    assert_eq!(body["error"]["context"]["last_seq"], 0);

    call(&st, Method::POST, "/orders", Some(limit_order("o1"))).await;
    let (_, page) = call(&st, Method::GET, "/orders/events", None).await;
    let last = page["data"]["next_after"].as_u64().unwrap();
    // Exactly the newest cursor is fine (empty, not dropped); one beyond is refused.
    let (s, ok) = call(
        &st,
        Method::GET,
        &format!("/orders/events?after={last}"),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::OK);
    assert_eq!(ok["data"]["events"].as_array().unwrap().len(), 0);
    assert_eq!(ok["data"]["dropped"], false);
    let (s, _) = call(
        &st,
        Method::GET,
        &format!("/orders/events?after={}", last + 1),
        None,
    )
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
}
