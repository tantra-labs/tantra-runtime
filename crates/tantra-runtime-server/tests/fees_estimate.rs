//! `POST /api/v2/fees/estimate`: delivery-equity fee pricing parity with the India schedule.

use axum::body::Body;
use axum::http::{Request, StatusCode};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{
    Exchange, FeeEstimateRequest, FeeProduct, InstrumentId, InstrumentKind, OrderSide, Price,
    Quantity,
};
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

fn id(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

async fn post(body: Value) -> (StatusCode, Value) {
    let app = api_router_with(AppState::default());
    let req = Request::builder()
        .method("POST")
        .uri("/api/v2/fees/estimate")
        .header("content-type", "application/json")
        .body(Body::from(serde_json::to_vec(&body).unwrap()))
        .unwrap();
    let res = app.oneshot(req).await.unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1 << 22)
        .await
        .unwrap();
    (
        status,
        serde_json::from_slice(&bytes).unwrap_or(Value::Null),
    )
}

fn dec_of(v: &Value) -> Decimal {
    v.as_str().unwrap().parse().unwrap()
}

fn direct(side: OrderSide, price: Decimal, qty: Decimal) -> tantra_core::FeeBreakdown {
    tantra_runtime_engine::runtime::quant_adapters::india_fee_schedule()
        .estimate_order_fees(&FeeEstimateRequest {
            instrument: id("AAA"),
            instrument_kind: InstrumentKind::Equity,
            side,
            price: Price::try_new(price).unwrap(),
            quantity: Quantity::try_new(qty).unwrap(),
            product: FeeProduct::Delivery,
            commodity_class: None,
        })
        .unwrap()
}

#[tokio::test]
async fn estimate_matches_the_india_schedule() {
    let (status, body) = post(json!({"legs": [
        {"instrument": id("AAA"), "side": "BUY", "price": "250.50", "quantity": "40"},
        {"instrument": id("AAA"), "side": "SELL", "price": "250.50", "quantity": "40"},
    ]}))
    .await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let legs = body["data"]["legs"].as_array().unwrap();
    assert_eq!(legs.len(), 2);
    for (leg, side) in legs.iter().zip([OrderSide::Buy, OrderSide::Sell]) {
        let want = direct(side, dec!(250.50), dec!(40));
        assert_eq!(dec_of(&leg["fee"]["stt"]), want.stt.amount(), "{leg}");
        assert_eq!(dec_of(&leg["fee"]["total"]), want.total().unwrap().amount());
        assert_eq!(dec_of(&leg["fee"]["stamp_duty"]), want.stamp_duty.amount());
    }
    assert!(dec_of(&legs[0]["fee"]["stamp_duty"]) > Decimal::ZERO);
    assert_eq!(dec_of(&legs[1]["fee"]["stamp_duty"]), Decimal::ZERO);
}

#[tokio::test]
async fn estimate_rejects_bad_requests() {
    let (s, b) = post(json!({"legs": []})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(b["error"]["context"]["reason"], json!("invalid_legs"));

    let leg = json!({"instrument": id("AAA"), "side": "BUY", "price": "10", "quantity": "1"});
    let (s, b) = post(json!({"legs": vec![leg; 501]})).await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(b["error"]["context"]["reason"], json!("invalid_legs"));

    let (s, b) = post(json!({"legs": [
        {"instrument": id("AAA"), "side": "BUY", "price": "10", "quantity": "0"}
    ]}))
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY, "{b}");
    assert_eq!(b["error"]["context"]["reason"], json!("invalid_leg"));

    let (s, _) = post(json!({"legs": [
        {"instrument": id("AAA"), "side": "BUY", "price": "10", "quantity": "1", "x": 1}
    ]}))
    .await;
    assert_eq!(s, StatusCode::UNPROCESSABLE_ENTITY);
}
