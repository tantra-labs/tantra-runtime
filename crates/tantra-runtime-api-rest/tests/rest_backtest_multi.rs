//! Multi-instrument universes through the real router (plan 0014 Phase C, gap 0042).

mod support;

use std::sync::Arc;
use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use support::*;
use tantra_core::{Exchange, InstrumentId};
use tantra_runtime_api_rest::market_feed::wire::{
    BarAggregation, BarSpecification, PriceType, UnixNanos,
};
use tantra_runtime_api_rest::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_api_rest::{AppState, RunServiceConfig, api_router_with};
use tower::util::ServiceExt;

async fn call(
    router: &Router,
    method: &str,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut req = Request::builder().method(method).uri(v2(uri));
    let body = match body {
        Some(v) => {
            req = req.header("content-type", "application/json");
            Body::from(v.to_string())
        }
        None => Body::empty(),
    };
    let res = router
        .clone()
        .oneshot(req.body(body).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 4 << 20)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

async fn run(router: &Router, body: Value) -> Value {
    let (status, sub) = call(router, "POST", "/backtests", Some(body)).await;
    assert_eq!(status, StatusCode::OK, "{sub}");
    let id = sub["data"]["run_id"].as_str().unwrap().to_owned();
    let deadline = Instant::now() + Duration::from_secs(30);
    loop {
        let (_, b) = call(router, "GET", &format!("/backtests/{id}"), None).await;
        if matches!(b["data"]["status"].as_str(), Some("completed" | "failed")) {
            return b;
        }
        assert!(Instant::now() < deadline, "run never finished");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

fn two_instrument_router(scratch: &Scratch) -> Router {
    let spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
    let from: u64 = 1_704_067_200_000_000_000;
    let day: u64 = 86_400_000_000_000;
    let mut slices = Vec::new();
    for (symbol, phase) in [("TCS", 0.35_f64), ("INFY", 0.5)] {
        let mut b =
            ColumnarSliceBuilder::new(InstrumentId::try_new(Exchange::Nse, symbol).unwrap(), spec);
        for i in 0..80u64 {
            let c = 100.0 + 12.0 * (i as f64 * phase).sin() + i as f64 * 0.05;
            b.push(
                UnixNanos::from_u64(from + i * day),
                c - 0.5,
                c + 1.0,
                c - 1.0,
                c,
                1_000.0,
            )
            .unwrap();
        }
        slices.push(b.finish().unwrap());
    }
    let reader = Arc::new(DatasetReader::from_dataset(
        Dataset::from_slices(slices).unwrap(),
    ));
    let state = AppState::new(reader.clone(), reader.clone(), reader.clone(), reader)
        .with_journals_dir(&scratch.journals(), RunServiceConfig::default())
        .unwrap();
    api_router_with(state)
}

fn sip_body(strategy: &str, universe: &str) -> Value {
    let mut b = serde_json::to_value(sma_request(42)).unwrap();
    b.as_object_mut().unwrap().remove("initial_capital");
    b["strategy"] = json!(strategy);
    b["universe"] = json!(universe);
    b["cashflow_schedule"] = json!({
        "initial_capital": {"amount": "1000000", "currency": "Inr"},
        "periodic_amount": {"amount": "10000", "currency": "Inr"},
        "cadence": {"kind": "monthly_ist_day", "day": 5},
        "installments": 3,
        "start_date_ist": "2024-01-01"
    });
    b
}

#[tokio::test]
async fn sip_rebalancer_runs_over_two_instruments() {
    let scratch = Scratch::new("rest-multi");
    let router = two_instrument_router(&scratch);
    let done = run(&router, sip_body("sip_rebalancer", "TCS.NSE,INFY.NSE")).await;
    assert_eq!(done["data"]["status"], "completed", "{done}");
    let contributed: rust_decimal::Decimal = done["data"]["metrics"]["total_contributed"]
        .as_str()
        .map(|s| s.parse().unwrap())
        .unwrap_or_else(|| panic!("total_contributed missing: {done}"));
    assert_eq!(contributed, rust_decimal::Decimal::from(1_030_000));

    // The rebalancer bought both instruments (initial deployment plus the
    // contributions) and never sold.
    let id = done["data"]["run_id"].as_str().unwrap();
    let (status, journal) = call(&router, "GET", &format!("/backtests/{id}/journal"), None).await;
    assert_eq!(status, StatusCode::OK, "{journal}");
    let trades = journal["data"]["trades"].as_array().unwrap();
    let text = |t: &Value| t.to_string();
    assert!(
        trades.iter().any(|t| text(t).contains("TCS")),
        "no TCS fill: {journal}"
    );
    assert!(
        trades.iter().any(|t| text(t).contains("INFY")),
        "no INFY fill: {journal}"
    );
    assert!(
        trades.len() > 2,
        "contributions were never invested: {journal}"
    );
    assert!(
        trades.iter().all(|t| t["side"]
            .as_str()
            .is_some_and(|s| s.eq_ignore_ascii_case("buy"))),
        "a sell or missing side: {journal}"
    );
}

#[tokio::test]
async fn single_instrument_strategy_refuses_a_list_and_duplicates() {
    let scratch = Scratch::new("rest-multi-422");
    let router = two_instrument_router(&scratch);

    let (status, body) = call(
        &router,
        "POST",
        "/backtests",
        Some(sip_body("sma_crossover", "TCS.NSE,INFY.NSE")),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body.to_string().contains("unsupported_universe"), "{body}");

    let (status, body) = call(
        &router,
        "POST",
        "/backtests",
        Some(sip_body("sip_rebalancer", "TCS.NSE,TCS.NSE")),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{body}");
    assert!(body.to_string().contains("duplicate_instrument"), "{body}");
}

#[tokio::test]
async fn single_instrument_run_still_completes() {
    let scratch = Scratch::new("rest-multi-single");
    let router = two_instrument_router(&scratch);
    let done = run(&router, serde_json::to_value(sma_request(42)).unwrap()).await;
    assert_eq!(done["data"]["status"], "completed", "{done}");
}

fn v2(uri: &str) -> String {
    format!("/api/v2{uri}")
}
