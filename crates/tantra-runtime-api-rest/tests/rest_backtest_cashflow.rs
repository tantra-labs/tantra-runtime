//! A SIP backtest through the real router (plan 0014 Phase C, gap 0042).

mod support;

use std::time::{Duration, Instant};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use serde_json::{Value, json};
use support::*;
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

#[tokio::test]
async fn sip_run_reports_contributions_and_plain_run_does_not() {
    let scratch = Scratch::new("rest-cashflow");
    let reader = fixture_reader();
    let state = AppState::new(reader.clone(), reader.clone(), reader.clone(), reader)
        .with_journals_dir(&scratch.journals(), RunServiceConfig::default())
        .unwrap();
    let router = api_router_with(state);

    let mut sip = serde_json::to_value(sma_request(42)).unwrap();
    sip.as_object_mut().unwrap().remove("initial_capital");
    sip["cashflow_schedule"] = json!({
        "initial_capital": {"amount": "1000000", "currency": "Inr"},
        "periodic_amount": {"amount": "10000", "currency": "Inr"},
        "cadence": {"kind": "monthly_ist_day", "day": 5},
        "installments": 3,
        "start_date_ist": "2024-01-01"
    });
    let done = run(&router, sip).await;
    assert_eq!(done["data"]["status"], "completed", "{done}");
    let contributed: rust_decimal::Decimal = done["data"]["metrics"]["total_contributed"]
        .as_str()
        .map(|s| s.parse().unwrap())
        .unwrap_or_else(|| panic!("total_contributed missing: {done}"));
    assert_eq!(contributed, rust_decimal::Decimal::from(1_030_000));

    let plain = run(&router, serde_json::to_value(sma_request(43)).unwrap()).await;
    assert_eq!(plain["data"]["status"], "completed", "{plain}");
    let m = &plain["data"]["metrics"];
    for k in ["xirr", "twrr", "total_contributed"] {
        assert!(m.get(k).is_none_or(Value::is_null), "{k} present: {m}");
    }
}

fn v2(uri: &str) -> String {
    format!("/api/v2{uri}")
}
