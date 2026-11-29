//! `BacktestRequest::cashflow_schedule` resolution (plan 0014 Phase C, gap 0042).

use serde_json::{Value, json};
use tantra_runtime_api::BacktestRequest;

fn schedule_json(initial: &str) -> Value {
    json!({
        "initial_capital": {"amount": initial, "currency": "Inr"},
        "periodic_amount": {"amount": "10000", "currency": "Inr"},
        "cadence": {"kind": "monthly_ist_day", "day": 5},
        "installments": 3,
        "start_date_ist": "2024-01-01"
    })
}

fn request(schedule: Option<Value>, capital: Option<&str>) -> BacktestRequest {
    let mut v = json!({
        "strategy": "sma_crossover", "universe": "TCS.NSE", "seed": 42,
        "start": "2024-01-01", "end": "2024-06-01"
    });
    if let Some(s) = schedule {
        v["cashflow_schedule"] = s;
    }
    if let Some(c) = capital {
        v["initial_capital"] = json!(c);
    }
    serde_json::from_value(v).unwrap()
}

#[test]
fn valid_schedule_defaults_initial_capital() {
    let r = request(Some(schedule_json("1000000")), None)
        .resolve()
        .unwrap();
    assert_eq!(r.initial_capital.to_string(), "1000000");
    assert!(r.cashflow_schedule.is_some());
    let zero = request(Some(schedule_json("0")), None).resolve().unwrap();
    assert!(zero.initial_capital.is_zero());
}

#[test]
fn mismatched_initial_capital_is_rejected() {
    let err = request(Some(schedule_json("1000000")), Some("5"))
        .resolve()
        .unwrap_err();
    let ctx = err.context.as_ref().unwrap();
    assert_eq!(ctx["field"], "cashflow_schedule");
    assert_eq!(ctx["reason"], "initial_capital_mismatch");
}

#[test]
fn start_outside_range_is_rejected() {
    let mut s = schedule_json("1000000");
    s["start_date_ist"] = json!("2024-07-01");
    let err = request(Some(s), None).resolve().unwrap_err();
    assert_eq!(err.context.as_ref().unwrap()["reason"], "outside_range");
}

#[test]
fn invalid_schedule_fails_to_deserialize() {
    let mut s = schedule_json("1000000");
    s["installments"] = json!(0);
    let v = json!({"cashflow_schedule": s});
    assert!(serde_json::from_value::<BacktestRequest>(v).is_err());
}

#[test]
fn absent_schedule_leaves_no_trace() {
    let req = request(None, None);
    assert!(
        serde_json::to_value(&req)
            .unwrap()
            .get("cashflow_schedule")
            .is_none()
    );
    let resolved = req.resolve().unwrap();
    assert!(
        serde_json::to_value(&resolved)
            .unwrap()
            .get("cashflow_schedule")
            .is_none()
    );
}
