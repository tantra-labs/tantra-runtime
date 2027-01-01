//! `OrdersRequest` typed wire (tantra-runtime gap 0080, plan 0020).

use serde_json::json;
use tantra_runtime_api::OrdersRequest;

fn base() -> serde_json::Value {
    json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "qty": "10",
    })
}

#[test]
fn full_request_round_trips() {
    let mut v = base();
    v["side"] = json!("sell");
    v["order_type"] = json!("stop_limit");
    v["tif"] = json!("ioc");
    v["trigger_price"] = json!("99.5");
    v["price"] = json!("99");
    v["variety"] = json!("regular");
    v["disclosed_qty"] = json!("5");
    let req: OrdersRequest = serde_json::from_value(v.clone()).unwrap();
    let back = serde_json::to_value(&req).unwrap();
    assert_eq!(back["side"], "sell");
    assert_eq!(back["order_type"], "stop_limit");
    assert_eq!(back["tif"], "ioc");
    assert_eq!(back["trigger_price"], "99.5");
    assert_eq!(back["variety"], "regular");
    assert_eq!(serde_json::from_value::<OrdersRequest>(back).unwrap(), req);
}

#[test]
fn bad_enum_values_and_unknown_fields_are_rejected() {
    for (k, val) in [("tif", "fok"), ("side", "hold"), ("order_type", "stop")] {
        let mut v = base();
        v[k] = json!(val);
        assert!(
            serde_json::from_value::<OrdersRequest>(v).is_err(),
            "{k}={val}"
        );
    }
    let mut v = base();
    v["bogus"] = json!(1);
    assert!(serde_json::from_value::<OrdersRequest>(v).is_err());
}
