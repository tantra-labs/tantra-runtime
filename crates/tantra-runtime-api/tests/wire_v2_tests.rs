//! Wire v2 basics (tantra-runtime gap 0079, plan 0020).

use tantra_runtime_api::{
    API_VERSION, ApiResponse, ApiVersion, EnvelopeMeta, HttpMethod, ResponseEnvelope,
    write_endpoints,
};

#[test]
fn api_version_is_v2() {
    assert_eq!(API_VERSION, "v2");
    assert_eq!(ApiVersion::default().as_str(), "v2");
}

#[test]
fn patch_method_and_basket_write_path() {
    assert_eq!(HttpMethod::Patch.as_str(), "PATCH");
    assert!(write_endpoints().contains(&"POST /orders/basket".to_owned()));
}

#[test]
fn envelope_meta_is_omitted_when_unset_and_round_trips() {
    let plain = serde_json::to_value(ApiResponse::success(1_u32)).expect("ser");
    assert!(plain.get("meta").is_none());

    let env = ApiResponse::success(1_u32).with_meta(EnvelopeMeta {
        provenance: None,
        next_cursor: Some("abc".to_owned()),
    });
    let text = serde_json::to_string(&env).expect("ser");
    let back: ResponseEnvelope<u32> = serde_json::from_str(&text).expect("de");
    assert_eq!(
        back.meta.and_then(|m| m.next_cursor).as_deref(),
        Some("abc")
    );
}

/// `GET /instruments/{id}` wire stays a string id with decimal strings (tantra-runtime gap 0079).
#[test]
fn instrument_json_is_the_typed_dto_shape() {
    use rust_decimal_macros::dec;
    use tantra_runtime_api::wire::{Instrument, InstrumentKind};
    let id = tantra_core::InstrumentId::try_new(tantra_core::Exchange::Nse, "INFY").expect("id");
    let inst = Instrument::new(
        id,
        InstrumentKind::Equity,
        tantra_core::Currency::Inr,
        dec!(1),
        dec!(0.05),
    );
    let got = tantra_runtime_api::instrument_json(&inst);
    assert_eq!(
        got,
        serde_json::json!({
            "id": "NSE:INFY",
            "kind": "equity",
            "currency": "INR",
            "lot_size": "1",
            "tick_size": "0.05",
        })
    );
    let dto: tantra_runtime_api::InstrumentDto = serde_json::from_value(got.clone()).expect("dto");
    assert_eq!(serde_json::to_value(dto).expect("value"), got);
}
