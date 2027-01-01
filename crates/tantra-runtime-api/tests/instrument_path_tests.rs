//! `parse_instrument_id` accepts canonical `EXCHANGE:SYMBOL` and legacy `SYMBOL.EXCHANGE`
//! (tantra-runtime gap 0079, plan 0020).

use tantra_runtime_api::market::parse_instrument_id;

#[test]
fn canonical_and_legacy_forms_parse_to_the_same_id() {
    let canonical = parse_instrument_id("NSE:RELIANCE").unwrap();
    let legacy = parse_instrument_id("RELIANCE.NSE").unwrap();
    assert_eq!(canonical, legacy);
    assert_eq!(canonical.to_string(), "NSE:RELIANCE");
}

#[test]
fn symbols_with_special_characters_parse() {
    let id = parse_instrument_id("BSE:M&M").unwrap();
    assert_eq!(id.to_string(), "BSE:M&M");
}

#[test]
fn malformed_ids_are_rejected_with_the_typed_reason() {
    for bad in ["FOO:INFY", ":INFY", "NSE:", "INFY"] {
        let err = parse_instrument_id(bad).unwrap_err();
        let reason = err
            .context
            .as_ref()
            .and_then(|c| c["reason"].as_str())
            .map(str::to_owned);
        assert_eq!(reason.as_deref(), Some("invalid_instrument_id"), "{bad}");
    }
}
