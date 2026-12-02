use chrono::NaiveDate;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{Exchange, InstrumentId};
use tantra_runtime_api::{
    LegValueProvenance, OptionChainRowDto, OptionLegSnapshotDto, OptionsChainQuery,
    build_tuesday_expiry_schedule, compute_atm_strike, compute_max_pain_strike, compute_pcr,
    format_contract_symbol, iv_regime_label, resolve_underlying_symbol, strike_step_for,
};

fn leg(oi: Option<Decimal>, contract_symbol: &str) -> OptionLegSnapshotDto {
    OptionLegSnapshotDto {
        contract_symbol: contract_symbol.to_string(),
        ltp: dec!(100),
        ltp_source: LegValueProvenance::Modelled,
        ltp_change_pct: None,
        bid: None,
        ask: None,
        oi,
        oi_change_pct: None,
        volume: None,
        iv_pct: dec!(14.00),
        iv_source: LegValueProvenance::Modelled,
        delta: Some(dec!(0.50)),
        gamma: Some(dec!(0.001)),
        theta: Some(dec!(-10.0)),
        vega: Some(dec!(12.0)),
        live_quoted: false,
    }
}

fn row(strike: Decimal, call_oi: Option<Decimal>, put_oi: Option<Decimal>) -> OptionChainRowDto {
    OptionChainRowDto {
        strike,
        is_atm: false,
        call_itm: false,
        put_itm: false,
        call: leg(call_oi, &format!("NFO:NIFTY24NOV{strike}CE")),
        put: leg(put_oi, &format!("NFO:NIFTY24NOV{strike}PE")),
    }
}

#[test]
fn resolves_common_underlying_aliases_to_canonical_id_and_fno_root() {
    assert_eq!(
        resolve_underlying_symbol("NSE:NIFTY50-INDEX").unwrap(),
        (
            InstrumentId::try_new(Exchange::Nse, "NIFTY50-INDEX").unwrap(),
            "NIFTY".to_string()
        )
    );
    assert_eq!(
        resolve_underlying_symbol("NIFTY").unwrap(),
        (
            InstrumentId::try_new(Exchange::Nse, "NIFTY50-INDEX").unwrap(),
            "NIFTY".to_string()
        )
    );
    assert_eq!(
        resolve_underlying_symbol("RELIANCE.NSE").unwrap(),
        (
            InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
            "RELIANCE".to_string()
        )
    );
    assert_eq!(
        resolve_underlying_symbol("banknifty").unwrap(),
        (
            InstrumentId::try_new(Exchange::Nse, "BANKNIFTY-INDEX").unwrap(),
            "BANKNIFTY".to_string()
        )
    );
}

#[test]
fn validates_query_fields_without_clock_or_io() {
    let missing = OptionsChainQuery::default().resolve().unwrap_err();
    assert_eq!(
        missing.context.as_ref().unwrap()["reason"],
        serde_json::json!("missing_symbol")
    );

    let bad_expiry = OptionsChainQuery {
        symbol: Some("NSE:NIFTY50-INDEX".to_string()),
        expiry: Some("24-11-2026".to_string()),
        as_of: None,
    }
    .resolve()
    .unwrap_err();
    assert_eq!(
        bad_expiry.context.as_ref().unwrap()["reason"],
        serde_json::json!("invalid_expiry")
    );

    let ok = OptionsChainQuery {
        symbol: Some("NSE:NIFTY50-INDEX".to_string()),
        expiry: Some("2026-11-24".to_string()),
        as_of: Some("2026-11-22".to_string()),
    }
    .resolve()
    .unwrap();
    assert_eq!(
        ok.expiry,
        Some(NaiveDate::from_ymd_opt(2026, 11, 24).unwrap())
    );
    assert_eq!(
        ok.as_of,
        Some(NaiveDate::from_ymd_opt(2026, 11, 22).unwrap())
    );
}

#[test]
fn builds_deterministic_tuesday_expiry_schedule_matching_ui() {
    let as_of = NaiveDate::from_ymd_opt(2026, 11, 22).unwrap();
    let schedule = build_tuesday_expiry_schedule(as_of);
    assert_eq!(schedule.len(), 6);
    assert_eq!(schedule[0].expiry, "2026-11-24");
    assert_eq!(schedule[0].short_label, "24 Nov");
    assert!(!schedule[0].is_weekly); // last Tuesday of Nov
    assert_eq!(schedule[0].dte, 2);

    assert_eq!(schedule[1].expiry, "2026-12-01");
    assert!(schedule[1].is_weekly);
    assert_eq!(schedule[1].dte, 9);
}

#[test]
fn computes_pcr_atm_max_pain_and_contract_symbols() {
    let rows = vec![
        row(dec!(25700), Some(dec!(1000)), Some(dec!(9000))),
        row(dec!(25800), Some(dec!(5000)), Some(dec!(5000))),
        row(dec!(25900), Some(dec!(9000)), Some(dec!(1000))),
    ];
    assert_eq!(compute_atm_strike(&rows, dec!(25812)), dec!(25800));
    // (9000+5000+1000) / (1000+5000+9000) = 1.00
    assert_eq!(compute_pcr(&rows), Some(dec!(1.00)));
    // Settle at 25700 -> calls payout = 0, puts payout = (25800-25700)*5000 + (25900-25700)*1000 = 700_000
    // Settle at 25800 -> calls payout = 100*1000 = 100_000, puts payout = 100*1000 = 100_000 => total 200_000 (minimum)
    // Settle at 25900 -> calls payout = 200*1000 + 100*5000 = 700_000
    assert_eq!(compute_max_pain_strike(&rows), Some(dec!(25800)));

    let exp = NaiveDate::from_ymd_opt(2026, 11, 24).unwrap();
    assert_eq!(
        format_contract_symbol("NIFTY", exp, dec!(25800), true),
        "NFO:NIFTY24NOV25800CE"
    );
    assert_eq!(strike_step_for("NIFTY", dec!(25800)), dec!(50));
    assert_eq!(strike_step_for("BANKNIFTY", dec!(53420)), dec!(100));
    assert_eq!(iv_regime_label(dec!(50)), "High");
    assert_eq!(iv_regime_label(dec!(30)), "Mid");
    assert_eq!(iv_regime_label(dec!(15)), "Low");
}

#[test]
fn pcr_and_max_pain_are_none_when_no_leg_has_oi() {
    let rows = vec![row(dec!(25700), None, None), row(dec!(25800), None, None)];
    assert_eq!(compute_pcr(&rows), None);
    assert_eq!(compute_max_pain_strike(&rows), None);
    assert_eq!(compute_pcr(&[]), None);
    assert_eq!(compute_max_pain_strike(&[]), None);
}

#[test]
fn pcr_and_max_pain_exclude_rows_with_a_missing_leg() {
    let rows = vec![
        row(dec!(25700), Some(dec!(1000)), None),
        row(dec!(25800), None, Some(dec!(500))),
        row(dec!(25900), Some(dec!(1000)), Some(dec!(500))),
        row(dec!(26000), Some(dec!(1000)), Some(dec!(1500))),
    ];
    // Only 25900 and 26000 are complete: puts 2000 / calls 2000.
    assert_eq!(compute_pcr(&rows), Some(dec!(1.00)));
    // Settle 25900: puts payout (26000-25900)*1500 = 150_000; settle 26000: calls payout 100*1000.
    assert_eq!(compute_max_pain_strike(&rows), Some(dec!(26000)));
}

#[test]
fn pcr_and_max_pain_are_none_when_every_row_has_a_missing_leg() {
    let rows = vec![
        row(dec!(25700), Some(dec!(1000)), None),
        row(dec!(25800), None, Some(dec!(500))),
    ];
    assert_eq!(compute_pcr(&rows), None);
    assert_eq!(compute_max_pain_strike(&rows), None);
}

#[test]
fn unavailable_leg_serializes_null_oi_and_modelled_provenance() {
    let json = serde_json::to_value(leg(None, "NFO:NIFTY24NOV25800CE")).unwrap();
    assert!(json["oi"].is_null());
    assert!(json["oi_change_pct"].is_null());
    assert!(json["volume"].is_null());
    assert!(json["ltp_change_pct"].is_null());
    assert_eq!(json["iv_source"], "modelled");
    assert_eq!(json["ltp_source"], "modelled");
    let back: OptionLegSnapshotDto = serde_json::from_value(json).unwrap();
    assert_eq!(back.oi, None);
}
