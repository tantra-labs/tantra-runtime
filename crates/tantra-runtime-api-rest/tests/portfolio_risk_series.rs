//! Pure time-series risk math (`tantra-runtime/docs/gaps/0050`).

use std::collections::BTreeMap;

use chrono::NaiveDate;
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{Exchange, InstrumentId};
use tantra_runtime_api::RiskRangeDto;
use tantra_runtime_api_rest::{
    MAX_RISK_HOLDINGS, RiskSeriesInput, annualized_return, compute_time_series_risk,
    sample_covariance,
};

type Closes = BTreeMap<NaiveDate, Decimal>;

fn id(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

fn series(values: &[Decimal]) -> Closes {
    values
        .iter()
        .enumerate()
        .map(|(i, v)| {
            (
                NaiveDate::from_ymd_opt(2024, 1, 1).unwrap() + chrono::Days::new(i as u64),
                *v,
            )
        })
        .collect()
}

fn as_of() -> NaiveDate {
    NaiveDate::from_ymd_opt(2024, 1, 31).unwrap()
}

fn input<'a>(
    weights: &'a BTreeMap<InstrumentId, Decimal>,
    closes: &'a BTreeMap<InstrumentId, Closes>,
    benchmark: Option<(InstrumentId, &'a Closes)>,
) -> RiskSeriesInput<'a> {
    RiskSeriesInput {
        range: RiskRangeDto::Y1,
        as_of: as_of(),
        signed_weights: weights,
        closes,
        pre_excluded: Vec::new(),
        benchmark_requested: "NSE:NIFTYBEES".into(),
        benchmark_missing_reason: benchmark
            .is_none()
            .then(|| "benchmark_no_bars: no bars for NSE:NIFTYBEES".to_string()),
        benchmark,
    }
}

fn two_assets() -> (
    BTreeMap<InstrumentId, Closes>,
    BTreeMap<InstrumentId, Decimal>,
) {
    let mut closes = BTreeMap::new();
    closes.insert(
        id("A"),
        series(&[
            dec!(100),
            dec!(102),
            dec!(101),
            dec!(105),
            dec!(104),
            dec!(108),
        ]),
    );
    closes.insert(
        id("B"),
        series(&[dec!(50), dec!(49), dec!(51), dec!(50), dec!(53), dec!(52)]),
    );
    let weights = BTreeMap::from([(id("A"), dec!(0.5)), (id("B"), dec!(0.5))]);
    (closes, weights)
}

#[test]
fn two_assets_available_with_euler_and_correlations() {
    let (closes, weights) = two_assets();
    let dto = compute_time_series_risk(&input(&weights, &closes, None));
    assert!(dto.available);
    assert_eq!(dto.observation_days, 6);
    let total: Decimal = dto
        .attribution
        .iter()
        .map(|a| a.risk_share.expect("risk share"))
        .sum();
    assert_eq!(total.round_dp(12), Decimal::ONE);
    let corr = dto.correlations.expect("correlations");
    assert_eq!(corr.symbols.len(), 2);
    assert_eq!(corr.values[0][0], Some(Decimal::ONE));
    assert_eq!(corr.values[1][1], Some(Decimal::ONE));
    assert_eq!(corr.values[0][1], corr.values[1][0]);
    assert!(corr.values[0][1].is_some());
}

#[test]
fn sample_covariance_matches_hand_computation() {
    let returns = BTreeMap::from([
        (id("A"), vec![dec!(0.01), dec!(0.02), dec!(0.03)]),
        (id("B"), vec![dec!(0.03), dec!(0.02), dec!(0.01)]),
    ]);
    let cov = sample_covariance(&returns).unwrap();
    assert_eq!(cov[&id("A")][&id("A")], dec!(0.0001));
    assert_eq!(cov[&id("B")][&id("B")], dec!(0.0001));
    assert_eq!(cov[&id("A")][&id("B")], dec!(-0.0001));
    assert_eq!(cov[&id("B")][&id("A")], dec!(-0.0001));
    let ragged = BTreeMap::from([
        (id("A"), vec![dec!(0.01), dec!(0.02)]),
        (id("B"), vec![dec!(0.01)]),
    ]);
    assert!(sample_covariance(&ragged).is_none());
    let one = BTreeMap::from([(id("A"), vec![dec!(0.01)])]);
    assert!(sample_covariance(&one).is_none());
}

#[test]
fn annualized_return_matches_and_guards() {
    let r = annualized_return(dec!(100), dec!(121), 504).unwrap();
    assert_eq!(r.round_dp(10), dec!(0.1));
    assert!(annualized_return(Decimal::ZERO, dec!(1), 5).is_none());
    assert!(annualized_return(dec!(-1), dec!(1), 5).is_none());
    assert!(annualized_return(dec!(1), dec!(1), 0).is_none());
}

#[test]
fn too_little_history_is_unavailable_without_zeros() {
    let closes = BTreeMap::from([(id("A"), series(&[dec!(100), dec!(101)]))]);
    let weights = BTreeMap::from([(id("A"), dec!(1))]);
    let dto = compute_time_series_risk(&input(&weights, &closes, None));
    assert!(!dto.available);
    let reason = dto.unavailable_reason.unwrap();
    assert!(
        reason.starts_with("insufficient_history") || reason.starts_with("no_common_dates"),
        "{reason}"
    );
    assert!(dto.annual_return.is_none() && dto.volatility.is_none() && dto.sharpe_ratio.is_none());
    assert!(dto.max_drawdown.is_none() && dto.best_day.is_none() && dto.beta.is_none());
    assert!(dto.attribution.is_empty() && dto.correlations.is_none());
    assert_eq!(dto.excluded_instruments.len(), 1);
}

#[test]
fn constant_series_has_no_sharpe_and_a_note() {
    let closes = BTreeMap::from([(id("A"), series(&[dec!(100); 5]))]);
    let weights = BTreeMap::from([(id("A"), dec!(1))]);
    let dto = compute_time_series_risk(&input(&weights, &closes, None));
    assert!(dto.available);
    assert!(dto.sharpe_ratio.is_none());
    assert!(
        dto.metric_notes
            .iter()
            .any(|n| n.metric == "sharpe_ratio" && n.reason.starts_with("constant_series"))
    );
}

#[test]
fn short_positions_keep_signed_weights() {
    let (closes, _) = two_assets();
    let weights = BTreeMap::from([(id("A"), dec!(1)), (id("B"), dec!(-1))]);
    let dto = compute_time_series_risk(&input(&weights, &closes, None));
    assert!(dto.available);
    let a = dto
        .attribution
        .iter()
        .find(|x| x.instrument == id("A"))
        .unwrap();
    let b = dto
        .attribution
        .iter()
        .find(|x| x.instrument == id("B"))
        .unwrap();
    assert_eq!(a.weight, dec!(0.5));
    assert_eq!(b.weight, dec!(-0.5));
    let shares: Vec<Option<Decimal>> = dto.attribution.iter().map(|x| x.risk_share).collect();
    if shares.iter().all(Option::is_some) {
        let total: Decimal = shares.into_iter().flatten().sum();
        assert_eq!(total.round_dp(12), Decimal::ONE);
    } else {
        assert!(dto.attribution.iter().all(|x| {
            x.unavailable_reason
                .as_deref()
                .unwrap_or("")
                .contains("singular_covariance")
        }));
    }
}

#[test]
fn benchmark_absent_and_present() {
    let (closes, weights) = two_assets();
    let absent = compute_time_series_risk(&input(&weights, &closes, None));
    assert!(!absent.benchmark_available);
    assert!(
        absent.beta.is_none() && absent.tracking_error.is_none() && absent.excess_return.is_none()
    );
    assert_eq!(
        absent.benchmark_metrics_unavailable_reason,
        "benchmark_no_bars: no bars for NSE:NIFTYBEES"
    );

    let bench = series(&[
        dec!(200),
        dec!(202),
        dec!(203),
        dec!(207),
        dec!(205),
        dec!(210),
    ]);
    let present =
        compute_time_series_risk(&input(&weights, &closes, Some((id("NIFTYBEES"), &bench))));
    assert!(present.benchmark_available);
    assert!(present.beta.is_some());
    assert!(present.tracking_error.is_some());
    assert!(present.excess_return.is_some());
    assert_eq!(present.benchmark, Some(id("NIFTYBEES")));
    assert_eq!(
        present.benchmark_metrics_unavailable_reason,
        "Measured against NSE:NIFTYBEES across 6 overlapping daily closes."
    );
}

#[test]
fn too_many_holdings_is_unavailable() {
    let weights: BTreeMap<InstrumentId, Decimal> = (0..=MAX_RISK_HOLDINGS)
        .map(|i| (id(&format!("S{i}")), dec!(1)))
        .collect();
    let closes = BTreeMap::new();
    let dto = compute_time_series_risk(&input(&weights, &closes, None));
    assert!(!dto.available);
    assert!(
        dto.unavailable_reason
            .unwrap()
            .starts_with("too_many_holdings")
    );
}

#[test]
fn json_shape() {
    let (closes, weights) = two_assets();
    let dto = compute_time_series_risk(&input(&weights, &closes, None));
    let v = serde_json::to_value(&dto).unwrap();
    assert_eq!(v["range"], "1Y");
    assert!(v["volatility"].is_string());
    assert!(v["beta"].is_null());
    assert!(v.as_object().unwrap().contains_key("tracking_error"));
}
