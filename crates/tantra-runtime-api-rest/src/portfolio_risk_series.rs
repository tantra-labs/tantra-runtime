//! Pure time-series portfolio risk math (`tantra-runtime/docs/gaps/0050`).
//!
//! No I/O, no clock, no floats: the caller loads daily closes and passes them in. The portfolio is
//! held at constant current signed weights, rebalanced daily, so
//! `r_p,t = sum_i w_i * r_i,t` and the Euler risk shares are consistent with that return series.

use std::collections::{BTreeMap, BTreeSet};

use chrono::NaiveDate;
use rust_decimal::Decimal;
use rust_decimal::MathematicalOps;
use tantra_core::{
    InstrumentId, QuantError, QuantSeries, beta, correlation, historical_cvar, historical_var,
    max_drawdown, realized_volatility, sharpe_ratio, simple_returns, tracking_error,
};
use tantra_ledger::allocation::{Covariance, euler_risk_shares};
use tantra_runtime_api::{
    CorrelationMatrixDto, ExcludedInstrumentDto, HoldingRiskAttributionDto, MetricUnavailableDto,
    RiskRangeDto, TimeSeriesRiskDto,
};

/// Most holdings the time-series block is computed for.
pub const MAX_RISK_HOLDINGS: usize = 100;

const PERIODS_PER_YEAR: u32 = 252;

/// Inputs of [`compute_time_series_risk`].
pub struct RiskSeriesInput<'a> {
    /// Requested window.
    pub range: RiskRangeDto,
    /// Last date of the window.
    pub as_of: NaiveDate,
    /// Signed current weights (sign = long/short), any scale; renormalized over included
    /// instruments.
    pub signed_weights: &'a BTreeMap<InstrumentId, Decimal>,
    /// Daily closes per instrument keyed by IST date (instruments with no bars are absent).
    pub closes: &'a BTreeMap<InstrumentId, BTreeMap<NaiveDate, Decimal>>,
    /// Instruments excluded before the math (e.g. `no_daily_bars`), passed through to the DTO.
    pub pre_excluded: Vec<ExcludedInstrumentDto>,
    /// Benchmark as requested (display text).
    pub benchmark_requested: String,
    /// Resolved benchmark and its closes; `None` when unresolvable or without bars.
    pub benchmark: Option<(InstrumentId, &'a BTreeMap<NaiveDate, Decimal>)>,
    /// Reason set by the caller when `benchmark` is `None`.
    pub benchmark_missing_reason: Option<String>,
}

fn range_label(range: RiskRangeDto) -> &'static str {
    match range {
        RiskRangeDto::M3 => "3M",
        RiskRangeDto::M6 => "6M",
        RiskRangeDto::Y1 => "1Y",
        RiskRangeDto::Y2 => "2Y",
        RiskRangeDto::Y3 => "3Y",
        RiskRangeDto::Y5 => "5Y",
    }
}

fn quant_reason(err: &QuantError) -> String {
    match err {
        QuantError::DivisionByZero => "constant_series: zero variance or zero base value".into(),
        QuantError::InsufficientData { needed, got } => {
            format!("insufficient_history: needed {needed} observations, got {got}")
        }
        QuantError::WindowLargerThanSeries { window, len } => {
            format!("insufficient_history: window {window} exceeds series length {len}")
        }
        QuantError::InvalidArgument(msg) => format!("insufficient_history: {msg}"),
    }
}

fn metric(
    notes: &mut Vec<MetricUnavailableDto>,
    name: &str,
    result: Result<Decimal, QuantError>,
) -> Option<Decimal> {
    match result {
        Ok(v) => Some(v),
        Err(e) => {
            notes.push(MetricUnavailableDto {
                metric: name.to_string(),
                reason: quant_reason(&e),
            });
            None
        }
    }
}

/// `(last/first)^(252/periods) - 1`; `None` when a close is non-positive or `periods == 0`.
#[must_use]
pub fn annualized_return(first: Decimal, last: Decimal, periods: usize) -> Option<Decimal> {
    if first <= Decimal::ZERO || last <= Decimal::ZERO || periods == 0 {
        return None;
    }
    let ratio = last.checked_div(first)?;
    let exponent = Decimal::from(PERIODS_PER_YEAR).checked_div(Decimal::from(periods))?;
    Some(ratio.checked_powd(exponent)? - Decimal::ONE)
}

/// Sample (n-1) covariance of aligned return series; `None` when fewer than two observations
/// or the series are ragged.
#[must_use]
pub fn sample_covariance(returns: &BTreeMap<InstrumentId, Vec<Decimal>>) -> Option<Covariance> {
    let n = returns.values().next()?.len();
    if n < 2 || returns.values().any(|v| v.len() != n) {
        return None;
    }
    let count = Decimal::from(n);
    let denom = Decimal::from(n - 1);
    let means: BTreeMap<&InstrumentId, Decimal> = returns
        .iter()
        .map(|(id, v)| (id, v.iter().copied().sum::<Decimal>() / count))
        .collect();
    let mut cov = Covariance::new();
    for (a, ra) in returns {
        let ma = means.get(a).copied()?;
        let mut row = BTreeMap::new();
        for (b, rb) in returns {
            let mb = means.get(b).copied()?;
            let sum: Decimal = ra.iter().zip(rb).map(|(x, y)| (*x - ma) * (*y - mb)).sum();
            row.insert(b.clone(), sum / denom);
        }
        cov.insert(a.clone(), row);
    }
    Some(cov)
}

fn series(values: Vec<Decimal>) -> QuantSeries {
    QuantSeries::new(values)
}

fn aligned(map: &BTreeMap<NaiveDate, Decimal>, dates: &[NaiveDate]) -> Option<Vec<Decimal>> {
    dates.iter().map(|d| map.get(d).copied()).collect()
}

fn equity_curve(portfolio_returns: &[Decimal]) -> Vec<Decimal> {
    let mut equity = Vec::with_capacity(portfolio_returns.len() + 1);
    let mut value = Decimal::ONE;
    equity.push(value);
    for r in portfolio_returns {
        value *= Decimal::ONE + *r;
        equity.push(value);
    }
    equity
}

fn weighted_returns(
    weights: &BTreeMap<InstrumentId, Decimal>,
    returns: &BTreeMap<InstrumentId, Vec<Decimal>>,
    len: usize,
) -> Vec<Decimal> {
    (0..len)
        .map(|t| {
            weights
                .iter()
                .map(|(id, w)| {
                    *w * returns
                        .get(id)
                        .and_then(|r| r.get(t))
                        .copied()
                        .unwrap_or_default()
                })
                .sum()
        })
        .collect()
}

fn unavailable(
    input: &RiskSeriesInput<'_>,
    excluded: Vec<ExcludedInstrumentDto>,
    observation_days: usize,
    reason: String,
) -> TimeSeriesRiskDto {
    let benchmark_reason = input
        .benchmark_missing_reason
        .clone()
        .unwrap_or_else(|| "Not measured: portfolio window unavailable.".to_string());
    TimeSeriesRiskDto {
        range: input.range,
        as_of: input.as_of,
        observation_days: u32::try_from(observation_days).unwrap_or(u32::MAX),
        available: false,
        unavailable_reason: Some(reason),
        annual_return: None,
        sharpe_ratio: None,
        volatility: None,
        max_drawdown: None,
        value_at_risk_95: None,
        conditional_value_at_risk_95: None,
        beta: None,
        tracking_error: None,
        excess_return: None,
        best_day: None,
        worst_day: None,
        benchmark: None,
        benchmark_requested: input.benchmark_requested.clone(),
        benchmark_available: false,
        benchmark_metrics_unavailable_reason: benchmark_reason,
        metric_notes: Vec::new(),
        attribution: Vec::new(),
        correlations: None,
        excluded_instruments: excluded,
    }
}

/// Computes the time-series risk block. Never emits a zero stand-in for missing data.
#[must_use]
pub fn compute_time_series_risk(input: &RiskSeriesInput<'_>) -> TimeSeriesRiskDto {
    let mut excluded = input.pre_excluded.clone();
    if input.signed_weights.is_empty() {
        return unavailable(
            input,
            excluded,
            0,
            "no_holdings: the portfolio holds no instruments".into(),
        );
    }
    if input.signed_weights.len() > MAX_RISK_HOLDINGS {
        return unavailable(
            input,
            excluded,
            0,
            format!(
                "too_many_holdings: {} holdings exceed the {MAX_RISK_HOLDINGS} limit",
                input.signed_weights.len()
            ),
        );
    }

    // (b) per-instrument history check.
    let mut included: BTreeMap<&InstrumentId, &BTreeMap<NaiveDate, Decimal>> = BTreeMap::new();
    for id in input.signed_weights.keys() {
        match input.closes.get(id) {
            Some(c) if c.len() >= 3 => {
                included.insert(id, c);
            }
            Some(c) => excluded.push(ExcludedInstrumentDto {
                instrument: id.clone(),
                reason: format!("insufficient_history: {} daily closes, need 3", c.len()),
            }),
            None => {
                if !excluded.iter().any(|e| &e.instrument == id) {
                    excluded.push(ExcludedInstrumentDto {
                        instrument: id.clone(),
                        reason: "no_daily_bars: no daily bars in the window".into(),
                    });
                }
            }
        }
    }
    if included.is_empty() {
        return unavailable(
            input,
            excluded,
            0,
            "insufficient_history: no holding has at least 3 daily closes".into(),
        );
    }

    // (c) common dates.
    let mut common: Option<BTreeSet<NaiveDate>> = None;
    for closes in included.values() {
        let dates: BTreeSet<NaiveDate> = closes.keys().copied().collect();
        common = Some(match common {
            None => dates,
            Some(c) => c.intersection(&dates).copied().collect(),
        });
    }
    let all_common: Vec<NaiveDate> = common.unwrap_or_default().into_iter().collect();
    let keep = input.range.trading_days();
    let dates: Vec<NaiveDate> = all_common[all_common.len().saturating_sub(keep)..].to_vec();
    if dates.len() < 3 {
        let code = if dates.is_empty() {
            "no_common_dates"
        } else {
            "insufficient_history"
        };
        return unavailable(
            input,
            excluded,
            dates.len(),
            format!(
                "{code}: {} common daily closes across the holdings, need 3",
                dates.len()
            ),
        );
    }

    // (d) per-instrument returns.
    let mut inst_closes: BTreeMap<InstrumentId, Vec<Decimal>> = BTreeMap::new();
    let mut inst_returns: BTreeMap<InstrumentId, Vec<Decimal>> = BTreeMap::new();
    for (id, map) in &included {
        let Some(values) = aligned(map, &dates) else {
            continue;
        };
        match simple_returns(&series(values.clone())) {
            Ok(r) => {
                inst_closes.insert((*id).clone(), values);
                inst_returns.insert((*id).clone(), r.into_inner());
            }
            Err(_) => excluded.push(ExcludedInstrumentDto {
                instrument: (*id).clone(),
                reason: "invalid_price: a zero close makes returns undefined".into(),
            }),
        }
    }
    if inst_returns.is_empty() {
        return unavailable(
            input,
            excluded,
            dates.len(),
            "insufficient_history: no holding has valid daily returns".into(),
        );
    }

    // (e) renormalize signed weights.
    let abs_sum: Decimal = inst_returns
        .keys()
        .filter_map(|id| input.signed_weights.get(id))
        .map(|w| w.abs())
        .sum();
    if abs_sum <= Decimal::ZERO {
        return unavailable(
            input,
            excluded,
            dates.len(),
            "no_holdings: included holdings carry zero weight".into(),
        );
    }
    let weights: BTreeMap<InstrumentId, Decimal> = inst_returns
        .keys()
        .map(|id| {
            let w = input.signed_weights.get(id).copied().unwrap_or_default();
            (id.clone(), w / abs_sum)
        })
        .collect();

    // (f) portfolio returns and equity.
    let n_ret = dates.len() - 1;
    let r_p = weighted_returns(&weights, &inst_returns, n_ret);
    let equity = equity_curve(&r_p);
    let r_p_series = series(r_p.clone());
    let annualization = Decimal::from(PERIODS_PER_YEAR);

    // (g) headline metrics.
    let mut notes = Vec::new();
    let annual_return = match (equity.first(), equity.last()) {
        (Some(f), Some(l)) => annualized_return(*f, *l, r_p.len()),
        _ => None,
    };
    if annual_return.is_none() {
        notes.push(MetricUnavailableDto {
            metric: "annual_return".into(),
            reason: "invalid_price: portfolio equity is not positive".into(),
        });
    }
    let sharpe = metric(
        &mut notes,
        "sharpe_ratio",
        sharpe_ratio(&r_p_series, Decimal::ZERO, annualization),
    );
    let volatility = metric(
        &mut notes,
        "volatility",
        realized_volatility(&r_p_series, annualization),
    );
    let drawdown = metric(
        &mut notes,
        "max_drawdown",
        max_drawdown(&series(equity.clone())),
    );
    let confidence = Decimal::new(95, 2);
    let var95 = metric(
        &mut notes,
        "value_at_risk_95",
        historical_var(&r_p_series, confidence),
    );
    let cvar95 = metric(
        &mut notes,
        "conditional_value_at_risk_95",
        historical_cvar(&r_p_series, confidence),
    );
    let best_day = r_p.iter().copied().max();
    let worst_day = r_p.iter().copied().min();

    // (j) benchmark over the overlap with the window.
    let mut bench_beta = None;
    let mut bench_te = None;
    let mut bench_excess = None;
    let mut bench_id = None;
    let mut bench_available = false;
    let mut bench_reason = input.benchmark_missing_reason.clone().unwrap_or_else(|| {
        format!(
            "benchmark_unresolvable: no benchmark for {}.",
            input.benchmark_requested
        )
    });
    let mut overlap_data: Option<(Vec<Decimal>, Vec<NaiveDate>)> = None;
    if let Some((id, bench_closes)) = &input.benchmark {
        let overlap: Vec<NaiveDate> = dates
            .iter()
            .copied()
            .filter(|d| bench_closes.contains_key(d))
            .collect();
        let bench_values = aligned(bench_closes, &overlap);
        let bench_returns = bench_values
            .as_ref()
            .filter(|_| overlap.len() >= 3)
            .and_then(|v| simple_returns(&series(v.clone())).ok());
        match (bench_values, bench_returns) {
            (Some(values), Some(b_ret)) => {
                let mut ov_returns = BTreeMap::new();
                for (iid, c) in &inst_closes {
                    let Some(v) = aligned(
                        &dates.iter().copied().zip(c.iter().copied()).collect(),
                        &overlap,
                    ) else {
                        continue;
                    };
                    if let Ok(r) = simple_returns(&series(v)) {
                        ov_returns.insert(iid.clone(), r.into_inner());
                    }
                }
                let rp_ov = weighted_returns(&weights, &ov_returns, b_ret.len());
                let rp_ov_series = series(rp_ov.clone());
                bench_beta = metric(&mut notes, "beta", beta(&rp_ov_series, &b_ret));
                bench_te = metric(
                    &mut notes,
                    "tracking_error",
                    tracking_error(&rp_ov_series, &b_ret, annualization),
                );
                let eq_ov = equity_curve(&rp_ov);
                let port_ann = match (eq_ov.first(), eq_ov.last()) {
                    (Some(f), Some(l)) => annualized_return(*f, *l, rp_ov.len()),
                    _ => None,
                };
                let bench_ann = match (values.first(), values.last()) {
                    (Some(f), Some(l)) => annualized_return(*f, *l, values.len() - 1),
                    _ => None,
                };
                bench_excess = match (port_ann, bench_ann) {
                    (Some(p), Some(b)) => Some(p - b),
                    _ => {
                        notes.push(MetricUnavailableDto {
                            metric: "excess_return".into(),
                            reason: "invalid_price: annualized return undefined".into(),
                        });
                        None
                    }
                };
                bench_available = true;
                bench_id = Some(id.clone());
                bench_reason = format!(
                    "Measured against {} across {} overlapping daily closes.",
                    input.benchmark_requested,
                    overlap.len()
                );
                overlap_data = Some((values, overlap));
            }
            _ => {
                bench_reason = format!(
                    "benchmark_no_bars: No daily bars for {} in the {} window.",
                    input.benchmark_requested,
                    range_label(input.range)
                );
            }
        }
    }

    // (h) attribution.
    let cov = sample_covariance(&inst_returns);
    let shares = match &cov {
        Some(c) => euler_risk_shares(&weights, c).ok(),
        None => None,
    };
    let bench_returns_overlap = overlap_data.as_ref().and_then(|(v, o)| {
        simple_returns(&series(v.clone()))
            .ok()
            .map(|r| (r, o.clone()))
    });
    let mut attribution: Vec<HoldingRiskAttributionDto> = Vec::new();
    for (id, w) in &weights {
        let (Some(closes), Some(rets)) = (inst_closes.get(id), inst_returns.get(id)) else {
            continue;
        };
        let mut reasons = Vec::new();
        let vol = realized_volatility(&series(rets.clone()), annualization)
            .map_err(|e| reasons.push(quant_reason(&e)))
            .ok();
        let dd = max_drawdown(&series(closes.clone()))
            .map_err(|e| reasons.push(quant_reason(&e)))
            .ok();
        let ann = match (closes.first(), closes.last()) {
            (Some(f), Some(l)) => annualized_return(*f, *l, closes.len() - 1),
            _ => None,
        };
        let share = shares.as_ref().and_then(|s| s.get(id).copied());
        if share.is_none() {
            reasons.push("singular_covariance: portfolio variance is not positive".to_string());
        }
        let inst_beta = match &bench_returns_overlap {
            Some((b_ret, overlap)) => {
                let by_date: BTreeMap<NaiveDate, Decimal> =
                    dates.iter().copied().zip(closes.iter().copied()).collect();
                aligned(&by_date, overlap)
                    .and_then(|v| simple_returns(&series(v)).ok())
                    .and_then(|r| beta(&r, b_ret).ok())
            }
            None => {
                reasons.push(bench_reason.clone());
                None
            }
        };
        attribution.push(HoldingRiskAttributionDto {
            instrument: id.clone(),
            weight: *w,
            risk_share: share,
            volatility: vol,
            max_drawdown: dd,
            beta: inst_beta,
            annual_return: ann,
            unavailable_reason: if reasons.is_empty() {
                None
            } else {
                Some(reasons.join("; "))
            },
        });
    }
    attribution.sort_by(|a, b| {
        b.weight
            .abs()
            .cmp(&a.weight.abs())
            .then_with(|| a.instrument.cmp(&b.instrument))
    });

    // (i) correlations.
    let correlations = if inst_returns.len() >= 2 {
        let symbols: Vec<InstrumentId> = inst_returns.keys().cloned().collect();
        let values = symbols
            .iter()
            .map(|a| {
                symbols
                    .iter()
                    .map(|b| {
                        if a == b {
                            return Some(Decimal::ONE);
                        }
                        let ra = series(inst_returns.get(a).cloned().unwrap_or_default());
                        let rb = series(inst_returns.get(b).cloned().unwrap_or_default());
                        correlation(&ra, &rb).ok()
                    })
                    .collect()
            })
            .collect();
        Some(CorrelationMatrixDto { symbols, values })
    } else {
        None
    };

    TimeSeriesRiskDto {
        range: input.range,
        as_of: input.as_of,
        observation_days: u32::try_from(dates.len()).unwrap_or(u32::MAX),
        available: true,
        unavailable_reason: None,
        annual_return,
        sharpe_ratio: sharpe,
        volatility,
        max_drawdown: drawdown,
        value_at_risk_95: var95,
        conditional_value_at_risk_95: cvar95,
        beta: bench_beta,
        tracking_error: bench_te,
        excess_return: bench_excess,
        best_day,
        worst_day,
        benchmark: bench_id,
        benchmark_requested: input.benchmark_requested.clone(),
        benchmark_available: bench_available,
        benchmark_metrics_unavailable_reason: bench_reason,
        metric_notes: notes,
        attribution,
        correlations,
        excluded_instruments: excluded,
    }
}
