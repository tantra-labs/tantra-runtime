//! Handler for `GET /api/v2/options/chain` (gap 0016).
//!
//! Serves live multi-expiry option-chain snapshots by joining [`InstrumentChainReader`]
//! (contracts, top-of-book bid/ask quotes, and optional [`OpenInterestStore`] snapshots)
//! with `tantra-market-compute::finance::pricing::BlackScholesModel` for implied volatility & Greeks.
//! When no live contracts exist for an underlying, falls back deterministically to a
//! Black-Scholes strike ladder over the latest spot price with `bid`/`ask` strictly `null`.

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;

use axum::extract::State;
use axum::response::Response;
use chrono::{DateTime, Datelike, Days, Duration, NaiveDate, Utc};
use rust_decimal::prelude::FromPrimitive;
use rust_decimal::{Decimal, RoundingStrategy};
use tantra_core::{Exchange, InstrumentId, OptionType, Price};
use tantra_market_compute::finance::option_chain::{
    ChainGreeksInput, black76_chain_greeks, carry_forward, time_to_expiry_years,
};
use tantra_market_store::{ChainContract, ChainReader as _, InstrumentChainReader};
use tantra_runtime_api::options_chain::{
    AtmIvSource, LegValueProvenance, OptionChainRowDto, OptionChainSource, OptionExpiryDto,
    OptionLegSnapshotDto, OptionsChainQuery, OptionsChainResponse, SpotSource,
    build_tuesday_expiry_schedule, compute_atm_strike, compute_max_pain_strike, compute_pcr,
    format_contract_symbol, format_expiry_entry, iv_regime_label, strike_step_for,
};

use crate::AppState;
use crate::experimental_analysis::read_live_spot;
use crate::market::{ApiQuery, instrument_not_found, port_failure, success, unprocessable};
use tantra_core::Bar;
use tantra_core::rust_decimal::prelude::ToPrimitive;
use tantra_runtime_engine::runtime::market_feed::ports::{StoreBarRequest, TradeReader as _};
use tantra_runtime_engine::runtime::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};

const DEFAULT_HALF_STRIKE_STEPS: i32 = 14;
const RISK_FREE_RATE: Decimal = Decimal::from_parts(65, 0, 0, false, 3); // 0.065

fn default_lot_size(fno_root: &str) -> Decimal {
    match fno_root {
        "NIFTY" => Decimal::from(75),
        "BANKNIFTY" => Decimal::from(30),
        "FINNIFTY" => Decimal::from(65),
        "MIDCPNIFTY" => Decimal::from(50),
        _ => Decimal::from(1),
    }
}

fn build_underlying_candidates(canonical: &InstrumentId, fno_root: &str) -> Vec<InstrumentId> {
    let mut cands = vec![canonical.clone()];
    let sym = canonical.symbol();
    if !sym.ends_with("-EQ") && !sym.ends_with("-INDEX") && !sym.ends_with("-FUT") {
        if let Ok(id) = InstrumentId::try_new(canonical.exchange(), format!("{sym}-EQ")) {
            cands.push(id);
        }
        if let Ok(id) = InstrumentId::try_new(canonical.exchange(), format!("{sym}-INDEX")) {
            cands.push(id);
        }
    }
    if canonical.symbol() != fno_root {
        if let Ok(id) = InstrumentId::try_new(canonical.exchange(), fno_root) {
            cands.push(id);
        }
        if let Ok(id) = InstrumentId::try_new(canonical.exchange(), format!("{fno_root}-EQ")) {
            cands.push(id);
        }
        if let Ok(id) = InstrumentId::try_new(canonical.exchange(), format!("{fno_root}-INDEX")) {
            cands.push(id);
        }
    }
    cands
}

async fn resolve_underlying_instrument(
    state: &AppState,
    canonical: &InstrumentId,
    fno_root: &str,
) -> Result<Option<Instrument>, tantra_core::PortError> {
    for cand in build_underlying_candidates(canonical, fno_root) {
        if let Some(inst) = state.instruments.get_instrument(&cand).await? {
            return Ok(Some(inst));
        }
    }
    // Fall back to case-insensitive symbol/root scan across listed instruments.
    let all = state.instruments.list_instruments().await?;
    Ok(all.into_iter().find(|inst| {
        inst.kind() != tantra_core::InstrumentKind::Option
            && (inst.id().symbol().eq_ignore_ascii_case(canonical.symbol())
                || inst.id().symbol().eq_ignore_ascii_case(fno_root)
                || inst
                    .id()
                    .symbol()
                    .eq_ignore_ascii_case(&format!("{fno_root}-EQ"))
                || inst
                    .id()
                    .symbol()
                    .eq_ignore_ascii_case(&format!("{fno_root}-INDEX")))
    }))
}

async fn load_underlying_bars(
    state: &AppState,
    candidates: &[InstrumentId],
    as_of: NaiveDate,
) -> Result<Vec<Bar>, tantra_core::PortError> {
    let from_utc: DateTime<Utc> = (as_of - Duration::days(120))
        .and_hms_opt(0, 0, 0)
        .unwrap_or_default()
        .and_utc();
    let to_utc: DateTime<Utc> = (as_of + Duration::days(2))
        .and_hms_opt(0, 0, 0)
        .unwrap_or_default()
        .and_utc();

    for spec in [
        BarSpecification::new(1, BarAggregation::Day, PriceType::Last),
        BarSpecification::new(1, BarAggregation::Minute, PriceType::Last),
    ] {
        for cand in candidates {
            let Ok(req) = StoreBarRequest::new(
                cand.clone(),
                spec,
                Some(UnixNanos::from_datetime(from_utc)),
                Some(UnixNanos::from_datetime(to_utc)),
            ) else {
                continue;
            };
            match state.bars.read_bars(&req).await {
                Ok(bars) if !bars.is_empty() => return Ok(bars),
                Ok(_) => {}
                Err(tantra_core::PortError::Unsupported(_)) => {}
                Err(err) => return Err(err),
            }
        }
    }
    Ok(Vec::new())
}

/// Annualised realised vol (percent), its provenance, and the rolling-vol percentile (`None` when
/// the history is too short to compute one).
fn estimate_realized_vol_pct(bars: &[Bar]) -> (Decimal, AtmIvSource, Option<Decimal>) {
    // Reported to clients as `atm_iv_source = assumed_default`, never as a measured value.
    let assumed = || (Decimal::new(1400, 2), AtmIvSource::AssumedDefault, None);
    if bars.len() < 3 {
        return assumed();
    }
    let closes: Vec<f64> = bars
        .iter()
        .filter_map(|b| b.close.value().to_f64())
        .filter(|c| c.is_finite() && *c > 0.0)
        .collect();
    if closes.len() < 3 {
        return assumed();
    }
    let returns: Vec<f64> = closes
        .windows(2)
        .map(|w| (w[1] / w[0]).ln())
        .filter(|r| r.is_finite())
        .collect();
    if returns.len() < 2 {
        return assumed();
    }

    let mean = returns.iter().sum::<f64>() / (returns.len() as f64);
    let var =
        returns.iter().map(|r| (r - mean).powi(2)).sum::<f64>() / ((returns.len() - 1) as f64);
    let ann_vol_pct = (var.sqrt() * 252_f64.sqrt() * 100.0).clamp(6.0, 85.0);

    // Rolling 20-bar RV percentile over available history.
    let mut rolling_vols = Vec::new();
    if returns.len() >= 10 {
        let win = returns.len().min(20);
        for slice in returns.windows(win) {
            let m = slice.iter().sum::<f64>() / (slice.len() as f64);
            let v = slice.iter().map(|r| (r - m).powi(2)).sum::<f64>() / ((slice.len() - 1) as f64);
            rolling_vols.push(v.sqrt() * 252_f64.sqrt() * 100.0);
        }
    }
    let percentile = if rolling_vols.len() >= 2 {
        let below = rolling_vols.iter().filter(|v| **v <= ann_vol_pct).count();
        let p = ((below as f64) / (rolling_vols.len() as f64) * 100.0).clamp(0.0, 100.0);
        Decimal::from_f64(p).map(|d| d.round_dp(2))
    } else {
        None
    };

    let Some(iv) = Decimal::from_f64(ann_vol_pct).map(|d| d.round_dp(2)) else {
        return assumed();
    };
    (iv, AtmIvSource::RealizedVolatility, percentile)
}

/// Price, IV, Greeks and provenance for one leg.
struct LegGreeks {
    ltp: Decimal,
    ltp_source: LegValueProvenance,
    iv_pct: Decimal,
    iv_source: LegValueProvenance,
    delta: Option<Decimal>,
    gamma: Option<Decimal>,
    theta: Option<Decimal>,
    vega: Option<Decimal>,
}

/// Nearest-expiry (on/after `as_of`) quoted futures contract of `fno_root`, as `(expiry, mid)`.
async fn nearest_futures_price(
    state: &AppState,
    fno_root: &str,
    as_of: NaiveDate,
) -> Option<(NaiveDate, Decimal)> {
    let mut futs: Vec<(NaiveDate, InstrumentId)> = state
        .instruments
        .list_instruments()
        .await
        .ok()?
        .into_iter()
        .filter_map(|i| {
            let id = i.id();
            let expiry = i.expiry()?;
            (i.strike().is_none()
                && i.option_type().is_none()
                && expiry >= as_of
                && id.symbol().starts_with(fno_root)
                && id.symbol().ends_with("FUT"))
            .then(|| (expiry, id.clone()))
        })
        .collect();
    futs.sort();
    for (expiry, id) in futs {
        if let Ok(Some(q)) = state.quotes.read_quote(&id, None).await {
            let (b, a) = (q.bid_price().value(), q.ask_price().value());
            if b > Decimal::ZERO && a > Decimal::ZERO {
                return Some((expiry, tantra_market_store::wire::midpoint(b, a)));
            }
        }
    }
    None
}

/// Per-request pricing context: Black-76 forward selection, exchange cutoff and clock.
struct GreeksCtx {
    spot: Decimal,
    /// Nearest-expiry futures `(expiry, mid/last price)` when one is listed and quoted.
    futures: Option<(NaiveDate, Decimal)>,
    exchange: Exchange,
    as_of_utc: DateTime<Utc>,
}

impl GreeksCtx {
    /// Forward for an option expiring on `expiry`: the nearest-expiry futures price
    /// carried to `expiry` at the risk-free rate, else `spot * e^(r*t)`.
    fn forward(&self, expiry: NaiveDate) -> Decimal {
        let Some(t_opt) = time_to_expiry_years(self.as_of_utc, self.exchange, expiry) else {
            return self.spot;
        };
        let carried = match self.futures {
            Some((fexp, fpx)) => {
                let t_fut =
                    time_to_expiry_years(self.as_of_utc, self.exchange, fexp).unwrap_or(t_opt);
                carry_forward(fpx, RISK_FREE_RATE, t_opt - t_fut)
            }
            None => carry_forward(self.spot, RISK_FREE_RATE, t_opt),
        };
        carried.unwrap_or(self.spot)
    }
}

fn chain_greeks_for_leg(
    ctx: &GreeksCtx,
    strike: Decimal,
    expiry: NaiveDate,
    fallback_iv_pct: Decimal,
    option_type: OptionType,
    observed_ltp: Option<Decimal>,
) -> LegGreeks {
    let fallback_vol = (fallback_iv_pct / Decimal::from(100)).max(Decimal::new(4, 2));
    let min_px = Decimal::new(5, 2);
    let input = ChainGreeksInput {
        forward: Price::try_new(ctx.forward(expiry)).unwrap_or(Price::ZERO),
        strike: Price::try_new(strike).unwrap_or(Price::ZERO),
        option_type,
        expiry,
        exchange: ctx.exchange,
        market_price: observed_ltp
            .filter(|p| *p > Decimal::ZERO)
            .and_then(|p| Price::try_new(p).ok()),
        fallback_vol: Some(fallback_vol),
        risk_free_rate: RISK_FREE_RATE,
    };
    let quoted = observed_ltp.is_some_and(|p| p > Decimal::ZERO);
    let ltp_source = if quoted {
        LegValueProvenance::Quoted
    } else {
        LegValueProvenance::Modelled
    };
    match black76_chain_greeks(&input, ctx.as_of_utc) {
        Ok(g) => {
            let (eff_vol, iv_source) = match g.iv {
                Some(v) => (v, LegValueProvenance::Derived),
                None => (fallback_vol, LegValueProvenance::Modelled),
            };
            let ltp = match observed_ltp {
                Some(p) if p > Decimal::ZERO => p,
                _ => g.model_price.max(min_px),
            };
            LegGreeks {
                ltp: ltp.round_dp(2),
                ltp_source,
                iv_pct: (eff_vol * Decimal::from(100)).round_dp(2),
                iv_source,
                delta: Some(g.delta.round_dp(3)),
                gamma: Some(g.gamma.round_dp(5)),
                theta: Some(g.theta.round_dp(2)),
                vega: Some(g.vega.round_dp(2)),
            }
        }
        Err(_) => LegGreeks {
            ltp: observed_ltp
                .filter(|p| *p > Decimal::ZERO)
                .unwrap_or(min_px)
                .round_dp(2),
            ltp_source,
            iv_pct: (fallback_vol * Decimal::from(100)).round_dp(2),
            iv_source: LegValueProvenance::Modelled,
            delta: None,
            gamma: None,
            theta: None,
            vega: None,
        },
    }
}

fn skew_iv_pct(atm_iv_pct: Decimal, strike: Decimal, spot: Decimal, step: Decimal) -> Decimal {
    let safe_step = if step > Decimal::ZERO {
        step
    } else {
        Decimal::ONE
    };
    let offset = (strike - spot) / safe_step;
    let abs_off = offset.abs();
    let put_skew = if offset < Decimal::ZERO {
        abs_off * Decimal::new(18, 2)
    } else {
        Decimal::ZERO
    };
    (atm_iv_pct + abs_off * Decimal::new(22, 2) + put_skew)
        .max(Decimal::new(600, 2))
        .round_dp(2)
}

async fn resolve_oi_with_change(
    state: &AppState,
    contract_id: &InstrumentId,
    direct_oi: Option<Decimal>,
    as_of: NaiveDate,
) -> (Option<Decimal>, Option<Decimal>) {
    let Some(store) = state.oi_store() else {
        return (direct_oi, None);
    };
    let from = as_of - Duration::days(14);
    match store.history(contract_id, from, Some(as_of)).await {
        Ok(snaps) if !snaps.is_empty() => {
            let latest = snaps.last().map(|s| s.open_interest.value()).or(direct_oi);
            let change_pct = match (latest, snaps.len() >= 2) {
                (Some(latest), true) => {
                    let prev = snaps[snaps.len() - 2].open_interest.value();
                    if prev > Decimal::ZERO {
                        Some((((latest - prev) / prev) * Decimal::from(100)).round_dp(2))
                    } else {
                        None
                    }
                }
                _ => None,
            };
            (latest, change_pct)
        }
        _ => (direct_oi, None),
    }
}

async fn build_live_leg(
    state: &AppState,
    contract: &ChainContract,
    ctx: &GreeksCtx,
    fallback_iv_pct: Decimal,
    as_of: NaiveDate,
) -> OptionLegSnapshotDto {
    let bid = contract.bid.map(|p| p.value().round_dp(2));
    let ask = contract.ask.map(|p| p.value().round_dp(2));

    let mut observed_trade_ltp = contract.last_price.map(|p| p.value());
    let mut volume: Option<Decimal> = contract.volume.map(|q| q.value().round_dp(0));
    let mut ltp_change_pct: Option<Decimal> = None;

    if let Some(live) = state.live_quotes() {
        if let Ok(Some(trade)) = live.read_trade_snapshot(&contract.instrument).await {
            let last = trade.last.price().value();
            if last > Decimal::ZERO {
                observed_trade_ltp = Some(last);
            }
            let day_vol = trade.day_volume.value();
            if day_vol > Decimal::ZERO {
                volume = Some(day_vol.round_dp(0));
            }
        }
        if let Some(ltp_val) = observed_trade_ltp
            && let Ok(Some(prev)) = live.read_fallback(&contract.instrument).await
        {
            let prev_px = prev.bid_price().value();
            if prev_px > Decimal::ZERO {
                ltp_change_pct =
                    Some((((ltp_val - prev_px) / prev_px) * Decimal::from(100)).round_dp(2));
            }
        }
    }

    let quote_mid = match (bid, ask) {
        (Some(b), Some(a)) if b > Decimal::ZERO && a > Decimal::ZERO => {
            Some(tantra_market_store::wire::midpoint(b, a))
        }
        (Some(b), _) if b > Decimal::ZERO => Some(b),
        (_, Some(a)) if a > Decimal::ZERO => Some(a),
        _ => None,
    };

    let observed_ltp = observed_trade_ltp.or(quote_mid);
    let live_quoted = observed_trade_ltp.is_some() || bid.is_some() || ask.is_some();

    let g = chain_greeks_for_leg(
        ctx,
        contract.strike.value(),
        contract.expiry,
        fallback_iv_pct,
        contract.option_type,
        observed_ltp,
    );

    let (oi, oi_change_pct) = resolve_oi_with_change(
        state,
        &contract.instrument,
        contract.open_interest.map(|q| q.value()),
        as_of,
    )
    .await;

    OptionLegSnapshotDto {
        contract_symbol: contract.instrument.to_string(),
        ltp: g.ltp,
        ltp_source: g.ltp_source,
        ltp_change_pct,
        bid,
        ask,
        oi,
        oi_change_pct,
        volume,
        iv_pct: g.iv_pct,
        iv_source: g.iv_source,
        delta: g.delta,
        gamma: g.gamma,
        theta: g.theta,
        vega: g.vega,
        live_quoted,
    }
}

fn build_theoretical_leg(
    fno_root: &str,
    expiry: NaiveDate,
    strike: Decimal,
    ctx: &GreeksCtx,
    leg_iv_pct: Decimal,
    option_type: OptionType,
) -> OptionLegSnapshotDto {
    let is_call = option_type == OptionType::Call;
    let g = chain_greeks_for_leg(ctx, strike, expiry, leg_iv_pct, option_type, None);

    OptionLegSnapshotDto {
        contract_symbol: format_contract_symbol(fno_root, expiry, strike, is_call),
        ltp: g.ltp,
        ltp_source: g.ltp_source,
        ltp_change_pct: None,
        bid: None,
        ask: None,
        oi: None,
        oi_change_pct: None,
        volume: None,
        iv_pct: g.iv_pct,
        iv_source: g.iv_source,
        delta: g.delta,
        gamma: g.gamma,
        theta: g.theta,
        vega: g.vega,
        live_quoted: false,
    }
}

/// `GET /api/v2/options/chain`: multi-expiry Call/Put chain with Greeks, IV, OI, PCR, and Max Pain.
pub(crate) async fn get_options_chain(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<OptionsChainQuery>,
) -> Response {
    let resolved = match query.resolve() {
        Ok(r) => r,
        Err(detail) => return unprocessable(detail),
    };
    let as_of = resolved
        .as_of
        .unwrap_or_else(|| state.clock.now().date_naive());

    let underlying_meta =
        match resolve_underlying_instrument(&state, &resolved.instrument_id, &resolved.fno_root)
            .await
        {
            Ok(inst) => inst,
            Err(err) => return port_failure(err),
        };

    let canonical_id = underlying_meta
        .as_ref()
        .map(|inst| inst.id().clone())
        .unwrap_or_else(|| resolved.instrument_id.clone());

    let bar_candidates = build_underlying_candidates(&canonical_id, &resolved.fno_root);
    let bars = match load_underlying_bars(&state, &bar_candidates, as_of).await {
        Ok(b) => b,
        Err(err) => return port_failure(err),
    };

    // Query InstrumentChainReader across both canonical id and NFO root (since contracts store `underlying = "NIFTY"`).
    let mut chain_reader =
        InstrumentChainReader::new(state.instruments.clone(), state.quotes.clone());
    if let Some(oi_store) = state.oi_store() {
        chain_reader = chain_reader.with_oi_store(oi_store.clone());
    }

    let mut probe_ids = vec![canonical_id.clone()];
    if let Ok(id) = InstrumentId::try_new(Exchange::Nfo, &resolved.fno_root) {
        probe_ids.push(id);
    }
    if canonical_id.symbol() != resolved.fno_root {
        if let Ok(id) = InstrumentId::try_new(canonical_id.exchange(), &resolved.fno_root) {
            probe_ids.push(id);
        }
    }

    let mut contracts: Vec<ChainContract> = Vec::new();
    let mut seen_contracts = BTreeSet::new();
    for probe in &probe_ids {
        match chain_reader.options_chain(probe, None, Some(1_000)).await {
            Ok(found) => {
                for c in found {
                    let key = (
                        c.instrument.clone(),
                        c.expiry,
                        c.strike.value(),
                        c.option_type == OptionType::Call,
                    );
                    if seen_contracts.insert(key) {
                        contracts.push(c);
                    }
                }
            }
            Err(tantra_core::PortError::Unsupported(_)) => {}
            Err(err) => return port_failure(err),
        }
    }

    // Determine spot price & session delta without fabricating values.
    let mut spot_price: Option<Decimal> = None;
    let mut spot_source = SpotSource::LatestQuote;
    for cand in &bar_candidates {
        if let Some(s) = read_live_spot(&state, cand).await {
            spot_price = Some(s);
            break;
        }
    }
    if spot_price.is_none()
        && let Some(last_bar) = bars.last()
    {
        let c = crate::experimental_analysis::money_2dp(last_bar.close.value());
        if c > Decimal::ZERO {
            spot_price = Some(c);
            spot_source = SpotSource::LastBarClose;
        }
    }

    // Without any underlying price and without listed contracts there is nothing honest to price.
    if spot_price.is_none() && contracts.is_empty() {
        return instrument_not_found(&resolved.instrument_id);
    }

    // Contracts exist without a spot quote/bar: anchor spot to the median listed strike so
    // Black-Scholes never runs on a zero/invalid spot, and report that via `spot_source`.
    let spot_price = match spot_price {
        Some(s) => s,
        None => {
            spot_source = SpotSource::MedianStrikeAnchor;
            let mut strikes: Vec<Decimal> = contracts.iter().map(|c| c.strike.value()).collect();
            strikes.sort();
            strikes
                .get(strikes.len() / 2)
                .copied()
                .unwrap_or(Decimal::ONE)
        }
    };

    let mut prev_close: Option<Decimal> = None;
    if let Some(live) = state.live_quotes() {
        for cand in &bar_candidates {
            if let Ok(Some(fb)) = live.read_fallback(cand).await {
                let p = fb.bid_price().value().round_dp(2);
                if p > Decimal::ZERO && p != spot_price {
                    prev_close = Some(p);
                    break;
                }
            }
        }
    }
    if prev_close.is_none() && bars.len() >= 2 {
        let p = bars[bars.len() - 2].close.value().round_dp(2);
        if p > Decimal::ZERO {
            prev_close = Some(p);
        }
    }

    let (spot_change, spot_change_pct) = match prev_close {
        Some(prev) if prev > Decimal::ZERO => {
            let chg = (spot_price - prev).round_dp(2);
            let pct = ((chg / prev) * Decimal::from(100)).round_dp(2);
            (Some(chg), Some(pct))
        }
        _ => (None, None),
    };

    let (atm_iv_pct, atm_iv_source, iv_percentile) = estimate_realized_vol_pct(&bars);
    let iv_percentile_regime = iv_percentile.map(iv_regime_label);

    let currency = underlying_meta
        .as_ref()
        .map(|inst| inst.currency().to_string())
        .unwrap_or_else(|| "INR".to_string());

    let meta_lot_size = underlying_meta
        .as_ref()
        .map(|inst| {
            inst.lot_size().round_dp_with_strategy(
                0,
                tantra_core::rust_decimal::RoundingStrategy::MidpointAwayFromZero,
            )
        })
        .filter(|l| *l > Decimal::ONE);
    let contract_lot_size = contracts
        .iter()
        .map(|c| c.lot_size.value().round_dp(0))
        .find(|l| *l > Decimal::ZERO);
    let lot_size = contract_lot_size
        .or(meta_lot_size)
        .unwrap_or_else(|| default_lot_size(&resolved.fno_root));

    let as_of_utc = match resolved.as_of {
        // Historical date: 09:15 IST (03:45 UTC) on that day.
        Some(d) => d
            .and_hms_opt(3, 45, 0)
            .map_or_else(|| state.clock.now(), |t| t.and_utc()),
        None => state.clock.now(),
    };
    let deriv_exchange = match canonical_id.exchange() {
        Exchange::Nse => Exchange::Nfo,
        other => other,
    };
    let futures = nearest_futures_price(&state, &resolved.fno_root, as_of).await;
    let ctx = GreeksCtx {
        spot: spot_price,
        futures,
        exchange: deriv_exchange,
        as_of_utc,
    };

    let step = strike_step_for(&resolved.fno_root, spot_price);

    let (expiries, active_expiry_date, rows, source, live_contract_count, availability_note) =
        if !contracts.is_empty() {
            let expiry_dates: BTreeSet<NaiveDate> = contracts.iter().map(|c| c.expiry).collect();
            let expiries: Vec<OptionExpiryDto> = expiry_dates
                .iter()
                .map(|dt| {
                    let is_monthly = dt
                        .checked_add_days(Days::new(7))
                        .is_some_and(|next| next.month() != dt.month());
                    format_expiry_entry(*dt, as_of, !is_monthly)
                })
                .collect();
            let active_expiry = resolved
                .expiry
                .or_else(|| expiry_dates.iter().copied().next())
                .unwrap_or(as_of);

            let filtered: Vec<&ChainContract> = contracts
                .iter()
                .filter(|c| c.expiry == active_expiry)
                .collect();

            let mut grouped: BTreeMap<Decimal, (Option<&ChainContract>, Option<&ChainContract>)> =
                BTreeMap::new();
            for c in &filtered {
                let entry = grouped.entry(c.strike.value()).or_insert((None, None));
                match c.option_type {
                    OptionType::Call => entry.0 = Some(*c),
                    OptionType::Put => entry.1 = Some(*c),
                }
            }

            let mut built_rows = Vec::with_capacity(grouped.len());
            let mut any_live_quote_or_oi = false;
            let mut quoted_leg_count = 0usize;

            for (strike, (call_opt, put_opt)) in grouped {
                let fallback_iv = skew_iv_pct(atm_iv_pct, strike, spot_price, step);
                let call = match call_opt {
                    Some(c) => {
                        let leg = build_live_leg(&state, c, &ctx, fallback_iv, as_of).await;
                        if leg.live_quoted {
                            any_live_quote_or_oi = true;
                            quoted_leg_count += 1;
                        }
                        if c.open_interest.is_some() || leg.oi.is_some_and(|o| o > Decimal::ZERO) {
                            any_live_quote_or_oi = true;
                        }
                        leg
                    }
                    None => build_theoretical_leg(
                        &resolved.fno_root,
                        active_expiry,
                        strike,
                        &ctx,
                        fallback_iv,
                        OptionType::Call,
                    ),
                };
                let put = match put_opt {
                    Some(p) => {
                        let leg = build_live_leg(&state, p, &ctx, fallback_iv, as_of).await;
                        if leg.live_quoted {
                            any_live_quote_or_oi = true;
                            quoted_leg_count += 1;
                        }
                        if p.open_interest.is_some() || leg.oi.is_some_and(|o| o > Decimal::ZERO) {
                            any_live_quote_or_oi = true;
                        }
                        leg
                    }
                    None => build_theoretical_leg(
                        &resolved.fno_root,
                        active_expiry,
                        strike,
                        &ctx,
                        fallback_iv,
                        OptionType::Put,
                    ),
                };

                built_rows.push(OptionChainRowDto {
                    strike,
                    is_atm: false,
                    call_itm: strike < spot_price,
                    put_itm: strike > spot_price,
                    call,
                    put,
                });
            }

            let source = if any_live_quote_or_oi {
                OptionChainSource::LiveChain
            } else {
                OptionChainSource::TheoreticalBs
            };
            let note = if quoted_leg_count > 0 {
                format!(
                    "Live chain from InstrumentChainReader ({} contracts, {} quoted legs for {}); BS Greeks solved from observed prices.",
                    filtered.len(),
                    quoted_leg_count,
                    active_expiry.format("%Y-%m-%d")
                )
            } else {
                format!(
                    "Contracts indexed for {} ({} contracts) without live bid/ask quotes; theoretical BS pricing shown and bid/ask kept null.",
                    active_expiry.format("%Y-%m-%d"),
                    filtered.len()
                )
            };
            (
                expiries,
                active_expiry,
                built_rows,
                source,
                filtered.len(),
                note,
            )
        } else {
            let expiries = build_tuesday_expiry_schedule(as_of);
            let active_expiry = resolved
                .expiry
                .or_else(|| {
                    expiries
                        .first()
                        .and_then(|e| NaiveDate::parse_from_str(&e.expiry, "%Y-%m-%d").ok())
                })
                .unwrap_or(as_of);

            let safe_step = if step > Decimal::ZERO {
                step
            } else {
                Decimal::ONE
            };
            let center = (spot_price / safe_step)
                .round_dp_with_strategy(0, RoundingStrategy::MidpointAwayFromZero)
                * safe_step;

            let mut built_rows = Vec::new();
            for i in -DEFAULT_HALF_STRIKE_STEPS..=DEFAULT_HALF_STRIKE_STEPS {
                let strike = center + safe_step * Decimal::from(i);
                if strike <= Decimal::ZERO {
                    continue;
                }
                let leg_iv = skew_iv_pct(atm_iv_pct, strike, spot_price, safe_step);
                let call = build_theoretical_leg(
                    &resolved.fno_root,
                    active_expiry,
                    strike,
                    &ctx,
                    leg_iv,
                    OptionType::Call,
                );
                let put = build_theoretical_leg(
                    &resolved.fno_root,
                    active_expiry,
                    strike,
                    &ctx,
                    leg_iv,
                    OptionType::Put,
                );
                built_rows.push(OptionChainRowDto {
                    strike,
                    is_atm: false,
                    call_itm: strike < spot_price,
                    put_itm: strike > spot_price,
                    call,
                    put,
                });
            }

            (
                expiries,
                active_expiry,
                built_rows,
                OptionChainSource::TheoreticalBs,
                0usize,
                "Live option feed offline (no contracts in InstrumentChainReader); theoretical Black-Scholes fair values shown with null bid/ask.".to_string(),
            )
        };

    let atm_strike = compute_atm_strike(&rows, spot_price);
    let mut rows = rows;
    for r in &mut rows {
        r.is_atm = r.strike == atm_strike;
    }

    let pcr = compute_pcr(&rows);
    let max_pain_strike = compute_max_pain_strike(&rows);

    success(OptionsChainResponse {
        instrument_id: canonical_id.to_string(),
        currency,
        spot_price: spot_price.round_dp(2),
        spot_source,
        spot_change,
        spot_change_pct,
        lot_size,
        expiries,
        active_expiry: active_expiry_date.format("%Y-%m-%d").to_string(),
        pcr,
        max_pain_strike,
        atm_strike,
        atm_iv_pct,
        atm_iv_source,
        iv_percentile,
        iv_percentile_regime,
        source,
        live_contract_count,
        availability_note,
        rows,
    })
}
