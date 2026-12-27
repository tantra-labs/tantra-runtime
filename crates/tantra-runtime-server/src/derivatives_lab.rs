//! Handlers for `GET /api/v2/options/oi-timeseries` and `GET /api/v2/futures/buildup-cycle`
//! (gap 0046): thin REST projections over the `tantra-market-store` derivatives readers and the
//! `tantra-market-compute` `SmartOiZoneDetector` / `FuturesCycleScanner`.
//!
//! Fail-closed: when no reader is wired the routes answer `503 service_unavailable`; they never
//! synthesize an empty series. Responses are capped (`limit` / `sessions`).

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use axum::extract::State;
use axum::response::Response;
use chrono::{DateTime, NaiveDate, SecondsFormat, Utc};
use rust_decimal::Decimal;
use tantra_core::OptionType;
use tantra_market_compute::indicators::{
    BuildupQuadrant, FuturesCycleRegime, FuturesCycleScanner, FuturesSessionInput, SmartOiBreakout,
    SmartOiReport, SmartOiSide, SmartOiZone, SmartOiZoneDetector, StrikeOi,
    UnwindBreakoutDirection,
};
use tantra_market_store::{
    FuturesContinuousOiRow, IntradayChainSnapshot, extract_intraday_straddle, summarize_intraday_oi,
};
use tantra_runtime_api::derivatives_lab::{
    BuildupPhaseDto, DerivativesSource, FuturesBuildupCycleQuery, FuturesBuildupCycleResponse,
    FuturesCycleDto, FuturesCycleRegimeDto, FuturesHeatmapEntryDto, FuturesHeatmapQuery,
    FuturesHeatmapResponse, FuturesSessionDto, OptionsOiPointDto, OptionsOiTimeseriesQuery,
    OptionsOiTimeseriesResponse, SectorBuildupSummaryDto, SmartOiBreakoutDto, SmartOiDto,
    SmartOiSideDto, SmartOiZoneDto,
};
use tantra_runtime_api::wire::{ErrorCode, ErrorDetail};

use crate::AppState;
use crate::market::{ApiQuery, failure, port_failure, success, unprocessable};

fn unavailable(what: &str) -> Response {
    failure(
        axum::http::StatusCode::SERVICE_UNAVAILABLE,
        ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            format!("{what} is not configured on this server"),
        ),
    )
}

fn not_found(message: String) -> Response {
    failure(
        axum::http::StatusCode::NOT_FOUND,
        ErrorDetail::new(ErrorCode::NotFound, message),
    )
}

fn rfc3339(ts: DateTime<Utc>) -> String {
    ts.to_rfc3339_opts(SecondsFormat::Secs, true)
}

fn day_bounds(day: NaiveDate) -> (DateTime<Utc>, DateTime<Utc>) {
    let start = day.and_hms_opt(0, 0, 0).unwrap_or_default().and_utc();
    let end = day.and_hms_opt(23, 59, 59).unwrap_or_default().and_utc();
    (start, end)
}

fn strike_ladder(snapshot: &IntradayChainSnapshot) -> Vec<StrikeOi> {
    let mut by_strike: std::collections::BTreeMap<Decimal, StrikeOi> =
        std::collections::BTreeMap::new();
    for row in &snapshot.strikes {
        let entry = by_strike.entry(row.strike).or_insert(StrikeOi {
            strike: row.strike,
            oi_ce: Decimal::ZERO,
            oi_pe: Decimal::ZERO,
            oi_change_ce: Decimal::ZERO,
            oi_change_pe: Decimal::ZERO,
        });
        match row.option_type {
            OptionType::Call => {
                entry.oi_ce += row.open_interest;
                entry.oi_change_ce += row.oi_change;
            }
            OptionType::Put => {
                entry.oi_pe += row.open_interest;
                entry.oi_change_pe += row.oi_change;
            }
        }
    }
    by_strike.into_values().collect()
}

fn zone_dto(z: &SmartOiZone) -> SmartOiZoneDto {
    SmartOiZoneDto {
        side: match z.side {
            SmartOiSide::Resistance => SmartOiSideDto::Resistance,
            SmartOiSide::Support => SmartOiSideDto::Support,
        },
        low_strike: z.low_strike,
        anchor_strike: z.anchor_strike,
        high_strike: z.high_strike,
        cluster_oi: z.cluster_oi,
        net_oi_change: z.net_oi_change,
        dominance_ratio: z.dominance_ratio,
    }
}

fn breakout_dto(b: &SmartOiBreakout) -> SmartOiBreakoutDto {
    SmartOiBreakoutDto {
        direction: match b.direction {
            UnwindBreakoutDirection::BullishUnwind => "bullish_unwind",
            UnwindBreakoutDirection::BearishUnwind => "bearish_unwind",
        }
        .to_string(),
        trigger_strike: b.trigger_strike,
        unwind_fraction: b.unwind_fraction,
        zone: zone_dto(&b.zone),
    }
}

fn smart_oi_dto(as_of: DateTime<Utc>, spot: Decimal, report: &SmartOiReport) -> SmartOiDto {
    SmartOiDto {
        as_of: rfc3339(as_of),
        spot,
        support_zones: report.support_zones.iter().map(zone_dto).collect(),
        resistance_zones: report.resistance_zones.iter().map(zone_dto).collect(),
        breakouts: report.breakouts.iter().map(breakout_dto).collect(),
        strongest_support: report.strongest_support,
        strongest_resistance: report.strongest_resistance,
    }
}

/// Builds the response body from chronological snapshots (pure; exercised via the route).
fn build_oi_response(
    underlying: &str,
    expiry: NaiveDate,
    available: &[NaiveDate],
    source: DerivativesSource,
    snapshots: &[IntradayChainSnapshot],
    limit: usize,
) -> OptionsOiTimeseriesResponse {
    let truncated = snapshots.len() > limit;
    let kept = &snapshots[snapshots.len().saturating_sub(limit)..];
    let oi = summarize_intraday_oi(kept);
    let straddle = extract_intraday_straddle(kept, None);
    let points = oi
        .iter()
        .zip(kept)
        .map(|(o, snap)| {
            let st = straddle.iter().find(|s| s.as_of == o.as_of);
            OptionsOiPointDto {
                as_of: rfc3339(o.as_of),
                spot: snap.spot,
                ce_oi: o.ce_oi,
                pe_oi: o.pe_oi,
                pcr: o.pcr,
                pe_ce_oi_diff: o.pe_ce_oi_diff,
                atm_strike: st.map(|s| s.atm_strike),
                ce_ltp: st.and_then(|s| s.ce_ltp),
                pe_ltp: st.and_then(|s| s.pe_ltp),
                straddle_premium: st.and_then(|s| s.straddle_premium),
                ce_iv: st.and_then(|s| s.ce_iv),
                pe_iv: st.and_then(|s| s.pe_iv),
            }
        })
        .collect();
    let smart_oi = kept.last().and_then(|snap| {
        let spot = snap.spot?;
        let report = SmartOiZoneDetector::new().analyze(spot, &strike_ladder(snap));
        Some(smart_oi_dto(snap.as_of, spot, &report))
    });
    OptionsOiTimeseriesResponse {
        underlying: underlying.to_string(),
        expiry: expiry.to_string(),
        available_expiries: available.iter().map(ToString::to_string).collect(),
        source,
        points,
        truncated,
        smart_oi,
    }
}

/// `GET /api/v2/options/oi-timeseries`: minute-level `PE - CE` OI, PCR, ATM straddle decay and
/// Smart OI clusters, including expired-expiry session replay.
pub(crate) async fn get_options_oi_timeseries(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<OptionsOiTimeseriesQuery>,
) -> Response {
    let resolved = match query.resolve() {
        Ok(r) => r,
        Err(detail) => return unprocessable(detail),
    };
    let readers = state.intraday_chain_readers();
    if readers.is_empty() {
        return unavailable("the intraday option-chain reader");
    }
    let (from, to) = match resolved.as_of {
        Some(day) => {
            let (a, b) = day_bounds(day);
            (Some(a), Some(b))
        }
        None => (None, None),
    };
    let reference_day = resolved
        .as_of
        .unwrap_or_else(|| state.clock.now().date_naive());

    let mut available: Vec<NaiveDate> = Vec::new();
    for (_, reader) in &readers {
        match reader
            .list_intraday_chain_expiries(&resolved.underlying)
            .await
        {
            Ok(list) => available.extend(list),
            Err(err) => return port_failure(err),
        }
    }
    available.sort();
    available.dedup();

    let expiry = match resolved.expiry {
        Some(e) => e,
        None => match available
            .iter()
            .copied()
            .find(|e| *e >= reference_day)
            .or_else(|| available.last().copied())
        {
            Some(e) => e,
            None => {
                return not_found(format!(
                    "no intraday option-chain data for {}",
                    resolved.underlying
                ));
            }
        },
    };

    for (source, reader) in &readers {
        let snapshots = match reader
            .read_intraday_chain_timeseries(&resolved.underlying, expiry, from, to)
            .await
        {
            Ok(s) => s,
            Err(err) => return port_failure(err),
        };
        if snapshots.is_empty() {
            continue;
        }
        return success(build_oi_response(
            &resolved.underlying,
            expiry,
            &available,
            *source,
            &snapshots,
            resolved.limit,
        ));
    }
    not_found(format!(
        "no intraday snapshots for {} expiry {expiry}",
        resolved.underlying
    ))
}

fn phase(q: BuildupQuadrant) -> BuildupPhaseDto {
    match q {
        BuildupQuadrant::LongBuildup => BuildupPhaseDto::LongBuildup,
        BuildupQuadrant::ShortBuildup => BuildupPhaseDto::ShortBuildup,
        BuildupQuadrant::ShortCovering => BuildupPhaseDto::ShortCovering,
        BuildupQuadrant::LongUnwinding => BuildupPhaseDto::LongUnwinding,
        BuildupQuadrant::Neutral => BuildupPhaseDto::Neutral,
    }
}

fn to_u32(n: usize) -> u32 {
    u32::try_from(n).unwrap_or(u32::MAX)
}

fn build_futures_response(
    underlying: &str,
    rows: &[FuturesContinuousOiRow],
) -> FuturesBuildupCycleResponse {
    let inputs: Vec<FuturesSessionInput> = rows
        .iter()
        .map(|r| FuturesSessionInput {
            date: r.trade_date,
            spot_close: r.spot_close,
            fut_close: r.fut_close,
            price_chg_pct: r.price_chg_pct,
            oi_contracts: r.oi_contracts,
            oi_chg_pct: r.oi_chg_pct,
            basis_pct: r.basis_pct,
            annualized_carry_pct: r.annualized_carry_pct,
        })
        .collect();
    let report = FuturesCycleScanner::with_window(rows.len().max(1), 5).scan(&inputs);
    let sessions = rows
        .iter()
        .map(|r| FuturesSessionDto {
            trade_date: r.trade_date.to_string(),
            near_expiry: r.near_expiry.to_string(),
            spot_close: r.spot_close,
            fut_close: r.fut_close,
            price_chg_pct: r.price_chg_pct,
            oi_contracts: r.oi_contracts,
            chg_in_oi: r.chg_in_oi,
            oi_chg_pct: r.oi_chg_pct,
            basis_pct: r.basis_pct,
            annualized_carry_pct: r.annualized_carry_pct,
            phase: phase(FuturesCycleScanner::classify_session(
                r.price_chg_pct,
                r.oi_chg_pct,
            )),
        })
        .collect();
    FuturesBuildupCycleResponse {
        underlying: underlying.to_string(),
        sessions,
        cycle: FuturesCycleDto {
            sessions_evaluated: to_u32(report.sessions_evaluated),
            lb_days: to_u32(report.lb_days),
            sb_days: to_u32(report.sb_days),
            sc_days: to_u32(report.sc_days),
            lu_days: to_u32(report.lu_days),
            regime: match report.regime {
                FuturesCycleRegime::RangeBoundOptionSell => {
                    FuturesCycleRegimeDto::RangeBoundOptionSell
                }
                FuturesCycleRegime::SustainedAccumulation => {
                    FuturesCycleRegimeDto::SustainedAccumulation
                }
                FuturesCycleRegime::SustainedDistribution => {
                    FuturesCycleRegimeDto::SustainedDistribution
                }
            },
            avg_basis_pct: report.avg_basis_pct.round_dp(4),
            avg_carry_pct: report.avg_carry_pct.round_dp(4),
            net_oi_chg_pct: report.net_oi_chg_pct.round_dp(4),
        },
        latest_basis_pct: rows.last().map(|r| r.basis_pct),
        latest_annualized_carry_pct: rows.last().map(|r| r.annualized_carry_pct),
    }
}

/// `GET /api/v2/futures/buildup-cycle`: per-session 4-phase buildup, basis/carry and the
/// `|LB - SB| <= 5` cycle regime over the trailing `sessions` (default 50).
pub(crate) async fn get_futures_buildup_cycle(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<FuturesBuildupCycleQuery>,
) -> Response {
    let resolved = match query.resolve() {
        Ok(r) => r,
        Err(detail) => return unprocessable(detail),
    };
    let Some(reader) = state.futures_oi_reader() else {
        return unavailable("the continuous futures OI reader");
    };
    let rows = match reader
        .read_futures_continuous_oi(
            &resolved.underlying,
            resolved.from,
            resolved.to,
            Some(resolved.sessions),
        )
        .await
    {
        Ok(rows) => rows,
        Err(err) => return port_failure(err),
    };
    if rows.is_empty() {
        return not_found(format!(
            "no continuous futures OI sessions for {}",
            resolved.underlying
        ));
    }
    // The reader contract caps by `limit`; enforce the cap again defensively.
    let start = rows.len().saturating_sub(resolved.sessions);
    success(build_futures_response(&resolved.underlying, &rows[start..]))
}

fn quadrant_slug(q: BuildupQuadrant) -> &'static str {
    match q {
        BuildupQuadrant::LongBuildup => "long_buildup",
        BuildupQuadrant::ShortBuildup => "short_buildup",
        BuildupQuadrant::ShortCovering => "short_covering",
        BuildupQuadrant::LongUnwinding => "long_unwinding",
        BuildupQuadrant::Neutral => "neutral",
    }
}

/// `GET /api/v2/futures/heatmap`: universe-wide latest futures buildup regime, basis/carry, and
/// sector aggregation across all F&O underlyings.
pub(crate) async fn get_futures_heatmap(
    State(state): State<Arc<AppState>>,
    ApiQuery(query): ApiQuery<FuturesHeatmapQuery>,
) -> Response {
    let resolved = match query.resolve() {
        Ok(r) => r,
        Err(detail) => return unprocessable(detail),
    };
    let Some(reader) = state.futures_oi_reader() else {
        return unavailable("the continuous futures OI reader");
    };
    let underlyings = match reader.list_futures_underlyings().await {
        Ok(list) => list,
        Err(err) => return port_failure(err),
    };

    let sector_map: HashMap<String, String> = match resolved.as_of {
        Some(date) => state
            .classifications
            .as_of(date)
            .into_iter()
            .filter_map(|c| {
                c.sector
                    .as_ref()
                    .map(|s| (c.instrument.symbol().to_ascii_uppercase(), s.to_string()))
            })
            .collect(),
        None => state
            .classifications
            .rows()
            .iter()
            .filter_map(|c| {
                c.sector
                    .as_ref()
                    .map(|s| (c.instrument.symbol().to_ascii_uppercase(), s.to_string()))
            })
            .collect(),
    };

    let mut entries: Vec<FuturesHeatmapEntryDto> = Vec::new();
    for underlying in underlyings {
        let rows = match reader
            .read_futures_continuous_oi(&underlying, None, resolved.as_of, Some(5))
            .await
        {
            Ok(rows) => rows,
            Err(err) => return port_failure(err),
        };
        let Some(latest) = rows.last() else {
            continue;
        };
        let q = FuturesCycleScanner::classify_session(latest.price_chg_pct, latest.oi_chg_pct);
        let sector = sector_map.get(&underlying.to_ascii_uppercase()).cloned();
        entries.push(FuturesHeatmapEntryDto {
            underlying,
            sector,
            trade_date: latest.trade_date,
            regime: quadrant_slug(q).to_string(),
            basis: Some(latest.basis_pct),
            annualized_carry_pct: Some(latest.annualized_carry_pct),
            oi: latest.oi_contracts,
            oi_change: latest.chg_in_oi,
            price_change_pct: Some(latest.price_chg_pct),
        });
    }

    entries.sort_by(|a, b| a.underlying.cmp(&b.underlying));
    if let Some(ref filter) = resolved.sector {
        entries.retain(|e| {
            e.sector
                .as_deref()
                .is_some_and(|s| s.eq_ignore_ascii_case(filter))
        });
    }

    let mut sector_agg: BTreeMap<String, SectorBuildupSummaryDto> = BTreeMap::new();
    for e in &entries {
        let key = e
            .sector
            .clone()
            .unwrap_or_else(|| "Unclassified".to_string());
        let summary = sector_agg
            .entry(key.clone())
            .or_insert_with(|| SectorBuildupSummaryDto {
                sector: key,
                count: 0,
                long_buildup: 0,
                short_buildup: 0,
                short_covering: 0,
                long_unwinding: 0,
            });
        summary.count += 1;
        match e.regime.as_str() {
            "long_buildup" => summary.long_buildup += 1,
            "short_buildup" => summary.short_buildup += 1,
            "short_covering" => summary.short_covering += 1,
            "long_unwinding" => summary.long_unwinding += 1,
            _ => {}
        }
    }
    let sectors: Vec<SectorBuildupSummaryDto> = sector_agg.into_values().collect();
    if let Some(limit) = resolved.limit {
        entries.truncate(limit);
    }
    let as_of = resolved
        .as_of
        .or_else(|| entries.iter().map(|e| e.trade_date).max());

    success(FuturesHeatmapResponse {
        as_of,
        entries,
        sectors,
    })
}
