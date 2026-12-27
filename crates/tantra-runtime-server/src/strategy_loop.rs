//! Stateful Strategy Loop Evaluation, Bounded Parameter Sweeps, Expiry-Aware
//! F&O/Commodity Hedges, and Real `RuntimeStrategyRunner` Composition Root.
//!
//! Endpoints (served under `/api/v2/studies/strategy-loop/*`):
//! - `POST /studies/strategy-loop/evaluate`
//! - `POST /studies/strategy-loop/sweep`
//! - `POST /studies/strategy-loop/recommend-hedge`

use std::sync::{Arc, OnceLock, Weak};

use async_trait::async_trait;
use axum::extract::State;
use axum::http::StatusCode;
use axum::response::Response;
use chrono::{Duration, NaiveDate};
use serde_json::Value;
use tantra_agent_core::strategy_loop::{
    StrategyHedgeRequest, StrategyLoopEvalRequest, StrategyLoopPort, StrategyLoopPortError,
    StrategyLoopSweepRequest,
};
use tantra_core::InstrumentId;
use tantra_core::rust_decimal::Decimal;
use tantra_market_compute::finance::studies::pipeline::{
    DatedOptionChainSnapshot, HedgeOverlayPolicy, HedgeSynthesisInput, HedgeSynthesizer,
    LoopEvalReport, LoopEvalRequest, OptionChainFilterConfig, OuterBufferStopPolicy,
    ParameterSweepRequest, ParameterSweepRunner, SplitArtifactGuard, StopExitPolicy,
    StopPolicyMode, StrategyLoopKernel, StrategyParameterBounds, StudyBar, SweepCandidateResult,
};
use tantra_market_compute::finance::studies::{
    LiveOptionStrikeQuote, SpreadCostConfig, StudyError,
};
use tantra_market_store::{ChainReader as _, InstrumentChainReader};
use tantra_runtime_api::{
    ErrorCode, ErrorDetail, ExpiryHedgeRequest, ExpiryHedgeResponse, HedgeRecommendationDto,
    LoopEntryTriggerMode, LoopExpiryHorizon, LoopPipelineSpecDto, LoopSessionPreset,
    LoopSessionSnapshotSummaryDto, LoopStopPolicyMode, LoopTimeframe, StopComparisonSummaryDto,
    StrategyLoopRequest, StrategyLoopResponse, StrategySweepRequest, StrategySweepResponse,
    StudyAssetClass, SweepCandidateResultDto,
};
use tantra_runtime_engine::backtest::NseTradingCalendar;

use crate::experimental_analysis::{
    invalid_field, load_daily_study_bars, load_intraday_study_bars, parse_date_range,
    parse_study_instrument_id, read_live_spot, resolve_study_instrument,
};
use crate::market::{failure, success, unprocessable};
use crate::{ApiJson, AppState};
pub(crate) use tantra_runtime_engine::research::strategy_loop::*;
pub(crate) use tantra_runtime_engine::research::strategy_runner::*;
use tantra_runtime_engine::runtime::market_feed::wire::BarAggregation;

// ============================================================================
// 1. Strategy Pipeline Factory & Parameter Validation
// ============================================================================

async fn load_study_bars_for_timeframe(
    state: &AppState,
    canonical_id: &InstrumentId,
    start_date: NaiveDate,
    end_date: NaiveDate,
    timeframe: LoopTimeframe,
) -> Result<Vec<StudyBar>, Response> {
    let bars = match timeframe {
        LoopTimeframe::D1 => {
            let daily =
                load_daily_study_bars(state, canonical_id, start_date, end_date, true).await?;
            daily.iter().map(StudyBar::from).collect::<Vec<_>>()
        }
        LoopTimeframe::M1 => load_intraday_study_bars(
            state,
            canonical_id,
            start_date,
            end_date,
            1,
            BarAggregation::Minute,
        )
        .await
        .iter()
        .map(StudyBar::from)
        .collect(),
        LoopTimeframe::M5 => load_intraday_study_bars(
            state,
            canonical_id,
            start_date,
            end_date,
            5,
            BarAggregation::Minute,
        )
        .await
        .iter()
        .map(StudyBar::from)
        .collect(),
        LoopTimeframe::M15 => load_intraday_study_bars(
            state,
            canonical_id,
            start_date,
            end_date,
            15,
            BarAggregation::Minute,
        )
        .await
        .iter()
        .map(StudyBar::from)
        .collect(),
        LoopTimeframe::H1 => load_intraday_study_bars(
            state,
            canonical_id,
            start_date,
            end_date,
            1,
            BarAggregation::Hour,
        )
        .await
        .iter()
        .map(StudyBar::from)
        .collect(),
    };

    if bars.is_empty() {
        return Err(failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(
                ErrorCode::NotFound,
                format!(
                    "no {} bars available for {} between {} and {}",
                    timeframe.as_str(),
                    canonical_id,
                    start_date,
                    end_date
                ),
            ),
        ));
    }

    Ok(bars)
}

#[allow(clippy::too_many_arguments)]
async fn resolve_pipeline_with_optional_1m(
    state: &AppState,
    canonical_id: &InstrumentId,
    start_date: NaiveDate,
    end_date: NaiveDate,
    strategy_id: &str,
    entry_mode: LoopEntryTriggerMode,
    sl_buffer_atr: Decimal,
    timeframe: LoopTimeframe,
    asset_class: StudyAssetClass,
    session_preset: Option<LoopSessionPreset>,
    filter_overrides: ElephantFilterOverrides,
    fallback: StrategyPipeline,
) -> Result<StrategyPipeline, Response> {
    if !strategy_id
        .trim()
        .to_ascii_lowercase()
        .starts_with("elephant_club")
        || timeframe == LoopTimeframe::M1
        || !timeframe.is_intraday()
    {
        return Ok(fallback);
    }
    let anchor_1m = load_intraday_study_bars(
        state,
        canonical_id,
        start_date,
        end_date,
        1,
        BarAggregation::Minute,
    )
    .await
    .iter()
    .map(StudyBar::from)
    .collect();
    build_strategy_pipeline_with_options(
        strategy_id,
        entry_mode,
        sl_buffer_atr,
        timeframe,
        asset_class,
        session_preset,
        anchor_1m,
        filter_overrides,
    )
    .map_err(unprocessable)
}

async fn load_historical_chain_snapshots(
    state: &AppState,
    canonical_id: &InstrumentId,
    start_date: NaiveDate,
    end_date: NaiveDate,
) -> Vec<DatedOptionChainSnapshot> {
    let underlying = canonical_id.symbol().to_string();
    let from_dt = (start_date - Duration::days(7))
        .and_hms_opt(0, 0, 0)
        .map(|d| d.and_utc());
    let to_dt = end_date.and_hms_opt(23, 59, 59).map(|d| d.and_utc());

    let mut by_date: std::collections::BTreeMap<NaiveDate, DatedOptionChainSnapshot> =
        std::collections::BTreeMap::new();
    for (_src, reader) in state.intraday_chain_readers() {
        let Ok(expiries) = reader.list_intraday_chain_expiries(&underlying).await else {
            continue;
        };
        for exp in expiries
            .into_iter()
            .filter(|e| *e >= start_date - Duration::days(7) && *e <= end_date + Duration::days(45))
            .take(6)
        {
            let Ok(snaps) = reader
                .read_intraday_chain_timeseries(&underlying, exp, from_dt, to_dt)
                .await
            else {
                continue;
            };
            for snap in snaps {
                let d = snap.as_of.date_naive();
                let snap_spot = snap.spot;
                let quotes: Vec<LiveOptionStrikeQuote> = snap
                    .strikes
                    .into_iter()
                    .map(|s| LiveOptionStrikeQuote {
                        option_type: match s.option_type {
                            tantra_core::OptionType::Call => "CE".to_string(),
                            tantra_core::OptionType::Put => "PE".to_string(),
                        },
                        strike: s.strike,
                        expiry: exp,
                        lot_size: Decimal::from(50),
                        bid: None,
                        ask: None,
                        last_price: s.ltp,
                        open_interest: Some(s.open_interest),
                        open_interest_change: Some(s.oi_change),
                        gamma: s.gamma,
                    })
                    .collect();
                if quotes.is_empty() {
                    continue;
                }
                by_date
                    .entry(d)
                    .and_modify(|existing| {
                        existing.spot = existing.spot.or(snap_spot);
                        existing.quotes.extend(quotes.iter().cloned());
                    })
                    .or_insert(DatedOptionChainSnapshot {
                        as_of_date: d,
                        spot: snap_spot,
                        quotes,
                    });
            }
        }
        if !by_date.is_empty() {
            break;
        }
    }
    by_date.into_values().collect()
}

async fn load_live_chain_quotes(
    state: &AppState,
    canonical_id: &InstrumentId,
) -> (Vec<LiveOptionStrikeQuote>, usize) {
    let chain_reader = InstrumentChainReader::new(state.instruments.clone(), state.quotes.clone());
    match chain_reader
        .options_chain(canonical_id, None, Some(200))
        .await
    {
        Ok(contracts) => {
            let quotes: Vec<LiveOptionStrikeQuote> = contracts
                .into_iter()
                .map(|c| LiveOptionStrikeQuote {
                    option_type: match c.option_type {
                        tantra_core::OptionType::Call => "CE".to_string(),
                        tantra_core::OptionType::Put => "PE".to_string(),
                    },
                    strike: c.strike.value(),
                    expiry: c.expiry,
                    lot_size: c.lot_size.value(),
                    bid: c.bid.map(|p| p.value()),
                    ask: c.ask.map(|p| p.value()),
                    last_price: c.last_price.map(|p| p.value()),
                    open_interest: c.open_interest.map(|q| q.value()),
                    open_interest_change: None,
                    gamma: None,
                })
                .collect();
            let count = quotes.len();
            (quotes, count)
        }
        Err(_) => (Vec::new(), 0),
    }
}

fn map_study_err(err: StudyError) -> Response {
    match err {
        StudyError::EmptyBars { symbol } => failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(
                ErrorCode::NotFound,
                format!("no bars available for {symbol}"),
            ),
        ),
        other => unprocessable(invalid_field(
            "strategy_loop",
            "study_error",
            other.to_string(),
        )),
    }
}

// ============================================================================
// 2. Domain -> DTO Conversion & 6-Layer OverlayScene Assembly
// ============================================================================

// ============================================================================
// 3. REST Endpoint Handlers (`/api/v2/studies/strategy-loop/*`)
// ============================================================================

/// `POST /studies/strategy-loop/evaluate`: evaluates any registered strategy pipeline with
/// configurable stop policy, 4-policy stop-hunt benchmark, expiry hedge synthesis, 6-layer
/// `OverlaySceneDto`, and stateful session KPI tracking.
pub(crate) async fn post_evaluate(
    State(state): State<Arc<AppState>>,
    ApiJson(req): ApiJson<StrategyLoopRequest>,
) -> Response {
    let parsed_id = match parse_study_instrument_id(&req.instrument_id) {
        Ok(id) => id,
        Err(detail) => return unprocessable(detail),
    };
    let (start_date, end_date) = match parse_date_range(&req.start_date, &req.end_date) {
        Ok(range) => range,
        Err(detail) => return unprocessable(detail),
    };
    let params = match validate_loop_params(&req) {
        Ok(p) => p,
        Err(detail) => return unprocessable(detail),
    };
    let filter_overrides = ElephantFilterOverrides {
        enable_plus_two_breakouts: req.enable_plus_two_breakouts,
        trend_adx_min: req.trend_adx_min,
        min_opposing_rr: req.min_opposing_rr,
    };
    let pipeline = match build_strategy_pipeline_with_options(
        &req.strategy_id,
        req.entry_trigger_mode,
        params.sl_buffer_atr,
        req.timeframe,
        req.asset_class,
        req.session_preset,
        Vec::new(),
        filter_overrides,
    ) {
        Ok(p) => p,
        Err(detail) => return unprocessable(detail),
    };

    let instrument = match resolve_study_instrument(&state, &parsed_id).await {
        Ok(inst) => inst,
        Err(resp) => return resp,
    };
    let canonical_id = instrument.id().clone();
    let (lot_size, tick_size) = resolve_lot_and_tick(
        &instrument,
        params.lot_size_override,
        params.tick_size_override,
    );

    let raw_bars = match load_study_bars_for_timeframe(
        &state,
        &canonical_id,
        start_date,
        end_date,
        req.timeframe,
    )
    .await
    {
        Ok(b) => b,
        Err(resp) => return resp,
    };

    let pipeline = match resolve_pipeline_with_optional_1m(
        &state,
        &canonical_id,
        start_date,
        end_date,
        &req.strategy_id,
        req.entry_trigger_mode,
        params.sl_buffer_atr,
        req.timeframe,
        req.asset_class,
        req.session_preset,
        filter_overrides,
        pipeline,
    )
    .await
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };

    let (live_chain, live_contract_count) = if req.use_option_chain {
        load_live_chain_quotes(&state, &canonical_id).await
    } else {
        (Vec::new(), 0)
    };
    let option_chain_history = if req.use_option_chain {
        load_historical_chain_snapshots(&state, &canonical_id, start_date, end_date).await
    } else {
        Vec::new()
    };
    let option_chain_filter = OptionChainFilterConfig {
        enabled: req.use_option_chain,
        ..Default::default()
    };
    let live_spot = read_live_spot(&state, &canonical_id).await;
    let domain_asset = to_domain_asset_class(req.asset_class);

    let calendar = match state.lakehouse_root() {
        Some(root) => NseTradingCalendar::from_data_root(root),
        None => NseTradingCalendar::new(),
    };

    let eval_req = LoopEvalRequest {
        strategy_id: pipeline.canonical_strategy_id.to_string(),
        symbol: canonical_id.to_string(),
        asset_class: domain_asset,
        session_preset: pipeline.default_session_preset,
        bars: raw_bars.clone(),
        horizon_bars: params.horizon_bars,
        target_r: params.target_r,
        atr_period: params.atr_period,
        sl_buffer_atr: params.sl_buffer_atr,
        expiry_horizon: to_domain_horizon(req.expiry_horizon),
        spread_cost: params.spread_cost.clone(),
        live_chain: live_chain.clone(),
        option_chain_history,
        option_chain_filter,
    };

    let stop_policy: Box<dyn StopExitPolicy> =
        if req.stop_policy_mode == LoopStopPolicyMode::SweepShield {
            Box::new(build_sweep_shield_policy(
                &req,
                params.sl_buffer_atr,
                matches!(
                    pipeline.canonical_strategy_id,
                    "elephant_edge_v3" | "mammoth_footprint"
                ),
            ))
        } else {
            Box::new(
                OuterBufferStopPolicy::new(params.stop_mode).with_non_overlapping(matches!(
                    pipeline.canonical_strategy_id,
                    "elephant_edge_v3" | "mammoth_footprint"
                )),
            )
        };
    let hedge_policy = HedgeSynthesizer;

    let computed = state
        .compute
        .run(|| {
            let report: LoopEvalReport = StrategyLoopKernel::evaluate(
                &eval_req,
                &calendar,
                pipeline.zone_extractor.as_ref(),
                pipeline.entry_filter.as_ref(),
                stop_policy.as_ref(),
                &hedge_policy,
            )?;
            let cmp = StrategyLoopKernel::compare_stop_policies(
                &eval_req,
                &calendar,
                pipeline.zone_extractor.as_ref(),
                pipeline.entry_filter.as_ref(),
            )?;
            Ok((report, cmp))
        })
        .await;
    let (report, cmp_report) = match computed {
        Err(detail) => return crate::market::error(detail),
        Ok(Err(e)) => return map_study_err(e),
        Ok(Ok(pair)) => pair,
    };

    let clean = SplitArtifactGuard::default().clean(&raw_bars);
    let clean_bars = &clean.adjusted_bars;
    let (spot_price, atr) = latest_spot_and_atr(clean_bars, params.atr_period, live_spot);

    // Re-synthesize hedge with true resolved instrument lot_size, tick_size, live spot & capital
    let domain_hedge = hedge_policy.synthesize(&HedgeSynthesisInput {
        symbol: canonical_id.symbol().to_string(),
        asset_class: domain_asset,
        spot: spot_price,
        atr,
        horizon: to_domain_horizon(req.expiry_horizon),
        direction: report.signals.last().map(|s| s.direction),
        zones: Some(&report.zones),
        penetration: Some(&report.penetration),
        iv_gt_rv: false,
        trap_rate_pct: report.kpis.false_sweep_stop_rate_pct,
        live_chain: &live_chain,
        lot_size,
        tick_size,
        capital: params.capital,
        spread_cost: &params.spread_cost,
    });
    let hedge_dto = map_hedge_dto(&domain_hedge, live_contract_count);

    let (scene, bars) = build_overlay_scene_and_bars(
        pipeline.canonical_strategy_id,
        &canonical_id.to_string(),
        req.timeframe,
        clean_bars,
        params.atr_period,
        &report.zones,
        &report.signals,
        &report.trades,
        params.stop_mode,
        &hedge_dto,
        params.max_chart_bars,
    );

    let kpis_dto = map_kpis(&report.kpis);
    let trade_summaries = map_trade_summaries(clean_bars, &report.signals, &report.trades);

    let actual_start = clean_bars
        .first()
        .map(|b| b.date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| req.start_date.clone());
    let actual_end = clean_bars
        .last()
        .map(|b| b.date.format("%Y-%m-%d").to_string())
        .unwrap_or_else(|| req.end_date.clone());

    let snapshot = LoopSessionSnapshotSummaryDto {
        session_id: String::new(),
        run_seq: 0,
        strategy_id: pipeline.canonical_strategy_id.to_string(),
        symbol: canonical_id.to_string(),
        timeframe: req.timeframe,
        sl_buffer_atr: params.sl_buffer_atr,
        horizon_bars: params.horizon_bars,
        target_r: params.target_r,
        stop_policy_mode: req.stop_policy_mode,
        expiry_horizon: req.expiry_horizon,
        net_avg_realized_r: kpis_dto.net_avg_realized_r,
        win_rate_pct: kpis_dto.win_rate_pct,
        stop_out_rate_pct: kpis_dto.stop_out_rate_pct,
        sharpe_ratio: kpis_dto.sharpe_ratio,
        profit_factor: kpis_dto.net_profit_factor,
    };

    let (session_id, run_seq, previous_run) = state
        .strategy_loops
        .record_run(req.session_id.as_deref(), snapshot);
    let delta_vs_previous = previous_run
        .as_ref()
        .map(|prev| compute_snapshot_delta(&kpis_dto, prev));

    success(StrategyLoopResponse {
        session_id,
        run_seq,
        instrument_id: canonical_id.to_string(),
        symbol: canonical_id.symbol().to_string(),
        exchange: canonical_id.exchange().to_string(),
        asset_class: req.asset_class,
        timeframe: req.timeframe,
        start_date: actual_start,
        end_date: actual_end,
        pipeline: LoopPipelineSpecDto {
            strategy_id: pipeline.canonical_strategy_id.to_string(),
            zone_extractor_id: pipeline.zone_extractor.id().to_string(),
            entry_filter_id: pipeline.entry_filter.id().to_string(),
            stop_policy_id: stop_policy.policy_id(),
            hedge_policy_id: "hedge_synthesizer".to_string(),
        },
        total_bars: report.total_bars,
        splits_adjusted: report.splits_adjusted,
        spot_price,
        atr,
        kpis: kpis_dto,
        penetration: map_penetration(&report.penetration),
        stop_comparison: StopComparisonSummaryDto {
            total_setups: cmp_report.total_setups,
            bullish_setups: cmp_report.bullish_setups,
            bearish_setups: cmp_report.bearish_setups,
            models: cmp_report
                .models
                .iter()
                .map(map_stop_comparison_row)
                .collect(),
            recommended_policy_id: cmp_report.recommended_policy_id,
            verdict_summary: cmp_report.verdict_summary,
        },
        trades: trade_summaries,
        hedge: hedge_dto,
        scene,
        bars,
        previous_run,
        delta_vs_previous,
    })
}

/// `POST /studies/strategy-loop/sweep`: runs bounded IS (70%) / OOS (30%) parameter grid sweep
/// (`<= 64` combinations) with Walk-Forward Efficiency (`WFE %`), Deflated Sharpe Ratio (`DSR`),
/// and baseline-vs-winner 6-layer `OverlaySceneDto` diff.
pub(crate) async fn post_sweep(
    State(state): State<Arc<AppState>>,
    ApiJson(req): ApiJson<StrategySweepRequest>,
) -> Response {
    let parsed_id = match parse_study_instrument_id(&req.base.instrument_id) {
        Ok(id) => id,
        Err(detail) => return unprocessable(detail),
    };
    let (start_date, end_date) = match parse_date_range(&req.base.start_date, &req.base.end_date) {
        Ok(range) => range,
        Err(detail) => return unprocessable(detail),
    };
    let params = match validate_loop_params(&req.base) {
        Ok(p) => p,
        Err(detail) => return unprocessable(detail),
    };

    for &b in &req.bounds.sl_buffer_atr_grid {
        if b < Decimal::ZERO || b > Decimal::from(3) {
            return unprocessable(invalid_field(
                "bounds.sl_buffer_atr_grid",
                "out_of_range",
                "sl_buffer_atr_grid entries must be between 0.00 and 3.00",
            ));
        }
    }
    for &h in &req.bounds.horizon_bars_grid {
        if !(1..=120).contains(&h) {
            return unprocessable(invalid_field(
                "bounds.horizon_bars_grid",
                "out_of_range",
                "horizon_bars_grid entries must be between 1 and 120",
            ));
        }
    }
    for &t in &req.bounds.target_r_grid {
        if t < Decimal::ONE || t > Decimal::from(20) {
            return unprocessable(invalid_field(
                "bounds.target_r_grid",
                "out_of_range",
                "target_r_grid entries must be between 1 and 20",
            ));
        }
    }

    let base_filter_overrides = ElephantFilterOverrides {
        enable_plus_two_breakouts: req.base.enable_plus_two_breakouts,
        trend_adx_min: req.base.trend_adx_min,
        min_opposing_rr: req.base.min_opposing_rr,
    };
    let base_pipeline = match build_strategy_pipeline_with_options(
        &req.base.strategy_id,
        req.base.entry_trigger_mode,
        params.sl_buffer_atr,
        req.base.timeframe,
        req.base.asset_class,
        req.base.session_preset,
        Vec::new(),
        base_filter_overrides,
    ) {
        Ok(p) => p,
        Err(detail) => return unprocessable(detail),
    };

    let instrument = match resolve_study_instrument(&state, &parsed_id).await {
        Ok(inst) => inst,
        Err(resp) => return resp,
    };
    let canonical_id = instrument.id().clone();
    let (lot_size, tick_size) = resolve_lot_and_tick(
        &instrument,
        params.lot_size_override,
        params.tick_size_override,
    );

    let raw_bars = match load_study_bars_for_timeframe(
        &state,
        &canonical_id,
        start_date,
        end_date,
        req.base.timeframe,
    )
    .await
    {
        Ok(b) => b,
        Err(resp) => return resp,
    };

    let (live_chain, live_contract_count) = if req.base.use_option_chain {
        load_live_chain_quotes(&state, &canonical_id).await
    } else {
        (Vec::new(), 0)
    };
    let option_chain_history = if req.base.use_option_chain {
        load_historical_chain_snapshots(&state, &canonical_id, start_date, end_date).await
    } else {
        Vec::new()
    };
    let option_chain_filter = OptionChainFilterConfig {
        enabled: req.base.use_option_chain,
        ..Default::default()
    };
    let live_spot = read_live_spot(&state, &canonical_id).await;
    let domain_asset = to_domain_asset_class(req.base.asset_class);

    let calendar = match state.lakehouse_root() {
        Some(root) => NseTradingCalendar::from_data_root(root),
        None => NseTradingCalendar::new(),
    };

    let base_eval_req = LoopEvalRequest {
        strategy_id: base_pipeline.canonical_strategy_id.to_string(),
        symbol: canonical_id.to_string(),
        asset_class: domain_asset,
        session_preset: base_pipeline.default_session_preset,
        bars: raw_bars.clone(),
        horizon_bars: params.horizon_bars,
        target_r: params.target_r,
        atr_period: params.atr_period,
        sl_buffer_atr: params.sl_buffer_atr,
        expiry_horizon: to_domain_horizon(req.base.expiry_horizon),
        spread_cost: params.spread_cost.clone(),
        live_chain: live_chain.clone(),
        option_chain_history: option_chain_history.clone(),
        option_chain_filter,
    };

    let base_stop_policy = OuterBufferStopPolicy::new(params.stop_mode)
        .with_non_overlapping(base_pipeline.canonical_strategy_id == "elephant_edge_v3");
    let hedge_policy = HedgeSynthesizer;

    let baseline_report = match StrategyLoopKernel::evaluate(
        &base_eval_req,
        &calendar,
        base_pipeline.zone_extractor.as_ref(),
        base_pipeline.entry_filter.as_ref(),
        &base_stop_policy,
        &hedge_policy,
    ) {
        Ok(r) => r,
        Err(e) => return map_study_err(e),
    };

    let sweep_req = ParameterSweepRequest {
        base: base_eval_req.clone(),
        bounds: StrategyParameterBounds {
            sl_buffer_atr_grid: req.bounds.sl_buffer_atr_grid.clone(),
            horizon_bars_grid: req.bounds.horizon_bars_grid.clone(),
            target_r_grid: req.bounds.target_r_grid.clone(),
            max_candidates: req.bounds.max_candidates.unwrap_or(27).clamp(1, 64),
        },
    };

    let sweep_report = match state
        .compute
        .run(|| {
            ParameterSweepRunner::run(
                &sweep_req,
                &calendar,
                base_pipeline.zone_extractor.as_ref(),
                base_pipeline.entry_filter.as_ref(),
                &hedge_policy,
            )
        })
        .await
    {
        Err(detail) => return crate::market::error(detail),
        Ok(Err(e)) => return map_study_err(e),
        Ok(Ok(r)) => r,
    };

    // Winner pipeline evaluated with winner parameters so winner_scene reflects winning SL buffer/horizon/target
    let winner_sl_buf = sweep_report.winner.sl_buffer_atr;
    let winner_stop_mode = if winner_sl_buf.is_zero() {
        StopPolicyMode::BandOuterEdge
    } else {
        StopPolicyMode::OuterAtrBuffer {
            buffer_atr: winner_sl_buf,
        }
    };
    let winner_pipeline = match build_strategy_pipeline_with_options(
        &req.base.strategy_id,
        req.base.entry_trigger_mode,
        winner_sl_buf,
        req.base.timeframe,
        req.base.asset_class,
        req.base.session_preset,
        Vec::new(),
        base_filter_overrides,
    ) {
        Ok(p) => p,
        Err(detail) => return unprocessable(detail),
    };
    let winner_eval_req = LoopEvalRequest {
        strategy_id: winner_pipeline.canonical_strategy_id.to_string(),
        symbol: canonical_id.to_string(),
        asset_class: domain_asset,
        session_preset: winner_pipeline.default_session_preset,
        bars: raw_bars.clone(),
        horizon_bars: sweep_report.winner.horizon_bars,
        target_r: sweep_report.winner.target_r,
        atr_period: params.atr_period,
        sl_buffer_atr: winner_sl_buf,
        expiry_horizon: to_domain_horizon(req.base.expiry_horizon),
        spread_cost: params.spread_cost.clone(),
        live_chain: live_chain.clone(),
        option_chain_history,
        option_chain_filter,
    };
    let winner_stop_policy = OuterBufferStopPolicy::new(winner_stop_mode)
        .with_non_overlapping(winner_pipeline.canonical_strategy_id == "elephant_edge_v3");
    let winner_report = match StrategyLoopKernel::evaluate(
        &winner_eval_req,
        &calendar,
        winner_pipeline.zone_extractor.as_ref(),
        winner_pipeline.entry_filter.as_ref(),
        &winner_stop_policy,
        &hedge_policy,
    ) {
        Ok(r) => r,
        Err(e) => return map_study_err(e),
    };

    let clean = SplitArtifactGuard::default().clean(&raw_bars);
    let clean_bars = &clean.adjusted_bars;
    let (spot_price, atr) = latest_spot_and_atr(clean_bars, params.atr_period, live_spot);

    // Re-synthesize candidate hedges with real resolved lot_size / tick_size / capital
    let synthesize_for_candidate = |cand: &SweepCandidateResult| -> HedgeRecommendationDto {
        let h = hedge_policy.synthesize(&HedgeSynthesisInput {
            symbol: canonical_id.symbol().to_string(),
            asset_class: domain_asset,
            spot: spot_price,
            atr,
            horizon: to_domain_horizon(req.base.expiry_horizon),
            direction: winner_report.signals.last().map(|s| s.direction),
            zones: Some(&winner_report.zones),
            penetration: Some(&winner_report.penetration),
            iv_gt_rv: false,
            trap_rate_pct: cand.full_kpis.false_sweep_stop_rate_pct,
            live_chain: &live_chain,
            lot_size,
            tick_size,
            capital: params.capital,
            spread_cost: &params.spread_cost,
        });
        map_hedge_dto(&h, live_contract_count)
    };

    let candidates_dto: Vec<SweepCandidateResultDto> = sweep_report
        .candidates
        .iter()
        .map(|c| SweepCandidateResultDto {
            candidate_index: c.candidate_index,
            sl_buffer_atr: c.sl_buffer_atr,
            horizon_bars: c.horizon_bars,
            target_r: c.target_r,
            full_kpis: map_kpis(&c.full_kpis),
            is_kpis: map_kpis(&c.is_kpis),
            oos_kpis: map_kpis(&c.oos_kpis),
            walk_forward_efficiency_pct: c.walk_forward_efficiency_pct,
            deflated_sharpe_ratio: c.deflated_sharpe_ratio,
            hedge: synthesize_for_candidate(c),
        })
        .collect();

    let winner_dto = candidates_dto[0].clone();
    let baseline_kpis = map_kpis(&baseline_report.kpis);
    let delta_winner_vs_baseline = compute_kpi_delta(&winner_dto.full_kpis, &baseline_kpis);

    let baseline_hedge = map_hedge_dto(
        &hedge_policy.synthesize(&HedgeSynthesisInput {
            symbol: canonical_id.symbol().to_string(),
            asset_class: domain_asset,
            spot: spot_price,
            atr,
            horizon: to_domain_horizon(req.base.expiry_horizon),
            direction: baseline_report.signals.last().map(|s| s.direction),
            zones: Some(&baseline_report.zones),
            penetration: Some(&baseline_report.penetration),
            iv_gt_rv: false,
            trap_rate_pct: baseline_report.kpis.false_sweep_stop_rate_pct,
            live_chain: &live_chain,
            lot_size,
            tick_size,
            capital: params.capital,
            spread_cost: &params.spread_cost,
        }),
        live_contract_count,
    );

    let (baseline_scene, bars) = build_overlay_scene_and_bars(
        base_pipeline.canonical_strategy_id,
        &canonical_id.to_string(),
        req.base.timeframe,
        clean_bars,
        params.atr_period,
        &baseline_report.zones,
        &baseline_report.signals,
        &baseline_report.trades,
        params.stop_mode,
        &baseline_hedge,
        params.max_chart_bars,
    );

    let (winner_scene, _) = build_overlay_scene_and_bars(
        winner_pipeline.canonical_strategy_id,
        &canonical_id.to_string(),
        req.base.timeframe,
        clean_bars,
        params.atr_period,
        &winner_report.zones,
        &winner_report.signals,
        &winner_report.trades,
        winner_stop_mode,
        &winner_dto.hedge,
        params.max_chart_bars,
    );

    let snapshot = LoopSessionSnapshotSummaryDto {
        session_id: String::new(),
        run_seq: 0,
        strategy_id: winner_pipeline.canonical_strategy_id.to_string(),
        symbol: canonical_id.to_string(),
        timeframe: req.base.timeframe,
        sl_buffer_atr: winner_dto.sl_buffer_atr,
        horizon_bars: winner_dto.horizon_bars,
        target_r: winner_dto.target_r,
        stop_policy_mode: if winner_dto.sl_buffer_atr.is_zero() {
            LoopStopPolicyMode::BandOuterEdge
        } else {
            LoopStopPolicyMode::OuterAtrBuffer
        },
        expiry_horizon: req.base.expiry_horizon,
        net_avg_realized_r: winner_dto.full_kpis.net_avg_realized_r,
        win_rate_pct: winner_dto.full_kpis.win_rate_pct,
        stop_out_rate_pct: winner_dto.full_kpis.stop_out_rate_pct,
        sharpe_ratio: winner_dto.full_kpis.sharpe_ratio,
        profit_factor: winner_dto.full_kpis.net_profit_factor,
    };
    let (session_id, run_seq, _) = state
        .strategy_loops
        .record_run(req.base.session_id.as_deref(), snapshot);

    success(StrategySweepResponse {
        session_id,
        run_seq,
        instrument_id: canonical_id.to_string(),
        symbol: canonical_id.symbol().to_string(),
        strategy_id: winner_pipeline.canonical_strategy_id.to_string(),
        timeframe: req.base.timeframe,
        trial_count: sweep_report.trial_count,
        candidates: candidates_dto,
        winner: winner_dto,
        baseline_kpis,
        delta_winner_vs_baseline,
        baseline_scene,
        winner_scene,
        bars,
    })
}

/// `POST /studies/strategy-loop/recommend-hedge`: synthesizes Day / Weekly / Monthly /
/// CommodityCycle F&O hedges anchored on extracted strategy zones, outer-buffer stop tails,
/// and live `ChainReader` option quotes (falling back honestly to `"theoretical_model"`).
pub(crate) async fn post_recommend_hedge(
    State(state): State<Arc<AppState>>,
    ApiJson(req): ApiJson<ExpiryHedgeRequest>,
) -> Response {
    let parsed_id = match parse_study_instrument_id(&req.instrument_id) {
        Ok(id) => id,
        Err(detail) => return unprocessable(detail),
    };

    let default_end = state.clock.now().date_naive();
    let default_start = default_end - Duration::days(180);
    let end_str = req
        .end_date
        .clone()
        .unwrap_or_else(|| default_end.format("%Y-%m-%d").to_string());
    let start_str = req
        .start_date
        .clone()
        .unwrap_or_else(|| default_start.format("%Y-%m-%d").to_string());
    let (start_date, end_date) = match parse_date_range(&start_str, &end_str) {
        Ok(range) => range,
        Err(detail) => return unprocessable(detail),
    };

    let sl_buffer_atr = req.sl_buffer_atr.unwrap_or_else(|| Decimal::new(25, 2));
    if sl_buffer_atr < Decimal::ZERO || sl_buffer_atr > Decimal::from(3) {
        return unprocessable(invalid_field(
            "sl_buffer_atr",
            "out_of_range",
            "sl_buffer_atr must be between 0.00 and 3.00",
        ));
    }
    let horizon_bars = req
        .horizon_bars
        .unwrap_or(if req.timeframe.is_intraday() { 12 } else { 5 });
    if !(1..=120).contains(&horizon_bars) {
        return unprocessable(invalid_field(
            "horizon_bars",
            "out_of_range",
            "horizon_bars must be between 1 and 120",
        ));
    }
    let atr_period = req.atr_period.unwrap_or(14);
    if !(2..=100).contains(&atr_period) {
        return unprocessable(invalid_field(
            "atr_period",
            "out_of_range",
            "atr_period must be between 2 and 100",
        ));
    }
    let spread_slippage_bps = req.spread_slippage_bps.unwrap_or_else(|| Decimal::from(2));
    if spread_slippage_bps < Decimal::ZERO || spread_slippage_bps > Decimal::from(500) {
        return unprocessable(invalid_field(
            "spread_slippage_bps",
            "out_of_range",
            "spread_slippage_bps must be between 0 and 500",
        ));
    }
    let capital = req.capital.unwrap_or_else(|| Decimal::from(500_000));
    if capital <= Decimal::ZERO {
        return unprocessable(invalid_field(
            "capital",
            "out_of_range",
            "capital must be positive",
        ));
    }

    let strategy_id = req.strategy_id.as_deref().unwrap_or("elephant_edge_v3");
    let pipeline = match build_strategy_pipeline(
        strategy_id,
        LoopEntryTriggerMode::Auto,
        sl_buffer_atr,
        req.timeframe,
        req.asset_class,
        None,
    ) {
        Ok(p) => p,
        Err(detail) => return unprocessable(detail),
    };

    let instrument = match resolve_study_instrument(&state, &parsed_id).await {
        Ok(inst) => inst,
        Err(resp) => return resp,
    };
    let canonical_id = instrument.id().clone();
    let (lot_size, tick_size) = resolve_lot_and_tick(&instrument, req.lot_size, req.tick_size);

    let raw_bars = match load_study_bars_for_timeframe(
        &state,
        &canonical_id,
        start_date,
        end_date,
        req.timeframe,
    )
    .await
    {
        Ok(b) => b,
        Err(resp) => return resp,
    };

    let pipeline = match resolve_pipeline_with_optional_1m(
        &state,
        &canonical_id,
        start_date,
        end_date,
        strategy_id,
        LoopEntryTriggerMode::Auto,
        sl_buffer_atr,
        req.timeframe,
        req.asset_class,
        None,
        ElephantFilterOverrides::default(),
        pipeline,
    )
    .await
    {
        Ok(p) => p,
        Err(resp) => return resp,
    };

    let (live_chain, live_contract_count) = load_live_chain_quotes(&state, &canonical_id).await;
    let live_spot = read_live_spot(&state, &canonical_id).await;
    let domain_asset = to_domain_asset_class(req.asset_class);
    let spread_cost = SpreadCostConfig {
        mode: tantra_market_compute::finance::studies::RollBasisMode::NetAfterSpreadAndCosts,
        spread_slippage_bps,
        futures_roll_basis_bps: Decimal::ZERO,
        include_statutory_costs: req.include_statutory_costs,
    };

    let calendar = match state.lakehouse_root() {
        Some(root) => NseTradingCalendar::from_data_root(root),
        None => NseTradingCalendar::new(),
    };

    let eval_req = LoopEvalRequest {
        strategy_id: pipeline.canonical_strategy_id.to_string(),
        symbol: canonical_id.to_string(),
        asset_class: domain_asset,
        session_preset: pipeline.default_session_preset,
        bars: raw_bars.clone(),
        horizon_bars,
        target_r: Decimal::from(3),
        atr_period,
        sl_buffer_atr,
        expiry_horizon: to_domain_horizon(req.expiry_horizon),
        spread_cost: spread_cost.clone(),
        live_chain: live_chain.clone(),
        option_chain_history: Vec::new(),
        option_chain_filter: Default::default(),
    };

    let stop_policy = OuterBufferStopPolicy::new(StopPolicyMode::OuterAtrBuffer {
        buffer_atr: sl_buffer_atr,
    });
    let hedge_policy = HedgeSynthesizer;

    let computed = state
        .compute
        .run(|| {
            let report = match StrategyLoopKernel::evaluate(
                &eval_req,
                &calendar,
                pipeline.zone_extractor.as_ref(),
                pipeline.entry_filter.as_ref(),
                &stop_policy,
                &hedge_policy,
            ) {
                Ok(r) => r,
                Err(e) => return Err(e),
            };

            let clean = SplitArtifactGuard::default().clean(&raw_bars);
            let clean_bars = &clean.adjusted_bars;
            let (spot_price, atr) = latest_spot_and_atr(clean_bars, atr_period, live_spot);

            let resolved_dir = req
                .direction
                .map(to_domain_dir)
                .or_else(|| report.signals.last().map(|s| s.direction));

            let synthesize_for = |horizon: LoopExpiryHorizon| -> HedgeRecommendationDto {
                let h = hedge_policy.synthesize(&HedgeSynthesisInput {
                    symbol: canonical_id.symbol().to_string(),
                    asset_class: domain_asset,
                    spot: spot_price,
                    atr,
                    horizon: to_domain_horizon(horizon),
                    direction: resolved_dir,
                    zones: Some(&report.zones),
                    penetration: Some(&report.penetration),
                    iv_gt_rv: req.iv_gt_rv,
                    trap_rate_pct: report.kpis.false_sweep_stop_rate_pct,
                    live_chain: &live_chain,
                    lot_size,
                    tick_size,
                    capital,
                    spread_cost: &spread_cost,
                });
                map_hedge_dto(&h, live_contract_count)
            };

            let recommended = synthesize_for(req.expiry_horizon);
            let all_horizons = vec![
                synthesize_for(LoopExpiryHorizon::Day),
                synthesize_for(LoopExpiryHorizon::Weekly),
                synthesize_for(LoopExpiryHorizon::Monthly),
                synthesize_for(LoopExpiryHorizon::CommodityCycle),
            ];

            let x1 = clean_bars.len().min(300).saturating_sub(1);
            let x0 = x1.saturating_sub(20).min(x1);
            let hedges = build_hedge_overlays(&recommended, x0, x1);
            Ok((
                spot_price,
                atr,
                resolved_dir,
                recommended,
                all_horizons,
                hedges,
            ))
        })
        .await;
    let (spot_price, atr, resolved_dir, recommended, all_horizons, hedges) = match computed {
        Err(detail) => return crate::market::error(detail),
        Ok(Err(e)) => return map_study_err(e),
        Ok(Ok(out)) => out,
    };

    success(ExpiryHedgeResponse {
        instrument_id: canonical_id.to_string(),
        symbol: canonical_id.symbol().to_string(),
        exchange: canonical_id.exchange().to_string(),
        spot_price,
        atr,
        direction: resolved_dir.map(from_domain_dir),
        live_chain_available: live_contract_count > 0,
        live_contract_count,
        recommended,
        all_horizons,
        hedges,
    })
}

// ============================================================================
// 4. Real RuntimeStrategyRunner (Replaces DefaultStrategyRunner Stubs)
// ============================================================================

/// In-process [`StrategyLoopPort`] that invokes the `/studies/strategy-loop/*` handlers
/// directly (no HTTP hop). Holds a *weak*, late-bound `AppState` handle: `AppState` owns the
/// `ChatRuntime`, which owns the tool registry, which owns this port, so a strong `Arc` would
/// form a reference cycle. The cell is filled by `ChatRuntime::bind_state` when the router is
/// built (root plan 0015 T21.6 / agent plan 0018).
pub struct RuntimeStrategyLoopPort {
    state: Arc<OnceLock<Weak<AppState>>>,
}

/// Upper bound on a handler response body read by the port.
const PORT_MAX_BODY_BYTES: usize = 32 * 1024 * 1024;

impl RuntimeStrategyLoopPort {
    /// Creates a port over a late-bound state cell.
    pub fn new(cell: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { state: cell }
    }

    fn state(&self) -> Result<Arc<AppState>, StrategyLoopPortError> {
        self.state.get().and_then(Weak::upgrade).ok_or_else(|| {
            StrategyLoopPortError::unavailable("strategy loop engine not bound to a running server")
        })
    }

    pub(crate) fn convert<A: serde::Serialize, R: serde::de::DeserializeOwned>(
        req: &A,
    ) -> Result<R, StrategyLoopPortError> {
        let v = serde_json::to_value(req)
            .map_err(|e| StrategyLoopPortError::invalid_request(e.to_string()))?;
        serde_json::from_value(v).map_err(|e| StrategyLoopPortError::invalid_request(e.to_string()))
    }

    pub(crate) async fn unwrap_response(resp: Response) -> Result<Value, StrategyLoopPortError> {
        let status = resp.status();
        let bytes = axum::body::to_bytes(resp.into_body(), PORT_MAX_BODY_BYTES)
            .await
            .map_err(|e| StrategyLoopPortError::upstream(format!("response body: {e}")))?;
        let mut body: Value = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        if status.is_success() {
            return match body.get_mut("data") {
                Some(data) => Ok(data.take()),
                None => Err(StrategyLoopPortError::upstream(
                    "strategy loop response missing `data`",
                )),
            };
        }
        let message = body
            .pointer("/error/message")
            .and_then(Value::as_str)
            .map(str::to_owned)
            .unwrap_or_else(|| status.to_string());
        Err(match status.as_u16() {
            400 | 422 => StrategyLoopPortError::invalid_request(message),
            404 => StrategyLoopPortError::not_found(message),
            429 => StrategyLoopPortError::busy(message),
            503 => StrategyLoopPortError::unavailable(message),
            408 | 504 => StrategyLoopPortError::timeout(message),
            _ => StrategyLoopPortError::upstream(message),
        })
    }
}

#[async_trait]
impl StrategyLoopPort for RuntimeStrategyLoopPort {
    async fn evaluate(&self, req: StrategyLoopEvalRequest) -> Result<Value, StrategyLoopPortError> {
        let state = self.state()?;
        let rt: StrategyLoopRequest = Self::convert(&req)?;
        Self::unwrap_response(post_evaluate(State(state), crate::ApiJson(rt)).await).await
    }

    async fn sweep(&self, req: StrategyLoopSweepRequest) -> Result<Value, StrategyLoopPortError> {
        let state = self.state()?;
        let rt: StrategySweepRequest = Self::convert(&req)?;
        Self::unwrap_response(post_sweep(State(state), crate::ApiJson(rt)).await).await
    }

    async fn recommend_hedge(
        &self,
        req: StrategyHedgeRequest,
    ) -> Result<Value, StrategyLoopPortError> {
        let state = self.state()?;
        let rt: ExpiryHedgeRequest = Self::convert(&req)?;
        Self::unwrap_response(post_recommend_hedge(State(state), crate::ApiJson(rt)).await).await
    }
}
