//! Pure strategy-loop pipeline factory, parameter validation and domain -> DTO overlay assembly
//! (moved out of the REST `strategy_loop` handlers, plan 0026 Phase 4 S2).

use std::collections::HashMap;

use tantra_core::rust_decimal::Decimal;
use tantra_market_compute::finance::studies::SpreadCostConfig;
use tantra_market_compute::finance::studies::pipeline::{
    CandlePatternClassifier, ElephantClub1mExtractor, ElephantFootprintExtractor,
    ElephantFootprintSignalFilter, ElephantZonesExtractor, EntrySignal, EntrySignalPrimitive,
    IndicatorPrimitive, IndicatorSpec, Orb15Extractor, OrbBreakoutEntryFilter,
    OuterBufferStopPolicy, PenetrationDistribution, RejectionWickFilter, SeparatedZoneBuilder,
    SessionPreset as DomainSessionPreset, SignalDirection, SimulatedTrade,
    StandardIndicatorEvaluator, StopComparisonRow, StopPolicyMode, StrategyKpis, StudyBar,
    SweepShieldStopPolicy, ZoneExtractionOutput, ZoneExtractor, ZoneTouchEntryFilter,
};
use tantra_runtime_api::{
    ChartPointDto, ChartSeriesDto, ErrorDetail, HedgeLegSideDto, HedgeLevelOverlayDto,
    HedgeOptionKindDto, HedgeRecommendationDto, HintAnnotationDto, HintMetricDto, HintSeverityDto,
    LevelLineDto, LevelLineStyleDto, LoopBarDto, LoopEntryTriggerMode, LoopSessionPreset,
    LoopSessionSnapshotSummaryDto, LoopStopPolicyMode, LoopTimeframe, MarkerKindDto, MarkerSideDto,
    OverlaySceneDto, PenetrationDistributionDto, SceneLayerMaskDto, SignalMarkerDto,
    StopComparisonRowDto, StopKindDto, StopLineDto, StrategyLoopKpisDto, StrategyLoopRequest,
    StrategyTradeSummaryDto, StudyAssetClass, SweepKpiDeltaDto, TradeConnectorRayDto, ZoneBandDto,
};

// ============================================================================
use super::strategy_runner::*;

pub struct StrategyPipeline {
    pub canonical_strategy_id: &'static str,
    pub zone_extractor: Box<dyn ZoneExtractor>,
    pub entry_filter: Box<dyn EntrySignalPrimitive>,
    pub default_session_preset: DomainSessionPreset,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct ElephantFilterOverrides {
    pub enable_plus_two_breakouts: Option<bool>,
    pub trend_adx_min: Option<Decimal>,
    pub min_opposing_rr: Option<Decimal>,
}

fn build_footprint_filter(overrides: ElephantFilterOverrides) -> ElephantFootprintSignalFilter {
    let mut filter = ElephantFootprintSignalFilter::default();
    if let Some(p2) = overrides.enable_plus_two_breakouts {
        filter.enable_plus_two_breakouts = p2;
    }
    if let Some(adx) = overrides.trend_adx_min {
        filter.trend_adx_min = adx;
    }
    if let Some(rr) = overrides.min_opposing_rr {
        filter.min_opposing_rr = rr;
    }
    filter
}

pub fn build_strategy_pipeline(
    strategy_id: &str,
    entry_mode: LoopEntryTriggerMode,
    sl_buffer_atr: Decimal,
    timeframe: LoopTimeframe,
    asset_class: StudyAssetClass,
    session_override: Option<LoopSessionPreset>,
) -> Result<StrategyPipeline, ErrorDetail> {
    build_strategy_pipeline_with_options(
        strategy_id,
        entry_mode,
        sl_buffer_atr,
        timeframe,
        asset_class,
        session_override,
        Vec::new(),
        ElephantFilterOverrides::default(),
    )
}

pub fn build_strategy_pipeline_with_anchor_1m(
    strategy_id: &str,
    entry_mode: LoopEntryTriggerMode,
    sl_buffer_atr: Decimal,
    timeframe: LoopTimeframe,
    asset_class: StudyAssetClass,
    session_override: Option<LoopSessionPreset>,
    anchor_bars_1m: Vec<StudyBar>,
) -> Result<StrategyPipeline, ErrorDetail> {
    build_strategy_pipeline_with_options(
        strategy_id,
        entry_mode,
        sl_buffer_atr,
        timeframe,
        asset_class,
        session_override,
        anchor_bars_1m,
        ElephantFilterOverrides::default(),
    )
}

#[allow(clippy::too_many_arguments)]
pub fn build_strategy_pipeline_with_options(
    strategy_id: &str,
    entry_mode: LoopEntryTriggerMode,
    sl_buffer_atr: Decimal,
    timeframe: LoopTimeframe,
    asset_class: StudyAssetClass,
    session_override: Option<LoopSessionPreset>,
    anchor_bars_1m: Vec<StudyBar>,
    filter_overrides: ElephantFilterOverrides,
) -> Result<StrategyPipeline, ErrorDetail> {
    let norm = strategy_id.trim().to_ascii_lowercase();
    let default_preset = match session_override {
        Some(p) => to_domain_session_preset(p),
        None => {
            if !timeframe.is_intraday() {
                DomainSessionPreset::DailyMonthly
            } else {
                match asset_class {
                    StudyAssetClass::Commodity => DomainSessionPreset::McxCommodity,
                    StudyAssetClass::Forex => DomainSessionPreset::FxSession,
                    _ => DomainSessionPreset::NseSep2025Expiry,
                }
            }
        }
    };

    match norm.as_str() {
        "elephant_edge_v4" | "elephant_edge_v3" | "elephant_edge" | "elephant_footprint" | "ee"
        | "ee_plus" | "ee+" => {
            let (zone_extractor, entry_filter): (
                Box<dyn ZoneExtractor>,
                Box<dyn EntrySignalPrimitive>,
            ) = match entry_mode {
                LoopEntryTriggerMode::ZoneTouchClose => (
                    Box::new(
                        ElephantZonesExtractor::default()
                            .with_rolling_window(20)
                            .with_symmetric_percentiles()
                            .with_sl_buffer_atr(sl_buffer_atr),
                    ),
                    Box::new(ZoneTouchEntryFilter),
                ),
                LoopEntryTriggerMode::RejectionWick => (
                    Box::new(
                        ElephantZonesExtractor::default()
                            .with_rolling_window(20)
                            .with_symmetric_percentiles()
                            .with_sl_buffer_atr(sl_buffer_atr),
                    ),
                    Box::new(RejectionWickFilter::default()),
                ),
                LoopEntryTriggerMode::OrbBreakout => (
                    Box::new(
                        ElephantFootprintExtractor::default().with_sl_buffer_atr(sl_buffer_atr),
                    ),
                    Box::new(OrbBreakoutEntryFilter),
                ),
                LoopEntryTriggerMode::MammothFootprint => (
                    Box::new(
                        ElephantFootprintExtractor::default().with_sl_buffer_atr(sl_buffer_atr),
                    ),
                    Box::new(CandlePatternClassifier::default()),
                ),
                LoopEntryTriggerMode::Auto => (
                    Box::new(
                        ElephantFootprintExtractor::default().with_sl_buffer_atr(sl_buffer_atr),
                    ),
                    Box::new(build_footprint_filter(filter_overrides)),
                ),
            };
            Ok(StrategyPipeline {
                canonical_strategy_id: "elephant_edge_v3",
                zone_extractor,
                entry_filter,
                default_session_preset: default_preset,
            })
        }
        "elephant_club_1m"
        | "elephant_club"
        | "ee_club_1m"
        | "elephant_club_ore"
        | "elephant_club_percentile"
        | "elephant_club_pdhl" => {
            let base = match norm.as_str() {
                "elephant_club_percentile" => ElephantClub1mExtractor::percentile_1m(20),
                "elephant_club_pdhl" => ElephantClub1mExtractor::pdhl_1m(),
                _ => ElephantClub1mExtractor::ore_1m(),
            }
            .with_sl_buffer_atr(sl_buffer_atr)
            .with_anchor_bars_1m(anchor_bars_1m);
            let entry_filter: Box<dyn EntrySignalPrimitive> = match entry_mode {
                LoopEntryTriggerMode::ZoneTouchClose => Box::new(ZoneTouchEntryFilter),
                LoopEntryTriggerMode::RejectionWick => Box::new(RejectionWickFilter::default()),
                LoopEntryTriggerMode::OrbBreakout => Box::new(OrbBreakoutEntryFilter),
                LoopEntryTriggerMode::MammothFootprint => {
                    Box::new(CandlePatternClassifier::default())
                }
                LoopEntryTriggerMode::Auto => Box::new(build_footprint_filter(filter_overrides)),
            };
            Ok(StrategyPipeline {
                canonical_strategy_id: "elephant_edge_v3",
                zone_extractor: Box::new(base),
                entry_filter,
                default_session_preset: default_preset,
            })
        }
        "orb_15" | "orb15" | "opening_range_breakout" => {
            let entry_filter: Box<dyn EntrySignalPrimitive> = match entry_mode {
                LoopEntryTriggerMode::ZoneTouchClose => Box::new(ZoneTouchEntryFilter),
                LoopEntryTriggerMode::RejectionWick => Box::new(RejectionWickFilter::default()),
                LoopEntryTriggerMode::MammothFootprint => {
                    Box::new(CandlePatternClassifier::default())
                }
                LoopEntryTriggerMode::Auto | LoopEntryTriggerMode::OrbBreakout => {
                    Box::new(OrbBreakoutEntryFilter)
                }
            };
            Ok(StrategyPipeline {
                canonical_strategy_id: "orb_15",
                zone_extractor: Box::new(Orb15Extractor {
                    opening_range_minutes: 15,
                    sl_buffer_atr,
                }),
                entry_filter,
                default_session_preset: default_preset,
            })
        }
        "mammoth_footprint" | "mammoth" => {
            let entry_filter: Box<dyn EntrySignalPrimitive> = match entry_mode {
                LoopEntryTriggerMode::ZoneTouchClose => Box::new(ZoneTouchEntryFilter),
                LoopEntryTriggerMode::RejectionWick => Box::new(RejectionWickFilter::default()),
                LoopEntryTriggerMode::OrbBreakout => Box::new(OrbBreakoutEntryFilter),
                LoopEntryTriggerMode::Auto | LoopEntryTriggerMode::MammothFootprint => {
                    Box::new(CandlePatternClassifier::default())
                }
            };
            Ok(StrategyPipeline {
                canonical_strategy_id: "mammoth_footprint",
                zone_extractor: Box::new(SeparatedZoneBuilder::default()),
                entry_filter,
                default_session_preset: default_preset,
            })
        }
        _ => Err(invalid_field(
            "strategy_id",
            "unknown_strategy_id",
            format!(
                "unsupported strategy_id {strategy_id:?}; expected \"elephant_edge_v3\", \"mammoth_footprint\", or \"orb_15\""
            ),
        )),
    }
}

pub struct ValidatedLoopParams {
    pub sl_buffer_atr: Decimal,
    pub horizon_bars: usize,
    pub target_r: Decimal,
    pub atr_period: usize,
    pub stop_mode: StopPolicyMode,
    pub spread_cost: SpreadCostConfig,
    pub lot_size_override: Option<Decimal>,
    pub tick_size_override: Option<Decimal>,
    pub capital: Decimal,
    pub max_chart_bars: usize,
}

pub fn validate_loop_params(req: &StrategyLoopRequest) -> Result<ValidatedLoopParams, ErrorDetail> {
    let sl_buffer_atr = req.sl_buffer_atr.unwrap_or_else(|| Decimal::new(25, 2));
    if sl_buffer_atr < Decimal::ZERO || sl_buffer_atr > Decimal::from(3) {
        return Err(invalid_field(
            "sl_buffer_atr",
            "out_of_range",
            "sl_buffer_atr must be between 0.00 and 3.00 ATR",
        ));
    }

    let default_horizon = if req.timeframe.is_intraday() { 12 } else { 5 };
    let horizon_bars = req.horizon_bars.unwrap_or(default_horizon);
    if !(1..=120).contains(&horizon_bars) {
        return Err(invalid_field(
            "horizon_bars",
            "out_of_range",
            "horizon_bars must be between 1 and 120",
        ));
    }

    let target_r = req.target_r.unwrap_or_else(|| Decimal::from(3));
    if target_r < Decimal::ONE || target_r > Decimal::from(20) {
        return Err(invalid_field(
            "target_r",
            "out_of_range",
            "target_r must be between 1 and 20",
        ));
    }

    let atr_period = req.atr_period.unwrap_or(14);
    if !(2..=100).contains(&atr_period) {
        return Err(invalid_field(
            "atr_period",
            "out_of_range",
            "atr_period must be between 2 and 100",
        ));
    }

    let spread_slippage_bps = req.spread_slippage_bps.unwrap_or_else(|| Decimal::from(2));
    if spread_slippage_bps < Decimal::ZERO || spread_slippage_bps > Decimal::from(500) {
        return Err(invalid_field(
            "spread_slippage_bps",
            "out_of_range",
            "spread_slippage_bps must be between 0 and 500 bps",
        ));
    }

    let futures_roll_basis_bps = req.futures_roll_basis_bps.unwrap_or(Decimal::ZERO);
    if futures_roll_basis_bps < Decimal::from(-500) || futures_roll_basis_bps > Decimal::from(500) {
        return Err(invalid_field(
            "futures_roll_basis_bps",
            "out_of_range",
            "futures_roll_basis_bps must be between -500 and 500 bps",
        ));
    }

    let stop_mode = match req.stop_policy_mode {
        LoopStopPolicyMode::TightCenterLine => StopPolicyMode::TightCenterLine,
        LoopStopPolicyMode::BandOuterEdge => StopPolicyMode::BandOuterEdge,
        LoopStopPolicyMode::OuterAtrBuffer => StopPolicyMode::OuterAtrBuffer {
            buffer_atr: sl_buffer_atr,
        },
        LoopStopPolicyMode::PercentileShield => StopPolicyMode::PercentileShield {
            buffer_atr: sl_buffer_atr.clamp(Decimal::new(10, 2), Decimal::new(150, 2)),
        },
        LoopStopPolicyMode::FixedHorizon => StopPolicyMode::FixedHorizon,
        LoopStopPolicyMode::PartialAndTrail => {
            let partial_r = req.partial_r.unwrap_or_else(|| Decimal::from(2));
            let runner_r = req.runner_r.unwrap_or_else(|| Decimal::from(5));
            if partial_r < Decimal::ONE {
                return Err(invalid_field(
                    "partial_r",
                    "out_of_range",
                    "partial_r must be >= 1",
                ));
            }
            if runner_r < partial_r {
                return Err(invalid_field(
                    "runner_r",
                    "out_of_range",
                    "runner_r must be >= partial_r",
                ));
            }
            StopPolicyMode::PartialAndTrail {
                partial_r,
                runner_r,
            }
        }
        LoopStopPolicyMode::TimeStop => {
            let ts_bars = req.time_stop_bars.unwrap_or(horizon_bars);
            if !(1..=120).contains(&ts_bars) {
                return Err(invalid_field(
                    "time_stop_bars",
                    "out_of_range",
                    "time_stop_bars must be between 1 and 120",
                ));
            }
            StopPolicyMode::TimeStop { bars: ts_bars }
        }
        LoopStopPolicyMode::SweepShield => StopPolicyMode::OuterAtrBuffer {
            buffer_atr: sl_buffer_atr,
        },
    };

    let capital = req.capital.unwrap_or_else(|| Decimal::from(500_000));
    if capital <= Decimal::ZERO {
        return Err(invalid_field(
            "capital",
            "out_of_range",
            "capital must be positive",
        ));
    }

    let max_chart_bars = req.max_chart_bars.unwrap_or(300).clamp(20, 1500);

    if let Some(adx) = req.trend_adx_min
        && (adx < Decimal::ZERO || adx > Decimal::from(60))
    {
        return Err(invalid_field(
            "trend_adx_min",
            "out_of_range",
            "trend_adx_min must be between 0 and 60",
        ));
    }
    if let Some(rr) = req.min_opposing_rr
        && (rr < Decimal::ZERO || rr > Decimal::from(10))
    {
        return Err(invalid_field(
            "min_opposing_rr",
            "out_of_range",
            "min_opposing_rr must be between 0 and 10",
        ));
    }

    Ok(ValidatedLoopParams {
        sl_buffer_atr,
        horizon_bars,
        target_r,
        atr_period,
        stop_mode,
        spread_cost: SpreadCostConfig {
            mode: to_domain_roll_mode(req.roll_basis_mode),
            spread_slippage_bps,
            futures_roll_basis_bps,
            include_statutory_costs: req.include_statutory_costs,
        },
        lot_size_override: req.lot_size,
        tick_size_override: req.tick_size,
        capital,
        max_chart_bars,
    })
}

/// Builds a [`SweepShieldStopPolicy`] from [`StrategyLoopRequest`] parameters.
pub fn build_sweep_shield_policy(
    req: &StrategyLoopRequest,
    sl_buffer_atr: Decimal,
    non_overlapping: bool,
) -> SweepShieldStopPolicy {
    let invalidation_mode = req.stop_invalidation_mode.unwrap_or_else(|| {
        tantra_core::StopInvalidationMode::SweepShield {
            probation_bars: req.sweep_probation_bars.unwrap_or(1),
        }
    });
    let ladder = req
        .partial_ladder
        .clone()
        .unwrap_or_else(SweepShieldStopPolicy::default_e1_e2_ladder);
    SweepShieldStopPolicy {
        invalidation_mode,
        ladder,
        buffer_atr: sl_buffer_atr,
        non_overlapping,
        ..SweepShieldStopPolicy::default()
    }
}
pub fn map_kpis(k: &StrategyKpis) -> StrategyLoopKpisDto {
    StrategyLoopKpisDto {
        trades: k.trades,
        stopped_out_count: k.stopped_out_count,
        stop_out_rate_pct: k.stop_out_rate_pct,
        false_sweep_stop_count: k.false_sweep_stop_count,
        false_sweep_stop_rate_pct: k.false_sweep_stop_rate_pct,
        win_count: k.win_count,
        win_rate_pct: k.win_rate_pct,
        target_2r_hit_rate_pct: k.target_2r_hit_rate_pct,
        avg_realized_r: k.avg_realized_r,
        net_avg_realized_r: k.net_avg_realized_r,
        profit_factor: k.profit_factor,
        net_profit_factor: k.net_profit_factor,
        sharpe_ratio: k.sharpe_ratio,
        max_drawdown_r: k.max_drawdown_r,
    }
}

pub fn map_penetration(p: &PenetrationDistribution) -> PenetrationDistributionDto {
    PenetrationDistributionDto {
        sample_count: p.sample_count,
        p50_atr: p.p50_atr,
        p75_atr: p.p75_atr,
        p90_atr: p.p90_atr,
        p95_atr: p.p95_atr,
        max_atr: p.max_atr,
        pct_recovering_after_outer_touch: p.pct_recovering_after_outer_touch,
    }
}

pub fn map_stop_comparison_row(r: &StopComparisonRow) -> StopComparisonRowDto {
    StopComparisonRowDto {
        policy_id: r.policy_id.clone(),
        label: r.label.clone(),
        description: r.description.clone(),
        buffer_atr: r.buffer_atr,
        kpis: map_kpis(&r.kpis),
    }
}

pub fn build_hedge_overlays(
    hedge: &HedgeRecommendationDto,
    x0: usize,
    x1: usize,
) -> Vec<HedgeLevelOverlayDto> {
    hedge
        .legs
        .iter()
        .enumerate()
        .map(|(idx, leg)| HedgeLevelOverlayDto {
            role: format!("{} {}", leg.side, leg.option_type),
            side: if leg.side.eq_ignore_ascii_case("BUY") {
                HedgeLegSideDto::Buy
            } else {
                HedgeLegSideDto::Sell
            },
            option_kind: match leg.option_type.to_ascii_uppercase().as_str() {
                "FUT" => HedgeOptionKindDto::Future,
                "CE" => HedgeOptionKindDto::Call,
                "PE" => HedgeOptionKindDto::Put,
                _ => HedgeOptionKindDto::Spot,
            },
            strike: leg.strike,
            x0,
            x1,
            breakeven: hedge.breakevens.get(idx).copied(),
            max_loss: if idx == 0 {
                Some(hedge.max_loss_inr)
            } else {
                None
            },
            summary: Some(format!(
                "{} {} {} ({})",
                leg.side, leg.option_type, leg.strike, leg.quote_source
            )),
        })
        .collect()
}

pub fn compute_kpi_delta(
    after: &StrategyLoopKpisDto,
    before: &StrategyLoopKpisDto,
) -> SweepKpiDeltaDto {
    SweepKpiDeltaDto {
        net_avg_realized_r_delta: (after.net_avg_realized_r - before.net_avg_realized_r)
            .round_dp(4),
        win_rate_pct_delta: (after.win_rate_pct - before.win_rate_pct).round_dp(2),
        stop_out_rate_pct_delta: (after.stop_out_rate_pct - before.stop_out_rate_pct).round_dp(2),
        false_sweep_stop_rate_pct_delta: (after.false_sweep_stop_rate_pct
            - before.false_sweep_stop_rate_pct)
            .round_dp(2),
        sharpe_ratio_delta: (after.sharpe_ratio - before.sharpe_ratio).round_dp(2),
        profit_factor_delta: (after.net_profit_factor - before.net_profit_factor).round_dp(2),
    }
}

pub fn compute_snapshot_delta(
    after: &StrategyLoopKpisDto,
    before: &LoopSessionSnapshotSummaryDto,
) -> SweepKpiDeltaDto {
    SweepKpiDeltaDto {
        net_avg_realized_r_delta: (after.net_avg_realized_r - before.net_avg_realized_r)
            .round_dp(4),
        win_rate_pct_delta: (after.win_rate_pct - before.win_rate_pct).round_dp(2),
        stop_out_rate_pct_delta: (after.stop_out_rate_pct - before.stop_out_rate_pct).round_dp(2),
        false_sweep_stop_rate_pct_delta: Decimal::ZERO,
        sharpe_ratio_delta: (after.sharpe_ratio - before.sharpe_ratio).round_dp(2),
        profit_factor_delta: (after.net_profit_factor - before.profit_factor).round_dp(2),
    }
}

pub fn format_bar_timestamp(bar: &StudyBar) -> String {
    match bar.minute_of_day {
        Some(m) => format!(
            "{} {:02}:{:02}",
            bar.date.format("%Y-%m-%d"),
            m / 60,
            m % 60
        ),
        None => bar.date.format("%Y-%m-%d").to_string(),
    }
}

#[allow(clippy::too_many_arguments)]
pub fn build_overlay_scene_and_bars(
    strategy_id: &str,
    symbol: &str,
    timeframe: LoopTimeframe,
    clean_bars: &[StudyBar],
    atr_period: usize,
    zones: &ZoneExtractionOutput,
    signals: &[EntrySignal],
    trades: &[SimulatedTrade],
    stop_mode: StopPolicyMode,
    hedge: &HedgeRecommendationDto,
    max_chart_bars: usize,
) -> (OverlaySceneDto, Vec<LoopBarDto>) {
    let total = clean_bars.len();
    let offset = total.saturating_sub(max_chart_bars);
    let visible_bars = &clean_bars[offset..];
    let last_vis = visible_bars.len().saturating_sub(1);

    let loop_bars: Vec<LoopBarDto> = visible_bars
        .iter()
        .enumerate()
        .map(|(vis_idx, b)| LoopBarDto {
            index: vis_idx,
            timestamp: format_bar_timestamp(b),
            open: b.open,
            high: b.high,
            low: b.low,
            close: b.close,
            volume: b.volume,
        })
        .collect();

    let sig_by_bar: HashMap<usize, &EntrySignal> =
        signals.iter().map(|s| (s.bar_index, s)).collect();

    // Evaluate indicators across full clean series once, then slice trailing visible window
    let indicators = StandardIndicatorEvaluator.evaluate(
        clean_bars,
        &[
            IndicatorSpec::Atr {
                period: atr_period.max(2),
            },
            IndicatorSpec::Ema { period: 20 },
            IndicatorSpec::Rsi { period: 14 },
        ],
    );

    let mut scene_signals = Vec::new();
    let mut scene_connectors = Vec::new();
    let mut scene_stops = Vec::new();
    let mut scene_hints = Vec::new();

    let shows_outer_diff = matches!(
        stop_mode,
        StopPolicyMode::OuterAtrBuffer { .. }
            | StopPolicyMode::PercentileShield { .. }
            | StopPolicyMode::BandOuterEdge
            | StopPolicyMode::PartialAndTrail { .. }
    );

    for trade in trades {
        let Some(sig) = sig_by_bar.get(&trade.entry_bar_index).copied() else {
            continue;
        };
        let tight_sl =
            OuterBufferStopPolicy::compute_stop_for_mode(StopPolicyMode::TightCenterLine, sig);
        let tight_touched = clean_bars
            .iter()
            .take(trade.exit_bar_index.min(total.saturating_sub(1)) + 1)
            .skip(trade.entry_bar_index + 1)
            .any(|b| match sig.direction {
                SignalDirection::Long => b.low <= tight_sl,
                SignalDirection::Short => b.high >= tight_sl,
            });
        let saved_by_outer = shows_outer_diff
            && tight_touched
            && !trade.stopped_out
            && trade.gross_r > Decimal::ZERO;

        let side = match trade.direction {
            SignalDirection::Long => MarkerSideDto::Buy,
            SignalDirection::Short => MarkerSideDto::Sell,
        };

        if trade.entry_bar_index >= offset {
            let vis_entry = (trade.entry_bar_index - offset).min(last_vis);
            let kind = if saved_by_outer || sig.is_sweep_reclaim {
                MarkerKindDto::SweepSaved
            } else if strategy_id == "orb_15" {
                MarkerKindDto::Breakout
            } else {
                MarkerKindDto::Reversal
            };
            scene_signals.push(SignalMarkerDto {
                price: trade.entry_price,
                index: vis_entry,
                side,
                kind,
                shape: None,
                location: None,
                text: None,
                color: None,
            });

            if trade.exit_bar_index >= offset {
                let vis_exit = (trade.exit_bar_index - offset).min(last_vis);
                if trade.hit_target && vis_exit > vis_entry {
                    scene_signals.push(SignalMarkerDto {
                        price: trade.exit_price,
                        index: vis_exit,
                        side,
                        kind: MarkerKindDto::TargetHit,
                        shape: None,
                        location: None,
                        text: None,
                        color: None,
                    });
                }
                if vis_entry <= vis_exit {
                    let label = if trade.stopped_out {
                        format!("Stopped ({:+.2}R)", trade.net_r)
                    } else if trade.hit_target {
                        format!("{:+.1}R Target", trade.net_r)
                    } else {
                        format!("{:+.2}R Horizon", trade.net_r)
                    };
                    scene_connectors.push(TradeConnectorRayDto {
                        from_index: vis_entry,
                        from_price: trade.entry_price,
                        to_index: vis_exit,
                        to_price: trade.exit_price,
                        side,
                        realized_r: trade.net_r,
                        stopped_out: trade.stopped_out,
                        label: Some(label),
                    });
                }
            }

            let severity = if trade.false_sweep_trap {
                HintSeverityDto::Warning
            } else if saved_by_outer || trade.hit_target {
                HintSeverityDto::Positive
            } else if trade.stopped_out {
                HintSeverityDto::Critical
            } else {
                HintSeverityDto::Info
            };

            let title = if saved_by_outer {
                "Sweep Saved — Outer Buffer Survived".to_string()
            } else if trade.false_sweep_trap {
                "False Sweep Trap (Tight SL Hit)".to_string()
            } else if trade.hit_target {
                format!("Target Hit ({:+.2}R)", trade.net_r)
            } else if trade.stopped_out {
                "Stopped Out".to_string()
            } else {
                format!(
                    "{} Setup ({})",
                    match sig.direction {
                        SignalDirection::Long => "Long",
                        SignalDirection::Short => "Short",
                    },
                    sig.band_label
                )
            };

            let detail = if saved_by_outer {
                format!(
                    "{}. Tight SL ({:.2}) was wicked inside the horizon while Outer SL ({:.2}) held and netted {:+.2}R.",
                    sig.hint, tight_sl, trade.stop_price, trade.net_r
                )
            } else {
                format!(
                    "{}. Entry {:.2}, SL {:.2}, Exit {:.2} -> Net {:+.2}R.",
                    sig.hint, trade.entry_price, trade.stop_price, trade.exit_price, trade.net_r
                )
            };

            scene_hints.push(HintAnnotationDto {
                bar_index: vis_entry,
                price: trade.entry_price,
                severity,
                title,
                detail,
                metrics: vec![
                    HintMetricDto {
                        key: "Entry".to_string(),
                        value: format!("{:.2}", trade.entry_price),
                    },
                    HintMetricDto {
                        key: "Active SL".to_string(),
                        value: format!("{:.2}", trade.stop_price),
                    },
                    HintMetricDto {
                        key: "Tight SL".to_string(),
                        value: format!("{tight_sl:.2}"),
                    },
                    HintMetricDto {
                        key: "Target".to_string(),
                        value: format!("{:.2}", trade.target_price),
                    },
                    HintMetricDto {
                        key: "Net R".to_string(),
                        value: format!("{:+.2}R", trade.net_r),
                    },
                ],
            });
        }

        if trade.exit_bar_index >= offset {
            let x0 = trade.entry_bar_index.saturating_sub(offset).min(last_vis);
            let x1 = (trade.exit_bar_index - offset).min(last_vis);
            if x0 <= x1 {
                scene_stops.push(StopLineDto {
                    price: trade.stop_price,
                    x0,
                    x1,
                    kind: StopKindDto::Initial,
                    previous: shows_outer_diff.then_some(tight_sl),
                });
                scene_stops.push(StopLineDto {
                    price: trade.target_price,
                    x0,
                    x1,
                    kind: StopKindDto::Target,
                    previous: None,
                });
            }
        }
    }

    let scene_bands: Vec<ZoneBandDto> = zones
        .bands
        .iter()
        .filter_map(|band| {
            if band.end_index < offset || visible_bars.is_empty() {
                return None;
            }
            let x0 = band.start_index.saturating_sub(offset).min(last_vis);
            let x1 = (band.end_index - offset).min(last_vis);
            if x0 > x1 {
                return None;
            }
            let fill_index = match band.label.as_str() {
                "S1" => 0,
                "S2" => 1,
                "R1" => 2,
                "R2" => 3,
                "OR_LOW" => 4,
                "OR_HIGH" => 5,
                _ => 0,
            };
            Some(ZoneBandDto {
                low: band.low,
                high: band.high,
                x0,
                x1,
                fill_index,
                label: Some(band.label.clone()),
            })
        })
        .collect();

    let scene_levels: Vec<LevelLineDto> = zones
        .levels
        .iter()
        .filter_map(|lvl| {
            if lvl.end_index < offset || visible_bars.is_empty() {
                return None;
            }
            let x0 = lvl.start_index.saturating_sub(offset).min(last_vis);
            let x1 = (lvl.end_index - offset).min(last_vis);
            if x0 > x1 {
                return None;
            }
            Some(LevelLineDto {
                price: lvl.price,
                x0,
                x1,
                label: Some(lvl.label.clone()),
                style: LevelLineStyleDto::default(),
            })
        })
        .collect();

    let mut scene_indicators = Vec::new();
    if let Some(ema20) = indicators.ema.get(&20)
        && ema20.len() == total
    {
        scene_indicators.push(ChartSeriesDto {
            name: "EMA(20)".to_string(),
            points: ema20[offset..]
                .iter()
                .enumerate()
                .map(|(i, y)| ChartPointDto {
                    x: Decimal::from(i),
                    y: *y,
                })
                .collect(),
            style: None,
            color: None,
            point_colors: Vec::new(),
            line_width: None,
            dashed: None,
            pane_id: None,
        });
    }
    if indicators.rsi.len() == total {
        scene_indicators.push(ChartSeriesDto {
            name: "RSI(14)".to_string(),
            points: indicators.rsi[offset..]
                .iter()
                .enumerate()
                .map(|(i, y)| ChartPointDto {
                    x: Decimal::from(i),
                    y: *y,
                })
                .collect(),
            style: None,
            color: None,
            point_colors: Vec::new(),
            line_width: None,
            dashed: None,
            pane_id: None,
        });
    }
    if indicators.atr.len() == total {
        scene_indicators.push(ChartSeriesDto {
            name: format!("ATR({})", atr_period.max(2)),
            points: indicators.atr[offset..]
                .iter()
                .enumerate()
                .map(|(i, y)| ChartPointDto {
                    x: Decimal::from(i),
                    y: *y,
                })
                .collect(),
            style: None,
            color: None,
            point_colors: Vec::new(),
            line_width: None,
            dashed: None,
            pane_id: None,
        });
    }

    let hedge_x0 = last_vis.saturating_sub(20).min(last_vis);
    let scene_hedges = if visible_bars.is_empty() {
        Vec::new()
    } else {
        build_hedge_overlays(hedge, hedge_x0, last_vis)
    };

    let scene = OverlaySceneDto {
        strategy_id: strategy_id.to_string(),
        symbol: symbol.to_string(),
        timeframe: timeframe.as_str().to_string(),
        layers: SceneLayerMaskDto::default(),
        signals: scene_signals,
        connectors: scene_connectors,
        bands: scene_bands,
        levels: scene_levels,
        stops: scene_stops,
        indicators: scene_indicators,
        hints: scene_hints,
        hedges: scene_hedges,
        bar_colors: Vec::new(),
        bg_spans: Vec::new(),
        fills: Vec::new(),
        tables: Vec::new(),
    };

    (scene, loop_bars)
}

pub fn map_trade_summaries(
    clean_bars: &[StudyBar],
    signals: &[EntrySignal],
    trades: &[SimulatedTrade],
) -> Vec<StrategyTradeSummaryDto> {
    let sig_by_bar: HashMap<usize, &EntrySignal> =
        signals.iter().map(|s| (s.bar_index, s)).collect();
    trades
        .iter()
        .map(|t| {
            let entry_time = clean_bars
                .get(t.entry_bar_index)
                .map(format_bar_timestamp)
                .unwrap_or_default();
            let exit_time = clean_bars
                .get(t.exit_bar_index)
                .map(format_bar_timestamp)
                .unwrap_or_default();
            let sig_meta = sig_by_bar.get(&t.entry_bar_index).copied();
            StrategyTradeSummaryDto {
                entry_bar_index: t.entry_bar_index,
                exit_bar_index: t.exit_bar_index,
                entry_time,
                exit_time,
                direction: from_domain_dir(t.direction),
                entry_price: t.entry_price,
                stop_price: t.stop_price,
                target_price: t.target_price,
                exit_price: t.exit_price,
                one_r: t.one_r,
                stopped_out: t.stopped_out,
                false_sweep_trap: t.false_sweep_trap,
                hit_2r: t.hit_2r,
                hit_target: t.hit_target,
                gross_r: t.gross_r,
                net_r: t.net_r,
                band_label: sig_meta
                    .map(|s| s.band_label.clone())
                    .unwrap_or_else(|| "Zone".to_string()),
                hint: sig_meta
                    .map(|s| s.hint.clone())
                    .unwrap_or_else(|| "Evaluated setup".to_string()),
            }
        })
        .collect()
}
