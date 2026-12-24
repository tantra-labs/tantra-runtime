//! Real `RuntimeStrategyRunner` plus the pure strategy-loop mapping helpers (moved out of the
//! REST `strategy_loop` handlers, plan 0026 Phase 4 S2).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::str::FromStr;
use std::sync::Arc;
use tantra_market_compute::finance::studies::RollBasisMode as DomainRollMode;
use tantra_runtime_api::{RollBasisMode, StudyAssetClass};

use async_trait::async_trait;
use chrono::{DateTime, Duration, NaiveDate, Utc};
use serde_json::{Value, json};
use tantra_agent_chat_tools::ports::strategy::StrategyRunner;
use tantra_core::rust_decimal::Decimal;
use tantra_core::rust_decimal::prelude::ToPrimitive;
use tantra_core::{Exchange, InstrumentId};
use tantra_market_compute::finance::studies::pipeline::{
    ElephantClub1mExtractor, ElephantFootprintExtractor, ElephantFootprintSignalFilter,
    ElephantZonesExtractor, EntrySignalPrimitive, ExpiryHorizon as DomainHorizon,
    HedgeOverlayPolicy, HedgeRecommendation as DomainHedge, HedgeStructureKind as DomainStructure,
    HedgeSynthesisInput, HedgeSynthesizer, LoopEvalRequest, Orb15Extractor, OrbBreakoutEntryFilter,
    OuterBufferStopPolicy, ParameterSweepRequest, ParameterSweepRunner,
    SessionPreset as DomainSessionPreset, SignalDirection, SplitArtifactGuard,
    StandardIndicatorEvaluator, StopExitPolicy, StopPolicyMode, StrategyLoopKernel,
    StrategyParameterBounds, StudyBar, ZoneExtractor, ZoneTouchEntryFilter,
};
use tantra_market_compute::finance::studies::{
    LiveOptionStrikeQuote, SpreadCostConfig, StudyAssetClass as DomainAssetClass,
    estimate_statutory_roundtrip_bps,
};
use tantra_market_store::{ChainReader as _, InstrumentChainReader};
use tantra_runtime_api::{
    ErrorCode, ErrorDetail, HedgeLegDto, HedgeRecommendationDto, HedgeStructureKindDto,
    LoopExpiryHorizon, LoopSessionPreset, SignalDirectionDto,
};

use crate::backtest::NseTradingCalendar;
use crate::runtime::market_feed::ports::{BarReader, BarRequest, InstrumentMaster, QuoteReader};
use crate::runtime::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};

pub fn invalid_field(field: &str, reason: &str, message: impl Into<String>) -> ErrorDetail {
    ErrorDetail::new(ErrorCode::ValidationInvalidRequest, message)
        .with_context(json!({ "field": field, "reason": reason }))
}

pub fn parse_study_instrument_id(raw: &str) -> Result<InstrumentId, ErrorDetail> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(invalid_field(
            "instrument_id",
            "missing_instrument_id",
            "instrument_id cannot be empty",
        ));
    }
    if let Some((ex_str, sym_str)) = trimmed.split_once(':') {
        let ex_str = ex_str.trim();
        let sym_str = sym_str.trim();
        if !ex_str.is_empty() && !sym_str.is_empty() {
            if let Ok(exchange) = Exchange::from_str(ex_str) {
                return InstrumentId::try_new(exchange, sym_str).map_err(|_| {
                    invalid_field(
                        "instrument_id",
                        "invalid_instrument_id",
                        format!(
                            "instrument_id {trimmed:?} must be EXCHANGE:SYMBOL or SYMBOL.EXCHANGE"
                        ),
                    )
                });
            }
            return Err(invalid_field(
                "instrument_id",
                "invalid_exchange",
                format!("unknown exchange {ex_str:?} in instrument_id {trimmed:?}"),
            ));
        }
    }
    tantra_runtime_api::parse_instrument_id(trimmed).map_err(|_| {
        invalid_field(
            "instrument_id",
            "invalid_instrument_id",
            format!("instrument_id {trimmed:?} must be EXCHANGE:SYMBOL or SYMBOL.EXCHANGE"),
        )
    })
}

pub fn to_domain_session_preset(v: LoopSessionPreset) -> DomainSessionPreset {
    match v {
        LoopSessionPreset::NseEquityFno => DomainSessionPreset::NseEquityFno,
        LoopSessionPreset::NseSep2025Expiry => DomainSessionPreset::NseSep2025Expiry,
        LoopSessionPreset::McxCommodity => DomainSessionPreset::McxCommodity,
        LoopSessionPreset::FxSession => DomainSessionPreset::FxSession,
        LoopSessionPreset::DailyMonthly => DomainSessionPreset::DailyMonthly,
        LoopSessionPreset::WeeklyQuarter => DomainSessionPreset::WeeklyQuarter,
        LoopSessionPreset::MonthlyYear => DomainSessionPreset::MonthlyYear,
    }
}

pub fn to_domain_horizon(v: LoopExpiryHorizon) -> DomainHorizon {
    match v {
        LoopExpiryHorizon::Day => DomainHorizon::Day,
        LoopExpiryHorizon::Weekly => DomainHorizon::Weekly,
        LoopExpiryHorizon::Monthly => DomainHorizon::Monthly,
        LoopExpiryHorizon::CommodityCycle => DomainHorizon::CommodityCycle,
    }
}

pub fn from_domain_horizon(v: DomainHorizon) -> LoopExpiryHorizon {
    match v {
        DomainHorizon::Day => LoopExpiryHorizon::Day,
        DomainHorizon::Weekly => LoopExpiryHorizon::Weekly,
        DomainHorizon::Monthly => LoopExpiryHorizon::Monthly,
        DomainHorizon::CommodityCycle => LoopExpiryHorizon::CommodityCycle,
    }
}

pub fn to_domain_dir(v: SignalDirectionDto) -> SignalDirection {
    match v {
        SignalDirectionDto::Long => SignalDirection::Long,
        SignalDirectionDto::Short => SignalDirection::Short,
    }
}

pub fn from_domain_dir(v: SignalDirection) -> SignalDirectionDto {
    match v {
        SignalDirection::Long => SignalDirectionDto::Long,
        SignalDirection::Short => SignalDirectionDto::Short,
    }
}

pub fn from_domain_structure(v: DomainStructure) -> HedgeStructureKindDto {
    match v {
        DomainStructure::Unhedged => HedgeStructureKindDto::Unhedged,
        DomainStructure::BullCallSpread => HedgeStructureKindDto::BullCallSpread,
        DomainStructure::BearPutSpread => HedgeStructureKindDto::BearPutSpread,
        DomainStructure::BullPutCreditSpread => HedgeStructureKindDto::BullPutCreditSpread,
        DomainStructure::BearCallCreditSpread => HedgeStructureKindDto::BearCallCreditSpread,
        DomainStructure::ZoneIronCondor => HedgeStructureKindDto::ZoneIronCondor,
        DomainStructure::ProtectiveCollar => HedgeStructureKindDto::ProtectiveCollar,
        DomainStructure::CalendarRoll => HedgeStructureKindDto::CalendarRoll,
    }
}

pub fn resolve_lot_and_tick(
    inst: &Instrument,
    lot_override: Option<Decimal>,
    tick_override: Option<Decimal>,
) -> (Decimal, Decimal) {
    let inst_lot = Decimal::from_f64_retain(inst.lot_size())
        .filter(|v| *v > Decimal::ZERO)
        .unwrap_or_else(|| Decimal::from(50));
    let inst_tick = Decimal::from_f64_retain(inst.tick_size())
        .filter(|v| *v > Decimal::ZERO)
        .unwrap_or_else(|| Decimal::new(5, 2));
    (
        lot_override
            .filter(|v| *v > Decimal::ZERO)
            .unwrap_or(inst_lot),
        tick_override
            .filter(|v| *v > Decimal::ZERO)
            .unwrap_or(inst_tick),
    )
}

pub fn map_hedge_dto(h: &DomainHedge, live_contract_count: usize) -> HedgeRecommendationDto {
    HedgeRecommendationDto {
        structure: from_domain_structure(h.structure),
        horizon: from_domain_horizon(h.horizon),
        chain_status: h.chain_status.clone(),
        live_contract_count,
        legs: h
            .legs
            .iter()
            .map(|l| HedgeLegDto {
                side: l.side.clone(),
                option_type: l.option_type.clone(),
                strike: l.strike,
                expiry: l.expiry.map(|d| d.format("%Y-%m-%d").to_string()),
                lot_qty: l.lot_qty,
                leg_price: l.leg_price,
                quote_source: l.quote_source.clone(),
            })
            .collect(),
        net_credit_or_debit: h.net_credit_or_debit,
        max_loss_inr: h.max_loss_inr,
        max_loss_pct_equity: h.max_loss_pct_equity,
        p95_stress_loss_inr: h.p95_stress_loss_inr,
        estimated_friction_inr: h.estimated_friction_inr,
        breakevens: h.breakevens.clone(),
        rationale: h.rationale.clone(),
    }
}

pub fn latest_spot_and_atr(
    clean_bars: &[StudyBar],
    atr_period: usize,
    live_spot: Option<Decimal>,
) -> (Decimal, Decimal) {
    let close = clean_bars
        .last()
        .map(|b| b.close)
        .unwrap_or_else(|| Decimal::from(100));
    let spot = live_spot.filter(|p| *p > Decimal::ZERO).unwrap_or(close);
    let atr_series = StandardIndicatorEvaluator::compute_atr_series(clean_bars, atr_period.max(2));
    let atr = atr_series
        .last()
        .copied()
        .filter(|a| *a > Decimal::ZERO)
        .unwrap_or_else(|| (spot * Decimal::new(1, 2)).max(Decimal::ONE))
        .round_dp(2);
    (spot.round_dp(2), atr)
}

pub type RunnerPrimitives = (
    &'static str,
    Box<dyn ZoneExtractor>,
    Box<dyn EntrySignalPrimitive>,
);

/// Production [`StrategyRunner`] implementation backed by real `AppState` market data
/// ports (`InstrumentMaster`, `BarReader`, `QuoteReader`) and `tantra-market-compute`'s
/// composable `StrategyLoopKernel`, `ParameterSweepRunner`, and `HedgeSynthesizer`.
///
/// Never fabricates prices, quotes, or bars: returns an explicit `Err` when the requested
/// instrument or historical bars are absent.
#[derive(Clone)]
pub struct RuntimeStrategyRunner {
    instruments: Arc<dyn InstrumentMaster>,
    bars: Arc<dyn BarReader>,
    quotes: Arc<dyn QuoteReader>,
    lakehouse_root: Option<PathBuf>,
}

impl RuntimeStrategyRunner {
    /// Constructs a real [`StrategyRunner`] wired to the given runtime read ports.
    pub fn new(
        instruments: Arc<dyn InstrumentMaster>,
        bars: Arc<dyn BarReader>,
        quotes: Arc<dyn QuoteReader>,
        lakehouse_root: Option<PathBuf>,
    ) -> Self {
        Self {
            instruments,
            bars,
            quotes,
            lakehouse_root,
        }
    }

    async fn resolve_instrument(&self, raw_symbol: &str) -> Result<Instrument, String> {
        let trimmed = raw_symbol.trim();
        if trimmed.is_empty() {
            return Err("symbol cannot be empty".to_string());
        }

        if let Ok(parsed) = parse_study_instrument_id(trimmed) {
            if let Ok(Some(inst)) = self.instruments.get_instrument(&parsed).await {
                return Ok(inst);
            }
            if let Ok(all) = self.instruments.list_instruments().await {
                if let Some(found) = all.into_iter().find(|item| {
                    item.id().exchange() == parsed.exchange()
                        && item.id().symbol().eq_ignore_ascii_case(parsed.symbol())
                }) {
                    return Ok(found);
                }
            }
        }

        // Bare symbol fallback (e.g. "RELIANCE" or "NIFTYBEES")
        let all = self
            .instruments
            .list_instruments()
            .await
            .map_err(|e| format!("failed to list instruments: {e:?}"))?;
        let upper = trimmed.to_ascii_uppercase();
        all.into_iter()
            .find(|item| {
                item.id().symbol().eq_ignore_ascii_case(&upper)
                    || item.id().to_string().eq_ignore_ascii_case(&upper)
            })
            .ok_or_else(|| format!("instrument {raw_symbol:?} not found in market catalog"))
    }

    async fn load_daily_bars(&self, canonical_id: &InstrumentId) -> Result<Vec<StudyBar>, String> {
        let end_date = Utc::now().date_naive();
        let start_date = end_date - Duration::days(365 * 5);
        let from_utc: DateTime<Utc> = (start_date - Duration::days(1))
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let to_utc: DateTime<Utc> = (end_date + Duration::days(2))
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
        let bar_req = BarRequest::new(
            canonical_id.clone(),
            spec,
            Some(UnixNanos::from_datetime(from_utc)),
            Some(UnixNanos::from_datetime(to_utc)),
        )
        .map_err(|e| format!("invalid bar request: {e:?}"))?;
        let raw_bars = self
            .bars
            .read_bars(&bar_req)
            .await
            .map_err(|e| format!("failed to read bars for {canonical_id}: {e:?}"))?;

        let ist_offset = chrono::FixedOffset::east_opt(5 * 3600 + 30 * 60).unwrap();
        let mut dedup: BTreeMap<NaiveDate, StudyBar> = BTreeMap::new();
        for bar in raw_bars {
            let d = bar.timestamp.with_timezone(&ist_offset).date_naive();
            dedup.insert(
                d,
                StudyBar {
                    date: d,
                    minute_of_day: None,
                    open: bar.open.value(),
                    high: bar.high.value(),
                    low: bar.low.value(),
                    close: bar.close.value(),
                    volume: bar.volume.value(),
                    dividend: Decimal::ZERO,
                    split_factor: Decimal::ZERO,
                },
            );
        }

        let bars: Vec<StudyBar> = dedup.into_values().collect();
        if bars.is_empty() {
            return Err(format!(
                "no daily bars available for {canonical_id}; cannot run strategy without market data"
            ));
        }
        Ok(bars)
    }

    async fn load_intraday_bars(
        &self,
        canonical_id: &InstrumentId,
        step_minutes: u32,
        asset_class: DomainAssetClass,
    ) -> Result<(Vec<StudyBar>, DomainSessionPreset), String> {
        let end_date = Utc::now().date_naive();
        let start_date = end_date - Duration::days(120);
        let from_utc: DateTime<Utc> = (start_date - Duration::days(1))
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let to_utc: DateTime<Utc> = (end_date + Duration::days(2))
            .and_hms_opt(0, 0, 0)
            .unwrap()
            .and_utc();
        let spec = BarSpecification::new(step_minutes, BarAggregation::Minute, PriceType::Last);
        let bar_req = BarRequest::new(
            canonical_id.clone(),
            spec,
            Some(UnixNanos::from_datetime(from_utc)),
            Some(UnixNanos::from_datetime(to_utc)),
        )
        .map_err(|e| format!("invalid bar request: {e:?}"))?;
        let raw_bars = self.bars.read_bars(&bar_req).await.map_err(|e| {
            format!("failed to read {step_minutes}m bars for {canonical_id}: {e:?}")
        })?;

        let ist_offset = chrono::FixedOffset::east_opt(5 * 3600 + 30 * 60).unwrap();
        let mut dedup: BTreeMap<(NaiveDate, u16), StudyBar> = BTreeMap::new();
        for bar in raw_bars {
            let dt_ist = bar.timestamp.with_timezone(&ist_offset);
            let d = dt_ist.date_naive();
            let minute_of_day = u16::try_from(
                dt_ist.format("%H").to_string().parse::<u32>().unwrap_or(9) * 60
                    + dt_ist.format("%M").to_string().parse::<u32>().unwrap_or(15),
            )
            .unwrap_or(555);
            dedup.insert(
                (d, minute_of_day),
                StudyBar {
                    date: d,
                    minute_of_day: Some(minute_of_day),
                    open: bar.open.value(),
                    high: bar.high.value(),
                    low: bar.low.value(),
                    close: bar.close.value(),
                    volume: bar.volume.value(),
                    dividend: Decimal::ZERO,
                    split_factor: Decimal::ZERO,
                },
            );
        }
        let bars: Vec<StudyBar> = dedup.into_values().collect();
        if bars.is_empty() {
            return Err(format!(
                "no {step_minutes}m bars available for {canonical_id}"
            ));
        }
        let preset = match asset_class {
            DomainAssetClass::Commodity => DomainSessionPreset::McxCommodity,
            DomainAssetClass::Forex => DomainSessionPreset::FxSession,
            _ => DomainSessionPreset::NseSep2025Expiry,
        };
        Ok((bars, preset))
    }

    async fn read_spot(&self, canonical_id: &InstrumentId) -> Option<Decimal> {
        if let Ok(Some(q)) = self.quotes.read_quote(canonical_id, None).await {
            let mid = q.mark().unwrap_or_default();
            if mid > Decimal::ZERO {
                return Some(mid.round_dp(2));
            }
        }
        None
    }

    async fn load_chain(&self, canonical_id: &InstrumentId) -> Vec<LiveOptionStrikeQuote> {
        let reader = InstrumentChainReader::new(self.instruments.clone(), self.quotes.clone());
        match reader.options_chain(canonical_id, None, Some(200)).await {
            Ok(contracts) => contracts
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
                .collect(),
            Err(_) => Vec::new(),
        }
    }

    fn calendar(&self) -> NseTradingCalendar {
        match &self.lakehouse_root {
            Some(root) => NseTradingCalendar::from_data_root(root),
            None => NseTradingCalendar::new(),
        }
    }

    fn infer_asset_class(inst: &Instrument) -> DomainAssetClass {
        match inst.id().exchange() {
            Exchange::Mcx => DomainAssetClass::Commodity,
            Exchange::Cds => DomainAssetClass::Forex,
            _ => match inst.kind() {
                tantra_core::InstrumentKind::Index => DomainAssetClass::Index,
                _ => DomainAssetClass::FnoStock,
            },
        }
    }

    fn resolve_runner_primitives(
        strategy: &str,
        sl_buffer_atr: Decimal,
    ) -> Result<RunnerPrimitives, String> {
        Self::resolve_runner_primitives_with_anchor_1m(strategy, sl_buffer_atr, Vec::new())
    }

    fn resolve_runner_primitives_with_anchor_1m(
        strategy: &str,
        sl_buffer_atr: Decimal,
        anchor_bars_1m: Vec<StudyBar>,
    ) -> Result<RunnerPrimitives, String> {
        let norm = strategy.trim().to_ascii_lowercase();
        match norm.as_str() {
            "elephant_edge_v4" | "elephant_edge_v3" | "elephant_edge" | "elephant_footprint"
            | "ee" | "ee+" | "ee_plus" => Ok((
                "elephant_edge_v3",
                Box::new(ElephantFootprintExtractor::default().with_sl_buffer_atr(sl_buffer_atr)),
                Box::new(ElephantFootprintSignalFilter::default()),
            )),
            "elephant_club_1m"
            | "elephant_club"
            | "ee_club_1m"
            | "elephant_club_ore"
            | "elephant_club_percentile"
            | "elephant_club_pdhl" => {
                let ext = match norm.as_str() {
                    "elephant_club_percentile" => ElephantClub1mExtractor::percentile_1m(20),
                    "elephant_club_pdhl" => ElephantClub1mExtractor::pdhl_1m(),
                    _ => ElephantClub1mExtractor::ore_1m(),
                }
                .with_sl_buffer_atr(sl_buffer_atr)
                .with_anchor_bars_1m(anchor_bars_1m);
                Ok((
                    "elephant_edge_v3",
                    Box::new(ext),
                    Box::new(ElephantFootprintSignalFilter::default()),
                ))
            }
            "orb_15" | "orb15" | "opening_range_breakout" | "turtle_breakout" => Ok((
                "orb_15",
                Box::new(Orb15Extractor {
                    opening_range_minutes: 15,
                    sl_buffer_atr,
                }),
                Box::new(OrbBreakoutEntryFilter),
            )),
            "sma_crossover" | "rsi_reversal" => Ok((
                "elephant_edge_v3",
                Box::new(ElephantZonesExtractor::default().with_sl_buffer_atr(sl_buffer_atr)),
                Box::new(ZoneTouchEntryFilter),
            )),
            other => Err(format!(
                "unsupported strategy {other:?}; expected elephant_edge_v3, orb_15, turtle_breakout, sma_crossover, or rsi_reversal"
            )),
        }
    }
}

#[async_trait]
impl StrategyRunner for RuntimeStrategyRunner {
    async fn run_backtest(
        &self,
        strategy: &str,
        symbol: &str,
        capital: Decimal,
        params: Option<BTreeMap<String, Decimal>>,
    ) -> Result<Value, String> {
        let base_capital = if capital > Decimal::ZERO {
            capital
        } else {
            Decimal::from(500_000)
        };
        let inst = self.resolve_instrument(symbol).await?;
        let canonical_id = inst.id().clone();
        let asset_class = Self::infer_asset_class(&inst);
        let tf_minutes = params
            .as_ref()
            .and_then(|p| p.get("timeframe_minutes").copied())
            .and_then(|d| d.to_u32())
            .filter(|&m| m > 0 && m < 1440);
        let (bars, session_preset) = if let Some(mins) = tf_minutes {
            self.load_intraday_bars(&canonical_id, mins, asset_class)
                .await?
        } else {
            (
                self.load_daily_bars(&canonical_id).await?,
                DomainSessionPreset::DailyMonthly,
            )
        };
        let live_chain = self.load_chain(&canonical_id).await;

        let sl_buffer_atr = params
            .as_ref()
            .and_then(|p| p.get("sl_buffer_atr").copied())
            .unwrap_or_else(|| Decimal::new(35, 2))
            .clamp(Decimal::ZERO, Decimal::from(3));
        let default_horizon = if tf_minutes.is_some() { 12 } else { 10 };
        let horizon_bars = params
            .as_ref()
            .and_then(|p| p.get("horizon_bars").copied())
            .and_then(|d| d.to_usize())
            .unwrap_or(default_horizon)
            .clamp(1, 120);
        let target_r = params
            .as_ref()
            .and_then(|p| p.get("target_r").copied())
            .unwrap_or_else(|| Decimal::from(3))
            .clamp(Decimal::ONE, Decimal::from(20));

        let anchor_bars_1m = if strategy
            .trim()
            .to_ascii_lowercase()
            .starts_with("elephant_club")
            && tf_minutes.is_some_and(|m| m > 1)
        {
            self.load_intraday_bars(&canonical_id, 1, asset_class)
                .await
                .map(|(b, _)| b)
                .unwrap_or_default()
        } else {
            Vec::new()
        };
        let (canonical_strategy, zone_extractor, entry_filter) =
            Self::resolve_runner_primitives_with_anchor_1m(
                strategy,
                sl_buffer_atr,
                anchor_bars_1m,
            )?;
        let calendar = self.calendar();
        let stop_mode = if sl_buffer_atr.is_zero() {
            StopPolicyMode::BandOuterEdge
        } else {
            StopPolicyMode::OuterAtrBuffer {
                buffer_atr: sl_buffer_atr,
            }
        };
        let stop_policy = OuterBufferStopPolicy::new(stop_mode).with_non_overlapping(true);
        let hedge_policy = HedgeSynthesizer;

        let req = LoopEvalRequest {
            strategy_id: canonical_strategy.to_string(),
            symbol: canonical_id.to_string(),
            asset_class,
            session_preset,
            bars,
            horizon_bars,
            target_r,
            atr_period: 14,
            sl_buffer_atr,
            expiry_horizon: if tf_minutes.is_some() {
                DomainHorizon::Day
            } else {
                DomainHorizon::Weekly
            },
            spread_cost: SpreadCostConfig::default(),
            live_chain,
            option_chain_history: Vec::new(),
            option_chain_filter: Default::default(),
        };

        let report = StrategyLoopKernel::evaluate(
            &req,
            &calendar,
            zone_extractor.as_ref(),
            entry_filter.as_ref(),
            &stop_policy,
            &hedge_policy,
        )
        .map_err(|e| e.to_string())?;

        // Convert R-space performance using 1% equity risk per trade into INR P&L & % return
        let risk_fraction = Decimal::new(1, 2); // 1% risk per trade
        let mut equity = base_capital;
        let mut peak = base_capital;
        let mut max_dd_pct = Decimal::ZERO;
        for t in &report.trades {
            let trade_pnl = equity * risk_fraction * t.net_r;
            equity = (equity + trade_pnl).max(Decimal::ONE);
            if equity > peak {
                peak = equity;
            }
            if peak > Decimal::ZERO {
                let dd = ((peak - equity) / peak * Decimal::from(100)).round_dp(2);
                if dd > max_dd_pct {
                    max_dd_pct = dd;
                }
            }
        }
        let net_pnl = (equity - base_capital).round_dp(2);
        let total_return_pct = (net_pnl / base_capital * Decimal::from(100)).round_dp(2);

        Ok(json!({
            "strategy": strategy,
            "canonical_strategy": canonical_strategy,
            "symbol": canonical_id.to_string(),
            "initial_capital": base_capital,
            "final_equity": equity.round_dp(2),
            "net_pnl": net_pnl,
            "total_return_pct": total_return_pct,
            "sharpe_ratio": report.kpis.sharpe_ratio,
            "max_drawdown_pct": max_dd_pct,
            "total_trades": report.kpis.trades,
            "win_rate_pct": report.kpis.win_rate_pct,
            "profit_factor": report.kpis.net_profit_factor,
            "loop_kpis": report.kpis,
            "penetration": report.penetration,
            "chain_status": report.hedge.chain_status,
        }))
    }

    async fn tune_strategy(
        &self,
        strategy: &str,
        symbol: &str,
        capital: Decimal,
        metric: &str,
    ) -> Result<Value, String> {
        let base_capital = if capital > Decimal::ZERO {
            capital
        } else {
            Decimal::from(500_000)
        };
        let inst = self.resolve_instrument(symbol).await?;
        let canonical_id = inst.id().clone();
        let bars = self.load_daily_bars(&canonical_id).await?;
        let live_chain = self.load_chain(&canonical_id).await;
        let asset_class = Self::infer_asset_class(&inst);

        let default_sl = Decimal::new(25, 2);
        let (canonical_strategy, zone_extractor, entry_filter) =
            Self::resolve_runner_primitives(strategy, default_sl)?;
        let calendar = self.calendar();
        let hedge_policy = HedgeSynthesizer;

        let base_req = LoopEvalRequest {
            strategy_id: canonical_strategy.to_string(),
            symbol: canonical_id.to_string(),
            asset_class,
            session_preset: DomainSessionPreset::DailyMonthly,
            bars,
            horizon_bars: 5,
            target_r: Decimal::from(3),
            atr_period: 14,
            sl_buffer_atr: default_sl,
            expiry_horizon: DomainHorizon::Weekly,
            spread_cost: SpreadCostConfig::default(),
            live_chain,
            option_chain_history: Vec::new(),
            option_chain_filter: Default::default(),
        };

        let baseline = StrategyLoopKernel::evaluate(
            &base_req,
            &calendar,
            zone_extractor.as_ref(),
            entry_filter.as_ref(),
            &OuterBufferStopPolicy::new(StopPolicyMode::OuterAtrBuffer {
                buffer_atr: default_sl,
            }),
            &hedge_policy,
        )
        .map_err(|e| e.to_string())?;

        let sweep_req = ParameterSweepRequest {
            base: base_req,
            bounds: StrategyParameterBounds {
                sl_buffer_atr_grid: vec![
                    Decimal::ZERO,
                    Decimal::new(15, 2),
                    Decimal::new(25, 2),
                    Decimal::new(50, 2),
                ],
                horizon_bars_grid: vec![6, 10, 15],
                target_r_grid: vec![Decimal::from(2), Decimal::from(3), Decimal::from(4)],
                max_candidates: 36,
            },
        };

        let mut report = ParameterSweepRunner::run(
            &sweep_req,
            &calendar,
            zone_extractor.as_ref(),
            entry_filter.as_ref(),
            &hedge_policy,
        )
        .map_err(|e| e.to_string())?;

        let best = if metric.trim().eq_ignore_ascii_case("sharpe") {
            report
                .candidates
                .iter()
                .max_by(|a, b| a.oos_kpis.sharpe_ratio.cmp(&b.oos_kpis.sharpe_ratio))
                .cloned()
                .unwrap_or_else(|| report.winner.clone())
        } else {
            report.winner.clone()
        };
        report.winner = best.clone();

        let verdict = if best.deflated_sharpe_ratio > Decimal::ZERO
            && best.walk_forward_efficiency_pct >= Decimal::from(50)
        {
            format!(
                "Low Overfitting Risk (DSR {:.2}, WFE {:.1}% across {} trials)",
                best.deflated_sharpe_ratio, best.walk_forward_efficiency_pct, report.trial_count
            )
        } else {
            format!(
                "Caution: Mixed OOS Stability (DSR {:.2}, WFE {:.1}% across {} trials)",
                best.deflated_sharpe_ratio, best.walk_forward_efficiency_pct, report.trial_count
            )
        };

        let max_drawdown_pct = best.full_kpis.max_drawdown_r.round_dp(2);

        Ok(json!({
            "strategy": strategy,
            "canonical_strategy": canonical_strategy,
            "symbol": canonical_id.to_string(),
            "capital": base_capital,
            "metric": metric,
            "default_params": {
                "sl_buffer_atr": default_sl,
                "horizon_bars": 5,
                "target_r": Decimal::from(3),
            },
            "tuned_params": {
                "sl_buffer_atr": best.sl_buffer_atr,
                "horizon_bars": best.horizon_bars,
                "target_r": best.target_r,
            },
            "default_sharpe": baseline.kpis.sharpe_ratio,
            "tuned_sharpe": best.full_kpis.sharpe_ratio,
            "deflated_sharpe": best.deflated_sharpe_ratio,
            "walk_forward_efficiency_pct": best.walk_forward_efficiency_pct,
            "max_drawdown_pct": max_drawdown_pct,
            "win_rate_pct": best.full_kpis.win_rate_pct,
            "total_trials": report.trial_count,
            "overfitting_verdict": verdict,
        }))
    }

    async fn generate_trade_suggestion(
        &self,
        strategy: &str,
        symbol: &str,
        capital: Decimal,
        risk_pct: Decimal,
    ) -> Result<Value, String> {
        let base_capital = if capital > Decimal::ZERO {
            capital
        } else {
            Decimal::from(500_000)
        };
        let base_risk = if risk_pct > Decimal::ZERO {
            risk_pct
        } else {
            Decimal::ONE
        };

        let inst = self.resolve_instrument(symbol).await?;
        let canonical_id = inst.id().clone();
        let (lot_size, tick_size) = resolve_lot_and_tick(&inst, None, None);
        let bars = self.load_daily_bars(&canonical_id).await?;
        let live_chain = self.load_chain(&canonical_id).await;
        let live_spot = self.read_spot(&canonical_id).await;
        let asset_class = Self::infer_asset_class(&inst);

        let sl_buffer_atr = Decimal::new(25, 2);
        let (canonical_strategy, zone_extractor, entry_filter) =
            Self::resolve_runner_primitives(strategy, sl_buffer_atr)?;
        let calendar = self.calendar();
        let stop_policy = OuterBufferStopPolicy::new(StopPolicyMode::OuterAtrBuffer {
            buffer_atr: sl_buffer_atr,
        });
        let hedge_policy = HedgeSynthesizer;

        let req = LoopEvalRequest {
            strategy_id: canonical_strategy.to_string(),
            symbol: canonical_id.to_string(),
            asset_class,
            session_preset: DomainSessionPreset::DailyMonthly,
            bars: bars.clone(),
            horizon_bars: 5,
            target_r: Decimal::from(3),
            atr_period: 14,
            sl_buffer_atr,
            expiry_horizon: DomainHorizon::Weekly,
            spread_cost: SpreadCostConfig::default(),
            live_chain: live_chain.clone(),
            option_chain_history: Vec::new(),
            option_chain_filter: Default::default(),
        };

        let report = StrategyLoopKernel::evaluate(
            &req,
            &calendar,
            zone_extractor.as_ref(),
            entry_filter.as_ref(),
            &stop_policy,
            &hedge_policy,
        )
        .map_err(|e| e.to_string())?;

        let clean = SplitArtifactGuard::default().clean(&bars);
        let clean_bars = &clean.adjusted_bars;
        let (spot, atr) = latest_spot_and_atr(clean_bars, 14, live_spot);

        let last_sig = report.signals.last().cloned();
        let direction = last_sig.as_ref().map(|s| s.direction);
        let is_short = matches!(direction, Some(SignalDirection::Short));

        let entry_price = last_sig
            .as_ref()
            .map(|s| s.entry_price)
            .unwrap_or(spot)
            .max(Decimal::ONE);
        let stop_loss = last_sig
            .as_ref()
            .map(|s| stop_policy.stop_price(s))
            .unwrap_or_else(|| {
                if is_short {
                    (entry_price + atr * Decimal::new(125, 2)).round_dp(2)
                } else {
                    (entry_price - atr * Decimal::new(125, 2))
                        .max(Decimal::new(5, 2))
                        .round_dp(2)
                }
            });

        let per_unit_risk = (entry_price - stop_loss)
            .abs()
            .max(atr * Decimal::new(25, 2))
            .max(Decimal::new(5, 2));
        let target_1 = if is_short {
            (entry_price - per_unit_risk * Decimal::from(2)).max(Decimal::new(5, 2))
        } else {
            entry_price + per_unit_risk * Decimal::from(2)
        }
        .round_dp(2);
        let target_2 = if is_short {
            (entry_price - per_unit_risk * Decimal::from(3)).max(Decimal::new(5, 2))
        } else {
            entry_price + per_unit_risk * Decimal::from(3)
        }
        .round_dp(2);

        let risk_amt = (base_capital * (base_risk / Decimal::from(100))).round_dp(2);
        let raw_units = (risk_amt / per_unit_risk).floor();
        let lots = if lot_size > Decimal::ONE {
            (raw_units / lot_size).floor().max(Decimal::ONE)
        } else {
            raw_units.max(Decimal::ONE)
        };
        let qty = (lots * lot_size).round_dp(0);
        let notional = (qty * entry_price).round_dp(2);
        let margin_util = ((notional / base_capital) * Decimal::from(100)).round_dp(2);

        let stat_bps = estimate_statutory_roundtrip_bps(canonical_id.symbol(), asset_class);
        let total_charges = (notional * stat_bps / Decimal::from(10_000)).round_dp(2);
        let gross_reward = per_unit_risk * Decimal::from(2) * qty;
        let net_rr = if risk_amt > Decimal::ZERO {
            ((gross_reward - total_charges) / risk_amt)
                .max(Decimal::ZERO)
                .round_dp(2)
        } else {
            Decimal::from(2)
        };

        let hedge = hedge_policy.synthesize(&HedgeSynthesisInput {
            symbol: canonical_id.symbol().to_string(),
            asset_class,
            spot,
            atr,
            horizon: DomainHorizon::Weekly,
            direction,
            zones: Some(&report.zones),
            penetration: Some(&report.penetration),
            iv_gt_rv: false,
            trap_rate_pct: report.kpis.false_sweep_stop_rate_pct,
            live_chain: &live_chain,
            lot_size,
            tick_size,
            capital: base_capital,
            spread_cost: &SpreadCostConfig::default(),
        });

        let bias = if is_short {
            "SELL / SHORT"
        } else {
            "BUY / LONG"
        };
        let reason = last_sig
            .as_ref()
            .map(|s| s.hint.clone())
            .unwrap_or_else(|| {
                format!("Zone-anchored {canonical_strategy} setup on {canonical_id} (ATR {atr:.2})")
            });

        Ok(json!({
            "strategy": strategy,
            "canonical_strategy": canonical_strategy,
            "symbol": canonical_id.to_string(),
            "signal": {
                "bias": bias,
                "reason": reason,
                "entry_price": entry_price.round_dp(2),
                "stop_loss": stop_loss.round_dp(2),
                "target_1": target_1,
                "target_2": target_2,
                "risk_reward_ratio": Decimal::from(2),
            },
            "sizing": {
                "account_capital": base_capital,
                "risk_pct": base_risk,
                "risk_amount": risk_amt,
                "quantity": qty,
                "lot_size": lot_size,
                "notional_value": notional,
                "margin_utilization_pct": margin_util,
            },
            "statutory_charges": {
                "statutory_bps": stat_bps,
                "total_charges": total_charges,
                "net_risk_reward_ratio": net_rr,
            },
            "hedge": map_hedge_dto(&hedge, live_chain.len()),
        }))
    }
}

pub fn to_domain_asset_class(v: StudyAssetClass) -> DomainAssetClass {
    match v {
        StudyAssetClass::Index => DomainAssetClass::Index,
        StudyAssetClass::FnoStock => DomainAssetClass::FnoStock,
        StudyAssetClass::Etf => DomainAssetClass::Etf,
        StudyAssetClass::Equity => DomainAssetClass::Equity,
        StudyAssetClass::Forex => DomainAssetClass::Forex,
        StudyAssetClass::Commodity => DomainAssetClass::Commodity,
    }
}

pub fn to_domain_roll_mode(v: RollBasisMode) -> DomainRollMode {
    match v {
        RollBasisMode::GrossSpot => DomainRollMode::GrossSpot,
        RollBasisMode::IncludeRollBasis => DomainRollMode::IncludeRollBasis,
        RollBasisMode::NetAfterSpreadAndCosts => DomainRollMode::NetAfterSpreadAndCosts,
    }
}
