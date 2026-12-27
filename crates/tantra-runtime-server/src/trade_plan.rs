//! `POST /api/v2/trade-plan` REST preview and concrete `TradePlanPort` / `PatternPort`
//! implementations (`tantra-runtime` plan 0006 P4/P5, `tantra-agent` plan 0014).

use std::sync::{Arc, OnceLock, Weak};

use axum::{extract::State, response::Response};
use rust_decimal::Decimal;
use serde_json::json;
use tantra_agent_core::screener_ports::ResearchPortError;
use tantra_agent_core::trade_plan_ports::{
    PatternPort, PatternScanRequest, TradePlanOverrides, TradePlanPort, TradePlanPresetInfo,
    TradePlanRequest,
};
use tantra_core::chart_pattern::{ChartPattern, PatternStage};
use tantra_core::sizing::SizingMethod;
use tantra_core::{
    Bar, InstrumentId, Money, OrderSide, Price, Quantity, RiskBudget, SignalDirection, Timeframe,
};
use tantra_market_compute::indicators::signals::patterns::{PatternAnalyzer, PatternParams};
use tantra_market_compute::indicators::{Atr, Indicator, Sma};
use tantra_research::TradePlanSpec;
use tantra_research::trade_manager::{list_presets, preset_spec};
use tantra_research::trade_plan::{MaKind, PlanSubject, PlannerInputs, TradePlan, TradePlanner};
use tantra_runtime_api::parse_instrument_id;
use tantra_runtime_api::trade_plan::{TradePlanPreviewRequest, TradePlanPreviewResponse};
use tantra_runtime_api::wire::{
    BarAggregation, BarSpecification, ErrorCode, ErrorDetail, PriceType,
};
use tantra_runtime_engine::runtime::market_feed::core_interval;
use tantra_runtime_engine::runtime::market_feed::ports::{BarReader, BarRequest};

use crate::market::{port_failure, success, unprocessable};
use crate::{ApiJson, AppState};

const MIN_DAILY_BARS: usize = 14;
const DEFAULT_RISK_PCT: Decimal = Decimal::from_parts(1, 0, 0, false, 2); // 0.01 (1%)
const DEFAULT_CAPITAL: Decimal = Decimal::from_parts(100_000, 0, 0, false, 0); // 100,000
const TRADE_PLAN_GAP_REF: &str =
    "tantra-runtime/docs/plans/0006-trade-manager-backtest-and-synthetic-brackets.md";

fn to_feed_spec(
    spec: BarSpecification,
) -> tantra_runtime_engine::runtime::market_feed::wire::BarSpecification {
    let aggregation = match spec.aggregation() {
        BarAggregation::Second => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Second
        }
        BarAggregation::Minute => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Minute
        }
        BarAggregation::Hour => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Hour
        }
        BarAggregation::Day => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Day
        }
        BarAggregation::Week => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Week
        }
        BarAggregation::Month => {
            tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Month
        }
    };
    let price_type = match spec.price_type() {
        PriceType::Last => tantra_runtime_engine::runtime::market_feed::wire::PriceType::Last,
        PriceType::Bid => tantra_runtime_engine::runtime::market_feed::wire::PriceType::Bid,
        PriceType::Ask => tantra_runtime_engine::runtime::market_feed::wire::PriceType::Ask,
        PriceType::Open | PriceType::High | PriceType::Low => {
            tantra_runtime_engine::runtime::market_feed::wire::PriceType::Last
        }
    };
    let step = u32::try_from(spec.step()).unwrap_or(u32::MAX);
    tantra_runtime_engine::runtime::market_feed::wire::BarSpecification::new(
        step,
        aggregation,
        price_type,
    )
}

fn daily_bar_request(instrument: InstrumentId) -> Result<BarRequest, String> {
    let spec = tantra_runtime_engine::runtime::market_feed::wire::BarSpecification::new(
        1,
        tantra_runtime_engine::runtime::market_feed::wire::BarAggregation::Day,
        tantra_runtime_engine::runtime::market_feed::wire::PriceType::Last,
    );
    BarRequest::new(instrument, spec, None, None).map_err(|e| e.to_string())
}

fn apply_overrides(
    spec: &mut TradePlanSpec,
    overrides: Option<&TradePlanOverrides>,
    explicit_risk_pct: Option<Decimal>,
) {
    let mut sizing_overridden = false;
    if let Some(ov) = overrides {
        if let Some(entry) = ov.entry.clone() {
            spec.entry = entry;
        }
        if let Some(stop) = ov.stop.clone() {
            spec.stop = stop;
        }
        if let Some(trail) = ov.trail.clone() {
            spec.trail = trail;
        }
        if let Some(targets) = ov.targets.clone() {
            spec.targets = targets;
        }
        if let Some(sizing) = ov.sizing.clone() {
            spec.sizing = sizing;
            sizing_overridden = true;
        }
        if let Some(min_rr) = ov.min_reward_risk {
            spec.min_reward_risk = Some(min_rr);
        }
    }
    if !sizing_overridden
        && let Some(risk) = explicit_risk_pct
        && matches!(spec.sizing.method, SizingMethod::FixedFractional { .. })
    {
        spec.sizing.method = SizingMethod::FixedFractional { risk_pct: risk };
    }
}

#[derive(Debug)]
enum PlanBuildError {
    InvalidInput(String),
    Port(tantra_runtime_engine::runtime::market_feed::ports::PortError),
}

async fn compute_trade_plan(
    bar_reader: &dyn BarReader,
    instrument: InstrumentId,
    preset: &str,
    capital: Decimal,
    risk_pct: Option<Decimal>,
    use_pattern: bool,
    overrides: Option<&TradePlanOverrides>,
) -> Result<(TradePlan, Option<ChartPattern>), PlanBuildError> {
    if capital <= Decimal::ZERO {
        return Err(PlanBuildError::InvalidInput(
            "capital must be positive".to_string(),
        ));
    }
    let resolved_risk = risk_pct.unwrap_or(DEFAULT_RISK_PCT);
    if resolved_risk <= Decimal::ZERO || resolved_risk > Decimal::ONE {
        return Err(PlanBuildError::InvalidInput(
            "risk_pct must be in (0, 1]".to_string(),
        ));
    }

    let mut spec = preset_spec(preset).map_err(|e| PlanBuildError::InvalidInput(e.to_string()))?;
    apply_overrides(&mut spec, overrides, risk_pct);

    let req = daily_bar_request(instrument.clone()).map_err(PlanBuildError::InvalidInput)?;
    let bars = bar_reader
        .read_bars(&req)
        .await
        .map_err(PlanBuildError::Port)?;

    if bars.len() < MIN_DAILY_BARS {
        return Err(PlanBuildError::InvalidInput(format!(
            "insufficient daily bars for {instrument}: need at least {MIN_DAILY_BARS}, got {}",
            bars.len()
        )));
    }

    let mut atr14 = Atr::new(14);
    let mut sma10 = Sma::new(10);
    let mut sma20 = Sma::new(20);
    let mut sma50 = Sma::new(50);
    let mut adv20_sma = Sma::new(20);
    let mut adr14_sma = Sma::new(14);

    let mut atr_val = None;
    let mut sma10_val = None;
    let mut sma20_val = None;
    let mut sma50_val = None;
    let mut adv20_val = None;
    let mut adr_pct_val = None;

    for bar in &bars {
        atr_val = atr14.update(bar);
        sma10_val = sma10.update(bar.close.value());
        sma20_val = sma20.update(bar.close.value());
        sma50_val = sma50.update(bar.close.value());
        adv20_val = adv20_sma.update(bar.volume.value());
        if bar.close.value() > Decimal::ZERO {
            let range_pct =
                (bar.high.value() - bar.low.value()) / bar.close.value() * Decimal::from(100);
            adr_pct_val = adr14_sma.update(range_pct);
        }
    }

    let last_bar = bars
        .last()
        .ok_or_else(|| PlanBuildError::InvalidInput("no bars available".to_string()))?;
    let recent = &bars[bars.len().saturating_sub(10)..];
    let swing_low = recent.iter().map(|b| b.low).min();
    let swing_high = recent.iter().map(|b| b.high).max();

    let mut ma_values = Vec::new();
    if let Some(v) = sma10_val {
        ma_values.push((MaKind::Sma, 10, v));
    }
    if let Some(v) = sma20_val {
        ma_values.push((MaKind::Sma, 20, v));
    }
    if let Some(v) = sma50_val {
        ma_values.push((MaKind::Sma, 50, v));
    }

    let adv20 = adv20_val.and_then(|v| Quantity::try_new(v.floor()).ok());

    let pattern = if use_pattern {
        let params = PatternParams::default();
        PatternAnalyzer::analyze(&bars, Timeframe::D1, &params)
            .into_iter()
            .last()
    } else {
        None
    };

    let (subject, side) = match &pattern {
        Some(pat) => {
            let side = match pat.direction {
                SignalDirection::Bearish => OrderSide::Sell,
                SignalDirection::Bullish | SignalDirection::Neutral => OrderSide::Buy,
            };
            (PlanSubject::ChartPattern(pat.clone()), side)
        }
        None => (PlanSubject::Direct, OrderSide::Buy),
    };

    let tick_size = Price::new(Decimal::new(5, 2)); // 0.05 tick increment
    let inputs = PlannerInputs {
        subject,
        instrument: instrument.clone(),
        side,
        last_price: last_bar.close,
        tick_size,
        atr: atr_val,
        adr_pct: adr_pct_val,
        swing_low,
        swing_high,
        day_low: Some(last_bar.low),
        day_high: Some(last_bar.high),
        ma_values,
        adv20,
        level_map: None,
        timestamp: last_bar.timestamp,
    };

    let currency = instrument.exchange().currency();
    let budget = RiskBudget::new(
        Money::new(capital, currency),
        resolved_risk,
        Quantity::from_u64(1),
    );

    let plan = TradePlanner::plan(&spec, &inputs, &budget)
        .map_err(|e| PlanBuildError::InvalidInput(e.to_string()))?;

    Ok((plan, pattern))
}

/// `POST /api/v2/trade-plan`: stateless trade-plan preview over stored daily bars.
///
/// Computes ATR(14), SMA(10/20/50), ADV20, and optional chart-pattern detection via
/// `tantra-market-compute`, then runs `TradePlanner::plan`. Places no orders and never
/// fabricates market data.
pub(crate) async fn post_trade_plan(
    State(state): State<Arc<AppState>>,
    ApiJson(req): ApiJson<TradePlanPreviewRequest>,
) -> Response {
    let overrides: Option<TradePlanOverrides> = match req.overrides {
        Some(val) => match serde_json::from_value(val) {
            Ok(parsed) => Some(parsed),
            Err(e) => {
                return unprocessable(
                    ErrorDetail::new(
                        ErrorCode::ValidationInvalidRequest,
                        format!("invalid trade plan overrides: {e}"),
                    )
                    .with_context(json!({"field": "overrides", "reason": "invalid_overrides"})),
                );
            }
        },
        None => None,
    };

    let use_pattern = req.use_pattern.unwrap_or(false);
    match compute_trade_plan(
        state.bars.as_ref(),
        req.symbol,
        &req.preset,
        req.capital,
        req.risk_pct,
        use_pattern,
        overrides.as_ref(),
    )
    .await
    {
        Ok((plan, pattern)) => success(TradePlanPreviewResponse { plan, pattern }),
        Err(PlanBuildError::InvalidInput(msg)) => {
            unprocessable(ErrorDetail::new(ErrorCode::ValidationInvalidRequest, msg))
        }
        Err(PlanBuildError::Port(err)) => port_failure(err),
    }
}

/// Concrete [`TradePlanPort`] backed by `BarReader`, `tantra-market-compute`, and [`TradePlanner`].
pub struct RuntimeTradePlanPort {
    bars: Option<Arc<dyn BarReader>>,
    loop_cell: Arc<OnceLock<Weak<AppState>>>,
}

impl RuntimeTradePlanPort {
    /// Create a [`RuntimeTradePlanPort`] from an optional direct `BarReader` and late-bound `AppState` cell.
    pub fn new(bars: Option<Arc<dyn BarReader>>, loop_cell: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { bars, loop_cell }
    }

    fn resolve_bars(&self) -> Result<Arc<dyn BarReader>, ResearchPortError> {
        if let Some(bars) = &self.bars {
            return Ok(Arc::clone(bars));
        }
        if let Some(state) = self.loop_cell.get().and_then(Weak::upgrade) {
            return Ok(Arc::clone(&state.bars));
        }
        Err(ResearchPortError::unavailable(
            "trade_plan",
            TRADE_PLAN_GAP_REF,
        ))
    }
}

#[async_trait::async_trait]
impl TradePlanPort for RuntimeTradePlanPort {
    async fn plan(&self, request: TradePlanRequest) -> Result<TradePlan, ResearchPortError> {
        let bar_reader = self.resolve_bars()?;
        let instrument = parse_instrument_id(&request.symbol)
            .map_err(|e| ResearchPortError::InvalidArgument(e.message))?;
        let capital = request.capital.unwrap_or(DEFAULT_CAPITAL);
        let (plan, _pattern) = compute_trade_plan(
            bar_reader.as_ref(),
            instrument,
            &request.preset,
            capital,
            request.risk_pct,
            request.use_pattern,
            request.overrides.as_ref(),
        )
        .await
        .map_err(|e| match e {
            PlanBuildError::InvalidInput(msg) => ResearchPortError::InvalidArgument(msg),
            PlanBuildError::Port(err) => ResearchPortError::Internal(err.to_string()),
        })?;
        Ok(plan)
    }

    async fn presets(&self) -> Result<Vec<TradePlanPresetInfo>, ResearchPortError> {
        let mut out = Vec::new();
        for id in list_presets() {
            let spec = preset_spec(id).map_err(|e| ResearchPortError::Internal(e.to_string()))?;
            let (name, description) = match id {
                "qullamaggie" => (
                    "Qullamaggie Momentum Breakout",
                    "Opening-range breakout entry, day-extreme stop, 10-SMA close trail, 1/3 scale-out at session 4.",
                ),
                "ee_plus" => (
                    "EE+ Level-Band Swing",
                    "Market entry, level-band + 0.25 ATR stop, 1 ATR trail after 2R, breakeven at 1R, 6-bar time stop.",
                ),
                "atr_swing" => (
                    "ATR Chandelier Swing",
                    "Market entry, 2x ATR stop, 22-period 3x Chandelier trail after 1R, 2R/3R target ladder.",
                ),
                "pattern_breakout" => (
                    "Pattern Breakout",
                    "Breakout trigger entry, pattern invalidation stop, 20-EMA close trail, measured-move targets.",
                ),
                _ => (id, "Canonical trade plan preset."),
            };
            out.push(TradePlanPresetInfo {
                id: id.to_string(),
                name: name.to_string(),
                description: description.to_string(),
                default_spec: spec,
            });
        }
        Ok(out)
    }
}

/// Concrete [`PatternPort`] backed by `BarReader` and [`PatternAnalyzer`].
pub struct RuntimePatternPort {
    bars: Option<Arc<dyn BarReader>>,
    loop_cell: Arc<OnceLock<Weak<AppState>>>,
}

impl RuntimePatternPort {
    /// Create a [`RuntimePatternPort`] from an optional direct `BarReader` and late-bound `AppState` cell.
    pub fn new(bars: Option<Arc<dyn BarReader>>, loop_cell: Arc<OnceLock<Weak<AppState>>>) -> Self {
        Self { bars, loop_cell }
    }

    fn resolve_bars(&self) -> Result<Arc<dyn BarReader>, ResearchPortError> {
        if let Some(bars) = &self.bars {
            return Ok(Arc::clone(bars));
        }
        if let Some(state) = self.loop_cell.get().and_then(Weak::upgrade) {
            return Ok(Arc::clone(&state.bars));
        }
        Err(ResearchPortError::unavailable(
            "chart_patterns",
            TRADE_PLAN_GAP_REF,
        ))
    }
}

#[async_trait::async_trait]
impl PatternPort for RuntimePatternPort {
    async fn scan(
        &self,
        request: PatternScanRequest,
    ) -> Result<Vec<ChartPattern>, ResearchPortError> {
        let bar_reader = self.resolve_bars()?;
        let instrument = parse_instrument_id(&request.symbol)
            .map_err(|e| ResearchPortError::InvalidArgument(e.message))?;
        let api_spec = tantra_runtime_api::parse_timeframe(&request.timeframe)
            .map_err(|e| ResearchPortError::InvalidArgument(e.message))?;
        let feed_spec = to_feed_spec(api_spec);
        let tf = core_interval(feed_spec).ok_or_else(|| {
            ResearchPortError::InvalidArgument(format!(
                "unsupported timeframe {:?}",
                request.timeframe
            ))
        })?;
        let bar_req = BarRequest::new(instrument, feed_spec, None, None)
            .map_err(|e| ResearchPortError::InvalidArgument(e.to_string()))?;
        let bars: Vec<Bar> = bar_reader
            .read_bars(&bar_req)
            .await
            .map_err(|e| ResearchPortError::Internal(e.to_string()))?;
        if bars.is_empty() {
            return Ok(Vec::new());
        }
        let slice = match request.lookback_bars {
            Some(n) if n > 0 && bars.len() > n => &bars[bars.len() - n..],
            _ => &bars[..],
        };
        let params = PatternParams {
            include_forming: request.include_forming,
            ..PatternParams::default()
        };
        let patterns = PatternAnalyzer::analyze(slice, tf, &params);
        if request.include_forming {
            Ok(patterns)
        } else {
            Ok(patterns
                .into_iter()
                .filter(|p| p.stage == PatternStage::BreakoutConfirmed)
                .collect())
        }
    }
}
