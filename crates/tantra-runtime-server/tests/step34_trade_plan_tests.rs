//! Step 34 integration tests:
//! - P1: `BacktestEngine::attach_trade_manager` (`on_entry_fill`, `on_bar` -> `PartialExit` /
//!   `ExitAll` without `position_sizer` overwriting quantities, and MTM equity sizing).
//! - P4: `POST /api/v2/trade-plan` (valid preset + overrides -> `TradePlan`, invalid preset /
//!   overrides / insufficient bars -> 422).
//! - P5: `TradePlanPort` and `PatternPort` wired on `ToolRuntime` / `McpServer`.

use std::sync::{Arc, Mutex};

use axum::Router;
use axum::body::Body;
use axum::http::{Request, StatusCode};
use chrono::{Datelike as _, NaiveDate, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::ports::PositionSizer;
use tantra_core::sizing::{PositionSizingRequest, PositionSizingResult, SizingMethod};
use tantra_core::{
    Bar, Exchange, InstrumentId, Money, OrderSide, OrderType, PortError, Price, Quantity,
    RiskBudget, TimeInForce, Timeframe,
};
use tantra_research::trade_manager::{TradeManager, preset_spec};
use tantra_research::trade_plan::{PlanSubject, PlannerInputs, TradePlanner};
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits};
use tantra_runtime_api::SharedLedger;
use tantra_runtime_engine::backtest::{
    BacktestConfig, BacktestEngine, MarketEvent, NseTradingCalendar,
};
use tantra_runtime_engine::portfolio::profile_store::ProfileStore;
use tantra_runtime_engine::strategy::{OrderIntent, Strategy, StrategyContext};
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::{AppState, ToolRuntime, api_router_with};
use tower::util::ServiceExt;

fn ts_for(date: NaiveDate) -> UnixNanos {
    let dt = date.and_hms_opt(10, 0, 0).expect("valid time").and_utc();
    UnixNanos::from_datetime(dt)
}

fn synthetic_daily_slice(
    exchange: Exchange,
    symbol: &str,
    start: NaiveDate,
    days: usize,
) -> tantra_runtime_server::market_feed::ColumnarSlice {
    let spec = BarSpecification::new(1, BarAggregation::Day, PriceType::Last);
    let mut builder =
        ColumnarSliceBuilder::new(InstrumentId::try_new(exchange, symbol).unwrap(), spec);
    let mut cur = start;
    let mut count = 0usize;
    let mut price = 1000.0_f64;
    while count < days {
        let wd = cur.weekday();
        if wd != chrono::Weekday::Sat && wd != chrono::Weekday::Sun {
            let step = match count % 6 {
                0 => 15.0,
                1 => 10.0,
                2 => -8.0,
                3 => 12.0,
                4 => 18.0,
                _ => -6.0,
            };
            let open = price;
            let close = (price + step).max(100.0);
            let high = open.max(close) + 12.0;
            let low = open.min(close) - 10.0;
            builder
                .push(
                    ts_for(cur),
                    open,
                    high,
                    low,
                    close,
                    150_000.0 + (count as f64) * 1_000.0,
                )
                .unwrap();
            price = close;
            count += 1;
        }
        cur = cur.succ_opt().unwrap();
    }
    builder.finish().unwrap()
}

fn test_state_and_reader() -> (AppState, Arc<DatasetReader>) {
    let start = NaiveDate::from_ymd_opt(2025, 6, 16).unwrap();
    let dataset = Dataset::from_slices(vec![
        synthetic_daily_slice(Exchange::Nse, "RELIANCE", start, 40),
        synthetic_daily_slice(Exchange::Nse, "SHORT", start, 5),
    ])
    .unwrap();
    let reader = Arc::new(DatasetReader::from_dataset(dataset));
    let state = AppState::new(
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::InstrumentMaster>,
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::BarReader>,
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::QuoteReader>,
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::DepthReader>,
    );
    (state, reader)
}

fn test_app() -> Router {
    api_router_with(test_state_and_reader().0)
}

async fn post_v2(app: &Router, uri: &str, body: Value) -> (StatusCode, Value) {
    let res = app
        .clone()
        .oneshot(
            Request::builder()
                .method("POST")
                .uri(format!("/api/v2{uri}"))
                .header("content-type", "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), 1024 * 1024)
        .await
        .unwrap();
    let json: Value = serde_json::from_slice(&bytes).unwrap();
    (status, json)
}

// -----------------------------------------------------------------------------
// P4: POST /api/v2/trade-plan
// -----------------------------------------------------------------------------

#[tokio::test]
async fn post_trade_plan_valid_preset_and_overrides_returns_plan() {
    let app = test_app();
    let (status, body) = post_v2(
        &app,
        "/trade-plan",
        json!({
            "symbol": {"exchange": "NSE", "symbol": "RELIANCE"},
            "preset": "atr_swing",
            "capital": "500000",
            "risk_pct": "0.01",
            "use_pattern": false,
            "overrides": {
                "min_reward_risk": "1.5"
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::OK, "body: {body}");
    assert!(body["error"].is_null(), "body: {body}");
    let plan = &body["data"]["plan"];
    assert_eq!(plan["instrument"]["exchange"], "NSE");
    assert_eq!(plan["instrument"]["symbol"], "RELIANCE");
    assert_eq!(plan["side"], "BUY");
    let qty: Decimal = plan["quantity"].as_str().unwrap().parse().unwrap();
    assert!(qty > Decimal::ZERO);
    let entry: Decimal = plan["entry"].as_str().unwrap().parse().unwrap();
    let stop: Decimal = plan["initial_stop"].as_str().unwrap().parse().unwrap();
    assert!(stop < entry, "long stop {stop} must be below entry {entry}");
    assert!(!plan["targets"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn post_trade_plan_rejects_invalid_preset_with_422() {
    let app = test_app();
    let (status, body) = post_v2(
        &app,
        "/trade-plan",
        json!({
            "symbol": {"exchange": "NSE", "symbol": "RELIANCE"},
            "preset": "does_not_exist",
            "capital": "500000"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
    assert!(!body["error"].is_null(), "body: {body}");
}

#[tokio::test]
async fn post_trade_plan_rejects_invalid_overrides_with_422() {
    let app = test_app();
    let (status, body) = post_v2(
        &app,
        "/trade-plan",
        json!({
            "symbol": {"exchange": "NSE", "symbol": "RELIANCE"},
            "preset": "atr_swing",
            "capital": "500000",
            "overrides": {
                "unknown_field": true
            }
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
}

#[tokio::test]
async fn post_trade_plan_rejects_insufficient_bars_with_422() {
    let app = test_app();
    let (status, body) = post_v2(
        &app,
        "/trade-plan",
        json!({
            "symbol": {"exchange": "NSE", "symbol": "SHORT"},
            "preset": "atr_swing",
            "capital": "500000"
        }),
    )
    .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "body: {body}");
}

// -----------------------------------------------------------------------------
// P1: BacktestEngine::attach_trade_manager & MTM equity sizing
// -----------------------------------------------------------------------------

struct RecordingSizer {
    observed_equities: Arc<Mutex<Vec<Money>>>,
    fixed_qty: Quantity,
}

impl PositionSizer for RecordingSizer {
    fn calculate_size(
        &self,
        request: &PositionSizingRequest,
    ) -> Result<PositionSizingResult, PortError> {
        self.observed_equities
            .lock()
            .unwrap()
            .push(request.risk_budget.equity);
        Ok(PositionSizingResult {
            instrument: request.instrument.clone(),
            quantity: self.fixed_qty,
            allocated_notional: Money::new(
                request.entry_price.value() * self.fixed_qty.value(),
                request.risk_budget.equity.currency(),
            ),
            risk_at_stake: Money::new(Decimal::ZERO, request.risk_budget.equity.currency()),
            target_weight: None,
            capped_by_limit: false,
            reason: None,
        })
    }
}

struct BuyOnBarsStrategy {
    instrument: InstrumentId,
    buy_bars: Vec<usize>,
    bar_idx: usize,
}

impl Strategy for BuyOnBarsStrategy {
    fn name(&self) -> &str {
        "buy_on_bars"
    }

    fn on_bar(
        &mut self,
        ctx: &mut dyn StrategyContext,
        bar: &Bar,
    ) -> Result<(), tantra_runtime_engine::strategy::StrategyError> {
        let idx = self.bar_idx;
        self.bar_idx += 1;
        if self.buy_bars.contains(&idx) && bar.instrument == self.instrument {
            ctx.submit(OrderIntent {
                instrument_id: self.instrument.clone(),
                side: OrderSide::Buy,
                quantity: Quantity::from_u64(1),
                order_type: OrderType::Market,
                time_in_force: TimeInForce::Day,
            });
        }
        Ok(())
    }
}

fn make_bar(
    instrument: &InstrumentId,
    day_offset: i64,
    open: Decimal,
    high: Decimal,
    low: Decimal,
    close: Decimal,
) -> Bar {
    let base = NaiveDate::from_ymd_opt(2025, 7, 1)
        .unwrap()
        .and_hms_opt(9, 15, 0)
        .unwrap()
        .and_utc();
    Bar {
        instrument: instrument.clone(),
        interval: Timeframe::D1,
        open: Price::new(open),
        high: Price::new(high),
        low: Price::new(low),
        close: Price::new(close),
        volume: Quantity::from_u64(100_000),
        timestamp: base + chrono::Duration::days(day_offset),
    }
}

#[test]
fn backtest_trade_manager_partial_exit_exit_all_and_mtm_equity_sizing() {
    let inst = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let spec = preset_spec("atr_swing").unwrap();
    // Entry ~100, ATR=5 => stop=90 (1R=10). Targets: 2R=120 (1/3 qty), 3R=130 (1/3 qty).
    let inputs = PlannerInputs {
        subject: PlanSubject::Direct,
        instrument: inst.clone(),
        side: OrderSide::Buy,
        last_price: Price::new(dec!(100)),
        tick_size: Price::new(dec!(0.05)),
        atr: Some(dec!(5)),
        adr_pct: None,
        swing_low: None,
        swing_high: None,
        day_low: None,
        day_high: None,
        ma_values: vec![],
        adv20: None,
        level_map: None,
        timestamp: Utc::now(),
    };
    let budget = RiskBudget::new(Money::inr(dec!(100_000)), dec!(0.01), Quantity::from_u64(1));
    let plan = TradePlanner::plan(&spec, &inputs, &budget).unwrap();
    // Plan quantity for 1% of 100k = 1000 risk / 10 risk_per_unit = 100 shares.
    // Note: RecordingSizer will override entry order to 90 shares, and
    // TradeManager::on_entry_fill will scale target quantities proportionally (30 each).
    let tm = TradeManager::new(plan);

    let observed_equities = Arc::new(Mutex::new(Vec::new()));
    let sizer = Box::new(RecordingSizer {
        observed_equities: Arc::clone(&observed_equities),
        fixed_qty: Quantity::from_u64(90),
    });

    let config = BacktestConfig {
        starting_cash: dec!(100_000),
        warmup_bars: 0,
        ..BacktestConfig::default()
    };
    let mut risk = RiskEngine::new(RiskLimits::default(), OtrConfig::default());
    risk.register_algo_by(
        &tantra_risk::OperatorId::service("test"),
        &tantra_core::AlgoId::new("buy_on_bars"),
        Utc::now(),
    );
    let strategy = BuyOnBarsStrategy {
        instrument: inst.clone(),
        // Buy on bar 0 (90 shares @ 100) and buy again on bar 1 (90 shares @ 120)
        // so we can verify MTM equity sizing on bar 1!
        buy_bars: vec![0, 1],
        bar_idx: 0,
    };

    let mut engine = BacktestEngine::new(
        strategy,
        risk,
        config,
        Arc::new(NseTradingCalendar::default()),
    )
    .with_position_sizer(
        sizer,
        SizingMethod::FixedFractional {
            risk_pct: dec!(0.01),
        },
        dec!(0.01),
    );
    engine.attach_trade_manager(inst.clone(), tm);

    let events = vec![
        // Bar 0: entry fills at close=100 (90 shares).
        MarketEvent::Bar(make_bar(&inst, 0, dec!(99), dec!(102), dec!(98), dec!(100))),
        // Bar 1: price rises to 120 (hits 2R target -> PartialExit of 30 shares!).
        // Also strategy buys on bar 1 -> PositionSizer sees MTM equity > 100_000!
        MarketEvent::Bar(make_bar(
            &inst,
            1,
            dec!(105),
            dec!(122),
            dec!(104),
            dec!(120),
        )),
        // Bar 2: price drops to 85 (hits stop -> ExitAll remaining shares!).
        MarketEvent::Bar(make_bar(&inst, 2, dec!(118), dec!(119), dec!(85), dec!(85))),
    ];

    let result = engine.try_run_events(events).unwrap();

    // 1. Verify MTM equity was passed to PositionSizer on bar 1 (cash was ~91k, MTM equity > 100k).
    let equities = observed_equities.lock().unwrap();
    assert!(equities.len() >= 2, "expected at least 2 sizer calls");
    assert_eq!(equities[0].currency(), tantra_core::Currency::Inr);
    assert!(
        equities[1].amount() > dec!(100_000),
        "expected MTM equity > 100_000 on bar 1, got {}",
        equities[1].amount()
    );

    // 2. Verify PartialExit executed with scaled quantity (30 shares, NOT overwritten to 90 by sizer).
    let sells: Vec<_> = result
        .fills
        .iter()
        .filter(|f| f.side == OrderSide::Sell)
        .collect();
    assert_eq!(
        sells.len(),
        2,
        "expected PartialExit + ExitAll sells, got {sells:?}"
    );
    assert_eq!(
        sells[0].quantity.value(),
        dec!(29),
        "PartialExit qty must not be overwritten by PositionSizer"
    );

    // 3. Verify ExitAll closed the entire remaining position (final_holdings empty).
    assert!(
        result.final_holdings.is_empty(),
        "expected all holdings closed after ExitAll, got {:?}",
        result.final_holdings
    );
}

// -----------------------------------------------------------------------------
// P5: TradePlanPort & PatternPort wired on ToolRuntime / McpServer
// -----------------------------------------------------------------------------

#[tokio::test]
async fn tool_runtime_wires_trade_plan_and_pattern_ports_on_mcp() {
    let (_state, reader) = test_state_and_reader();
    let risk = tantra_risk::SharedRiskEngine::new(RiskEngine::new(
        RiskLimits::default(),
        OtrConfig::default(),
    ));
    let tmp = tempfile::tempdir().unwrap();
    let profiles = Arc::new(ProfileStore::new(tmp.path().join("profiles")));
    let ledger = Arc::new(SharedLedger::default());

    let runtime = ToolRuntime::from_parts(
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::InstrumentMaster>,
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::BarReader>,
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::QuoteReader>,
        Arc::clone(&reader) as Arc<dyn tantra_runtime_server::market_feed::ports::DepthReader>,
        risk,
        profiles,
        ledger,
        tmp.path(),
        None,
    )
    .unwrap();

    let mcp = runtime.mcp();

    // 1. trade_plan_presets
    let presets_res = mcp
        .call_tool("trade_plan_presets", json!({}))
        .await
        .unwrap();
    assert_eq!(presets_res["status"], "ok", "presets: {presets_res}");
    assert!(
        !presets_res["data"]["presets"]
            .as_array()
            .unwrap()
            .is_empty(),
        "expected non-empty presets"
    );

    // 2. trade_plan
    let plan_res = mcp
        .call_tool(
            "trade_plan",
            json!({
                "symbol": "RELIANCE.NSE",
                "preset": "atr_swing",
                "capital": "500000",
                "risk_pct": "0.01"
            }),
        )
        .await
        .unwrap();
    assert_eq!(plan_res["status"], "ok", "plan: {plan_res}");
    assert_eq!(plan_res["data"]["instrument"]["exchange"], "NSE");
    assert_eq!(plan_res["data"]["instrument"]["symbol"], "RELIANCE");

    // 3. chart_patterns
    let pat_res = mcp
        .call_tool(
            "chart_patterns",
            json!({
                "symbol": "RELIANCE.NSE",
                "timeframe": "1d",
                "include_forming": true
            }),
        )
        .await
        .unwrap();
    assert_eq!(pat_res["status"], "ok", "patterns: {pat_res}");
    assert!(pat_res["data"]["patterns"].is_array());
}
