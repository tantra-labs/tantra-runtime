use std::collections::BTreeMap;
use std::sync::Arc;

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use serde_json::json;
use tantra_core::{
    AlgoId, Bar, CashFlowSchedule, CashFlowScheduleParts, ContributionCadence, Exchange,
    InstrumentId, Money, OrderSide, Price, PriceBand, Quantity, Timeframe,
};
use tantra_risk::{OperatorId, OtrConfig, RiskEngine, RiskLimits};
use tantra_runtime_api::ErrorCode;
use tantra_runtime_engine::backtest::{
    BacktestConfig, BacktestEngine, MarketEvent, NseTradingCalendar,
};
use tantra_runtime_engine::runtime::quant_adapters::india_fee_schedule;
use tantra_runtime_engine::runtime::registry::StrategyRegistry;
use tantra_runtime_engine::strategy::{
    CoreSwingRotation, EqualWeightLotSipRebalancer, LedgerContext, Strategy,
};

fn inst(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

fn bar(sym: &str, ts: DateTime<Utc>, close: Decimal) -> Bar {
    let p = Price::try_new(close).unwrap();
    Bar::try_new(
        inst(sym),
        Timeframe::M1,
        p,
        p,
        p,
        p,
        Quantity::from_u64(10_000),
        ts,
    )
    .unwrap()
}

fn risk_engine_for(algo: &str, instruments: &[&str]) -> RiskEngine {
    let limits = RiskLimits {
        max_notional_per_order: Some(dec!(10_000_000)),
        ..Default::default()
    };
    let mut engine = RiskEngine::new(limits, OtrConfig::default());
    engine.register_algo_by(&OperatorId::service("test"), &AlgoId::new(algo), Utc::now());
    for sym in instruments {
        let band = PriceBand::try_new(
            Price::from_rupees("1.00").unwrap(),
            Price::from_rupees("10000.00").unwrap(),
            Price::from_rupees("100.00").unwrap(),
        )
        .unwrap();
        engine.set_price_band(inst(sym), band);
    }
    engine
}

#[test]
fn builtin_dtos_expose_all_strategies_and_parameter_specs() {
    let registry = StrategyRegistry::builtin();
    let dtos = registry.builtin_dtos();
    let names: Vec<&str> = dtos.iter().map(|d| d.name.as_str()).collect();
    assert_eq!(
        names,
        vec![
            "buy_and_hold",
            "core_swing_rotation",
            "equal_weight_lot_sip",
            "rsi_reversal",
            "sip_rebalancer",
            "sma_crossover",
        ]
    );

    let ew = dtos
        .iter()
        .find(|d| d.name == "equal_weight_lot_sip")
        .unwrap();
    assert!(ew.multi_instrument);
    let ew_params: Vec<&str> = ew.parameters.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(
        ew_params,
        vec![
            "lots",
            "ignore_unaffordable",
            "sweep_residual",
            "rebalance_after_sip"
        ]
    );

    let csr = dtos
        .iter()
        .find(|d| d.name == "core_swing_rotation")
        .unwrap();
    assert!(csr.multi_instrument);
    let csr_params: Vec<&str> = csr.parameters.iter().map(|p| p.name.as_str()).collect();
    assert_eq!(
        csr_params,
        vec!["core_weight", "lookback", "rebalance_band"]
    );
}

#[test]
fn build_with_params_validates_valid_and_invalid_inputs() {
    let registry = StrategyRegistry::builtin();
    let single = [inst("INFY")];
    let multi = [inst("INFY"), inst("TCS")];

    // Valid overrides
    let mut ew_params = BTreeMap::new();
    ew_params.insert("lots".to_string(), json!(2));
    ew_params.insert("ignore_unaffordable".to_string(), json!(true));
    ew_params.insert("sweep_residual".to_string(), json!(false));
    ew_params.insert("rebalance_after_sip".to_string(), json!(true));
    let ew = registry
        .build_with_params("equal_weight_lot_sip", &multi, 1, &ew_params)
        .expect("valid equal_weight_lot_sip params");
    assert_eq!(ew.name(), "equal_weight_lot_sip");

    let mut csr_params = BTreeMap::new();
    csr_params.insert("core_weight".to_string(), json!(0.6));
    csr_params.insert("lookback".to_string(), json!(10));
    csr_params.insert("rebalance_band".to_string(), json!(0.03));
    let csr = registry
        .build_with_params("core_swing_rotation", &multi, 1, &csr_params)
        .expect("valid core_swing_rotation params");
    assert_eq!(csr.name(), "core_swing_rotation");

    let mut sma_params = BTreeMap::new();
    sma_params.insert("fast_period".to_string(), json!(5));
    sma_params.insert("slow_period".to_string(), json!(15));
    sma_params.insert("quantity".to_string(), json!(25));
    let sma = registry
        .build_with_params("sma_crossover", &single, 1, &sma_params)
        .expect("valid sma_crossover params");
    assert_eq!(sma.name(), "sma_crossover");

    // Unknown parameter -> 422
    let mut unknown = BTreeMap::new();
    unknown.insert("bogus".to_string(), json!(42));
    let err = registry
        .build_with_params("buy_and_hold", &single, 1, &unknown)
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::ValidationInvalidRequest);

    // Wrong type -> 422
    let mut bad_type = BTreeMap::new();
    bad_type.insert("lots".to_string(), json!(true));
    let err = registry
        .build_with_params("equal_weight_lot_sip", &multi, 1, &bad_type)
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::ValidationInvalidRequest);

    // Out of bounds -> 422
    let mut oob = BTreeMap::new();
    oob.insert("core_weight".to_string(), json!(1.5));
    let err = registry
        .build_with_params("core_swing_rotation", &multi, 1, &oob)
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::ValidationInvalidRequest);

    // fast_period >= slow_period -> 422
    let mut bad_sma = BTreeMap::new();
    bad_sma.insert("fast_period".to_string(), json!(10));
    bad_sma.insert("slow_period".to_string(), json!(5));
    let err = registry
        .build_with_params("sma_crossover", &single, 1, &bad_sma)
        .err()
        .unwrap();
    assert_eq!(err.code, ErrorCode::ValidationInvalidRequest);
}

#[test]
fn equal_weight_lot_sip_rebalances_sells_buys_and_handles_late_listing() {
    let t0 = DateTime::parse_from_rfc3339("2025-01-06T09:15:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let t1 = t0 + Duration::days(1);
    let t2 = t0 + Duration::days(2);

    // Late-listing unit test: AAA prints at t0, BBB has not printed yet.
    let mut strat = EqualWeightLotSipRebalancer::new(vec![inst("AAA"), inst("BBB")]);
    let mut ctx = LedgerContext::with_cash(Money::inr(dec!(10_000)));
    strat.on_bar(&mut ctx, &bar("AAA", t0, dec!(100))).unwrap();
    let intents_t0 = ctx.drain_intents();
    assert!(
        !intents_t0.is_empty(),
        "must not block waiting for late-listing BBB"
    );
    assert!(
        intents_t0
            .iter()
            .all(|i| i.side == OrderSide::Buy && i.instrument_id == inst("AAA"))
    );

    // End-to-end backtest: AAA lists on day 0 at 100, then rises to 300 on day 2
    // when BBB lists at 100 and a SIP cashflow triggers a rebalance (sell AAA, buy BBB).
    let cal = Arc::new(NseTradingCalendar::new());
    let schedule = CashFlowSchedule::try_new(CashFlowScheduleParts {
        initial_capital: Money::inr(dec!(10_000)),
        periodic_amount: Some(Money::inr(dec!(1_000))),
        sizing: None,
        cadence: ContributionCadence::EveryNDays { days: 2 },
        installments: 1,
        start_date_ist: t2.date_naive(),
        max_installments: None,
        contribution_end_date: None,
        rebalance_after_sip: true,
    })
    .unwrap();

    let mut engine = BacktestEngine::new(
        EqualWeightLotSipRebalancer::new(vec![inst("AAA"), inst("BBB")]),
        risk_engine_for("equal_weight_lot_sip", &["AAA", "BBB"]),
        BacktestConfig {
            starting_cash: dec!(10_000),
            ..Default::default()
        },
        cal.clone(),
    )
    .with_cashflow_schedule(schedule, cal.as_ref())
    .unwrap();

    let events = vec![
        MarketEvent::Bar(bar("AAA", t0, dec!(100))),
        MarketEvent::Bar(bar("AAA", t1, dec!(200))),
        MarketEvent::Bar(bar("BBB", t1, dec!(100))),
        MarketEvent::Bar(bar("AAA", t2, dec!(300))),
        MarketEvent::Bar(bar("BBB", t2, dec!(100))),
    ];

    let result = engine.try_run_events(events).unwrap();
    let has_sell_aaa = result
        .fills
        .iter()
        .any(|f| f.side == OrderSide::Sell && f.instrument == inst("AAA"));
    let has_buy_bbb = result
        .fills
        .iter()
        .any(|f| f.side == OrderSide::Buy && f.instrument == inst("BBB"));
    assert!(
        has_sell_aaa,
        "expected overweight AAA sell fill: {:?}",
        result.fills
    );
    assert!(
        has_buy_bbb,
        "expected underweight BBB buy fill: {:?}",
        result.fills
    );
}

#[test]
fn core_swing_rotation_and_rich_backtest_result_with_fee_schedule() {
    let t0 = DateTime::parse_from_rfc3339("2025-01-06T09:15:00Z")
        .unwrap()
        .with_timezone(&Utc);
    let strategy = CoreSwingRotation::new(vec![inst("CORE"), inst("SWING"), inst("IDLE")])
        .with_core_weight(dec!(0.7))
        .with_lookback(5)
        .with_rebalance_band(dec!(0.05));

    let cal = Arc::new(NseTradingCalendar::new());
    let mut engine = BacktestEngine::new(
        strategy,
        risk_engine_for("core_swing_rotation", &["CORE", "SWING", "IDLE"]),
        BacktestConfig {
            starting_cash: dec!(100_000),
            ..Default::default()
        },
        cal,
    )
    .with_fee_schedule(india_fee_schedule());

    let mut events = Vec::new();
    for day in 0..10 {
        let ts = t0 + Duration::days(day);
        // CORE stays flat at 100; SWING trends up strongly; IDLE trends down.
        let swing_px = dec!(100) + Decimal::from(day * 10);
        let idle_px = dec!(100) - Decimal::from(day * 5);
        events.push(MarketEvent::Bar(bar("CORE", ts, dec!(100))));
        events.push(MarketEvent::Bar(bar("SWING", ts, swing_px)));
        events.push(MarketEvent::Bar(bar("IDLE", ts, idle_px)));
    }

    let result = engine.try_run_events(events).unwrap();
    assert!(!result.equity_breakdown.is_empty());
    assert_eq!(result.equity_breakdown.len(), result.equity_curve.len());
    assert!(result.total_fees.total() > Decimal::ZERO);
    assert!(
        result
            .final_holdings
            .iter()
            .any(|h| h.instrument == inst("CORE")),
        "CORE should be held: {:?}",
        result.final_holdings
    );
    assert!(
        result
            .final_holdings
            .iter()
            .any(|h| h.instrument == inst("SWING")),
        "SWING should be held: {:?}",
        result.final_holdings
    );
    assert!(
        result.never_held.contains(&inst("IDLE")),
        "IDLE should be in never_held: {:?}",
        result.never_held
    );
}
