//! Gap 0037 verification: strict quantity conversion (`QuantityError`),
//! fail-closed non-India jurisdiction check (`unsupported_jurisdiction`), and
//! error propagation through `BacktestEngine::try_run_events`.

use std::sync::Arc;

use chrono::{TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{
    Bar, CountryCode, Exchange, InstrumentId, PortError, Price, Quantity, Timeframe,
};
use tantra_risk::{RiskEngine, RiskStrictness};
use tantra_runtime_engine::backtest::{
    BacktestConfig, BacktestEngine, BacktestError, MarketEvent, NseTradingCalendar, QuantityError,
    decimal_qty_to_u64, tax_exchange_for_country,
};
use tantra_runtime_engine::strategy::{OrderIntent, Strategy, StrategyContext};

#[test]
fn decimal_qty_round_trip_and_scale_normalization() {
    // Deterministic property sweep across whole quantities, scales, and boundaries.
    let whole_samples: [u64; 10] = [
        1,
        2,
        7,
        10,
        75,
        1_000,
        999_999,
        u32::MAX as u64,
        (u64::MAX / 2),
        u64::MAX,
    ];
    for &n in &whole_samples {
        let exact = Decimal::from(n);
        assert_eq!(decimal_qty_to_u64(exact), Ok(n));
        // Trailing zeros after decimal point are still exact whole numbers.
        if let Some(scaled) = exact.checked_mul(dec!(1.0000)) {
            assert_eq!(decimal_qty_to_u64(scaled), Ok(n));
        }
    }
}

#[test]
fn decimal_qty_rejects_negative_zero_fractional_and_overflow() {
    for bad in [
        Decimal::ZERO,
        dec!(-0.00),
        dec!(-1),
        dec!(-0.01),
        dec!(-9999999999),
    ] {
        assert_eq!(
            decimal_qty_to_u64(bad),
            Err(QuantityError::NonPositive(bad)),
            "expected NonPositive for {bad}"
        );
    }

    for frac in [
        dec!(0.0001),
        dec!(0.5),
        dec!(0.99),
        dec!(1.1),
        dec!(10.75),
        dec!(999999.000001),
    ] {
        assert_eq!(
            decimal_qty_to_u64(frac),
            Err(QuantityError::Fractional(frac)),
            "expected Fractional for {frac}"
        );
    }

    let over = Decimal::from(u64::MAX) + Decimal::ONE;
    assert_eq!(decimal_qty_to_u64(over), Err(QuantityError::Overflow(over)));
    assert_eq!(
        decimal_qty_to_u64(Decimal::MAX),
        Err(QuantityError::Overflow(Decimal::MAX))
    );
}

#[test]
fn non_india_jurisdictions_fail_closed_instead_of_defaulting_to_nse() {
    assert_eq!(tax_exchange_for_country(CountryCode::In), Ok(Exchange::Nse));

    for country in [CountryCode::Us, CountryCode::Uk, CountryCode::Jp] {
        let err = tax_exchange_for_country(country)
            .expect_err("non-India venue must fail closed, never default to NSE");
        match err {
            BacktestError::UnsupportedJurisdiction {
                country: got,
                error:
                    PortError::Unavailable {
                        capability,
                        gap_ref,
                    },
            } => {
                assert_eq!(got, country);
                assert_eq!(capability, "unsupported_jurisdiction");
                assert!(
                    gap_ref.contains("tantra-ledger/docs/gaps/0028"),
                    "must cite provider gap, got: {gap_ref}"
                );
            }
            other => panic!("unexpected error for {country:?}: {other:?}"),
        }
    }
}

struct FractionalOrderStrategy {
    inst: InstrumentId,
    qty: Decimal,
    sent: bool,
}

impl Strategy for FractionalOrderStrategy {
    fn name(&self) -> &str {
        "fractional_qty_test_strategy"
    }

    fn on_bar(
        &mut self,
        ctx: &mut dyn StrategyContext,
        _bar: &Bar,
    ) -> tantra_runtime_engine::strategy::Result<()> {
        if !self.sent {
            self.sent = true;
            let qty = Quantity::try_new(self.qty).expect("positive fractional qty");
            ctx.submit(OrderIntent::market_buy(self.inst.clone(), qty));
        }
        Ok(())
    }
}

#[test]
fn try_run_events_propagates_fractional_quantity_as_run_failure() {
    let inst = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let strategy = FractionalOrderStrategy {
        inst: inst.clone(),
        qty: dec!(1.5),
        sent: false,
    };
    let mut risk = RiskEngine::default();
    let mut l = risk.limits().clone();
    l.strictness = RiskStrictness::Permissive;
    risk.set_limits(l);
    risk.register_algo_by(
        &tantra_risk::OperatorId::service("test"),
        &tantra_core::AlgoId::new("fractional_qty_test_strategy"),
        chrono::Utc::now(),
    );
    let calendar: Arc<dyn tantra_core::TradingCalendar> = Arc::new(NseTradingCalendar::new());
    let mut engine = BacktestEngine::new(strategy, risk, BacktestConfig::default(), calendar);

    let bar = Bar::try_new(
        inst,
        Timeframe::D1,
        Price::from_rupees("100.00").unwrap(),
        Price::from_rupees("105.00").unwrap(),
        Price::from_rupees("99.00").unwrap(),
        Price::from_rupees("102.00").unwrap(),
        Quantity::from_u64(1000),
        Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap(),
    )
    .unwrap();

    let err = engine
        .try_run_events(vec![MarketEvent::Bar(bar)])
        .expect_err("fractional fill quantity must fail the backtest run");
    assert_eq!(
        err,
        BacktestError::Quantity(QuantityError::Fractional(dec!(1.5)))
    );
}
