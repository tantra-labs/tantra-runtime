//! Scheduled cash contributions: `LedgerContext::deposit_cash`,
//! `StrategyRunner::on_cash_deposit` and the `Strategy::on_cashflow` hook.

use std::sync::{Arc, Mutex};

use chrono::{NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use tantra_core::{
    Bar, CashFlowEvent, CashFlowKind, Currency, Exchange, InstrumentId, MarketEvent, Money, Price,
    Quantity,
};
use tantra_runtime_engine::strategy::{
    DynStrategy, LedgerContext, OrderIntent, Strategy, StrategyContext, StrategyRunner,
};

fn event(installment: u16, amount: i64) -> CashFlowEvent {
    CashFlowEvent {
        date_ist: NaiveDate::from_ymd_opt(2025, 2, 5).unwrap(),
        amount: Money::inr(amount.into()),
        kind: CashFlowKind::Periodic,
        installment,
    }
}

fn inst() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "INFY").unwrap()
}

type Seen = Arc<Mutex<Vec<(u16, Money)>>>;

struct Recorder {
    seen: Seen,
    buy_on_cashflow: bool,
}

impl Strategy for Recorder {
    fn name(&self) -> &str {
        "recorder"
    }

    fn on_cashflow(
        &mut self,
        ctx: &mut dyn StrategyContext,
        event: &CashFlowEvent,
    ) -> tantra_runtime_engine::strategy::Result<()> {
        if let Ok(mut seen) = self.seen.lock() {
            seen.push((event.installment, ctx.cash()));
        }
        if self.buy_on_cashflow {
            ctx.submit(OrderIntent::market_buy(inst(), Quantity::from_u64(1)));
        }
        Ok(())
    }
}

fn recorder(buy: bool) -> (Recorder, Seen) {
    let seen = Arc::new(Mutex::new(Vec::new()));
    (
        Recorder {
            seen: seen.clone(),
            buy_on_cashflow: buy,
        },
        seen,
    )
}

#[test]
fn deposit_cash_adds_and_rejects_invalid() {
    let mut ctx = LedgerContext::with_cash(Money::inr(Decimal::from(1000)));
    ctx.deposit_cash(Money::inr(Decimal::from(250))).unwrap();
    assert_eq!(ctx.cash().amount(), Decimal::from(1250));

    assert!(ctx.deposit_cash(Money::inr(Decimal::from(0))).is_err());
    assert!(ctx.deposit_cash(Money::inr(Decimal::from(-5))).is_err());
    assert!(
        ctx.deposit_cash(Money::new(Decimal::from(10), Currency::Usd))
            .is_err()
    );
    assert_eq!(ctx.cash().amount(), Decimal::from(1250));
}

#[test]
fn runner_credits_cash_and_calls_hook() {
    let (strategy, seen) = recorder(false);
    let mut runner = StrategyRunner::with_context(
        strategy,
        LedgerContext::with_cash(Money::inr(Decimal::from(1000))),
    );
    let ts = Utc.with_ymd_and_hms(2025, 2, 5, 4, 0, 0).unwrap();
    runner.on_cash_deposit(&event(1, 500), ts).unwrap();

    assert_eq!(runner.context().cash().amount(), Decimal::from(1500));
    let seen = seen.lock().unwrap();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].0, 1);
    // The hook observes the already-credited balance.
    assert_eq!(seen[0].1.amount(), Decimal::from(1500));
}

#[test]
fn dyn_strategy_forwards_cashflow_hook() {
    let (strategy, seen) = recorder(false);
    let dyn_strategy = DynStrategy::new(Box::new(strategy));
    let mut runner = StrategyRunner::with_context(
        dyn_strategy,
        LedgerContext::with_cash(Money::inr(Decimal::from(0))),
    );
    let ts = Utc.with_ymd_and_hms(2025, 2, 5, 4, 0, 0).unwrap();
    runner.on_cash_deposit(&event(2, 700), ts).unwrap();
    assert_eq!(seen.lock().unwrap().len(), 1);
    assert_eq!(runner.context().cash().amount(), Decimal::from(700));
}

#[test]
fn intent_from_cashflow_is_queued_on_next_event() {
    let (strategy, _seen) = recorder(true);
    let mut runner = StrategyRunner::with_context(
        strategy,
        LedgerContext::with_cash(Money::inr(Decimal::from(0))),
    );
    let ts = Utc.with_ymd_and_hms(2025, 2, 5, 4, 0, 0).unwrap();
    runner.on_cash_deposit(&event(1, 5000), ts).unwrap();
    assert!(runner.drain_orders().is_empty());

    let price = Price::from_rupees("100.00").unwrap();
    let bar = Bar {
        instrument: inst(),
        open: price,
        high: price,
        low: price,
        close: price,
        volume: Quantity::from_u64(10),
        timestamp: ts,
        interval: tantra_core::Timeframe::D1,
    };
    runner.on_event(&MarketEvent::Bar(bar), ts).unwrap();
    assert_eq!(runner.drain_orders().len(), 1);
}
