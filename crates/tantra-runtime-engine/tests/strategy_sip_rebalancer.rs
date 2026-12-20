//! Behavioural tests for the SIP rebalancer.

use rust_decimal::Decimal;
use tantra_core::{Bar, CashFlowEvent, CashFlowKind, Money, OrderSide, Price, Quantity};
use tantra_runtime_engine::strategy::context::InstrumentInfo;
use tantra_runtime_engine::strategy::{LedgerContext, SipRebalancer, Strategy};
use tantra_runtime_engine::testing::fixtures::{instrument, utc_nanos};

fn bar(symbol: &str, close: i64) -> Bar {
    bar_at(symbol, close, 1)
}

fn bar_at(symbol: &str, close: i64, ts: u64) -> Bar {
    let p = Price::try_new(Decimal::from(close)).expect("price");
    Bar {
        instrument: instrument(symbol),
        open: p,
        high: p,
        low: p,
        close: p,
        volume: Quantity::from_u64(1),
        timestamp: utc_nanos(ts),
        interval: tantra_core::Timeframe::M1,
    }
}

fn cashflow(amount: i64) -> CashFlowEvent {
    CashFlowEvent {
        date_ist: chrono::NaiveDate::from_ymd_opt(2024, 1, 1).expect("date"),
        amount: Money::inr(Decimal::from(amount)),
        kind: CashFlowKind::Periodic,
        installment: 1,
    }
}

fn setup(cash: i64) -> (SipRebalancer, LedgerContext) {
    let s = SipRebalancer::new(vec![instrument("AAA"), instrument("BBB")]);
    let ctx = LedgerContext::with_cash(Money::inr(Decimal::from(cash)));
    (s, ctx)
}

#[test]
fn initial_investment_splits_equally_within_budget() {
    let (mut s, mut ctx) = setup(10_000);
    s.on_bar(&mut ctx, &bar("AAA", 100)).unwrap();
    s.on_bar(&mut ctx, &bar("BBB", 50)).unwrap();
    let intents = ctx.drain_intents();
    assert_eq!(intents.len(), 2);
    // target 5000 each, budget 9900: A (universe order) 50 @100, B min(5000,4900)/50 = 98.
    assert_eq!(intents[0].instrument_id, instrument("AAA"));
    assert_eq!(intents[0].quantity.value(), Decimal::from(50));
    assert_eq!(intents[1].instrument_id, instrument("BBB"));
    assert_eq!(intents[1].quantity.value(), Decimal::from(98));
    let spent = intents[0].quantity.value() * Decimal::from(100)
        + intents[1].quantity.value() * Decimal::from(50);
    assert!(spent <= Decimal::from(9_900));
}

#[test]
fn waits_for_all_closes() {
    let (mut s, mut ctx) = setup(10_000);
    s.on_bar(&mut ctx, &bar("AAA", 100)).unwrap();
    assert!(ctx.drain_intents().is_empty());
}

#[test]
fn reinvests_only_underweight_after_cashflow() {
    let (mut s, mut ctx) = setup(10_000);
    s.on_bar(&mut ctx, &bar("AAA", 100)).unwrap();
    s.on_bar(&mut ctx, &bar("BBB", 50)).unwrap();
    assert_eq!(ctx.drain_intents().len(), 2);

    s.on_bar(&mut ctx, &bar("AAA", 100)).unwrap();
    assert!(ctx.drain_intents().is_empty());

    // Fresh context: submitted intents are unfilled here and would mark the
    // instruments busy. Model post-fill state directly.
    let mut ctx = LedgerContext::with_cash(Money::inr(Decimal::from(10_000)));
    ctx.seed_position(&instrument("AAA"), Decimal::from(300));
    ctx.deposit_cash(Money::inr(Decimal::from(10_000))).unwrap();
    s.on_cashflow(&mut ctx, &cashflow(10_000)).unwrap();
    assert!(ctx.drain_intents().is_empty());
    s.on_bar(&mut ctx, &bar("AAA", 100)).unwrap();
    let intents = ctx.drain_intents();
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].instrument_id, instrument("BBB"));
}

#[test]
fn respects_lot_size() {
    let mut s = SipRebalancer::new(vec![instrument("AAA")]);
    let mut ctx = LedgerContext::with_cash(Money::inr(Decimal::from(10_000)));
    ctx.add_instrument(InstrumentInfo {
        id: instrument("AAA"),
        lot_size: Quantity::from_u64(25),
        tick_size: Price::try_new(Decimal::new(5, 2)).expect("tick"),
    });
    s.on_bar(&mut ctx, &bar("AAA", 100)).unwrap();
    let intents = ctx.drain_intents();
    assert_eq!(intents.len(), 1);
    assert_eq!(intents[0].quantity.value(), Decimal::from(75));
}

#[test]
fn never_sells() {
    let (mut s, mut ctx) = setup(10_000);
    ctx.seed_position(&instrument("AAA"), Decimal::from(1_000));
    s.on_bar(&mut ctx, &bar("AAA", 100)).unwrap();
    s.on_bar(&mut ctx, &bar("BBB", 50)).unwrap();
    let intents = ctx.drain_intents();
    assert!(intents.iter().all(|i| i.side == OrderSide::Buy));
}

#[test]
fn waits_for_every_bar_of_the_instant_before_ordering() {
    let (mut s, mut ctx) = setup(10_000);
    // Day 1 complete: rebalance fires on the last bar of the instant, not before.
    s.on_bar(&mut ctx, &bar_at("AAA", 100, 1)).unwrap();
    assert!(ctx.drain_intents().is_empty());
    s.on_bar(&mut ctx, &bar_at("BBB", 50, 1)).unwrap();
    assert_eq!(ctx.drain_intents().len(), 2);

    // A contribution arrives; on day 2 only the first instrument has printed: no order yet
    // (BBB's close is still yesterday's).
    let mut ctx = LedgerContext::with_cash(Money::inr(Decimal::from(10_000)));
    s.on_cashflow(&mut ctx, &cashflow(10_000)).unwrap();
    s.on_bar(&mut ctx, &bar_at("AAA", 100, 2)).unwrap();
    assert!(ctx.drain_intents().is_empty());
    s.on_bar(&mut ctx, &bar_at("BBB", 55, 2)).unwrap();
    assert!(!ctx.drain_intents().is_empty());
}

#[test]
fn an_instrument_missing_from_an_instant_does_not_stall_the_rebalance() {
    let (mut s, mut ctx) = setup(10_000);
    s.on_bar(&mut ctx, &bar_at("AAA", 100, 1)).unwrap();
    s.on_bar(&mut ctx, &bar_at("BBB", 50, 1)).unwrap();
    assert_eq!(ctx.drain_intents().len(), 2);

    let mut ctx = LedgerContext::with_cash(Money::inr(Decimal::from(10_000)));
    s.on_cashflow(&mut ctx, &cashflow(10_000)).unwrap();
    // Day 2: BBB has no bar (halted); the first bar of day 3 closes out the incomplete instant.
    s.on_bar(&mut ctx, &bar_at("AAA", 100, 2)).unwrap();
    assert!(ctx.drain_intents().is_empty());
    s.on_bar(&mut ctx, &bar_at("AAA", 101, 3)).unwrap();
    assert!(!ctx.drain_intents().is_empty());
}
