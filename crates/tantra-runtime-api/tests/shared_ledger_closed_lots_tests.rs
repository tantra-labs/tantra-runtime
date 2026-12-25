//! Closed lots recorded by `SharedLedger::record_fill`: fee shares, opening time and the sink.

use std::sync::{Arc, Mutex};

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{
    AccountId, Exchange, FillReport, InstrumentId, Money, OrderSide, PositionSide, Price, Quantity,
};
use tantra_runtime_api::{ClosedLotEntry, ClosedLotSink, FillSink, SharedLedger};

fn at(minute: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 10, 5, minute, 0).unwrap()
}

fn fill(id: &str, side: OrderSide, price: i64, qty: i64, fee: Decimal, minute: u32) -> FillReport {
    let mut fill = FillReport::new(
        id,
        id,
        uuid::Uuid::new_v4(),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        side,
        Price::try_new(Decimal::from(price)).unwrap(),
        Quantity::try_new(Decimal::from(qty)).unwrap(),
        "rest-api",
        at(minute),
        "rest-api:alice",
    );
    fill.fee = Money::inr(fee);
    fill
}

fn account() -> AccountId {
    AccountId::from("rest-api:alice")
}

fn fees(lots: &[ClosedLotEntry]) -> Vec<Decimal> {
    lots.iter().map(|l| l.fees.amount()).collect()
}

/// Records what it is given, reading the ledger back to prove its locks are free.
struct Recorder {
    ledger: SharedLedger,
    calls: Mutex<Vec<(AccountId, Vec<ClosedLotEntry>)>>,
}

impl ClosedLotSink for Recorder {
    fn lots_closed(&self, account: &AccountId, lots: &[ClosedLotEntry]) {
        assert!(!self.ledger.closed_lots(account).is_empty());
        let _ = self.ledger.open_lots(account);
        let _ = self.ledger.account(account);
        self.calls
            .lock()
            .unwrap()
            .push((account.clone(), lots.to_vec()));
    }
}

#[test]
fn partial_closes_share_the_entry_fee_and_add_up_to_it() {
    let ledger = SharedLedger::new();
    ledger.record_fill(&fill("b1", OrderSide::Buy, 100, 3, dec!(10), 0));
    for (i, id) in ["s1", "s2", "s3"].into_iter().enumerate() {
        ledger.record_fill(&fill(id, OrderSide::Sell, 110, 1, dec!(0), 1 + i as u32));
    }
    let lots = ledger.closed_lots(&account());
    assert_eq!(fees(&lots), [dec!(3.3333), dec!(3.3334), dec!(3.3333)]);
    assert_eq!(fees(&lots).iter().sum::<Decimal>(), dec!(10));
    assert!(lots.iter().all(|l| l.opened_at == at(0)));
    assert_eq!(lots[2].matched_at, at(3));
}

#[test]
fn one_sale_over_two_lots_shares_the_exit_fee() {
    let ledger = SharedLedger::new();
    ledger.record_fill(&fill("b1", OrderSide::Buy, 100, 10, dec!(5), 0));
    ledger.record_fill(&fill("b2", OrderSide::Buy, 101, 30, dec!(6), 1));
    ledger.record_fill(&fill("s1", OrderSide::Sell, 110, 40, dec!(8), 2));
    let lots = ledger.closed_lots(&account());
    // 5 + 8 * 10/40, then 6 + 8 * 30/40.
    assert_eq!(fees(&lots), [dec!(7), dec!(12)]);
    assert_eq!((lots[0].opened_at, lots[1].opened_at), (at(0), at(1)));
}

#[test]
fn the_unmatched_part_of_a_sale_keeps_its_fee_share() {
    let ledger = SharedLedger::new();
    ledger.record_fill(&fill("b1", OrderSide::Buy, 100, 10, dec!(1), 0));
    ledger.record_fill(&fill("s1", OrderSide::Sell, 110, 40, dec!(8), 1));
    assert_eq!(fees(&ledger.closed_lots(&account())), [dec!(3)]);
}

#[test]
fn the_sink_gets_each_closing_fill_once_with_no_ledger_lock_held() {
    let ledger = SharedLedger::new();
    let recorder = Arc::new(Recorder {
        ledger: ledger.clone(),
        calls: Mutex::default(),
    });
    let ledger = ledger.with_closed_lot_sink(recorder.clone());
    ledger.record_fill(&fill("b1", OrderSide::Buy, 100, 10, dec!(0), 0));
    ledger.record_fill(&fill("s1", OrderSide::Sell, 110, 4, dec!(0), 1));
    ledger.record_fill(&fill("s2", OrderSide::Sell, 111, 6, dec!(0), 2));
    // Nothing left to close: no call.
    ledger.record_fill(&fill("s3", OrderSide::Sell, 112, 1, dec!(0), 3));

    let calls = recorder.calls.lock().unwrap();
    assert_eq!(calls.len(), 2);
    assert!(
        calls
            .iter()
            .all(|(a, lots)| *a == account() && lots.len() == 1)
    );
    let seen: Vec<_> = calls.iter().flat_map(|(_, l)| l.clone()).collect();
    assert_eq!(seen, ledger.closed_lots(&account()));
}

#[test]
fn a_buy_covering_a_short_closes_it_as_a_short_lot() {
    let ledger = SharedLedger::new();
    ledger.record_fill(&fill("s1", OrderSide::Sell, 100, 10, dec!(4), 0));
    assert_eq!(ledger.open_lots(&account()).len(), 1);
    assert!(ledger.closed_lots(&account()).is_empty());
    ledger.record_fill(&fill("b1", OrderSide::Buy, 90, 10, dec!(6), 1));
    let lots = ledger.closed_lots(&account());
    assert_eq!(lots.len(), 1);
    assert_eq!(lots[0].side, PositionSide::Short);
    assert_eq!(lots[0].realized_pnl, Money::inr(dec!(100)));
    assert_eq!(lots[0].fees, Money::inr(dec!(10)));
    assert_eq!((lots[0].opened_at, lots[0].matched_at), (at(0), at(1)));
    assert!(ledger.open_lots(&account()).is_empty());
}

#[test]
fn a_sell_past_the_longs_opens_a_short_with_its_fee_share() {
    let ledger = SharedLedger::new();
    ledger.record_fill(&fill("b1", OrderSide::Buy, 100, 5, dec!(0), 0));
    ledger.record_fill(&fill("s1", OrderSide::Sell, 110, 8, dec!(8), 1));
    let lots = ledger.closed_lots(&account());
    assert_eq!(lots.len(), 1);
    assert_eq!(lots[0].side, PositionSide::Long);
    assert_eq!(lots[0].matched_quantity.value(), dec!(5));
    assert_eq!(lots[0].realized_pnl, Money::inr(dec!(50)));
    assert_eq!(fees(&lots), [dec!(5)]);
    assert_eq!(ledger.open_lots(&account()).len(), 1);

    ledger.record_fill(&fill("b2", OrderSide::Buy, 100, 3, dec!(0), 2));
    let lots = ledger.closed_lots(&account());
    assert_eq!(lots.len(), 2);
    assert_eq!(lots[1].side, PositionSide::Short);
    assert_eq!(lots[1].realized_pnl, Money::inr(dec!(30)));
    // The sell's remaining 3/8 of the fee.
    assert_eq!(fees(&lots), [dec!(5), dec!(3)]);
    assert!(ledger.open_lots(&account()).is_empty());
}

#[test]
fn a_buy_past_the_shorts_opens_a_long() {
    let ledger = SharedLedger::new();
    ledger.record_fill(&fill("s1", OrderSide::Sell, 100, 4, dec!(0), 0));
    ledger.record_fill(&fill("b1", OrderSide::Buy, 90, 6, dec!(6), 1));
    let lots = ledger.closed_lots(&account());
    assert_eq!(lots.len(), 1);
    assert_eq!(lots[0].side, PositionSide::Short);
    assert_eq!(lots[0].matched_quantity.value(), dec!(4));
    assert_eq!(fees(&lots), [dec!(4)]);
    let open = ledger.open_lots(&account());
    assert_eq!(open.len(), 1);
    assert_eq!(open[0].side, PositionSide::Long);
    assert_eq!(open[0].remaining_quantity.value(), dec!(2));
}

#[test]
fn the_sink_receives_short_entries() {
    let ledger = SharedLedger::new();
    let recorder = Arc::new(Recorder {
        ledger: ledger.clone(),
        calls: Mutex::default(),
    });
    let ledger = ledger.with_closed_lot_sink(recorder.clone());
    ledger.record_fill(&fill("s1", OrderSide::Sell, 100, 10, dec!(0), 0));
    ledger.record_fill(&fill("b1", OrderSide::Buy, 95, 10, dec!(0), 1));
    let calls = recorder.calls.lock().unwrap();
    assert_eq!(calls.len(), 1);
    assert_eq!(calls[0].1[0].side, PositionSide::Short);
}

struct FillRecorder(Mutex<Vec<String>>);

impl FillSink for FillRecorder {
    fn fill_recorded(&self, fill: &FillReport) {
        self.0.lock().unwrap().push(fill.fill_id.clone());
    }
}

#[test]
fn a_fill_sink_receives_each_recorded_fill_once() {
    let recorder = Arc::new(FillRecorder(Mutex::new(Vec::new())));
    let ledger = SharedLedger::new().with_fill_sink(recorder.clone());
    ledger.record_fill(&fill("F1", OrderSide::Buy, 100, 10, Decimal::ZERO, 0));
    ledger.record_fill(&fill("F2", OrderSide::Sell, 110, 10, Decimal::ZERO, 1));
    assert_eq!(*recorder.0.lock().unwrap(), vec!["F1", "F2"]);
}

#[test]
fn a_fill_without_an_account_is_not_reported_to_the_fill_sink() {
    let recorder = Arc::new(FillRecorder(Mutex::new(Vec::new())));
    let ledger = SharedLedger::new().with_fill_sink(recorder.clone());
    let mut orphan = fill("F1", OrderSide::Buy, 100, 10, Decimal::ZERO, 0);
    orphan.account_id = None;
    ledger.record_fill(&orphan);
    assert!(recorder.0.lock().unwrap().is_empty());
}
