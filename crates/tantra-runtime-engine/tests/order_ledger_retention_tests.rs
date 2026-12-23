//! Retention on the in-memory ledger and the approval queue (gap 0021, plan 0018 D).

use chrono::{DateTime, Duration, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{Exchange, InstrumentId, OrderSide, TimeInForce};
use tantra_runtime_api::{ErrorCode, ErrorDetail, OrdersRequest};
use tantra_runtime_engine::exec::order_ledger::{
    Order, OrderLedger, OrderStatus, OrderType, SettledOverflow,
};
use tantra_runtime_engine::runtime::approval::ApprovalQueue;

fn iid() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "X").unwrap()
}

fn row(id: &str, at: DateTime<Utc>, status: OrderStatus) -> Order {
    Order::new(
        id,
        iid(),
        OrderSide::Buy,
        OrderType::Limit,
        dec!(10),
        Some(dec!(100)),
        TimeInForce::Day,
        at,
    )
    .with_status(status)
}

fn sell(id: &str, at: DateTime<Utc>, status: OrderStatus) -> Order {
    Order::new(
        id,
        iid(),
        OrderSide::Sell,
        OrderType::Limit,
        dec!(10),
        Some(dec!(100)),
        TimeInForce::Day,
        at,
    )
    .with_status(status)
}

#[test]
fn fold_moves_fills_into_settled_without_moving_position() {
    let now = Utc::now();
    let old = now - Duration::days(40);
    let cutoff = now - Duration::days(30);
    let ledger = OrderLedger::new();
    ledger.record(row("filled-old", old, OrderStatus::Filled).with_fill(dec!(10), dec!(100)));
    ledger.record(sell("sell-partial", old, OrderStatus::Cancelled).with_fill(dec!(4), dec!(100)));
    ledger.record(row("open-old", old, OrderStatus::Accepted));
    let position = ledger.position(&iid());
    let closable = ledger.closable(&iid(), OrderSide::Sell);

    let mut removed = ledger.fold_terminal_before(cutoff);
    removed.sort();

    assert_eq!(removed, ["filled-old", "sell-partial"]);
    assert!(ledger.get("filled-old").is_none());
    assert!(ledger.get("sell-partial").is_none());
    assert!(ledger.get("open-old").is_some());
    assert_eq!(ledger.position(&iid()), position);
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), closable);
    assert_eq!(ledger.settled(), vec![(iid(), dec!(6))]);
}

#[test]
fn fold_removes_unfilled_rows_and_refusals_adding_nothing() {
    let now = Utc::now();
    let old = now - Duration::days(40);
    let ledger = OrderLedger::new();
    ledger.record(row("cancelled-old", old, OrderStatus::Cancelled));
    ledger.record_refusal(
        row("rejected-old", old, OrderStatus::Initialized),
        ErrorDetail::new(ErrorCode::Conflict, "no"),
    );
    assert!(ledger.refusal("rejected-old").is_some());

    let mut removed = ledger.fold_terminal_before(now - Duration::days(30));
    removed.sort();

    assert_eq!(removed, ["cancelled-old", "rejected-old"]);
    assert!(ledger.refusal("rejected-old").is_none());
    assert!(ledger.settled().is_empty());
}

#[test]
fn fold_keeps_rows_filled_after_the_cutoff() {
    let now = Utc::now();
    let old = now - Duration::days(40);
    let ledger = OrderLedger::new();
    ledger.record(
        row("late-fill", old, OrderStatus::Filled)
            .with_fill(dec!(10), dec!(100))
            .with_filled_at(now),
    );
    assert!(
        ledger
            .fold_terminal_before(now - Duration::days(30))
            .is_empty()
    );
    assert!(ledger.get("late-fill").is_some());
    assert!(ledger.settled().is_empty());
}

#[test]
fn add_settled_shows_in_position_positions_and_closable() {
    let ledger = OrderLedger::new();
    ledger.add_settled(iid(), dec!(7)).unwrap();
    assert_eq!(ledger.position(&iid()), dec!(7));
    assert_eq!(ledger.positions(), vec![(iid(), dec!(7))]);
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(7));
    ledger.add_settled(iid(), dec!(-7)).unwrap();
    assert!(ledger.settled().is_empty());
    assert!(ledger.positions().is_empty());
    assert_eq!(ledger.position(&iid()), dec!(0));
}

#[test]
fn add_settled_overflow_is_an_error_and_changes_nothing() {
    let ledger = OrderLedger::new();
    ledger.add_settled(iid(), Decimal::MAX).unwrap();
    let err = ledger.add_settled(iid(), Decimal::MAX).unwrap_err();
    assert_eq!(
        err,
        SettledOverflow {
            instrument_id: iid()
        }
    );
    assert_eq!(ledger.settled(), vec![(iid(), Decimal::MAX)]);
}

#[test]
fn fold_keeps_a_row_whose_fold_would_overflow() {
    let now = Utc::now();
    let old = now - Duration::days(40);
    let ledger = OrderLedger::new();
    ledger.add_settled(iid(), Decimal::MAX).unwrap();
    ledger.record(row("big", old, OrderStatus::Filled).with_fill(dec!(10), dec!(100)));
    assert!(
        ledger
            .fold_terminal_before(now - Duration::days(30))
            .is_empty()
    );
    assert!(ledger.get("big").is_some());
    assert_eq!(ledger.settled(), vec![(iid(), Decimal::MAX)]);
}

fn request() -> OrdersRequest {
    serde_json::from_value(serde_json::json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": "buy",
        "order_type": "limit",
        "qty": "10",
        "price": "100",
    }))
    .unwrap()
}

#[test]
fn decided_items_leave_the_queue() {
    let now = Utc::now();
    let queue = ApprovalQueue::new(1);
    queue.enqueue("a".into(), request(), now).unwrap();
    assert!(queue.approve_owned(&"a".to_string()).is_some());
    assert!(queue.pending(now).is_empty());
    queue.enqueue("b".into(), request(), now).unwrap();
    assert!(queue.reject(&"b".to_string()).is_some());
    assert!(queue.pending(now).is_empty());
    queue.enqueue("c".into(), request(), now).unwrap();
    assert_eq!(queue.pending(now).len(), 1);
}
