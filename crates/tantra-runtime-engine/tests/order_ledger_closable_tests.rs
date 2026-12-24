//! `OrderLedger::closable`: what an order may close is what is filled, less what working orders
//! on the same side already close.

use chrono::Utc;
use rust_decimal_macros::dec;
use tantra_core::{Exchange, InstrumentId, OrderSide, TimeInForce};
use tantra_runtime_engine::exec::order_ledger::{Order, OrderLedger, OrderStatus, OrderType};

fn iid() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "X").unwrap()
}

fn row(id: &str, side: OrderSide, qty: rust_decimal::Decimal, status: OrderStatus) -> Order {
    Order::new(
        id,
        iid(),
        side,
        OrderType::Limit,
        qty,
        Some(dec!(100)),
        TimeInForce::Day,
        Utc::now(),
    )
    .with_status(status)
}

fn filled(id: &str, side: OrderSide, qty: rust_decimal::Decimal) -> Order {
    row(id, side, qty, OrderStatus::Filled).with_fill(qty, dec!(100))
}

#[test]
fn a_flat_ledger_closes_nothing() {
    let ledger = OrderLedger::new();
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(0));
    assert_eq!(ledger.closable(&iid(), OrderSide::Buy), dec!(0));
}

#[test]
fn a_filled_buy_can_be_sold_but_not_bought() {
    let ledger = OrderLedger::new();
    ledger.record(filled("b1", OrderSide::Buy, dec!(50)));
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(50));
    assert_eq!(ledger.closable(&iid(), OrderSide::Buy), dec!(0));
}

#[test]
fn an_unfilled_resting_buy_closes_nothing() {
    let ledger = OrderLedger::new();
    ledger.record(row("b1", OrderSide::Buy, dec!(50), OrderStatus::Submitted));
    assert_eq!(ledger.position(&iid()), dec!(50));
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(0));
}

#[test]
fn a_working_sell_leaves_only_the_rest_closable() {
    let ledger = OrderLedger::new();
    ledger.record(filled("b1", OrderSide::Buy, dec!(50)));
    ledger.record(row("s1", OrderSide::Sell, dec!(20), OrderStatus::Accepted));
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(30));
    ledger.record(row("s2", OrderSide::Sell, dec!(40), OrderStatus::Submitted));
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(0));
}

#[test]
fn a_partial_fill_counts_its_filled_part_as_held() {
    let ledger = OrderLedger::new();
    ledger.record(
        row("b1", OrderSide::Buy, dec!(75), OrderStatus::PartiallyFilled)
            .with_fill(dec!(25), dec!(100)),
    );
    // Only 25 is held; the other 50 is still working.
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(25));
    // A partly filled sell: its filled part is already out, its rest still working.
    ledger.record(filled("b2", OrderSide::Buy, dec!(100)));
    ledger.record(
        row(
            "s1",
            OrderSide::Sell,
            dec!(60),
            OrderStatus::PartiallyFilled,
        )
        .with_fill(dec!(10), dec!(100)),
    );
    // Held: 25 + 100 - 10 = 115; the working sell still has 50 to go.
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(65));
}

#[test]
fn a_short_mirrors_the_long() {
    let ledger = OrderLedger::new();
    ledger.record(filled("s1", OrderSide::Sell, dec!(40)));
    assert_eq!(ledger.closable(&iid(), OrderSide::Buy), dec!(40));
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(0));
    ledger.record(row("b1", OrderSide::Buy, dec!(15), OrderStatus::Submitted));
    assert_eq!(ledger.closable(&iid(), OrderSide::Buy), dec!(25));
}

#[test]
fn cancelled_and_rejected_rows_hold_and_work_nothing() {
    let ledger = OrderLedger::new();
    ledger.record(filled("b1", OrderSide::Buy, dec!(50)));
    ledger.record(row("s1", OrderSide::Sell, dec!(20), OrderStatus::Cancelled));
    ledger.record(row("s2", OrderSide::Sell, dec!(20), OrderStatus::Rejected));
    ledger.record(row("s3", OrderSide::Sell, dec!(20), OrderStatus::Expired));
    ledger.record(row("b2", OrderSide::Buy, dec!(20), OrderStatus::Cancelled));
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(50));
    // A cancelled partial keeps its filled part.
    ledger.record(
        row("b3", OrderSide::Buy, dec!(30), OrderStatus::Cancelled).with_fill(dec!(10), dec!(100)),
    );
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(60));
}

#[test]
fn it_is_never_negative() {
    let ledger = OrderLedger::new();
    ledger.record(row(
        "s1",
        OrderSide::Sell,
        dec!(100),
        OrderStatus::Submitted,
    ));
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(0));
    assert_eq!(ledger.closable(&iid(), OrderSide::Buy), dec!(0));
    ledger.record(filled("b1", OrderSide::Buy, dec!(10)));
    assert_eq!(ledger.closable(&iid(), OrderSide::Sell), dec!(0));
}

#[test]
fn another_instrument_is_not_counted() {
    let ledger = OrderLedger::new();
    ledger.record(filled("b1", OrderSide::Buy, dec!(50)));
    let other = InstrumentId::try_new(Exchange::Nse, "Y").unwrap();
    assert_eq!(ledger.closable(&other, OrderSide::Sell), dec!(0));
}

#[tokio::test]
async fn clones_share_one_submission_lock() {
    let ledger = OrderLedger::new();
    let clone = ledger.clone();
    let guard = ledger.submission_guard().await;
    let blocked = tokio::time::timeout(
        std::time::Duration::from_millis(50),
        clone.submission_guard(),
    )
    .await;
    assert!(blocked.is_err(), "the clone must wait for the first guard");
    drop(guard);
    let _second = clone.submission_guard().await;
}

#[test]
fn a_stored_order_keeps_its_product_and_an_old_row_reads_as_delivery() {
    let order = row("p1", OrderSide::Buy, dec!(1), OrderStatus::Submitted)
        .with_product(tantra_core::Product::Intraday);
    let json = order.to_stored_json().unwrap();
    let back = Order::from_stored_json(&json).unwrap();
    assert_eq!(back.product(), tantra_core::Product::Intraday);

    // A row stored before schema v23 has no `product` key.
    let mut value: serde_json::Value = serde_json::from_str(&json).unwrap();
    value.as_object_mut().unwrap().remove("product");
    let old = Order::from_stored_json(&value.to_string()).unwrap();
    assert_eq!(old.product(), tantra_core::Product::Delivery);
}
