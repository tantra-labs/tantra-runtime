//! Retention on the in-memory ledger and the approval queue (gap 0021, plan 0018 D).

use chrono::{DateTime, Duration, Utc};
use rust_decimal_macros::dec;
use tantra_core::{Exchange, InstrumentId, OrderSide, TimeInForce};
use tantra_runtime_api::{ErrorCode, ErrorDetail, OrdersRequest};
use tantra_runtime_engine::exec::order_ledger::{Order, OrderLedger, OrderStatus, OrderType};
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

#[test]
fn prune_drops_old_unfilled_terminal_rows_only() {
    let now = Utc::now();
    let old = now - Duration::days(40);
    let cutoff = now - Duration::days(30);
    let ledger = OrderLedger::new();
    ledger.record(row("cancelled-old", old, OrderStatus::Cancelled));
    ledger.record_refusal(
        row("rejected-old", old, OrderStatus::Initialized),
        ErrorDetail::new(ErrorCode::Conflict, "no"),
    );
    ledger.record(row("filled-old", old, OrderStatus::Filled).with_fill(dec!(10), dec!(100)));
    ledger.record(
        row("partial-cancelled-old", old, OrderStatus::Cancelled).with_fill(dec!(4), dec!(100)),
    );
    ledger.record(row("cancelled-new", now, OrderStatus::Cancelled));
    ledger.record(row("open-old", old, OrderStatus::Accepted));
    let before = ledger.position(&iid());
    assert!(ledger.refusal("rejected-old").is_some());

    let mut removed = ledger.prune_unfilled_terminal_before(cutoff);
    removed.sort();

    assert_eq!(removed, ["cancelled-old", "rejected-old"]);
    assert!(ledger.refusal("rejected-old").is_none());
    for kept in [
        "filled-old",
        "partial-cancelled-old",
        "cancelled-new",
        "open-old",
    ] {
        assert!(ledger.get(kept).is_some(), "{kept} must stay");
    }
    assert_eq!(ledger.position(&iid()), before);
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
