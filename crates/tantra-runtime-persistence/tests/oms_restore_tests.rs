//! OMS restart recovery (gap 0052 part 2): rebuild an `OrderStateMachine`
//! and the `ReconcilingStream::seed_known` seeds from the order and fill
//! tables (SQLite in-memory).

mod support;

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal_macros::dec;
use tantra_core::uuid::Uuid;
use tantra_core::{
    ClientOrderId, Exchange, FeeBreakdown, FillReport, InstrumentId, Money, OrderRequest,
    OrderSide, OrderStatus, OrderType, Price, Quantity,
};
use tantra_ledger::oms::FillOutcome;
use tantra_runtime_persistence::{
    Database, FillStore, OmsRestoreError, OrderStore, migrate, restore_oms,
};

const ACCOUNT: &str = "zerodha:main";

async fn setup() -> Database {
    let db = support::test_db().await;
    migrate(&db).await.expect("migrate");
    db
}

fn ts(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(secs, 0).single().unwrap()
}

fn instrument() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap()
}

fn request(id: u128, qty: u64) -> OrderRequest {
    OrderRequest::with_id(
        Uuid::from_u128(id),
        instrument(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("2850.50").unwrap()),
        Quantity::from_u64(qty),
        "ALGO-1",
    )
    .with_client_id(ACCOUNT)
}

fn fill(fill_id: &str, broker_id: &str, id: u128, qty: u64, price: &str) -> FillReport {
    FillReport::new(
        fill_id,
        broker_id,
        Uuid::from_u128(id),
        instrument(),
        OrderSide::Buy,
        Price::from_rupees(price).unwrap(),
        Quantity::from_u64(qty),
        "ALGO-1",
        ts(2_000),
        ACCOUNT,
    )
}

/// Place an order, attach its broker id, acknowledge it, and persist fills.
async fn place(
    db: &Database,
    id: u128,
    qty: u64,
    broker_id: &str,
    fills: &[(&str, u64, &str)],
    updated: i64,
) {
    let orders = OrderStore::new(db);
    let fill_store = FillStore::new(db);
    let req = request(id, qty);
    orders.upsert(&req, ts(1_000)).await.expect("upsert");
    let cid = req.client_order_id.to_string();
    orders
        .attach_broker_order_id(&cid, broker_id, ts(1_001))
        .await
        .expect("attach");
    orders
        .update_status(&cid, OrderStatus::PendingNew, OrderStatus::New, ts(1_002))
        .await
        .expect("ack");
    for (fill_id, q, p) in fills {
        fill_store
            .insert(&fill(fill_id, broker_id, id, *q, p), "{}", ts(updated))
            .await
            .expect("fill");
    }
}

#[tokio::test]
async fn partially_filled_order_is_restored_with_exec_ids() {
    let db = setup().await;
    place(&db, 1, 100, "B1", &[("B1:40", 40, "2850")], 3_000).await;

    let mut restored = restore_oms(&db, ts(10_000), 16).await.expect("restore");
    let cid = ClientOrderId::from_uuid(Uuid::from_u128(1));
    let entry = restored.oms.entry(&cid).expect("restored entry");
    assert_eq!(entry.state(), OrderStatus::PartiallyFilled);
    assert_eq!(entry.filled_quantity(), Quantity::from_u64(40));
    assert_eq!(entry.target_quantity(), Quantity::from_u64(100));
    assert_eq!(
        entry.avg_fill_price(),
        Some(Price::try_new(dec!(2850)).unwrap())
    );
    assert!(entry.exec_ids().contains("B1:40"));

    // The broker replays the same fill after the restart: a no-op.
    let outcome = restored
        .oms
        .process_fill(&fill("B1:40", "B1", 1, 40, "2850"), ts(4_000))
        .expect("replay");
    assert!(matches!(outcome, FillOutcome::Duplicate { .. }));
    // A genuinely new fill still applies.
    let outcome = restored
        .oms
        .process_fill(&fill("B1:100", "B1", 1, 60, "2851"), ts(4_001))
        .expect("new fill");
    assert!(matches!(
        outcome,
        FillOutcome::Applied {
            state: OrderStatus::Filled,
            fully_filled: true
        }
    ));

    let seeds: Vec<_> = restored.seeds_for(ACCOUNT).collect();
    assert_eq!(seeds.len(), 1);
    assert_eq!(seeds[0].broker_order_id, "B1");
    assert_eq!(seeds[0].client_order_id, cid);
    assert_eq!(seeds[0].status, OrderStatus::PartiallyFilled);
    assert_eq!(seeds[0].filled, Quantity::from_u64(40));
    assert_eq!(
        seeds[0].average_price,
        Some(Price::try_new(dec!(2850)).unwrap())
    );
    assert_eq!(restored.seeds_for("angel:other").count(), 0);
}

#[tokio::test]
async fn terminal_orders_restore_only_when_updated_since_cutoff() {
    let db = setup().await;
    // Filled before the cutoff: left out.
    place(&db, 1, 10, "OLD", &[("OLD:10", 10, "100")], 500).await;
    // Filled after the cutoff: restored so a replayed final fill dedupes.
    place(&db, 2, 10, "NEW", &[("NEW:10", 10, "100")], 5_000).await;
    // Open, never filled: always restored.
    place(&db, 3, 10, "OPEN", &[], 0).await;

    let mut restored = restore_oms(&db, ts(4_000), 16).await.expect("restore");
    let old = ClientOrderId::from_uuid(Uuid::from_u128(1));
    let new = ClientOrderId::from_uuid(Uuid::from_u128(2));
    let open = ClientOrderId::from_uuid(Uuid::from_u128(3));
    assert!(restored.oms.entry(&old).is_none());
    assert_eq!(restored.oms.get_state(&new), Some(OrderStatus::Filled));
    assert_eq!(restored.oms.get_state(&open), Some(OrderStatus::New));

    let outcome = restored
        .oms
        .process_fill(&fill("NEW:10", "NEW", 2, 10, "100"), ts(6_000))
        .expect("replayed final fill");
    assert!(matches!(
        outcome,
        FillOutcome::Duplicate {
            state: OrderStatus::Filled
        }
    ));

    let mut brokers: Vec<_> = restored
        .seeds
        .iter()
        .map(|s| s.broker_order_id.as_str())
        .collect();
    brokers.sort_unstable();
    assert_eq!(brokers, ["NEW", "OPEN"]);
}

#[tokio::test]
async fn restore_refuses_more_orders_than_the_limit() {
    let db = setup().await;
    for id in 1..=3 {
        place(&db, id, 10, &format!("B{id}"), &[], 0).await;
    }
    let err = restore_oms(&db, ts(0), 2).await.expect_err("over limit");
    assert!(matches!(err, OmsRestoreError::TooManyOrders { limit: 2 }));
    assert_eq!(
        restore_oms(&db, ts(0), 3)
            .await
            .expect("at limit")
            .seeds
            .len(),
        3
    );
}

#[tokio::test]
async fn fees_are_restored_from_the_breakdown_and_unparsed_rows_counted() {
    let db = setup().await;
    place(&db, 1, 100, "B1", &[("B1:10", 10, "100")], 3_000).await;
    let breakdown = FeeBreakdown {
        brokerage: Money::inr(dec!(20)),
        stt: Money::inr(dec!(1)),
        exchange_charges: Money::inr(dec!(0.5)),
        gst: Money::inr(dec!(3.69)),
        stamp_duty: Money::inr(dec!(0.15)),
        sebi_charges: Money::inr(dec!(0.01)),
        dp_charges: Money::inr(dec!(0)),
    };
    let json = serde_json::to_string(&breakdown).expect("json");
    FillStore::new(&db)
        .insert(&fill("B1:30", "B1", 1, 20, "100"), &json, ts(3_001))
        .await
        .expect("fill with fees");

    let restored = restore_oms(&db, ts(10_000), 16).await.expect("restore");
    let entry = restored
        .oms
        .entry(&ClientOrderId::from_uuid(Uuid::from_u128(1)))
        .expect("entry");
    assert_eq!(entry.total_fees(), Money::inr(dec!(25.35)));
    assert_eq!(entry.total_commission(), Money::inr(dec!(20)));
    assert_eq!(entry.exec_ids().len(), 2);
    assert_eq!(restored.fills_without_fee_breakdown, 1);
}

#[tokio::test]
async fn pending_new_orders_without_broker_id_are_listed_as_unacknowledged() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    // Dispatched, outcome never learned: pending_new, no broker id.
    orders
        .upsert(&request(10, 5), ts(1_000))
        .await
        .expect("upsert");
    // Acknowledged: has a broker id and is not unacknowledged.
    place(&db, 11, 5, "ACKED", &[], 0).await;

    let restored = restore_oms(&db, ts(0), 16).await.expect("restore");
    assert_eq!(
        restored.unacknowledged,
        vec![(
            ClientOrderId::from_uuid(Uuid::from_u128(10)),
            ACCOUNT.to_string()
        )]
    );
    assert_eq!(restored.seeds.len(), 1);
}

#[tokio::test]
async fn restored_seed_carries_the_stored_algo_id() {
    let db = setup().await;
    place(&db, 7, 100, "B7", &[("B7:40", 40, "2850")], 3_000).await;
    let restored = restore_oms(&db, ts(10_000), 16).await.expect("restore");
    let seeds: Vec<_> = restored.seeds_for(ACCOUNT).collect();
    assert_eq!(seeds.len(), 1);
    assert_eq!(seeds[0].algo_id, "ALGO-1");
}

#[tokio::test]
async fn pending_cancel_and_replace_flags_survive_restart() {
    let db = setup().await;
    place(&db, 20, 100, "B20", &[("B20:25", 25, "2850")], 3_000).await;
    place(&db, 21, 50, "B21", &[], 0).await;

    let orders = OrderStore::new(&db);
    let cid_20 = Uuid::from_u128(20).to_string();
    orders
        .set_cancel_requested(&cid_20, Some(ts(3_100)), ts(3_100))
        .await
        .expect("set cancel_requested");
    orders
        .set_pending_replace_qty(&cid_20, Some(Quantity::from_u64(80)), ts(3_200))
        .await
        .expect("set pending_replace_qty");

    let restored = restore_oms(&db, ts(10_000), 16).await.expect("restore");
    let c20 = ClientOrderId::from_uuid(Uuid::from_u128(20));
    let c21 = ClientOrderId::from_uuid(Uuid::from_u128(21));
    assert!(restored.oms.is_cancel_requested(&c20));
    assert_eq!(
        restored.oms.pending_replace_quantity(&c20),
        Some(Quantity::from_u64(80))
    );
    assert!(!restored.oms.is_cancel_requested(&c21));
    assert_eq!(restored.oms.pending_replace_quantity(&c21), None);
}
