//! Mirror DTOs registered in the OpenAPI schema must round-trip the JSON the real handlers
//! emit (tantra-runtime gap 0079, plan 0020, wave 2a): real value -> JSON `A` -> mirror ->
//! JSON `B`, and `A == B`. A missing, renamed or retyped field breaks the equality.

use chrono::{TimeZone, Utc};
use rust_decimal_macros::dec;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use tantra_agent_chat_tools::ports::alert::{AlertStatus, PriceAlert};
use tantra_agent_chat_tools::ports::market::BlockDeal;
use tantra_core::{Exchange, InstrumentId, OrderSide, Price, Quantity, TimeInForce};
use tantra_runtime_api::order_flow::{
    ApprovalQueueItem, BlockDealDto, LedgerOrderDto, OrderEventsPageDto, PriceAlertDto,
};
use tantra_runtime_api::{ErrorCode, OrdersRequest};
use tantra_runtime_engine::exec::order_ledger::{
    Order, OrderLedger, OrderStatus, OrderType, RejectReason,
};
use tantra_runtime_server::ApprovalQueue;

fn round_trip<M: Serialize + DeserializeOwned>(real: Value) {
    let mirror: M = serde_json::from_value(real.clone())
        .unwrap_or_else(|e| panic!("mirror rejects the real JSON {real}: {e}"));
    let back = serde_json::to_value(&mirror).expect("mirror serializes");
    assert_eq!(real, back);
}

fn iid(sym: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, sym).unwrap()
}

#[test]
fn price_alert_dto_matches_price_alert() {
    for (status, triggered_at) in [
        (AlertStatus::Active, None),
        (AlertStatus::Triggered, Some("2026-11-12".to_string())),
        (AlertStatus::Paused, None),
    ] {
        let alert = PriceAlert {
            id: "al_1_abcd1234".to_string(),
            workspace_id: "main".to_string(),
            instrument_id: "NSE:RELIANCE".to_string(),
            price: Price::try_new(dec!(2500.50)).unwrap(),
            status,
            created_at: "2026-11-11".to_string(),
            triggered_at,
        };
        round_trip::<PriceAlertDto>(serde_json::to_value(&alert).unwrap());
    }
}

#[test]
fn block_deal_dto_matches_block_deal() {
    let deal = BlockDeal {
        instrument: iid("RELIANCE"),
        exchange: "NSE".to_string(),
        client_name: "MORGAN STANLEY ASIA SINGAPORE PTE".to_string(),
        side: "buy".to_string(),
        category: "block".to_string(),
        quantity: Quantity::try_new(dec!(500000)).unwrap(),
        price: Price::try_new(dec!(1850.05)).unwrap(),
        trade_date: Utc.with_ymd_and_hms(2026, 11, 11, 0, 0, 0).unwrap(),
    };
    round_trip::<BlockDealDto>(serde_json::to_value(&deal).unwrap());
}

fn row(id: &str, order_type: OrderType) -> Order {
    Order::new(
        id,
        iid("RELIANCE"),
        OrderSide::Buy,
        order_type,
        dec!(10),
        Some(dec!(99.5)),
        TimeInForce::Day,
        Utc.with_ymd_and_hms(2026, 11, 11, 4, 0, 0).unwrap(),
    )
}

#[test]
fn ledger_order_dto_matches_ledger_order_in_every_state() {
    let ts = Utc.with_ymd_and_hms(2026, 11, 11, 4, 5, 0).unwrap();
    let rows = [
        row("a", OrderType::Limit),
        row("b", OrderType::Market).with_status(OrderStatus::Accepted),
        row(
            "c",
            OrderType::StopMarket {
                trigger: dec!(101.25),
            },
        ),
        row(
            "d",
            OrderType::StopLimit {
                trigger: dec!(101.25),
                limit: dec!(101.5),
            },
        )
        .with_status(OrderStatus::PartiallyFilled)
        .with_fill(dec!(4), dec!(100.25))
        .with_filled_at(ts),
        row("e", OrderType::Limit)
            .with_status(OrderStatus::Rejected)
            .with_reject_reason(RejectReason::new(ErrorCode::NotFound, "refused")),
    ];
    for r in rows {
        round_trip::<LedgerOrderDto>(serde_json::to_value(&r).unwrap());
    }
}

#[test]
fn order_events_page_dto_matches_engine_page() {
    let ledger = OrderLedger::new();
    ledger.record(row("a", OrderType::Limit));
    ledger.record(row("b", OrderType::Market).with_status(OrderStatus::Filled));
    let page = ledger.events_after(0, 10).expect("cursor is not ahead");
    assert_eq!(page.events.len(), 2);
    round_trip::<OrderEventsPageDto>(serde_json::to_value(&page).unwrap());
}

#[test]
fn approval_queue_item_matches_in_memory_pending_json() {
    let queue = ApprovalQueue::new(10);
    let now = Utc.with_ymd_and_hms(2026, 11, 11, 4, 0, 0).unwrap();
    let req = OrdersRequest {
        instrument_id: Some(iid("RELIANCE")),
        side: Some("buy".to_string()),
        order_type: Some("limit".to_string()),
        qty: Some(dec!(10)),
        price: Some(dec!(99.5)),
        tif: None,
        client_order_id: None,
        product: None,
    };
    queue.enqueue("q1".to_string(), req, now).unwrap();
    let items = queue.pending(now + chrono::Duration::milliseconds(1500));
    assert_eq!(items.len(), 1);
    round_trip::<ApprovalQueueItem>(items[0].clone());
}
