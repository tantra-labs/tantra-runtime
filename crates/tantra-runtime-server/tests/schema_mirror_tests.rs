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
    ApprovalQueueItem, BlockDealDto, OrderDto, OrderEventsPageDto, PriceAlertDto,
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
        let json = serde_json::to_value(&r).unwrap();
        assert!(json["quantity"].is_string(), "quantity is a decimal string");
        assert!(json["product"].is_string(), "product is serialized");
        round_trip::<OrderDto>(json);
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
        side: Some(tantra_runtime_api::order_flow::OrderSideDto::Buy),
        order_type: Some(tantra_runtime_api::OrderKindDto::Limit),
        qty: Some(dec!(10)),
        price: Some(dec!(99.5)),
        tif: None,
        client_order_id: None,
        product: None,
        trigger_price: None,
        variety: None,
        disclosed_qty: None,
    };
    queue.enqueue("q1".to_string(), req, now).unwrap();
    let items = queue.pending(now + chrono::Duration::milliseconds(1500));
    assert_eq!(items.len(), 1);
    round_trip::<ApprovalQueueItem>(items[0].clone());
}

/// tantra-runtime gap 0079, plan 0020 wave 2b: `PortfolioDocumentDto` mirrors the stored
/// portfolio document that `PUT /portfolios/{id}` and `GET /portfolios/{id}/document` use.
#[test]
fn portfolio_document_dto_matches_portfolio_document() {
    use tantra_core::{
        Currency, FillReport, Money, PortfolioGreeks, PortfolioMode, PortfolioPosition,
        PortfolioSource, PositionSide, Product,
    };
    use tantra_runtime_api::portfolio_flow::PortfolioDocumentDto;
    use tantra_runtime_persistence::portfolios::{
        CashEntryKind, CashLedgerEntry, ManualOrderRecord, PortfolioAccountRecord,
        PortfolioDocument, PortfolioDocumentMeta, PortfolioHeldPosition, TargetWeight,
    };

    let price = |d| Price::try_new(d).unwrap();
    let qty = |d| Quantity::try_new(d).unwrap();
    let date = chrono::NaiveDate::from_ymd_opt(2026, 11, 11).unwrap();
    let position = |tags: Vec<String>, filled: bool| PortfolioHeldPosition {
        position: PortfolioPosition {
            instrument: iid("RELIANCE"),
            side: PositionSide::Long,
            quantity: qty(dec!(10)),
            avg_price: price(dec!(2500.50)),
            unrealized_pnl: Money::inr(dec!(12.5)),
            realized_pnl: Money::inr(dec!(-3)),
        },
        product: Product::Delivery,
        group_name: filled.then(|| "core".to_string()),
        tags,
        strategy_id: filled.then(|| "momo".to_string()),
    };
    let account = |filled: bool| PortfolioAccountRecord {
        id: "acc1".to_string(),
        name: "Main".to_string(),
        mode: PortfolioMode::Paper,
        source: PortfolioSource::Simulated,
        broker: filled.then(|| "zerodha".to_string()),
        currency: Currency::Inr,
        cash: Money::inr(dec!(100000.25)),
        leverage: dec!(1.5),
        margin_used: Money::inr(dec!(10)),
        margin_available: Money::inr(dec!(90)),
        positions: vec![position(
            if filled {
                vec!["a".to_string()]
            } else {
                vec![]
            },
            filled,
        )],
        greeks: filled.then(|| PortfolioGreeks {
            delta: dec!(0.5),
            gamma: dec!(0.01),
            theta: dec!(-1.5),
            vega: dec!(2),
        }),
    };
    let mut trade = FillReport::new(
        "f1",
        "o1",
        uuid::Uuid::new_v4(),
        iid("RELIANCE"),
        OrderSide::Buy,
        price(dec!(2500.50)),
        qty(dec!(10)),
        "rest-api",
        Utc.with_ymd_and_hms(2026, 11, 11, 4, 0, 0).unwrap(),
        "acc1",
    );
    trade.client_id = Some("c1".to_string());
    let order = |filled: bool| ManualOrderRecord {
        id: "m1".to_string(),
        instrument: iid("TCS"),
        side: OrderSide::Sell,
        order_type: tantra_core::OrderType::Limit(price(dec!(3400))),
        quantity: qty(dec!(5)),
        status: tantra_core::OrderStatus::Filled,
        created_on: date,
        filled_on: filled.then_some(date),
        filled_price: filled.then(|| price(dec!(3400))),
    };
    for filled in [false, true] {
        let doc = PortfolioDocument {
            revision: 7,
            base_currency: Currency::Inr,
            accounts: vec![account(filled)],
            trades: vec![trade.clone()],
            meta: PortfolioDocumentMeta {
                name: "Growth".to_string(),
                workspace_id: filled.then(|| "main".to_string()),
                description: filled.then(|| "d".to_string()),
                kind: filled.then(|| "model".to_string()),
                benchmark: filled.then(|| "NIFTY".to_string()),
                risk_profile_id: filled.then(|| "rp".to_string()),
                starting_capital: filled.then(|| dec!(250000.75)),
                fractional_units: filled,
                target_weights: if filled {
                    vec![TargetWeight {
                        instrument: iid("TCS"),
                        weight_pct: dec!(12.5),
                    }]
                } else {
                    vec![]
                },
            },
            cash_ledger: vec![CashLedgerEntry {
                id: "c1".to_string(),
                date,
                kind: CashEntryKind::Dividend,
                instrument: filled.then(|| iid("TCS")),
                amount: dec!(42.5),
                note: filled.then(|| "div".to_string()),
            }],
            orders: vec![order(filled)],
        };
        round_trip::<PortfolioDocumentDto>(serde_json::to_value(&doc).unwrap());
    }
}
