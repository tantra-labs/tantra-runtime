mod support;
use chrono::Utc;
use rust_decimal_macros::dec;

use tantra_core::{
    Currency, Exchange, FillReport, InstrumentId, Money, OrderSide, OrderStatus, OrderType,
    PositionSide, Price, Quantity, TimeInForce,
};
use tantra_ledger::repository::{
    AccountCode, AccountRecord, AccountRepository, LedgerRepository, OrderRecord, OrderRepository,
    PositionRepository,
};
use tantra_ledger::{AccountId, AlgoId, ClientOrderId, TaxLot, Transaction, TransactionId};
use tantra_runtime_persistence::migrations::migrate;
use tantra_runtime_persistence::{
    SqlxAccountStore, SqlxLedgerStore, SqlxOrderStore, SqlxPositionStore,
};

#[tokio::test]
async fn test_sqlx_order_repository_ddd() {
    let db = support::test_db().await;
    migrate(&db).await.unwrap();

    let store = SqlxOrderStore::new(&db);
    let cid = ClientOrderId::new(uuid::Uuid::from_u128(1));
    let algo = AlgoId::new("algo_momentum");
    let acc = AccountId::new("ACC_123");
    let instrument = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();

    let record = OrderRecord {
        client_order_id: cid,
        broker_order_id: Some("BROKER_999".to_string()),
        algo_id: Some(algo.clone()),
        account_id: acc.clone(),
        instrument: instrument.clone(),
        side: OrderSide::Buy,
        order_type: OrderType::Limit(Price::try_new(dec!(2500.00)).unwrap()),
        time_in_force: TimeInForce::Day,
        price: Some(Price::try_new(dec!(2500.00)).unwrap()),
        quantity: Quantity::from_u64(10),
        filled_quantity: Quantity::ZERO,
        avg_fill_price: None,
        status: OrderStatus::New,
        created_at: Utc::now(),
        updated_at: Utc::now(),
        product: None,
        variety: None,
        trigger_price: None,
    };

    // 1. Save and retrieve via OrderRepository trait
    store.save_order(&record).unwrap();
    let retrieved = store.get_order(&cid).unwrap().expect("order found");
    assert_eq!(retrieved.client_order_id, cid);
    assert_eq!(retrieved.quantity, Quantity::from_u64(10));

    // 2. Query active orders
    let active = store.list_active_orders(&algo).unwrap();
    assert_eq!(active.len(), 1);
    assert_eq!(active[0].client_order_id, cid);

    // 3. Persist to relational sqlx table
    store.persist_to_db(&record).await.unwrap();
}

#[tokio::test]
async fn test_sqlx_position_repository_ddd() {
    let db = support::test_db().await;
    migrate(&db).await.unwrap();

    let store = SqlxPositionStore::new(&db);
    let acc = AccountId::new("ACC_123");
    let instrument = InstrumentId::try_new(Exchange::Nse, "TCS").unwrap();

    let lot = TaxLot {
        lot_id: "LOT_1".into(),
        account_id: acc.clone(),
        instrument: instrument.clone(),
        side: PositionSide::Long,
        entry_price: Price::try_new(dec!(3500.00)).unwrap(),
        quantity: Quantity::from_u64(20),
        cost_basis: Money::notional(
            Price::try_new(dec!(3500.00)).unwrap(),
            Quantity::from_u64(20),
            Currency::Inr,
        ),
        remaining_quantity: Quantity::from_u64(20),
        entry_date: Utc::now().date_naive(),
        created_at: Utc::now(),
    };

    store.save_lot(&acc, &lot).unwrap();
    let positions = store.get_positions(&acc).unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].quantity, Quantity::from_u64(20));

    // Match lots on closing sell
    let fill = FillReport {
        product: tantra_core::Product::Delivery,
        fill_id: "TRADE_1".to_string(),
        order_id: "ORD_1".to_string(),
        client_order_id: uuid::Uuid::from_u128(2).into(),
        client_id: Some(acc.to_string()),
        account_id: Some(acc.to_string()),
        instrument: instrument.clone(),
        side: OrderSide::Sell,
        price: Price::try_new(dec!(3600.00)).unwrap(),
        quantity: Quantity::from_u64(10),
        algo_id: "algo_hft".into(),
        fee: Money::inr(dec!(15.00)),
        timestamp: Utc::now(),
        correlation_id: None,
        fee_breakdown: None,
        trace_context: None,
    };

    let matched = store.match_lots(&fill).unwrap();
    assert_eq!(matched.len(), 1);
    assert_eq!(matched[0].matched_quantity, Quantity::from_u64(10));
    assert_eq!(matched[0].realized_pnl, Money::inr(dec!(1000.00))); // (3600 - 3500) * 10
}

#[tokio::test]
async fn test_sqlx_account_repository_ddd() {
    let db = support::test_db().await;
    migrate(&db).await.unwrap();

    let store = SqlxAccountStore::new(&db);
    let acc = AccountId::new("ACC_999");
    let algo = AlgoId::new("algo_hft");

    let record = AccountRecord {
        account_id: acc.clone(),
        algo_id: Some(algo.clone()),
        cash: Money::inr(dec!(1_000_000.00)),
        status: "active".to_string(),
        updated_at: Utc::now(),
    };

    store.save_account(&record).unwrap();
    let retrieved = store.get_account(&acc).unwrap().expect("account found");
    assert_eq!(retrieved.cash, Money::inr(dec!(1_000_000.00)));

    let list = store.list_accounts().unwrap();
    assert_eq!(list.len(), 1);

    // Persist to relational table
    store.persist_to_db(&record).await.unwrap();
}

#[tokio::test]
async fn test_sqlx_ledger_repository_ddd() {
    let db = support::test_db().await;
    migrate(&db).await.unwrap();

    let store = SqlxLedgerStore::new(&db, Currency::Inr);
    let tx_id = TransactionId::new("TX_100");

    let tx = Transaction::try_from_money_legs(
        tx_id.to_string(),
        Utc::now(),
        [(
            AccountCode::new(AccountCode::CASH_AT_BROKER),
            Money::inr(dec!(500_000.00)),
        )],
        [(
            AccountCode::new(AccountCode::OPENING_CAPITAL),
            Money::inr(dec!(500_000.00)),
        )],
        "Capital funding",
    )
    .unwrap();

    let posted_id = store.post_entry(&AccountId::new("A1"), &tx).unwrap();
    assert_eq!(posted_id, tx_id);

    let cash_bal = store
        .get_balance(
            &AccountId::new("A1"),
            &AccountCode::new(AccountCode::CASH_AT_BROKER),
        )
        .unwrap();
    assert_eq!(cash_bal, Money::inr(dec!(500_000.00)));
}
