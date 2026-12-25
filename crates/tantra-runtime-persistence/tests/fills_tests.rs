//! Fill store integration tests: exact-decimal order aggregation, automatic
//! promotion to `filled`, idempotent inserts on `trade_id`, and the
//! `fills_for_order` hook — SQLite in-memory via `Database::connect` + `migrate`.

mod support;

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal_macros::dec;
use tantra_core::{
    Exchange, FillReport, InstrumentId, OrderRequest, OrderSide, OrderStatus, OrderType, Price,
    Product, Quantity, TimeInForce,
};
use tantra_runtime_persistence::{
    Database, FillStore, FillStoreError, OrderStore, PortfolioEventKind, PortfolioEventStore,
    migrate,
};

async fn setup() -> Database {
    let db = support::test_db().await;
    let applied = migrate(&db).await.expect("migrate");
    assert_eq!(applied, (1..=27).collect::<Vec<i64>>());
    db
}

fn ts(secs: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(secs, 0).single().unwrap()
}

fn sample_request(algo_id: &str) -> OrderRequest {
    static NEXT_ID: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);
    let id = NEXT_ID.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(u128::from(id)),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("2850.50").unwrap()),
        Quantity::from_u64(100),
        algo_id,
    )
    .with_client_id("client-retail-01")
}

fn fill_report(
    fill_id: &str,
    client_order_id: uuid::Uuid,
    qty: u64,
    price: &str,
    algo_id: &str,
) -> FillReport {
    FillReport::new(
        fill_id,
        "BRK-ORDER-1",
        client_order_id,
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        Price::from_rupees(price).unwrap(),
        Quantity::from_u64(qty),
        algo_id,
        ts(1002),
        "default",
    )
}

#[tokio::test]
async fn partial_then_full_fill_aggregation_and_auto_promotion() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);

    let req = sample_request("algo-fill-01");
    let cid = req.client_order_id.to_string();
    orders.upsert(&req, ts(1000)).await.expect("upsert");
    orders
        .update_status(&cid, OrderStatus::PendingNew, OrderStatus::New, ts(1001))
        .await
        .expect("ack");

    // Partial fill: 40 @ 100.50.
    let f1 = fills
        .insert(
            &fill_report(
                "T-1",
                req.client_order_id.as_uuid(),
                40,
                "100.50",
                "algo-fill-01",
            ),
            r#"{"stt":"0.60","exchange":"0.05"}"#,
            ts(1002),
        )
        .await
        .expect("insert T-1");
    assert_eq!(f1.trade_id, "T-1");
    assert_eq!(f1.quantity(), dec!(40));
    assert_eq!(f1.price(), dec!(100.5));
    assert_eq!(f1.side(), Some(OrderSide::Buy));
    assert_eq!(f1.fee_breakdown_json, r#"{"stt":"0.60","exchange":"0.05"}"#);

    let order = orders.get_by_client_order_id(&cid).await.unwrap().unwrap();
    assert_eq!(order.filled_quantity(), dec!(40));
    assert_eq!(order.avg_fill_price(), Some(dec!(100.5)));
    // Not complete yet: status untouched by aggregation.
    assert_eq!(order.status(), Some(OrderStatus::New));

    // Idempotent re-insert: same trade_id returns the existing row and does
    // not double-count aggregates (even with a different caller timestamp).
    let f1_again = fills
        .insert(
            &fill_report(
                "T-1",
                req.client_order_id.as_uuid(),
                40,
                "100.50",
                "algo-fill-01",
            ),
            "{}",
            ts(9999),
        )
        .await
        .expect("idempotent insert T-1");
    assert_eq!(f1, f1_again);
    let order = orders.get_by_client_order_id(&cid).await.unwrap().unwrap();
    assert_eq!(order.filled_quantity(), dec!(40));
    assert_eq!(order.avg_fill_price(), Some(dec!(100.5)));

    // Drive to PartiallyFilled, then complete the order.
    orders
        .update_status(
            &cid,
            OrderStatus::New,
            OrderStatus::PartiallyFilled,
            ts(1003),
        )
        .await
        .expect("partial ack");

    // Full fill: 60 @ 333.33 → total 100, exact weighted average
    // (40 * 100.50 + 60 * 333.33) / 100 = (4020 + 19999.80) / 100 = 240.198.
    let f2 = fills
        .insert(
            &fill_report(
                "T-2",
                req.client_order_id.as_uuid(),
                60,
                "333.33",
                "algo-fill-01",
            ),
            r#"{"stt":"4.00"}"#,
            ts(1004),
        )
        .await
        .expect("insert T-2");
    assert_eq!(f2.trade_id, "T-2");
    assert_eq!(f2.quantity(), dec!(60));

    let order = orders.get_by_client_order_id(&cid).await.unwrap().unwrap();
    assert_eq!(order.filled_quantity(), dec!(100));
    assert_eq!(order.avg_fill_price(), Some(dec!(240.198)));
    // Auto-promoted: filled_quantity reached the requested quantity.
    assert_eq!(order.status(), Some(OrderStatus::Filled));
}

#[tokio::test]
async fn fills_for_order_returns_inserted_fills_in_order() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);

    let req = sample_request("algo-fill-02");
    let cid = req.client_order_id.to_string();
    orders.upsert(&req, ts(1000)).await.expect("upsert");
    orders
        .update_status(&cid, OrderStatus::PendingNew, OrderStatus::New, ts(1001))
        .await
        .expect("ack");

    let f1 = fills
        .insert(
            &fill_report(
                "T-10",
                req.client_order_id.as_uuid(),
                25,
                "100.00",
                "algo-fill-02",
            ),
            "{}",
            ts(1002),
        )
        .await
        .expect("T-10");
    let f2 = fills
        .insert(
            &fill_report(
                "T-11",
                req.client_order_id.as_uuid(),
                75,
                "101.25",
                "algo-fill-02",
            ),
            "{}",
            ts(1003),
        )
        .await
        .expect("T-11");

    let persisted = orders.fills_for_order(&cid).await.expect("fills_for_order");
    assert_eq!(persisted.len(), 2);
    assert_eq!(persisted[0].trade_id, "T-10");
    assert_eq!(persisted[1].trade_id, "T-11");
    assert_eq!(persisted[0].id, f1.id);
    assert_eq!(persisted[1].id, f2.id);
    // `fill_report` stamps every fill with ts(1002); insert time is separate.
    assert_eq!(persisted[0].executed_at, ts(1002));
    assert_eq!(persisted[1].executed_at, ts(1002));
    assert_eq!(persisted[0].created_at, ts(1002));
    assert_eq!(persisted[1].created_at, ts(1003));

    // Lookups by trade id.
    assert!(fills.get_by_trade_id("T-10").await.unwrap().is_some());
    assert!(fills.get_by_trade_id("T-11").await.unwrap().is_some());
    assert!(fills.get_by_trade_id("MISSING").await.unwrap().is_none());

    // An unrelated order reports no fills.
    let other = sample_request("algo-fill-03");
    orders.upsert(&other, ts(1010)).await.unwrap();
    let none = orders
        .fills_for_order(&other.client_order_id.to_string())
        .await
        .unwrap();
    assert!(none.is_empty());
}

#[tokio::test]
async fn completed_single_fill_promotes_market_order_to_filled() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);

    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(2),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Sell,
        OrderType::Market,
        Quantity::from_u64(10),
        "algo-fill-04",
    );
    let cid = req.client_order_id.to_string();
    orders.upsert(&req, ts(1000)).await.expect("upsert");
    orders
        .update_status(&cid, OrderStatus::PendingNew, OrderStatus::New, ts(1001))
        .await
        .expect("ack");
    assert_eq!(req.tif, TimeInForce::Day);

    fills
        .insert(
            &FillReport::new(
                "T-100",
                "BRK-2",
                req.client_order_id,
                InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
                OrderSide::Sell,
                Price::from_rupees("3900.00").unwrap(),
                Quantity::from_u64(10),
                "algo-fill-04",
                ts(1002),
                "default",
            ),
            "{}",
            ts(1002),
        )
        .await
        .expect("single fill");

    let order = orders.get_by_client_order_id(&cid).await.unwrap().unwrap();
    assert_eq!(order.filled_quantity(), dec!(10));
    assert_eq!(order.avg_fill_price(), Some(dec!(3900)));
    assert_eq!(order.status(), Some(OrderStatus::Filled));
}

/// Regression (gap 0052 review): a fill that lands before the broker ack
/// still promotes the order, so a late ack cannot leave a filled order open.
#[tokio::test]
async fn fill_before_ack_promotes_pending_new_to_filled() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);

    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(3),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(5),
        "algo-fill-05",
    );
    let cid = req.client_order_id.to_string();
    orders.upsert(&req, ts(1000)).await.expect("upsert");

    fills
        .insert(
            &FillReport::new(
                "T-200",
                "BRK-3",
                req.client_order_id,
                InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
                OrderSide::Buy,
                Price::from_rupees("3900.00").unwrap(),
                Quantity::from_u64(5),
                "algo-fill-05",
                ts(1001),
                "default",
            ),
            "{}",
            ts(1001),
        )
        .await
        .expect("fill before ack");

    let order = orders.get_by_client_order_id(&cid).await.unwrap().unwrap();
    assert_eq!(order.status(), Some(OrderStatus::Filled));
    // The late ack's PendingNew -> New CAS now fails instead of reopening it.
    assert!(
        orders
            .update_status(&cid, OrderStatus::PendingNew, OrderStatus::New, ts(1002))
            .await
            .is_err()
    );
}

fn fill_at(
    fill_id: &str,
    client_order_id: uuid::Uuid,
    qty: u64,
    price: &str,
    secs: i64,
    side: OrderSide,
) -> FillReport {
    let mut f = fill_report(fill_id, client_order_id, qty, price, "algo-x");
    f.timestamp = ts(secs);
    f.side = side;
    f
}

#[tokio::test]
async fn executed_at_is_the_fill_timestamp_not_the_insert_time() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);
    let req = sample_request("algo-ts");
    orders.upsert(&req, ts(1000)).await.unwrap();
    let f = fill_at(
        "T-TS",
        req.client_order_id.as_uuid(),
        10,
        "100",
        5000,
        OrderSide::Buy,
    );
    let stored = fills.insert(&f, "{}", ts(9000)).await.unwrap();
    assert_eq!(stored.executed_at, ts(5000));
    assert_eq!(stored.created_at, ts(9000));
}

#[tokio::test]
async fn trade_id_owned_by_another_order_is_a_conflict_and_changes_nothing() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);
    let a = sample_request("algo-a");
    let b = sample_request("algo-b");
    orders.upsert(&a, ts(1000)).await.unwrap();
    orders.upsert(&b, ts(1000)).await.unwrap();
    fills
        .insert(
            &fill_at(
                "T-DUP",
                a.client_order_id.as_uuid(),
                10,
                "100",
                2000,
                OrderSide::Buy,
            ),
            "{}",
            ts(2001),
        )
        .await
        .unwrap();
    let before_a = orders
        .get_by_client_order_id(&a.client_order_id.to_string())
        .await
        .unwrap();
    let before_b = orders
        .get_by_client_order_id(&b.client_order_id.to_string())
        .await
        .unwrap();

    let err = fills
        .insert(
            &fill_at(
                "T-DUP",
                b.client_order_id.as_uuid(),
                100,
                "100",
                2002,
                OrderSide::Buy,
            ),
            "{}",
            ts(2003),
        )
        .await
        .unwrap_err();
    assert!(
        matches!(err, FillStoreError::TradeIdConflict { ref trade_id, .. } if trade_id == "T-DUP")
    );

    assert_eq!(
        orders
            .get_by_client_order_id(&a.client_order_id.to_string())
            .await
            .unwrap(),
        before_a
    );
    assert_eq!(
        orders
            .get_by_client_order_id(&b.client_order_id.to_string())
            .await
            .unwrap(),
        before_b
    );
    // Same order replay stays idempotent.
    fills
        .insert(
            &fill_at(
                "T-DUP",
                a.client_order_id.as_uuid(),
                10,
                "100",
                2000,
                OrderSide::Buy,
            ),
            "{}",
            ts(2004),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn missing_from_portfolio_log_filters_orders_and_honours_cursor() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);
    let events = PortfolioEventStore::new(&db);
    let mine = sample_request("algo-m");
    let theirs = sample_request("algo-t").with_client_id("someone-else");
    orders.upsert(&mine, ts(1000)).await.unwrap();
    orders.upsert(&theirs, ts(1000)).await.unwrap();
    let m = mine.client_order_id.as_uuid();
    let t = theirs.client_order_id.as_uuid();

    let f1 = fill_at("M-1", m, 10, "100.5", 2001, OrderSide::Buy);
    let f2 = fill_at("M-2", m, 20, "101.25", 2002, OrderSide::Sell);
    let f3 = fill_at("T-1", t, 5, "50", 2003, OrderSide::Buy);
    let f4 = fill_at("M-3", m, 30, "102", 2004, OrderSide::Buy);
    let mut ids = Vec::new();
    for f in [&f1, &f2, &f3, &f4] {
        ids.push(fills.insert(f, "{}", ts(3000)).await.unwrap().id);
    }

    let all = fills
        .missing_from_portfolio_log("client-retail-01", "scope", 0, 10)
        .await
        .unwrap();
    let got: Vec<&str> = all.iter().map(|(_, f)| f.fill_id.as_str()).collect();
    assert_eq!(got, ["M-1", "M-2", "M-3"]);
    assert_eq!(all[0].0, ids[0]);
    let first = &all[0].1;
    assert_eq!(first.price.value(), dec!(100.5));
    assert_eq!(first.quantity.value(), dec!(10));
    assert_eq!(first.side, OrderSide::Buy);
    assert_eq!(first.timestamp, ts(2001));
    assert_eq!(first.client_order_id.as_uuid(), m);
    assert_eq!(all[1].1.side, OrderSide::Sell);
    assert_eq!(all[1].1.price.value(), dec!(101.25));

    // Cursor and limit.
    let after = fills
        .missing_from_portfolio_log("client-retail-01", "scope", ids[0], 1)
        .await
        .unwrap();
    assert_eq!(after.len(), 1);
    assert_eq!(after[0].1.fill_id, "M-2");

    // A logged fill is skipped, for that scope only.
    let key = format!("{m}:M-2");
    events
        .append("scope", PortfolioEventKind::Fill, Some(&key), &f2, None)
        .await
        .unwrap();
    let rest = fills
        .missing_from_portfolio_log("client-retail-01", "scope", 0, 10)
        .await
        .unwrap();
    let got: Vec<&str> = rest.iter().map(|(_, f)| f.fill_id.as_str()).collect();
    assert_eq!(got, ["M-1", "M-3"]);
    let other = fills
        .missing_from_portfolio_log("client-retail-01", "other", 0, 10)
        .await
        .unwrap();
    assert_eq!(other.len(), 3);
}

#[tokio::test]
async fn high_precision_fill_and_aggregates_round_trip_exactly() {
    // Regression (gap 0060): no REAL conversion on SQLite.
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);
    let total = dec!(123456789.123456789);
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(9001),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::new(total),
        "algo-precision",
    )
    .with_client_id("client-retail-01");
    let cid = req.client_order_id.to_string();
    orders.upsert(&req, ts(1000)).await.expect("upsert");

    let first = FillReport::new(
        "TP-1",
        "BRK-ORDER-1",
        req.client_order_id.as_uuid(),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        Price::from_rupees("1.10").unwrap(),
        Quantity::new(dec!(0.000000001)),
        "algo-precision",
        ts(1002),
        "default",
    );
    let stored = fills.insert(&first, "{}", ts(1002)).await.expect("insert");
    assert_eq!(stored.quantity(), dec!(0.000000001));
    assert_eq!(stored.price(), dec!(1.10));
    let order = orders.get_by_client_order_id(&cid).await.unwrap().unwrap();
    assert_eq!(order.filled_quantity(), dec!(0.000000001));
    assert_eq!(order.avg_fill_price(), Some(dec!(1.10)));

    let second = FillReport::new(
        "TP-2",
        "BRK-ORDER-1",
        req.client_order_id.as_uuid(),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        Price::from_rupees("0.000000001").unwrap(),
        Quantity::new(dec!(123456789.123456788)),
        "algo-precision",
        ts(1003),
        "default",
    );
    let stored = fills.insert(&second, "{}", ts(1003)).await.expect("insert");
    assert_eq!(stored.quantity(), dec!(123456789.123456788));
    assert_eq!(stored.price(), dec!(0.000000001));
    let order = orders.get_by_client_order_id(&cid).await.unwrap().unwrap();
    assert_eq!(order.filled_quantity(), total);
}

#[tokio::test]
async fn fill_source_round_trips_and_defaults_to_stream() {
    use tantra_exec_core::EventSource;
    let db = setup().await;
    let fills = FillStore::new(&db);
    let a = fill_report(
        "SRC-1",
        tantra_core::uuid::Uuid::from_u128(901),
        10,
        "100",
        "algo-s",
    );
    let b = fill_report(
        "SRC-2",
        tantra_core::uuid::Uuid::from_u128(902),
        10,
        "100",
        "algo-s",
    );
    let c = fill_report(
        "SRC-3",
        tantra_core::uuid::Uuid::from_u128(903),
        10,
        "100",
        "algo-s",
    );
    let plain = fills.insert(&a, "{}", ts(1)).await.unwrap();
    assert_eq!(plain.source, "stream");
    let est = fills
        .insert_sourced(&b, "{}", ts(2), EventSource::ReconciledEstimate)
        .await
        .unwrap();
    assert_eq!(est.source, "reconciled_estimate");
    fills
        .insert_sourced(&c, "{}", ts(3), EventSource::Reconciled)
        .await
        .unwrap();
    assert_eq!(
        fills
            .count_by_source(EventSource::ReconciledEstimate)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        fills
            .count_by_source(EventSource::Reconciled)
            .await
            .unwrap(),
        1
    );
    assert_eq!(fills.count_by_source(EventSource::Stream).await.unwrap(), 1);
}

async fn raw(db: &Database, sql: &str) {
    match db {
        Database::Sqlite(p) => sqlx::query(sql).execute(p).await.map(|_| ()),
        Database::Postgres(p) => sqlx::query(sql).execute(p).await.map(|_| ()),
    }
    .unwrap();
}

#[tokio::test]
async fn a_fills_product_survives_a_reload() {
    let db = setup().await;
    let orders = OrderStore::new(&db);
    let fills = FillStore::new(&db);
    let req = sample_request("algo-p");
    orders.upsert(&req, ts(1000)).await.unwrap();
    let id = req.client_order_id.as_uuid();
    let f = fill_report("P-1", id, 10, "100", "algo-p").with_product(Product::Intraday);
    fills.insert(&f, "{}", ts(3000)).await.unwrap();

    let got = fills
        .missing_from_portfolio_log("client-retail-01", "scope", 0, 10)
        .await
        .unwrap();
    assert_eq!(got[0].1.product, Product::Intraday);

    // A fill stored before migration 027 (NULL product) reads as delivery.
    raw(&db, "UPDATE fills SET product = NULL").await;
    let got = fills
        .missing_from_portfolio_log("client-retail-01", "scope", 0, 10)
        .await
        .unwrap();
    assert_eq!(got[0].1.product, Product::Delivery);

    // An unknown token is corrupt, not silently delivery.
    raw(&db, "UPDATE fills SET product = 'bogus'").await;
    let err = fills
        .missing_from_portfolio_log("client-retail-01", "scope", 0, 10)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        FillStoreError::Corrupt {
            field: "product",
            ..
        }
    ));
}
