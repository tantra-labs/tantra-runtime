//! Scheduled clean-up (gap 0021, plan 0018 D): old decided approvals and finished unfilled
//! orders leave the stores and memory; the paper gateway keeps only open orders.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Method, Request, StatusCode};
use chrono::{Duration, Utc};
use rust_decimal_macros::dec;
use serde_json::{Value, json};
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind, OrderSide, TimeInForce};
use tantra_runtime_engine::exec::order_ledger::{Order, OrderStatus, OrderType};
use tantra_runtime_engine::portfolio::profile_store::DEFAULT_USER_ID;
use tantra_runtime_engine::runtime::clock::FixedWallClock;
use tantra_runtime_persistence::{
    ApprovalStore, Database, OrderLedgerRepository, SqlxOrderLedgerStore, StoredLedgerRow, migrate,
};
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::retention::retention_pass;
use tantra_runtime_server::{AppState, api_router_with};
use tower::util::ServiceExt;

fn base_state() -> AppState {
    let id = InstrumentId::try_new(Exchange::Nse, "X").unwrap();
    let spec = BarSpecification::new(1, BarAggregation::Minute, PriceType::Last);
    let mut builder = ColumnarSliceBuilder::new(id.clone(), spec);
    builder
        .push(UnixNanos::from_u64(1), 100.0, 100.0, 100.0, 100.0, 1.0)
        .unwrap();
    let dataset = Dataset::from_slices(vec![builder.finish().unwrap()]).unwrap();
    let instrument = Instrument::try_new(
        id,
        InstrumentKind::Equity,
        Currency::Inr,
        dec!(25),
        dec!(0.05),
    )
    .unwrap();
    AppState::from_reader(DatasetReader::new(dataset, vec![instrument]))
}

async fn call(
    state: &AppState,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
    let mut builder = Request::builder()
        .method(method)
        .uri(format!("/api/v2{uri}"));
    let body = match body {
        Some(value) => {
            builder = builder.header("content-type", "application/json");
            Body::from(value.to_string())
        }
        None => Body::empty(),
    };
    let res = api_router_with(state.clone())
        .oneshot(builder.body(body).unwrap())
        .await
        .unwrap();
    let status = res.status();
    let bytes = axum::body::to_bytes(res.into_body(), usize::MAX)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn placement(key: &str, qty: f64, price: f64) -> Value {
    json!({
        "instrument_id": {"symbol": "X", "exchange": "NSE"},
        "side": "buy",
        "qty": qty,
        "order_type": "limit",
        "price": price,
        "client_order_id": key,
    })
}

async fn db_at(dir: &std::path::Path) -> Database {
    let url = format!("sqlite://{}?mode=rwc", dir.join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    db
}

fn order(id: &str, status: OrderStatus, created: chrono::DateTime<Utc>) -> Order {
    Order::new(
        id,
        InstrumentId::try_new(Exchange::Nse, "X").unwrap(),
        OrderSide::Buy,
        OrderType::Limit,
        dec!(10),
        Some(dec!(90)),
        TimeInForce::Day,
        created,
    )
    .with_status(status)
}

fn stored(order: &Order, updated: chrono::DateTime<Utc>) -> StoredLedgerRow {
    StoredLedgerRow {
        ledger_id: order.order_id().to_owned(),
        owner: "alice".into(),
        order_json: order.to_stored_json().unwrap(),
        refusal_json: None,
        terminal: order.status().is_terminal(),
        created_at: updated,
        updated_at: updated,
        submitted: true,
    }
}

#[tokio::test]
async fn old_finished_orders_leave_the_store_and_memory() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_at(dir.path()).await;
    let store = Arc::new(SqlxOrderLedgerStore::new(&db));
    let state = base_state().with_order_ledger_store(store.clone());
    let old = Utc::now() - Duration::days(40);
    let cancelled = order("c-old", OrderStatus::Cancelled, old);
    let filled = order("f-old", OrderStatus::Filled, old).with_fill(dec!(10), dec!(90));
    let alice = state.paper_account("alice").unwrap();
    for o in [&cancelled, &filled] {
        store.claim(&stored(o, old)).await.unwrap();
        store.save(&stored(o, old)).await.unwrap();
        alice.orders.record(o.clone());
    }

    let report = retention_pass(&state).await;

    // Both rows leave memory; the filled one's quantity stays as a settled total (gap 0065).
    assert_eq!(report.memory_rows_pruned, 2);
    assert_eq!(report.ledger_rows_pruned, 2);
    assert!(store.get("c-old").await.unwrap().is_none());
    assert!(store.get("f-old").await.unwrap().is_none());
    let positions = store.load_positions().await.unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].owner, "alice");
    assert_eq!(positions[0].quantity, dec!(10));
    assert!(alice.orders.get("c-old").is_none());
    assert!(alice.orders.get("f-old").is_none());
    let x = InstrumentId::try_new(Exchange::Nse, "X").unwrap();
    assert_eq!(alice.orders.position(&x), dec!(10));
    assert_eq!(alice.orders.settled(), vec![(x, dec!(10))]);
    let (status, body) = call(&state, Method::GET, "/orders", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(body["data"]["orders"].as_array().unwrap().is_empty());
}

#[tokio::test]
async fn settled_positions_survive_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_at(dir.path()).await;
    let store = Arc::new(SqlxOrderLedgerStore::new(&db));
    let state = base_state().with_order_ledger_store(store.clone());
    let old = Utc::now() - Duration::days(40);
    let filled = order("f-old", OrderStatus::Filled, old).with_fill(dec!(10), dec!(90));
    store.claim(&stored(&filled, old)).await.unwrap();
    store.save(&stored(&filled, old)).await.unwrap();
    state
        .paper_account("alice")
        .unwrap()
        .orders
        .record(filled.clone());
    retention_pass(&state).await;

    let fresh = base_state().with_order_ledger_store(Arc::new(SqlxOrderLedgerStore::new(&db)));
    tantra_runtime_server::order_persistence::restore_order_ledger(&fresh, true)
        .await
        .unwrap();
    let x = InstrumentId::try_new(Exchange::Nse, "X").unwrap();
    let orders = &fresh.paper_account("alice").unwrap().orders;
    assert_eq!(orders.position(&x), dec!(10));
    assert_eq!(orders.closable(&x, OrderSide::Sell), dec!(10));
}

/// A finished row past the retention window that no pass has settled yet must still count
/// after a restart (it is in neither the recent rows nor the settled positions otherwise).
#[tokio::test]
async fn an_old_row_not_yet_settled_still_counts_after_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_at(dir.path()).await;
    let store = Arc::new(SqlxOrderLedgerStore::new(&db));
    let old = Utc::now() - Duration::days(40);
    let filled = order("f-old", OrderStatus::Filled, old).with_fill(dec!(10), dec!(90));
    store.claim(&stored(&filled, old)).await.unwrap();
    store.save(&stored(&filled, old)).await.unwrap();

    let fresh = base_state().with_order_ledger_store(Arc::new(SqlxOrderLedgerStore::new(&db)));
    tantra_runtime_server::order_persistence::restore_order_ledger(&fresh, true)
        .await
        .unwrap();
    let x = InstrumentId::try_new(Exchange::Nse, "X").unwrap();
    assert_eq!(
        fresh.paper_account("alice").unwrap().orders.position(&x),
        dec!(10)
    );
}

#[tokio::test]
async fn a_corrupt_row_is_kept_and_the_rest_settle() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_at(dir.path()).await;
    let store = Arc::new(SqlxOrderLedgerStore::new(&db));
    let state = base_state().with_order_ledger_store(store.clone());
    let old = Utc::now() - Duration::days(40);
    let filled = order("f-old", OrderStatus::Filled, old).with_fill(dec!(10), dec!(90));
    let mut bad = stored(&order("bad", OrderStatus::Cancelled, old), old);
    bad.order_json = "{}".into();
    for r in [bad, stored(&filled, old)] {
        store.claim(&r).await.unwrap();
        store.save(&r).await.unwrap();
    }
    retention_pass(&state).await;
    assert!(store.get("bad").await.unwrap().is_some());
    assert!(store.get("f-old").await.unwrap().is_none());
}

#[tokio::test]
async fn a_page_of_corrupt_rows_does_not_block_a_later_valid_row() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_at(dir.path()).await;
    let store = Arc::new(SqlxOrderLedgerStore::new(&db));
    let state = base_state().with_order_ledger_store(store.clone());
    let old = Utc::now() - Duration::days(60);
    for i in 0..501 {
        let mut bad = stored(
            &order(&format!("bad-{i:04}"), OrderStatus::Cancelled, old),
            old,
        );
        bad.order_json = "not json".into();
        store.claim(&bad).await.unwrap();
    }
    let later = old + Duration::days(1);
    let filled = order("good", OrderStatus::Filled, later).with_fill(dec!(10), dec!(90));
    store.claim(&stored(&filled, later)).await.unwrap();
    let report = retention_pass(&state).await;
    assert!(report.ledger_rows_kept >= 501);
    assert_eq!(report.ledger_rows_pruned, 1);
    assert!(store.get("good").await.unwrap().is_none());
    assert!(store.get("bad-0000").await.unwrap().is_some());
    let positions = store.load_positions().await.unwrap();
    assert_eq!(positions.len(), 1);
    assert_eq!(positions[0].quantity, dec!(10));
}

#[tokio::test]
async fn old_decided_approvals_are_purged_and_the_key_is_free() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_at(dir.path()).await;
    let approvals = Arc::new(ApprovalStore::new(&db));
    let state = base_state()
        .with_approval_queue(10)
        .with_approval_store(approvals.clone());
    let (status, body) = call(
        &state,
        Method::POST,
        "/orders",
        Some(placement("K", 25.0, 90.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("queued"));
    let (status, _) = call(&state, Method::POST, "/approvals/K/reject", None).await;
    assert_eq!(status, StatusCode::OK);
    assert!(approvals.get("K").await.unwrap().is_some());

    let late = state
        .clone()
        .with_clock(Arc::new(FixedWallClock(Utc::now() + Duration::days(40))));
    let report = retention_pass(&late).await;

    assert!(report.approvals_expired_ok);
    assert_eq!(report.approvals_purged, 1);
    assert!(approvals.get("K").await.unwrap().is_none());
    let (status, body) = call(
        &state,
        Method::POST,
        "/orders",
        Some(placement("K", 25.0, 90.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["data"]["status"], json!("queued"));
}

#[tokio::test]
async fn without_a_database_only_memory_is_pruned() {
    let state = base_state();
    let old = Utc::now() - Duration::days(40);
    let alice = state.paper_account("alice").unwrap();
    alice
        .orders
        .record(order("c-old", OrderStatus::Cancelled, old));

    let report = retention_pass(&state).await;

    assert_eq!(report.memory_rows_pruned, 1);
    assert_eq!(report.approvals_purged, 0);
    assert_eq!(report.ledger_rows_pruned, 0);
    assert_eq!(report.oms_orders_pruned, 0);
    assert!(alice.orders.get("c-old").is_none());
}

#[tokio::test]
async fn gateway_maps_hold_only_open_orders() {
    let state = base_state();
    state.advance_market(&[bar(1_000, 101.0)]).unwrap();
    let (status, _) = call(
        &state,
        Method::POST,
        "/orders",
        Some(placement("fill", 25.0, 110.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let (status, _) = call(
        &state,
        Method::POST,
        "/orders",
        Some(placement("rest", 25.0, 90.0)),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let account = state.paper_account(DEFAULT_USER_ID).unwrap();
    assert_eq!(account.exec.tracked_orders(), 1);

    let (status, _) = call(&state, Method::POST, "/orders/rest/cancel", Some(json!({}))).await;
    assert_eq!(status, StatusCode::OK);

    // The mapping stays until the next drain, so an undrained fill is not skipped.
    assert_eq!(account.exec.tracked_orders(), 1);
    state.advance_market(&[bar(2_000, 101.0)]).unwrap();

    assert_eq!(account.exec.tracked_orders(), 0);
    assert_eq!(account.exec.tracked_fill_totals(), 0);
}

#[tokio::test]
async fn a_shorter_retention_settles_a_row_the_default_would_keep() {
    let dir = tempfile::tempdir().unwrap();
    let db = db_at(dir.path()).await;
    let store = Arc::new(SqlxOrderLedgerStore::new(&db));
    let state = base_state()
        .with_order_ledger_store(store.clone())
        .with_order_ledger_retention(Duration::days(7));
    let old = Utc::now() - Duration::days(10);
    let cancelled = order("c-10d", OrderStatus::Cancelled, old);
    store.claim(&stored(&cancelled, old)).await.unwrap();
    store.save(&stored(&cancelled, old)).await.unwrap();
    state
        .paper_account("alice")
        .unwrap()
        .orders
        .record(cancelled);

    let report = retention_pass(&state).await;

    assert_eq!(report.memory_rows_pruned, 1);
    assert_eq!(report.ledger_rows_pruned, 1);
    assert!(store.get("c-10d").await.unwrap().is_none());
}

fn bar(ts: u64, open: f64) -> tantra_core::Bar {
    let px =
        tantra_core::Price::try_new(rust_decimal::Decimal::from_f64_retain(open).unwrap()).unwrap();
    tantra_core::Bar {
        instrument: InstrumentId::try_new(Exchange::Nse, "X").unwrap(),
        open: px,
        high: px,
        low: px,
        close: px,
        volume: tantra_core::Quantity::from_u64(1000),
        timestamp: chrono::DateTime::from_timestamp_nanos(ts as i64),
        interval: tantra_core::Timeframe::M1,
    }
}
