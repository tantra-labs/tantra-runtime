//! Restoring the durable order ledger at boot and saving row changes (gap 0021, plan 0018 B1).

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use rust_decimal_macros::dec;
use tantra_core::{Currency, Exchange, InstrumentId, InstrumentKind, OrderSide, TimeInForce};
use tantra_runtime_api::{ErrorCode, ErrorDetail};
use tantra_runtime_engine::exec::order_ledger::{Order, OrderStatus, OrderType};
use tantra_runtime_persistence::{
    Database, OrderLedgerRepository, SqlxOrderLedgerStore, StoredLedgerRow, migrate,
};
use tantra_runtime_server::AppState;
use tantra_runtime_server::market_feed::wire::{
    BarAggregation, BarSpecification, Instrument, PriceType, UnixNanos,
};
use tantra_runtime_server::market_feed::{ColumnarSliceBuilder, Dataset, DatasetReader};
use tantra_runtime_server::order_persistence::{restore_order_ledger, spawn_order_ledger_writer};

fn iid() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "X").unwrap()
}

fn order(id: &str) -> Order {
    Order::new(
        id,
        iid(),
        OrderSide::Buy,
        OrderType::Limit,
        dec!(10),
        Some(dec!(99.5)),
        TimeInForce::Day,
        Utc::now(),
    )
}

fn row(owner: &str, order: &Order, refusal: Option<&ErrorDetail>) -> StoredLedgerRow {
    StoredLedgerRow {
        ledger_id: order.order_id().to_owned(),
        owner: owner.to_owned(),
        order_json: order.to_stored_json().unwrap(),
        refusal_json: refusal.map(|r| serde_json::to_string(r).unwrap()),
        terminal: order.status().is_terminal(),
        created_at: Utc::now(),
        updated_at: Utc::now(),
        submitted: true,
    }
}

async fn fixture() -> (tempfile::TempDir, Arc<SqlxOrderLedgerStore>, AppState) {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}?mode=rwc", dir.path().join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    let store = Arc::new(SqlxOrderLedgerStore::new(&db));
    let id = iid();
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
    let state = AppState::from_reader(DatasetReader::new(dataset, vec![instrument]))
        .with_order_ledger_store(store.clone());
    (dir, store, state)
}

#[tokio::test]
async fn paper_restore_cancels_open_rows_and_keeps_refusals() {
    let (_dir, store, state) = fixture().await;
    let open = order("open-1").with_status(OrderStatus::Submitted);
    let detail = ErrorDetail::new(ErrorCode::RiskTradingHalted, "halted");
    let refused = order("refused-1");
    store.claim(&row("alice", &open, None)).await.unwrap();
    // The refused row is stored as the ledger would hold it: Rejected.
    let refused_row = refused.clone().with_status(OrderStatus::Rejected);
    store
        .claim(&row("alice", &refused_row, Some(&detail)))
        .await
        .unwrap();

    let n = restore_order_ledger(&state, true).await.unwrap();
    assert_eq!(n, 2);
    let alice = state.paper_account("alice").unwrap();
    assert_eq!(
        alice.orders.get("open-1").unwrap().status(),
        OrderStatus::Cancelled
    );
    assert!(alice.orders.refusal("refused-1").is_some());
    assert!(state.check_client_order_id("open-1", "bob").is_err());

    let saved = store.get("open-1").await.unwrap().unwrap();
    assert!(saved.terminal);
    assert!(saved.order_json.contains("cancelled"));
    let reason = alice.orders.get("open-1").unwrap();
    assert_eq!(
        reason.reject_reason().map(|r| r.message.as_str()),
        Some("cancelled at restart: the paper venue does not keep orders across a restart")
    );
}

#[tokio::test]
async fn live_venue_restore_keeps_open_status() {
    let (_dir, store, state) = fixture().await;
    let open = order("open-2").with_status(OrderStatus::Submitted);
    store.claim(&row("alice", &open, None)).await.unwrap();
    restore_order_ledger(&state, false).await.unwrap();
    let alice = state.paper_account("alice").unwrap();
    assert_eq!(
        alice.orders.get("open-2").unwrap().status(),
        OrderStatus::Submitted
    );
    assert!(!store.get("open-2").await.unwrap().unwrap().terminal);
}

#[tokio::test]
async fn writer_saves_changes_on_stop() {
    let (_dir, store, state) = fixture().await;
    let o = order("w-1").with_status(OrderStatus::Submitted);
    store.claim(&row("alice", &o, None)).await.unwrap();
    let alice = state.paper_account("alice").unwrap();
    alice.orders.record(o);
    let writer = spawn_order_ledger_writer(state.clone(), Duration::from_secs(3600)).unwrap();
    alice.orders.set_status("w-1", OrderStatus::Filled);
    writer.stop().await;
    let saved = store.get("w-1").await.unwrap().unwrap();
    assert!(saved.terminal);
    assert!(saved.order_json.contains("filled"));
}

#[tokio::test]
async fn writer_ignores_unclaimed_rows() {
    let (_dir, _store, state) = fixture().await;
    let alice = state.paper_account("alice").unwrap();
    alice.orders.record(order("u-1"));
    let writer = spawn_order_ledger_writer(state.clone(), Duration::from_secs(3600)).unwrap();
    let failures_before = writer.ledger_write_failures();
    assert_eq!(failures_before, 0);
    writer.stop().await;
}

#[tokio::test]
async fn corrupt_row_fails_restore() {
    let (_dir, store, state) = fixture().await;
    let mut bad = row("alice", &order("bad-1"), None);
    bad.order_json = "{not json".to_owned();
    store.claim(&bad).await.unwrap();
    assert!(restore_order_ledger(&state, true).await.is_err());
}

#[tokio::test]
async fn the_writer_does_not_resave_restored_rows() {
    // Re-saving at boot would stamp `updated_at = now` and push a finished row's retention back
    // on every restart.
    let (_dir, store, state) = fixture().await;
    let mut done = order("old-1");
    done = done.with_status(OrderStatus::Cancelled);
    let mut stored = row("alice", &done, None);
    let old = Utc::now() - chrono::Duration::days(3);
    stored.created_at = old;
    stored.updated_at = old;
    store.claim(&stored).await.unwrap();
    restore_order_ledger(&state, true).await.unwrap();
    let writer = spawn_order_ledger_writer(state.clone(), Duration::from_secs(3600)).unwrap();
    writer.stop().await;
    let got = store.get("old-1").await.unwrap().unwrap();
    assert_eq!(got.updated_at, old);
}
