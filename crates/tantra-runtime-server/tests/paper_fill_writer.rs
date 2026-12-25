//! Paper fills are saved and replayed so open paper lots survive a restart (runtime gap 0058).

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{AccountId, Exchange, FillReport, InstrumentId, OrderSide, Price, Quantity};
use tantra_runtime_api::FillSink;
use tantra_runtime_persistence::{Database, PaperFillRepository, SqlxPaperFillStore, migrate};
use tantra_runtime_server::AppState;
use tantra_runtime_server::paper_fill_writer::PaperFillWriter;

const ACCOUNT: &str = "rest-api:alice";

fn at(minute: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 10, 5, minute, 0).unwrap()
}

fn fill(id: &str, side: OrderSide, price: i64, qty: i64, minute: u32) -> FillReport {
    FillReport::new(
        id,
        id,
        uuid::Uuid::new_v4(),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        side,
        Price::try_new(Decimal::from(price)).unwrap(),
        Quantity::try_new(Decimal::from(qty)).unwrap(),
        "rest-api",
        at(minute),
        ACCOUNT,
    )
}

async fn store() -> Arc<SqlxPaperFillStore> {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    Arc::new(SqlxPaperFillStore::new(&db))
}

async fn wait_saved(writer: &PaperFillWriter, count: u64) {
    for _ in 0..200 {
        if writer.saved() >= count {
            return;
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
    panic!("fills were not saved in time");
}

#[tokio::test]
async fn the_writer_saves_fills_into_the_store() {
    let store = store().await;
    let writer = PaperFillWriter::spawn(store.clone());
    writer.fill_recorded(&fill("o1:F000001", OrderSide::Buy, 100, 10, 0));
    writer.fill_recorded(&fill("o1:F000002", OrderSide::Sell, 110, 4, 1));
    wait_saved(&writer, 2).await;
    assert_eq!((writer.queued(), writer.lost()), (2, 0));
    let page = store.load_page(0, 10).await.unwrap();
    let ids: Vec<_> = page.iter().map(|(_, f)| f.fill_id.as_str()).collect();
    assert_eq!(ids, ["o1:F000001", "o1:F000002"]);
}

#[tokio::test]
async fn replayed_fills_reopen_lots_that_a_later_sell_closes() {
    let store = store().await;
    assert!(
        store
            .record(&fill("o1:F000001", OrderSide::Buy, 100, 10, 0))
            .await
            .unwrap()
    );
    let state = AppState::default();
    assert_eq!(state.replay_paper_fills(store.as_ref()).await.unwrap(), 1);
    let account = AccountId::from(ACCOUNT);
    assert_eq!(state.shared_ledger.open_lots(&account).len(), 1);
    state
        .shared_ledger
        .record_fill(&fill("o2:F000001", OrderSide::Sell, 110, 10, 5));
    assert_eq!(state.shared_ledger.closed_lots(&account).len(), 1);
    assert_eq!(
        state.shared_ledger.closed_lots(&account)[0]
            .realized_pnl
            .amount(),
        dec!(100)
    );
}

#[tokio::test]
async fn replay_does_not_resave_fills() {
    let store = store().await;
    store
        .record(&fill("o1:F000001", OrderSide::Buy, 100, 10, 0))
        .await
        .unwrap();
    let state = AppState::default();
    state.replay_paper_fills(store.as_ref()).await.unwrap();
    let writer = PaperFillWriter::spawn(store.clone());
    let state = state.with_paper_fill_writer(writer.clone());
    assert_eq!(writer.queued(), 0);
    state
        .shared_ledger
        .record_fill(&fill("o1:F000002", OrderSide::Sell, 110, 10, 1));
    wait_saved(&writer, 1).await;
    assert_eq!(writer.queued(), 1);
}

#[tokio::test]
async fn shutdown_saves_the_queued_fills() {
    let store = store().await;
    let writer = PaperFillWriter::spawn(store.clone());
    writer.fill_recorded(&fill("o1:F000001", OrderSide::Buy, 100, 10, 0));
    assert_eq!(writer.shutdown(Duration::from_secs(20)).await, 0);
    assert_eq!(store.load_page(0, 10).await.unwrap().len(), 1);
    writer.fill_recorded(&fill("o1:F000002", OrderSide::Buy, 100, 10, 1));
    assert_eq!(writer.lost(), 1);
}
