mod support;

use chrono::{DateTime, Utc};
use tantra_core::{Exchange, FillReport, InstrumentId, OrderSide, Price, Quantity};
use tantra_runtime_persistence::{
    Database, PaperFillRepository, PaperFillStoreError, SqlxPaperFillStore, migrate,
};

async fn setup() -> (Database, SqlxPaperFillStore) {
    let db = support::test_db().await;
    migrate(&db).await.unwrap();
    let store = SqlxPaperFillStore::new(&db);
    (db, store)
}

fn ts(secs: i64) -> DateTime<Utc> {
    DateTime::from_timestamp(secs, 0).unwrap()
}

fn fill(id: &str, secs: i64) -> FillReport {
    FillReport::new(
        id,
        "ORD-1",
        uuid::Uuid::new_v4(),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        Price::from_rupees("2500.50").unwrap(),
        Quantity::from_u64(10),
        "algo-fill-04",
        ts(secs),
        "acct-1",
    )
}

#[tokio::test]
async fn records_and_pages_in_insertion_order() {
    let (_db, store) = setup().await;
    let (a, b) = (fill("F-1", 1000), fill("F-2", 900));
    assert!(store.record(&a).await.unwrap());
    assert!(store.record(&b).await.unwrap());
    let rows = store.load_page(0, 10).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert!(rows[0].0 < rows[1].0);
    assert_eq!(rows[0].1, a);
    assert_eq!(rows[1].1, b);
}

#[tokio::test]
async fn duplicate_fill_id_is_not_added() {
    let (_db, store) = setup().await;
    let a = fill("F-1", 1000);
    assert!(store.record(&a).await.unwrap());
    assert!(!store.record(&a).await.unwrap());
    assert_eq!(store.load_page(0, 10).await.unwrap().len(), 1);
}

#[tokio::test]
async fn paging_with_limit_one_walks_both() {
    let (_db, store) = setup().await;
    store.record(&fill("F-1", 1000)).await.unwrap();
    store.record(&fill("F-2", 1001)).await.unwrap();
    let p1 = store.load_page(0, 1).await.unwrap();
    assert_eq!(p1.len(), 1);
    let p2 = store.load_page(p1[0].0, 1).await.unwrap();
    assert_eq!(p2.len(), 1);
    assert_eq!(p2[0].1.fill_id, "F-2");
    assert!(store.load_page(p2[0].0, 1).await.unwrap().is_empty());
}

#[tokio::test]
async fn fill_without_account_is_refused() {
    let (_db, store) = setup().await;
    let mut f = fill("F-1", 1000);
    f.account_id = None;
    let err = store.record(&f).await.unwrap_err();
    assert!(matches!(err, PaperFillStoreError::MissingAccount { .. }));
}

#[tokio::test]
async fn corrupt_payload_is_reported() {
    let (db, store) = setup().await;
    let Database::Sqlite(pool) = &db else {
        panic!("expected sqlite test db");
    };
    sqlx::query(
        "INSERT INTO paper_fills (fill_id, account_id, executed_at, schema_version, payload_json) \
         VALUES ('BAD', 'acct-1', '2026-01-01T00:00:00Z', 1, '{not json')",
    )
    .execute(pool)
    .await
    .unwrap();
    let err = store.load_page(0, 10).await.unwrap_err();
    assert!(matches!(err, PaperFillStoreError::Corrupt { .. }));
}
