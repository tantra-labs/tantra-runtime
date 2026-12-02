//! Durable order-correlation store: restart survival, removal, overwrite,
//! capacity guard and bounded-queue behaviour (SQLite in-memory).

use chrono::Utc;
use std::sync::Arc;
use tantra_core::uuid::Uuid;
use tantra_exec_core::{BrokerError, CorrelationKey, OrderCorrelationStore};
use tantra_runtime_persistence::{
    CorrelationClock, CorrelationStoreError, Database, SqlxOrderCorrelationStore, migrate,
};

async fn setup() -> Database {
    let db = Database::connect("sqlite::memory:").await.expect("connect");
    migrate(&db).await.expect("migrate");
    db
}

fn clock() -> CorrelationClock {
    Arc::new(Utc::now)
}

fn key(id: &str) -> CorrelationKey {
    CorrelationKey::new("zerodha:main", id)
}

#[tokio::test]
async fn record_survives_reload() {
    let db = setup().await;
    let (store, writer) = SqlxOrderCorrelationStore::load(&db, 16, 8, clock())
        .await
        .expect("load");
    let id = Uuid::from_u128(7);
    store.record(&key("B1"), id).expect("record");
    drop(store);
    writer.run().await.expect("run");

    let (store, _w) = SqlxOrderCorrelationStore::load(&db, 16, 8, clock())
        .await
        .expect("reload");
    assert_eq!(store.resolve(&key("B1")).expect("resolve"), Some(id));
}

#[tokio::test]
async fn remove_and_overwrite_persist() {
    let db = setup().await;
    let (store, writer) = SqlxOrderCorrelationStore::load(&db, 16, 8, clock())
        .await
        .expect("load");
    store.record(&key("B1"), Uuid::from_u128(1)).expect("r1");
    store.record(&key("B1"), Uuid::from_u128(2)).expect("r2");
    store.record(&key("B2"), Uuid::from_u128(3)).expect("r3");
    store.remove(&key("B2")).expect("remove");
    drop(store);
    writer.run().await.expect("run");

    let (store, _w) = SqlxOrderCorrelationStore::load(&db, 16, 8, clock())
        .await
        .expect("reload");
    assert_eq!(
        store.resolve(&key("B1")).expect("resolve"),
        Some(Uuid::from_u128(2))
    );
    assert_eq!(store.resolve(&key("B2")).expect("resolve"), None);
}

#[tokio::test]
async fn load_rejects_rows_over_capacity() {
    let db = setup().await;
    let (store, writer) = SqlxOrderCorrelationStore::load(&db, 16, 8, clock())
        .await
        .expect("load");
    store.record(&key("B1"), Uuid::from_u128(1)).expect("r1");
    store.record(&key("B2"), Uuid::from_u128(2)).expect("r2");
    drop(store);
    writer.run().await.expect("run");

    let err = SqlxOrderCorrelationStore::load(&db, 1, 8, clock())
        .await
        .err()
        .expect("must fail");
    assert!(matches!(
        err,
        CorrelationStoreError::CapacityExceeded {
            rows: 2,
            capacity: 1
        }
    ));
}

#[tokio::test]
async fn full_queue_errors_but_cache_still_resolves() {
    let db = setup().await;
    let (store, _writer) = SqlxOrderCorrelationStore::load(&db, 16, 1, clock())
        .await
        .expect("load");
    store.record(&key("B1"), Uuid::from_u128(1)).expect("r1");
    let err = store
        .record(&key("B2"), Uuid::from_u128(2))
        .expect_err("queue full");
    assert!(matches!(err, BrokerError::Transport(_)));
    assert_eq!(
        store.resolve(&key("B2")).expect("resolve"),
        Some(Uuid::from_u128(2))
    );
}
