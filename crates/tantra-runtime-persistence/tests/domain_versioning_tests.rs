//! Optimistic concurrency on the Sqlx domain stores: cache-level (`tantra-ledger` gap 0019) and
//! durable, shared across store handles on one database file (runtime gap 0057).

use chrono::{TimeZone, Utc};
use tantra_core::{AccountId, Currency, Money};
use tantra_ledger::repository::{
    AccountRecord, AccountRepository, DomainError, OrderRecord, OrderRepository,
};
use tantra_runtime_persistence::{Database, SqlxAccountStore, SqlxOrderStore};

fn account(cash: &str) -> AccountRecord {
    AccountRecord {
        account_id: AccountId::new("A1"),
        algo_id: None,
        cash: Money::new(cash.parse().unwrap(), Currency::Inr),
        status: "active".into(),
        updated_at: Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap(),
    }
}

async fn db() -> Database {
    Database::connect("sqlite::memory:").await.expect("connect")
}

#[tokio::test]
async fn account_store_versions_and_rejects_stale_writes() {
    let mut store = SqlxAccountStore::new(&db().await);
    let id = AccountId::new("A1");
    assert_eq!(store.account_version(&id).unwrap(), 0);
    assert_eq!(store.save_account_expecting(&account("10"), 0).unwrap(), 1);
    assert_eq!(store.save_account_expecting(&account("20"), 1).unwrap(), 2);
    let err = store.save_account_expecting(&account("30"), 1).unwrap_err();
    assert!(
        matches!(err, DomainError::ConcurrencyConflict(_)),
        "{err:?}"
    );
    assert_eq!(
        store.get_account(&id).unwrap().unwrap().cash,
        Money::new("20".parse().unwrap(), Currency::Inr)
    );
    // Unconditional saves still bump the version.
    store.save_account(&account("40")).unwrap();
    assert_eq!(store.account_version(&id).unwrap(), 3);
}

#[tokio::test]
async fn order_store_has_zero_version_for_unknown_order() {
    let store = SqlxOrderStore::new(&db().await);
    let id = tantra_core::ClientOrderId::from_uuid(uuid::Uuid::from_u128(9));
    assert_eq!(store.order_version(&id).unwrap(), 0);
    let _: Option<OrderRecord> = store.get_order(&id).unwrap();
}

async fn shared_file_db() -> (Database, Database, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("tantra-versions-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}", dir.join("t.db").display());
    let a = Database::connect(&url).await.unwrap();
    tantra_runtime_persistence::migrate(&a).await.unwrap();
    let b = Database::connect(&url).await.unwrap();
    (a, b, dir)
}

#[tokio::test]
async fn durable_account_versions_conflict_across_handles_and_survive_restart() {
    let (a, b, dir) = shared_file_db().await;
    let (s1, s2) = (SqlxAccountStore::new(&a), SqlxAccountStore::new(&b));
    let id = AccountId::new("A1");
    assert_eq!(s1.durable_account_version(&id).await.unwrap(), 0);
    assert_eq!(
        s1.save_account_expecting_durable(&account("10"), 0)
            .await
            .unwrap(),
        1
    );
    // The second handle's cache knows nothing, yet the durable check sees version 1.
    let err = s2
        .save_account_expecting_durable(&account("99"), 0)
        .await
        .unwrap_err();
    assert!(
        matches!(err, DomainError::ConcurrencyConflict(_)),
        "{err:?}"
    );
    assert_eq!(
        s2.save_account_expecting_durable(&account("20"), 1)
            .await
            .unwrap(),
        2
    );
    // Stale second write from the first handle conflicts.
    let err = s1
        .save_account_expecting_durable(&account("30"), 1)
        .await
        .unwrap_err();
    assert!(matches!(err, DomainError::ConcurrencyConflict(_)));
    // A fresh handle (restart) reads the durable version, not 0.
    let s3 = SqlxAccountStore::new(
        &Database::connect(&format!("sqlite://{}", dir.join("t.db").display()))
            .await
            .unwrap(),
    );
    assert_eq!(s3.durable_account_version(&id).await.unwrap(), 2);
    let _ = std::fs::remove_dir_all(&dir);
}

fn order_record(status: tantra_core::OrderStatus) -> OrderRecord {
    use tantra_core::{Exchange, InstrumentId, OrderSide, OrderType, Quantity, TimeInForce};
    let ts = Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap();
    OrderRecord {
        client_order_id: tantra_core::ClientOrderId::from_uuid(uuid::Uuid::from_u128(7)),
        broker_order_id: None,
        algo_id: Some(tantra_core::AlgoId::new("algo_v")),
        account_id: AccountId::new("A1"),
        instrument: InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        side: OrderSide::Buy,
        order_type: OrderType::Market,
        time_in_force: TimeInForce::Day,
        price: None,
        quantity: Quantity::from_u64(5),
        filled_quantity: Quantity::from_u64(0),
        avg_fill_price: None,
        status,
        created_at: ts,
        updated_at: ts,
    }
}

#[tokio::test]
async fn durable_order_versions_reject_stale_writers() {
    use tantra_core::OrderStatus;
    let (a, b, dir) = shared_file_db().await;
    let (s1, s2) = (SqlxOrderStore::new(&a), SqlxOrderStore::new(&b));
    let rec = order_record(OrderStatus::PendingNew);
    assert_eq!(s1.save_order_expecting_durable(&rec, 0).await.unwrap(), 1);
    let acked = order_record(OrderStatus::New);
    assert_eq!(s1.save_order_expecting_durable(&acked, 1).await.unwrap(), 2);
    let err = s2
        .save_order_expecting_durable(&order_record(OrderStatus::Cancelled), 1)
        .await
        .unwrap_err();
    assert!(
        matches!(err, DomainError::ConcurrencyConflict(_)),
        "{err:?}"
    );
    assert_eq!(
        s2.durable_order_version(&rec.client_order_id)
            .await
            .unwrap(),
        2
    );
    // An expected non-zero version never creates a phantom row.
    let mut ghost = order_record(OrderStatus::New);
    ghost.client_order_id = tantra_core::ClientOrderId::from_uuid(uuid::Uuid::from_u128(8));
    assert!(s2.save_order_expecting_durable(&ghost, 3).await.is_err());
    assert_eq!(
        s2.durable_order_version(&ghost.client_order_id)
            .await
            .unwrap(),
        0
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn stale_zero_writer_cannot_clobber_existing_account() {
    let (a, b, dir) = shared_file_db().await;
    let (s1, s2) = (SqlxAccountStore::new(&a), SqlxAccountStore::new(&b));
    assert_eq!(
        s1.save_account_expecting_durable(&account("10"), 0)
            .await
            .unwrap(),
        1
    );
    let err = s2
        .save_account_expecting_durable(&account("999"), 0)
        .await
        .unwrap_err();
    assert!(
        matches!(err, DomainError::ConcurrencyConflict(_)),
        "{err:?}"
    );
    let cap: String = match &a {
        Database::Sqlite(p) => {
            sqlx::query_scalar("SELECT capital FROM traders WHERE client_id = 'A1'")
                .fetch_one(p)
                .await
                .unwrap()
        }
        _ => unreachable!(),
    };
    assert_eq!(
        cap.parse::<rust_decimal::Decimal>().unwrap(),
        "10".parse().unwrap()
    );
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn order_without_algo_id_is_rejected_not_fabricated() {
    let (a, _b, dir) = shared_file_db().await;
    let s = SqlxOrderStore::new(&a);
    let mut rec = order_record(tantra_core::OrderStatus::PendingNew);
    rec.algo_id = None;
    let err = s.save_order_expecting_durable(&rec, 0).await.unwrap_err();
    assert!(matches!(err, DomainError::Validation(_)), "{err:?}");
    assert_eq!(
        s.durable_order_version(&rec.client_order_id).await.unwrap(),
        0
    );
    let _ = std::fs::remove_dir_all(&dir);
}
