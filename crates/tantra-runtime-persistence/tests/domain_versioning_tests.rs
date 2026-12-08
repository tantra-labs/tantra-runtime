//! Cache-level optimistic concurrency on the Sqlx domain stores
//! (`tantra-ledger` gap 0019; durable versions: runtime gap 0057).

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
