//! Integration tests for `SqlxSessionLease` and `SqlxRateLimitStore` (Plan 0028 Phase D).

use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use tantra_core::{Clock, run_session_lease_contract};
use tantra_exec_core::{RateClass, RateLimitKey, RateLimitStore, RateLimiterConfig};
use tantra_runtime_persistence::migrations::migrate;
use tantra_runtime_persistence::{Database, SqlxRateLimitStore, SqlxSessionLease};

#[derive(Debug, Clone)]
struct ManualClock {
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl ManualClock {
    fn new(initial: DateTime<Utc>) -> Self {
        Self {
            now: Arc::new(Mutex::new(initial)),
        }
    }

    fn advance(&self, delta: Duration) {
        let mut guard = self.now.lock().expect("clock lock");
        *guard += chrono::Duration::from_std(delta).expect("valid duration");
    }
}

impl Clock for ManualClock {
    fn now(&self) -> DateTime<Utc> {
        *self.now.lock().expect("clock lock")
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn sqlx_session_lease_satisfies_contract() {
    let dir = std::env::temp_dir().join(format!("tantra-lease-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("create tempdir");
    let db_path = dir.join("lease_contract.db");
    let url = format!("sqlite://{}", db_path.display());

    let db = Database::connect(&url).await.expect("connect sqlite");
    migrate(&db).await.expect("migrate");

    let clock = Arc::new(ManualClock::new(
        DateTime::parse_from_rfc3339("2026-12-27T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc),
    ));
    let lease = SqlxSessionLease::new(&db, clock.clone(), tokio::runtime::Handle::current());
    let clock_for_advance = clock.clone();

    tokio::task::spawn_blocking(move || {
        run_session_lease_contract(&lease, &|delta| clock_for_advance.advance(delta));
    })
    .await
    .expect("contract task");
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn sqlx_rate_limit_store_shares_budget_across_handles() {
    let dir = std::env::temp_dir().join(format!("tantra-ratelimit-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).expect("create tempdir");
    let db_path = dir.join("rate_limits.db");
    let url = format!("sqlite://{}", db_path.display());

    let db1 = Database::connect(&url).await.expect("connect db1");
    migrate(&db1).await.expect("migrate");
    let db2 = Database::connect(&url).await.expect("connect db2");

    let clock = Arc::new(ManualClock::new(
        DateTime::parse_from_rfc3339("2026-12-27T10:00:00Z")
            .unwrap()
            .with_timezone(&Utc),
    ));
    let store1 = SqlxRateLimitStore::new(&db1, clock.clone());
    let store2 = SqlxRateLimitStore::new(&db2, clock.clone());

    let key = RateLimitKey::new("zerodha", "acct-1", RateClass::Order);
    let cfg = RateLimiterConfig {
        capacity_tokens: Decimal::from(3),
        refill_rate_per_sec: Decimal::from(1),
        initial_tokens: Decimal::from(3),
    };

    assert!(
        store1
            .try_acquire(&key, &cfg, Decimal::from(2))
            .await
            .expect("store1 acquire 2")
    );
    assert!(
        store2
            .try_acquire(&key, &cfg, Decimal::from(1))
            .await
            .expect("store2 acquire 1")
    );
    assert!(
        !store1
            .try_acquire(&key, &cfg, Decimal::from(1))
            .await
            .expect("store1 exhausted")
    );
    assert_eq!(
        store2
            .available_tokens(&key, &cfg)
            .await
            .expect("available"),
        Decimal::ZERO
    );

    clock.advance(Duration::from_secs(2));
    assert_eq!(
        store1.available_tokens(&key, &cfg).await.expect("refilled"),
        Decimal::from(2)
    );
    assert!(
        store2
            .try_acquire(&key, &cfg, Decimal::from(2))
            .await
            .expect("store2 acquire refilled")
    );
    assert!(
        !store1
            .try_acquire(&key, &cfg, Decimal::from(1))
            .await
            .expect("store1 exhausted again")
    );
    let _ = std::fs::remove_dir_all(&dir);
}
