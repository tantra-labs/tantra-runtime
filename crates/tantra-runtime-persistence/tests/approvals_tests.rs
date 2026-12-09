//! Durable approval queue: restart round-trip, bounds, single decision, expiry, retention.

use chrono::{Duration, TimeZone, Utc};
use tantra_runtime_persistence::{
    ApprovalStatus, ApprovalStore, ApprovalStoreError, Database, migrate,
};

async fn file_db() -> (Database, String, std::path::PathBuf) {
    let dir = std::env::temp_dir().join(format!("tantra-approvals-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}", dir.join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    (db, url, dir)
}

fn t0() -> chrono::DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap()
}

#[tokio::test]
async fn pending_approvals_survive_a_restart_and_decide_once() {
    let (db, url, dir) = file_db().await;
    let store = ApprovalStore::new(&db);
    store
        .enqueue("k1", "alice", "{\"a\":1}", 10, t0())
        .await
        .unwrap();
    store
        .enqueue("k2", "bob", "{\"a\":2}", 10, t0() + Duration::seconds(1))
        .await
        .unwrap();
    drop(store);
    drop(db);

    let db2 = Database::connect(&url).await.unwrap();
    let store = ApprovalStore::new(&db2);
    let pending = store.list_pending().await.unwrap();
    assert_eq!(
        pending
            .iter()
            .map(|p| p.queue_id.as_str())
            .collect::<Vec<_>>(),
        ["k1", "k2"]
    );
    assert_eq!(pending[0].owner, "alice");
    assert_eq!(pending[0].queued_at, t0());

    let done = store
        .decide("k1", ApprovalStatus::Approved, t0() + Duration::seconds(5))
        .await
        .unwrap()
        .expect("first decision wins");
    assert_eq!(done.status, ApprovalStatus::Approved);
    assert!(
        store
            .decide("k1", ApprovalStatus::Rejected, t0())
            .await
            .unwrap()
            .is_none(),
        "a decided row cannot be decided again"
    );
    assert_eq!(store.list_pending().await.unwrap().len(), 1);
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn queue_is_bounded_and_rejects_duplicates() {
    let (db, _url, dir) = file_db().await;
    let store = ApprovalStore::new(&db);
    store.enqueue("k1", "a", "{}", 2, t0()).await.unwrap();
    store.enqueue("k2", "a", "{}", 2, t0()).await.unwrap();
    assert!(matches!(
        store.enqueue("k3", "a", "{}", 2, t0()).await,
        Err(ApprovalStoreError::Full(2))
    ));
    assert!(matches!(
        store.enqueue("k1", "a", "{}", 5, t0()).await,
        Err(ApprovalStoreError::Duplicate(_))
    ));
    let _ = std::fs::remove_dir_all(&dir);
}

#[tokio::test]
async fn expiry_and_retention() {
    let (db, _url, dir) = file_db().await;
    let store = ApprovalStore::new(&db);
    store.enqueue("old", "a", "{}", 10, t0()).await.unwrap();
    store
        .enqueue("new", "a", "{}", 10, t0() + Duration::hours(2))
        .await
        .unwrap();
    let now = t0() + Duration::hours(3);
    assert_eq!(
        store
            .expire_pending_before(t0() + Duration::hours(1), now)
            .await
            .unwrap(),
        1
    );
    assert_eq!(
        store.get("old").await.unwrap().unwrap().status,
        ApprovalStatus::Expired
    );
    assert_eq!(store.list_pending().await.unwrap().len(), 1);
    assert_eq!(
        store
            .purge_decided_before(now + Duration::hours(1))
            .await
            .unwrap(),
        1
    );
    assert!(store.get("old").await.unwrap().is_none());
    assert!(store.get("new").await.unwrap().is_some());
    let _ = std::fs::remove_dir_all(&dir);
}
