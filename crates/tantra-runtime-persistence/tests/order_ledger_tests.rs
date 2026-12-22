//! Durable order ledger: claim, save, restart round-trip, load window, retention.

use chrono::{DateTime, Duration, TimeZone, Utc};
use tantra_runtime_persistence::{
    Database, OrderLedgerRepository, OrderLedgerStoreError, SqlxOrderLedgerStore, StoredLedgerRow,
    migrate,
};

async fn file_db() -> (Database, String) {
    let dir = std::env::temp_dir().join(format!("tantra-order-ledger-{}", uuid::Uuid::new_v4()));
    std::fs::create_dir_all(&dir).unwrap();
    let url = format!("sqlite://{}", dir.join("t.db").display());
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    (db, url)
}

fn t0() -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 1, 5, 4, 0, 0).unwrap()
}

fn row(id: &str, owner: &str, terminal: bool, created: DateTime<Utc>) -> StoredLedgerRow {
    StoredLedgerRow {
        ledger_id: id.into(),
        owner: owner.into(),
        order_json: "{\"o\":1}".into(),
        refusal_json: None,
        terminal,
        created_at: created,
        updated_at: created,
    }
}

#[tokio::test]
async fn second_claim_is_duplicate_even_for_another_owner() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("k1", "alice", false, t0())).await.unwrap();
    assert!(matches!(
        s.claim(&row("k1", "alice", false, t0())).await,
        Err(OrderLedgerStoreError::Duplicate(_))
    ));
    assert!(matches!(
        s.claim(&row("k1", "bob", false, t0())).await,
        Err(OrderLedgerStoreError::Duplicate(_))
    ));
}

#[tokio::test]
async fn saved_outcome_survives_restart_and_created_at_is_kept() {
    let (db, url) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("k1", "alice", false, t0())).await.unwrap();
    let mut done = row("k1", "alice", true, t0() + Duration::hours(1));
    done.refusal_json = Some("{\"r\":\"no\"}".into());
    s.save(&done).await.unwrap();
    drop(s);
    drop(db);

    let db2 = Database::connect(&url).await.unwrap();
    let got = SqlxOrderLedgerStore::new(&db2)
        .get("k1")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(got.created_at, t0());
    assert_eq!(got.updated_at, t0() + Duration::hours(1));
    assert_eq!(got.refusal_json.as_deref(), Some("{\"r\":\"no\"}"));
    assert!(got.terminal);
}

#[tokio::test]
async fn save_checks_owner_and_existence() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("k1", "alice", false, t0())).await.unwrap();
    assert!(matches!(
        s.save(&row("k1", "bob", true, t0())).await,
        Err(OrderLedgerStoreError::OwnerMismatch { .. })
    ));
    assert!(matches!(
        s.save(&row("nope", "alice", true, t0())).await,
        Err(OrderLedgerStoreError::NotFound(_))
    ));
    assert!(!s.get("k1").await.unwrap().unwrap().terminal);
}

#[tokio::test]
async fn load_since_returns_open_and_recent_terminal_in_order() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    let day = Duration::days(1);
    s.claim(&row("b", "a", false, t0())).await.unwrap(); // old, open
    s.claim(&row("a", "a", false, t0())).await.unwrap(); // old, open, same created_at
    s.claim(&row("old", "a", true, t0())).await.unwrap(); // old terminal
    s.claim(&row("new", "a", true, t0() + day * 10))
        .await
        .unwrap();
    let got = s.load_since(t0() + day * 5).await.unwrap();
    let ids: Vec<&str> = got.iter().map(|r| r.ledger_id.as_str()).collect();
    assert_eq!(ids, vec!["a", "b", "new"]);
}

#[tokio::test]
async fn prune_deletes_only_old_terminal_rows() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    let day = Duration::days(1);
    s.claim(&row("open", "a", false, t0())).await.unwrap();
    s.claim(&row("old", "a", true, t0())).await.unwrap();
    s.claim(&row("new", "a", true, t0() + day * 10))
        .await
        .unwrap();
    assert_eq!(s.prune_terminal_before(t0() + day * 5).await.unwrap(), 1);
    assert!(s.get("old").await.unwrap().is_none());
    assert!(s.get("open").await.unwrap().is_some());
    assert!(s.get("new").await.unwrap().is_some());
}
