//! Durable order ledger: claim, save, restart round-trip, load window, retention.

mod support;

use chrono::{DateTime, Duration, TimeZone, Utc};
use rust_decimal::Decimal;
use tantra_runtime_persistence::{
    Database, OrderLedgerRepository, OrderLedgerStoreError, SettledRow, SqlxOrderLedgerStore,
    StoredLedgerRow, migrate,
};

async fn file_db() -> (Database, String) {
    let (db, url) = support::shared_test_db().await;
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

#[tokio::test]
async fn save_never_reopens_a_terminal_row() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("k9", "alice", false, t0())).await.unwrap();
    let mut done = row("k9", "alice", true, t0());
    done.order_json = "{\"o\":\"filled\"}".into();
    done.updated_at = t0() + Duration::seconds(2);
    s.save(&done).await.unwrap();
    // A stale snapshot from another writer or replica lands late: a no-op, not an error.
    let mut stale = row("k9", "alice", false, t0());
    stale.updated_at = t0() + Duration::seconds(3);
    s.save(&stale).await.unwrap();
    let got = s.get("k9").await.unwrap().unwrap();
    assert!(got.terminal);
    assert_eq!(got.order_json, "{\"o\":\"filled\"}");
    assert_eq!(got.updated_at, t0() + Duration::seconds(2));
    // Owner and existence checks still hold for terminal rows.
    assert!(matches!(
        s.save(&row("k9", "bob", false, t0())).await,
        Err(OrderLedgerStoreError::OwnerMismatch { .. })
    ));
}

fn settled(id: &str, owner: &str, qty: i64) -> SettledRow {
    SettledRow {
        ledger_id: id.into(),
        owner: owner.into(),
        instrument_json: "X".into(),
        signed_qty: Decimal::from(qty),
    }
}

#[tokio::test]
async fn settle_moves_terminal_rows_into_positions() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("s1", "a", true, t0())).await.unwrap();
    s.claim(&row("s2", "a", true, t0())).await.unwrap();
    s.claim(&row("s3", "a", false, t0())).await.unwrap();
    let n = s
        .settle(&[settled("s1", "a", 10), settled("s2", "a", -4)], t0())
        .await
        .unwrap();
    assert_eq!(n, 2);
    assert!(s.get("s1").await.unwrap().is_none());
    assert!(s.get("s2").await.unwrap().is_none());
    assert!(s.get("s3").await.unwrap().is_some());
    let ps: Vec<_> = s
        .load_positions()
        .await
        .unwrap()
        .into_iter()
        .filter(|p| p.owner == "a")
        .collect();
    assert_eq!(ps.len(), 1);
    assert_eq!(ps[0].quantity, Decimal::from(6));
}

#[tokio::test]
async fn settle_counts_a_row_once() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("o1", "once", true, t0())).await.unwrap();
    let r = settled("o1", "once", 7);
    assert_eq!(s.settle(std::slice::from_ref(&r), t0()).await.unwrap(), 1);
    assert_eq!(s.settle(std::slice::from_ref(&r), t0()).await.unwrap(), 0);
    let p = s.load_positions().await.unwrap();
    let p = p.iter().find(|p| p.owner == "once").unwrap();
    assert_eq!(p.quantity, Decimal::from(7));
}

#[tokio::test]
async fn settle_to_zero_removes_the_position() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("z1", "zero", true, t0())).await.unwrap();
    s.claim(&row("z2", "zero", true, t0())).await.unwrap();
    s.settle(&[settled("z1", "zero", 5), settled("z2", "zero", -5)], t0())
        .await
        .unwrap();
    assert!(
        s.load_positions()
            .await
            .unwrap()
            .iter()
            .all(|p| p.owner != "zero")
    );
}

#[tokio::test]
async fn settle_skips_open_rows() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("p1", "open", false, t0())).await.unwrap();
    assert_eq!(
        s.settle(&[settled("p1", "open", 3)], t0()).await.unwrap(),
        0
    );
    assert!(s.get("p1").await.unwrap().is_some());
    assert!(
        s.load_positions()
            .await
            .unwrap()
            .iter()
            .all(|p| p.owner != "open")
    );
}

#[tokio::test]
async fn terminal_before_lists_old_terminal_rows_only() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    let old = t0() - Duration::days(400);
    s.claim(&row("tb-old1", "tb", true, old)).await.unwrap();
    s.claim(&row("tb-old2", "tb", true, old + Duration::seconds(1)))
        .await
        .unwrap();
    s.claim(&row("tb-open", "tb", false, old)).await.unwrap();
    s.claim(&row("tb-new", "tb", true, t0())).await.unwrap();
    let cutoff = t0() - Duration::days(300);
    let all: Vec<_> = s
        .terminal_before(cutoff, 100)
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.owner == "tb")
        .collect();
    let ids: Vec<_> = all.iter().map(|r| r.ledger_id.as_str()).collect();
    assert_eq!(ids, ["tb-old1", "tb-old2"]);
    let one = s.terminal_before(cutoff, 1).await.unwrap();
    assert_eq!(one.len(), 1);
}
