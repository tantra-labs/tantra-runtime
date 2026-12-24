//! Durable order ledger: claim, save, restart round-trip, load window, retention.

mod support;

use chrono::{DateTime, Duration, TimeZone, Utc};
use rust_decimal::Decimal;
use tantra_runtime_persistence::{
    Database, LedgerCursor, OrderLedgerRepository, OrderLedgerStoreError, SettleSkipReason,
    SettledRow, SqlxOrderLedgerStore, StoredLedgerRow, migrate,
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
        submitted: false,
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
    assert_eq!(n.deleted, 2);
    assert!(n.skipped.is_empty());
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
    assert_eq!(
        s.settle(std::slice::from_ref(&r), t0())
            .await
            .unwrap()
            .deleted,
        1
    );
    assert_eq!(
        s.settle(std::slice::from_ref(&r), t0())
            .await
            .unwrap()
            .deleted,
        0
    );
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
        s.settle(&[settled("p1", "open", 3)], t0())
            .await
            .unwrap()
            .deleted,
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
        .terminal_before(cutoff, None, 100)
        .await
        .unwrap()
        .into_iter()
        .filter(|r| r.owner == "tb")
        .collect();
    let ids: Vec<_> = all.iter().map(|r| r.ledger_id.as_str()).collect();
    assert_eq!(ids, ["tb-old1", "tb-old2"]);
    let one = s.terminal_before(cutoff, None, 1).await.unwrap();
    assert_eq!(one.len(), 1);
}

#[tokio::test]
async fn terminal_before_pages_by_cursor() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    let base = Utc.with_ymd_and_hms(2001, 1, 1, 0, 0, 0).unwrap();
    for (i, id) in ["cur-1", "cur-2", "cur-3"].iter().enumerate() {
        s.claim(&row(id, "cur", true, base + Duration::seconds(i as i64)))
            .await
            .unwrap();
    }
    let cutoff = Utc.with_ymd_and_hms(2002, 1, 1, 0, 0, 0).unwrap();
    let mut cursor: Option<LedgerCursor> = None;
    let mut seen = Vec::new();
    loop {
        let page = s.terminal_before(cutoff, cursor.as_ref(), 1).await.unwrap();
        let Some(last) = page.last() else { break };
        seen.push(last.ledger_id.clone());
        cursor = Some(LedgerCursor {
            updated_at: last.updated_at,
            ledger_id: last.ledger_id.clone(),
        });
    }
    assert_eq!(seen, ["cur-1", "cur-2", "cur-3"]);
}

async fn insert_corrupt_position(db: &Database, owner: &str, quantity: &str) {
    let sql = "INSERT INTO order_ledger_positions (owner, instrument_json, quantity, updated_at) \
               VALUES ($1, 'X', $2, $3)";
    match db {
        Database::Sqlite(p) => {
            sqlx::query(sql)
                .bind(owner)
                .bind(quantity)
                .bind(t0())
                .execute(p)
                .await
                .unwrap();
        }
        Database::Postgres(p) => {
            sqlx::query(sql)
                .bind(owner)
                .bind(quantity)
                .bind(t0())
                .execute(p)
                .await
                .unwrap();
        }
    }
}

#[tokio::test]
async fn settle_skips_a_corrupt_position_and_settles_the_rest() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    insert_corrupt_position(&db, "bad", "garbage").await;
    s.claim(&row("bad1", "bad", true, t0())).await.unwrap();
    s.claim(&row("bad2", "bad", true, t0())).await.unwrap();
    let mut good = settled("bad2", "bad", 3);
    good.instrument_json = "Y".into();
    let out = s
        .settle(&[settled("bad1", "bad", 5), good], t0())
        .await
        .unwrap();
    assert_eq!(out.deleted, 1);
    assert_eq!(out.skipped.len(), 1);
    assert_eq!(out.skipped[0].ledger_id, "bad1");
    assert_eq!(
        out.skipped[0].reason,
        SettleSkipReason::CorruptQuantity {
            value: "garbage".into()
        }
    );
    assert!(s.get("bad1").await.unwrap().is_some());
    assert!(s.get("bad2").await.unwrap().is_none());
}

#[tokio::test]
async fn settle_skips_a_row_whose_sum_would_overflow() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    let max = |id: &str| SettledRow {
        ledger_id: id.into(),
        owner: "ovf".into(),
        instrument_json: "X".into(),
        signed_qty: Decimal::MAX,
    };
    s.claim(&row("ovf1", "ovf", true, t0())).await.unwrap();
    s.claim(&row("ovf2", "ovf", true, t0())).await.unwrap();
    assert_eq!(s.settle(&[max("ovf1")], t0()).await.unwrap().deleted, 1);
    let out = s.settle(&[max("ovf2")], t0()).await.unwrap();
    assert_eq!(out.deleted, 0);
    assert_eq!(out.skipped.len(), 1);
    assert_eq!(out.skipped[0].reason, SettleSkipReason::Overflow);
    assert!(s.get("ovf2").await.unwrap().is_some());
    let ps = s.load_positions().await.unwrap();
    let p = ps.iter().find(|p| p.owner == "ovf").unwrap();
    assert_eq!(p.quantity, Decimal::MAX);
}

#[tokio::test]
async fn a_settled_key_cannot_be_claimed_again() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("filled", "alice", true, t0())).await.unwrap();
    s.claim(&row("zero", "alice", true, t0())).await.unwrap();
    let out = s
        .settle(
            &[settled("filled", "alice", 5), settled("zero", "alice", 0)],
            t0(),
        )
        .await
        .unwrap();
    assert_eq!(out.deleted, 2);
    for id in ["filled", "zero"] {
        match s.claim(&row(id, "bob", false, t0())).await {
            Err(OrderLedgerStoreError::Settled { ledger_id, owner }) => {
                assert_eq!(ledger_id, id);
                assert_eq!(owner, "alice");
            }
            other => panic!("expected Settled, got {other:?}"),
        }
    }
}

#[tokio::test]
async fn a_skipped_row_leaves_no_tombstone() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    insert_corrupt_position(&db, "bad", "garbage").await;
    s.claim(&row("bad1", "bad", true, t0())).await.unwrap();
    let out = s.settle(&[settled("bad1", "bad", 5)], t0()).await.unwrap();
    assert_eq!(out.skipped.len(), 1);
    assert!(matches!(
        s.claim(&row("bad1", "bad", false, t0())).await,
        Err(OrderLedgerStoreError::Duplicate(_))
    ));
}

#[tokio::test]
async fn pruning_tombstones_deletes_only_older_ones_and_frees_the_key() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("old", "alice", true, t0())).await.unwrap();
    s.claim(&row("new", "alice", true, t0())).await.unwrap();
    s.settle(&[settled("old", "alice", 1)], t0()).await.unwrap();
    s.settle(&[settled("new", "alice", 1)], t0() + Duration::days(10))
        .await
        .unwrap();
    let n = s
        .prune_settled_keys_before(t0() + Duration::days(5))
        .await
        .unwrap();
    assert_eq!(n, 1);
    s.claim(&row("old", "alice", false, t0())).await.unwrap();
    assert!(matches!(
        s.claim(&row("new", "alice", false, t0())).await,
        Err(OrderLedgerStoreError::Settled { .. })
    ));
}

#[tokio::test]
async fn release_claim_deletes_only_an_unchanged_row() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("a", "alice", false, t0())).await.unwrap();
    assert!(!s.release_claim("a", "bob", "{\"o\":1}").await.unwrap());
    assert!(s.release_claim("a", "alice", "{\"o\":1}").await.unwrap());
    assert!(s.get("a").await.unwrap().is_none());

    s.claim(&row("b", "alice", false, t0())).await.unwrap();
    let mut saved = row("b", "alice", false, t0());
    saved.order_json = "{\"o\":2}".into();
    s.save(&saved).await.unwrap();
    assert!(!s.release_claim("b", "alice", "{\"o\":1}").await.unwrap());
    assert!(s.get("b").await.unwrap().is_some());
}

#[tokio::test]
async fn submitted_is_false_from_the_claim_until_the_first_save() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("a", "alice", false, t0())).await.unwrap();
    assert!(!s.get("a").await.unwrap().unwrap().submitted);
    s.save(&row("a", "alice", false, t0())).await.unwrap();
    assert!(s.get("a").await.unwrap().unwrap().submitted);
}

#[tokio::test]
async fn release_claim_keeps_a_submitted_row_even_with_unchanged_json() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("a", "alice", false, t0())).await.unwrap();
    s.save(&row("a", "alice", false, t0())).await.unwrap();
    assert!(!s.release_claim("a", "alice", "{\"o\":1}").await.unwrap());
    assert!(s.get("a").await.unwrap().is_some());
    s.claim(&row("b", "alice", false, t0())).await.unwrap();
    assert!(s.release_claim("b", "alice", "{\"o\":1}").await.unwrap());
}

fn settled_on(id: &str, owner: &str, instrument: &str, qty: i64) -> SettledRow {
    SettledRow {
        instrument_json: instrument.into(),
        ..settled(id, owner, qty)
    }
}

#[tokio::test]
async fn concurrent_settles_of_the_same_rows_count_each_once() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    let s2 = s.clone();
    let rows: Vec<SettledRow> = ["cc1", "cc2", "cc3"]
        .iter()
        .map(|id| settled_on(id, "conc", "CC", 2))
        .collect();
    for r in &rows {
        s.claim(&row(&r.ledger_id, "conc", true, t0()))
            .await
            .unwrap();
    }
    let (a, b) = tokio::join!(s.settle(&rows, t0()), s2.settle(&rows, t0()));
    let (a, b) = (a.unwrap(), b.unwrap());
    assert_eq!(a.deleted + b.deleted, 3);
    let ps = s.load_positions().await.unwrap();
    let p = ps
        .iter()
        .find(|p| p.owner == "conc" && p.instrument_json == "CC")
        .unwrap();
    assert_eq!(p.quantity, Decimal::from(6));
}

#[tokio::test]
async fn a_skip_or_miss_leaves_no_placeholder_position() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    let max = |id: &str, inst: &str| SettledRow {
        signed_qty: Decimal::MAX,
        ..settled_on(id, "ph", inst, 1)
    };
    // Overflow skip: the first row fills the position, the second overflows.
    s.claim(&row("ph1", "ph", true, t0())).await.unwrap();
    s.claim(&row("ph2", "ph", true, t0())).await.unwrap();
    s.settle(&[max("ph1", "PH")], t0()).await.unwrap();
    let out = s.settle(&[max("ph2", "PH")], t0()).await.unwrap();
    assert_eq!(out.skipped.len(), 1);

    // Delete miss: settle a row to zero (position removed), then settle it again.
    s.claim(&row("ph3", "ph", true, t0())).await.unwrap();
    let r3 = settled_on("ph3", "ph", "MISS", 4);
    assert_eq!(
        s.settle(std::slice::from_ref(&r3), t0())
            .await
            .unwrap()
            .deleted,
        1
    );
    s.claim(&row("ph4", "ph", true, t0())).await.unwrap();
    assert_eq!(
        s.settle(&[settled_on("ph4", "ph", "MISS", -4)], t0())
            .await
            .unwrap()
            .deleted,
        1
    );
    let out = s.settle(&[r3], t0()).await.unwrap();
    assert_eq!(out.deleted, 0);
    let ps = s.load_positions().await.unwrap();
    assert!(
        !ps.iter()
            .any(|p| p.owner == "ph" && p.instrument_json == "MISS")
    );
}

#[tokio::test]
async fn an_already_settled_row_is_not_reported_as_skipped() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("done1", "dn", true, t0())).await.unwrap();
    let r = settled("done1", "dn", 5);
    assert_eq!(
        s.settle(std::slice::from_ref(&r), t0())
            .await
            .unwrap()
            .deleted,
        1
    );
    // Corrupt that instrument's position, then settle the same row again.
    let sql = "UPDATE order_ledger_positions SET quantity = 'garbage' \
               WHERE owner = $1 AND instrument_json = 'X'";
    match &db {
        Database::Sqlite(p) => {
            sqlx::query(sql).bind("dn").execute(p).await.unwrap();
        }
        Database::Postgres(p) => {
            sqlx::query(sql).bind("dn").execute(p).await.unwrap();
        }
    }
    let out = s.settle(&[r], t0()).await.unwrap();
    assert_eq!(out.deleted, 0);
    assert!(out.skipped.is_empty());
}

#[tokio::test]
async fn claim_after_settle_is_refused_and_a_fresh_key_claims() {
    let (db, _) = file_db().await;
    let s = SqlxOrderLedgerStore::new(&db);
    s.claim(&row("cs1", "cs", true, t0())).await.unwrap();
    s.settle(&[settled("cs1", "cs", 1)], t0()).await.unwrap();
    assert!(matches!(
        s.claim(&row("cs1", "cs", false, t0())).await,
        Err(OrderLedgerStoreError::Settled { .. })
    ));
    s.claim(&row("cs2", "cs", false, t0())).await.unwrap();
}
