mod support;

use chrono::{TimeZone, Utc};
use serde::{Deserialize, Serialize};
use tantra_runtime_persistence::{
    ArchiveKind, Database, DayEndArchiveError, DayEndArchiveStore, PortfolioEventError,
    PortfolioEventKind, PortfolioEventStore, migrate,
};

#[derive(Debug, Serialize, Deserialize, PartialEq)]
struct Payload {
    n: i64,
    s: String,
}

fn p(n: i64) -> Payload {
    Payload {
        n,
        s: format!("v{n}"),
    }
}

async fn setup() -> (Database, PortfolioEventStore) {
    let db = support::test_db().await;
    migrate(&db).await.expect("migrate");
    let s = PortfolioEventStore::new(&db);
    (db, s)
}

const FILL: PortfolioEventKind = PortfolioEventKind::Fill;

#[tokio::test]
async fn append_returns_increasing_ids() {
    let (_db, s) = setup().await;
    let a = s.append("a", FILL, Some("k1"), &p(1), None).await.unwrap();
    let b = s.append("a", FILL, Some("k2"), &p(2), None).await.unwrap();
    assert!(b > a);
}

#[tokio::test]
async fn page_filters_scope_after_id_and_limit() {
    let (_db, s) = setup().await;
    let mut ids = Vec::new();
    for i in 0..4 {
        ids.push(
            s.append("a", FILL, Some(&format!("k{i}")), &p(i), None)
                .await
                .unwrap(),
        );
        s.append("b", FILL, Some(&format!("k{i}")), &p(i), None)
            .await
            .unwrap();
    }
    let all = s.page("a", 0, 100).await.unwrap();
    assert_eq!(all.iter().map(|r| r.id).collect::<Vec<_>>(), ids);
    assert!(all.iter().all(|r| !r.archived && r.kind == FILL));
    let after = s.page("a", ids[1], 100).await.unwrap();
    assert_eq!(after.iter().map(|r| r.id).collect::<Vec<_>>(), ids[2..]);
    let lim = s.page("a", 0, 2).await.unwrap();
    assert_eq!(lim.iter().map(|r| r.id).collect::<Vec<_>>(), ids[..2]);
}

#[tokio::test]
async fn duplicate_key_rejected_without_row() {
    let (_db, s) = setup().await;
    s.append("a", FILL, Some("k"), &p(1), None).await.unwrap();
    let err = s
        .append("a", FILL, Some("k"), &p(2), None)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        PortfolioEventError::Duplicate { ref scope, ref event_key } if scope == "a" && event_key == "k"
    ));
    assert_eq!(s.page("a", 0, 10).await.unwrap().len(), 1);
    s.append("b", FILL, Some("k"), &p(3), None).await.unwrap();
}

#[tokio::test]
async fn null_keys_never_conflict() {
    let (_db, s) = setup().await;
    s.append("a", FILL, None, &p(1), None).await.unwrap();
    s.append("a", PortfolioEventKind::CorporateActions, None, &p(2), None)
        .await
        .unwrap();
    let rows = s.page("a", 0, 10).await.unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[1].kind, PortfolioEventKind::CorporateActions);
    assert_eq!(rows[0].event_key, None);
}

#[tokio::test]
async fn payload_round_trips() {
    let (_db, s) = setup().await;
    s.append("a", FILL, Some("k"), &p(7), None).await.unwrap();
    let rows = s.page("a", 0, 1).await.unwrap();
    let back: Payload = serde_json::from_str(&rows[0].payload_json).unwrap();
    assert_eq!(back, p(7));
    assert_eq!(rows[0].event_key.as_deref(), Some("k"));
}

#[tokio::test]
async fn archive_journal_stores_and_marks_scope_through_id() {
    let (db, s) = setup().await;
    let a1 = s.append("a", FILL, Some("1"), &p(1), None).await.unwrap();
    let a2 = s.append("a", FILL, Some("2"), &p(2), None).await.unwrap();
    s.append("b", FILL, Some("1"), &p(3), None).await.unwrap();
    let a3 = s.append("a", FILL, Some("3"), &p(4), None).await.unwrap();
    let as_of = Utc.with_ymd_and_hms(2026, 12, 3, 15, 0, 0).unwrap();
    s.archive_journal("a", as_of, 1, 2, &p(99), a2)
        .await
        .unwrap();

    let loaded: Option<Payload> = DayEndArchiveStore::new(&db)
        .load(ArchiveKind::PortfolioJournal, "a", as_of)
        .await
        .unwrap();
    assert_eq!(loaded, Some(p(99)));

    let rows = s.page("a", 0, 10).await.unwrap();
    let flags: Vec<(i64, bool)> = rows.iter().map(|r| (r.id, r.archived)).collect();
    assert_eq!(flags, vec![(a1, true), (a2, true), (a3, false)]);
    assert!(
        s.page("b", 0, 10)
            .await
            .unwrap()
            .iter()
            .all(|r| !r.archived)
    );
}

#[tokio::test]
async fn archive_journal_conflict_marks_nothing() {
    let (_db, s) = setup().await;
    let id = s.append("a", FILL, Some("1"), &p(1), None).await.unwrap();
    let as_of = Utc.with_ymd_and_hms(2026, 12, 3, 15, 0, 0).unwrap();
    s.archive_journal("a", as_of, 1, 0, &p(1), 0).await.unwrap();
    let err = s
        .archive_journal("a", as_of, 1, 1, &p(2), id)
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        PortfolioEventError::Archive(DayEndArchiveError::AlreadyArchived { .. })
    ));
    assert!(!s.page("a", 0, 10).await.unwrap()[0].archived);
}

#[tokio::test]
async fn unknown_kind_is_corrupt() {
    let (db, s) = setup().await;
    let sql = "INSERT INTO portfolio_events (scope, kind, event_key, payload_json) \
               VALUES ('a', 'bogus', NULL, '{}')";
    match &db {
        Database::Postgres(pool) => {
            sqlx::query(sql).execute(pool).await.unwrap();
        }
        Database::Sqlite(pool) => {
            sqlx::query(sql).execute(pool).await.unwrap();
        }
    }
    let err = s.page("a", 0, 10).await.unwrap_err();
    assert!(matches!(err, PortfolioEventError::Corrupt(_)));
}

#[tokio::test]
async fn applied_at_round_trips_and_old_rows_read_none() {
    let (db, s) = setup().await;
    let at = Utc.with_ymd_and_hms(2026, 12, 3, 15, 0, 0).unwrap();
    s.append("a", FILL, Some("with"), &p(1), Some(at))
        .await
        .unwrap();
    s.append("a", FILL, Some("without"), &p(2), None)
        .await
        .unwrap();
    // A row written before the column existed has no value at all.
    let Database::Sqlite(pool) = &db else {
        panic!("sqlite test db")
    };
    sqlx::query(
        "INSERT INTO portfolio_events (scope, kind, event_key, payload_json) \
         VALUES ('a', 'fill', 'old', '{}')",
    )
    .execute(pool)
    .await
    .unwrap();
    let rows = s.page("a", 0, 10).await.unwrap();
    assert_eq!(rows[0].applied_at, Some(at));
    assert_eq!(rows[1].applied_at, None);
    assert_eq!(rows[2].applied_at, None);
}
