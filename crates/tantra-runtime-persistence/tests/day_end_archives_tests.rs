use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use std::collections::BTreeMap;
use tantra_ledger::AccountCode;
use tantra_ledger::journal::{LEDGER_SNAPSHOT_SCHEMA_VERSION, LedgerSnapshot, Transaction};
use tantra_runtime_persistence::{
    ArchiveKind, ArchiveMeta, Database, DayEndArchiveError, DayEndArchiveStore, migrate,
};

async fn store() -> DayEndArchiveStore {
    let db = Database::connect("sqlite::memory:").await.expect("connect");
    migrate(&db).await.expect("migrate");
    DayEndArchiveStore::new(&db)
}

fn at(h: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 12, 3, h, 0, 0).unwrap()
}

fn snapshot(amount: i64) -> LedgerSnapshot {
    let cash = AccountCode::new("Assets:Cash:BrokerAccount");
    let eq = AccountCode::new("Equity:OpeningCapital");
    let tx = Transaction::try_new(
        "t1".to_string(),
        at(9),
        BTreeMap::from([(cash, Decimal::from(amount))]),
        BTreeMap::from([(eq, Decimal::from(amount))]),
        "open".to_string(),
    )
    .expect("balanced");
    LedgerSnapshot {
        schema_version: LEDGER_SNAPSHOT_SCHEMA_VERSION,
        transactions: vec![tx],
    }
}

#[tokio::test]
async fn round_trip_ledger_snapshot() {
    let s = store().await;
    let snap = snapshot(100);
    s.save(ArchiveKind::PortfolioJournal, "p1", at(15), 1, 1, &snap)
        .await
        .expect("save");
    let back: LedgerSnapshot = s
        .load(ArchiveKind::PortfolioJournal, "p1", at(15))
        .await
        .expect("load")
        .expect("present");
    assert_eq!(back, snap);
}

#[tokio::test]
async fn second_save_is_rejected_and_first_kept() {
    let s = store().await;
    let k = ArchiveKind::PortfolioJournal;
    s.save(k, "p1", at(15), 1, 1, &snapshot(100)).await.unwrap();
    let err = s
        .save(k, "p1", at(15), 1, 1, &snapshot(200))
        .await
        .unwrap_err();
    assert!(
        matches!(err, DayEndArchiveError::AlreadyArchived { .. }),
        "{err:?}"
    );
    let back: LedgerSnapshot = s.load(k, "p1", at(15)).await.unwrap().unwrap();
    assert_eq!(back, snapshot(100));
}

#[tokio::test]
async fn kinds_and_scopes_are_independent() {
    let s = store().await;
    s.save(
        ArchiveKind::PortfolioJournal,
        "a",
        at(15),
        1,
        1,
        &snapshot(1),
    )
    .await
    .unwrap();
    s.save(
        ArchiveKind::OmsOrders,
        "a",
        at(15),
        1,
        0,
        &Vec::<String>::new(),
    )
    .await
    .unwrap();
    s.save(
        ArchiveKind::PortfolioJournal,
        "b",
        at(15),
        1,
        1,
        &snapshot(2),
    )
    .await
    .unwrap();
    assert_eq!(
        s.list(ArchiveKind::PortfolioJournal, "a", 10)
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(
        s.list(ArchiveKind::OmsOrders, "b", 10).await.unwrap().len(),
        0
    );
    let b: LedgerSnapshot = s
        .load(ArchiveKind::PortfolioJournal, "b", at(15))
        .await
        .unwrap()
        .unwrap();
    assert_eq!(b, snapshot(2));
}

#[tokio::test]
async fn list_is_newest_first_limited_with_metadata() {
    let s = store().await;
    let k = ArchiveKind::OmsOrders;
    let base = at(10);
    let sub = base + chrono::Duration::nanoseconds(500_000);
    let later = at(12);
    for (t, n) in [(base, 1u64), (later, 3), (sub, 2)] {
        s.save(k, "x", t, 7, n, &vec!["o"; n as usize])
            .await
            .unwrap();
    }
    let all = s.list(k, "x", 10).await.unwrap();
    assert_eq!(
        all,
        vec![
            ArchiveMeta {
                as_of: later,
                schema_version: 7,
                item_count: 3
            },
            ArchiveMeta {
                as_of: sub,
                schema_version: 7,
                item_count: 2
            },
            ArchiveMeta {
                as_of: base,
                schema_version: 7,
                item_count: 1
            },
        ]
    );
    assert_eq!(s.list(k, "x", 2).await.unwrap().len(), 2);
}

#[tokio::test]
async fn load_unknown_is_none() {
    let s = store().await;
    let r: Option<Vec<String>> = s.load(ArchiveKind::OmsOrders, "nope", at(1)).await.unwrap();
    assert!(r.is_none());
}

#[tokio::test]
async fn hostile_scope_is_data() {
    let s = store().await;
    let k = ArchiveKind::OmsOrders;
    let evil = "' OR 1=1 --";
    s.save(k, "safe", at(1), 1, 0, &Vec::<String>::new())
        .await
        .unwrap();
    assert!(s.list(k, evil, 10).await.unwrap().is_empty());
    s.save(k, evil, at(2), 1, 0, &Vec::<String>::new())
        .await
        .unwrap();
    assert_eq!(s.list(k, evil, 10).await.unwrap().len(), 1);
    assert_eq!(s.list(k, "safe", 10).await.unwrap().len(), 1);
}
