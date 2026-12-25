mod support;

use chrono::NaiveDate;
use rust_decimal::Decimal;
use tantra_core::{Currency, Exchange, InstrumentId, Money, PositionSide, Price, Quantity};
use tantra_ledger::performance::model::{
    AccountProvenance, ClosedTrade, JournalAccount, JournalAccountId, JournalNote, TradeAnnotation,
};
use tantra_runtime_persistence::{
    AnnotationPatch, Database, MAX_JOURNAL_ACCOUNTS, SqlxTradeJournalStore, TradeJournalError,
    TradeJournalRepository, migrate,
};

async fn store() -> SqlxTradeJournalStore {
    let db = support::test_db().await;
    migrate(&db).await.unwrap();
    SqlxTradeJournalStore::new(&db)
}

fn day(y: i32, m: u32, d: u32) -> NaiveDate {
    NaiveDate::from_ymd_opt(y, m, d).unwrap()
}

fn dec(s: &str) -> Decimal {
    s.parse().unwrap()
}

fn account(id: &str) -> JournalAccount {
    JournalAccount::new(
        JournalAccountId::new(id),
        "Acct",
        AccountProvenance::Manual,
        Currency::Inr,
    )
}

fn trade(id: &str, exit: NaiveDate) -> ClosedTrade {
    ClosedTrade {
        trade_id: id.to_owned(),
        instrument: InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        side: PositionSide::Long,
        quantity: Quantity::from_u64(10),
        entry_price: Price::try_new(dec("100.00")).unwrap(),
        exit_price: Price::try_new(dec("110.50")).unwrap(),
        realized_pnl: Money::inr(dec("105.00")),
        fees: Money::inr(dec("1.2500")),
        holding_period_days: 3,
        is_long_term: false,
        exit_date: exit,
        duration_ms: Some(1234),
        annotation: TradeAnnotation::default(),
        account_id: None,
    }
}

#[tokio::test]
async fn account_round_trip_with_currency_and_balance() {
    let s = store().await;
    let mut usd = account("b-usd");
    usd.currency = Currency::Usd;
    usd.starting_balance = Some(Money::new(dec("1000.5000"), Currency::Usd));
    let inr = account("a-inr");
    s.create_account("u", &usd).await.unwrap();
    s.create_account("u", &inr).await.unwrap();
    let got = s.accounts("u").await.unwrap();
    assert_eq!(got, vec![inr, usd]);
    assert!(s.accounts("other").await.unwrap().is_empty());
}

#[tokio::test]
async fn duplicate_account_is_rejected() {
    let s = store().await;
    s.create_account("u", &account("a")).await.unwrap();
    let err = s.create_account("u", &account("a")).await.unwrap_err();
    assert!(matches!(err, TradeJournalError::AccountAlreadyExists(id) if id == "a"));
    s.create_account("v", &account("a")).await.unwrap();
}

#[tokio::test]
async fn account_cap_is_enforced_per_owner() {
    let s = store().await;
    for i in 0..MAX_JOURNAL_ACCOUNTS {
        s.create_account("u", &account(&format!("a{i}")))
            .await
            .unwrap();
    }
    let err = s.create_account("u", &account("extra")).await.unwrap_err();
    assert!(matches!(
        err,
        TradeJournalError::CapacityExceeded {
            collection: "accounts",
            ..
        }
    ));
    // The refused row was rolled back.
    assert_eq!(s.accounts("u").await.unwrap().len(), MAX_JOURNAL_ACCOUNTS);
    s.create_account("v", &account("extra")).await.unwrap();
}

/// A store whose tables were filled by `seed`, a statement producing many rows.
async fn seeded_store(sqlite_seed: &str, pg_seed: &str) -> SqlxTradeJournalStore {
    let db = support::test_db().await;
    migrate(&db).await.unwrap();
    match &db {
        Database::Postgres(pool) => {
            sqlx::query(pg_seed).execute(pool).await.unwrap();
        }
        Database::Sqlite(pool) => {
            sqlx::query(sqlite_seed).execute(pool).await.unwrap();
        }
    }
    SqlxTradeJournalStore::new(&db)
}

#[tokio::test]
async fn note_cap_refuses_new_days_but_not_replacements() {
    let s = seeded_store(
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 9999) \
         INSERT INTO trade_journal_notes (owner, account_id, day, note_text) \
         SELECT 'u', 'a', date('2000-01-01', '+' || i || ' days'), 'x' FROM n",
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 9999) \
         INSERT INTO trade_journal_notes (owner, account_id, day, note_text) \
         SELECT 'u', 'a', to_char(DATE '2000-01-01' + i, 'YYYY-MM-DD'), 'x' FROM n",
    )
    .await;
    s.create_account("u", &account("a")).await.unwrap();
    let note = |d, text| JournalNote::new(JournalAccountId::new("a"), d, text);
    let err = s
        .set_note("u", &note(day(1999, 1, 1), "new"))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        TradeJournalError::CapacityExceeded {
            collection: "notes",
            ..
        }
    ));
    s.set_note("u", &note(day(2000, 1, 1), "edited"))
        .await
        .unwrap();
    let notes = s.notes("u", &JournalAccountId::new("a")).await.unwrap();
    assert_eq!((notes.len(), notes[0].text.as_str()), (10_000, "edited"));
}

#[tokio::test]
async fn an_oversized_range_is_refused_not_truncated() {
    let s = seeded_store(
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) \
         INSERT INTO trade_journal_trades \
         (owner, trade_id, exit_date, schema_version, payload_json, annotation_json) \
         SELECT 'u', 'x' || i, '2026-03-10', 1, '{}', '{}' FROM n",
        "WITH RECURSIVE n(i) AS (SELECT 0 UNION ALL SELECT i + 1 FROM n WHERE i < 100000) \
         INSERT INTO trade_journal_trades \
         (owner, trade_id, exit_date, schema_version, payload_json, annotation_json) \
         SELECT 'u', 'x' || i, '2026-03-10', 1, '{}', '{}' FROM n",
    )
    .await;
    let err = s.closed_trades("u", None, None).await.unwrap_err();
    assert!(matches!(
        err,
        TradeJournalError::CapacityExceeded {
            collection: "closed_trades",
            limit: 100_000
        }
    ));
    let later = s
        .closed_trades("u", Some(day(2026, 3, 11)), None)
        .await
        .unwrap();
    assert!(later.is_empty());
}

#[tokio::test]
async fn trade_round_trips_exactly() {
    let s = store().await;
    let mut t = trade("t1", day(2026, 3, 10));
    t.entry_price = Price::try_new(dec("100.1234567890123456")).unwrap();
    t.fees = Money::inr(dec("0.1000"));
    assert!(s.record_closed_trade("u", &t).await.unwrap());
    let got = s.closed_trades("u", None, None).await.unwrap();
    assert_eq!(got, vec![t]);
}

#[tokio::test]
async fn range_is_inclusive_and_ordered() {
    let s = store().await;
    for (id, d) in [
        ("b", day(2026, 3, 10)),
        ("a", day(2026, 3, 10)),
        ("c", day(2026, 3, 11)),
        ("early", day(2026, 3, 9)),
        ("late", day(2026, 3, 12)),
    ] {
        s.record_closed_trade("u", &trade(id, d)).await.unwrap();
    }
    let ids = |v: Vec<ClosedTrade>| v.into_iter().map(|t| t.trade_id).collect::<Vec<_>>();
    let got = s
        .closed_trades("u", Some(day(2026, 3, 10)), Some(day(2026, 3, 11)))
        .await
        .unwrap();
    assert_eq!(ids(got), ["a", "b", "c"]);
    let all = s.closed_trades("u", None, None).await.unwrap();
    assert_eq!(ids(all), ["early", "a", "b", "c", "late"]);
    let from = s
        .closed_trades("u", Some(day(2026, 3, 12)), None)
        .await
        .unwrap();
    assert_eq!(ids(from), ["late"]);
}

#[tokio::test]
async fn duplicate_trade_keeps_stored_annotation() {
    let s = store().await;
    let t = trade("t1", day(2026, 3, 10));
    assert!(s.record_closed_trade("u", &t).await.unwrap());
    s.annotate(
        "u",
        "t1",
        AnnotationPatch {
            review: Some("kept".into()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!s.record_closed_trade("u", &t).await.unwrap());
    let got = s.closed_trades("u", None, None).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].annotation.review.as_deref(), Some("kept"));
}

#[tokio::test]
async fn same_trade_id_is_independent_across_owners() {
    let s = store().await;
    assert!(
        s.record_closed_trade("u", &trade("t", day(2026, 1, 1)))
            .await
            .unwrap()
    );
    assert!(
        s.record_closed_trade("v", &trade("t", day(2026, 2, 2)))
            .await
            .unwrap()
    );
    assert_eq!(
        s.closed_trades("u", None, None).await.unwrap()[0].exit_date,
        day(2026, 1, 1)
    );
    assert_eq!(
        s.closed_trades("v", None, None).await.unwrap()[0].exit_date,
        day(2026, 2, 2)
    );
}

#[tokio::test]
async fn annotate_merges_and_uses_trade_currency() {
    let s = store().await;
    let mut t = trade("t1", day(2026, 3, 10));
    t.realized_pnl = Money::new(dec("5"), Currency::Usd);
    s.record_closed_trade("u", &t).await.unwrap();
    s.annotate(
        "u",
        "t1",
        AnnotationPatch {
            tags: Some(vec!["breakout".into()]),
            rating: Some(4),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let a = s
        .annotate(
            "u",
            "t1",
            AnnotationPatch {
                review: Some("good".into()),
                planned_risk: Some(dec("50.00")),
                ..Default::default()
            },
        )
        .await
        .unwrap();
    assert_eq!(a.tags, vec!["breakout".to_owned()]);
    assert_eq!(a.rating, Some(4));
    assert_eq!(a.review.as_deref(), Some("good"));
    assert_eq!(
        a.planned_risk,
        Some(Money::new(dec("50.00"), Currency::Usd))
    );
    let stored = s.closed_trades("u", None, None).await.unwrap();
    assert_eq!(stored[0].annotation, a);
}

#[tokio::test]
async fn annotate_unknown_or_foreign_trade_is_not_found() {
    let s = store().await;
    s.record_closed_trade("u", &trade("t1", day(2026, 3, 10)))
        .await
        .unwrap();
    for (owner, id) in [("u", "missing"), ("v", "t1")] {
        let err = s
            .annotate(owner, id, AnnotationPatch::default())
            .await
            .unwrap_err();
        assert!(matches!(err, TradeJournalError::TradeNotFound(_)));
    }
}

#[tokio::test]
async fn notes_upsert_order_and_isolation() {
    let s = store().await;
    let id = JournalAccountId::new("a");
    s.create_account("u", &account("a")).await.unwrap();
    s.set_note(
        "u",
        &JournalNote::new(id.clone(), day(2026, 3, 11), "second"),
    )
    .await
    .unwrap();
    s.set_note(
        "u",
        &JournalNote::new(id.clone(), day(2026, 3, 10), "first"),
    )
    .await
    .unwrap();
    s.set_note(
        "u",
        &JournalNote::new(id.clone(), day(2026, 3, 10), "replaced"),
    )
    .await
    .unwrap();
    let got = s.notes("u", &id).await.unwrap();
    assert_eq!(
        got,
        vec![
            JournalNote::new(id.clone(), day(2026, 3, 10), "replaced"),
            JournalNote::new(id.clone(), day(2026, 3, 11), "second"),
        ]
    );
    assert!(s.notes("v", &id).await.unwrap().is_empty());
    assert!(
        s.notes("u", &JournalAccountId::new("nope"))
            .await
            .unwrap()
            .is_empty()
    );
    let err = s
        .set_note(
            "u",
            &JournalNote::new(JournalAccountId::new("nope"), day(2026, 1, 1), "x"),
        )
        .await
        .unwrap_err();
    assert!(matches!(err, TradeJournalError::AccountNotFound(_)));
    let err = s
        .set_note("v", &JournalNote::new(id, day(2026, 1, 1), "x"))
        .await
        .unwrap_err();
    assert!(matches!(err, TradeJournalError::AccountNotFound(_)));
}

#[tokio::test]
async fn data_survives_reopening_a_file_database() {
    let (first, url) = support::shared_test_db().await;
    {
        let db = first;
        migrate(&db).await.unwrap();
        let s = SqlxTradeJournalStore::new(&db);
        s.create_account("u", &account("a")).await.unwrap();
        s.record_closed_trade("u", &trade("t1", day(2026, 3, 10)))
            .await
            .unwrap();
        s.set_note(
            "u",
            &JournalNote::new(JournalAccountId::new("a"), day(2026, 3, 10), "n"),
        )
        .await
        .unwrap();
    }
    let db = Database::connect(&url).await.unwrap();
    migrate(&db).await.unwrap();
    let s = SqlxTradeJournalStore::new(&db);
    assert_eq!(s.accounts("u").await.unwrap().len(), 1);
    assert_eq!(s.closed_trades("u", None, None).await.unwrap().len(), 1);
    assert_eq!(
        s.notes("u", &JournalAccountId::new("a"))
            .await
            .unwrap()
            .len(),
        1
    );
}

#[tokio::test]
async fn hostile_strings_are_stored_literally() {
    let s = store().await;
    let owner = "'; DROP TABLE trade_journal_trades; --";
    let id = "x'); DELETE FROM trade_journal_trades; --";
    s.record_closed_trade(owner, &trade(id, day(2026, 3, 10)))
        .await
        .unwrap();
    s.annotate(owner, id, AnnotationPatch::default())
        .await
        .unwrap();
    let got = s.closed_trades(owner, None, None).await.unwrap();
    assert_eq!(got.len(), 1);
    assert_eq!(got[0].trade_id, id);
    assert!(s.closed_trades("u", None, None).await.unwrap().is_empty());
}

/// Every write path runs beside the others on a file database; none may fail as "locked", and no
/// annotation patch may be lost.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_writers_do_not_fail_or_lose_updates() {
    let (db, _url) = support::shared_test_db().await;
    migrate(&db).await.unwrap();
    let s = SqlxTradeJournalStore::new(&db);
    s.create_account("u", &account("a")).await.unwrap();
    s.record_closed_trade("u", &trade("t", day(2026, 3, 10)))
        .await
        .unwrap();

    let mut tasks = tokio::task::JoinSet::new();
    for i in 0..40u32 {
        let s = s.clone();
        tasks.spawn(async move {
            match i % 5 {
                0 => {
                    let t = trade(&format!("n{i}"), day(2026, 3, 11));
                    s.record_closed_trade("u", &t).await.map(|_| ())
                }
                1 => {
                    let note =
                        JournalNote::new(JournalAccountId::new("a"), day(2026, 3, 1 + i % 28), "x");
                    s.set_note("u", &note).await
                }
                2 => s.create_account("u", &account(&format!("a{i}"))).await,
                3 => {
                    let patch = AnnotationPatch {
                        rating: Some(5),
                        ..AnnotationPatch::default()
                    };
                    s.annotate("u", "t", patch).await.map(|_| ())
                }
                _ => {
                    let patch = AnnotationPatch {
                        review: Some("r".into()),
                        ..AnnotationPatch::default()
                    };
                    s.annotate("u", "t", patch).await.map(|_| ())
                }
            }
        });
    }
    while let Some(r) = tasks.join_next().await {
        r.unwrap().unwrap();
    }
    let trades = s.closed_trades("u", None, None).await.unwrap();
    assert_eq!(trades.len(), 9);
    let t = trades.iter().find(|t| t.trade_id == "t").unwrap();
    assert_eq!(t.annotation.rating, Some(5));
    assert_eq!(t.annotation.review.as_deref(), Some("r"));
}

#[tokio::test]
async fn money_fields_round_trip_high_precision_exactly() {
    let s = store().await;
    let mut t = trade("hp", day(2026, 3, 10));
    t.realized_pnl = Money::inr(dec("123456789.123456789"));
    t.entry_price = Price::try_new(dec("1.10")).unwrap();
    t.fees = Money::inr(dec("0.000000001"));
    assert!(s.record_closed_trade("u", &t).await.unwrap());
    let got = s.closed_trades("u", None, None).await.unwrap();
    assert_eq!(
        got[0].realized_pnl.amount().to_string(),
        "123456789.123456789"
    );
    assert_eq!(got[0].entry_price.value().to_string(), "1.10");
    assert_eq!(got[0].fees.amount().to_string(), "0.000000001");
    assert_eq!(got, vec![t]);
}
