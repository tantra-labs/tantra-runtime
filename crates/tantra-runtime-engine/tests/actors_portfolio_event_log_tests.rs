//! Gap 0036: the portfolio actor writes every change to a durable event log before applying
//! it and rebuilds itself from that log.

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use std::collections::BTreeSet;
use tantra_core::uuid::Uuid;
use tantra_core::{
    Currency, Exchange, FillReport, InstrumentId, Money, OrderSide, Price, Quantity,
};
use tantra_ledger::journal::LedgerSnapshot;
use tantra_ledger::portfolio::CorporateAction;
use tantra_runtime_engine::actors::PortfolioActor;
use tantra_runtime_engine::actors::messages::{ActorStatus, PortfolioError, PortfolioMsg};
use tantra_runtime_persistence::{
    ArchiveKind, Database, DayEndArchiveStore, PortfolioEventKind, PortfolioEventStore, migrate,
};
use tokio::sync::{mpsc, oneshot};

const SCOPE: &str = "acct";

async fn db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    db
}

fn ts(n: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_800_000_000 + n, 0).unwrap()
}

fn fill_for(n: u128, name: &str, side: OrderSide, qty: u64, px: &str) -> FillReport {
    FillReport::new(
        format!("F{n}"),
        "B1",
        Uuid::from_u128(n),
        InstrumentId::try_new(Exchange::Nse, name).unwrap(),
        side,
        Price::from_rupees(px).unwrap(),
        Quantity::from_u64(qty),
        "ALGO-1",
        ts(n as i64),
        "default",
    )
}

fn fill(n: u128, side: OrderSide, qty: u64, px: &str) -> FillReport {
    fill_for(n, "RELIANCE", side, qty, px)
}

fn key(f: &FillReport) -> String {
    format!("{}:{}", f.client_order_id, f.fill_id)
}

type Handle = (PortfolioActor, mpsc::Sender<PortfolioMsg>);

fn actor(db: &Database, scope: &str, history: usize) -> Handle {
    let (tx, rx) = mpsc::channel(8);
    let a = PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx)
        .with_history_capacity(history)
        .with_event_log(PortfolioEventStore::new(db), scope);
    (a, tx)
}

fn unlogged(history: usize) -> Handle {
    let (tx, rx) = mpsc::channel(8);
    let a = PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx)
        .with_history_capacity(history);
    (a, tx)
}

fn window() -> (NaiveDate, NaiveDate) {
    (
        NaiveDate::from_ymd_opt(2020, 1, 1).unwrap(),
        NaiveDate::from_ymd_opt(2030, 1, 1).unwrap(),
    )
}

/// Run the actor, read its snapshot and tax summary (Debug-rendered), and shut it down.
async fn observe((a, tx): Handle) -> (String, String) {
    let h = tokio::spawn(a.run());
    let (reply_to, r) = oneshot::channel();
    tx.send(PortfolioMsg::GetSnapshot { reply_to })
        .await
        .unwrap();
    let snap = format!("{:?}", r.await.unwrap().unwrap());
    let (period_start, period_end) = window();
    let (reply_to, r) = oneshot::channel();
    tx.send(PortfolioMsg::GetTaxSummary {
        period_start,
        period_end,
        reply_to,
    })
    .await
    .unwrap();
    let tax = format!("{:?}", r.await.unwrap());
    tx.send(PortfolioMsg::Shutdown).await.unwrap();
    h.await.unwrap();
    (snap, tax)
}

fn ids(s: &LedgerSnapshot) -> Vec<String> {
    s.transactions.iter().map(|t| t.id().to_string()).collect()
}

async fn mixed_fills(a: &mut PortfolioActor) {
    let fills = [
        fill_for(1, "RELIANCE", OrderSide::Buy, 10, "100.00"),
        fill_for(2, "TCS", OrderSide::Buy, 5, "200.00"),
        fill_for(3, "RELIANCE", OrderSide::Sell, 4, "120.00"),
        fill_for(4, "TCS", OrderSide::Sell, 5, "190.00"),
        fill_for(5, "RELIANCE", OrderSide::Buy, 2, "110.00"),
    ];
    for f in &fills {
        a.process_fill_logged(f).await.unwrap();
    }
}

#[tokio::test]
async fn restarted_actor_matches_the_original() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    mixed_fills(&mut a).await;
    let journal_a = a.journal().to_snapshot();
    let retained = a.fills_retained();
    let seen_a = observe((a, _ta)).await;

    let (mut b, _tb) = actor(&db, SCOPE, 100);
    assert_eq!(b.rebuild().await.unwrap(), 5);
    assert_eq!(b.journal().to_snapshot(), journal_a);
    assert_eq!(b.fills_retained(), retained);
    assert_eq!(observe((b, _tb)).await, seen_a);
}

/// Fills logged before fees were journaled can carry any fee; none may make the log unreadable.
#[tokio::test]
async fn fees_survive_a_restart_and_never_block_it() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    for (n, fee) in [
        (1, Money::inr(Decimal::from(25))),
        (2, Money::new(Decimal::ONE, Currency::Usd)),
    ] {
        let mut f = fill(n, OrderSide::Buy, 10, "100.00");
        f.fee = fee;
        a.process_fill_logged(&f).await.unwrap();
    }
    assert_eq!(a.journal().unitemized_fees(), Decimal::from(25));
    let (mut b, _tb) = actor(&db, SCOPE, 100);
    assert_eq!(b.rebuild().await.unwrap(), 2);
    assert_eq!(b.journal().to_snapshot(), a.journal().to_snapshot());
}

#[tokio::test]
async fn rebuild_after_rollover_holds_only_unarchived_fills() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    let first = fill(1, OrderSide::Buy, 10, "100.00");
    a.process_fill_logged(&first).await.unwrap();
    a.process_fill_logged(&fill(2, OrderSide::Buy, 5, "101.00"))
        .await
        .unwrap();
    assert_eq!(a.rollover_journal(ts(1000)).await.unwrap(), 2);
    a.process_fill_logged(&fill(3, OrderSide::Sell, 3, "110.00"))
        .await
        .unwrap();
    let journal_a = a.journal().to_snapshot();
    let seen_a = observe((a, _ta)).await;

    let (mut b, _tb) = actor(&db, SCOPE, 100);
    assert_eq!(b.rebuild().await.unwrap(), 3);
    assert_eq!(b.journal().transactions().len(), 1);
    assert_eq!(b.journal().to_snapshot(), journal_a);
    assert_eq!(b.fills_retained(), 3);
    let err = b.process_fill_logged(&first).await.unwrap_err();
    assert!(matches!(err, PortfolioError::DuplicateFill(_)), "{err:?}");
    assert_eq!(observe((b, _tb)).await, seen_a);
}

#[tokio::test]
async fn every_transaction_is_archived_or_live_exactly_once() {
    let db = db().await;
    let st = DayEndArchiveStore::new(&db);
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    a.process_fill_logged(&fill(2, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    a.rollover_journal(ts(1000)).await.unwrap();
    drop(a);

    let (mut b, _tb) = actor(&db, SCOPE, 100);
    b.rebuild().await.unwrap();
    b.process_fill_logged(&fill(3, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    b.process_fill_logged(&fill(4, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    b.rollover_journal(ts(2000)).await.unwrap();
    b.process_fill_logged(&fill(5, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();

    let mut all = Vec::new();
    for as_of in [ts(1000), ts(2000)] {
        let snap: LedgerSnapshot = st
            .load(ArchiveKind::PortfolioJournal, SCOPE, as_of)
            .await
            .unwrap()
            .unwrap();
        all.extend(ids(&snap));
    }
    all.extend(ids(&b.journal().to_snapshot()));
    let unique: BTreeSet<_> = all.iter().cloned().collect();
    assert_eq!(all.len(), 5, "{all:?}");
    assert_eq!(unique.len(), 5, "{all:?}");
}

async fn break_inserts(db: &Database) {
    let Database::Sqlite(pool) = db else {
        panic!("sqlite expected");
    };
    sqlx::query(
        "CREATE TRIGGER boom BEFORE INSERT ON portfolio_events \
         BEGIN SELECT RAISE(ABORT, 'db down'); END",
    )
    .execute(pool)
    .await
    .unwrap();
}

async fn repair_inserts(db: &Database) {
    let Database::Sqlite(pool) = db else {
        panic!("sqlite expected");
    };
    sqlx::query("DROP TRIGGER boom")
        .execute(pool)
        .await
        .unwrap();
}

#[tokio::test]
async fn failed_append_changes_nothing_and_retry_applies_once() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    break_inserts(&db).await;
    let f2 = fill(2, OrderSide::Buy, 1, "100.00");
    let err = a.process_fill_logged(&f2).await.unwrap_err();
    assert!(matches!(err, PortfolioError::EventLog(_)), "{err:?}");
    assert_eq!(a.journal().transactions().len(), 1);
    assert_eq!(a.fills_retained(), 1);

    repair_inserts(&db).await;
    a.process_fill_logged(&f2).await.unwrap();
    assert_eq!(a.journal().transactions().len(), 2);
    let err = a.process_fill_logged(&f2).await.unwrap_err();
    assert!(matches!(err, PortfolioError::DuplicateFill(_)), "{err:?}");
    let rows = PortfolioEventStore::new(&db)
        .page(SCOPE, 0, 100)
        .await
        .unwrap();
    assert_eq!(rows.len(), 2);
}

#[tokio::test]
async fn lost_reply_is_a_duplicate_and_applies_exactly_once() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    let f2 = fill(2, OrderSide::Buy, 1, "100.00");
    PortfolioEventStore::new(&db)
        .append(SCOPE, PortfolioEventKind::Fill, Some(&key(&f2)), &f2, None)
        .await
        .unwrap();
    let err = a.process_fill_logged(&f2).await.unwrap_err();
    assert!(matches!(err, PortfolioError::DuplicateFill(_)), "{err:?}");

    a.process_fill_logged(&fill(3, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    let all = ids(&a.journal().to_snapshot());
    let unique: BTreeSet<_> = all.iter().cloned().collect();
    assert_eq!(all.len(), 3, "{all:?}");
    assert_eq!(unique.len(), 3);
}

#[tokio::test]
async fn corporate_actions_survive_a_restart() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 10, "100.00"))
        .await
        .unwrap();
    a.apply_corporate_actions(vec![CorporateAction::Split {
        instrument: InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        ratio_numerator: 2,
        ratio_denominator: 1,
        ex_date: NaiveDate::from_ymd_opt(2027, 1, 16).unwrap(),
    }])
    .await
    .unwrap();
    a.process_fill_logged(&fill(2, OrderSide::Sell, 5, "60.00"))
        .await
        .unwrap();
    let seen_a = observe((a, _ta)).await;
    let rows = PortfolioEventStore::new(&db)
        .page(SCOPE, 0, 100)
        .await
        .unwrap();
    assert!(
        rows.iter()
            .any(|r| r.kind == PortfolioEventKind::CorporateActions)
    );

    let b = actor(&db, SCOPE, 100);
    assert_eq!(observe(b).await, seen_a);
}

#[tokio::test]
async fn tax_summary_survives_history_eviction_only_with_a_log() {
    let db = db().await;
    let (mut small, ts_) = actor(&db, SCOPE, 2);
    let (mut plain, tp_) = unlogged(2);
    let (mut unbounded, tu_) = unlogged(100);
    let trades = [
        (OrderSide::Buy, 10, "100.00"),
        (OrderSide::Buy, 5, "130.00"),
        (OrderSide::Sell, 8, "150.00"),
        (OrderSide::Buy, 3, "90.00"),
        (OrderSide::Sell, 6, "95.00"),
    ];
    for (n, (side, qty, px)) in (1u128..).zip(trades) {
        let f = fill(n, side, qty, px);
        small.process_fill_logged(&f).await.unwrap();
        plain.process_fill(&f).unwrap();
        unbounded.process_fill(&f).unwrap();
    }
    let (_, tax_unbounded) = observe((unbounded, tu_)).await;
    let (_, tax_small) = observe((small, ts_)).await;
    assert_eq!(tax_small, tax_unbounded);
    assert!(tax_small.starts_with("Ok("), "{tax_small}");
    let (_, tax_plain) = observe((plain, tp_)).await;
    assert!(tax_plain.contains("TaxWindowTruncated"), "{tax_plain}");
}

#[tokio::test]
async fn corrupt_payload_fails_run_and_rebuild_keeps_state() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    PortfolioEventStore::new(&db)
        .append(
            SCOPE,
            PortfolioEventKind::Fill,
            Some("junk"),
            &"garbage",
            None,
        )
        .await
        .unwrap();
    let err = a.rebuild().await.unwrap_err();
    assert!(matches!(err, PortfolioError::EventLog(_)), "{err:?}");
    assert_eq!(a.journal().transactions().len(), 1);

    let (b, _tb) = actor(&db, SCOPE, 100);
    let status = b.run().await;
    assert!(matches!(status, ActorStatus::Errored(_)), "{status:?}");
}

#[tokio::test]
async fn sync_process_fill_is_refused_with_a_log() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    let err = a
        .process_fill(&fill(1, OrderSide::Buy, 1, "100.00"))
        .unwrap_err();
    assert!(matches!(err, PortfolioError::EventLog(_)), "{err:?}");
    assert_eq!(a.fills_retained(), 0);
    assert!(
        PortfolioEventStore::new(&db)
            .page(SCOPE, 0, 10)
            .await
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn scopes_do_not_see_each_other() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, "one", 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    let (mut b, _tb) = actor(&db, "two", 100);
    assert_eq!(b.rebuild().await.unwrap(), 0);
    b.process_fill_logged(&fill(1, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    let (mut a2, _t2) = actor(&db, "one", 100);
    assert_eq!(a2.rebuild().await.unwrap(), 1);
}

async fn send_fill(
    tx: &mpsc::Sender<PortfolioMsg>,
    f: FillReport,
) -> Result<tantra_runtime_engine::actors::messages::PortfolioUpdate, PortfolioError> {
    let (reply_to, r) = oneshot::channel();
    tx.send(PortfolioMsg::ProcessFill {
        fill: Box::new(f),
        reply_to,
    })
    .await
    .unwrap();
    r.await.unwrap()
}

#[tokio::test]
async fn smaller_journal_capacity_after_restart_still_starts_and_rolls_over() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    for n in 1..=4u128 {
        a.process_fill_logged(&fill(n, OrderSide::Buy, 1, "100.00"))
            .await
            .unwrap();
    }
    drop(a);

    let (b, tb) = actor(&db, SCOPE, 100);
    let task = tokio::spawn(b.with_journal_capacity(2).run());
    // Over the new capacity: the first fill rolls the four old entries over, then the journal
    // fills up to two entries and rolls over again.
    for n in 5..=7u128 {
        send_fill(&tb, fill(n, OrderSide::Buy, 1, "100.00"))
            .await
            .unwrap();
    }
    tb.send(PortfolioMsg::Shutdown).await.unwrap();
    assert_eq!(task.await.unwrap(), ActorStatus::Stopped);

    let counts: Vec<u64> = DayEndArchiveStore::new(&db)
        .list(ArchiveKind::PortfolioJournal, SCOPE, 10)
        .await
        .unwrap()
        .iter()
        .map(|m| m.item_count)
        .collect();
    assert_eq!(counts, vec![2, 4], "newest first");
    let (mut c, _tc) = actor(&db, SCOPE, 100);
    assert_eq!(c.rebuild().await.unwrap(), 7);
    assert_eq!(c.journal().transactions().len(), 1);
}

#[tokio::test]
async fn failed_archive_marks_nothing_and_loses_nothing() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    a.rollover_journal(ts(1000)).await.unwrap();
    a.process_fill_logged(&fill(2, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    // Same key as the first archive: refused as a whole.
    let err = a.rollover_journal(ts(1000)).await.unwrap_err();
    assert!(matches!(err, PortfolioError::Archive(_)), "{err:?}");
    let rows = PortfolioEventStore::new(&db)
        .page(SCOPE, 0, 10)
        .await
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.archived).collect::<Vec<_>>(),
        vec![true, false]
    );
    assert_eq!(a.rollover_journal(ts(2000)).await.unwrap(), 1);
}

#[tokio::test]
async fn archive_committed_with_a_lost_reply_is_not_archived_twice() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    let f = fill(1, OrderSide::Buy, 1, "100.00");
    a.process_fill_logged(&f).await.unwrap();
    // The archive of exactly this journal commits, but the actor only sees an error.
    let snapshot = a.journal().to_snapshot();
    let store = PortfolioEventStore::new(&db);
    let last = store.page(SCOPE, 0, 10).await.unwrap()[0].id;
    store
        .archive_journal(SCOPE, ts(1000), snapshot.schema_version, 1, &snapshot, last)
        .await
        .unwrap();
    assert!(a.rollover_journal(ts(1000)).await.is_err());

    assert_eq!(a.rollover_journal(ts(2000)).await.unwrap(), 0);
    let archives = DayEndArchiveStore::new(&db)
        .list(ArchiveKind::PortfolioJournal, SCOPE, 10)
        .await
        .unwrap();
    assert_eq!(archives.len(), 1);
    assert!(matches!(
        a.process_fill_logged(&f).await.unwrap_err(),
        PortfolioError::DuplicateFill(_)
    ));
}

#[tokio::test]
async fn run_after_rebuild_does_not_read_the_log_again() {
    let db = db().await;
    let (mut a, tx) = actor(&db, SCOPE, 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 1, "100.00"))
        .await
        .unwrap();
    a.rebuild().await.unwrap();
    // A second read of the log would now fail.
    let Database::Sqlite(pool) = &db else {
        panic!("sqlite expected");
    };
    sqlx::query("DROP TABLE portfolio_events")
        .execute(pool)
        .await
        .unwrap();
    let task = tokio::spawn(a.run());
    let (reply_to, rx) = oneshot::channel();
    tx.send(PortfolioMsg::GetSnapshot { reply_to })
        .await
        .unwrap();
    let snap = tokio::time::timeout(std::time::Duration::from_secs(5), rx)
        .await
        .expect("snapshot reply")
        .unwrap();
    drop(snap);
    tx.send(PortfolioMsg::Shutdown).await.unwrap();
    assert_eq!(task.await.unwrap(), ActorStatus::Stopped);
}

#[tokio::test]
async fn a_split_applies_once_across_set_replay_and_rollover() {
    let db = db().await;
    let (mut a, _ta) = actor(&db, SCOPE, 100);
    a.process_fill_logged(&fill(1, OrderSide::Buy, 10, "100.00"))
        .await
        .unwrap();
    // No clock: a fill two days later makes the ex-date of the 16th "today".
    let mut later = fill_for(2, "TCS", OrderSide::Buy, 1, "10.00");
    later.timestamp = ts(200_000);
    a.process_fill_logged(&later).await.unwrap();
    a.apply_corporate_actions(vec![CorporateAction::Split {
        instrument: InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        ratio_numerator: 2,
        ratio_denominator: 1,
        ex_date: NaiveDate::from_ymd_opt(2027, 1, 16).unwrap(),
    }])
    .await
    .unwrap();
    a.apply_actions_to_lots_now();

    // Replay the log into a rebuilt actor: the lots hold the split once.
    let (mut b, _tb) = actor(&db, SCOPE, 100);
    b.rebuild().await.unwrap();
    b.apply_actions_to_lots_now();
    let mut probe = fill_for(3, "TCS", OrderSide::Buy, 1, "10.00");
    probe.timestamp = ts(200_001);
    let update = b.process_fill_logged(&probe).await.unwrap();
    let reliance = update.positions["default"]
        .iter()
        .find(|p| p.instrument == InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap())
        .unwrap();
    assert_eq!(reliance.quantity.value(), Decimal::from(20));
}
