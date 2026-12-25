//! Closed paper trades reach the trade journal (plan 0016 D).

use std::path::Path;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use rust_decimal_macros::dec;
use tantra_core::{
    AccountId, Exchange, FillReport, InstrumentId, Money, OrderSide, Price, Quantity,
};
use tantra_ledger::performance::model::{
    ClosedTrade, JournalAccount, JournalAccountId, JournalNote, TradeAnnotation,
};
use tantra_runtime_api::{ClosedLotSink, SharedLedger};
use tantra_runtime_persistence::{
    AnnotationPatch, Database, SqlxTradeJournalStore, TradeJournalError, TradeJournalRepository,
    migrate,
};
use tantra_runtime_server::trade_journal_writer::{TradeJournalWriter, WriterConfig};
use tantra_runtime_server::{DEFAULT_USER_ID, ServeConfig, prepare_server_with_database};

const LONG: Duration = Duration::from_secs(20);

fn at(h: u32, m: u32) -> DateTime<Utc> {
    Utc.with_ymd_and_hms(2026, 3, 10, h, m, 0).unwrap()
}

/// Paper fill ids restart with the process, so tests reuse `F000001` and `F000002` on purpose.
fn fill(id: &str, account: &str, side: OrderSide, qty: i64, when: DateTime<Utc>) -> FillReport {
    let price = match side {
        OrderSide::Buy => dec!(100),
        OrderSide::Sell => dec!(110),
    };
    let mut fill = FillReport::new(
        id,
        id,
        uuid::Uuid::new_v4(),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        side,
        Price::try_new(price).unwrap(),
        Quantity::try_new(Decimal::from(qty)).unwrap(),
        "rest-api",
        when,
        account,
    );
    fill.fee = Money::inr(dec!(2));
    fill
}

/// Buys and sells 10 shares: one closed trade with a gross profit of 100 and fees of 4.
fn round_trip(ledger: &SharedLedger, account: &str) {
    ledger.record_fill(&fill("F000001", account, OrderSide::Buy, 10, at(5, 0)));
    ledger.record_fill(&fill("F000002", account, OrderSide::Sell, 10, at(6, 0)));
}

/// What the scripted repository answers to each save, in order; `Ok` once the script is used up.
#[derive(Clone, Copy)]
enum Answer {
    Unreachable,
    Refused,
    Corrupt,
}

#[derive(Default)]
struct Scripted {
    script: Mutex<Vec<Answer>>,
    attempts: AtomicU32,
    saved: Mutex<Vec<(String, ClosedTrade)>>,
    /// Saves wait here while the test holds it.
    gate: tokio::sync::Mutex<()>,
}

impl Scripted {
    fn new(mut script: Vec<Answer>) -> Arc<Self> {
        script.reverse();
        Arc::new(Self {
            script: Mutex::new(script),
            ..Self::default()
        })
    }
    fn quantities(&self) -> Vec<Decimal> {
        let saved = self.saved.lock().unwrap();
        saved.iter().map(|(_, t)| t.quantity.value()).collect()
    }
}

#[async_trait]
impl TradeJournalRepository for Scripted {
    async fn record_closed_trade(
        &self,
        owner: &str,
        trade: &ClosedTrade,
    ) -> Result<bool, TradeJournalError> {
        let _gate = self.gate.lock().await;
        self.attempts.fetch_add(1, Ordering::SeqCst);
        match self.script.lock().unwrap().pop() {
            Some(Answer::Unreachable) => Err(sqlx::Error::PoolTimedOut.into()),
            Some(Answer::Refused) => Err(sqlx::Error::RowNotFound.into()),
            Some(Answer::Corrupt) => Err(TradeJournalError::Corrupt("scripted".into())),
            None => {
                let mut saved = self.saved.lock().unwrap();
                saved.push((owner.to_owned(), trade.clone()));
                Ok(true)
            }
        }
    }
    async fn accounts(&self, _: &str) -> Result<Vec<JournalAccount>, TradeJournalError> {
        unimplemented!()
    }
    async fn create_account(&self, _: &str, _: &JournalAccount) -> Result<(), TradeJournalError> {
        unimplemented!()
    }
    async fn closed_trades(
        &self,
        _: &str,
        _: Option<NaiveDate>,
        _: Option<NaiveDate>,
    ) -> Result<Vec<ClosedTrade>, TradeJournalError> {
        unimplemented!()
    }
    async fn annotate(
        &self,
        _: &str,
        _: &str,
        _: AnnotationPatch,
    ) -> Result<TradeAnnotation, TradeJournalError> {
        unimplemented!()
    }
    async fn notes(
        &self,
        _: &str,
        _: &JournalAccountId,
    ) -> Result<Vec<JournalNote>, TradeJournalError> {
        unimplemented!()
    }
    async fn set_note(&self, _: &str, _: &JournalNote) -> Result<(), TradeJournalError> {
        unimplemented!()
    }
}

/// A ledger reporting to a new writer over `repo`.
fn wired(repo: &Arc<Scripted>, capacity: usize) -> (SharedLedger, Arc<TradeJournalWriter>) {
    let writer = TradeJournalWriter::spawn_with(
        repo.clone(),
        WriterConfig {
            capacity,
            first_retry: Duration::from_millis(1),
            max_retry: Duration::from_millis(2),
        },
    );
    let ledger = SharedLedger::new().with_closed_lot_sink(writer.clone());
    (ledger, writer)
}

#[tokio::test]
async fn a_closed_lot_becomes_a_trade_of_the_account_owner() {
    let repo = Scripted::new(vec![]);
    let (ledger, writer) = wired(&repo, 100);
    round_trip(&ledger, "rest-api:alice");
    round_trip(&ledger, "rest-api");
    // Not a paper account of the order routes.
    round_trip(&ledger, "zerodha-1");
    assert_eq!(writer.shutdown(LONG).await, 0);

    let saved = repo.saved.lock().unwrap();
    let owners: Vec<&str> = saved.iter().map(|(o, _)| o.as_str()).collect();
    assert_eq!(owners, ["alice", DEFAULT_USER_ID]);
    let trade = &saved[0].1;
    assert_eq!(trade.realized_pnl, Money::inr(dec!(100)));
    assert_eq!(trade.fees, Money::inr(dec!(4)));
    assert_eq!(trade.net_pnl(), Money::inr(dec!(96)));
    assert_eq!(trade.duration_ms, Some(3_600_000));
    assert_eq!(trade.exit_date, at(6, 0).date_naive());
    assert_eq!(
        trade.account_id,
        Some(JournalAccountId::new("rest-api:alice"))
    );
    assert_eq!(
        saved[1].1.account_id,
        Some(JournalAccountId::new("rest-api"))
    );
}

#[tokio::test]
async fn a_covered_short_becomes_a_short_trade() {
    let repo = Scripted::new(vec![]);
    let (ledger, writer) = wired(&repo, 100);
    let acct = "rest-api:alice";
    ledger.record_fill(&fill("F000001", acct, OrderSide::Sell, 10, at(5, 0)));
    ledger.record_fill(&fill("F000002", acct, OrderSide::Buy, 10, at(6, 0)));
    assert_eq!(writer.shutdown(LONG).await, 0);

    let saved = repo.saved.lock().unwrap();
    assert_eq!(saved.len(), 1);
    let trade = &saved[0].1;
    assert_eq!(trade.side, tantra_core::PositionSide::Short);
    // Sold at 110, covered at 100.
    assert_eq!(trade.realized_pnl, Money::inr(dec!(100)));
}

#[tokio::test]
async fn partial_closes_are_separate_trades_in_closing_order() {
    let repo = Scripted::new(vec![]);
    let (ledger, writer) = wired(&repo, 100);
    ledger.record_fill(&fill("F000001", "rest-api", OrderSide::Buy, 10, at(5, 0)));
    // The same instant for two of them: the sequence keeps the order.
    for (i, (qty, minute)) in [(1, 1), (2, 1), (3, 2)].into_iter().enumerate() {
        let id = format!("S{i}");
        ledger.record_fill(&fill(&id, "rest-api", OrderSide::Sell, qty, at(6, minute)));
    }
    writer.shutdown(LONG).await;
    let saved = repo.saved.lock().unwrap();
    let ids: Vec<&String> = saved.iter().map(|(_, t)| &t.trade_id).collect();
    assert_eq!(ids.len(), 3);
    assert!(ids.windows(2).all(|w| w[0] < w[1]), "{ids:?}");
}

#[tokio::test]
async fn the_exit_date_is_the_ist_date() {
    let repo = Scripted::new(vec![]);
    let (ledger, writer) = wired(&repo, 100);
    ledger.record_fill(&fill("F000001", "rest-api", OrderSide::Buy, 1, at(5, 0)));
    // 18:30 UTC is midnight in India.
    ledger.record_fill(&fill("F000002", "rest-api", OrderSide::Sell, 1, at(18, 30)));
    writer.shutdown(LONG).await;
    let exit = repo.saved.lock().unwrap()[0].1.exit_date;
    assert_eq!(exit, NaiveDate::from_ymd_opt(2026, 3, 11).unwrap());
}

/// Sells 1, 2, 3 ... shares out of one large lot.
fn close_parts(ledger: &SharedLedger, parts: i64) {
    ledger.record_fill(&fill("F000001", "rest-api", OrderSide::Buy, 1000, at(5, 0)));
    for qty in 1..=parts {
        let id = format!("S{qty}");
        ledger.record_fill(&fill(&id, "rest-api", OrderSide::Sell, qty, at(6, 0)));
    }
}

#[tokio::test]
async fn an_unreachable_database_is_retried_until_it_returns() {
    // Far more failures than a refused write is allowed.
    let repo = Scripted::new(vec![Answer::Unreachable; 40]);
    let (ledger, writer) = wired(&repo, 100);
    close_parts(&ledger, 3);
    assert_eq!(writer.shutdown(LONG).await, 0);
    assert_eq!(repo.quantities(), [dec!(1), dec!(2), dec!(3)]);
    assert_eq!(writer.lost(), 0);
}

#[tokio::test]
async fn a_refused_trade_is_given_up_and_the_next_one_saved() {
    let repo = Scripted::new(vec![Answer::Refused; 10]);
    let (ledger, writer) = wired(&repo, 100);
    close_parts(&ledger, 2);
    assert_eq!(writer.shutdown(LONG).await, 0);
    assert_eq!(repo.quantities(), [dec!(2)]);
    assert_eq!(writer.lost(), 1);
    assert_eq!(repo.attempts.load(Ordering::SeqCst), 11);
}

#[tokio::test]
async fn an_error_that_cannot_heal_is_not_retried() {
    let repo = Scripted::new(vec![Answer::Corrupt]);
    let (ledger, writer) = wired(&repo, 100);
    close_parts(&ledger, 2);
    writer.shutdown(LONG).await;
    assert_eq!(repo.quantities(), [dec!(2)]);
    assert_eq!(repo.attempts.load(Ordering::SeqCst), 2);
}

#[tokio::test]
async fn a_full_queue_drops_and_counts_without_blocking() {
    let repo = Scripted::new(vec![]);
    let gate = repo.gate.lock().await;
    let (ledger, writer) = wired(&repo, 2);
    // No await, so the task takes nothing: two are queued, three dropped.
    close_parts(&ledger, 5);
    assert_eq!(writer.lost(), 3);
    drop(gate);
    assert_eq!(writer.shutdown(LONG).await, 0);
    assert_eq!(repo.quantities(), [dec!(1), dec!(2)]);
}

#[tokio::test]
async fn shutdown_reports_what_it_could_not_save_and_refuses_later_trades() {
    let repo = Scripted::new(vec![]);
    let _gate = repo.gate.lock().await;
    let (ledger, writer) = wired(&repo, 100);
    close_parts(&ledger, 3);
    assert_eq!(writer.shutdown(Duration::from_millis(50)).await, 3);
    // Shut down already: nothing left to wait for, and later trades are counted as lost.
    assert_eq!(writer.shutdown(LONG).await, 0);
    let lots = ledger.closed_lots(&AccountId::from("rest-api"));
    writer.lots_closed(&AccountId::from("rest-api"), &lots[..1]);
    assert_eq!(writer.lost(), 1);
}

fn serve_config(dir: &Path) -> ServeConfig {
    std::fs::create_dir_all(dir.join("catalog")).unwrap();
    let mut cfg = ServeConfig::new(dir);
    cfg.addr = "127.0.0.1:0".parse().unwrap();
    cfg.runs.journals_dir = dir.join("_journals");
    cfg.runs.profiles_dir = dir.join("_profiles");
    cfg.runs.portfolios_dir = dir.join("_portfolios");
    cfg.runs.dossiers_dir = dir.join("_dossiers");
    cfg
}

/// The server wires it all up, and a restart (fill ids start over) keeps the earlier trades.
#[tokio::test(flavor = "multi_thread")]
async fn trades_survive_a_restart_and_repeated_fill_ids() {
    let dir = tempfile::tempdir().unwrap();
    let url = format!("sqlite://{}", dir.path().join("t.db").display());
    for run in 1..=2 {
        let db = Database::connect(&url).await.unwrap();
        let prepared = prepare_server_with_database(&serve_config(dir.path()), Some(db))
            .await
            .unwrap();
        let (_router, state) = prepared.into_router();
        round_trip(&state.shared_ledger, "rest-api");
        let writer = state
            .trade_journal_writer
            .as_ref()
            .expect("writer attached");
        assert_eq!(writer.shutdown(LONG).await, 0);
        let journal = state.journal.as_ref().expect("journal enabled");
        let trades = journal.closed_trades(DEFAULT_USER_ID, None, None).await;
        assert_eq!(trades.unwrap().len(), run);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn without_a_database_the_journal_stays_off() {
    let dir = tempfile::tempdir().unwrap();
    let prepared = prepare_server_with_database(&serve_config(dir.path()), None)
        .await
        .unwrap();
    let (_router, state) = prepared.into_router();
    assert!(state.journal.is_none() && state.trade_journal_writer.is_none());
}

#[tokio::test]
async fn the_sql_store_accepts_what_the_writer_sends() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    let store = Arc::new(SqlxTradeJournalStore::new(&db));
    let writer = TradeJournalWriter::spawn(store.clone());
    let ledger = SharedLedger::new().with_closed_lot_sink(writer.clone());
    round_trip(&ledger, "rest-api:alice");
    assert_eq!(writer.shutdown(LONG).await, 0);
    let trades = store.closed_trades("alice", None, None).await.unwrap();
    assert_eq!(trades.len(), 1);
    assert_eq!(trades[0].net_pnl(), Money::inr(dec!(96)));
}
