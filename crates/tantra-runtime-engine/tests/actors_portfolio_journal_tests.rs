//! Gap 0058(d): the portfolio actor journals every fill into a bounded double-entry
//! ledger and rolls it over into the day-end archive.

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use std::str::FromStr;
use tantra_core::uuid::Uuid;
use tantra_core::{Exchange, FillReport, InstrumentId, Money, OrderSide, Price, Quantity};
use tantra_ledger::journal::{AccountCode, LedgerSnapshot, ProductType};
use tantra_runtime_engine::actors::PortfolioActor;
use tantra_runtime_engine::actors::messages::{PortfolioError, PortfolioMsg};
use tantra_runtime_persistence::{ArchiveKind, Database, DayEndArchiveStore, migrate};
use tokio::sync::{mpsc, oneshot};

fn d(s: &str) -> Decimal {
    Decimal::from_str(s).unwrap()
}

fn actor() -> PortfolioActor {
    let (_tx, rx) = mpsc::channel(1);
    PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx)
}

fn ts(n: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_800_000_000 + n, 0).unwrap()
}

fn sym(name: &str) -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, name).unwrap()
}

fn fill_for(
    fill_id: &str,
    order: u128,
    name: &str,
    side: OrderSide,
    qty: u64,
    px: &str,
) -> FillReport {
    FillReport::new(
        fill_id.to_string(),
        "B1",
        Uuid::from_u128(order),
        sym(name),
        side,
        Price::from_rupees(px).unwrap(),
        Quantity::from_u64(qty),
        "ALGO-1",
        ts(order as i64),
        "default",
    )
}

fn fill(n: u128, side: OrderSide, qty: u64, px: &str) -> FillReport {
    fill_for(&format!("F{n}"), n, "RELIANCE", side, qty, px)
}

fn cash() -> AccountCode {
    AccountCode::new(AccountCode::CASH_AT_BROKER)
}
fn holdings() -> AccountCode {
    AccountCode::holdings_for(ProductType::Delivery)
}
fn income() -> AccountCode {
    AccountCode::new(AccountCode::INCOME_REALIZED_PNL)
}

async fn store() -> DayEndArchiveStore {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    DayEndArchiveStore::new(&db)
}

#[test]
fn buy_then_partial_sell_at_profit() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    a.process_fill(&fill(2, OrderSide::Sell, 4, "120.00"))
        .unwrap();
    let j = a.journal();
    assert_eq!(j.net_debit_balance(&cash()), d("-520"));
    assert_eq!(j.net_debit_balance(&holdings()), d("600"));
    assert_eq!(j.net_debit_balance(&income()), d("-80"));
    assert!(j.verify_double_entry_balance());
}

#[test]
fn sell_at_a_loss() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    a.process_fill(&fill(2, OrderSide::Sell, 10, "90.00"))
        .unwrap();
    let j = a.journal();
    assert_eq!(j.net_debit_balance(&cash()), d("-100"));
    assert_eq!(j.net_debit_balance(&holdings()), d("0"));
    assert_eq!(j.net_debit_balance(&income()), d("100"));
    assert!(j.verify_double_entry_balance());
}

#[test]
fn short_open_then_cover() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Sell, 10, "100.00"))
        .unwrap();
    a.process_fill(&fill(2, OrderSide::Buy, 10, "90.00"))
        .unwrap();
    let j = a.journal();
    assert_eq!(j.net_debit_balance(&holdings()), d("0"));
    assert_eq!(j.net_debit_balance(&income()), d("-100"));
    assert!(j.verify_double_entry_balance());
}

#[test]
fn flip_long_to_short() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    a.process_fill(&fill(2, OrderSide::Sell, 15, "120.00"))
        .unwrap();
    let j = a.journal();
    assert_eq!(j.net_debit_balance(&holdings()), d("-600"));
    assert_eq!(j.net_debit_balance(&income()), d("-200"));
    assert!(j.verify_double_entry_balance());
}

#[test]
fn replayed_fill_is_refused_and_changes_nothing() {
    let mut a = actor();
    let f = fill(1, OrderSide::Buy, 10, "100.00");
    a.process_fill(&f).unwrap();
    let err = a.process_fill(&f).unwrap_err();
    assert!(matches!(err, PortfolioError::DuplicateFill(_)), "{err:?}");
    assert_eq!(a.journal().transactions().len(), 1);
    assert_eq!(a.fills_retained(), 1);
    let again = a
        .process_fill(&fill(2, OrderSide::Sell, 10, "100.00"))
        .unwrap();
    // Position was exactly 10 long (the replay did not double it): selling 10 flattens it.
    assert!(again.realized_pnl.amount().is_zero());
    assert!(
        again.positions["default"]
            .iter()
            .all(|p| p.quantity.value().is_zero())
    );
}

#[test]
fn same_fill_id_under_another_order_is_accepted() {
    let mut a = actor();
    a.process_fill(&fill_for("F1", 1, "RELIANCE", OrderSide::Buy, 1, "100.00"))
        .unwrap();
    a.process_fill(&fill_for("F1", 2, "RELIANCE", OrderSide::Buy, 1, "100.00"))
        .unwrap();
    assert_eq!(a.journal().transactions().len(), 2);
}

#[test]
fn full_journal_without_archive_refuses_and_keeps_positions() {
    let (_tx, rx) = mpsc::channel(1);
    let mut a =
        PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx).with_journal_capacity(1);
    a.process_fill(&fill(1, OrderSide::Buy, 1, "100.00"))
        .unwrap();
    let err = a
        .process_fill(&fill(2, OrderSide::Buy, 1, "100.00"))
        .unwrap_err();
    assert!(
        matches!(err, PortfolioError::JournalFull { limit: 1 }),
        "{err:?}"
    );
    assert_eq!(a.fills_retained(), 1);
    // A replay is reported as such even when the journal is full.
    let replay = a
        .process_fill(&fill(1, OrderSide::Buy, 1, "100.00"))
        .unwrap_err();
    assert!(
        matches!(replay, PortfolioError::DuplicateFill(_)),
        "{replay:?}"
    );
}

#[test]
fn non_terminating_average_price_still_balances() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 1, "100.00"))
        .unwrap();
    a.process_fill(&fill(2, OrderSide::Buy, 2, "100.01"))
        .unwrap();
    a.process_fill(&fill(3, OrderSide::Sell, 1, "101.00"))
        .unwrap();
    assert!(a.journal().verify_double_entry_balance());
}

struct Lcg(u64);
impl Lcg {
    fn next(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6364136223846793005)
            .wrapping_add(1442695040888963407);
        self.0 >> 33
    }
}

#[test]
fn random_sequences_keep_holdings_equal_to_positions() {
    for seed in 0..40u64 {
        let mut rng = Lcg(seed + 1);
        let mut a = actor();
        for n in 0..40u128 {
            let name = if rng.next() % 2 == 0 {
                "RELIANCE"
            } else {
                "TCS"
            };
            let side = if rng.next() % 2 == 0 {
                OrderSide::Buy
            } else {
                OrderSide::Sell
            };
            let qty = rng.next() % 20 + 1;
            let px = format!("{}.{:02}", rng.next() % 200 + 1, rng.next() % 100);
            a.process_fill(&fill_for(&format!("F{n}"), n + 1, name, side, qty, &px))
                .unwrap();
            let j = a.journal();
            assert!(j.verify_double_entry_balance());
            let upd = a
                .process_fill(&fill_for(
                    "PROBE",
                    10_000 + n,
                    "ZZZ",
                    OrderSide::Buy,
                    1,
                    "1.00",
                ))
                .unwrap();
            let sum: Decimal = upd.positions["default"]
                .iter()
                .map(|p| {
                    let signed = match p.side {
                        tantra_ledger::portfolio::PositionSide::Long => p.quantity.value(),
                        tantra_ledger::portfolio::PositionSide::Short => -p.quantity.value(),
                    };
                    signed * p.entry_price.value()
                })
                .sum();
            let diff = (a.journal().net_debit_balance(&holdings()) - sum).abs();
            assert!(diff <= d("0.000001"), "seed {seed} n {n} diff {diff}");
            // undo the probe so the next iteration compares like with like
            a.process_fill(&fill_for(
                "PROBE2",
                20_000 + n,
                "ZZZ",
                OrderSide::Sell,
                1,
                "1.00",
            ))
            .unwrap();
        }
    }
}

#[tokio::test]
async fn rollover_archives_and_keeps_state() {
    let st = store().await;
    let (_tx, rx) = mpsc::channel(1);
    let mut a = PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx)
        .with_journal_archive(st.clone(), "acct");
    let f = fill(1, OrderSide::Buy, 10, "100.00");
    a.process_fill(&f).unwrap();
    a.process_fill(&fill(2, OrderSide::Sell, 4, "120.00"))
        .unwrap();
    let before = a.journal().to_snapshot();
    let as_of = ts(1000);
    assert_eq!(a.rollover_journal(as_of).await.unwrap(), 2);
    assert!(a.journal().transactions().is_empty());
    assert_eq!(a.fills_retained(), 2);
    let err = a.process_fill(&f).unwrap_err();
    assert!(matches!(err, PortfolioError::DuplicateFill(_)), "{err:?}");
    let loaded: LedgerSnapshot = st
        .load(ArchiveKind::PortfolioJournal, "acct", as_of)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(loaded, before);
    // empty journal: no write, Ok(0)
    assert_eq!(a.rollover_journal(ts(2000)).await.unwrap(), 0);
}

#[test]
fn position_closed_at_zero_price_books_the_whole_basis_as_loss() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    let upd = a
        .process_fill(&fill(2, OrderSide::Sell, 10, "0"))
        .expect("a worthless expiry is a real fill");
    assert_eq!(upd.realized_pnl.amount(), d("-1000"));
    let j = a.journal();
    assert_eq!(j.net_debit_balance(&cash()), d("-1000"));
    assert_eq!(j.net_debit_balance(&holdings()), d("0"));
    assert_eq!(j.net_debit_balance(&income()), d("1000"));
}

#[test]
fn opening_fill_at_zero_price_is_refused_without_a_position() {
    let mut a = actor();
    let err = a
        .process_fill(&fill(1, OrderSide::Buy, 10, "0"))
        .unwrap_err();
    assert!(matches!(err, PortfolioError::LedgerError(_)), "{err:?}");
    assert_eq!(a.fills_retained(), 0);
    assert!(a.journal().transactions().is_empty());
}

#[tokio::test]
async fn replay_is_refused_after_several_rollovers() {
    let (_tx, rx) = mpsc::channel(1);
    let mut a = PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx)
        .with_journal_archive(store().await, "acct");
    let first = fill(1, OrderSide::Buy, 1, "100.00");
    a.process_fill(&first).unwrap();
    for n in 2..=4u128 {
        a.rollover_journal(ts(1000 * n as i64)).await.unwrap();
        a.process_fill(&fill(n, OrderSide::Buy, 1, "100.00"))
            .unwrap();
    }
    let err = a.process_fill(&first).unwrap_err();
    assert!(matches!(err, PortfolioError::DuplicateFill(_)), "{err:?}");
    assert_eq!(a.fills_retained(), 4);
}

#[tokio::test]
async fn rollover_without_store_is_unavailable_and_keeps_journal() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 1, "100.00"))
        .unwrap();
    let err = a.rollover_journal(ts(1000)).await.unwrap_err();
    assert!(matches!(err, PortfolioError::ArchiveUnavailable), "{err:?}");
    assert_eq!(a.journal().transactions().len(), 1);
}

#[tokio::test]
async fn failing_save_keeps_the_journal() {
    let st = store().await;
    let (_tx, rx) = mpsc::channel(1);
    let mut a = PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx)
        .with_journal_archive(st, "acct");
    a.process_fill(&fill(1, OrderSide::Buy, 1, "100.00"))
        .unwrap();
    a.rollover_journal(ts(1000)).await.unwrap();
    a.process_fill(&fill(2, OrderSide::Buy, 1, "100.00"))
        .unwrap();
    let err = a.rollover_journal(ts(1000)).await.unwrap_err();
    assert!(matches!(err, PortfolioError::Archive(_)), "{err:?}");
    assert_eq!(a.journal().transactions().len(), 1);
}

#[tokio::test]
async fn running_actor_rolls_over_at_capacity() {
    let st = store().await;
    let (tx, rx) = mpsc::channel(8);
    let a = PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx)
        .with_journal_capacity(2)
        .with_journal_archive(st.clone(), "acct");
    let task = tokio::spawn(a.run());
    for n in 1..=3u128 {
        let (reply_to, r) = oneshot::channel();
        tx.send(PortfolioMsg::ProcessFill {
            fill: Box::new(fill(n, OrderSide::Buy, 1, "100.00")),
            reply_to,
        })
        .await
        .unwrap();
        r.await.unwrap().unwrap();
    }
    tx.send(PortfolioMsg::Shutdown).await.unwrap();
    task.await.unwrap();
    let list = st
        .list(ArchiveKind::PortfolioJournal, "acct", 10)
        .await
        .unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(list[0].item_count, 2);
}
