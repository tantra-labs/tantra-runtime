//! Gap 0058(d): the portfolio actor journals every fill into a bounded double-entry
//! ledger and rolls it over into the day-end archive.

use chrono::{DateTime, TimeZone, Utc};
use rust_decimal::Decimal;
use std::str::FromStr;
use tantra_core::uuid::Uuid;
use tantra_core::{
    Currency, Exchange, FeeBreakdown, FillReport, InstrumentId, Money, OrderSide, Price, Product,
    Quantity,
};
use tantra_ledger::journal::{AccountCode, LedgerSnapshot, ProductType};
use tantra_ledger::portfolio::CorporateAction;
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
    assert!(
        matches!(err, PortfolioError::ZeroPriceFill { .. }),
        "{err:?}"
    );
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

/// Net debit balance of an expense account.
fn expense(a: &PortfolioActor, code: &str) -> Decimal {
    a.journal().net_debit_balance(&AccountCode::new(code))
}

fn breakdown() -> FeeBreakdown {
    let inr = |s| Money::inr(d(s));
    FeeBreakdown {
        brokerage: inr("20"),
        stt: inr("1.25"),
        exchange_charges: inr("0.30"),
        gst: inr("3.65"),
        stamp_duty: inr("0.15"),
        sebi_charges: inr("0.01"),
        dp_charges: inr("0"),
    }
}

#[test]
fn itemized_fees_go_to_their_expense_accounts() {
    let mut a = actor();
    let mut buy = fill(1, OrderSide::Buy, 10, "100.00");
    buy.fee = Money::inr(d("25.36"));
    buy.fee_breakdown = Some(breakdown());
    assert_eq!(a.process_fill(&buy).unwrap().fees, Money::inr(d("25.36")));
    // Only the components are given: they are the fee.
    let mut sell = fill(2, OrderSide::Sell, 10, "120.00");
    sell.fee_breakdown = Some(breakdown());
    let update = a.process_fill(&sell).unwrap();
    assert_eq!(update.fees, Money::inr(d("25.36")));
    // Realized PnL stays gross of fees.
    assert_eq!(update.realized_pnl, Money::inr(d("200")));

    let j = a.journal();
    assert_eq!(j.net_debit_balance(&cash()), d("149.28"));
    assert_eq!(j.net_debit_balance(&holdings()), d("0"));
    assert_eq!(j.net_debit_balance(&income()), d("-200"));
    for (code, twice) in [
        (AccountCode::EXPENSES_BROKERAGE, "40"),
        (AccountCode::EXPENSES_TAXES_STT, "2.50"),
        (AccountCode::EXPENSES_EXCHANGE_FEES, "0.60"),
        (AccountCode::EXPENSES_TAXES_GST, "7.30"),
        (AccountCode::EXPENSES_TAXES_STAMP_DUTY, "0.30"),
        (AccountCode::EXPENSES_SEBI_FEES, "0.02"),
        (AccountCode::EXPENSES_FEES_UNITEMIZED, "0"),
    ] {
        assert_eq!(expense(&a, code), d(twice), "{code}");
    }
    assert!(j.verify_double_entry_balance());
    assert_eq!(j.verify_accounting_identity(), Ok(()));
}

#[test]
fn a_fee_without_a_matching_breakdown_is_booked_whole() {
    let mut a = actor();
    let mut buy = fill(1, OrderSide::Buy, 10, "100.00");
    buy.fee = Money::inr(d("30"));
    a.process_fill(&buy).unwrap();
    // Components that do not add up to the fee are not trusted.
    let mut sell = fill(2, OrderSide::Sell, 10, "100.00");
    sell.fee = Money::inr(d("40"));
    sell.fee_breakdown = Some(breakdown());
    a.process_fill(&sell).unwrap();
    assert_eq!(expense(&a, AccountCode::EXPENSES_FEES_UNITEMIZED), d("70"));
    assert_eq!(expense(&a, AccountCode::EXPENSES_BROKERAGE), d("0"));
    assert_eq!(a.journal().net_debit_balance(&cash()), d("-70"));
    assert_eq!(a.journal().verify_accounting_identity(), Ok(()));
}

#[test]
fn a_fill_that_reports_no_fee_books_none() {
    let mut a = actor();
    let update = a
        .process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    assert!(update.fees.amount().is_zero());
    let tx = &a.journal().transactions()[0];
    assert_eq!((tx.debits().len(), tx.credits().len()), (1, 1));
}

#[test]
fn a_fee_larger_than_the_sale_and_a_rebate_still_balance() {
    let mut a = actor();
    let mut sell = fill(1, OrderSide::Sell, 1, "10.00");
    sell.fee = Money::inr(d("20"));
    a.process_fill(&sell).unwrap();
    assert_eq!(a.journal().net_debit_balance(&cash()), d("-10"));
    let mut rebate = fill(2, OrderSide::Buy, 1, "10.00");
    rebate.fee = Money::inr(d("-3"));
    a.process_fill(&rebate).unwrap();
    assert_eq!(a.journal().net_debit_balance(&cash()), d("-17"));
    assert_eq!(expense(&a, AccountCode::EXPENSES_FEES_UNITEMIZED), d("17"));
    assert_eq!(a.journal().verify_accounting_identity(), Ok(()));
}

#[test]
fn a_fee_that_cannot_be_booked_never_refuses_the_fill() {
    let mut a = actor();
    let mut foreign = fill(1, OrderSide::Buy, 10, "100.00");
    foreign.fee = Money::new(d("1"), Currency::Usd);
    // `fees` reports what was journaled: nothing.
    assert!(a.process_fill(&foreign).unwrap().fees.amount().is_zero());
    assert_eq!(a.journal().net_debit_balance(&cash()), d("-1000"));

    // Components in mixed currencies are ignored; the fee itself is still good.
    let mut mixed = fill(2, OrderSide::Buy, 10, "100.00");
    mixed.fee = Money::inr(d("25"));
    mixed.fee_breakdown = Some(FeeBreakdown {
        stt: Money::new(d("1"), Currency::Usd),
        ..breakdown()
    });
    assert_eq!(a.process_fill(&mixed).unwrap().fees, Money::inr(d("25")));
    assert_eq!(expense(&a, AccountCode::EXPENSES_FEES_UNITEMIZED), d("25"));
    assert_eq!(a.journal().verify_accounting_identity(), Ok(()));
}

// ---- core plan 0009: holdings are booked by the fill's product ----

fn product_fill(n: u128, side: OrderSide, qty: u64, px: &str, product: Product) -> FillReport {
    fill(n, side, qty, px).with_product(product)
}

#[test]
fn an_intraday_fill_posts_to_the_intraday_holdings_account() {
    let mut a = actor();
    a.process_fill(&product_fill(
        1,
        OrderSide::Buy,
        10,
        "100.00",
        Product::Intraday,
    ))
    .unwrap();
    let j = a.journal();
    let intraday = AccountCode::new("Assets:Holdings:EquityIntraday");
    assert_eq!(j.net_debit_balance(&intraday), d("1000"));
    assert_eq!(j.net_debit_balance(&holdings()), Decimal::ZERO);
}

#[test]
fn a_normal_fill_posts_to_the_carryforward_holdings_account() {
    let mut a = actor();
    a.process_fill(&product_fill(
        1,
        OrderSide::Buy,
        10,
        "100.00",
        Product::Normal,
    ))
    .unwrap();
    let carry = AccountCode::new("Assets:Holdings:Carryforward");
    assert_eq!(a.journal().net_debit_balance(&carry), d("1000"));
    assert_eq!(a.journal().net_debit_balance(&holdings()), Decimal::ZERO);
}

#[test]
fn open_and_close_in_one_product_nets_its_account_to_zero() {
    for (product, code) in [
        (Product::Intraday, "Assets:Holdings:EquityIntraday"),
        (Product::Normal, "Assets:Holdings:Carryforward"),
        (Product::Delivery, "Assets:Holdings:EquityDelivery"),
    ] {
        let mut a = actor();
        a.process_fill(&product_fill(1, OrderSide::Buy, 10, "100.00", product))
            .unwrap();
        a.process_fill(&product_fill(2, OrderSide::Sell, 10, "120.00", product))
            .unwrap();
        let j = a.journal();
        assert_eq!(j.net_debit_balance(&AccountCode::new(code)), Decimal::ZERO);
        assert!(j.verify_double_entry_balance());
    }
}

// ---- gap 0058: corporate actions apply to the lots once ----

fn quantity_of(
    update: &tantra_runtime_engine::actors::messages::PortfolioUpdate,
    name: &str,
) -> Decimal {
    update
        .positions
        .get("default")
        .and_then(|ps| ps.iter().find(|p| p.instrument == sym(name)))
        .map_or(Decimal::ZERO, |p| p.quantity.value())
}

fn ex_date() -> chrono::NaiveDate {
    chrono::NaiveDate::from_ymd_opt(2027, 1, 16).unwrap()
}

/// A fill two days after the lot was opened: the actor (no clock) takes this fill's date as
/// "today", so an ex-date of the 16th has arrived.
fn later_fill(n: u128) -> FillReport {
    let mut f = fill_for(&format!("L{n}"), n, "TCS", OrderSide::Buy, 1, "10.00");
    f.timestamp = ts(200_000 + n as i64);
    f
}

#[tokio::test]
async fn a_split_applies_to_the_lots_exactly_once() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    a.process_fill(&later_fill(2)).unwrap();
    let split = vec![CorporateAction::Split {
        instrument: sym("RELIANCE"),
        ratio_numerator: 2,
        ratio_denominator: 1,
        ex_date: ex_date(),
    }];
    a.apply_corporate_actions(split.clone()).await.unwrap();
    // Set again and run the rollover hook again: each is a no-op for an applied action.
    a.apply_corporate_actions(split).await.unwrap();
    a.apply_actions_to_lots_now();
    let update = a.process_fill(&later_fill(3)).unwrap();
    assert_eq!(quantity_of(&update, "RELIANCE"), d("20"));
}

#[tokio::test]
async fn a_demerger_applies_to_the_lots_exactly_once() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    a.process_fill(&later_fill(2)).unwrap();
    let demerger = vec![CorporateAction::Demerger {
        instrument: sym("RELIANCE"),
        new_instrument: sym("JIOFIN"),
        allocation_numerator: 1,
        allocation_denominator: 1,
        cost_basis_allocation_pct: d("20"),
        ex_date: ex_date(),
    }];
    a.apply_corporate_actions(demerger.clone()).await.unwrap();
    a.apply_corporate_actions(demerger).await.unwrap();
    a.apply_actions_to_lots_now();
    let update = a.process_fill(&later_fill(3)).unwrap();
    assert_eq!(quantity_of(&update, "RELIANCE"), d("10"));
    assert_eq!(quantity_of(&update, "JIOFIN"), d("10"));
}

#[tokio::test]
async fn a_dividend_posts_once_to_cash_and_income() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    let before = a.process_fill(&later_fill(2)).unwrap().cash;
    let dividend = vec![CorporateAction::Dividend {
        instrument: sym("RELIANCE"),
        amount_per_share: Money::inr(d("3")),
        ex_date: ex_date(),
        record_date: ex_date(),
        payment_date: ex_date(),
    }];
    a.apply_corporate_actions(dividend.clone()).await.unwrap();
    a.apply_corporate_actions(dividend).await.unwrap();
    a.apply_actions_to_lots_now();
    let after = a.process_fill(&later_fill(3)).unwrap().cash;
    // 10 shares x 3, once (the account cash moves only by dividends here).
    assert_eq!(after.amount() - before.amount(), d("30"));
    let j = a.journal();
    let income = AccountCode::new(AccountCode::INCOME_DIVIDENDS);
    assert_eq!(j.net_debit_balance(&income), d("-30"));
    assert!(j.verify_double_entry_balance());
    let dividends = j
        .transactions()
        .iter()
        .filter(|t| t.id().starts_with("ca:"))
        .count();
    assert_eq!(dividends, 1);
}

#[test]
fn a_journaled_fill_carries_the_actor_base_currency() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    let txs = a.journal().transactions();
    assert_eq!(txs.len(), 1);
    assert_eq!(txs[0].currency(), tantra_core::Currency::Inr);
    assert_eq!(a.journal().currency(), tantra_core::Currency::Inr);
}

#[tokio::test]
async fn a_dividend_in_another_currency_is_refused_before_anything_changes() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    let before = a.process_fill(&later_fill(2)).unwrap().cash;
    let usd = vec![CorporateAction::Dividend {
        instrument: sym("RELIANCE"),
        amount_per_share: Money::new(d("3"), tantra_core::Currency::Usd),
        ex_date: ex_date(),
        record_date: ex_date(),
        payment_date: ex_date(),
    }];
    assert!(a.apply_corporate_actions(usd).await.is_err());
    a.apply_actions_to_lots_now();
    let after = a.process_fill(&later_fill(3)).unwrap().cash;
    assert_eq!(after, before);
    assert!(
        a.journal()
            .transactions()
            .iter()
            .all(|t| !t.id().starts_with("ca:"))
    );
    // The same dividend in INR still applies afterwards: nothing was marked applied.
    let inr = vec![CorporateAction::Dividend {
        instrument: sym("RELIANCE"),
        amount_per_share: Money::inr(d("3")),
        ex_date: ex_date(),
        record_date: ex_date(),
        payment_date: ex_date(),
    }];
    a.apply_corporate_actions(inr).await.unwrap();
    a.apply_actions_to_lots_now();
    let paid = a.process_fill(&later_fill(4)).unwrap().cash;
    assert_eq!(paid.amount() - before.amount(), d("30"));
}

#[test]
fn each_opened_lot_records_its_product_and_threshold() {
    let mut a = actor();
    let delivery = fill(1, OrderSide::Buy, 10, "100.00");
    let intraday = fill_for("F2", 2, "TCS", OrderSide::Buy, 5, "10.00")
        .with_product(tantra_core::Product::Intraday);
    a.process_fill(&delivery).unwrap();
    a.process_fill(&intraday).unwrap();
    let lot =
        |f: &FillReport| tantra_core::LotId::from(format!("{}:{}", f.client_order_id, f.fill_id));

    let d = a.lot_classification("default", &lot(&delivery)).unwrap();
    assert_eq!(d.product, tantra_core::Product::Delivery);
    assert_eq!(d.holding_threshold_days, Some(365));
    let i = a.lot_classification("default", &lot(&intraday)).unwrap();
    assert_eq!(i.product, tantra_core::Product::Intraday);
    assert_eq!(i.holding_threshold_days, None);

    // Selling the whole intraday lot drops the lot and its classification.
    a.process_fill(
        &fill_for("F3", 3, "TCS", OrderSide::Sell, 5, "11.00")
            .with_product(tantra_core::Product::Intraday),
    )
    .unwrap();
    assert!(a.lot_classification("default", &lot(&intraday)).is_none());
    assert!(a.lot_classification("default", &lot(&delivery)).is_some());
}

fn lot_id_of(f: &FillReport) -> tantra_core::LotId {
    tantra_core::LotId::from(format!("{}:{}", f.client_order_id, f.fill_id))
}

fn ist_date(t: DateTime<Utc>) -> chrono::NaiveDate {
    t.with_timezone(&chrono::FixedOffset::east_opt(19_800).unwrap())
        .date_naive()
}

#[test]
fn an_intraday_sell_leaves_the_delivery_lot_untouched() {
    let mut a = actor();
    let delivery = fill(1, OrderSide::Buy, 10, "100.00");
    a.process_fill(&delivery).unwrap();
    let sell = product_fill(2, OrderSide::Sell, 4, "101.00", Product::Intraday);
    a.process_fill(&sell).unwrap();

    let dl = a
        .lot_classification("default", &lot_id_of(&delivery))
        .unwrap();
    assert_eq!(dl.product, Product::Delivery);
    let il = a.lot_classification("default", &lot_id_of(&sell)).unwrap();
    assert_eq!(il.product, Product::Intraday);

    let cover = product_fill(3, OrderSide::Buy, 4, "100.50", Product::Intraday);
    a.process_fill(&cover).unwrap();
    assert!(a.lot_classification("default", &lot_id_of(&sell)).is_none());
    assert!(
        a.lot_classification("default", &lot_id_of(&delivery))
            .is_some()
    );
}

#[test]
fn tax_summary_uses_each_lots_classification() {
    let mut a = actor();
    let buy = fill(1, OrderSide::Buy, 10, "100.00");
    let mut sell = fill(2, OrderSide::Sell, 10, "150.00");
    sell.timestamp = ts(400 * 86_400);
    a.process_fill(&buy).unwrap();
    a.process_fill(&sell).unwrap();
    let ib = fill_for("T1", 3, "TCS", OrderSide::Buy, 5, "10.00").with_product(Product::Intraday);
    let is = fill_for("T2", 4, "TCS", OrderSide::Sell, 5, "12.00").with_product(Product::Intraday);
    a.process_fill(&ib).unwrap();
    a.process_fill(&is).unwrap();

    let s = a
        .tax_summary_for(ist_date(buy.timestamp), ist_date(sell.timestamp))
        .unwrap();
    assert_eq!(s.long_term_pnl.amount(), d("500"));
    assert_eq!(s.short_term_pnl.amount(), d("10"));
}

#[test]
fn tax_summary_counts_only_fills_in_the_period() {
    let mut a = actor();
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    a.process_fill(&fill(2, OrderSide::Sell, 10, "110.00"))
        .unwrap();
    let mut b = fill(3, OrderSide::Buy, 10, "100.00");
    let mut s = fill(4, OrderSide::Sell, 10, "120.00");
    b.timestamp = ts(5 * 86_400);
    s.timestamp = ts(5 * 86_400 + 1);
    a.process_fill(&b).unwrap();
    a.process_fill(&s).unwrap();
    let day = ist_date(s.timestamp);
    let sum = a.tax_summary_for(day, day).unwrap();
    assert_eq!(sum.short_term_pnl.amount(), d("200"));
    assert_eq!(sum.long_term_pnl.amount(), Decimal::ZERO);
}

/// A sale just after IST midnight belongs to the next IST day, though its UTC date is the
/// previous one.
#[test]
fn tax_summary_periods_follow_the_ist_day() {
    let mut a = actor();
    // ts(0) is 2027-01-15 08:00 UTC (13:30 IST); ts(11 h) is 19:00 UTC, 00:30 IST on the 16th.
    a.process_fill(&fill(1, OrderSide::Buy, 10, "100.00"))
        .unwrap();
    let mut s = fill(2, OrderSide::Sell, 10, "105.00");
    s.timestamp = ts(11 * 3_600);
    a.process_fill(&s).unwrap();
    let jan = |day| chrono::NaiveDate::from_ymd_opt(2027, 1, day).unwrap();
    let on_16th = a.tax_summary_for(jan(16), jan(16)).unwrap();
    assert_eq!(on_16th.short_term_pnl.amount(), d("50"));
    let on_15th = a.tax_summary_for(jan(15), jan(15)).unwrap();
    assert_eq!(on_15th.total_realized_pnl.amount(), Decimal::ZERO);
}
