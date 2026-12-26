//! Gap 0058: a free allotment is a corporate action that opens a zero-cost lot with no
//! journal entry; a buy fill at price zero is refused with a typed error.

use chrono::{DateTime, Duration, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use std::str::FromStr;
use std::sync::{Arc, Mutex};
use tantra_core::uuid::Uuid;
use tantra_core::{
    AccountId, Exchange, FillReport, InstrumentId, Money, OrderSide, Price, Quantity,
};
use tantra_ledger::journal::AccountCode;
use tantra_ledger::portfolio::CorporateAction;
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits, SharedRiskEngine};
use tantra_runtime_engine::actors::messages::{PortfolioError, PortfolioMsg};
use tantra_runtime_engine::actors::{LiveClock, LossReporter, PortfolioActor};
use tantra_runtime_persistence::{Database, PortfolioEventStore, migrate};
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

fn fill(n: u128, name: &str, side: OrderSide, qty: u64, px: &str) -> FillReport {
    FillReport::new(
        format!("F{n}"),
        "B1",
        Uuid::from_u128(n),
        sym(name),
        side,
        Price::from_rupees(px).unwrap(),
        Quantity::from_u64(qty),
        "ALGO-1",
        ts(n as i64),
        "default",
    )
}

fn allotment(account: &str) -> CorporateAction {
    CorporateAction::Allotment {
        account: AccountId::new(account),
        instrument: sym("ACME"),
        quantity: Quantity::from_u64(40),
        ex_date: NaiveDate::from_ymd_opt(2027, 1, 10).unwrap(),
    }
}

fn cash() -> AccountCode {
    AccountCode::new(AccountCode::CASH_AT_BROKER)
}

#[tokio::test]
async fn allotment_opens_a_zero_cost_lot_without_a_journal_entry() {
    let mut a = actor();
    a.process_fill(&fill(1, "RELIANCE", OrderSide::Buy, 10, "100.00"))
        .unwrap();
    let cash_before = a.journal().net_debit_balance(&cash());
    a.apply_corporate_actions(vec![allotment("default"), allotment("nobody")])
        .await
        .unwrap();
    a.apply_actions_to_lots_now();
    assert_eq!(a.journal().net_debit_balance(&cash()), cash_before);
    assert!(a.journal().verify_double_entry_balance());

    // A later sell closes the zero-cost lot: realized pnl is the full proceeds.
    let upd = a
        .process_fill(&fill(2, "ACME", OrderSide::Sell, 40, "50.00"))
        .unwrap();
    assert_eq!(upd.realized_pnl.amount(), d("2000"));
    assert!(a.journal().verify_double_entry_balance());
}

#[test]
fn buy_at_price_zero_is_refused_and_changes_nothing() {
    let mut a = actor();
    a.process_fill(&fill(1, "RELIANCE", OrderSide::Buy, 10, "100.00"))
        .unwrap();
    let cash_before = a.journal().net_debit_balance(&cash());
    let err = a
        .process_fill(&fill(2, "ACME", OrderSide::Buy, 40, "0"))
        .unwrap_err();
    assert!(matches!(err, PortfolioError::ZeroPriceFill { ref fill_id } if fill_id == "F2"));
    assert_eq!(a.journal().net_debit_balance(&cash()), cash_before);
    assert_eq!(a.fills_retained(), 1);
}

struct Clock {
    now: Arc<Mutex<DateTime<Utc>>>,
}

impl Clock {
    fn new(start: DateTime<Utc>) -> Self {
        Self {
            now: Arc::new(Mutex::new(start)),
        }
    }
    fn live(&self) -> LiveClock {
        let now = Arc::clone(&self.now);
        Arc::new(move || *now.lock().unwrap())
    }
    fn advance(&self, by: Duration) {
        *self.now.lock().unwrap() += by;
    }
}

fn open_gate() -> SharedRiskEngine {
    SharedRiskEngine::new(RiskEngine::new(RiskLimits::default(), OtrConfig::default()))
}

#[tokio::test]
async fn future_dated_action_applies_on_ex_date_after_rebuild_without_rollover() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    let clock = Clock::new(Utc.with_ymd_and_hms(2027, 1, 9, 6, 0, 0).unwrap());

    let (_tx_a, rx_a) = mpsc::channel(4);
    let mut a = PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx_a)
        .with_event_log(PortfolioEventStore::new(&db), "acct")
        .with_loss_reporter(LossReporter::new(open_gate(), clock.live()), "acct");
    a.process_fill_logged(&fill(1, "RELIANCE", OrderSide::Buy, 10, "100.00"))
        .await
        .unwrap();
    a.apply_corporate_actions(vec![allotment("default")])
        .await
        .unwrap();

    // Restart on the ex-date without any rollover.
    clock.advance(Duration::days(1));
    let (_tx_b, rx_b) = mpsc::channel(4);
    let mut b = PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx_b)
        .with_event_log(PortfolioEventStore::new(&db), "acct")
        .with_loss_reporter(LossReporter::new(open_gate(), clock.live()), "acct");
    b.rebuild().await.unwrap();

    // Selling the allotted shares immediately closes the zero-cost lot (realized = 40 x 50).
    let upd = b
        .process_fill_logged(&fill(2, "ACME", OrderSide::Sell, 40, "50.00"))
        .await
        .unwrap();
    assert_eq!(upd.realized_pnl.amount(), d("2000"));
}

#[tokio::test]
async fn allotment_applies_with_full_journal_while_dividend_returns_journal_full() {
    let (tx_a, rx_a) = mpsc::channel(4);
    let mut a =
        PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx_a).with_journal_capacity(1);
    a.process_fill(&fill(1, "RELIANCE", OrderSide::Buy, 10, "100.00"))
        .unwrap();
    assert_eq!(a.journal().transactions().len(), 1);

    a.apply_corporate_actions(vec![allotment("default")])
        .await
        .unwrap();
    a.try_apply_actions_to_lots_now().unwrap();
    assert_eq!(a.journal().transactions().len(), 1);

    let handle = tokio::spawn(a.run());
    let (reply_to, rx) = oneshot::channel();
    tx_a.send(PortfolioMsg::GetSnapshot { reply_to })
        .await
        .unwrap();
    let snap = rx.await.unwrap().unwrap();
    tx_a.send(PortfolioMsg::Shutdown).await.unwrap();
    handle.await.unwrap();
    let acme = snap.positions["default"]
        .iter()
        .find(|p| p.instrument == sym("ACME"))
        .expect("allotted ACME lot must be present");
    assert_eq!(acme.quantity.value(), d("40"));

    // A dividend with a full journal still returns JournalFull without mutating cash.
    let (tx_b, rx_b) = mpsc::channel(4);
    let mut b =
        PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx_b).with_journal_capacity(1);
    let initial = b
        .process_fill(&fill(1, "RELIANCE", OrderSide::Buy, 10, "100.00"))
        .unwrap();
    let cash_before = initial.cash;
    let ex_date = NaiveDate::from_ymd_opt(2027, 1, 10).unwrap();
    b.apply_corporate_actions(vec![CorporateAction::Dividend {
        instrument: sym("RELIANCE"),
        amount_per_share: Money::inr(d("3")),
        ex_date,
        record_date: ex_date,
        payment_date: ex_date,
    }])
    .await
    .unwrap();
    let err = b.try_apply_actions_to_lots_now().unwrap_err();
    assert!(
        matches!(err, PortfolioError::JournalFull { limit: 1 }),
        "{err:?}"
    );
    assert_eq!(b.journal().transactions().len(), 1);

    let handle_b = tokio::spawn(b.run());
    let (reply_to, rx) = oneshot::channel();
    tx_b.send(PortfolioMsg::GetSnapshot { reply_to })
        .await
        .unwrap();
    let snap_b = rx.await.unwrap().unwrap();
    tx_b.send(PortfolioMsg::Shutdown).await.unwrap();
    handle_b.await.unwrap();
    assert_eq!(snap_b.cash, cash_before);
}
