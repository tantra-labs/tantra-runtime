//! Gap 0058: a free allotment is a corporate action that opens a zero-cost lot with no
//! journal entry; a buy fill at price zero is refused with a typed error.

use chrono::{DateTime, NaiveDate, TimeZone, Utc};
use rust_decimal::Decimal;
use std::str::FromStr;
use tantra_core::uuid::Uuid;
use tantra_core::{
    AccountId, Exchange, FillReport, InstrumentId, Money, OrderSide, Price, Quantity,
};
use tantra_ledger::journal::AccountCode;
use tantra_ledger::portfolio::CorporateAction;
use tantra_runtime_engine::actors::PortfolioActor;
use tantra_runtime_engine::actors::messages::PortfolioError;
use tokio::sync::mpsc;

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
