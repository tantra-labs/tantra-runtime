//! Bounded fill history, running realized PnL and quantity validation (gap 0036).

use chrono::Utc;
use rust_decimal::Decimal;
use tantra_core::uuid::Uuid;
use tantra_core::{Exchange, FillReport, InstrumentId, Money, OrderSide, Price, Quantity};
use tantra_runtime_engine::actors::PortfolioActor;
use tantra_runtime_engine::actors::messages::PortfolioError;
use tokio::sync::mpsc;

fn actor(capacity: usize) -> PortfolioActor {
    let (_tx, rx) = mpsc::channel(1);
    PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx).with_history_capacity(capacity)
}

fn fill(n: u32, side: OrderSide, qty: Quantity, px: &str) -> FillReport {
    FillReport::new(
        format!("F{n}"),
        "B1",
        Uuid::from_u128(n as u128),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        side,
        Price::from_rupees(px).unwrap(),
        qty,
        "ALGO-1",
        Utc::now(),
        "default",
    )
}

#[test]
fn history_is_bounded_and_oldest_evicted() {
    let mut a = actor(3);
    for n in 0..10 {
        a.process_fill(&fill(n, OrderSide::Buy, Quantity::from_u64(1), "100.00"))
            .expect("fill applies");
        assert!(a.fills_retained() <= 3);
    }
    assert_eq!(a.fills_retained(), 3);
    assert_eq!(a.evicted_fills(), 7);
}

#[test]
fn fractional_quantity_is_rejected_not_zeroed() {
    let mut a = actor(8);
    let qty = Quantity::try_new(Decimal::new(25, 1)).expect("2.5 is a valid quantity");
    let err = a
        .process_fill(&fill(1, OrderSide::Buy, qty, "100.00"))
        .expect_err("fractional quantity");
    assert!(matches!(err, PortfolioError::InvalidQuantity(_)), "{err:?}");
    assert_eq!(a.fills_retained(), 0);
}

#[test]
fn fill_posts_a_validated_ledger_transaction() {
    let mut a = actor(8);
    let update = a
        .process_fill(&fill(1, OrderSide::Buy, Quantity::from_u64(5), "100.00"))
        .expect("transaction::try_new accepts the fill entry");
    assert_eq!(a.fills_retained(), 1);
    assert!(!update.positions.is_empty());
}

async fn tax_summary(
    tx: &mpsc::Sender<tantra_runtime_engine::actors::messages::PortfolioMsg>,
) -> Result<tantra_ledger::portfolio::TaxSummary, PortfolioError> {
    let (reply_to, rx) = tokio::sync::oneshot::channel();
    let d = chrono::NaiveDate::from_ymd_opt(2024, 4, 1).unwrap();
    tx.send(
        tantra_runtime_engine::actors::messages::PortfolioMsg::GetTaxSummary {
            period_start: d,
            period_end: d + chrono::Days::new(365),
            reply_to,
        },
    )
    .await
    .unwrap();
    rx.await.unwrap()
}

#[tokio::test]
async fn tax_summary_refuses_when_history_was_truncated() {
    let (tx, rx) = mpsc::channel(8);
    let mut a =
        PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx).with_history_capacity(2);
    for n in 0..5 {
        a.process_fill(&fill(n, OrderSide::Buy, Quantity::from_u64(1), "100.00"))
            .unwrap();
    }
    let h = tokio::spawn(a.run());
    let err = tax_summary(&tx).await.expect_err("truncated window");
    assert!(
        matches!(err, PortfolioError::TaxWindowTruncated { evicted_fills: 3 }),
        "{err:?}"
    );
    drop(tx);
    h.await.unwrap();
}

#[tokio::test]
async fn tax_summary_succeeds_when_nothing_evicted() {
    let (tx, rx) = mpsc::channel(8);
    let mut a =
        PortfolioActor::new(Money::inr(Decimal::from(10_000_000)), rx).with_history_capacity(8);
    a.process_fill(&fill(1, OrderSide::Buy, Quantity::from_u64(1), "100.00"))
        .unwrap();
    let h = tokio::spawn(a.run());
    tax_summary(&tx).await.expect("complete history");
    drop(tx);
    h.await.unwrap();
}
