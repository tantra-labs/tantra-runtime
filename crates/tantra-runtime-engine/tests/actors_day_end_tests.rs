//! Gap 0058(d): day-end archiving of terminal orders and the rollover job.

use std::collections::BTreeMap;
use std::sync::Arc;

use async_trait::async_trait;
use chrono::{DateTime, Duration, TimeZone, Utc};
use rust_decimal::Decimal;
use tantra_core::{
    ClientOrderId, Exchange, FillReport, InstrumentId, Money, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, Price, Quantity,
};
use tantra_exec_core::{BrokerError, BrokerExecutor, OrderSnapshot};
use tantra_ledger::journal::LedgerSnapshot;
use tantra_ledger::oms::{OrderEntry, OrderStateMachine};
use tantra_runtime_engine::actors::messages::OrderArchiveError;
use tantra_runtime_engine::actors::{
    DEFAULT_ORDER_RETENTION, DayEndRolloverJob, ExecutionActor, ExecutionMsg, PortfolioActor,
    PortfolioMsg, run_day_end,
};
use tantra_runtime_engine::jobs::Job;
use tantra_runtime_persistence::{ArchiveKind, Database, DayEndArchiveStore, migrate};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

/// Rejects any order of quantity 99; accepts the rest.
struct PickyBroker;

#[async_trait]
impl BrokerExecutor for PickyBroker {
    fn name(&self) -> &str {
        "picky"
    }
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        if req.quantity == Quantity::from_u64(99) {
            return Err(BrokerError::Rejected("no".into()));
        }
        Ok(OrderAck::new(
            "B1",
            req.client_order_id,
            OrderStatus::New,
            Utc::now(),
        ))
    }
    async fn cancel_order(&self, _req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn get_order_status(&self, _: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        Ok(Vec::new())
    }
}

fn request(n: u128, qty: u64) -> OrderRequest {
    OrderRequest::with_id(
        Uuid::from_u128(n),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(qty),
        "ALGO-1",
    )
    .with_client_id("acct")
}

async fn store() -> DayEndArchiveStore {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    DayEndArchiveStore::new(&db)
}

fn spawn_exec(
    st: Option<DayEndArchiveStore>,
) -> (
    mpsc::Sender<ExecutionMsg>,
    tokio::task::JoinHandle<tantra_runtime_engine::actors::ActorStatus>,
) {
    let (tx, rx) = mpsc::channel(16);
    let mut a = ExecutionActor::new(Arc::new(PickyBroker), rx, None, None)
        .with_oms(OrderStateMachine::new());
    if let Some(st) = st {
        a = a.with_order_archive(st, "acct");
    }
    (tx, tokio::spawn(a.run()))
}

async fn place(tx: &mpsc::Sender<ExecutionMsg>, n: u128, qty: u64) {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::ExecuteOrder {
        request: request(n, qty),
        reply_to: r,
    })
    .await
    .unwrap();
    let _ = rx.await.unwrap();
}

async fn exists(tx: &mpsc::Sender<ExecutionMsg>, n: u128) -> bool {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::GetOrder {
        client_order_id: ClientOrderId::from_uuid(Uuid::from_u128(n)),
        reply_to: r,
    })
    .await
    .unwrap();
    rx.await.unwrap().is_some()
}

async fn archive(
    tx: &mpsc::Sender<ExecutionMsg>,
    as_of: DateTime<Utc>,
) -> Result<usize, OrderArchiveError> {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::ArchiveTerminalOrders {
        before: Utc::now() + Duration::hours(1),
        as_of,
        reply_to: r,
    })
    .await
    .unwrap();
    rx.await.unwrap()
}

fn t(n: i64) -> DateTime<Utc> {
    Utc.timestamp_opt(1_800_000_000 + n, 0).unwrap()
}

#[tokio::test]
async fn terminal_orders_are_archived_and_open_ones_stay() {
    let st = store().await;
    let (tx, task) = spawn_exec(Some(st.clone()));
    place(&tx, 1, 99).await; // rejected -> terminal
    place(&tx, 2, 5).await; // acked -> open
    assert_eq!(archive(&tx, t(0)).await.unwrap(), 1);
    assert!(!exists(&tx, 1).await);
    assert!(exists(&tx, 2).await);
    let list = st.list(ArchiveKind::OmsOrders, "acct", 10).await.unwrap();
    assert_eq!(list.len(), 1);
    assert_eq!(archive(&tx, t(1)).await.unwrap(), 0);
    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn without_store_archive_is_unavailable() {
    let (tx, task) = spawn_exec(None);
    place(&tx, 1, 99).await;
    let err = archive(&tx, t(0)).await.unwrap_err();
    assert!(matches!(err, OrderArchiveError::Unavailable(_)), "{err:?}");
    assert!(exists(&tx, 1).await);
    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn failed_save_keeps_the_orders() {
    let st = store().await;
    let (tx, task) = spawn_exec(Some(st));
    place(&tx, 1, 99).await;
    assert_eq!(archive(&tx, t(0)).await.unwrap(), 1);
    place(&tx, 2, 99).await;
    let err = archive(&tx, t(0)).await.unwrap_err();
    assert!(matches!(err, OrderArchiveError::Store(_)), "{err:?}");
    assert!(exists(&tx, 2).await);
    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn run_day_end_with_closed_portfolio_still_archives_orders() {
    let st = store().await;
    let (etx, task) = spawn_exec(Some(st));
    place(&etx, 1, 99).await;
    let (ptx, prx) = mpsc::channel::<PortfolioMsg>(1);
    drop(prx);
    let report = run_day_end(
        &BTreeMap::from([("acct".to_string(), ptx)]),
        &etx,
        Utc::now() + Duration::days(2),
        DEFAULT_ORDER_RETENTION,
    )
    .await;
    assert!(report.journals["acct"].is_err());
    assert_eq!(report.orders, Ok(1));
    etx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn job_reports_a_failed_part_and_has_the_ist_schedule() {
    let st = store().await;
    let (etx, task) = spawn_exec(Some(st.clone()));
    let (ptx, prx) = mpsc::channel(4);
    // Portfolio without an archive store but with nothing journaled: Ok(0).
    let ptask = tokio::spawn(PortfolioActor::new(Money::inr(Decimal::from(1000)), prx).run());
    let clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> =
        Arc::new(|| Utc::now() + Duration::days(2));
    let job = DayEndRolloverJob::new(
        BTreeMap::from([("acct".to_string(), ptx.clone())]),
        etx.clone(),
        clock,
    )
    .unwrap();
    assert_eq!(job.name(), "day_end_rollover");
    job.execute().await.unwrap();
    ptx.send(PortfolioMsg::Shutdown).await.unwrap();
    ptask.await.unwrap();
    // Portfolio gone: the job must fail naming the journal part.
    let err = job.execute().await.unwrap_err();
    assert!(err.to_string().contains("journal acct"), "{err}");
    let next = job
        .spec()
        .schedule
        .next_execution(Utc.with_ymd_and_hms(2026, 12, 21, 12, 0, 0).unwrap());
    assert_eq!(
        next,
        Some(Utc.with_ymd_and_hms(2026, 12, 21, 18, 35, 0).unwrap())
    );
    etx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn job_archives_a_real_journal_and_order_that_load_back() {
    let st = store().await;
    let (etx, task) = spawn_exec(Some(st.clone()));
    place(&etx, 1, 99).await;
    let (ptx, prx) = mpsc::channel(4);
    let portfolio = PortfolioActor::new(Money::inr(Decimal::from(100_000)), prx)
        .with_journal_archive(st.clone(), "acct");
    let ptask = tokio::spawn(portfolio.run());
    let (reply_to, r) = oneshot::channel();
    ptx.send(PortfolioMsg::ProcessFill {
        fill: Box::new(FillReport::new(
            "F1",
            "B1",
            Uuid::from_u128(7),
            InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
            OrderSide::Buy,
            Price::from_rupees("100.00").unwrap(),
            Quantity::from_u64(5),
            "ALGO-1",
            t(0),
            "acct",
        )),
        reply_to,
    })
    .await
    .unwrap();
    r.await.unwrap().unwrap();

    let as_of = Utc::now() + Duration::days(2);
    let job = DayEndRolloverJob::new(
        BTreeMap::from([("acct".to_string(), ptx.clone())]),
        etx.clone(),
        Arc::new(move || as_of),
    )
    .unwrap();
    job.execute().await.unwrap();

    let journal: LedgerSnapshot = st
        .load(ArchiveKind::PortfolioJournal, "acct", as_of)
        .await
        .unwrap()
        .expect("journal archived");
    assert_eq!(journal.transactions.len(), 1);
    let orders: Vec<OrderEntry> = st
        .load(ArchiveKind::OmsOrders, "acct", as_of)
        .await
        .unwrap()
        .expect("orders archived");
    assert_eq!(orders.len(), 1);
    assert_eq!(orders[0].state(), OrderStatus::Rejected);
    assert!(!exists(&etx, 1).await);

    ptx.send(PortfolioMsg::Shutdown).await.unwrap();
    etx.send(ExecutionMsg::Shutdown).await.unwrap();
    ptask.await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn one_failed_account_does_not_stop_the_others_or_the_orders() {
    let st = store().await;
    let (etx, task) = spawn_exec(Some(st));
    place(&etx, 1, 99).await;
    let (good_tx, good_rx) = mpsc::channel(4);
    let good = tokio::spawn(PortfolioActor::new(Money::inr(Decimal::from(1000)), good_rx).run());
    let (bad_tx, bad_rx) = mpsc::channel::<PortfolioMsg>(1);
    drop(bad_rx);
    let portfolios = BTreeMap::from([
        ("a-bad".to_string(), bad_tx),
        ("b-good".to_string(), good_tx.clone()),
    ]);
    let report = run_day_end(
        &portfolios,
        &etx,
        Utc::now() + Duration::days(2),
        DEFAULT_ORDER_RETENTION,
    )
    .await;
    assert!(report.journals["a-bad"].is_err());
    assert_eq!(report.journals["b-good"], Ok(0));
    assert_eq!(report.orders, Ok(1));

    let clock: Arc<dyn Fn() -> DateTime<Utc> + Send + Sync> =
        Arc::new(|| Utc::now() + Duration::days(2));
    let job = DayEndRolloverJob::new(portfolios, etx.clone(), clock).unwrap();
    let err = job.execute().await.unwrap_err().to_string();
    assert!(err.contains("journal a-bad"), "{err}");
    assert!(!err.contains("b-good"), "{err}");

    good_tx.send(PortfolioMsg::Shutdown).await.unwrap();
    etx.send(ExecutionMsg::Shutdown).await.unwrap();
    good.await.unwrap();
    task.await.unwrap();
}
