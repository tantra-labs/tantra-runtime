//! After a daily-loss halt the RiskActor lets an order through only when the
//! exit check proves it closes held quantity not already claimed by an
//! unacknowledged exit.

use async_trait::async_trait;
use chrono::Utc;
use rust_decimal::Decimal;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

use tantra_core::*;
use tantra_exec_core::{BrokerError, OrderAck};
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits, SharedRiskEngine};
use tantra_runtime_engine::actors::{ExecutionMsg, ExitCheck, PendingExit, RiskActor, RiskMsg};

const ALGO: &str = "algo-exit";

type Reply = oneshot::Receiver<Result<OrderAck, BrokerError>>;
type ExecReply = oneshot::Sender<Result<OrderAck, BrokerError>>;

struct FakeCheck {
    closable: Mutex<Result<Decimal, String>>,
    calls: AtomicUsize,
    delay: Duration,
    located: Mutex<Option<bool>>,
}

impl FakeCheck {
    fn new(closable: Result<u64, &str>) -> Arc<Self> {
        Arc::new(Self {
            closable: Mutex::new(closable.map(Decimal::from).map_err(str::to_string)),
            calls: AtomicUsize::new(0),
            delay: Duration::ZERO,
            located: Mutex::new(None),
        })
    }
    fn slow(closable: u64, delay: Duration) -> Arc<Self> {
        Arc::new(Self {
            closable: Mutex::new(Ok(Decimal::from(closable))),
            calls: AtomicUsize::new(0),
            delay,
            located: Mutex::new(None),
        })
    }
    fn locating(self: Arc<Self>, found: Option<bool>) -> Arc<Self> {
        *self.located.lock().unwrap() = found;
        self
    }
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
}

#[async_trait]
impl ExitCheck for FakeCheck {
    async fn closable(&self, _order: &OrderRequest) -> Result<Decimal, BrokerError> {
        self.calls.fetch_add(1, Ordering::SeqCst);
        if !self.delay.is_zero() {
            tokio::time::sleep(self.delay).await;
        }
        self.closable
            .lock()
            .unwrap()
            .clone()
            .map_err(BrokerError::Transport)
    }

    async fn locate(&self, _id: tantra_core::uuid::Uuid) -> Result<Option<bool>, BrokerError> {
        Ok(*self.located.lock().unwrap())
    }
}

fn order(n: u128, side: OrderSide, qty: u64) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(n),
        InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
        side,
        OrderType::Limit(Price::from_rupees("3500.00").unwrap()),
        Quantity::from_u64(qty),
        ALGO,
    )
    .with_client_id("acc")
}

struct Harness {
    risk_tx: mpsc::Sender<RiskMsg>,
    control: SharedRiskEngine,
    forwarded: mpsc::Receiver<(OrderRequest, ExecReply)>,
}

fn harness(configure: impl FnOnce(RiskActor) -> RiskActor) -> Harness {
    let engine = SharedRiskEngine::new(RiskEngine::new(
        RiskLimits {
            max_notional_per_order: Some(Decimal::from(10_000_000)),
            ..Default::default()
        },
        OtrConfig::default(),
    ));
    engine.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &tantra_core::AlgoId::new(ALGO),
            chrono::Utc::now(),
        )
    });
    let (risk_tx, risk_rx) = mpsc::channel(16);
    let (exec_tx, mut exec_rx) = mpsc::channel::<ExecutionMsg>(16);
    let (fwd_tx, forwarded) = mpsc::channel(16);
    let actor = configure(
        RiskActor::new(engine, risk_rx, exec_tx).with_exit_check_min_interval(Duration::ZERO),
    );
    let control = actor.risk_control();
    tokio::spawn(async move { actor.run().await });
    tokio::spawn(async move {
        while let Some(msg) = exec_rx.recv().await {
            if let ExecutionMsg::ExecuteOrder { request, reply_to } = msg {
                let _ = fwd_tx.send((request, reply_to)).await;
            }
        }
    });
    Harness {
        risk_tx,
        control,
        forwarded,
    }
}

fn trip_daily_loss(h: &Harness) {
    h.control.with(|e| {
        let mut l = e.limits().clone();
        l.max_daily_loss = Some(Decimal::from(1000));
        e.set_limits(l);
        e.record_pnl(ALGO, -Decimal::from(1000), Utc::now());
    });
}

async fn submit(h: &Harness, req: OrderRequest) -> Reply {
    let (tx, rx) = oneshot::channel();
    h.risk_tx
        .send(RiskMsg::EvaluateOrder {
            request: req,
            now: Utc::now(),
            reply_to: tx,
        })
        .await
        .unwrap();
    rx
}

async fn refused(rx: Reply) -> BrokerError {
    tokio::time::timeout(Duration::from_secs(3), rx)
        .await
        .expect("no reply")
        .unwrap()
        .unwrap_err()
}

async fn next_forwarded(h: &mut Harness) -> (OrderRequest, ExecReply) {
    tokio::time::timeout(Duration::from_secs(3), h.forwarded.recv())
        .await
        .expect("order not forwarded")
        .unwrap()
}

async fn assert_not_forwarded(h: &mut Harness) {
    assert!(
        tokio::time::timeout(Duration::from_millis(150), h.forwarded.recv())
            .await
            .is_err()
    );
}

fn ack(req: &OrderRequest) -> Result<OrderAck, BrokerError> {
    Ok(OrderAck::new(
        "B1",
        req.client_order_id,
        OrderStatus::New,
        Utc::now(),
    ))
}

#[tokio::test]
async fn closing_order_is_forwarded_after_daily_loss() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check.clone()));
    trip_daily_loss(&h);
    let rx = submit(&h, order(1, OrderSide::Sell, 10)).await;
    let (req, reply) = next_forwarded(&mut h).await;
    let _ = reply.send(ack(&req));
    assert!(rx.await.unwrap().is_ok());
    assert_eq!(check.calls(), 1);
}

#[tokio::test]
async fn opening_order_keeps_the_original_refusal() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check));
    trip_daily_loss(&h);
    let err = refused(submit(&h, order(1, OrderSide::Sell, 11)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    assert_not_forwarded(&mut h).await;
}

#[tokio::test]
async fn second_exit_is_refused_while_the_first_is_unacknowledged() {
    // The fake keeps reporting the full position, as a broker would before the fill.
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check));
    trip_daily_loss(&h);
    let first = submit(&h, order(1, OrderSide::Sell, 10)).await;
    let (req, reply) = next_forwarded(&mut h).await;
    let second = submit(&h, order(2, OrderSide::Sell, 1)).await;
    let err = refused(second).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    let _ = reply.send(ack(&req));
    assert!(first.await.unwrap().is_ok());
}

#[tokio::test]
async fn exit_is_checked_again_once_the_first_is_acknowledged() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check.clone()));
    trip_daily_loss(&h);
    let first = submit(&h, order(1, OrderSide::Sell, 10)).await;
    let (req, reply) = next_forwarded(&mut h).await;
    let _ = reply.send(ack(&req));
    assert!(first.await.unwrap().is_ok());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let later = submit(&h, order(2, OrderSide::Sell, 10)).await;
    let (req2, reply2) = next_forwarded(&mut h).await;
    let _ = reply2.send(ack(&req2));
    assert!(later.await.unwrap().is_ok());
    assert_eq!(check.calls(), 2);
}

/// The broker may hold an exit whose outcome is unknown without listing it yet, so its
/// quantity stays held back and a second exit is refused.
#[tokio::test]
async fn an_exit_with_an_unknown_outcome_keeps_blocking_the_next() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check));
    trip_daily_loss(&h);
    let first = submit(&h, order(1, OrderSide::Sell, 10)).await;
    let (req, reply) = next_forwarded(&mut h).await;
    let _ = reply.send(Err(BrokerError::OutcomeUnknown {
        client_order_id: req.client_order_id.as_uuid(),
        message: "venue timed out".into(),
    }));
    assert!(first.await.unwrap().is_err());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let err = refused(submit(&h, order(2, OrderSide::Sell, 10)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    assert_not_forwarded(&mut h).await;
}

/// A definite refusal by the broker releases the held-back quantity.
#[tokio::test]
async fn a_refused_exit_releases_its_quantity() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check));
    trip_daily_loss(&h);
    let first = submit(&h, order(1, OrderSide::Sell, 10)).await;
    let (_, reply) = next_forwarded(&mut h).await;
    let _ = reply.send(Err(BrokerError::InvalidRequest("refused".into())));
    assert!(first.await.unwrap().is_err());
    tokio::time::sleep(Duration::from_millis(100)).await;
    let later = submit(&h, order(2, OrderSide::Sell, 10)).await;
    let (req2, reply2) = next_forwarded(&mut h).await;
    let _ = reply2.send(ack(&req2));
    assert!(later.await.unwrap().is_ok());
}

/// A sell approved just before the halt and still on its way to the broker is not in the
/// broker's book yet: its quantity is held back, so an exit cannot sell the same shares.
#[tokio::test]
async fn an_order_approved_before_the_halt_counts_against_an_exit() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check));
    let before = submit(&h, order(1, OrderSide::Sell, 10)).await;
    let (req, reply) = next_forwarded(&mut h).await;
    trip_daily_loss(&h);
    let err = refused(submit(&h, order(2, OrderSide::Sell, 10)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    let _ = reply.send(ack(&req));
    assert!(before.await.unwrap().is_ok());
}

#[tokio::test]
async fn exit_check_error_refuses() {
    let check = FakeCheck::new(Err("down"));
    let mut h = harness(|a| a.with_exit_check(check));
    trip_daily_loss(&h);
    let err = refused(submit(&h, order(1, OrderSide::Sell, 1)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    assert_not_forwarded(&mut h).await;
}

#[tokio::test]
async fn exit_check_timeout_refuses() {
    let check = FakeCheck::slow(10, Duration::from_secs(5));
    let mut h = harness(|a| {
        a.with_exit_check(check)
            .with_exit_check_timeout(Duration::from_millis(50))
    });
    trip_daily_loss(&h);
    let err = refused(submit(&h, order(1, OrderSide::Sell, 1)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    assert_not_forwarded(&mut h).await;
}

#[tokio::test]
async fn operator_halt_refuses_even_when_closable() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check));
    h.control
        .with(|e| e.halt_global("stop".to_string(), Utc::now()));
    let err = refused(submit(&h, order(1, OrderSide::Sell, 1)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    assert_not_forwarded(&mut h).await;
}

#[tokio::test]
async fn without_an_exit_check_the_order_is_refused() {
    let mut h = harness(|a| a);
    trip_daily_loss(&h);
    let err = refused(submit(&h, order(1, OrderSide::Sell, 1)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    assert_not_forwarded(&mut h).await;
}

#[tokio::test]
async fn normal_path_does_not_call_the_exit_check() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check.clone()));
    let rx = submit(&h, order(1, OrderSide::Buy, 5)).await;
    let (req, reply) = next_forwarded(&mut h).await;
    let _ = reply.send(ack(&req));
    assert!(rx.await.unwrap().is_ok());
    assert_eq!(check.calls(), 0);
}

fn refusals(h: &Harness) -> u64 {
    h.control.read(|e| e.total_refusals())
}

#[tokio::test]
async fn approved_exit_records_no_refusal_and_refused_entry_records_one() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| a.with_exit_check(check));
    trip_daily_loss(&h);
    let rx = submit(&h, order(1, OrderSide::Sell, 10)).await;
    let (req, reply) = next_forwarded(&mut h).await;
    let _ = reply.send(ack(&req));
    assert!(rx.await.unwrap().is_ok());
    assert_eq!(refusals(&h), 0);
    let err = refused(submit(&h, order(2, OrderSide::Buy, 11)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    assert_eq!(refusals(&h), 1);
}

#[tokio::test]
async fn operator_halt_never_reads_the_broker() {
    let check = FakeCheck::new(Ok(10));
    let h = harness(|a| a.with_exit_check(check.clone()));
    h.control
        .with(|e| e.halt_global("stop".to_string(), Utc::now()));
    let _ = refused(submit(&h, order(1, OrderSide::Sell, 1)).await).await;
    assert_eq!(check.calls(), 0);
    assert_eq!(refusals(&h), 1);
}

#[tokio::test]
async fn exit_checks_are_throttled_per_key() {
    let check = FakeCheck::new(Ok(0));
    let h = harness(|a| {
        a.with_exit_check(check.clone())
            .with_exit_check_min_interval(Duration::from_millis(400))
    });
    trip_daily_loss(&h);
    let _ = refused(submit(&h, order(1, OrderSide::Sell, 1)).await).await;
    let _ = refused(submit(&h, order(2, OrderSide::Sell, 1)).await).await;
    assert_eq!(check.calls(), 1);
    assert_eq!(refusals(&h), 2);
    tokio::time::sleep(Duration::from_millis(450)).await;
    let _ = refused(submit(&h, order(3, OrderSide::Sell, 1)).await).await;
    assert_eq!(check.calls(), 2);
    assert_eq!(refusals(&h), 3);
}

#[tokio::test]
async fn approved_exits_are_not_throttled() {
    let check = FakeCheck::new(Ok(10));
    let mut h = harness(|a| {
        a.with_exit_check(check.clone())
            .with_exit_check_min_interval(Duration::from_secs(60))
    });
    trip_daily_loss(&h);
    let _rx1 = submit(&h, order(1, OrderSide::Sell, 1)).await;
    let _ = next_forwarded(&mut h).await;
    let _rx2 = submit(&h, order(2, OrderSide::Sell, 1)).await;
    let _ = next_forwarded(&mut h).await;
    assert_eq!(check.calls(), 2);
    assert_eq!(refusals(&h), 0);
}

/// Holds an unknown-outcome exit (placed `age` ago) in the shared pending map.
/// The broker is also taken to have reported it absent since `age` ago.
fn unknown_pending(
    age: Duration,
) -> Arc<Mutex<std::collections::HashMap<tantra_core::uuid::Uuid, PendingExit>>> {
    unknown_pending_with(age, Some(age))
}

fn unknown_pending_with(
    age: Duration,
    absent_for: Option<Duration>,
) -> Arc<Mutex<std::collections::HashMap<tantra_core::uuid::Uuid, PendingExit>>> {
    let map = Arc::new(Mutex::new(std::collections::HashMap::new()));
    map.lock().unwrap().insert(
        tantra_core::uuid::Uuid::from_u128(99),
        PendingExit {
            account: "acc".into(),
            instrument: InstrumentId::try_new(Exchange::Nse, "TCS").unwrap(),
            side: OrderSide::Sell,
            quantity: Decimal::from(10),
            unknown_since: Some(tokio::time::Instant::now() - age),
            absent_since: absent_for.map(|d| tokio::time::Instant::now() - d),
        },
    );
    map
}

async fn exit_after_unknown(located: Option<bool>, age: Duration, grace: Duration) -> bool {
    let check = FakeCheck::new(Ok(10)).locating(located);
    let pending = unknown_pending(age);
    let mut h = harness(|a| {
        a.with_exit_check(check)
            .with_pending_exits(pending)
            .with_unknown_absent_grace(grace)
    });
    trip_daily_loss(&h);
    let rx = submit(&h, order(1, OrderSide::Sell, 10)).await;
    match tokio::time::timeout(Duration::from_millis(500), h.forwarded.recv()).await {
        Ok(Some((req, reply))) => {
            let _ = reply.send(ack(&req));
            assert!(rx.await.unwrap().is_ok());
            true
        }
        _ => {
            assert!(matches!(refused(rx).await, BrokerError::RiskRefusal(_)));
            false
        }
    }
}

#[tokio::test]
async fn unknown_exit_seen_by_the_broker_stops_blocking() {
    assert!(exit_after_unknown(Some(true), Duration::ZERO, Duration::from_secs(60)).await);
}

#[tokio::test]
async fn unknown_exit_absent_is_held_until_the_grace_passes() {
    assert!(!exit_after_unknown(Some(false), Duration::ZERO, Duration::from_secs(60)).await);
    assert!(
        exit_after_unknown(
            Some(false),
            Duration::from_secs(61),
            Duration::from_secs(60)
        )
        .await
    );
}

#[tokio::test]
async fn unknown_exit_that_cannot_be_located_stays_held() {
    assert!(!exit_after_unknown(None, Duration::from_secs(3600), Duration::from_secs(60)).await);
}

/// The first "no such order" read only starts the grace clock, however old the
/// unknown outcome is: a lagging order book must see it absent for the whole grace.
#[tokio::test]
async fn first_absent_read_only_starts_the_grace_clock() {
    let check = FakeCheck::new(Ok(10)).locating(Some(false));
    let pending = unknown_pending_with(Duration::from_secs(3600), None);
    let mut h = harness(|a| {
        a.with_exit_check(check)
            .with_pending_exits(Arc::clone(&pending))
            .with_unknown_absent_grace(Duration::from_secs(60))
    });
    trip_daily_loss(&h);
    let err = refused(submit(&h, order(1, OrderSide::Sell, 10)).await).await;
    assert!(matches!(err, BrokerError::RiskRefusal(_)), "{err:?}");
    assert_not_forwarded(&mut h).await;
    let map = pending.lock().unwrap();
    let entry = map.values().next().expect("hold kept");
    assert!(entry.absent_since.is_some());
}

/// A broker that never answers: the ack timeout itself marks the exit unknown, so
/// the hold can later be released by `locate`.
#[tokio::test]
async fn ack_timeout_marks_the_exit_unknown_even_without_a_late_ack() {
    let check = FakeCheck::new(Ok(10));
    let pending = Arc::new(Mutex::new(std::collections::HashMap::new()));
    let mut h = harness(|a| {
        a.with_exit_check(check)
            .with_pending_exits(Arc::clone(&pending))
            .with_ack_timeout(Duration::from_millis(50))
    });
    trip_daily_loss(&h);
    let first = submit(&h, order(1, OrderSide::Sell, 10)).await;
    let (req, _never_answered) = next_forwarded(&mut h).await;
    assert!(first.await.unwrap().is_err());
    tokio::time::sleep(Duration::from_millis(50)).await;
    let map = pending.lock().unwrap();
    let entry = map
        .get(&req.client_order_id.as_uuid())
        .expect("exit still held");
    assert!(entry.unknown_since.is_some());
}
