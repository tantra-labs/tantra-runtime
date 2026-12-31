//! Gap 0053 (slice 2b): `LiveExecution` composes the live actor pipeline from
//! injected parts, restarts safely from the database, halts on persistent stream
//! failure, and stops cleanly.

use std::future::Future;
use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use rust_decimal::Decimal;
use tantra_core::{
    Exchange, FillReport, InstrumentId, Money, OrderAck, OrderRequest, OrderSide, OrderStatus,
    OrderType, Price, Quantity, Tick,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, BrokerPosition, ChannelExecutionStream,
    ExecutionEventSink, ExecutionStream, OrderSnapshot, PositionSide, Product,
};
use tantra_exec_router::BrokerCostModel;
#[path = "support/live_routing.rs"]
mod live_routing;
use tantra_risk::{GlobalState, RiskEngine, SharedRiskEngine};
use tantra_runtime_engine::actors::{
    ExistingHoldingsPolicy, LiveAccount, LiveExecution, LiveExecutionConfig, LiveStartError,
    Metering, MetricsCollector, PortfolioMsg, RiskMsg, Strategy, StreamFactory, SupervisionPolicy,
};
use tantra_runtime_persistence::{Database, migrate};
use tokio::sync::{Semaphore, oneshot};
use uuid::Uuid;

const A: &str = "acct-a";
const B: &str = "acct-b";

// ---------------------------------------------------------------------------
// Scripted broker.
// ---------------------------------------------------------------------------

#[derive(Default)]
struct BState {
    book: Vec<OrderSnapshot>,
    positions: Vec<BrokerPosition>,
    calls: Vec<String>,
    next: u32,
    unknown_next: bool,
    book_error: bool,
}

struct Broker {
    prefix: &'static str,
    state: Mutex<BState>,
    /// `place_order` waits for a permit while `gated`.
    gated: AtomicBool,
    gate: Semaphore,
}

impl Broker {
    fn new(prefix: &'static str) -> Arc<Self> {
        Arc::new(Self {
            prefix,
            state: Mutex::new(BState::default()),
            gated: AtomicBool::new(false),
            gate: Semaphore::new(0),
        })
    }
    fn calls(&self) -> Vec<String> {
        self.state.lock().unwrap().calls.clone()
    }
    fn count(&self, prefix: &str) -> usize {
        self.calls()
            .iter()
            .filter(|c| c.starts_with(prefix))
            .count()
    }
    fn set_filled(&self, order_id: &str, filled: u64) {
        for s in &mut self.state.lock().unwrap().book {
            if s.order_id == order_id {
                s.filled_quantity = Quantity::from_u64(filled);
                s.average_price = Some(price());
            }
        }
    }
}

fn instr() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap()
}

fn price() -> Price {
    Price::from_rupees("100.00").unwrap()
}

#[async_trait]
impl BrokerExecutor for Broker {
    fn name(&self) -> &str {
        "scripted"
    }
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        if self.gated.load(Ordering::SeqCst) {
            self.state.lock().unwrap().calls.push("gate".into());
            self.gate.acquire().await.unwrap().forget();
        }
        let mut st = self.state.lock().unwrap();
        st.calls
            .push(format!("place:{}", req.client_order_id.as_uuid()));
        st.next += 1;
        let id = format!("{}{}", self.prefix, st.next);
        st.book.push(OrderSnapshot {
            order_id: id.clone(),
            client_order_id: Some(req.client_order_id.as_uuid()),
            exchange_order_id: None,
            tag: None,
            instrument: instr(),
            side: OrderSide::Buy,
            order_type: OrderType::Limit(price()),
            quantity: req.quantity,
            filled_quantity: Quantity::from_u64(0),
            price: Some(price()),
            trigger_price: None,
            status: OrderStatus::New,
            product: None,
            timestamp: Utc::now(),
            average_price: None,
        });
        if st.unknown_next {
            st.unknown_next = false;
            return Err(BrokerError::OutcomeUnknown {
                client_order_id: req.client_order_id.as_uuid(),
                message: "read timeout".into(),
            });
        }
        Ok(OrderAck::new(
            id,
            req.client_order_id,
            OrderStatus::New,
            Utc::now(),
        ))
    }
    async fn cancel_order(&self, req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        let order_id = req
            .order_id
            .as_ref()
            .map(|i| i.0.as_str())
            .unwrap_or_default();
        self.state
            .lock()
            .unwrap()
            .calls
            .push(format!("cancel:{order_id}"));
        Ok(())
    }
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        let mut st = self.state.lock().unwrap();
        st.calls.push("book".into());
        if st.book_error {
            return Err(BrokerError::Transport("book unavailable".into()));
        }
        Ok(st.book.clone())
    }
    async fn fetch_positions(&self) -> Result<Vec<BrokerPosition>, BrokerError> {
        Ok(self.state.lock().unwrap().positions.clone())
    }
}

// ---------------------------------------------------------------------------
// Stream hub: scripted stream factory.
// ---------------------------------------------------------------------------

struct Hub {
    calls: AtomicUsize,
    /// Factory calls beyond this many fail.
    fail_after: AtomicUsize,
    /// Refused factory calls hang instead of failing.
    hang: AtomicBool,
    sinks: Mutex<Vec<ExecutionEventSink>>,
}

impl Hub {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            calls: AtomicUsize::new(0),
            fail_after: AtomicUsize::new(usize::MAX),
            hang: AtomicBool::new(false),
            sinks: Mutex::new(Vec::new()),
        })
    }
    fn calls(&self) -> usize {
        self.calls.load(Ordering::SeqCst)
    }
    /// Close every stream handed out so far.
    fn close_streams(&self) {
        self.sinks.lock().unwrap().clear();
    }
    fn sink(&self) -> Option<ExecutionEventSink> {
        self.sinks.lock().unwrap().last().cloned()
    }
    async fn send(&self, event: BrokerExecutionEvent) {
        let sink = self.sink().expect("a stream is open");
        sink.send(event).await.expect("stream consumer alive");
    }
}

fn factory(hub: &Arc<Hub>) -> StreamFactory {
    let hub = Arc::clone(hub);
    Arc::new(move || {
        let hub = Arc::clone(&hub);
        Box::pin(async move {
            let n = hub.calls.fetch_add(1, Ordering::SeqCst) + 1;
            if n > hub.fail_after.load(Ordering::SeqCst) {
                if hub.hang.load(Ordering::SeqCst) {
                    std::future::pending::<()>().await;
                }
                return Err(BrokerError::Transport("stream refused".into()));
            }
            let (stream, sink) = ChannelExecutionStream::channel(64);
            hub.sinks.lock().unwrap().push(sink);
            Ok(Box::new(stream) as Box<dyn ExecutionStream>)
        })
    })
}

// ---------------------------------------------------------------------------
// Rig.
// ---------------------------------------------------------------------------

struct Idle;

#[async_trait]
impl Strategy for Idle {
    fn name(&self) -> &str {
        "idle"
    }
    fn algo_id(&self) -> &str {
        "ALGO-1"
    }
    async fn on_tick(&mut self, _tick: &Tick) -> Vec<OrderRequest> {
        Vec::new()
    }
}

fn account(name: &str, broker: &Arc<Broker>, hub: &Arc<Hub>) -> LiveAccount {
    LiveAccount {
        account: name.to_string(),
        executor: broker.clone(),
        stream: factory(hub),
        route: live_routing::resilient_route_builder(BrokerCostModel::FlatFee { fee: 10.into() }),
        product: Product::Delivery,
        opening_cash: Money::inr(Decimal::from(10_000_000)),
        metering: Metering::AlreadyApplied,
    }
}

fn policy() -> SupervisionPolicy {
    SupervisionPolicy {
        max_restarts: 3,
        window: Duration::from_secs(60),
        backoff_initial: Duration::from_millis(10),
        backoff_max: Duration::from_millis(40),
    }
}

fn config(db: &Database, accounts: Vec<LiveAccount>) -> LiveExecutionConfig {
    let mut c = LiveExecutionConfig::new(db.clone(), accounts, Arc::new(Utc::now));
    c.channel_capacity = 64;
    c.policy = policy();
    c.resolve_interval = Duration::from_millis(20);
    c.feed_interval = Duration::from_millis(20);
    c.stream_open_timeout = Duration::from_millis(200);
    c
}

async fn fresh_db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    db
}

async fn start(
    db: &Database,
    accounts: Vec<LiveAccount>,
    risk: &SharedRiskEngine,
) -> Result<LiveExecution, LiveStartError> {
    LiveExecution::start(|| Some(Idle), risk.clone(), config(db, accounts)).await
}

fn new_risk() -> SharedRiskEngine {
    let risk = SharedRiskEngine::new(RiskEngine::default());
    risk.with(|e| {
        e.register_algo_by(
            &tantra_risk::OperatorId::service("test"),
            &tantra_core::AlgoId::new("ALGO-1"),
            chrono::Utc::now(),
        )
    });
    risk
}

fn halted(risk: &SharedRiskEngine) -> bool {
    risk.read(|e| matches!(e.global_state(), GlobalState::Halted { .. }))
}

async fn eventually<F, Fut>(what: &str, mut f: F)
where
    F: FnMut() -> Fut,
    Fut: Future<Output = bool>,
{
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !f().await {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn submit(
    live: &LiveExecution,
    n: u128,
    account: &str,
    qty: u64,
) -> Result<OrderAck, BrokerError> {
    let request = OrderRequest::with_id(
        Uuid::from_u128(n),
        instr(),
        OrderSide::Buy,
        OrderType::Limit(price()),
        Quantity::from_u64(qty),
        "ALGO-1",
    )
    .with_client_id(account);
    let (reply_to, rx) = oneshot::channel();
    live.risk_sender()
        .send(RiskMsg::EvaluateOrder {
            request,
            now: Utc::now(),
            reply_to,
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_secs(5), rx)
        .await
        .expect("risk reply in time")
        .expect("risk reply not dropped")
}

fn fill(n: u128, fill_id: &str, broker_id: &str, qty: u64, account: &str) -> BrokerExecutionEvent {
    BrokerExecutionEvent::Fill(FillReport::new(
        fill_id,
        broker_id,
        Uuid::from_u128(n),
        instr(),
        OrderSide::Buy,
        price(),
        Quantity::from_u64(qty),
        "ALGO-1",
        Utc::now(),
        account,
    ))
}

async fn held(live: &LiveExecution, account: &str) -> Decimal {
    let tx = live.portfolio_sender(account).expect("account exists");
    let (reply_to, rx) = oneshot::channel();
    if tx
        .send(PortfolioMsg::GetSnapshot { reply_to })
        .await
        .is_err()
    {
        return Decimal::from(-1);
    }
    match tokio::time::timeout(Duration::from_secs(5), rx).await {
        Ok(Ok(Ok(snap))) => snap
            .positions
            .values()
            .flatten()
            .map(|p| p.quantity.value())
            .sum(),
        _ => Decimal::from(-1),
    }
}

async fn wait_held(live: &LiveExecution, account: &str, qty: u64) {
    let want = Decimal::from(qty);
    eventually("portfolio position", || async {
        held(live, account).await == want
    })
    .await;
}

async fn stop(live: LiveExecution) {
    live.shutdown(Duration::from_secs(5))
        .await
        .expect("clean shutdown");
}

async fn exec_cancel(live: &LiveExecution, order_id: &str) -> Result<(), BrokerError> {
    tokio::time::timeout(
        Duration::from_secs(5),
        live.cancel_order(order_id, "ALGO-1"),
    )
    .await
    .expect("cancel reply in time")
}

async fn exec_sql(db: &Database, sql: &str) {
    match db {
        Database::Sqlite(pool) => {
            sqlx::query(sql).execute(pool).await.unwrap();
        }
        Database::Postgres(_) => unreachable!("tests use sqlite"),
    }
}

async fn count_rows(db: &Database, table: &str) -> i64 {
    match db {
        Database::Sqlite(pool) => sqlx::query_scalar(&format!("SELECT COUNT(*) FROM {table}"))
            .fetch_one(pool)
            .await
            .unwrap(),
        Database::Postgres(_) => unreachable!("tests use sqlite"),
    }
}

struct Two {
    db: Database,
    risk: SharedRiskEngine,
    ba: Arc<Broker>,
    bb: Arc<Broker>,
    ha: Arc<Hub>,
    hb: Arc<Hub>,
}

impl Two {
    async fn new() -> Self {
        Self {
            db: fresh_db().await,
            risk: new_risk(),
            ba: Broker::new("A-"),
            bb: Broker::new("B-"),
            ha: Hub::new(),
            hb: Hub::new(),
        }
    }
    fn accounts(&self) -> Vec<LiveAccount> {
        vec![
            account(A, &self.ba, &self.ha),
            account(B, &self.bb, &self.hb),
        ]
    }
    async fn start(&self) -> LiveExecution {
        start(&self.db, self.accounts(), &self.risk)
            .await
            .expect("live execution starts")
    }
}

// ---------------------------------------------------------------------------
// Tests.
// ---------------------------------------------------------------------------

#[tokio::test(flavor = "multi_thread")]
async fn order_fill_reaches_only_its_own_account() {
    let r = Two::new().await;
    let live = r.start().await;

    let ack = submit(&live, 1, A, 10).await.expect("order accepted");
    assert_eq!(ack.order_id, "A-1");
    assert_eq!(r.ba.count("place"), 1);
    assert_eq!(r.bb.count("place"), 0);

    r.ha.send(fill(1, "A-1:10", "A-1", 10, A)).await;
    wait_held(&live, A, 10).await;
    assert_eq!(held(&live, B).await, Decimal::ZERO);
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_keeps_positions_ignores_replays_and_cancels_restored_order() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 100).await.expect("order accepted");
    r.ha.send(fill(1, "A-1:40", "A-1", 40, A)).await;
    wait_held(&live, A, 40).await;
    stop(live).await;

    r.ba.set_filled("A-1", 40);
    let live = r.start().await;
    assert_eq!(held(&live, A).await, Decimal::from(40));

    // Replay, then a marker fill: the replay changed nothing, the marker applies once.
    let hub = &r.ha;
    eventually("new stream open", || async {
        hub.sink().is_some() && hub.calls() >= 2
    })
    .await;
    hub.send(fill(1, "A-1:40", "A-1", 40, A)).await;
    hub.send(fill(1, "A-1:60", "A-1", 20, A)).await;
    wait_held(&live, A, 60).await;

    exec_cancel(&live, "A-1").await.expect("cancel accepted");
    assert_eq!(r.ba.count("cancel:A-1"), 1);
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn start_applies_fills_missing_from_the_portfolio_log() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 100).await.expect("order accepted");
    r.ha.send(fill(1, "A-1:40", "A-1", 40, A)).await;
    wait_held(&live, A, 40).await;
    stop(live).await;

    // Crash gap: the fill is durable, the portfolio log is gone.
    exec_sql(&r.db, "DELETE FROM portfolio_events").await;
    r.ba.set_filled("A-1", 40);
    let live = r.start().await;
    assert_eq!(held(&live, A).await, Decimal::from(40));
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn failed_stream_is_reopened_and_its_fills_applied() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 10).await.expect("order accepted");

    let before = r.ha.calls();
    r.ha.close_streams();
    let hub = &r.ha;
    eventually("factory called again", || async {
        hub.calls() > before && hub.sink().is_some()
    })
    .await;
    r.ha.send(fill(1, "A-1:10", "A-1", 10, A)).await;
    wait_held(&live, A, 10).await;
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn persistently_failing_stream_halts_trading() {
    let r = Two::new().await;
    r.ha.fail_after.store(1, Ordering::SeqCst);
    let live = r.start().await;
    assert!(!halted(&r.risk));

    r.ha.close_streams();
    let risk = r.risk.clone();
    eventually("trading halted", || async { halted(&risk) }).await;
    let refused = submit(&live, 1, A, 10).await;
    assert!(refused.is_err(), "orders are refused while halted");
    assert_eq!(r.ba.count("place"), 0);
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn start_failures_are_typed_and_place_no_order() {
    // Duplicate account names.
    let r = Two::new().await;
    let accounts = vec![account(A, &r.ba, &r.ha), account(A, &r.bb, &r.hb)];
    let err = start(&r.db, accounts, &r.risk).await.unwrap_err();
    assert!(
        matches!(&err, LiveStartError::Broker { account: Some(a), .. } if a == A),
        "{err:?}"
    );

    // Order book fetch error.
    let r = Two::new().await;
    r.bb.state.lock().unwrap().book_error = true;
    let err = start(&r.db, r.accounts(), &r.risk).await.unwrap_err();
    assert!(
        matches!(err, LiveStartError::Broker { account: None, .. }),
        "{err:?}"
    );

    // Corrupt portfolio event.
    let r = Two::new().await;
    exec_sql(
        &r.db,
        "INSERT INTO portfolio_events (scope, kind, event_key, payload_json) \
         VALUES ('acct-a', 'fill', 'x:y', 'not json')",
    )
    .await;
    let err = start(&r.db, r.accounts(), &r.risk).await.unwrap_err();
    assert!(
        matches!(&err, LiveStartError::Portfolio { account, .. } if account == A),
        "{err:?}"
    );

    // Failing stream factory.
    let r = Two::new().await;
    r.hb.fail_after.store(0, Ordering::SeqCst);
    let err = start(&r.db, r.accounts(), &r.risk).await.unwrap_err();
    assert!(
        matches!(&err, LiveStartError::Broker { account: Some(a), .. } if a == B),
        "{err:?}"
    );

    for broker in [&r.ba, &r.bb] {
        assert_eq!(broker.count("place"), 0);
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn unknown_outcome_order_is_resolved_and_cancellable() {
    let r = Two::new().await;
    let live = r.start().await;
    r.ba.state.lock().unwrap().unknown_next = true;

    // The router either reconciles the unknown outcome at once (an ack) or the
    // error surfaces as unknown; it is never a rejection.
    match submit(&live, 1, A, 10).await {
        Ok(ack) => assert_eq!(ack.order_id, "A-1"),
        Err(e) => assert!(e.is_outcome_unknown(), "{e:?}"),
    }

    // The resolver finds the order in the book; then a cancel by its broker id works.
    let live_ref = &live;
    eventually("cancel reaches broker", || async move {
        exec_cancel(live_ref, "A-1").await.is_ok()
    })
    .await;
    assert!(r.ba.count("cancel:A-1") >= 1);
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn killed_execution_actor_still_delivers_fills_after_restart() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 10).await.expect("order accepted");

    let streams = r.ha.calls();
    r.ba.set_filled("A-1", 4);
    live.kill_actor("execution")
        .await
        .expect("execution running");
    let live_ref = &live;
    eventually("execution restarted", || async move {
        live_ref.restart_count("execution") == 1
    })
    .await;

    // The restart replaces the stream; what neither stream delivered comes from the book.
    let hub = &r.ha;
    eventually("stream replaced", || async {
        hub.calls() > streams && hub.sink().is_some()
    })
    .await;
    wait_held(&live, A, 4).await;
    r.ha.send(fill(1, "A-1:10", "A-1", 6, A)).await;
    wait_held(&live, A, 10).await;
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_is_bounded_and_flushes_correlations() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 10).await.expect("order accepted");
    submit(&live, 2, B, 10).await.expect("order accepted");

    let started = std::time::Instant::now();
    live.shutdown(Duration::from_secs(5))
        .await
        .expect("clean shutdown");
    assert!(started.elapsed() < Duration::from_secs(5));
    assert!(
        count_rows(&r.db, "order_correlation").await >= 2,
        "queued correlation writes reached the database"
    );
}

/// Send an order that keeps the execution actor busy inside `place_order`.
async fn occupy_execution(live: &LiveExecution, broker: &Arc<Broker>, n: u128) {
    broker.gated.store(true, Ordering::SeqCst);
    let request = OrderRequest::with_id(
        Uuid::from_u128(n),
        instr(),
        OrderSide::Buy,
        OrderType::Limit(price()),
        Quantity::from_u64(1),
        "ALGO-1",
    )
    .with_client_id(A);
    let (reply_to, _rx) = oneshot::channel();
    live.risk_sender()
        .send(RiskMsg::EvaluateOrder {
            request,
            now: Utc::now(),
            reply_to,
        })
        .await
        .unwrap();
    eventually("execution actor busy", || async {
        broker.count("gate") >= 1
    })
    .await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fill_lost_with_a_killed_execution_actor_is_recovered_from_the_book() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 10).await.expect("order accepted");
    occupy_execution(&live, &r.ba, 2).await;

    // The fill waits in the busy actor's own channel and dies with it.
    r.ha.send(fill(1, "A-1:10", "A-1", 10, A)).await;
    r.ba.set_filled("A-1", 10);
    tokio::time::sleep(Duration::from_millis(50)).await;
    r.ba.gated.store(false, Ordering::SeqCst);
    live.kill_actor("execution").await.unwrap();

    wait_held(&live, A, 10).await;
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fills_still_queued_when_the_stream_reopens_are_not_counted_twice() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 20).await.expect("order accepted");
    occupy_execution(&live, &r.ba, 2).await;

    // 5 is queued behind the busy actor; the broker is at 10 when the stream drops.
    let before = r.ha.calls();
    r.ha.send(fill(1, "A-1:5", "A-1", 5, A)).await;
    r.ba.set_filled("A-1", 10);
    r.ha.close_streams();
    tokio::time::sleep(Duration::from_millis(50)).await;
    r.ba.gated.store(false, Ordering::SeqCst);
    r.ba.gate.add_permits(1);

    let hub = &r.ha;
    eventually("stream reopened", || async {
        hub.calls() > before && hub.sink().is_some()
    })
    .await;
    wait_held(&live, A, 10).await;
    // A live fill after the reopen arrives behind every reconciled event.
    r.ha.send(fill(1, "A-1:12", "A-1", 2, A)).await;
    wait_held(&live, A, 12).await;
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn hanging_stream_factory_halts_trading_and_does_not_block_shutdown() {
    let r = Two::new().await;
    r.ha.fail_after.store(1, Ordering::SeqCst);
    r.ha.hang.store(true, Ordering::SeqCst);
    let live = r.start().await;
    r.ha.close_streams();
    let risk = r.risk.clone();
    eventually("trading halted", || async { halted(&risk) }).await;
    let started = std::time::Instant::now();
    stop(live).await;
    assert!(started.elapsed() < Duration::from_secs(4));
}

#[tokio::test(flavor = "multi_thread")]
async fn resuming_while_the_stream_is_still_down_halts_again() {
    let r = Two::new().await;
    r.ha.fail_after.store(1, Ordering::SeqCst);
    let live = r.start().await;
    r.ha.close_streams();
    let risk = r.risk.clone();
    eventually("trading halted", || async { halted(&risk) }).await;
    risk.with(|e| {
        e.resume_global_by(
            &tantra_risk::OperatorId::service("test"),
            chrono::Utc::now(),
        )
        .expect("resume");
    });
    eventually("trading halted again", || async { halted(&risk) }).await;
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn portfolio_that_cannot_record_fills_halts_trading() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 10).await.expect("order accepted");
    exec_sql(&r.db, "DROP TABLE portfolio_events").await;
    r.ha.send(fill(1, "A-1:10", "A-1", 10, A)).await;
    let risk = r.risk.clone();
    eventually("trading halted", || async { halted(&risk) }).await;
    stop(live).await;
}

fn halt_reason(risk: &SharedRiskEngine) -> String {
    risk.read(|e| match e.global_state() {
        GlobalState::Halted { reason, .. } => reason.clone(),
        _ => String::new(),
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn live_failure_takes_over_a_halt_the_supervisor_would_lift() {
    let r = Two::new().await;
    r.ha.fail_after.store(1, Ordering::SeqCst);
    let live = r.start().await;
    // As raised by the supervisor while the execution actor restarts.
    r.risk
        .with(|e| e.halt_global("supervisor: execution actor failed", Utc::now()));
    r.ha.close_streams();
    let risk = r.risk.clone();
    eventually("halt taken over", || async {
        halt_reason(&risk).starts_with("live execution:")
    })
    .await;

    // Any other halt keeps its own reason.
    r.risk.with(|e| e.halt_global("operator: stop", Utc::now()));
    let calls = r.ha.calls();
    let hub = &r.ha;
    eventually("more failures", || async { hub.calls() > calls + 2 }).await;
    assert_eq!(halt_reason(&r.risk), "operator: stop");
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn fill_the_order_book_refuses_halts_trading() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 10).await.expect("order accepted");
    r.ha.send(fill(1, "A-1:15", "A-1", 15, A)).await;
    let risk = r.risk.clone();
    eventually("halted", || async { halt_reason(&risk).contains("A-1:15") }).await;
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn own_fill_without_a_price_halts_but_a_foreign_order_does_not() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 10).await.expect("order accepted");
    {
        // An order the user placed elsewhere on the same account, already filled.
        let mut st = r.ba.state.lock().unwrap();
        let mut foreign = st.book[0].clone();
        foreign.order_id = "MANUAL-1".into();
        foreign.client_order_id = None;
        foreign.filled_quantity = foreign.quantity;
        foreign.average_price = Some(price());
        st.book.push(foreign);
    }
    let before = r.ha.calls();
    r.ha.close_streams();
    let hub = &r.ha;
    eventually("stream reopened", || async {
        hub.calls() > before && hub.sink().is_some()
    })
    .await;
    // Delivered after the reconcile that reported the foreign order.
    r.ha.send(fill(1, "A-1:4", "A-1", 4, A)).await;
    wait_held(&live, A, 4).await;
    assert!(!halted(&r.risk), "{}", halt_reason(&r.risk));

    // Our order moves on in the book, but without an average price.
    r.ba.set_filled("A-1", 10);
    r.ba.state.lock().unwrap().book[0].average_price = None;
    r.ha.close_streams();
    let risk = r.risk.clone();
    eventually("halted", || async { halt_reason(&risk).contains("A-1") }).await;
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn hanging_stream_factory_fails_the_start() {
    let r = Two::new().await;
    r.ha.fail_after.store(0, Ordering::SeqCst);
    r.ha.hang.store(true, Ordering::SeqCst);
    let started = tokio::time::timeout(Duration::from_secs(5), start(&r.db, r.accounts(), &r.risk))
        .await
        .expect("start gives up");
    assert!(
        matches!(&started, Err(LiveStartError::Broker { account: Some(a), .. }) if a == A),
        "{started:?}"
    );
}

fn fill_at_price(
    n: u128,
    fill_id: &str,
    broker_id: &str,
    side: OrderSide,
    qty: u64,
    px: &str,
    account: &str,
) -> BrokerExecutionEvent {
    BrokerExecutionEvent::Fill(FillReport::new(
        fill_id,
        broker_id,
        Uuid::from_u128(n),
        instr(),
        side,
        Price::from_rupees(px).unwrap(),
        Quantity::from_u64(qty),
        "ALGO-1",
        Utc::now(),
        account,
    ))
}

#[tokio::test(flavor = "multi_thread")]
async fn a_losing_round_trip_reaches_the_gate_and_survives_a_restart() {
    let r = Two::new().await;
    let live = r.start().await;
    submit(&live, 1, A, 20).await.expect("order accepted");
    r.ha.send(fill_at_price(
        1,
        "A-1:10",
        "A-1",
        OrderSide::Buy,
        10,
        "100.00",
        A,
    ))
    .await;
    r.ha.send(fill_at_price(
        1,
        "A-1:20",
        "A-1",
        OrderSide::Sell,
        10,
        "90.00",
        A,
    ))
    .await;
    eventually("the loss reaches the gate", || async {
        r.risk.read(|e| e.daily_loss()) == Decimal::from(100)
    })
    .await;
    assert_eq!(
        r.risk.read(|e| e.daily_loss_for_algo("ALGO-1")),
        Decimal::from(100)
    );
    stop(live).await;

    // A restart with a fresh gate on the same database finds the loss again.
    let fresh = new_risk();
    r.ba.set_filled("A-1", 20);
    let live = start(&r.db, r.accounts(), &fresh)
        .await
        .expect("live execution restarts");
    assert_eq!(fresh.read(|e| e.daily_loss()), Decimal::from(100));
    assert_eq!(
        fresh.read(|e| e.daily_loss_for_algo("ALGO-1")),
        Decimal::from(100)
    );
    stop(live).await;
}

#[tokio::test(flavor = "multi_thread")]
async fn startup_refuses_unexpected_broker_holdings_and_allows_when_configured_or_empty() {
    let db = fresh_db().await;
    let risk = new_risk();
    let broker = Broker::new("H-");
    let hub = Hub::new();

    // 1. Empty broker positions succeed under default Refuse policy.
    let live = LiveExecution::start(
        || Some(Idle),
        risk.clone(),
        config(&db, vec![account(A, &broker, &hub)]),
    )
    .await
    .expect("empty broker holdings should start");
    stop(live).await;

    // 2. Non-zero unexpected broker holding is refused under ExistingHoldingsPolicy::Refuse.
    broker.state.lock().unwrap().positions.push(BrokerPosition {
        instrument: instr(),
        product: Product::Delivery,
        side: PositionSide::Long,
        quantity: Quantity::from_u64(5),
        average_price: price(),
        realized_pnl: None,
        last_price: None,
    });
    let err = LiveExecution::start(
        || Some(Idle),
        risk.clone(),
        config(&db, vec![account(A, &broker, &hub)]),
    )
    .await
    .expect_err("unexpected broker holdings must fail startup");
    match err {
        LiveStartError::UnexpectedBrokerHoldings {
            account,
            symbol,
            broker_qty,
            portfolio_qty,
        } => {
            assert_eq!(account, A);
            assert!(symbol.contains("RELIANCE"), "{symbol}");
            assert_eq!(broker_qty, Decimal::from(5));
            assert_eq!(portfolio_qty, Decimal::ZERO);
        }
        other => panic!("expected UnexpectedBrokerHoldings, got {other:?}"),
    }

    // 3. Under ExistingHoldingsPolicy::Allow, startup succeeds and periodic comparison records mismatch.
    let metrics = Arc::new(MetricsCollector::new().unwrap());
    let mut allow_cfg = config(&db, vec![account(A, &broker, &hub)]);
    allow_cfg.existing_holdings_policy = ExistingHoldingsPolicy::Allow;
    allow_cfg.holdings_check_interval = Some(Duration::from_millis(20));
    allow_cfg.metrics = Some(Arc::clone(&metrics));
    let live = LiveExecution::start(|| Some(Idle), risk, allow_cfg)
        .await
        .expect("Allow policy should permit startup");
    eventually("periodic holdings comparison records mismatch", || async {
        metrics
            .export_metrics()
            .unwrap()
            .contains("tantra_live_holdings_mismatch_total{account=\"acct-a\"}")
    })
    .await;
    stop(live).await;
}
