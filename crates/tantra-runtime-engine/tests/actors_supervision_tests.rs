//! Chaos tests for the supervisor (gap 0029): kill each actor and assert
//! restart, halt-on-crash with recovery, `AllForOne` sibling restart, restart
//! intensity give-up, valid peer senders after restart, typed shutdown errors.

use async_trait::async_trait;
use chrono::Utc;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

use tantra_core::*;
use tantra_exec_core::{BrokerExecutionEvent, EventSource};
use tantra_risk::{GlobalState, RiskEngine, SharedRiskEngine};
use tantra_runtime_engine::actors::{
    BrokerEventOutcome, ExecutionMsg, ExecutionRestore, RestartStrategy, RiskMsg, ShutdownError,
    StrategyMsg, SupervisionPolicy, Supervisor, SupervisorConfig, SupervisorError,
};
use tantra_runtime_engine::testing::MockBrokerExecutor;

struct Idle;

#[async_trait]
impl tantra_runtime_engine::actors::Strategy for Idle {
    fn name(&self) -> &str {
        "idle"
    }
    fn algo_id(&self) -> &str {
        "algo-idle"
    }
    async fn on_tick(&mut self, _tick: &Tick) -> Vec<OrderRequest> {
        Vec::new()
    }
}

/// Never returns from `on_tick`, so the strategy actor cannot drain.
struct Stuck;

#[async_trait]
impl tantra_runtime_engine::actors::Strategy for Stuck {
    fn name(&self) -> &str {
        "stuck"
    }
    fn algo_id(&self) -> &str {
        "algo-stuck"
    }
    async fn on_tick(&mut self, _tick: &Tick) -> Vec<OrderRequest> {
        std::future::pending().await
    }
}

fn fast_policy(max_restarts: u32) -> SupervisionPolicy {
    SupervisionPolicy {
        max_restarts,
        window: Duration::from_secs(60),
        backoff_initial: Duration::from_millis(150),
        backoff_max: Duration::from_millis(300),
    }
}

fn spawn_idle(
    strategy: RestartStrategy,
    policy: SupervisionPolicy,
) -> (Supervisor, SharedRiskEngine) {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    let mut cfg = SupervisorConfig::new(32, strategy);
    cfg.policy = policy;
    let sup = Supervisor::spawn(
        || Some(Idle),
        engine.clone(),
        Arc::new(MockBrokerExecutor::accept_all()),
        cfg,
    );
    (sup, engine)
}

fn halted(engine: &SharedRiskEngine) -> bool {
    engine.read(|e| matches!(e.global_state(), GlobalState::Halted { .. }))
}

async fn wait_for(what: &str, mut cond: impl FnMut() -> bool) {
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while !cond() {
        assert!(tokio::time::Instant::now() < deadline, "timed out: {what}");
        tokio::time::sleep(Duration::from_millis(5)).await;
    }
}

#[tokio::test]
async fn killed_risk_actor_halts_trading_then_restarts_and_resumes() {
    let (sup, engine) = spawn_idle(RestartStrategy::OneForOne, fast_policy(5));
    tokio::time::sleep(Duration::from_millis(50)).await;
    assert!(!halted(&engine));

    sup.kill_actor("risk").await.expect("risk is running");
    wait_for("halt on crash", || halted(&engine)).await;
    wait_for("restart", || sup.restart_count("risk") == 1).await;
    wait_for("halt cleared after recovery", || !halted(&engine)).await;
    assert_eq!(sup.restart_counts(), (0, 0, 1, 0));

    // Peer senders stay valid: the restarted risk actor answers.
    let req = OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(9),
        InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("100.00").unwrap()),
        Quantity::from_u64(1),
        "algo-idle",
    );
    let (reply_to, reply) = oneshot::channel();
    sup.risk_sender()
        .send(RiskMsg::EvaluateOrder {
            request: req,
            now: Utc::now(),
            reply_to,
        })
        .await
        .expect("front sender stays valid");
    let outcome = tokio::time::timeout(Duration::from_secs(5), reply)
        .await
        .expect("restarted risk actor replies");
    assert!(outcome.is_ok(), "reply channel not dropped");

    sup.shutdown_gracefully(Duration::from_secs(2))
        .await
        .expect("clean shutdown");
}

#[tokio::test]
async fn every_actor_is_restarted_after_a_kill() {
    let (sup, _engine) = spawn_idle(RestartStrategy::OneForOne, fast_policy(5));
    tokio::time::sleep(Duration::from_millis(50)).await;
    for name in ["market_data", "strategy", "risk", "execution"] {
        sup.kill_actor(name).await.expect("actor running");
        wait_for(name, || sup.restart_count(name) == 1).await;
    }
    assert_eq!(sup.restart_counts(), (1, 1, 1, 1));
    sup.shutdown_gracefully(Duration::from_secs(2))
        .await
        .expect("clean shutdown");
}

#[tokio::test]
async fn all_for_one_restarts_siblings() {
    let (sup, _engine) = spawn_idle(RestartStrategy::AllForOne, fast_policy(5));
    tokio::time::sleep(Duration::from_millis(50)).await;
    sup.kill_actor("strategy").await.expect("running");
    wait_for("siblings restarted", || {
        sup.restart_counts() == (1, 1, 1, 1)
    })
    .await;
    sup.shutdown_gracefully(Duration::from_secs(2))
        .await
        .expect("clean shutdown");
}

#[tokio::test]
async fn restart_intensity_exceeded_gives_up_and_stays_halted() {
    let (sup, engine) = spawn_idle(RestartStrategy::OneForOne, fast_policy(1));
    tokio::time::sleep(Duration::from_millis(50)).await;
    sup.kill_actor("execution").await.expect("running");
    wait_for("first restart", || sup.restart_count("execution") == 1).await;
    wait_for("recovered", || !halted(&engine)).await;
    sup.kill_actor("execution").await.expect("running");
    wait_for("gave up", || sup.is_failed("execution")).await;
    assert!(halted(&engine), "failed execution stage must stay halted");
    assert_eq!(sup.restart_count("execution"), 1);
    let _ = sup.shutdown_gracefully(Duration::from_secs(2)).await;
}

#[tokio::test]
async fn unknown_actor_is_a_typed_error() {
    let (sup, _engine) = spawn_idle(RestartStrategy::OneForOne, fast_policy(1));
    assert_eq!(
        sup.kill_actor("nope").await,
        Err(SupervisorError::UnknownActor("nope".into()))
    );
    sup.shutdown_gracefully(Duration::from_secs(2))
        .await
        .expect("clean shutdown");
}

#[tokio::test]
async fn shutdown_timeout_aborts_stuck_actor_and_names_it() {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    let sup = Supervisor::spawn(
        || Some(Stuck),
        engine,
        Arc::new(MockBrokerExecutor::accept_all()),
        SupervisorConfig::new(8, RestartStrategy::OneForOne),
    );
    let inst = InstrumentId::try_new(Exchange::Nse, "SBIN").unwrap();
    sup.strategy_sender()
        .send(StrategyMsg::OnTick(Tick::Ltp {
            instrument: inst,
            price: Price::from_rupees("100.00").unwrap(),
            volume: Quantity::from_u64(1),
            exchange_ts: Utc::now(),
            receive_ts: Utc::now(),
        }))
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(50)).await;
    let err = sup
        .shutdown_gracefully(Duration::from_millis(200))
        .await
        .expect_err("stuck strategy cannot drain");
    assert_eq!(
        err,
        ShutdownError::TimedOut {
            aborted: vec!["strategy".to_string()]
        }
    );
}

#[tokio::test]
async fn clean_exit_of_risk_actor_halts_and_restarts_it() {
    let (sup, engine) = spawn_idle(RestartStrategy::OneForOne, fast_policy(5));
    tokio::time::sleep(Duration::from_millis(50)).await;

    // A clean (Shutdown message) exit outside supervisor shutdown is a failure.
    sup.risk_sender()
        .send(RiskMsg::Shutdown)
        .await
        .expect("risk mailbox open");
    wait_for("halt on unexpected stop", || halted(&engine)).await;
    wait_for("restart", || sup.restart_count("risk") == 1).await;
    wait_for("halt cleared after recovery", || !halted(&engine)).await;

    sup.shutdown_gracefully(Duration::from_secs(2))
        .await
        .expect("clean shutdown");
}

#[tokio::test]
async fn recovery_does_not_clear_an_operator_halt_layered_on_ours() {
    let (sup, engine) = spawn_idle(RestartStrategy::OneForOne, fast_policy(5));
    tokio::time::sleep(Duration::from_millis(50)).await;

    sup.kill_actor("risk").await.expect("risk is running");
    wait_for("halt on crash", || halted(&engine)).await;
    // Operator re-halts while the supervisor's halt is in place.
    engine.with(|e| {
        e.halt_global(
            "operator: manual stop",
            Utc::now() + chrono::Duration::seconds(1),
        )
    });
    wait_for("restart", || sup.restart_count("risk") == 1).await;
    tokio::time::sleep(Duration::from_millis(300)).await;
    assert!(halted(&engine), "operator halt must survive recovery");

    sup.shutdown_gracefully(Duration::from_secs(2))
        .await
        .expect("clean shutdown");
}

const ACCOUNT: &str = "kite:main";

async fn restore_db() -> tantra_runtime_persistence::Database {
    let db = tantra_runtime_persistence::Database::connect("sqlite::memory:")
        .await
        .unwrap();
    tantra_runtime_persistence::migrate(&db).await.unwrap();
    db
}

fn restoring(db: &tantra_runtime_persistence::Database) -> (Supervisor, SharedRiskEngine) {
    let engine = SharedRiskEngine::new(RiskEngine::default());
    let mut cfg = SupervisorConfig::new(32, RestartStrategy::OneForOne);
    cfg.policy = fast_policy(5);
    cfg.execution_restore = Some(ExecutionRestore {
        db: db.clone(),
        terminal_lookback: chrono::TimeDelta::days(1),
        max_orders: 1024,
        archive_scope: "acct".into(),
        fill_notifiers: Default::default(),
        clock: Arc::new(Utc::now),
        starts: Arc::new(tokio::sync::watch::Sender::new(0)),
    });
    let sup = Supervisor::spawn(
        || Some(Idle),
        engine.clone(),
        Arc::new(MockBrokerExecutor::accept_all()),
        cfg,
    );
    (sup, engine)
}

fn limit_order(n: u128) -> OrderRequest {
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(n),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("100.00").unwrap()),
        Quantity::from_u64(10),
        "algo-idle",
    )
    .with_client_id(ACCOUNT)
}

async fn get_order(
    sup: &Supervisor,
    cid: ClientOrderId,
) -> Option<Option<tantra_ledger::oms::OrderEntry>> {
    let (reply_to, rx) = oneshot::channel();
    sup.execution_sender()
        .send(ExecutionMsg::GetOrder {
            client_order_id: cid,
            reply_to,
        })
        .await
        .ok()?;
    tokio::time::timeout(Duration::from_millis(300), rx)
        .await
        .ok()?
        .ok()
}

#[tokio::test(flavor = "multi_thread")]
async fn restored_execution_actor_keeps_orders_and_dedupes_replayed_fills() {
    let db = restore_db().await;
    let (sup, _engine) = restoring(&db);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let uuid = tantra_core::uuid::Uuid::from_u128(53);
    let cid = ClientOrderId::from_uuid(uuid);

    let (reply_to, rx) = oneshot::channel();
    sup.execution_sender()
        .send(ExecutionMsg::ExecuteOrder {
            request: limit_order(53),
            reply_to,
        })
        .await
        .unwrap();
    let ack = rx.await.unwrap().expect("accepted");
    let fill = FillReport::new(
        "F1",
        ack.order_id.clone(),
        uuid,
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        Price::from_rupees("100.00").unwrap(),
        Quantity::from_u64(4),
        "algo-idle",
        Utc::now(),
        ACCOUNT,
    );
    let send_fill = |sup: &Supervisor| {
        let tx = sup.execution_sender().clone();
        let fill = fill.clone();
        async move {
            let (reply_to, rx) = oneshot::channel();
            tx.send(ExecutionMsg::BrokerEvent {
                account: ACCOUNT.to_string(),
                event: Box::new(BrokerExecutionEvent::Fill(fill)),
                source: EventSource::Stream,
                reply_to: Some(reply_to),
            })
            .await
            .unwrap();
            rx.await.unwrap()
        }
    };
    assert!(matches!(
        send_fill(&sup).await,
        BrokerEventOutcome::FillApplied { .. }
    ));

    sup.kill_actor("execution").await.expect("running");
    wait_for("restart", || sup.restart_count("execution") == 1).await;

    let mut entry = None;
    for _ in 0..50 {
        if let Some(Some(e)) = get_order(&sup, cid).await {
            entry = Some(e);
            break;
        }
    }
    let entry = entry.expect("order restored after restart");
    assert_eq!(entry.filled_quantity(), Quantity::from_u64(4));
    assert_eq!(entry.state(), OrderStatus::PartiallyFilled);
    assert!(matches!(
        send_fill(&sup).await,
        BrokerEventOutcome::FillDuplicate { .. }
    ));
    sup.shutdown_gracefully(Duration::from_secs(2))
        .await
        .expect("clean shutdown");
}

#[tokio::test(flavor = "multi_thread")]
async fn corrupt_order_row_keeps_execution_down_and_trading_halted() {
    let db = restore_db().await;
    let (sup, engine) = restoring(&db);
    tokio::time::sleep(Duration::from_millis(100)).await;
    let (reply_to, rx) = oneshot::channel();
    sup.execution_sender()
        .send(ExecutionMsg::ExecuteOrder {
            request: limit_order(54),
            reply_to,
        })
        .await
        .unwrap();
    rx.await.unwrap().expect("accepted");
    let tantra_runtime_persistence::Database::Sqlite(pool) = &db else {
        panic!("sqlite expected");
    };
    sqlx::query("UPDATE orders SET quantity = 'junk'")
        .execute(pool)
        .await
        .unwrap();

    sup.kill_actor("execution").await.expect("running");
    wait_for("restart attempted", || sup.restart_count("execution") >= 1).await;
    // Every failed restore must leave the halt in place, not only the last one.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while sup.restart_count("execution") < 3 && !sup.is_failed("execution") {
        assert!(halted(&engine), "trading must stay halted");
        assert!(tokio::time::Instant::now() < deadline, "restarts stopped");
        tokio::time::sleep(Duration::from_micros(200)).await;
    }
    assert!(halted(&engine), "trading must stay halted");
    let cid = ClientOrderId::from_uuid(tantra_core::uuid::Uuid::from_u128(54));
    assert!(
        !matches!(get_order(&sup, cid).await, Some(Some(_))),
        "execution actor must not serve with unrestorable state"
    );
    let _ = sup.shutdown_gracefully(Duration::from_secs(2)).await;
}
