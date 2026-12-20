//! Chaos tests for the supervisor (gap 0029): kill each actor and assert
//! restart, halt-on-crash with recovery, `AllForOne` sibling restart, restart
//! intensity give-up, valid peer senders after restart, typed shutdown errors.

use async_trait::async_trait;
use chrono::Utc;
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::oneshot;

use tantra_core::*;
use tantra_risk::{GlobalState, RiskEngine, SharedRiskEngine};
use tantra_runtime_engine::actors::{
    RestartStrategy, RiskMsg, ShutdownError, StrategyMsg, SupervisionPolicy, Supervisor,
    SupervisorConfig, SupervisorError,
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
