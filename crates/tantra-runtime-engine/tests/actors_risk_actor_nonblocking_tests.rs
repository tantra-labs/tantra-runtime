//! Gap 0030: the RiskActor must never block its mailbox on a broker ack.

use chrono::Utc;
use std::time::Duration;
use tokio::sync::{mpsc, oneshot};

use tantra_core::*;
use tantra_exec_core::{BrokerError, OrderAck};
use tantra_risk::{OtrConfig, RiskEngine, RiskLimits, RiskRefusal, SharedRiskEngine};
use tantra_runtime_engine::actors::{ExecutionMsg, RiskActor, RiskMsg};

const ALGO: &str = "algo-nonblock";

type Reply = oneshot::Receiver<Result<OrderAck, BrokerError>>;

fn request(n: u128) -> OrderRequest {
    let inst = InstrumentId::try_new(Exchange::Nse, "TCS").unwrap();
    OrderRequest::with_id(
        tantra_core::uuid::Uuid::from_u128(n),
        inst,
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("3500.00").unwrap()),
        Quantity::from_u64(10),
        ALGO,
    )
}

struct Harness {
    risk_tx: mpsc::Sender<RiskMsg>,
    control: SharedRiskEngine,
}

/// Wire a RiskActor to an execution stub that holds every reply channel forever.
fn harness(configure: impl FnOnce(RiskActor) -> RiskActor) -> Harness {
    let engine = SharedRiskEngine::new(RiskEngine::new(
        RiskLimits {
            max_notional_per_order: Some(rust_decimal::Decimal::from(1_000_000)),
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
    let actor = configure(RiskActor::new(engine, risk_rx, exec_tx));
    let control = actor.risk_control();
    tokio::spawn(async move { actor.run().await });
    tokio::spawn(async move {
        let mut held = Vec::new();
        while let Some(msg) = exec_rx.recv().await {
            if let ExecutionMsg::ExecuteOrder { reply_to, .. } = msg {
                held.push(reply_to);
            }
        }
    });
    Harness { risk_tx, control }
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

async fn within_50ms<T>(rx: oneshot::Receiver<T>) -> T {
    tokio::time::timeout(Duration::from_millis(50), rx)
        .await
        .expect("reply not prompt")
        .unwrap()
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn halt_and_refusal_are_not_queued_behind_pending_ack() {
    let h = harness(|a| a);
    let _first = submit(&h, request(1)).await;

    h.risk_tx
        .send(RiskMsg::HaltGlobal {
            reason: "kill".into(),
        })
        .await
        .unwrap();
    tokio::time::timeout(Duration::from_millis(50), async {
        while h.control.status().accepting_orders {
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("halt blocked behind ack");

    let second = submit(&h, request(2)).await;
    let res = within_50ms(second).await;
    assert!(matches!(
        res,
        Err(BrokerError::RiskRefusal(r)) if matches!(*r, RiskRefusal::GlobalHalted { .. })
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ack_timeout_yields_outcome_unknown() {
    let h = harness(|a| a.with_ack_timeout(Duration::from_millis(50)));
    let req = request(1);
    let id = req.client_order_id.as_uuid();
    let rx = submit(&h, req).await;
    let res = tokio::time::timeout(Duration::from_secs(2), rx)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(
        res,
        Err(BrokerError::OutcomeUnknown { client_order_id, .. }) if client_order_id == id
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn duplicate_while_pending_is_rejected() {
    let h = harness(|a| a);
    let _first = submit(&h, request(1)).await;
    let dup = submit(&h, request(1)).await;
    let res = within_50ms(dup).await;
    assert!(matches!(res, Err(BrokerError::InvalidRequest(m)) if m.contains("duplicate")));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn in_flight_set_is_bounded() {
    let h = harness(|a| a.with_max_in_flight(1));
    let _first = submit(&h, request(1)).await;
    let second = submit(&h, request(2)).await;
    let res = within_50ms(second).await;
    assert!(matches!(
        res,
        Err(BrokerError::Transport(m)) if m == "too many orders awaiting broker ack"
    ));
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn halt_via_shared_handle_is_seen_by_next_evaluation() {
    let h = harness(|a| a);
    h.control.with(|e| e.halt_global("direct", Utc::now()));
    let rx = submit(&h, request(1)).await;
    let res = within_50ms(rx).await;
    assert!(matches!(
        res,
        Err(BrokerError::RiskRefusal(r)) if matches!(*r, RiskRefusal::GlobalHalted { .. })
    ));
}

// After `OutcomeUnknown` the order may still execute at the broker, so its id stays reserved:
// a retry of the same client order id is refused as a duplicate until the broker resolves it.
#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn retry_after_outcome_unknown_is_still_a_duplicate() {
    let h = harness(|a| a.with_ack_timeout(Duration::from_millis(30)));
    let first = submit(&h, request(1)).await;
    let res = tokio::time::timeout(Duration::from_secs(2), first)
        .await
        .unwrap()
        .unwrap();
    assert!(matches!(res, Err(BrokerError::OutcomeUnknown { .. })));
    let retry = submit(&h, request(1)).await;
    let res = within_50ms(retry).await;
    assert!(matches!(res, Err(BrokerError::InvalidRequest(m)) if m.contains("duplicate")));
}
