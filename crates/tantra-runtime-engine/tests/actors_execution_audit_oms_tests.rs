//! Gap 0034: an audit failure on `order_attempt` blocks the order (fail closed), later audit
//! failures are retried from a bounded queue, and acks/rejects move the actor's OMS entry.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use async_trait::async_trait;
use chrono::Utc;
use tantra_core::{
    ClientOrderId, Exchange, InstrumentId, OrderAck, OrderRequest, OrderSide, OrderStatus,
    OrderType, Quantity,
};
use tantra_exec_core::audit::AuditSink;
use tantra_exec_core::{BrokerError, BrokerExecutor, OrderSnapshot};
use tantra_ledger::oms::OrderStateMachine;
use tantra_runtime_engine::actors::{ExecutionActor, ExecutionMsg};
use tantra_runtime_persistence::{Database, SqliteAuditLedger};
use tokio::sync::{mpsc, oneshot};
use uuid::Uuid;

struct CountingBroker {
    placed: Arc<AtomicUsize>,
    reject: bool,
}

#[async_trait]
impl BrokerExecutor for CountingBroker {
    fn name(&self) -> &str {
        "counting"
    }
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        self.placed.fetch_add(1, Ordering::SeqCst);
        if self.reject {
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
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        Ok(Vec::new())
    }
}

fn request(n: u128) -> OrderRequest {
    OrderRequest::with_id(
        Uuid::from_u128(n),
        InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap(),
        OrderSide::Buy,
        OrderType::Market,
        Quantity::from_u64(10),
        "ALGO-1",
    )
    .with_client_id("acct")
}

fn pool(ledger: &SqliteAuditLedger) -> &sqlx::SqlitePool {
    match ledger.database() {
        Database::Sqlite(p) => p,
        Database::Postgres(_) => panic!("sqlite expected"),
    }
}

struct Harness {
    tx: mpsc::Sender<ExecutionMsg>,
    placed: Arc<AtomicUsize>,
    ledger: Arc<SqliteAuditLedger>,
    task: tokio::task::JoinHandle<tantra_runtime_engine::actors::ActorStatus>,
}

async fn harness(reject: bool) -> Harness {
    let placed = Arc::new(AtomicUsize::new(0));
    let ledger = Arc::new(SqliteAuditLedger::new_in_memory().await.unwrap());
    let (tx, rx) = mpsc::channel(16);
    let actor = ExecutionActor::new(
        Arc::new(CountingBroker {
            placed: placed.clone(),
            reject,
        }),
        rx,
        None,
        None,
    )
    .with_oms(OrderStateMachine::new())
    .with_audit_ledger(Arc::clone(&ledger) as Arc<dyn AuditSink>);
    Harness {
        tx,
        placed,
        ledger,
        task: tokio::spawn(actor.run()),
    }
}

async fn place(
    tx: &mpsc::Sender<ExecutionMsg>,
    req: OrderRequest,
) -> Result<OrderAck, BrokerError> {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::ExecuteOrder {
        request: req,
        reply_to: r,
    })
    .await
    .unwrap();
    rx.await.unwrap()
}

async fn oms_state(tx: &mpsc::Sender<ExecutionMsg>, n: u128) -> Option<OrderStatus> {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::GetOrder {
        client_order_id: ClientOrderId::from_uuid(Uuid::from_u128(n)),
        reply_to: r,
    })
    .await
    .unwrap();
    rx.await.unwrap().map(|e| e.state())
}

#[tokio::test]
async fn failed_order_attempt_audit_blocks_the_order() {
    let h = harness(false).await;
    sqlx::query("DROP TABLE sebi_audit_ledger")
        .execute(pool(&h.ledger))
        .await
        .unwrap();
    let err = place(&h.tx, request(1)).await.unwrap_err();
    assert!(err.to_string().contains("audit write failed"), "{err}");
    assert_eq!(h.placed.load(Ordering::SeqCst), 0, "order must not be sent");
    assert_eq!(oms_state(&h.tx, 1).await, None, "no OMS entry registered");
    h.tx.send(ExecutionMsg::Shutdown).await.unwrap();
    h.task.await.unwrap();
}

#[tokio::test]
async fn ack_and_reject_update_the_oms_entry() {
    let ok = harness(false).await;
    place(&ok.tx, request(2)).await.unwrap();
    assert_eq!(oms_state(&ok.tx, 2).await, Some(OrderStatus::New));
    ok.tx.send(ExecutionMsg::Shutdown).await.unwrap();
    ok.task.await.unwrap();

    let rej = harness(true).await;
    place(&rej.tx, request(3)).await.unwrap_err();
    assert_eq!(oms_state(&rej.tx, 3).await, Some(OrderStatus::Rejected));
    rej.tx.send(ExecutionMsg::Shutdown).await.unwrap();
    rej.task.await.unwrap();
}

#[tokio::test]
async fn failed_ack_audit_is_retried_from_the_queue() {
    let h = harness(false).await;
    let p = pool(&h.ledger);
    sqlx::query(
        "CREATE TRIGGER fail_ack BEFORE INSERT ON sebi_audit_ledger \
         WHEN NEW.event_type = 'broker_ack' BEGIN SELECT RAISE(ABORT, 'ack audit down'); END",
    )
    .execute(p)
    .await
    .unwrap();
    // The order is already at the broker, so it is acknowledged; the audit write is queued.
    place(&h.tx, request(4)).await.unwrap();
    assert_eq!(
        h.ledger
            .query_by_event_type("broker_ack")
            .await
            .unwrap()
            .len(),
        0
    );

    sqlx::query("DROP TRIGGER fail_ack")
        .execute(p)
        .await
        .unwrap();
    // Any next message flushes the retry queue first.
    let (r, rx) = oneshot::channel();
    h.tx.send(ExecutionMsg::QueryStatus {
        order_id: "B1".into(),
        reply_to: r,
    })
    .await
    .unwrap();
    rx.await.unwrap().unwrap();
    assert_eq!(
        h.ledger
            .query_by_event_type("broker_ack")
            .await
            .unwrap()
            .len(),
        1
    );
    assert_eq!(h.ledger.verify_chain().await.unwrap(), 2);
    h.tx.send(ExecutionMsg::Shutdown).await.unwrap();
    h.task.await.unwrap();
}
