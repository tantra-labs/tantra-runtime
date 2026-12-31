//! Gap 0053 slice 1: an unknown submission outcome is never turned into a
//! rejection, unresolved orders are reconciled against the broker book, and
//! fills that fail to persist are retried in order and signalled to feeders.

use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicU8, Ordering};
use std::time::Duration;

use async_trait::async_trait;
use chrono::Utc;
use tantra_core::{
    ClientOrderId, Exchange, FillReport, InstrumentId, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, Price, Quantity,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, EventSource, OrderSnapshot,
};
use tantra_ledger::oms::OrderStateMachine;
use tantra_runtime_engine::actors::{BrokerEventOutcome, ExecutionActor, ExecutionMsg};
use tantra_runtime_persistence::{Database, OrderStore, migrate};
use tokio::sync::{Mutex, Notify, mpsc, oneshot};
use uuid::Uuid;

const ACCOUNT: &str = "kite:main";
const OTHER: &str = "kite:other";

const OK: u8 = 0;
const UNKNOWN: u8 = 1;
const REJECT: u8 = 2;

struct ScriptedBroker {
    mode: AtomicU8,
    book: Mutex<Vec<OrderSnapshot>>,
}

#[async_trait]
impl BrokerExecutor for ScriptedBroker {
    fn name(&self) -> &str {
        "scripted"
    }
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
        match self.mode.load(Ordering::SeqCst) {
            UNKNOWN => Err(BrokerError::OutcomeUnknown {
                client_order_id: req.client_order_id.as_uuid(),
                message: "read timeout".into(),
            }),
            REJECT => Err(BrokerError::InvalidRequest("nope".into())),
            _ => Ok(OrderAck::new(
                "B1",
                req.client_order_id,
                OrderStatus::New,
                Utc::now(),
            )),
        }
    }
    async fn cancel_order(&self, _req: &tantra_core::CancelRequest) -> Result<(), BrokerError> {
        Ok(())
    }
    async fn get_order_status(&self, _order_id: &str) -> Result<OrderStatus, BrokerError> {
        Ok(OrderStatus::New)
    }
    async fn fetch_order_book(&self) -> Result<Vec<OrderSnapshot>, BrokerError> {
        Ok(self.book.lock().await.clone())
    }
}

fn broker(mode: u8) -> Arc<ScriptedBroker> {
    Arc::new(ScriptedBroker {
        mode: AtomicU8::new(mode),
        book: Mutex::new(Vec::new()),
    })
}

fn instr() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap()
}

fn price(s: &str) -> Price {
    Price::from_rupees(s).unwrap()
}

fn request(uuid: Uuid, qty: u64) -> OrderRequest {
    OrderRequest::with_id(
        uuid,
        instr(),
        OrderSide::Buy,
        OrderType::Limit(price("2850")),
        Quantity::from_u64(qty),
        "ALGO-1",
    )
    .with_client_id(ACCOUNT)
}

fn snapshot(uuid: Uuid, broker_id: &str, status: OrderStatus) -> OrderSnapshot {
    OrderSnapshot {
        order_id: broker_id.to_string(),
        client_order_id: Some(uuid),
        exchange_order_id: None,
        tag: None,
        instrument: instr(),
        side: OrderSide::Buy,
        order_type: OrderType::Limit(price("2850")),
        quantity: Quantity::from_u64(10),
        filled_quantity: Quantity::from_u64(0),
        price: Some(price("2850")),
        trigger_price: None,
        status,
        product: None,
        timestamp: Utc::now(),
        average_price: None,
    }
}

fn fill(uuid: Uuid, fill_id: &str, qty: u64) -> FillReport {
    FillReport::new(
        fill_id,
        "B1",
        uuid,
        instr(),
        OrderSide::Buy,
        price("2850"),
        Quantity::from_u64(qty),
        "ALGO-1",
        Utc::now(),
        ACCOUNT,
    )
}

async fn db() -> Database {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    db
}

fn spawn_actor(actor: ExecutionActor) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        actor.run().await;
    })
}

async fn execute(
    tx: &mpsc::Sender<ExecutionMsg>,
    request: OrderRequest,
) -> Result<OrderAck, BrokerError> {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::ExecuteOrder {
        request,
        reply_to: r,
    })
    .await
    .unwrap();
    rx.await.unwrap()
}

async fn event(tx: &mpsc::Sender<ExecutionMsg>, event: BrokerExecutionEvent) -> BrokerEventOutcome {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::BrokerEvent {
        account: ACCOUNT.to_string(),
        event: Box::new(event),
        source: EventSource::Stream,
        reply_to: Some(r),
    })
    .await
    .unwrap();
    rx.await.unwrap()
}

async fn resolve(tx: &mpsc::Sender<ExecutionMsg>) -> usize {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::ResolveUnknownOrders { reply_to: Some(r) })
        .await
        .unwrap();
    rx.await.unwrap()
}

async fn state(tx: &mpsc::Sender<ExecutionMsg>, cid: ClientOrderId) -> Option<OrderStatus> {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::GetOrder {
        client_order_id: cid,
        reply_to: r,
    })
    .await
    .unwrap();
    rx.await.unwrap().map(|e| e.state())
}

async fn db_status(db: &Database, uuid: Uuid) -> Option<OrderStatus> {
    OrderStore::new(db)
        .get_by_client_order_id(&uuid.to_string())
        .await
        .unwrap()
        .and_then(|o| o.status())
}

fn actor_with(
    b: Arc<ScriptedBroker>,
    db: &Database,
) -> (ExecutionActor, mpsc::Sender<ExecutionMsg>) {
    let (tx, rx) = mpsc::channel(64);
    let actor = ExecutionActor::new(b, rx, None, None)
        .with_oms(OrderStateMachine::new())
        .with_order_persistence(db);
    (actor, tx)
}

#[tokio::test]
async fn unknown_outcome_keeps_order_pending_and_returns_the_error() {
    let db = db().await;
    let uuid = Uuid::from_u128(1);
    let cid = ClientOrderId::from_uuid(uuid);
    let (actor, tx) = actor_with(broker(UNKNOWN), &db);
    let task = spawn_actor(actor);

    let err = execute(&tx, request(uuid, 10)).await.unwrap_err();
    assert!(err.is_outcome_unknown());
    assert_eq!(state(&tx, cid).await, Some(OrderStatus::PendingNew));
    assert_eq!(db_status(&db, uuid).await, Some(OrderStatus::PendingNew));

    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn resolve_keeps_unfound_order_then_acknowledges_it_once_listed() {
    let db = db().await;
    let uuid = Uuid::from_u128(2);
    let cid = ClientOrderId::from_uuid(uuid);
    let b = broker(UNKNOWN);
    let (actor, tx) = actor_with(b.clone(), &db);
    let task = spawn_actor(actor);
    execute(&tx, request(uuid, 10)).await.unwrap_err();

    // Empty book: nothing is decided.
    assert_eq!(resolve(&tx).await, 1);
    assert_eq!(state(&tx, cid).await, Some(OrderStatus::PendingNew));

    // The book now lists it: acknowledged, broker id persisted, cancels reach it.
    *b.book.lock().await = vec![snapshot(uuid, "B9", OrderStatus::New)];
    assert_eq!(resolve(&tx).await, 0);
    assert_eq!(state(&tx, cid).await, Some(OrderStatus::New));
    assert_eq!(db_status(&db, uuid).await, Some(OrderStatus::New));
    let row = OrderStore::new(&db)
        .get_by_client_order_id(&uuid.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.broker_order_id.as_deref(), Some("B9"));

    let out = event(
        &tx,
        BrokerExecutionEvent::OrderCancelled {
            order_id: "B9".into(),
            reason: None,
        },
    )
    .await;
    assert!(matches!(out, BrokerEventOutcome::Cancelled { .. }));
    assert_eq!(state(&tx, cid).await, Some(OrderStatus::Cancelled));

    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn resolve_closes_an_unfilled_cancelled_order_found_in_the_book() {
    let db = db().await;
    let uuid = Uuid::from_u128(3);
    let cid = ClientOrderId::from_uuid(uuid);
    let b = broker(UNKNOWN);
    let (actor, tx) = actor_with(b.clone(), &db);
    let task = spawn_actor(actor);
    execute(&tx, request(uuid, 10)).await.unwrap_err();

    *b.book.lock().await = vec![snapshot(uuid, "B3", OrderStatus::Cancelled)];
    assert_eq!(resolve(&tx).await, 0);
    assert_eq!(state(&tx, cid).await, Some(OrderStatus::Cancelled));

    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn fill_for_an_unresolved_order_is_applied_and_clears_it() {
    let db = db().await;
    let uuid = Uuid::from_u128(4);
    let cid = ClientOrderId::from_uuid(uuid);
    let (actor, tx) = actor_with(broker(UNKNOWN), &db);
    let task = spawn_actor(actor);
    execute(&tx, request(uuid, 10)).await.unwrap_err();

    let out = event(&tx, BrokerExecutionEvent::Fill(fill(uuid, "B1:1", 10))).await;
    assert!(matches!(out, BrokerEventOutcome::FillApplied { .. }));
    assert_eq!(state(&tx, cid).await, Some(OrderStatus::Filled));
    assert_eq!(resolve(&tx).await, 0);
    let row = OrderStore::new(&db)
        .get_by_client_order_id(&uuid.to_string())
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.broker_order_id.as_deref(), Some("B1"));

    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn ordinary_rejection_still_rejects_and_is_not_tracked() {
    let db = db().await;
    let uuid = Uuid::from_u128(5);
    let cid = ClientOrderId::from_uuid(uuid);
    let (actor, tx) = actor_with(broker(REJECT), &db);
    let task = spawn_actor(actor);

    assert!(execute(&tx, request(uuid, 10)).await.is_err());
    assert_eq!(state(&tx, cid).await, Some(OrderStatus::Rejected));
    assert_eq!(db_status(&db, uuid).await, Some(OrderStatus::Rejected));
    assert_eq!(resolve(&tx).await, 0);

    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

#[tokio::test]
async fn restored_unacknowledged_orders_are_resolved() {
    let db = db().await;
    let uuid = Uuid::from_u128(6);
    let cid = ClientOrderId::from_uuid(uuid);
    let b = broker(OK);
    let (tx, rx) = mpsc::channel(64);
    let mut oms = OrderStateMachine::new();
    oms.register_order(tantra_ledger::oms::OrderEntry::new(
        cid,
        uuid,
        tantra_ledger::oms::platform_order_id(uuid),
        OrderStatus::PendingNew,
        Quantity::from_u64(10),
        Utc::now(),
    ))
    .unwrap();
    let actor = ExecutionActor::new(b.clone(), rx, None, None)
        .with_restored(oms, &[])
        .with_unresolved([(cid, ACCOUNT.to_string())])
        .with_order_persistence(&db);
    let task = spawn_actor(actor);
    *b.book.lock().await = vec![snapshot(uuid, "B6", OrderStatus::New)];
    assert_eq!(resolve(&tx).await, 0);
    assert_eq!(state(&tx, cid).await, Some(OrderStatus::New));

    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}

async fn fill_trade_ids(db: &Database) -> Vec<String> {
    let Database::Sqlite(pool) = db else {
        panic!("sqlite expected");
    };
    sqlx::query_scalar::<_, String>("SELECT trade_id FROM fills ORDER BY id ASC")
        .fetch_all(pool)
        .await
        .unwrap()
}

async fn notified(n: &Notify) -> bool {
    tokio::time::timeout(Duration::from_millis(200), n.notified())
        .await
        .is_ok()
}

#[tokio::test]
async fn failed_fill_persistence_is_retried_in_order_and_signals_only_its_account() {
    let db = db().await;
    let Database::Sqlite(pool) = &db else {
        panic!("sqlite expected");
    };
    let uuid = Uuid::from_u128(7);
    let mine = Arc::new(Notify::new());
    let other = Arc::new(Notify::new());
    let (tx, rx) = mpsc::channel(64);
    let actor = ExecutionActor::new(broker(OK), rx, None, None)
        .with_oms(OrderStateMachine::new())
        .with_order_persistence(&db)
        .with_fill_notifier(HashMap::from([
            (ACCOUNT.to_string(), mine.clone()),
            (OTHER.to_string(), other.clone()),
        ]));
    let task = spawn_actor(actor);
    execute(&tx, request(uuid, 100)).await.unwrap();

    sqlx::query(
        "CREATE TRIGGER fail_fills BEFORE INSERT ON fills \
         BEGIN SELECT RAISE(ABORT, 'disk full'); END",
    )
    .execute(pool)
    .await
    .unwrap();

    // Applied in the OMS, but not stored; the second queues behind the first.
    let a = event(&tx, BrokerExecutionEvent::Fill(fill(uuid, "B1:1", 10))).await;
    let b = event(&tx, BrokerExecutionEvent::Fill(fill(uuid, "B1:2", 20))).await;
    assert!(matches!(a, BrokerEventOutcome::FillApplied { .. }));
    assert!(matches!(b, BrokerEventOutcome::FillApplied { .. }));
    assert!(fill_trade_ids(&db).await.is_empty());
    assert!(!notified(&mine).await);

    sqlx::query("DROP TRIGGER fail_fills")
        .execute(pool)
        .await
        .unwrap();
    // Any message flushes the queue first.
    assert!(state(&tx, ClientOrderId::from_uuid(uuid)).await.is_some());
    assert_eq!(fill_trade_ids(&db).await, ["B1:1", "B1:2"]);
    assert!(notified(&mine).await);
    assert!(!notified(&other).await);

    tx.send(ExecutionMsg::Shutdown).await.unwrap();
    task.await.unwrap();
}
