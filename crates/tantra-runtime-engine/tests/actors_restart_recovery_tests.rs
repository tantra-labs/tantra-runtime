//! Gap 0052 verification: restart replays are deduplicated and a post-restart
//! cancel reaches the owning order.

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use chrono::{TimeZone, Utc};
use rust_decimal::Decimal;
use tantra_core::{
    ClientOrderId, Exchange, FillReport, InstrumentId, OrderAck, OrderRequest, OrderSide,
    OrderStatus, OrderType, Price, Quantity,
};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, ChannelExecutionStream, EventSource,
    OrderSnapshot, ReconcilingStream,
};
use tantra_ledger::oms::OrderStateMachine;
use tantra_runtime_engine::actors::{
    BrokerEventOutcome, ExecutionActor, ExecutionMsg, seed_stream, spawn_execution_pump,
};
use tantra_runtime_persistence::{
    Database, FillStore, OrderStore, SqlxOrderCorrelationStore, migrate, restore_oms,
};
use tokio::sync::{Mutex, mpsc, oneshot};
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const ACCOUNT: &str = "kite:main";

struct ScriptedBroker {
    book: Arc<Mutex<Vec<OrderSnapshot>>>,
}

#[async_trait]
impl BrokerExecutor for ScriptedBroker {
    fn name(&self) -> &str {
        "scripted"
    }
    async fn place_order(&self, req: OrderRequest) -> Result<OrderAck, BrokerError> {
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
        Ok(self.book.lock().await.clone())
    }
}

fn instr() -> InstrumentId {
    InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap()
}

fn price(s: &str) -> Price {
    Price::from_rupees(s).unwrap()
}

fn fill(uuid: Uuid, fill_id: &str, qty: u64, px: &str) -> FillReport {
    FillReport::new(
        fill_id,
        "B1",
        uuid,
        instr(),
        OrderSide::Buy,
        price(px),
        Quantity::from_u64(qty),
        "ALGO-1",
        Utc::now(),
        ACCOUNT,
    )
}

async fn get_order(
    tx: &mpsc::Sender<ExecutionMsg>,
    cid: ClientOrderId,
) -> Option<tantra_ledger::oms::OrderEntry> {
    let (r, rx) = oneshot::channel();
    tx.send(ExecutionMsg::GetOrder {
        client_order_id: cid,
        reply_to: r,
    })
    .await
    .unwrap();
    rx.await.unwrap()
}

async fn wait_for<F: Fn(&tantra_ledger::oms::OrderEntry) -> bool>(
    tx: &mpsc::Sender<ExecutionMsg>,
    cid: ClientOrderId,
    pred: F,
) -> tantra_ledger::oms::OrderEntry {
    tokio::time::timeout(Duration::from_secs(5), async {
        loop {
            if let Some(e) = get_order(tx, cid).await
                && pred(&e)
            {
                return e;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("timed out waiting for order state")
}

#[tokio::test(flavor = "multi_thread")]
async fn restart_replays_are_deduped_and_cancel_reaches_owner() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    let uuid = Uuid::from_u128(52);
    let cid = ClientOrderId::from_uuid(uuid);
    let book = Arc::new(Mutex::new(Vec::new()));
    let broker = Arc::new(ScriptedBroker { book: book.clone() });

    // ---- Phase 1 ----
    let (store, writer) = SqlxOrderCorrelationStore::load(&db, 1024, 64, Arc::new(Utc::now))
        .await
        .unwrap();
    let writer_task = tokio::spawn(writer.run());
    let (exec_tx, exec_rx) = mpsc::channel(64);
    let actor = ExecutionActor::new(broker.clone(), exec_rx, None, None)
        .with_oms(OrderStateMachine::new())
        .with_order_persistence(&db);
    let actor_task = tokio::spawn(actor.run());

    let (chan, sink) = ChannelExecutionStream::channel(64);
    let stream = ReconcilingStream::new(chan, broker.clone(), store.clone(), ACCOUNT);
    let cancel = CancellationToken::new();
    let pump = spawn_execution_pump(stream, ACCOUNT.to_string(), exec_tx.clone(), cancel.clone());

    let request = OrderRequest::with_id(
        uuid,
        instr(),
        OrderSide::Buy,
        OrderType::Limit(price("2850")),
        Quantity::from_u64(100),
        "ALGO-1",
    )
    .with_client_id(ACCOUNT);
    let (r, rx) = oneshot::channel();
    exec_tx
        .send(ExecutionMsg::ExecuteOrder {
            request,
            reply_to: r,
        })
        .await
        .unwrap();
    let ack = rx.await.unwrap().unwrap();
    assert_eq!(ack.order_id, "B1");

    sink.send(BrokerExecutionEvent::Fill(fill(uuid, "B1:40", 40, "2850")))
        .await
        .unwrap();
    wait_for(&exec_tx, cid, |e| {
        e.filled_quantity() == Quantity::from_u64(40)
    })
    .await;

    cancel.cancel();
    pump.await.unwrap().unwrap();
    exec_tx.send(ExecutionMsg::Shutdown).await.unwrap();
    actor_task.await.unwrap();
    drop(store);
    drop(sink);
    writer_task.await.unwrap().unwrap();

    // ---- Phase 2 (restart) ----
    let cutoff = Utc.with_ymd_and_hms(2000, 1, 1, 0, 0, 0).unwrap();
    let restored = restore_oms(&db, cutoff, 1024).await.unwrap();
    let seed = restored
        .seeds_for(ACCOUNT)
        .find(|s| s.broker_order_id == "B1")
        .expect("seed for B1");
    assert_eq!(seed.filled, Quantity::from_u64(40));

    let (store2, writer2) = SqlxOrderCorrelationStore::load(&db, 1024, 64, Arc::new(Utc::now))
        .await
        .unwrap();
    let writer2_task = tokio::spawn(writer2.run());

    *book.lock().await = vec![OrderSnapshot {
        order_id: "B1".to_string(),
        client_order_id: None,
        exchange_order_id: None,
        tag: None,
        instrument: instr(),
        side: OrderSide::Buy,
        order_type: OrderType::Limit(price("2850")),
        quantity: Quantity::from_u64(100),
        filled_quantity: Quantity::from_u64(60),
        price: Some(price("2850")),
        trigger_price: None,
        status: OrderStatus::Cancelled,
        product: None,
        timestamp: Utc::now(),
        average_price: Some(price("2852")),
    }];

    let (exec_tx, exec_rx) = mpsc::channel(64);
    let actor = ExecutionActor::new(broker.clone(), exec_rx, None, None)
        .with_restored(restored.oms.clone(), &restored.seeds)
        .with_order_persistence(&db);
    let actor_task = tokio::spawn(actor.run());

    let (chan, sink) = ChannelExecutionStream::channel(64);
    let mut stream = ReconcilingStream::new(chan, broker.clone(), store2.clone(), ACCOUNT);
    seed_stream(&mut stream, restored.seeds_for(ACCOUNT));
    let cancel = CancellationToken::new();
    let pump = spawn_execution_pump(stream, ACCOUNT.to_string(), exec_tx.clone(), cancel.clone());

    sink.send(BrokerExecutionEvent::Fill(fill(uuid, "B1:40", 40, "2850")))
        .await
        .unwrap();

    let entry = wait_for(&exec_tx, cid, |e| e.state() == OrderStatus::Cancelled).await;
    assert_eq!(entry.filled_quantity(), Quantity::from_u64(60));
    let ids: Vec<&str> = entry.exec_ids().iter().map(String::as_str).collect();
    assert_eq!(ids, vec!["B1:40", "B1:60"]);
    assert_eq!(entry.avg_fill_price(), Some(price("2852")));

    let orders = OrderStore::new(&db);
    let row = orders
        .get_by_client_order_id(&uuid.to_string())
        .await
        .unwrap()
        .expect("order row");
    assert_eq!(row.status, "cancelled");
    assert_eq!(
        row.filled_quantity.parse::<Decimal>().unwrap(),
        Decimal::from(60)
    );
    // Reconcile runs before the first live event, so the recovered fill's algo id can only
    // come from the restored seed (gap 0063 item 1). No trade book here: the price is an
    // estimate and is stored as such (item 2).
    let recovered = FillStore::new(&db)
        .get_by_trade_id("B1:60")
        .await
        .unwrap()
        .expect("recovered fill stored");
    assert_eq!(recovered.algo_id, "ALGO-1");
    assert_eq!(recovered.source, "reconciled_estimate");

    let (r, rx) = oneshot::channel();
    exec_tx
        .send(ExecutionMsg::BrokerEvent {
            account: ACCOUNT.to_string(),
            event: Box::new(BrokerExecutionEvent::Fill(fill(uuid, "B1:40", 40, "2850"))),
            source: EventSource::Stream,
            reply_to: Some(r),
        })
        .await
        .unwrap();
    assert!(matches!(
        rx.await.unwrap(),
        BrokerEventOutcome::FillDuplicate {
            state: OrderStatus::Cancelled,
            ..
        }
    ));

    cancel.cancel();
    pump.await.unwrap().unwrap();
    exec_tx.send(ExecutionMsg::Shutdown).await.unwrap();
    actor_task.await.unwrap();
    drop(store2);
    drop(sink);
    writer2_task.await.unwrap().unwrap();
}

#[tokio::test(flavor = "multi_thread")]
async fn cancel_for_unknown_broker_order_is_unattributed() {
    let broker = Arc::new(ScriptedBroker {
        book: Arc::new(Mutex::new(Vec::new())),
    });
    let (exec_tx, exec_rx) = mpsc::channel(8);
    let actor = ExecutionActor::new(broker, exec_rx, None, None).with_oms(OrderStateMachine::new());
    let actor_task = tokio::spawn(actor.run());

    let (r, rx) = oneshot::channel();
    exec_tx
        .send(ExecutionMsg::BrokerEvent {
            account: ACCOUNT.to_string(),
            event: Box::new(BrokerExecutionEvent::OrderCancelled {
                order_id: "ZZZ".to_string(),
                reason: None,
            }),
            source: EventSource::Stream,
            reply_to: Some(r),
        })
        .await
        .unwrap();
    assert_eq!(
        rx.await.unwrap(),
        BrokerEventOutcome::Unattributed {
            broker_order_id: Some("ZZZ".to_string())
        }
    );
    exec_tx.send(ExecutionMsg::Shutdown).await.unwrap();
    actor_task.await.unwrap();
}

/// Review regression: a fill whose client id disagrees with the account's
/// broker-order index is refused instead of moving another order.
#[tokio::test]
async fn fill_with_mismatched_client_id_is_unattributed() {
    let broker = Arc::new(ScriptedBroker {
        book: Arc::new(Mutex::new(Vec::new())),
    });
    let (exec_tx, exec_rx) = mpsc::channel(8);
    let actor = ExecutionActor::new(broker, exec_rx, None, None).with_oms(OrderStateMachine::new());
    let actor_task = tokio::spawn(actor.run());
    let instrument = InstrumentId::try_new(Exchange::Nse, "RELIANCE").unwrap();
    let owner = Uuid::from_u128(1);

    // Place the owner's order; the scripted broker acks it as "B1".
    let req = OrderRequest::with_id(
        owner,
        instrument.clone(),
        OrderSide::Buy,
        OrderType::Limit(Price::from_rupees("2850").unwrap()),
        Quantity::from_u64(10),
        "ALGO-1",
    )
    .with_client_id(ACCOUNT);
    let (r, rx) = oneshot::channel();
    exec_tx
        .send(ExecutionMsg::ExecuteOrder {
            request: req,
            reply_to: r,
        })
        .await
        .unwrap();
    assert_eq!(rx.await.unwrap().unwrap().order_id, "B1");

    // A fill on "B1" claiming a different client order.
    let stray = FillReport::new(
        "B1:5",
        "B1",
        Uuid::from_u128(2),
        instrument,
        OrderSide::Buy,
        Price::from_rupees("2850").unwrap(),
        Quantity::from_u64(5),
        "ALGO-1",
        Utc::now(),
        ACCOUNT,
    );
    let (r, rx) = oneshot::channel();
    exec_tx
        .send(ExecutionMsg::BrokerEvent {
            account: ACCOUNT.to_string(),
            event: Box::new(BrokerExecutionEvent::Fill(stray)),
            source: EventSource::Stream,
            reply_to: Some(r),
        })
        .await
        .unwrap();
    assert_eq!(
        rx.await.unwrap(),
        BrokerEventOutcome::Unattributed {
            broker_order_id: Some("B1".to_string())
        }
    );

    let (r, rx) = oneshot::channel();
    exec_tx
        .send(ExecutionMsg::GetOrder {
            client_order_id: ClientOrderId::from_uuid(owner),
            reply_to: r,
        })
        .await
        .unwrap();
    let entry = rx.await.unwrap().expect("owner order");
    assert_eq!(entry.filled_quantity(), Quantity::ZERO);
    exec_tx.send(ExecutionMsg::Shutdown).await.unwrap();
    actor_task.await.unwrap();
}

/// Gap 0063: an estimated fill is stored with its provenance. The audit ledger is not wired
/// in this harness, so only the fills row is asserted (the `fill_estimated` audit row is not).
#[tokio::test(flavor = "multi_thread")]
async fn estimated_fill_is_stored_with_reconciled_estimate_source() {
    let db = Database::connect("sqlite::memory:").await.unwrap();
    migrate(&db).await.unwrap();
    let uuid = Uuid::from_u128(64);
    let broker = Arc::new(ScriptedBroker {
        book: Arc::new(Mutex::new(Vec::new())),
    });
    let (exec_tx, exec_rx) = mpsc::channel(64);
    let actor = ExecutionActor::new(broker, exec_rx, None, None)
        .with_oms(OrderStateMachine::new())
        .with_order_persistence(&db);
    let actor_task = tokio::spawn(actor.run());
    let request = OrderRequest::with_id(
        uuid,
        instr(),
        OrderSide::Buy,
        OrderType::Limit(price("2850")),
        Quantity::from_u64(100),
        "ALGO-1",
    )
    .with_client_id(ACCOUNT);
    let (r, rx) = oneshot::channel();
    exec_tx
        .send(ExecutionMsg::ExecuteOrder {
            request,
            reply_to: r,
        })
        .await
        .unwrap();
    rx.await.unwrap().unwrap();

    let (r, rx) = oneshot::channel();
    exec_tx
        .send(ExecutionMsg::BrokerEvent {
            account: ACCOUNT.to_string(),
            event: Box::new(BrokerExecutionEvent::Fill(fill(uuid, "B1:est", 40, "2850"))),
            source: EventSource::ReconciledEstimate,
            reply_to: Some(r),
        })
        .await
        .unwrap();
    assert!(matches!(
        rx.await.unwrap(),
        BrokerEventOutcome::FillApplied { .. }
    ));
    let row = FillStore::new(&db)
        .get_by_trade_id("B1:est")
        .await
        .unwrap()
        .expect("fill stored");
    assert_eq!(row.source, "reconciled_estimate");

    exec_tx.send(ExecutionMsg::Shutdown).await.unwrap();
    actor_task.await.unwrap();
}
