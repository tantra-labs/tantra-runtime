//! Execution actor managing broker order placement, status queries, retries, and fills.

use chrono::Utc;
use std::sync::Arc;
use std::time::Instant;
use tantra_core::ClientOrderId;
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, RateLimitedBroker, RiskGatedExecutor,
};
use tantra_ledger::oms::{FillOutcome, OrderEntry, OrderStateMachine, OrderStatus};
use tantra_runtime_persistence::{
    Database, FillStore, KnownOrderSeed, OrderStore, SqliteAuditLedger,
};
use tokio::sync::mpsc;
use tracing::{debug, info, warn};
use uuid::Uuid;

use crate::broker_events::{BrokerEventOutcome, BrokerOrderIndex, DEFAULT_BROKER_INDEX_CAPACITY};
use crate::messages::{ActorStatus, ExecutionMsg, RiskMsg, StrategyMsg};
use crate::metrics::MetricsCollector;
use crate::tracing_spans::{
    span_actor_process_message, span_broker_acked, span_broker_submitted, span_cancelled,
    span_execution_dispatch_wire,
};

/// Execution actor interfacing with broker adapters.
pub struct ExecutionActor {
    broker: Arc<dyn BrokerExecutor>,
    rx: mpsc::Receiver<ExecutionMsg>,
    risk_tx: Option<mpsc::Sender<RiskMsg>>,
    #[allow(dead_code)]
    strategy_tx: Option<mpsc::Sender<StrategyMsg>>,
    status: ActorStatus,
    metrics: Option<Arc<MetricsCollector>>,
    audit_ledger: Option<Arc<SqliteAuditLedger>>,
    /// Optional OMS for idempotency and fill reconciliation
    oms: Option<OrderStateMachine>,
    /// `(account, broker_order_id) -> ClientOrderId` index for broker events.
    broker_index: BrokerOrderIndex,
    /// Optional durable order/fill write-through.
    orders_db: Option<(OrderStore, FillStore)>,
}

fn is_terminal(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Filled | OrderStatus::Cancelled | OrderStatus::Rejected | OrderStatus::Expired
    )
}

impl ExecutionActor {
    /// Create a new execution actor with attached broker adapter.
    pub fn new(
        broker: Arc<dyn BrokerExecutor>,
        rx: mpsc::Receiver<ExecutionMsg>,
        risk_tx: Option<mpsc::Sender<RiskMsg>>,
        strategy_tx: Option<mpsc::Sender<StrategyMsg>>,
    ) -> Self {
        Self {
            broker,
            rx,
            risk_tx,
            strategy_tx,
            status: ActorStatus::Starting,
            metrics: None,
            audit_ledger: None,
            oms: None,
            broker_index: BrokerOrderIndex::new(DEFAULT_BROKER_INDEX_CAPACITY),
            orders_db: None,
        }
    }

    /// Attach a restored OMS and index its broker order ids.
    pub fn with_restored(mut self, oms: OrderStateMachine, seeds: &[KnownOrderSeed]) -> Self {
        self.oms = Some(oms);
        for seed in seeds {
            if !self
                .broker_index
                .insert(&seed.account, &seed.broker_order_id, seed.client_order_id)
            {
                warn!(broker_order_id = %seed.broker_order_id, "broker order index full; seed skipped");
            }
        }
        self
    }

    /// Write orders and fills through to the durable stores.
    pub fn with_order_persistence(mut self, db: &Database) -> Self {
        self.orders_db = Some((OrderStore::new(db), FillStore::new(db)));
        self
    }

    fn record_error(&self, kind: &str) {
        if let Some(ref m) = self.metrics {
            m.record_actor_error("execution", kind);
        }
    }

    /// Index `(account, broker_order_id) -> cid`; a full index is logged and
    /// counted, since later cancels/rejects for the order then go unattributed.
    fn index_order(&mut self, account: &str, broker_order_id: &str, cid: ClientOrderId) {
        if !self.broker_index.insert(account, broker_order_id, cid) {
            warn!(%broker_order_id, "broker order index full; entry skipped");
            self.record_error("broker_index_full");
        }
    }

    fn persist_failed(&self, what: &str, e: &dyn std::fmt::Display) {
        warn!(error = %e, "order persistence failed: {what}");
        self.record_error("order_persistence_error");
    }

    /// Move the durable row to `to` using its current status as the CAS source.
    async fn persist_transition(&self, cid: ClientOrderId, to: OrderStatus) {
        let Some((orders, _)) = &self.orders_db else {
            return;
        };
        let key = cid.as_uuid().to_string();
        let row = match orders.get_by_client_order_id(&key).await {
            Ok(r) => r,
            Err(e) => {
                self.persist_failed("read order", &e);
                return;
            }
        };
        let Some(from) = row.and_then(|r| r.status()) else {
            return;
        };
        if from == to
            || is_terminal(from)
            || (to == OrderStatus::New && from != OrderStatus::PendingNew)
        {
            return;
        }
        if let Err(e) = orders.update_status(&key, from, to, Utc::now()).await {
            self.persist_failed("update status", &e);
        }
    }

    async fn persist_attach(&self, cid: ClientOrderId, broker_order_id: &str) {
        let Some((orders, _)) = &self.orders_db else {
            return;
        };
        let key = cid.as_uuid().to_string();
        if let Err(e) = orders
            .attach_broker_order_id(&key, broker_order_id, Utc::now())
            .await
        {
            self.persist_failed("attach broker id", &e);
        }
    }

    /// Persist a broker fill (with its fee breakdown) when a database is attached.
    async fn persist_fill(&self, fill: &tantra_core::FillReport, now: chrono::DateTime<Utc>) {
        let Some((_, fills)) = &self.orders_db else {
            return;
        };
        let fee_json = match &fill.fee_breakdown {
            Some(b) => serde_json::to_string(b),
            None => Ok("{}".to_string()),
        };
        match fee_json {
            Ok(j) => {
                if let Err(e) = fills.insert(fill, &j, now).await {
                    self.persist_failed("insert fill", &e);
                }
            }
            Err(e) => self.persist_failed("serialize fee breakdown", &e),
        }
    }

    async fn handle_broker_event(
        &mut self,
        account: &str,
        event: BrokerExecutionEvent,
    ) -> BrokerEventOutcome {
        let now = Utc::now();
        if self.oms.is_none() {
            return BrokerEventOutcome::NoOms;
        }
        match event {
            BrokerExecutionEvent::Fill(fill) => {
                let cid = fill.client_order_id;
                // A broker order id this account already maps to another
                // client order must not move that order.
                if let Some(owner) = self.broker_index.get(account, &fill.order_id)
                    && owner != cid
                {
                    warn!(broker_order_id = %fill.order_id, %owner, fill_cid = %cid, "fill client id disagrees with broker order index");
                    self.record_error("broker_event_unattributed");
                    return BrokerEventOutcome::Unattributed {
                        broker_order_id: Some(fill.order_id),
                    };
                }
                let res = match self.oms.as_mut() {
                    Some(oms) => oms.process_fill(&fill, now),
                    None => return BrokerEventOutcome::NoOms,
                };
                match res {
                    Ok(FillOutcome::Applied { state, .. }) => {
                        self.index_order(account, &fill.order_id, cid);
                        self.persist_fill(&fill, now).await;
                        if is_terminal(state) {
                            self.broker_index.remove(account, &fill.order_id);
                        }
                        BrokerEventOutcome::FillApplied {
                            client_order_id: cid,
                            state,
                        }
                    }
                    Ok(FillOutcome::LateFill {
                        state,
                        filled_quantity,
                    }) => {
                        // Cancel-vs-fill race: the OMS accounted for the fill
                        // (quantity, VWAP, fees) but the terminal state stays.
                        // Persist it so a restart dedupes a broker replay.
                        warn!(fill_id = %fill.fill_id, ?state, "late fill on terminal order");
                        self.persist_fill(&fill, now).await;
                        BrokerEventOutcome::FillLate {
                            client_order_id: cid,
                            state,
                            filled_quantity,
                        }
                    }
                    Ok(FillOutcome::Duplicate { state }) => {
                        debug!(fill_id = %fill.fill_id, "duplicate broker fill ignored");
                        BrokerEventOutcome::FillDuplicate {
                            client_order_id: cid,
                            state,
                        }
                    }
                    Err(error) => {
                        warn!(%error, "OMS refused broker fill");
                        self.record_error("broker_fill_error");
                        BrokerEventOutcome::Failed {
                            client_order_id: cid,
                            error,
                        }
                    }
                }
            }
            BrokerExecutionEvent::OrderAck(ack) => {
                let cid = ack.client_order_id;
                if cid.is_nil() {
                    return BrokerEventOutcome::Unattributed {
                        broker_order_id: Some(ack.order_id),
                    };
                }
                self.index_order(account, &ack.order_id, cid);
                let res = match self.oms.as_mut() {
                    Some(oms) => oms.acknowledge_order(&cid, now),
                    None => return BrokerEventOutcome::NoOms,
                };
                match res {
                    Ok(state) => {
                        self.persist_attach(cid, &ack.order_id).await;
                        self.persist_transition(cid, OrderStatus::New).await;
                        BrokerEventOutcome::Acknowledged {
                            client_order_id: cid,
                            state,
                        }
                    }
                    Err(error) => {
                        warn!(%error, client_order_id = %cid, "OMS refused broker ack");
                        self.record_error("broker_ack_error");
                        BrokerEventOutcome::Failed {
                            client_order_id: cid,
                            error,
                        }
                    }
                }
            }
            BrokerExecutionEvent::OrderCancelled { order_id, .. } => {
                self.finish_order(account, order_id, true, now).await
            }
            BrokerExecutionEvent::OrderRejected { order_id, .. } => match order_id {
                Some(id) => self.finish_order(account, id, false, now).await,
                None => {
                    warn!("broker rejection without order id");
                    self.record_error("broker_event_unattributed");
                    BrokerEventOutcome::Unattributed {
                        broker_order_id: None,
                    }
                }
            },
            BrokerExecutionEvent::Unmatched(u) => {
                warn!(order_id = %u.order_id, "unmatched broker order update");
                self.record_error("broker_event_unattributed");
                BrokerEventOutcome::Unattributed {
                    broker_order_id: Some(u.order_id),
                }
            }
        }
    }

    /// Cancel (`cancel == true`) or reject the order owning `broker_order_id`.
    async fn finish_order(
        &mut self,
        account: &str,
        broker_order_id: String,
        cancel: bool,
        now: chrono::DateTime<Utc>,
    ) -> BrokerEventOutcome {
        let Some(cid) = self.broker_index.get(account, &broker_order_id) else {
            warn!(%broker_order_id, "broker event for unknown order");
            self.record_error("broker_event_unattributed");
            return BrokerEventOutcome::Unattributed {
                broker_order_id: Some(broker_order_id),
            };
        };
        let res = match self.oms.as_mut() {
            Some(oms) => {
                if cancel {
                    oms.cancel_order(&cid, now)
                } else {
                    oms.reject_order(&cid, now)
                }
            }
            None => return BrokerEventOutcome::NoOms,
        };
        match res {
            Ok(_) => {
                self.broker_index.remove(account, &broker_order_id);
                let to = if cancel {
                    OrderStatus::Cancelled
                } else {
                    OrderStatus::Rejected
                };
                self.persist_transition(cid, to).await;
                if cancel {
                    BrokerEventOutcome::Cancelled {
                        client_order_id: cid,
                    }
                } else {
                    BrokerEventOutcome::Rejected {
                        client_order_id: cid,
                    }
                }
            }
            Err(error) => {
                warn!(%error, client_order_id = %cid, %broker_order_id, "OMS refused broker cancel/reject");
                self.record_error("broker_event_error");
                BrokerEventOutcome::Failed {
                    client_order_id: cid,
                    error,
                }
            }
        }
    }

    /// Attach Prometheus metrics collector.
    pub fn with_metrics(mut self, metrics: Arc<MetricsCollector>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Attach SEBI SQLite audit ledger.
    pub fn with_audit_ledger(mut self, audit_ledger: Arc<SqliteAuditLedger>) -> Self {
        self.audit_ledger = Some(audit_ledger);
        self
    }

    /// Attach Order State Machine for idempotency and fill reconciliation.
    pub fn with_oms(mut self, oms: OrderStateMachine) -> Self {
        self.oms = Some(oms);
        self
    }

    /// Compose the injected broker with the canonical `tantra-exec` wrapping
    /// stack: [`RiskGatedExecutor`] (mandatory pre-trade SEBI gate) over
    /// [`RateLimitedBroker`] (per-broker token bucket).
    ///
    /// Every `ExecuteOrder` then flows `RiskGate → rate limiter → broker`:
    /// orders refused by the risk engine never touch the broker network, and
    /// every outbound call is metered against the broker's documented preset
    /// (e.g. Kite 3 order-calls/s). Fill/cancel bookkeeping stays on the actor.
    ///
    /// Pre-trade gating also runs upstream in the `RiskActor`; this wrapper is
    /// defense in depth at the wire boundary.
    pub fn with_exec_stack(
        mut self,
        risk_engine: tantra_risk::SharedRiskEngine,
    ) -> Result<Self, BrokerError> {
        let inner: Arc<dyn BrokerExecutor> = self.broker.clone();
        let rate_limited = RateLimitedBroker::preset(inner)?;
        let gated = RiskGatedExecutor::new(rate_limited, risk_engine);
        self.broker = Arc::new(gated);
        Ok(self)
    }

    /// Access broker adapter name.
    pub fn broker_name(&self) -> &str {
        self.broker.name()
    }

    /// Run the execution actor event loop.
    pub async fn run(mut self) -> ActorStatus {
        info!(broker = self.broker.name(), "ExecutionActor starting");
        self.status = ActorStatus::Running;

        while let Some(msg) = self.rx.recv().await {
            if matches!(msg, ExecutionMsg::Shutdown) {
                info!("ExecutionActor received shutdown signal; entering draining state");
                self.status = ActorStatus::Draining;
                while let Ok(in_flight) = self.rx.try_recv() {
                    if matches!(in_flight, ExecutionMsg::Shutdown) {
                        continue;
                    }
                    self.process_msg(in_flight).await;
                }
                break;
            }
            self.process_msg(msg).await;
        }

        self.status = ActorStatus::Stopped;
        info!("ExecutionActor stopped cleanly after drain");
        self.status
    }

    async fn process_msg(&mut self, msg: ExecutionMsg) {
        let start = Instant::now();
        let msg_kind = match &msg {
            ExecutionMsg::ExecuteOrder { .. } => "execute_order",
            ExecutionMsg::CancelOrder { .. } => "cancel_order",
            ExecutionMsg::QueryStatus { .. } => "query_status",
            ExecutionMsg::RiskBreachEvent(_) => "risk_breach_event",
            ExecutionMsg::BrokerEvent { .. } => "broker_event",
            ExecutionMsg::GetOrder { .. } => "get_order",
            ExecutionMsg::Shutdown => "shutdown",
        };
        let proc_span = span_actor_process_message("execution", msg_kind, None);
        let _enter_proc = proc_span.enter();

        match msg {
            ExecutionMsg::ExecuteOrder { request, reply_to } => {
                let wire_span = span_execution_dispatch_wire(
                    &request,
                    self.broker.name(),
                    request.trace_context.as_ref(),
                );
                let _enter_wire = wire_span.enter();

                // 0. OMS: Check idempotency and register order
                if let Some(ref mut oms) = self.oms {
                    let client_order_id = request.client_order_id;
                    // Check if client_order_id is already registered
                    if let Err(e) = oms.check_idempotency(&client_order_id) {
                        let _ = reply_to.send(Err(crate::messages::BrokerError::InvalidRequest(
                            format!("Idempotency check failed: {}", e),
                        )));
                        return;
                    }
                    // Register the order in the OMS
                    let order_id =
                        tantra_ledger::oms::platform_order_id(request.client_order_id.as_uuid());
                    let entry = OrderEntry::new(
                        client_order_id,
                        request.client_order_id.as_uuid(),
                        order_id,
                        OrderStatus::PendingNew,
                        request.quantity,
                        Utc::now(),
                    );
                    let _ = oms.register_order(entry);
                }

                // 0b. Durable write-through BEFORE dispatch (fail closed)
                if let Some((orders, _)) = &self.orders_db
                    && let Err(e) = orders.upsert(&request, Utc::now()).await
                {
                    self.record_error("order_persistence_error");
                    let _ = reply_to.send(Err(BrokerError::InvalidRequest(format!(
                        "order persistence failed: {e}"
                    ))));
                    return;
                }

                // 1. Structured tracing span: BrokerSubmitted
                let submit_span = span_broker_submitted(&request, self.broker.name());
                let _enter = submit_span.enter();

                // 2. Persist order attempt in SEBI audit ledger
                if let Some(ref audit) = self.audit_ledger {
                    let _ = audit.record_order_attempt(&request).await;
                }

                // 3. Dispatch to broker adapter with latency timer
                let dispatch_start = Instant::now();
                let res = self.broker.place_order(request.clone()).await;
                let dispatch_duration = dispatch_start.elapsed();
                let dispatch_duration_us = dispatch_duration.as_micros() as u64;

                match &res {
                    Ok(ack) => {
                        // Structured tracing span: BrokerAcked
                        let ack_span = span_broker_acked(&request, ack, dispatch_duration_us);
                        let _enter_ack = ack_span.enter();

                        if let Some(ref m) = self.metrics {
                            m.record_broker_dispatch(
                                &request,
                                self.broker.name(),
                                dispatch_duration,
                                true,
                            );
                        }

                        if let Some(ref audit) = self.audit_ledger {
                            let _ = audit
                                .record_broker_ack(&request, ack, dispatch_duration_us)
                                .await;
                        }

                        let cid = request.client_order_id;
                        if let Some(ref mut oms) = self.oms
                            && let Err(e) = oms.acknowledge_order(&cid, Utc::now())
                        {
                            warn!(error = %e, "OMS acknowledge failed");
                        }
                        self.index_order(request.client_id_str(), &ack.order_id, cid);
                        self.persist_attach(cid, &ack.order_id).await;
                        self.persist_transition(cid, OrderStatus::New).await;
                    }
                    Err(_e) => {
                        if let Some(ref m) = self.metrics {
                            m.record_broker_dispatch(
                                &request,
                                self.broker.name(),
                                dispatch_duration,
                                false,
                            );
                            m.record_actor_error("execution", "broker_dispatch_error");
                        }

                        let cid = request.client_order_id;
                        if let Some(ref mut oms) = self.oms
                            && let Err(e) = oms.reject_order(&cid, Utc::now())
                        {
                            warn!(error = %e, "OMS reject failed");
                        }
                        self.persist_transition(cid, OrderStatus::Rejected).await;
                    }
                }

                // Convert execution::BrokerError to messages::BrokerError for the reply channel
                let _ = reply_to.send(res);
            }

            ExecutionMsg::CancelOrder {
                order_id,
                algo_id,
                reply_to,
            } => {
                let cancel_start = Instant::now();
                let res = self.broker.cancel_order(&order_id).await;
                let cancel_duration_us = cancel_start.elapsed().as_micros() as u64;

                if res.is_ok() {
                    let correlation_id = Uuid::new_v4();
                    let cancel_span = span_cancelled(
                        &algo_id,
                        "default",
                        correlation_id,
                        &order_id,
                        "unknown",
                        cancel_duration_us,
                    );
                    let _enter = cancel_span.enter();

                    if let Some(ref audit) = self.audit_ledger {
                        let _ = audit
                            .record_cancellation(
                                &algo_id,
                                "default",
                                correlation_id,
                                &order_id,
                                "unknown",
                                "user_requested",
                                cancel_duration_us,
                            )
                            .await;
                    }

                    if let Some(ref risk_tx) = self.risk_tx {
                        let _ = risk_tx
                            .send(RiskMsg::RecordCancellation {
                                algo_id: algo_id.clone(),
                            })
                            .await;
                    }
                } else if let Some(ref m) = self.metrics {
                    m.record_actor_error("execution", "broker_cancel_error");
                }

                let _ = reply_to.send(res);
            }

            ExecutionMsg::QueryStatus { order_id, reply_to } => {
                let res = self.broker.get_order_status(&order_id).await;
                let _ = reply_to.send(res);
            }

            ExecutionMsg::RiskBreachEvent(breach) => {
                if let Some(ref audit) = self.audit_ledger {
                    let pers_breach = tantra_runtime_persistence::RiskBreachEvent {
                        ts: breach.ts,
                        algo_id: breach.algo_id,
                        instrument: breach.instrument,
                        refusal_reason: breach.refusal_reason,
                        rule_code: breach.rule_code,
                        eval_duration_us: breach.eval_duration_us,
                        requested_qty: breach.requested_qty,
                        requested_price: breach.requested_price,
                    };
                    let _ = audit.record_risk_breach_event(&pers_breach).await;
                }
            }

            ExecutionMsg::BrokerEvent {
                account,
                event,
                source,
                reply_to,
            } => {
                debug!(?source, %account, "broker event");
                let outcome = self.handle_broker_event(&account, *event).await;
                if let Some(tx) = reply_to {
                    let _ = tx.send(outcome);
                }
            }

            ExecutionMsg::GetOrder {
                client_order_id,
                reply_to,
            } => {
                let entry = self
                    .oms
                    .as_ref()
                    .and_then(|o| o.entry(&client_order_id).cloned());
                let _ = reply_to.send(entry);
            }

            ExecutionMsg::Shutdown => {}
        }

        if let Some(ref m) = self.metrics {
            m.record_actor_latency("execution", start.elapsed());
        }
    }
}
