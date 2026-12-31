//! Execution actor managing broker order placement, status queries, retries, and fills.

use chrono::Utc;
use std::collections::{BTreeMap, HashMap, VecDeque};
use std::sync::Arc;
use std::time::Instant;
use tantra_core::ClientOrderId;
use tantra_exec_core::audit::{AuditEvent, AuditSink};
use tantra_exec_core::{
    BrokerError, BrokerExecutionEvent, BrokerExecutor, RateLimitedBroker, RiskGatedExecutor,
    UnmatchedReason,
};
use tantra_ledger::oms::{FillOutcome, OrderEntry, OrderStateMachine, OrderStatus};
use tantra_risk::SharedRiskEngine;
use tantra_runtime_persistence::{Database, FillStore, FillStoreError, KnownOrderSeed, OrderStore};
use tokio::sync::{Notify, mpsc};
use tracing::{debug, error, info, warn};
use uuid::Uuid;

use crate::actors::broker_events::{
    BrokerEventOutcome, BrokerOrderIndex, DEFAULT_BROKER_INDEX_CAPACITY,
};
use crate::actors::halt::halt_until_operator;
use crate::actors::messages::{ActorStatus, ExecutionMsg, OrderArchiveError, RiskMsg, StrategyMsg};
use crate::actors::metrics::MetricsCollector;
use crate::actors::tracing_spans::{
    span_actor_process_message, span_broker_acked, span_broker_submitted, span_cancelled,
    span_execution_dispatch_wire,
};
use tantra_ledger::oms::OMS_SNAPSHOT_SCHEMA_VERSION;
use tantra_runtime_persistence::{ArchiveKind, DayEndArchiveStore};

/// Bound on audit writes awaiting retry after a post-dispatch audit failure.
pub const AUDIT_RETRY_CAPACITY: usize = 1024;

/// Bound on fills awaiting a database retry.
pub const FILL_RETRY_CAPACITY: usize = 4096;

/// Bound on orders whose submission outcome is unknown.
pub const UNRESOLVED_ORDER_CAPACITY: usize = 1024;

/// A fill whose persistence failed, kept (with its account) for ordered retry.
struct PendingFill {
    account: String,
    fill: Box<tantra_core::FillReport>,
    at: chrono::DateTime<Utc>,
    source: tantra_exec_core::EventSource,
}

/// Outcome of one attempt to store a fill.
enum FillStored {
    Stored,
    Retry,
    Dropped,
}

/// Cached order attribution fields preserved for regulatory cancellation audit records.
struct OrderAuditMeta {
    client_order_id: ClientOrderId,
    client_id: String,
    instrument: String,
    instrument_id: tantra_core::InstrumentId,
}

/// Execution actor interfacing with broker adapters.
pub struct ExecutionActor {
    broker: Arc<dyn BrokerExecutor>,
    rx: mpsc::Receiver<ExecutionMsg>,
    risk_tx: Option<mpsc::Sender<RiskMsg>>,
    #[allow(dead_code)]
    strategy_tx: Option<mpsc::Sender<StrategyMsg>>,
    status: ActorStatus,
    metrics: Option<Arc<MetricsCollector>>,
    audit_ledger: Option<Arc<dyn AuditSink>>,
    /// Optional OMS for idempotency and fill reconciliation
    oms: Option<OrderStateMachine>,
    /// `(account, broker_order_id) -> ClientOrderId` index for broker events.
    broker_index: BrokerOrderIndex,
    /// Bounded FIFO metadata cache `broker_order_id -> (client_order_id, client_id, instrument)`.
    order_audit_meta: HashMap<String, OrderAuditMeta>,
    order_audit_meta_order: VecDeque<String>,
    /// Optional durable order/fill write-through.
    orders_db: Option<(OrderStore, FillStore)>,
    /// Failed post-dispatch audit writes awaiting retry (bounded by [`AUDIT_RETRY_CAPACITY`]).
    audit_retry: VecDeque<AuditEvent>,
    /// Day-end archive for terminal orders (store, scope).
    order_archive: Option<(DayEndArchiveStore, String)>,
    /// Orders sent to the broker whose outcome is unknown, with their account.
    unresolved: BTreeMap<ClientOrderId, String>,
    /// Fills that failed to persist, oldest first (bounded by [`FILL_RETRY_CAPACITY`]).
    fill_retry: VecDeque<PendingFill>,
    /// Per-account signal raised after a fill is durably stored.
    fill_notifiers: HashMap<String, Arc<Notify>>,
    /// Engine to halt when the books can no longer be trusted to match the broker.
    halt: Option<SharedRiskEngine>,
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
            order_audit_meta: HashMap::new(),
            order_audit_meta_order: VecDeque::new(),
            orders_db: None,
            audit_retry: VecDeque::new(),
            order_archive: None,
            unresolved: BTreeMap::new(),
            fill_retry: VecDeque::new(),
            fill_notifiers: HashMap::new(),
            halt: None,
        }
    }

    /// Halt trading on this engine, until an operator resumes it, whenever a broker fill
    /// cannot be recorded or an order can no longer be tracked: from then on the recorded
    /// position may differ from the broker's. Attach before [`Self::with_unresolved`].
    pub fn with_halt(mut self, risk: SharedRiskEngine) -> Self {
        self.halt = Some(risk);
        self
    }

    fn halt_untrusted(&self, what: std::fmt::Arguments<'_>) {
        if let Some(risk) = &self.halt {
            halt_until_operator(
                risk,
                format!("live execution: {what}; check the position at the broker"),
                Utc::now(),
            );
        }
    }

    /// Track orders (typically `RestoredOms::unacknowledged`) whose broker
    /// outcome must be resolved with [`ExecutionMsg::ResolveUnknownOrders`].
    pub fn with_unresolved(
        mut self,
        orders: impl IntoIterator<Item = (ClientOrderId, String)>,
    ) -> Self {
        for (cid, account) in orders {
            self.add_unresolved(cid, account);
        }
        self
    }

    /// Notify the account's feeder after each fill is durably stored.
    pub fn with_fill_notifier(mut self, notifiers: HashMap<String, Arc<Notify>>) -> Self {
        self.fill_notifiers = notifiers;
        self
    }

    /// Orders whose submission outcome is still unknown.
    pub fn unresolved_orders(&self) -> usize {
        self.unresolved.len()
    }

    fn add_unresolved(&mut self, cid: ClientOrderId, account: String) {
        if self.unresolved.len() >= UNRESOLVED_ORDER_CAPACITY && !self.unresolved.contains_key(&cid)
        {
            error!(client_order_id = %cid, "unresolved order set full; order not tracked");
            self.record_error("order_outcome_unknown_overflow");
            self.halt_untrusted(format_args!(
                "order {cid} has an unknown outcome and cannot be tracked"
            ));
            return;
        }
        self.unresolved.insert(cid, account);
    }

    /// Attach the day-end archive that receives terminal orders.
    pub fn with_order_archive(
        mut self,
        store: DayEndArchiveStore,
        scope: impl Into<String>,
    ) -> Self {
        self.order_archive = Some((store, scope.into()));
        self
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

    fn remember_order_audit_meta(
        &mut self,
        broker_order_id: &str,
        client_order_id: ClientOrderId,
        client_id: &str,
        instrument: &tantra_core::InstrumentId,
    ) {
        if !self.order_audit_meta.contains_key(broker_order_id) {
            while self.order_audit_meta_order.len() >= DEFAULT_BROKER_INDEX_CAPACITY {
                let Some(oldest) = self.order_audit_meta_order.pop_front() else {
                    break;
                };
                self.order_audit_meta.remove(&oldest);
            }
            self.order_audit_meta_order
                .push_back(broker_order_id.to_string());
        }
        self.order_audit_meta.insert(
            broker_order_id.to_string(),
            OrderAuditMeta {
                client_order_id,
                client_id: client_id.to_string(),
                instrument: instrument.to_string(),
                instrument_id: instrument.clone(),
            },
        );
    }

    fn lookup_order_audit_meta(&self, broker_order_id: &str) -> (Option<Uuid>, String, String) {
        if let Some(meta) = self.order_audit_meta.get(broker_order_id) {
            return (
                Some(meta.client_order_id.as_uuid()),
                meta.client_id.clone(),
                meta.instrument.clone(),
            );
        }
        if let Some((account, cid)) = self.broker_index.find_by_broker_order_id(broker_order_id) {
            let _ = self.oms.as_ref().and_then(|oms| oms.entry(&cid));
            return (
                Some(cid.as_uuid()),
                account.to_string(),
                "unattributed".to_string(),
            );
        }
        (None, "unattributed".to_string(), "unattributed".to_string())
    }

    /// Write a non-gating audit record; on failure alarm (log + metric) and queue it for
    /// retry, dropping the oldest entry (counted) when the bounded queue is full.
    async fn audit_or_queue(&mut self, entry: AuditEvent) {
        let Some(audit) = self.audit_ledger.clone() else {
            return;
        };
        if let Err(e) = audit.record(&entry).await {
            error!(error = %e, "audit write failed; queued for retry");
            self.record_error("audit_write_failed");
            if self.audit_retry.len() >= AUDIT_RETRY_CAPACITY {
                self.audit_retry.pop_front();
                self.record_error("audit_retry_overflow");
            }
            self.audit_retry.push_back(entry);
        }
    }

    /// Retry queued audit writes in order; stops at the first failure.
    async fn flush_audit_retries(&mut self) {
        let Some(audit) = self.audit_ledger.clone() else {
            return;
        };
        while let Some(entry) = self.audit_retry.pop_front() {
            if audit.record(&entry).await.is_err() {
                self.audit_retry.push_front(entry);
                return;
            }
        }
    }

    /// Audit writes still waiting for a successful retry.
    pub fn pending_audit_retries(&self) -> usize {
        self.audit_retry.len()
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

    /// Persist a broker fill; a failure queues it for ordered retry.
    async fn persist_fill(
        &mut self,
        account: &str,
        fill: &tantra_core::FillReport,
        now: chrono::DateTime<Utc>,
        source: tantra_exec_core::EventSource,
    ) {
        // The OMS has booked the fill either way, so an estimated price is always reported
        // (gap 0063). Its audit row is written only once the fill is stored or queued.
        let estimated = source == tantra_exec_core::EventSource::ReconciledEstimate;
        if estimated {
            warn!(
                fill_id = %fill.fill_id,
                broker_order_id = %fill.order_id,
                "price estimated; check against contract note"
            );
            self.record_error("fill_price_estimated");
        }
        if self.orders_db.is_none() {
            return;
        }
        let entry = PendingFill {
            account: account.to_string(),
            fill: Box::new(fill.clone()),
            at: now,
            source,
        };
        // Behind anything already queued, so storage order is preserved.
        if self.fill_retry.is_empty() {
            match self.store_fill(&entry).await {
                FillStored::Stored => {
                    if estimated {
                        self.audit_estimated_fill(fill).await;
                    }
                    return;
                }
                FillStored::Dropped => return,
                FillStored::Retry => {}
            }
        }
        if self.fill_retry.len() >= FILL_RETRY_CAPACITY {
            error!(fill_id = %entry.fill.fill_id, "fill retry queue full; fill dropped");
            self.record_error("fill_retry_overflow");
            self.halt_untrusted(format_args!(
                "fill {} could not be saved",
                entry.fill.fill_id
            ));
            return;
        }
        self.fill_retry.push_back(entry);
        if estimated {
            self.audit_estimated_fill(fill).await;
        }
    }

    async fn audit_estimated_fill(&mut self, fill: &tantra_core::FillReport) {
        self.audit_or_queue(AuditEvent::EstimatedFill(Box::new(fill.clone())))
            .await;
    }

    async fn store_fill(&self, entry: &PendingFill) -> FillStored {
        let Some((_, fills)) = &self.orders_db else {
            return FillStored::Dropped;
        };
        let fee_json = match &entry.fill.fee_breakdown {
            Some(b) => serde_json::to_string(b),
            None => Ok("{}".to_string()),
        };
        let json = match fee_json {
            Ok(j) => j,
            Err(e) => {
                self.persist_failed("serialize fee breakdown", &e);
                return FillStored::Dropped;
            }
        };
        match fills
            .insert_sourced(&entry.fill, &json, entry.at, entry.source)
            .await
        {
            Ok(_) => {
                if let Some(n) = self.fill_notifiers.get(&entry.account) {
                    n.notify_one();
                }
                FillStored::Stored
            }
            Err(e @ FillStoreError::TradeIdConflict { .. }) => {
                error!(error = %e, "fill trade id conflict; fill dropped");
                self.record_error("fill_trade_id_conflict");
                self.halt_untrusted(format_args!(
                    "fill {} could not be saved: its trade id belongs to another order",
                    entry.fill.fill_id
                ));
                FillStored::Dropped
            }
            Err(e) => {
                self.persist_failed("insert fill", &e);
                FillStored::Retry
            }
        }
    }

    /// Retry queued fills in order; stops at the first failure.
    async fn flush_fill_retries(&mut self) {
        while let Some(entry) = self.fill_retry.pop_front() {
            if matches!(self.store_fill(&entry).await, FillStored::Retry) {
                self.fill_retry.push_front(entry);
                return;
            }
        }
    }

    /// Fills still waiting for a successful database write.
    pub fn pending_fill_retries(&self) -> usize {
        self.fill_retry.len()
    }

    /// Ask the broker about each unresolved order; returns how many remain.
    async fn resolve_unknown_orders(&mut self) -> usize {
        let pending: Vec<(ClientOrderId, String)> = self
            .unresolved
            .iter()
            .map(|(c, a)| (*c, a.clone()))
            .collect();
        for (cid, account) in pending {
            match self.broker.find_by_client_order_id(cid.as_uuid()).await {
                Ok(Some(snap)) => {
                    self.unresolved.remove(&cid);
                    let order_id = snap.order_id.clone();
                    let ack = tantra_core::OrderAck::new(
                        order_id.clone(),
                        cid,
                        tantra_core::OrderStatus::New,
                        Utc::now(),
                    );
                    self.handle_broker_event(
                        &account,
                        BrokerExecutionEvent::OrderAck(ack),
                        tantra_exec_core::EventSource::Stream,
                    )
                    .await;
                    // Fills arrive through the stream; only close out orders that never filled.
                    if !snap.filled_quantity.is_positive() {
                        let end = match snap.status {
                            tantra_core::OrderStatus::Cancelled
                            | tantra_core::OrderStatus::Expired => {
                                Some(BrokerExecutionEvent::OrderCancelled {
                                    order_id,
                                    reason: Some("reconciled from broker order book".into()),
                                })
                            }
                            tantra_core::OrderStatus::Rejected => {
                                Some(BrokerExecutionEvent::OrderRejected {
                                    order_id: Some(order_id),
                                    reason: "reconciled from broker order book".into(),
                                })
                            }
                            _ => None,
                        };
                        if let Some(ev) = end {
                            self.handle_broker_event(
                                &account,
                                ev,
                                tantra_exec_core::EventSource::Stream,
                            )
                            .await;
                        }
                    }
                }
                Ok(None) => {
                    self.record_error("order_outcome_unresolved");
                }
                Err(e) => {
                    warn!(error = %e, client_order_id = %cid, "order lookup failed");
                    self.record_error("order_outcome_unresolved");
                }
            }
        }
        self.unresolved.len()
    }

    async fn handle_broker_event(
        &mut self,
        account: &str,
        event: BrokerExecutionEvent,
        source: tantra_exec_core::EventSource,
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
                    self.halt_untrusted(format_args!(
                        "fill {} names another order than its broker order id",
                        fill.fill_id
                    ));
                    self.record_error("broker_event_unattributed");
                    return BrokerEventOutcome::Unattributed {
                        broker_order_id: Some(fill.order_id),
                    };
                }
                if self.unresolved.remove(&cid).is_some() {
                    // The fill proves the broker holds the order: keep its id, or a
                    // cancel after a restart could not be attributed.
                    self.persist_attach(cid, &fill.order_id).await;
                }
                let res = match self.oms.as_mut() {
                    Some(oms) => oms.process_fill(&fill, now),
                    None => return BrokerEventOutcome::NoOms,
                };
                match res {
                    Ok(FillOutcome::Applied { state, .. }) => {
                        self.index_order(account, &fill.order_id, cid);
                        self.persist_fill(account, &fill, now, source).await;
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
                        self.persist_fill(account, &fill, now, source).await;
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
                        self.halt_untrusted(format_args!(
                            "fill {} was refused: {error}",
                            fill.fill_id
                        ));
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
                self.unresolved.remove(&cid);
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
                warn!(order_id = %u.order_id, reason = ?u.reason, "unmatched broker order update");
                // An unknown order may be one the user placed elsewhere on the same account;
                // a fill of our own order without a price is a position we cannot record.
                if u.reason == UnmatchedReason::MissingFillPrice {
                    self.halt_untrusted(format_args!(
                        "order {} filled at a price the broker does not report",
                        u.order_id
                    ));
                }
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

    /// Attach SEBI regulatory audit sink.
    pub fn with_audit_ledger(mut self, audit_ledger: Arc<dyn AuditSink>) -> Self {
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

    /// Archive terminal orders last updated before `before`. The live OMS is
    /// replaced only after the archive save succeeded. An order can appear in more
    /// than one archive (lost commit reply, or reloaded by `restore_oms` after a
    /// restart), so readers must de-duplicate by client order id.
    async fn archive_terminal_orders(
        &mut self,
        before: chrono::DateTime<Utc>,
        as_of: chrono::DateTime<Utc>,
    ) -> Result<usize, OrderArchiveError> {
        let Some(oms) = self.oms.as_ref() else {
            return Err(OrderArchiveError::Unavailable("no OMS attached"));
        };
        let Some((store, scope)) = self.order_archive.as_ref() else {
            return Err(OrderArchiveError::Unavailable("no archive store attached"));
        };
        let mut trimmed = oms.clone();
        let entries = trimmed.archive_terminal(before);
        if entries.is_empty() {
            return Ok(0);
        }
        let count = entries.len();
        store
            .save(
                ArchiveKind::OmsOrders,
                scope,
                as_of,
                OMS_SNAPSHOT_SCHEMA_VERSION,
                count as u64,
                &entries,
            )
            .await
            .map_err(|e| OrderArchiveError::Store(e.to_string()))?;
        self.oms = Some(trimmed);
        Ok(count)
    }

    async fn process_msg(&mut self, msg: ExecutionMsg) {
        let start = Instant::now();
        self.flush_audit_retries().await;
        self.flush_fill_retries().await;
        let msg_kind = match &msg {
            ExecutionMsg::ExecuteOrder { .. } => "execute_order",
            ExecutionMsg::CancelOrder { .. } => "cancel_order",
            ExecutionMsg::QueryStatus { .. } => "query_status",
            ExecutionMsg::RiskBreachEvent(_) => "risk_breach_event",
            ExecutionMsg::BrokerEvent { .. } => "broker_event",
            ExecutionMsg::GetOrder { .. } => "get_order",
            ExecutionMsg::ArchiveTerminalOrders { .. } => "archive_terminal_orders",
            ExecutionMsg::ResolveUnknownOrders { .. } => "resolve_unknown_orders",
            ExecutionMsg::SyncFills { .. } => "sync_fills",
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

                // 0. OMS: idempotency check
                if let Some(ref oms) = self.oms
                    && let Err(e) = oms.check_idempotency(&request.client_order_id)
                {
                    let _ =
                        reply_to.send(Err(crate::actors::messages::BrokerError::InvalidRequest(
                            format!("Idempotency check failed: {}", e),
                        )));
                    return;
                }

                // 0a. SEBI audit of the attempt is order-blocking: no audit record, no order.
                if let Some(audit) = self.audit_ledger.clone()
                    && let Err(e) = audit
                        .record(&AuditEvent::OrderAttempt {
                            request: Box::new(request.clone()),
                            timestamp: Utc::now(),
                        })
                        .await
                {
                    error!(error = %e, client_order_id = %request.client_order_id, "audit write failed for order_attempt; order blocked");
                    self.record_error("audit_write_failed");
                    let _ = reply_to.send(Err(BrokerError::InvalidRequest(format!(
                        "audit write failed; order not sent: {e}"
                    ))));
                    return;
                }

                // 0a'. OMS: register the order
                let registered = if let Some(ref mut oms) = self.oms {
                    let client_order_id = request.client_order_id;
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
                    oms.register_order(entry)
                } else {
                    Ok(())
                };
                if let Err(e) = registered {
                    self.record_error("oms_register_error");
                    let _ = reply_to.send(Err(BrokerError::InvalidRequest(format!(
                        "OMS registration failed: {e}"
                    ))));
                    return;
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

                        self.remember_order_audit_meta(
                            &ack.order_id,
                            request.client_order_id,
                            request.client_id_str(),
                            &request.instrument,
                        );
                        self.audit_or_queue(AuditEvent::BrokerAck {
                            request: Box::new(request.clone()),
                            ack: Box::new(ack.clone()),
                            dispatch_duration_us,
                        })
                        .await;

                        let cid = request.client_order_id;
                        let oms_ack = match self.oms.as_mut() {
                            Some(oms) => oms.acknowledge_order(&cid, Utc::now()).err(),
                            None => None,
                        };
                        if let Some(e) = oms_ack {
                            warn!(error = %e, "OMS acknowledge failed");
                            self.record_error("oms_transition_error");
                        }
                        self.index_order(request.client_id_str(), &ack.order_id, cid);
                        self.persist_attach(cid, &ack.order_id).await;
                        self.persist_transition(cid, OrderStatus::New).await;
                    }
                    Err(e) if e.is_outcome_unknown() => {
                        // The venue may hold the order: leave it PendingNew until resolved.
                        let cid = request.client_order_id;
                        error!(error = %e, client_order_id = %cid, "order outcome unknown; left pending");
                        if let Some(ref m) = self.metrics {
                            m.record_broker_dispatch(
                                &request,
                                self.broker.name(),
                                dispatch_duration,
                                false,
                            );
                        }
                        self.record_error("order_outcome_unknown");
                        self.add_unresolved(cid, request.client_id_str().to_string());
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
                        let oms_reject = match self.oms.as_mut() {
                            Some(oms) => oms.reject_order(&cid, Utc::now()).err(),
                            None => None,
                        };
                        if let Some(e) = oms_reject {
                            warn!(error = %e, "OMS reject failed");
                            self.record_error("oms_transition_error");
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
                // The message carries no instrument: use the one remembered at
                // placement, else resolve it from the broker order book.
                let cancel_req = match self
                    .order_audit_meta
                    .get(&order_id)
                    .map(|meta| meta.instrument_id.clone())
                {
                    Some(instrument) => Ok(tantra_exec_core::cancel_by_order_id(
                        instrument,
                        order_id.clone(),
                    )),
                    None => {
                        tantra_exec_core::cancel_request_from_book(&*self.broker, &order_id).await
                    }
                };
                let res = match cancel_req {
                    Ok(req) => self.broker.cancel_order(&req).await,
                    Err(e) => Err(e),
                };
                let cancel_duration_us = cancel_start.elapsed().as_micros() as u64;

                if res.is_ok() {
                    let (client_order_id, client_id, instrument) =
                        self.lookup_order_audit_meta(&order_id);
                    let correlation_id = Uuid::new_v4();
                    let cancel_span = span_cancelled(
                        &algo_id,
                        &client_id,
                        correlation_id,
                        &order_id,
                        &instrument,
                        cancel_duration_us,
                    );
                    let _enter = cancel_span.enter();

                    self.audit_or_queue(AuditEvent::Cancellation {
                        algo_id: algo_id.clone(),
                        client_id,
                        correlation_id,
                        client_order_id,
                        order_id: order_id.clone(),
                        instrument,
                        reason: "user_requested".to_string(),
                        latency_us: cancel_duration_us,
                        timestamp: Utc::now(),
                    })
                    .await;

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
                self.audit_or_queue(AuditEvent::RiskBreach(breach)).await;
            }

            ExecutionMsg::BrokerEvent {
                account,
                event,
                source,
                reply_to,
            } => {
                debug!(?source, %account, "broker event");
                let outcome = self.handle_broker_event(&account, *event, source).await;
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

            ExecutionMsg::ArchiveTerminalOrders {
                before,
                as_of,
                reply_to,
            } => {
                let result = self.archive_terminal_orders(before, as_of).await;
                if result.is_err() {
                    self.record_error("order_archive_error");
                }
                let _ = reply_to.send(result);
            }

            ExecutionMsg::ResolveUnknownOrders { reply_to } => {
                let remaining = self.resolve_unknown_orders().await;
                if let Some(tx) = reply_to {
                    let _ = tx.send(remaining);
                }
            }

            ExecutionMsg::SyncFills { reply_to } => {
                self.flush_fill_retries().await;
                let _ = reply_to.send(self.fill_retry.len());
            }

            ExecutionMsg::Shutdown => {}
        }

        if let Some(ref m) = self.metrics {
            m.record_actor_latency("execution", start.elapsed());
        }
    }
}
