//! Risk actor wrapping `tantra-risk::RiskEngine` synchronously to enforce pre-trade controls.

use chrono::Utc;
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tantra_core::{InstrumentId, OrderRequest, OrderSide};
use tantra_exec_core::BrokerError;
use tantra_exec_core::audit::{AuditEvent, AuditSink};
use tantra_risk::{GateRefusal, RiskRefusal, SharedRiskEngine};
use tokio::sync::{mpsc, oneshot};
use tokio::time::Instant as TokioInstant;
use tracing::{info, warn};
use uuid::Uuid;

use crate::actors::exit_check::ExitCheck;
use crate::actors::messages::{ActorStatus, ExecutionMsg, RiskBreachEvent, RiskMsg};
use crate::actors::metrics::MetricsCollector;
use crate::actors::tracing_spans::{
    span_actor_process_message, span_filled, span_risk_evaluate_order, span_risk_evaluated,
};

/// Default time to wait for a broker acknowledgement before replying `OutcomeUnknown`.
pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(10);

/// Default cap on orders simultaneously awaiting a broker acknowledgement.
pub const DEFAULT_MAX_IN_FLIGHT: usize = 256;

/// Longest wait for the exit check before the first refusal stands.
pub const EXIT_CHECK_TIMEOUT: Duration = Duration::from_secs(2);

/// Default minimum gap between broker reads of the exit check for one (account, instrument, side).
pub const DEFAULT_EXIT_CHECK_MIN_INTERVAL: Duration = Duration::from_secs(1);

/// Default time an unknown-outcome order must be reported absent before its hold is released.
pub const DEFAULT_UNKNOWN_ABSENT_GRACE: Duration = Duration::from_secs(60);

/// Cap on remembered exit-check throttle keys before stale ones are dropped.
const MAX_THROTTLE_KEYS: usize = 1024;

type ThrottleKey = (String, InstrumentId, OrderSide);

/// An order forwarded to execution whose broker ack is still pending.
///
/// Its quantity is held back from the next exit check, because the broker's order
/// book may not show it yet. Every forwarded order is kept, not only exits: a sell
/// approved just before a halt still sells held shares.
#[derive(Debug, Clone)]
pub struct PendingExit {
    /// Account (`client_id`) the order closes in.
    pub account: String,
    /// Instrument the order closes.
    pub instrument: InstrumentId,
    /// Side of the closing order.
    pub side: OrderSide,
    /// Quantity of the closing order.
    pub quantity: Decimal,
    /// When the order's outcome became unknown; `None` while its ack is awaited.
    pub unknown_since: Option<TokioInstant>,
    /// First time the broker reported no such order; the hold is released only after
    /// it stays absent for the whole `unknown_absent_grace` from here.
    pub absent_since: Option<TokioInstant>,
}

/// Most unknown-outcome orders located in one exit check (all at once, one deadline).
const MAX_LOCATES_PER_CHECK: usize = 8;

/// Actor enforcing deterministic pre-trade risk controls and regulatory limits.
///
/// The actor never blocks its mailbox on a broker acknowledgement: acks are awaited
/// on spawned tasks, so halts and fills are processed immediately.
pub struct RiskActor {
    risk_engine: SharedRiskEngine,
    ack_timeout: Duration,
    max_in_flight: usize,
    in_flight: Arc<Mutex<HashSet<Uuid>>>,
    exit_check: Option<Arc<dyn ExitCheck>>,
    exit_check_timeout: Duration,
    exit_check_min_interval: Duration,
    unknown_absent_grace: Duration,
    last_exit_check: HashMap<ThrottleKey, TokioInstant>,
    pending_exits: Arc<Mutex<HashMap<Uuid, PendingExit>>>,
    rx: mpsc::Receiver<RiskMsg>,
    execution_tx: mpsc::Sender<ExecutionMsg>,
    status: ActorStatus,
    metrics: Option<Arc<MetricsCollector>>,
    audit_ledger: Option<Arc<dyn AuditSink>>,
}

impl RiskActor {
    /// Create a new risk actor.
    pub fn new(
        risk_engine: SharedRiskEngine,
        rx: mpsc::Receiver<RiskMsg>,
        execution_tx: mpsc::Sender<ExecutionMsg>,
    ) -> Self {
        Self {
            risk_engine,
            ack_timeout: DEFAULT_ACK_TIMEOUT,
            max_in_flight: DEFAULT_MAX_IN_FLIGHT,
            in_flight: Arc::new(Mutex::new(HashSet::new())),
            exit_check: None,
            exit_check_timeout: EXIT_CHECK_TIMEOUT,
            exit_check_min_interval: DEFAULT_EXIT_CHECK_MIN_INTERVAL,
            unknown_absent_grace: DEFAULT_UNKNOWN_ABSENT_GRACE,
            last_exit_check: HashMap::new(),
            pending_exits: Arc::new(Mutex::new(HashMap::new())),
            rx,
            execution_tx,
            status: ActorStatus::Starting,
            metrics: None,
            audit_ledger: None,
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

    /// Share the in-flight ack set with a predecessor, so a retry of an order whose
    /// outcome is unknown stays a refused duplicate across a supervised restart.
    pub fn with_in_flight(mut self, in_flight: Arc<Mutex<HashSet<Uuid>>>) -> Self {
        self.in_flight = in_flight;
        self
    }

    /// Let an order that closes a held position through a halt caused by the daily
    /// loss. Without it every order is refused while halted.
    pub fn with_exit_check(mut self, check: Arc<dyn ExitCheck>) -> Self {
        self.exit_check = Some(check);
        self
    }

    /// Override how long to wait for the exit check ([`EXIT_CHECK_TIMEOUT`]).
    pub fn with_exit_check_timeout(mut self, d: Duration) -> Self {
        self.exit_check_timeout = d;
        self
    }

    /// Share the unresolved closing orders with a predecessor, so a supervised
    /// restart does not forget exits still awaiting their ack.
    pub fn with_pending_exits(mut self, pending: Arc<Mutex<HashMap<Uuid, PendingExit>>>) -> Self {
        self.pending_exits = pending;
        self
    }

    /// Override the minimum gap between exit checks per (account, instrument, side)
    /// ([`DEFAULT_EXIT_CHECK_MIN_INTERVAL`]).
    pub fn with_exit_check_min_interval(mut self, d: Duration) -> Self {
        self.exit_check_min_interval = d;
        self
    }

    /// Override how long the broker must report an unknown-outcome order absent
    /// before its quantity stops being held back ([`DEFAULT_UNKNOWN_ABSENT_GRACE`]).
    pub fn with_unknown_absent_grace(mut self, d: Duration) -> Self {
        self.unknown_absent_grace = d;
        self
    }

    /// Releases the hold of same-key unknown-outcome orders the broker can now account for.
    ///
    /// At most [`MAX_LOCATES_PER_CHECK`] orders are located, concurrently, under one
    /// `exit_check_timeout`, so the actor loop waits at most that long here. An order the
    /// broker shows is released at once; one it reports absent is released only after it
    /// stayed absent for `unknown_absent_grace` from the first absent read (a lagging
    /// order book must not release a working order). Errors and timeouts keep the hold.
    async fn release_resolved_unknowns(&self, check: &Arc<dyn ExitCheck>, key: &ThrottleKey) {
        let mut unknown: Vec<(Uuid, TokioInstant)> = self
            .pending_exits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .filter(|(_, p)| p.account == key.0 && p.instrument == key.1 && p.side == key.2)
            .filter_map(|(id, p)| p.unknown_since.map(|t| (*id, t)))
            .collect();
        if unknown.is_empty() {
            return;
        }
        unknown.sort_by_key(|(_, t)| *t);
        unknown.truncate(MAX_LOCATES_PER_CHECK);
        let lookups = futures::future::join_all(
            unknown
                .iter()
                .map(|(id, _)| async move { (*id, check.locate(*id).await) }),
        );
        let results = match tokio::time::timeout(self.exit_check_timeout, lookups).await {
            Ok(r) => r,
            Err(_) => {
                warn!("locating unknown-outcome orders timed out; holds stay");
                return;
            }
        };
        let now = TokioInstant::now();
        let mut pending = self.pending_exits.lock().unwrap_or_else(|p| p.into_inner());
        for (id, located) in results {
            let located = match located {
                Ok(l) => l,
                Err(e) => {
                    warn!(client_order_id = %id, error = %e, "locating unknown-outcome order failed; hold stays");
                    continue;
                }
            };
            let release = match (located, pending.get_mut(&id)) {
                (_, None) => false,
                (Some(true), Some(_)) => true,
                (Some(false), Some(entry)) => match entry.absent_since {
                    Some(t) => now.duration_since(t) >= self.unknown_absent_grace,
                    None => {
                        entry.absent_since = Some(now);
                        false
                    }
                },
                (None, Some(_)) => false,
            };
            if release {
                pending.remove(&id);
                info!(client_order_id = %id, found = ?located, "unknown-outcome order resolved; its quantity is no longer held back");
            }
        }
    }

    /// Second look at a halt refusal: lets the order through when it only closes
    /// held quantity. `None` means the first refusal stands (the caller records it).
    ///
    /// Throttled per (account, instrument, side): after a check that did not approve,
    /// the next `exit_check_min_interval` refuses without reading the broker (gap 0062
    /// item 4). An approved exit leaves no throttle, so a position closed in parts is
    /// not slowed down.
    async fn exit_verdict(
        &mut self,
        request: &OrderRequest,
        now: chrono::DateTime<Utc>,
    ) -> Option<Result<(), Box<RiskRefusal>>> {
        let check = Arc::clone(self.exit_check.as_ref()?);
        let account = request.client_id.clone().unwrap_or_default();
        let key: ThrottleKey = (account, request.instrument.clone(), request.side);
        let at = TokioInstant::now();
        if let Some(last) = self.last_exit_check.get(&key)
            && at.duration_since(*last) < self.exit_check_min_interval
        {
            return None;
        }
        let verdict = self.exit_verdict_now(&check, &key, request, now).await;
        if matches!(verdict, Some(Ok(()))) {
            self.last_exit_check.remove(&key);
        } else {
            if self.last_exit_check.len() >= MAX_THROTTLE_KEYS {
                let interval = self.exit_check_min_interval;
                self.last_exit_check
                    .retain(|_, t| at.duration_since(*t) < interval);
                // Still full within one interval: drop the oldest so the map stays bounded.
                if self.last_exit_check.len() >= MAX_THROTTLE_KEYS
                    && let Some(oldest) = self
                        .last_exit_check
                        .iter()
                        .min_by_key(|(_, t)| **t)
                        .map(|(k, _)| k.clone())
                {
                    self.last_exit_check.remove(&oldest);
                }
            }
            self.last_exit_check.insert(key, at);
        }
        verdict
    }

    /// The unthrottled exit check behind [`Self::exit_verdict`].
    async fn exit_verdict_now(
        &self,
        check: &Arc<dyn ExitCheck>,
        key: &ThrottleKey,
        request: &OrderRequest,
        now: chrono::DateTime<Utc>,
    ) -> Option<Result<(), Box<RiskRefusal>>> {
        self.release_resolved_unknowns(check, key).await;
        let closable =
            match tokio::time::timeout(self.exit_check_timeout, check.closable(request)).await {
                Ok(Ok(q)) => q,
                Ok(Err(e)) => {
                    warn!(error = %e, "exit check failed; halt refusal stands");
                    return None;
                }
                Err(_) => {
                    warn!("exit check timed out; halt refusal stands");
                    return None;
                }
            };
        let unresolved: Decimal = self
            .pending_exits
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .values()
            .filter(|p| p.account == key.0 && p.instrument == key.1 && p.side == key.2)
            .map(|p| p.quantity)
            .sum();
        if request.quantity.as_decimal() > closable - unresolved {
            return None;
        }
        Some(
            self.risk_engine
                .with(|e| e.check_order_reducing(request, now).map_err(Box::new)),
        )
    }

    /// Override how long to wait for a broker ack before replying `OutcomeUnknown`.
    pub fn with_ack_timeout(mut self, d: Duration) -> Self {
        self.ack_timeout = d;
        self
    }

    /// Override the cap on orders awaiting a broker ack.
    pub fn with_max_in_flight(mut self, n: usize) -> Self {
        self.max_in_flight = n;
        self
    }

    /// Clone of the shared risk engine handle. Halting through it bypasses the mailbox.
    pub fn risk_control(&self) -> SharedRiskEngine {
        self.risk_engine.clone()
    }

    /// Run the risk actor event loop.
    pub async fn run(mut self) -> ActorStatus {
        info!("RiskActor starting");
        self.status = ActorStatus::Running;

        while let Some(msg) = self.rx.recv().await {
            let start = Instant::now();
            let msg_kind = match &msg {
                RiskMsg::EvaluateOrder { .. } => "evaluate_order",
                RiskMsg::RecordCancellation { .. } => "record_cancellation",
                RiskMsg::RecordFill(_) => "record_fill",
                RiskMsg::HaltAlgo { .. } => "halt_algo",
                RiskMsg::ResumeAlgo { .. } => "resume_algo",
                RiskMsg::HaltGlobal { .. } => "halt_global",
                RiskMsg::ResumeGlobal { .. } => "resume_global",
                RiskMsg::Shutdown => "shutdown",
            };
            let proc_span = span_actor_process_message("risk", msg_kind, None);
            let _enter_proc = proc_span.enter();

            match msg {
                RiskMsg::EvaluateOrder {
                    request,
                    now,
                    reply_to,
                } => {
                    let client_uuid = request.client_order_id.as_uuid();
                    {
                        let guard = self.in_flight.lock().unwrap_or_else(|p| p.into_inner());
                        let rejection = if guard.contains(&client_uuid) {
                            Some(BrokerError::InvalidRequest(
                                "duplicate submission while a broker ack is pending".into(),
                            ))
                        } else if guard.len() >= self.max_in_flight {
                            Some(BrokerError::Transport(
                                "too many orders awaiting broker ack".into(),
                            ))
                        } else {
                            None
                        };
                        drop(guard);
                        if let Some(err) = rejection {
                            let _ = reply_to.send(Err(err));
                            continue;
                        }
                    }

                    let eval_span =
                        span_risk_evaluate_order(&request, request.trace_context.as_ref());
                    let _enter_eval = eval_span.enter();

                    // 1. Synchronous, deterministic pre-trade risk evaluation with latency measurement
                    let eval_start = Instant::now();
                    let risk_result = match self.risk_engine.with(|e| {
                        e.check_order_deferring_exit(&request, now)
                            .map_err(Box::new)
                    }) {
                        Ok(()) => Ok(()),
                        Err(gate) => match *gate {
                            GateRefusal::Final(r) => Err(Box::new(r)),
                            GateRefusal::LiftableByExit(d) => {
                                match self.exit_verdict(&request, now).await {
                                    Some(verdict) => verdict,
                                    None => Err(Box::new(
                                        self.risk_engine.with(|e| e.record_deferred_refusal(d)),
                                    )),
                                }
                            }
                        },
                    };
                    let eval_duration = eval_start.elapsed();
                    let eval_duration_us = eval_duration.as_micros() as u64;

                    if let Err(refusal) = risk_result {
                        let span = span_risk_evaluated(
                            &request,
                            eval_duration_us,
                            false,
                            Some(refusal.rule()),
                        );
                        let _enter = span.enter();

                        warn!(
                            algo_id = %request.algo_id,
                            client_id = %request.client_id_str(),
                            correlation_id = %request.correlation_id(),
                            refusal = ?refusal,
                            eval_duration_us = eval_duration_us,
                            "Pre-trade risk gate rejected order"
                        );

                        // Emit structured RiskBreachEvent for persistence audit stream
                        let breach_event = RiskBreachEvent {
                            ts: now,
                            algo_id: request.algo_id.to_string(),
                            instrument: request.instrument.clone(),
                            refusal_reason: refusal.to_string(),
                            rule_code: refusal.rule(),
                            eval_duration_us,
                            requested_qty: Some(request.quantity),
                            requested_price: request.order_type.limit_price(),
                        };

                        // Export Prometheus telemetry
                        if let Some(ref m) = self.metrics {
                            m.record_risk_evaluation(
                                &request,
                                eval_duration,
                                false,
                                Some(refusal.rule()),
                            );
                            m.record_actor_error("risk", "pre_trade_refusal");
                        }

                        // Persist to SEBI audit sink
                        if let Some(ref audit) = self.audit_ledger {
                            let _ = audit
                                .record(&AuditEvent::RiskRefusal {
                                    request: Box::new(request.clone()),
                                    refusal_reason: refusal.to_string(),
                                    eval_duration_us,
                                    timestamp: now,
                                })
                                .await;
                        }

                        let _ = reply_to.send(Err(BrokerError::RiskRefusal(refusal)));
                        // Emit breach event to audit stream after reply
                        let _ = self
                            .execution_tx
                            .send(crate::actors::messages::ExecutionMsg::RiskBreachEvent(
                                breach_event,
                            ))
                            .await;
                        if let Some(ref m) = self.metrics {
                            m.record_actor_latency("risk", start.elapsed());
                        }
                        continue;
                    }

                    // Pre-trade evaluation passed
                    let span = span_risk_evaluated(&request, eval_duration_us, true, None);
                    let _enter = span.enter();

                    if let Some(ref m) = self.metrics {
                        m.record_risk_evaluation(&request, eval_duration, true, None);
                        if let Some(otr) = self
                            .risk_engine
                            .read(|e| e.otr_for_algo(request.algo_id.as_str(), Utc::now()))
                        {
                            if let Some(val) = otr.to_f64() {
                                m.update_otr(
                                    request.algo_id.as_str(),
                                    request.instrument.symbol(),
                                    val,
                                );
                            }
                        }
                    }

                    // 2. Order is approved by risk gate -> forward to ExecutionActor
                    let (exec_tx, exec_rx) = oneshot::channel();
                    let exec_cmd = ExecutionMsg::ExecuteOrder {
                        request: request.clone(),
                        reply_to: exec_tx,
                    };

                    if let Err(e) = self.execution_tx.send(exec_cmd).await {
                        let _ = reply_to.send(Err(BrokerError::Transport(format!(
                            "ExecutionActor unreachable: {e}"
                        ))));
                        if let Some(ref m) = self.metrics {
                            m.record_actor_error("risk", "execution_tx_failed");
                            m.record_actor_latency("risk", start.elapsed());
                        }
                        continue;
                    }

                    // 3. Await the broker ack off the mailbox so halts are never queued behind it.
                    self.in_flight
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .insert(client_uuid);
                    {
                        self.pending_exits
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .insert(
                                client_uuid,
                                PendingExit {
                                    account: request.client_id.clone().unwrap_or_default(),
                                    instrument: request.instrument.clone(),
                                    side: request.side,
                                    quantity: request.quantity.as_decimal(),
                                    unknown_since: None,
                                    absent_since: None,
                                },
                            );
                    }
                    let in_flight = Arc::clone(&self.in_flight);
                    let pending_exits = Arc::clone(&self.pending_exits);
                    let metrics = self.metrics.clone();
                    let ack_timeout = self.ack_timeout;
                    tokio::spawn(async move {
                        let mut exec_rx = exec_rx;
                        // Whether the broker's answer is known: accepted, or definitely refused.
                        let known = |r: &Result<_, BrokerError>| {
                            !matches!(r, Err(BrokerError::OutcomeUnknown { .. }))
                        };
                        let resolved = match tokio::time::timeout(ack_timeout, &mut exec_rx).await {
                            Ok(Ok(result)) => {
                                let resolved = known(&result);
                                let _ = reply_to.send(result);
                                resolved
                            }
                            Ok(Err(_)) => {
                                let _ = reply_to.send(Err(BrokerError::Transport(
                                    "ExecutionActor dropped reply channel".into(),
                                )));
                                false
                            }
                            Err(_) => {
                                warn!(client_order_id = %client_uuid, "no broker ack within timeout");
                                // Mark the outcome unknown now: the late ack below may never come.
                                if let Some(entry) = pending_exits
                                    .lock()
                                    .unwrap_or_else(|p| p.into_inner())
                                    .get_mut(&client_uuid)
                                {
                                    entry.unknown_since.get_or_insert_with(TokioInstant::now);
                                }
                                if let Some(ref m) = metrics {
                                    m.record_actor_error("risk", "ack_timeout");
                                }
                                let _ = reply_to.send(Err(BrokerError::OutcomeUnknown {
                                    client_order_id: client_uuid,
                                    message: format!(
                                        "no broker ack within {ack_timeout:?}; reconcile before retrying"
                                    ),
                                }));
                                // The order may still execute: keep its id reserved (duplicates
                                // refused, counted against the in-flight cap) until the broker's
                                // late ack or a dropped channel resolves it. A hung broker thus
                                // fills the cap and further orders are refused (fail closed).
                                matches!(exec_rx.await, Ok(late) if known(&late))
                            }
                        };
                        in_flight
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .remove(&client_uuid);
                        // A closing order whose outcome is unknown may still be at the broker
                        // without showing in its order book: keep holding its quantity back
                        // from later exits (fail closed, until the broker shows or disowns it).
                        let mut pending = pending_exits.lock().unwrap_or_else(|p| p.into_inner());
                        if resolved {
                            pending.remove(&client_uuid);
                        } else if let Some(entry) = pending.get_mut(&client_uuid) {
                            entry.unknown_since.get_or_insert_with(TokioInstant::now);
                            warn!(
                                client_order_id = %client_uuid,
                                "closing order outcome unknown; its quantity stays held back until the broker accounts for it"
                            );
                        }
                    });
                }

                RiskMsg::RecordCancellation { algo_id } => {
                    self.risk_engine
                        .with(|e| e.record_cancellation(&algo_id, Utc::now()));
                    if let Some(ref m) = self.metrics {
                        m.record_cancellation(&algo_id, "ALL");
                        if let Some(otr) = self
                            .risk_engine
                            .read(|e| e.otr_for_algo(&algo_id, Utc::now()))
                        {
                            if let Some(val) = otr.to_f64() {
                                m.update_otr(&algo_id, "ALL", val);
                            }
                        }
                    }
                }

                RiskMsg::RecordFill(fill) => {
                    let span = span_filled(&fill);
                    let _enter = span.enter();

                    self.risk_engine.with(|e| e.record_fill(&fill));

                    if let Some(ref m) = self.metrics {
                        m.record_fill(&fill);
                        if let Some(otr) = self
                            .risk_engine
                            .read(|e| e.otr_for_algo(fill.algo_id.as_str(), fill.timestamp))
                        {
                            if let Some(val) = otr.to_f64() {
                                m.update_otr(fill.algo_id.as_str(), fill.instrument.symbol(), val);
                            }
                        }
                    }

                    if let Some(ref audit) = self.audit_ledger {
                        let _ = audit
                            .record(&AuditEvent::Fill(Box::new(fill.clone())))
                            .await;
                    }
                }

                RiskMsg::HaltAlgo { algo_id, reason } => {
                    warn!(algo_id = %algo_id, reason = %reason, "Halting algo in RiskActor");
                    // A halt is a safety action: it must go through even for an id that
                    // would fail `AlgoId::parse` (e.g. a legacy id restored from a snapshot),
                    // so the id is taken as is (risk gap 0012).
                    let id = tantra_core::AlgoId::new(algo_id);
                    self.risk_engine
                        .with(|e| e.halt_algo(&id, reason, Utc::now()));
                }

                RiskMsg::ResumeAlgo { algo_id, operator } => {
                    info!(algo_id = %algo_id, "Resuming algo in RiskActor");
                    match self
                        .risk_engine
                        .with(|e| e.resume_algo_by(&operator, &algo_id, Utc::now()))
                    {
                        Ok(c) => info!(change = ?c, algo_id = %algo_id, "algo resumed"),
                        Err(e) => warn!(error = ?e, algo_id = %algo_id, "algo resume refused"),
                    }
                }

                RiskMsg::HaltGlobal { reason } => {
                    warn!(reason = %reason, "Global kill switch triggered in RiskActor");
                    self.risk_engine.with(|e| e.halt_global(reason, Utc::now()));
                }

                RiskMsg::ResumeGlobal { operator } => {
                    match self
                        .risk_engine
                        .with(|e| e.resume_global_by(&operator, Utc::now()))
                    {
                        Ok(c) => info!(change = ?c, "global trading resumed in RiskActor"),
                        Err(e) => warn!(error = ?e, "global resume refused in RiskActor"),
                    }
                }

                RiskMsg::Shutdown => {
                    info!("RiskActor received shutdown signal");
                    self.status = ActorStatus::Draining;
                    break;
                }
            }

            if let Some(ref m) = self.metrics {
                m.record_actor_latency("risk", start.elapsed());
            }
        }

        self.status = ActorStatus::Stopped;
        info!("RiskActor stopped");
        self.status
    }
}
