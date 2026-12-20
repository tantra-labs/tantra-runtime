//! Risk actor wrapping `tantra-risk::RiskEngine` synchronously to enforce pre-trade controls.

use chrono::Utc;
use rust_decimal::prelude::ToPrimitive;
use std::collections::HashSet;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tantra_exec_core::BrokerError;
use tantra_risk::SharedRiskEngine;
use tantra_runtime_persistence::SqliteAuditLedger;
use tokio::sync::{mpsc, oneshot};
use tracing::{info, warn};
use uuid::Uuid;

use crate::actors::messages::{ActorStatus, ExecutionMsg, RiskBreachEvent, RiskMsg};
use crate::actors::metrics::MetricsCollector;
use crate::actors::tracing_spans::{
    span_actor_process_message, span_filled, span_risk_evaluate_order, span_risk_evaluated,
};

/// Default time to wait for a broker acknowledgement before replying `OutcomeUnknown`.
pub const DEFAULT_ACK_TIMEOUT: Duration = Duration::from_secs(10);

/// Default cap on orders simultaneously awaiting a broker acknowledgement.
pub const DEFAULT_MAX_IN_FLIGHT: usize = 256;

/// Actor enforcing deterministic pre-trade risk controls and regulatory limits.
///
/// The actor never blocks its mailbox on a broker acknowledgement: acks are awaited
/// on spawned tasks, so halts and fills are processed immediately.
pub struct RiskActor {
    risk_engine: SharedRiskEngine,
    ack_timeout: Duration,
    max_in_flight: usize,
    in_flight: Arc<Mutex<HashSet<Uuid>>>,
    rx: mpsc::Receiver<RiskMsg>,
    execution_tx: mpsc::Sender<ExecutionMsg>,
    status: ActorStatus,
    metrics: Option<Arc<MetricsCollector>>,
    audit_ledger: Option<Arc<SqliteAuditLedger>>,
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

    /// Attach SEBI SQLite audit ledger.
    pub fn with_audit_ledger(mut self, audit_ledger: Arc<SqliteAuditLedger>) -> Self {
        self.audit_ledger = Some(audit_ledger);
        self
    }

    /// Share the in-flight ack set with a predecessor, so a retry of an order whose
    /// outcome is unknown stays a refused duplicate across a supervised restart.
    pub fn with_in_flight(mut self, in_flight: Arc<Mutex<HashSet<Uuid>>>) -> Self {
        self.in_flight = in_flight;
        self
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
                RiskMsg::ResumeGlobal => "resume_global",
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
                    let risk_result = self
                        .risk_engine
                        .with(|e| e.check_order(&request, now).map_err(Box::new));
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

                        // Persist to SEBI audit ledger
                        if let Some(ref audit) = self.audit_ledger {
                            let _ = audit
                                .record_risk_refusal(
                                    &request,
                                    &refusal.to_string(),
                                    eval_duration_us,
                                )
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
                    let in_flight = Arc::clone(&self.in_flight);
                    let metrics = self.metrics.clone();
                    let ack_timeout = self.ack_timeout;
                    tokio::spawn(async move {
                        let mut exec_rx = exec_rx;
                        match tokio::time::timeout(ack_timeout, &mut exec_rx).await {
                            Ok(Ok(result)) => {
                                let _ = reply_to.send(result);
                            }
                            Ok(Err(_)) => {
                                let _ = reply_to.send(Err(BrokerError::Transport(
                                    "ExecutionActor dropped reply channel".into(),
                                )));
                            }
                            Err(_) => {
                                warn!(client_order_id = %client_uuid, "no broker ack within timeout");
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
                                let _ = exec_rx.await;
                            }
                        }
                        in_flight
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .remove(&client_uuid);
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
                        let _ = audit.record_fill(&fill).await;
                    }
                }

                RiskMsg::HaltAlgo { algo_id, reason } => {
                    warn!(algo_id = %algo_id, reason = %reason, "Halting algo in RiskActor");
                    self.risk_engine
                        .with(|e| e.halt_algo(&algo_id, reason, Utc::now()));
                }

                RiskMsg::ResumeAlgo { algo_id } => {
                    info!(algo_id = %algo_id, "Resuming algo in RiskActor");
                    self.risk_engine.with(|e| e.resume_algo(&algo_id));
                }

                RiskMsg::HaltGlobal { reason } => {
                    warn!(reason = %reason, "Global kill switch triggered in RiskActor");
                    self.risk_engine.with(|e| e.halt_global(reason, Utc::now()));
                }

                RiskMsg::ResumeGlobal => {
                    info!("Global trading resumed in RiskActor");
                    self.risk_engine.with(|e| e.resume_global());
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
