//! Prometheus metrics export and real-time regulatory tracking for Tantra.
//!
//! Under SEBI regulatory framework (Retail Algo Circular) and modern SRE standards,
//! trading systems must export real-time gauges and counters for:
//! - Order-to-Trade Ratio (OTR) per `algo_id` and per scrip (`InstrumentId`).
//! - End-to-end order dispatch latency and risk gate evaluation latency.
//! - Cumulative daily PnL, notional turnover, and risk gate refusal counts.
//! - Actor mailbox queue depths, turnaround latencies, backpressure drops, and error rates.

use prometheus::{
    CounterVec, Encoder, GaugeVec, HistogramOpts, HistogramVec, IntGauge, Opts, Registry,
    TextEncoder,
};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use std::time::Duration;
use tantra_core::{FillReport, OrderRequest};

/// Prometheus metrics collector for SEBI regulatory and execution telemetry.
#[derive(Clone)]
pub struct MetricsCollector {
    registry: Registry,
    otr_gauge: GaugeVec,
    risk_eval_histogram: HistogramVec,
    dispatch_latency_histogram: HistogramVec,
    turnover_counter: CounterVec,
    daily_pnl_gauge: GaugeVec,
    refusal_counter: CounterVec,
    order_ops_counter: CounterVec,

    // Phase 8.1 Actor Telemetry Metrics
    actor_mailbox_queue_depth: GaugeVec,
    actor_processing_latency: HistogramVec,
    actor_backpressure_drops: CounterVec,
    actor_errors: CounterVec,
    audit_chain_ok: IntGauge,
    holdings_mismatch_total: CounterVec,
}

impl MetricsCollector {
    /// Create and register all Tantra Prometheus metrics.
    pub fn new() -> Result<Self, prometheus::Error> {
        let registry = Registry::new();

        // 1. Real-time OTR gauge per algo_id and per scrip symbol
        let otr_opts = Opts::new(
            "tantra_otr_ratio",
            "Real-time Order-to-Trade Ratio per algo_id and per scrip",
        );
        let otr_gauge = GaugeVec::new(otr_opts, &["algo_id", "symbol"])?;
        registry.register(Box::new(otr_gauge.clone()))?;

        // 2. Risk gate evaluation latency histogram (microseconds to milliseconds)
        let eval_opts = HistogramOpts::new(
            "tantra_risk_evaluation_duration_seconds",
            "Synchronous risk gate evaluation latency in seconds",
        )
        .buckets(vec![
            0.000001, 0.000005, 0.000010, 0.000050, 0.000100, 0.000500, 0.001000, 0.005000,
            0.010000,
        ]);
        let risk_eval_histogram = HistogramVec::new(eval_opts, &["algo_id", "status"])?;
        registry.register(Box::new(risk_eval_histogram.clone()))?;

        // 3. End-to-end broker dispatch latency histogram
        let dispatch_opts = HistogramOpts::new(
            "tantra_order_dispatch_duration_seconds",
            "End-to-end broker order placement dispatch latency in seconds",
        )
        .buckets(vec![
            0.0001, 0.0005, 0.001, 0.005, 0.010, 0.025, 0.050, 0.100, 0.250, 0.500, 1.0, 5.0,
        ]);
        let dispatch_latency_histogram =
            HistogramVec::new(dispatch_opts, &["algo_id", "broker", "status"])?;
        registry.register(Box::new(dispatch_latency_histogram.clone()))?;

        // 4. Cumulative notional turnover in INR
        let turnover_opts = Opts::new(
            "tantra_notional_turnover_inr_total",
            "Cumulative notional trading turnover in INR",
        );
        let turnover_counter = CounterVec::new(turnover_opts, &["algo_id", "symbol"])?;
        registry.register(Box::new(turnover_counter.clone()))?;

        // 5. Cumulative daily realized PnL in INR
        let pnl_opts = Opts::new(
            "tantra_daily_pnl_inr",
            "Cumulative daily realized profit and loss in INR",
        );
        let daily_pnl_gauge = GaugeVec::new(pnl_opts, &["algo_id"])?;
        registry.register(Box::new(daily_pnl_gauge.clone()))?;

        // 6. Risk refusal counts by algo and rule
        let refusal_opts = Opts::new(
            "tantra_risk_refusals_total",
            "Total pre-trade risk gate refusals categorized by algo_id and regulatory rule",
        );
        let refusal_counter = CounterVec::new(refusal_opts, &["algo_id", "rule"])?;
        registry.register(Box::new(refusal_counter.clone()))?;

        // 7. Order operations counter
        let ops_opts = Opts::new(
            "tantra_order_operations_total",
            "Total order operations by algo, symbol, and operation type (generation, placement, cancellation)",
        );
        let order_ops_counter = CounterVec::new(ops_opts, &["algo_id", "symbol", "operation"])?;
        registry.register(Box::new(order_ops_counter.clone()))?;

        // 8. Actor Mailbox Queue Depth Gauge
        let depth_opts = Opts::new(
            "actor_mailbox_queue_depth",
            "Gauge of pending messages in actor mpsc channels",
        );
        let actor_mailbox_queue_depth = GaugeVec::new(depth_opts, &["actor"])?;
        registry.register(Box::new(actor_mailbox_queue_depth.clone()))?;

        // 9. Actor Processing Latency Histogram
        let latency_opts = HistogramOpts::new(
            "actor_processing_latency_seconds",
            "Histogram of per-message actor turnaround latency in seconds",
        )
        .buckets(vec![
            0.000001, 0.000010, 0.000050, 0.000100, 0.000500, 0.001000, 0.002000, 0.005000,
            0.010000, 0.050000, 0.100000,
        ]);
        let actor_processing_latency = HistogramVec::new(latency_opts, &["actor"])?;
        registry.register(Box::new(actor_processing_latency.clone()))?;

        // 10. Actor Backpressure Drops Counter
        let drops_opts = Opts::new(
            "actor_backpressure_drops_total",
            "Counter of coalesced or dropped ticks during market bursts",
        );
        let actor_backpressure_drops = CounterVec::new(drops_opts, &["actor", "reason"])?;
        registry.register(Box::new(actor_backpressure_drops.clone()))?;

        // 11. Actor Errors Counter
        let errors_opts = Opts::new(
            "actor_errors_total",
            "Counter of actor task errors and supervisor restarts",
        );
        let actor_errors = CounterVec::new(errors_opts, &["actor", "error_kind"])?;
        registry.register(Box::new(actor_errors.clone()))?;

        // 12. Audit hash-chain verification status gauge
        let audit_chain_opts = Opts::new(
            "tantra_audit_chain_ok",
            "1 when the latest audit hash-chain verification succeeded, 0 on a chain break",
        );
        let audit_chain_ok = IntGauge::with_opts(audit_chain_opts)?;
        audit_chain_ok.set(1);
        registry.register(Box::new(audit_chain_ok.clone()))?;

        // 13. Periodic live holdings comparison mismatches
        let holdings_mismatch_opts = Opts::new(
            "tantra_live_holdings_mismatch_total",
            "Total broker vs portfolio holdings quantity mismatches observed on periodic checks",
        );
        let holdings_mismatch_total = CounterVec::new(holdings_mismatch_opts, &["account"])?;
        registry.register(Box::new(holdings_mismatch_total.clone()))?;

        Ok(Self {
            registry,
            otr_gauge,
            risk_eval_histogram,
            dispatch_latency_histogram,
            turnover_counter,
            daily_pnl_gauge,
            refusal_counter,
            order_ops_counter,
            actor_mailbox_queue_depth,
            actor_processing_latency,
            actor_backpressure_drops,
            actor_errors,
            audit_chain_ok,
            holdings_mismatch_total,
        })
    }

    /// Access the underlying Prometheus registry.
    pub fn registry(&self) -> &Registry {
        &self.registry
    }

    /// Set pending queue depth of an actor channel.
    pub fn set_mailbox_queue_depth(&self, actor: &str, depth: usize) {
        self.actor_mailbox_queue_depth
            .with_label_values(&[actor])
            .set(depth as f64);
    }

    /// Record per-message actor turnaround latency.
    pub fn record_actor_latency(&self, actor: &str, duration: Duration) {
        self.actor_processing_latency
            .with_label_values(&[actor])
            .observe(duration.as_secs_f64());
    }

    /// Record a dropped or coalesced tick event due to backpressure.
    pub fn record_backpressure_drop(&self, actor: &str, reason: &str) {
        self.actor_backpressure_drops
            .with_label_values(&[actor, reason])
            .inc();
    }

    /// Record an actor error or supervisor restart.
    pub fn record_actor_error(&self, actor: &str, error_kind: &str) {
        self.actor_errors
            .with_label_values(&[actor, error_kind])
            .inc();
    }

    /// Record a newly generated candidate order from strategy.
    pub fn record_order_generation(&self, req: &OrderRequest) {
        self.order_ops_counter
            .with_label_values(&[req.algo_id.as_str(), req.instrument.symbol(), "generation"])
            .inc();
    }

    /// Record a risk evaluation event and its evaluation duration.
    pub fn record_risk_evaluation(
        &self,
        req: &OrderRequest,
        duration: Duration,
        approved: bool,
        refusal_rule: Option<&str>,
    ) {
        let status = if approved { "approved" } else { "refused" };
        self.risk_eval_histogram
            .with_label_values(&[req.algo_id.as_str(), status])
            .observe(duration.as_secs_f64());

        if let Some(rule) = refusal_rule {
            self.refusal_counter
                .with_label_values(&[req.algo_id.as_str(), rule])
                .inc();
        }
    }

    /// Record a broker order dispatch event and roundtrip duration.
    pub fn record_broker_dispatch(
        &self,
        req: &OrderRequest,
        broker: &str,
        duration: Duration,
        success: bool,
    ) {
        let status = if success { "success" } else { "failure" };
        self.dispatch_latency_histogram
            .with_label_values(&[req.algo_id.as_str(), broker, status])
            .observe(duration.as_secs_f64());

        if success {
            self.order_ops_counter
                .with_label_values(&[req.algo_id.as_str(), req.instrument.symbol(), "placement"])
                .inc();
        }
    }

    /// Record an order cancellation.
    pub fn record_cancellation(&self, algo_id: &str, symbol: &str) {
        self.order_ops_counter
            .with_label_values(&[algo_id, symbol, "cancellation"])
            .inc();
    }

    /// Record an execution fill report: updates notional turnover.
    pub fn record_fill(&self, fill: &FillReport) {
        let notional = fill.price.value() * fill.quantity.value();
        if let Some(val) = notional.to_f64() {
            self.turnover_counter
                .with_label_values(&[fill.algo_id.as_str(), fill.instrument.symbol()])
                .inc_by(val);
        }
    }

    /// Record cumulative PnL for an algorithm.
    pub fn record_pnl(&self, algo_id: &str, pnl: Decimal) {
        if let Some(val) = pnl.to_f64() {
            self.daily_pnl_gauge.with_label_values(&[algo_id]).set(val);
        }
    }

    /// Update real-time OTR gauge for an algo and instrument.
    pub fn update_otr(&self, algo_id: &str, symbol: &str, otr: f64) {
        self.otr_gauge
            .with_label_values(&[algo_id, symbol])
            .set(otr);
    }

    /// Update audit hash-chain verification gauge (`1` when intact, `0` on a chain break).
    pub fn set_audit_chain_ok(&self, ok: bool) {
        self.audit_chain_ok.set(i64::from(ok));
    }

    /// Increment the live holdings mismatch counter for an account.
    pub fn record_holdings_mismatch(&self, account: &str) {
        self.holdings_mismatch_total
            .with_label_values(&[account])
            .inc();
    }

    /// Export all collected metrics in Prometheus plain text format.
    pub fn export_metrics(&self) -> Result<String, prometheus::Error> {
        let encoder = TextEncoder::new();
        let metric_families = self.registry.gather();
        let mut buffer = Vec::new();
        encoder.encode(&metric_families, &mut buffer)?;
        String::from_utf8(buffer)
            .map_err(|e| prometheus::Error::Msg(format!("Metrics utf8 conversion failed: {e}")))
    }
}
