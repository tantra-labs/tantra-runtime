//! Trade-intent sink adapter for the chat tool catalog's `propose_trade` tool
//! (agent plan 0007 Track 5 Phase 12, NoFX approval-queue pattern; docs/gaps/0007 item 17).
//!
//! This sink is the composition root for chat trade intents: it injects the
//! operator-registered algo id (the model never chooses it), runs a dry-run pre-trade risk
//! check on a CLONE of the shared engine (never mutating live OTR/refusal counters), refuses
//! before queueing, and holds every intent — paper or live — for human approval. Closes
//! `tantra-agent/docs/gaps/0012`.

use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use tantra_agent_chat_tools::ports::error::PortError;
use tantra_agent_chat_tools::ports::trade_intent::{
    IntentOrderType, IntentOrigin, MAX_RATIONALE_CHARS, TradeIntent, TradeIntentSink,
    TradeIntentState, TradeIntentStatus, TradeMode,
};
use tantra_risk::SharedRiskEngine;
use tantra_runtime_jobs::{
    ApprovalPolicy, AsyncFileJobRegistry, CronSchedule, FileJobRegistry, JobRegistry, JobSpec,
    JobStatus,
};

/// Cron that never fires (31 Feb) — intent jobs are not scheduled; an operator executes them.
const NEVER_CRON: &str = "0 0 31 2 *";

/// Global cap on pending trade-intent jobs.
pub const MAX_PENDING_INTENTS: usize = 50;
/// Per-chat-session cap on pending trade-intent jobs.
pub const MAX_PENDING_INTENTS_PER_SESSION: usize = 5;

/// Trade-intent adapter: a validated, risk-dry-run-checked intent enqueues into the
/// [`JobRegistry`]-backed approval queue as a `PendingApproval` job — the NoFX human gate.
/// Never an autonomous dispatch (untrusted-AI principle); a missing registry or risk gate
/// fails closed with an explicit unavailable error.
pub struct FeedTradeIntentSink {
    registry: Option<Arc<dyn JobRegistry>>,
    gate: Option<SharedRiskEngine>,
    algo_id: String,
}

impl FeedTradeIntentSink {
    /// Builds the trade-intent adapter over a file-backed jobs registry (wrapped in
    /// [`AsyncFileJobRegistry`] so file I/O never runs on Tokio workers), the shared risk
    /// engine, and the operator-registered algo id.
    pub fn new(
        registry: Option<Arc<Mutex<FileJobRegistry>>>,
        gate: Option<SharedRiskEngine>,
        algo_id: impl Into<String>,
    ) -> Self {
        let registry: Option<Arc<dyn JobRegistry>> = registry
            .map(|r| Arc::new(AsyncFileJobRegistry::from_shared(r)) as Arc<dyn JobRegistry>);
        Self::with_registry(registry, gate, algo_id)
    }

    /// Builds the trade-intent adapter over any [`JobRegistry`] implementation
    /// (e.g. `SqlxJobRegistry` in multi-process deployments or [`AsyncFileJobRegistry`]).
    pub fn with_registry(
        registry: Option<Arc<dyn JobRegistry>>,
        gate: Option<SharedRiskEngine>,
        algo_id: impl Into<String>,
    ) -> Self {
        Self {
            registry,
            gate,
            algo_id: algo_id.into(),
        }
    }

    /// Builds an adapter with nothing wired — every call answers its explicit gap citation.
    pub fn stub() -> Self {
        Self {
            registry: None,
            gate: None,
            algo_id: String::new(),
        }
    }
}

impl Default for FeedTradeIntentSink {
    fn default() -> Self {
        Self::stub()
    }
}

fn rejected(message: String) -> TradeIntentStatus {
    TradeIntentStatus {
        intent_id: None,
        state: TradeIntentState::RiskRejected,
        message,
    }
}

#[async_trait]
impl TradeIntentSink for FeedTradeIntentSink {
    async fn propose_trade(
        &self,
        intent: &TradeIntent,
        origin: &IntentOrigin,
    ) -> Result<TradeIntentStatus, PortError> {
        let Some(registry) = &self.registry else {
            return Err(PortError::unavailable(
                "trade-intent approval queue not wired; see tantra-runtime/docs/gaps/0007 item 17",
            ));
        };
        let Some(gate) = &self.gate else {
            return Err(PortError::unavailable(
                "pre-trade risk gate not wired for chat trade intents; see tantra-agent gap 0012",
            ));
        };
        // Every intent must be attributable to a chat session so the per-session pending cap
        // applies; an unattributed intent is refused rather than counted only globally.
        if origin
            .session_id
            .as_deref()
            .is_none_or(|s| s.trim().is_empty())
        {
            return Ok(rejected(
                "trade intents require a chat session; none was attached".to_string(),
            ));
        }
        let decision = match intent.to_decision(&self.algo_id) {
            Ok(d) => d,
            Err(e) => return Ok(rejected(format!("invalid trade intent: {e}"))),
        };
        // Dry run on a clone so live OTR/refusal counters are untouched.
        let mut engine = gate.read(|e| e.clone());
        // Adapter boundary: the wall-clock read is allowed here (domain crates stay clock-free).
        if let Err(refusal) = engine.check_decision(&decision, chrono::Utc::now()) {
            return Ok(rejected(format!(
                "refused by the pre-trade risk gate: {refusal}"
            )));
        }

        let schedule = CronSchedule::new(NEVER_CRON)
            .map_err(|e| PortError::internal(format!("invalid never-cron: {e}")))?;
        let side = format!("{:?}", intent.side()).to_uppercase();
        let order_type = match intent.order_type() {
            IntentOrderType::Market => "market",
            IntentOrderType::Limit => "limit",
        };
        let (mode, paper) = match intent.mode() {
            TradeMode::Paper => ("paper", true),
            TradeMode::Live => ("live", false),
        };
        let mut spec = JobSpec::new(
            format!("trade-intent-{}-{side}", intent.instrument().symbol()),
            schedule,
        );
        // Unique name (the registry refuses duplicate names): stamp the minted job id in.
        spec.name = format!(
            "trade-intent-{}-{side}-{}",
            intent.instrument().symbol(),
            spec.id
        );
        // Typed fields only — the model-authored rationale never enters the goal text.
        let price_text = intent
            .limit_price()
            .map(|p| format!(" @ {}", p.value()))
            .unwrap_or_default();
        spec.goal = format!(
            "{mode} {side} {order_type} {} of {}{price_text} (algo {})",
            intent.quantity().value(),
            intent.instrument(),
            self.algo_id,
        );
        spec.status = JobStatus::PendingApproval;
        spec.approval_policy = ApprovalPolicy::Manual;
        spec.enabled = false;
        let meta = &mut spec.metadata;
        meta.insert("kind".to_string(), "trade-intent".to_string());
        meta.insert("instrument".to_string(), intent.instrument().to_string());
        meta.insert("side".to_string(), side);
        meta.insert("order_type".to_string(), order_type.to_string());
        meta.insert(
            "quantity".to_string(),
            intent.quantity().value().to_string(),
        );
        if let Some(price) = intent.limit_price() {
            meta.insert("price".to_string(), price.value().to_string());
        }
        meta.insert("mode".to_string(), mode.to_string());
        meta.insert("algo_id".to_string(), self.algo_id.clone());
        if let Some(session) = &origin.session_id {
            meta.insert("session_id".to_string(), session.clone());
        }
        if paper {
            meta.insert("x-papertrading".to_string(), "true".to_string());
        }
        if let Some(rationale) = intent.rationale() {
            meta.insert(
                "model_rationale".to_string(),
                rationale.chars().take(MAX_RATIONALE_CHARS).collect(),
            );
        }

        let all_jobs = registry
            .list_jobs()
            .await
            .map_err(|e| PortError::internal(e.to_string()))?;
        let pending: Vec<JobSpec> = all_jobs
            .into_iter()
            .filter(|j| {
                j.status == JobStatus::PendingApproval
                    && j.metadata.get("kind").map(String::as_str) == Some("trade-intent")
            })
            .collect();
        if pending.len() >= MAX_PENDING_INTENTS {
            return Ok(rejected(format!(
                "too many pending trade intents ({MAX_PENDING_INTENTS}); approve or reject some first"
            )));
        }
        if let Some(session) = &origin.session_id {
            let in_session = pending
                .iter()
                .filter(|j| j.metadata.get("session_id") == Some(session))
                .count();
            if in_session >= MAX_PENDING_INTENTS_PER_SESSION {
                return Ok(rejected(format!(
                    "too many pending trade intents for this session ({MAX_PENDING_INTENTS_PER_SESSION}); wait for operator review"
                )));
            }
        }
        let id = registry
            .add_job(spec)
            .await
            .map_err(|e| PortError::internal(e.to_string()))?;
        Ok(TradeIntentStatus {
            intent_id: Some(id.to_string()),
            state: TradeIntentState::PendingApproval,
            message: if paper {
                "paper trade intent held for human approval (PendingApproval); risk dry run passed"
                    .to_string()
            } else {
                "trade intent held for human approval (PendingApproval); risk dry run passed"
                    .to_string()
            },
        })
    }
}
