//! Runtime actor wiring [`tantra_agent_trader_loop::TraderLoop`] to the hash-chained
//! [`tantra_agent_replay::SqliteDecisionAuditStore`] (`TANTRA_DECISION_AUDIT_DB`), live
//! [`QuoteReader`] reference prices, and [`tantra_risk::RiskEngine`] (`tantra-agent` gap 0021).

use std::sync::Arc;

use chrono::{DateTime, Utc};
use rust_decimal_macros::dec;
use tantra_agent_replay::{DecisionAuditWriter, ReplayError, SqliteDecisionAuditStore};
use tantra_agent_trader_loop::{SamplingFingerprint, TraderConfig, TraderError, TraderLoop};
use tantra_core::{Decision, InstrumentId, Price};
use tantra_runtime_engine::runtime::market_feed::ports::QuoteReader;

/// Normalizes a raw `TANTRA_DECISION_AUDIT_DB` path or SQLite URL into a `sqlite:` connection
/// URL accepted by [`SqliteDecisionAuditStore::connect`].
pub fn normalize_sqlite_url(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.starts_with("sqlite:") {
        trimmed.to_string()
    } else {
        format!("sqlite://{trimmed}")
    }
}

/// Errors produced when connecting or executing a [`TraderLoopActor`] turn.
#[derive(Debug, thiserror::Error)]
pub enum TraderLoopActorError {
    /// Failed to open or query the SQLite decision-audit store.
    #[error("decision audit store error: {0}")]
    Audit(#[from] ReplayError),
    /// Failed while running a trader-loop decision turn.
    #[error("trader loop error: {0}")]
    Trader(#[from] TraderError),
}

/// Runtime actor driving [`TraderLoop`] against live [`QuoteReader`] quotes, an async-locked
/// [`tantra_risk::RiskEngine`], and an attached decision-audit store.
pub struct TraderLoopActor {
    trader_loop: TraderLoop,
    risk_engine: Arc<tokio::sync::Mutex<tantra_risk::RiskEngine>>,
    quotes: Arc<dyn QuoteReader>,
}

impl TraderLoopActor {
    /// Wraps an already-configured [`TraderLoop`] with its risk engine and quote reader.
    pub fn new(
        trader_loop: TraderLoop,
        risk_engine: Arc<tokio::sync::Mutex<tantra_risk::RiskEngine>>,
        quotes: Arc<dyn QuoteReader>,
    ) -> Self {
        Self {
            trader_loop,
            risk_engine,
            quotes,
        }
    }

    /// Connects a [`SqliteDecisionAuditStore`] at `db_url` (normalized via
    /// [`normalize_sqlite_url`]), attaches it to a new [`TraderLoop`] with `sampling`, and
    /// returns both the actor and the shared store (so `/api/v2/mcp`'s `explain_decision` can
    /// read from the same handle).
    pub async fn connect_sqlite(
        config: TraderConfig,
        db_url: &str,
        sampling: SamplingFingerprint,
        risk_engine: Arc<tokio::sync::Mutex<tantra_risk::RiskEngine>>,
        quotes: Arc<dyn QuoteReader>,
    ) -> Result<(Self, Arc<SqliteDecisionAuditStore>), TraderLoopActorError> {
        let normalized = normalize_sqlite_url(db_url);
        let store = Arc::new(SqliteDecisionAuditStore::connect(&normalized).await?);
        let writer: Arc<dyn DecisionAuditWriter> =
            Arc::clone(&store) as Arc<dyn DecisionAuditWriter>;
        let trader_loop = TraderLoop::new(config).with_decision_audit(writer, sampling);
        Ok((Self::new(trader_loop, risk_engine, quotes), store))
    }

    /// Derives the reference [`Price`] for `instrument` from the latest quote.
    async fn reference_price(&self, instrument: &InstrumentId) -> Option<Price> {
        let quote = self
            .quotes
            .read_quote(instrument, None)
            .await
            .ok()
            .flatten()?;
        let mid = (quote.bid_price().as_decimal() + quote.ask_price().as_decimal()) / dec!(2);
        Some(Price::new(mid))
    }

    /// Executes one full decision turn for `instrument` at `now` with `market_context_json`,
    /// passing the live quote reference price and instrument price band into [`TraderLoop`].
    pub async fn run_turn(
        &self,
        instrument: &InstrumentId,
        now: DateTime<Utc>,
        market_context_json: &str,
    ) -> Result<Decision, TraderLoopActorError> {
        let reference_price = self.reference_price(instrument).await;
        let mut engine = self.risk_engine.lock().await;
        let price_band = engine.price_band(instrument);
        let decision = self
            .trader_loop
            .run_with_context(
                &mut engine,
                now,
                market_context_json,
                reference_price,
                price_band.as_ref(),
            )
            .await?;
        Ok(decision)
    }
}
