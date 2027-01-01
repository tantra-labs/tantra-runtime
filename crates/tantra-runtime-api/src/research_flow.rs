//! Typed wire DTOs for the health, backtest, sweep, strategy, dossier, library and trade-journal
//! operations (tantra-runtime gap 0079, plan 0020, wave 2c).
//!
//! Each serializes to the exact JSON the handler already emits.

use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_risk::RiskStatus;

/// `GET /health` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HealthResponse {
    /// Always `ok`.
    pub status: String,
    /// Library client state: `disabled`, `healthy` or `unhealthy`.
    pub library: String,
    /// Operational status of the risk gate.
    pub risk: RiskStatus,
    /// Whether risk persistence is `enabled` or `disabled`.
    pub risk_persistence: String,
}
