//! Wire DTOs for `POST /api/v2/trade-plan` (plan 0006 P4): stateless trade-plan
//! preview over recent daily bars, ATR(14)/SMA/ADV20 indicators, and optional
//! chart-pattern detection. Exact `Decimal`s throughout; places no orders.

use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_core::InstrumentId;
use tantra_core::chart_pattern::ChartPattern;
use tantra_research::trade_plan::TradePlan;

/// `POST /api/v2/trade-plan` request body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TradePlanPreviewRequest {
    /// Target instrument identifier (e.g. `"NSE:RELIANCE-EQ"`).
    pub symbol: InstrumentId,
    /// Canonical trade-plan preset identifier (e.g. `"ee_plus"`, `"qullamaggie"`, `"atr_swing"`).
    pub preset: String,
    /// Deployed capital in the instrument's settlement currency.
    pub capital: Decimal,
    /// Optional per-trade risk fraction (e.g. `0.01` for 1%).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub risk_pct: Option<Decimal>,
    /// Whether to anchor on the latest detected chart pattern when available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub use_pattern: Option<bool>,
    /// Optional strict overrides for the preset specification.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub overrides: Option<serde_json::Value>,
}

/// `POST /api/v2/trade-plan` response body.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TradePlanPreviewResponse {
    /// Quantized, risk-sized trade plan.
    pub plan: TradePlan,
    /// Detected chart pattern used to anchor the plan, if `use_pattern` was enabled and one was found.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pattern: Option<ChartPattern>,
}
