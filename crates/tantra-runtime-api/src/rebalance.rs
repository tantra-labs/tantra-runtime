//! Wire DTOs for `POST /api/v2/portfolios/{id}/rebalance` (gap 0056 item 4): a dry-run
//! equal-weight whole-share rebalance preview computed by `tantra-ledger`
//! (`rebalance_equal_weight_lot_pool`). Exact `Decimal` strings throughout; nothing is traded.

use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_core::{Currency, InstrumentId};

/// Most instruments one rebalance may span.
pub const MAX_REBALANCE_UNIVERSE: usize = 100;

fn default_true() -> bool {
    true
}

/// `POST /portfolios/{id}/rebalance` request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PortfolioRebalanceRequest {
    /// Target universe (1 to 100). Empty: the instruments currently held long.
    #[serde(default)]
    pub universe: Vec<InstrumentId>,
    /// Fresh SIP tranches injected before rebalancing: `lots * sum(prices)` (default 0).
    #[serde(default)]
    pub lots: Decimal,
    /// Fresh SIP cash injected before rebalancing, added to the pool as-is and never rescaled by
    /// pruning (default 0). Mutually exclusive with a positive `lots`.
    #[serde(default)]
    pub sip_amount: Decimal,
    /// Spend residual cash on one-share buys of the most underweight names (default true).
    #[serde(default = "default_true")]
    pub sweep_residual: bool,
    /// Drop universe names that one equal-weight target cannot afford one share of, unless held.
    #[serde(default)]
    pub ignore_unaffordable: bool,
    /// When true, execute the generated rebalance orders instead of only previewing.
    #[serde(default)]
    pub execute: bool,
}

/// One whole-share trade of the plan, priced at the live mark.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RebalanceLegDto {
    /// The instrument.
    pub instrument: InstrumentId,
    /// Whole shares.
    pub quantity: Decimal,
    /// The live mark the plan used.
    pub price: Decimal,
    /// Fees one order of this final consolidated leg would incur (delivery equity).
    pub fee: crate::fees::FeeBreakdownDto,
}

/// Post-trade quantity of one instrument.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RebalanceTargetDto {
    /// The instrument.
    pub instrument: InstrumentId,
    /// Whole shares held after the plan.
    pub quantity: Decimal,
    /// The live mark the plan used, for traded and untraded names alike.
    pub price: Decimal,
}

/// Outcome of one executed rebalance order.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct RebalanceOrderResultDto {
    /// The instrument.
    pub instrument: InstrumentId,
    /// Order side (buy or sell).
    pub side: tantra_core::OrderSide,
    /// Order quantity.
    pub quantity: Decimal,
    /// Broker or OMS order id, when accepted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_id: Option<String>,
    /// Execution status.
    pub status: String,
    /// Error message, if the order failed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
}

/// Dry-run rebalance preview.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioRebalanceResponse {
    /// The stored document revision the plan ran over.
    pub revision: u64,
    /// Currency of every amount.
    pub currency: Currency,
    /// Always true: the preview trades nothing.
    pub dry_run: bool,
    /// Fresh budget injected: `sip_amount`, or `lots * sum(prices)`.
    pub sip_budget: Decimal,
    /// Cash + budget + market value before any trade.
    pub total_equity_before_trades: Decimal,
    /// Equal-weight target value per instrument.
    pub per_stock_target: Decimal,
    /// Whole-share sells (executed first).
    pub sells: Vec<RebalanceLegDto>,
    /// Whole-share buys.
    pub buys: Vec<RebalanceLegDto>,
    /// Post-trade quantity per instrument.
    pub target_quantities: Vec<RebalanceTargetDto>,
    /// The planner's conservative fee total (residual-sweep buys are costed one share at a time),
    /// so it may exceed the sum of the per-leg `fee.total` values by a few paise or rupees.
    pub fees: Decimal,
    /// Cash left after all trades.
    pub cash_after: Decimal,
    /// Universe names pruned by `ignore_unaffordable`.
    pub ignored_unaffordable: Vec<InstrumentId>,
    /// Instruments that end with zero shares.
    pub unaffordable: Vec<InstrumentId>,
    /// Executed order outcomes when `execute` was true.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub executed_orders: Vec<RebalanceOrderResultDto>,
}
