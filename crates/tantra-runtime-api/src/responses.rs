#![allow(missing_docs)]
//! Response DTOs. These are *records* (ADR 0012): unknown fields are ignored
//! on parse so an older client reads a newer server's response.
//!
//! Monetary and price-derived fields are exact [`rust_decimal::Decimal`]
//! amounts that serialize as strings; timestamps are
//! [`chrono::DateTime`]`<`[`chrono::Utc`]`>`.
use std::collections::BTreeMap;

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use tantra_core::{Bar, Currency, InstrumentId, OrderSide};

use tantra_research::{DossierId, ResearchDossier, UseCaseKind, VerificationStatus};

use crate::capabilities::Capabilities;
use crate::order_flow::OrderDto;
use crate::strategy_ir::StrategyIr;
use crate::wire::{
    ErrorDetail, Message, PortfolioAccount, PortfolioHolding, PortfolioPosition, QuoteTick, Trade,
    TradingState, ValidationBlock,
};

/// Capabilities response.
pub type CapabilitiesResponse = Capabilities;

/// Status of the single-session broker lease and outbound egress verification.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct SessionStatusDto {
    /// True when this runtime holds an active, non-expired broker session lease.
    pub active: bool,
    /// Current lease holder identifier (this runtime or the competing holder).
    pub holder: Option<String>,
    /// Current fencing epoch when a lease is held by this runtime.
    pub epoch: Option<u64>,
    /// Lifecycle state (`"inactive"`, `"active"`, `"renew_failed"`, `"expired"`, `"held_by_other"`).
    pub state: String,
    /// Market ticker/feed state (`"inactive"`, `"active"`).
    pub ticker_state: String,
    /// True when outbound egress verification succeeded or is not required.
    pub egress_ok: bool,
    /// True when another runtime instance currently holds the session lease.
    pub held_by_other: bool,
}

impl Default for SessionStatusDto {
    fn default() -> Self {
        Self {
            active: false,
            holder: None,
            epoch: None,
            state: "inactive".to_string(),
            ticker_state: "inactive".to_string(),
            egress_ok: true,
            held_by_other: false,
        }
    }
}

/// Instruments response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct InstrumentsResponse {
    /// Matching instruments, as of the requested snapshot.
    pub instruments: Vec<serde_json::Value>,
}

/// Quotes response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct QuotesResponse {
    /// Latest top-of-book per requested symbol.
    pub quotes: Vec<QuoteTick>,
}

/// Bars response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BarsResponse {
    /// Bars in ascending `ts_event` order.
    pub bars: Vec<Bar>,
}

/// One instrument that passed a screener scan.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ScreenerResultRow {
    /// The instrument that matched.
    pub instrument_id: InstrumentId,
    /// Latest value of every metric the filter reads, by key as written in the filter;
    /// `null` while a metric is still warming up. Decimal values serialize as strings.
    pub metrics: BTreeMap<String, Option<Decimal>>,
}

/// Screener scan response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ScreenerResponse {
    /// Matching instruments in instrument-id order.
    pub rows: Vec<ScreenerResultRow>,
    /// True when more instruments match beyond this page; pass `next_cursor` to continue.
    #[serde(default)]
    pub truncated: bool,
    /// Instrument id to pass as `cursor` for the next page; present only when `truncated`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// One side of the order book.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DepthLevel {
    /// Price.
    pub price: Decimal,
    /// Quantity resting at this price.
    pub qty: Decimal,
}

/// Depth (order book) response.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DepthResponse {
    /// Bid levels, best (highest) first.
    pub bids: Vec<DepthLevel>,
    /// Ask levels, best (lowest) first.
    pub asks: Vec<DepthLevel>,
}

/// A strategy that verified, with the id the server keeps it under.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CompiledStrategy {
    /// Content id: `sha256:` plus the hex digest of the canonical manifest JSON.
    /// The same manifest always has the same id; a backtest names it as `strategy`.
    pub id: String,
    /// The verified IR the manifest compiled to.
    pub ir: StrategyIr,
}

/// Parameter value kind for a built-in strategy parameter.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum StrategyParameterKind {
    Int,
    Decimal,
    Bool,
    String,
}

/// Specification of one parameter accepted by a built-in strategy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct StrategyParameterSpec {
    pub name: String,
    pub kind: StrategyParameterKind,
    pub default: serde_json::Value,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<serde_json::Value>,
    pub description: String,
}

/// Metadata for a built-in strategy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BuiltinStrategyDto {
    pub name: String,
    pub multi_instrument: bool,
    pub description: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub parameters: Vec<StrategyParameterSpec>,
}

/// Strategies response: the compiled strategies of this process, ordered by id.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct StrategiesResponse {
    /// Compiled strategies.
    pub strategies: Vec<CompiledStrategy>,
    /// Built-in strategies.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub builtin: Vec<BuiltinStrategyDto>,
}

/// Lifecycle of an asynchronous job.
///
/// `pending -> running -> completed | failed | cancelled`, plus `pending -> cancelled`.
/// The three terminal states are final (ADR 0017 decision 1; the transition table is
/// `RunStatus::next`). `Cancelled` was added within API v1 (ADR 0012 rule 2); exhaustive
/// decoders must be regenerated (rule 3).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
#[non_exhaustive]
pub enum RunStatus {
    /// Accepted, not started.
    Pending,
    /// In progress.
    Running,
    /// Finished successfully.
    Completed,
    /// Finished with a failure; see `error` on the response.
    Failed,
    /// Stopped before completing (ADR 0017: reachable only through graceful shutdown in v1).
    Cancelled,
}

/// Lifecycle of a backtest run or sweep job.
///
/// Named `RunStatus` and re-exported under the two names the plan's endpoint
/// list uses, so both spellings refer to one enum.
pub type BacktestStatus = RunStatus;

/// Lifecycle of a sweep job.
pub type SweepStatus = RunStatus;

/// Headline performance numbers for a completed backtest.
///
/// A fixed, documented set rather than a free-form object, so a dashboard can
/// bind to fields that are guaranteed present.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BacktestMetrics {
    /// Number of completed round trips.
    pub trades: u64,
    /// Net profit across the run.
    pub net_pnl: Decimal,
    /// Annualized Sharpe ratio.
    pub sharpe: Decimal,
    /// Maximum peak-to-trough drawdown, as a positive fraction.
    pub max_drawdown: Decimal,
    /// Total return as a fraction of initial capital.
    pub total_return: Decimal,
    /// Annualized money-weighted return (XIRR) as a fraction; only for runs with a cash-flow
    /// schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub xirr: Option<Decimal>,
    /// Cumulative time-weighted return as a fraction; only for runs with a cash-flow schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub twrr: Option<Decimal>,
    /// Initial capital plus credited contributions; only for runs with a cash-flow schedule.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_contributed: Option<Decimal>,
    /// Total statutory charges and brokerage paid across every fill (gap 0056 item 3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub total_fees: Option<Decimal>,
    /// Daily mark-to-market equity: the last mark of each IST session, oldest first, capped at
    /// `MAX_EQUITY_CURVE_POINTS` (the series is thinned evenly, keeping the final point, when
    /// the run spans more sessions). Empty on runs persisted before this field existed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub equity_curve: Vec<BacktestEquityPoint>,
    /// Rebalance events executed during the backtest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rebalances: Vec<BacktestRebalanceDto>,
    /// Final holdings at the end of the backtest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub final_holdings: Vec<BacktestHoldingDto>,
    /// Universe instruments ignored because one share was unaffordable.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ignored_unaffordable: Vec<tantra_core::InstrumentId>,
    /// Instruments that were never held during the backtest.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub never_held: Vec<tantra_core::InstrumentId>,
}

/// Rebalance event recorded during a backtest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BacktestRebalanceDto {
    pub date: String,
    pub injected_sip: Decimal,
    pub sells_value: Decimal,
    pub buys_value: Decimal,
    pub fees: Decimal,
    pub cash_after: Decimal,
}

/// Holding snapshot at the end of a backtest.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BacktestHoldingDto {
    pub instrument: tantra_core::InstrumentId,
    pub quantity: Decimal,
    pub market_value: Decimal,
    pub avg_price: Decimal,
}

/// Most points of [`BacktestMetrics::equity_curve`] a response carries.
pub const MAX_EQUITY_CURVE_POINTS: usize = 2_000;

/// One daily point of a backtest equity curve.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BacktestEquityPoint {
    /// IST session date, `YYYY-MM-DD`.
    pub date: String,
    /// Mark-to-market equity at the session's last mark (settled cash plus open positions).
    pub equity: Decimal,
    /// Settled cash at the session's last mark, when breakdown is available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cash: Option<Decimal>,
    /// Market value of invested positions at the session's last mark, when breakdown is available.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub invested: Option<Decimal>,
}

fn thin_indices(n: usize) -> Vec<usize> {
    if n <= MAX_EQUITY_CURVE_POINTS {
        (0..n).collect()
    } else {
        let mut idx: Vec<usize> = (0..MAX_EQUITY_CURVE_POINTS)
            .map(|i| i * (n - 1) / (MAX_EQUITY_CURVE_POINTS - 1))
            .collect();
        idx.dedup();
        idx
    }
}

/// The last equity mark of each IST session, thinned evenly to at most
/// [`MAX_EQUITY_CURVE_POINTS`] points (the final point is always kept).
pub fn daily_equity_curve(curve: &[(DateTime<Utc>, Decimal)]) -> Vec<BacktestEquityPoint> {
    let mut daily: Vec<(chrono::NaiveDate, Decimal)> = Vec::new();
    for &(ts, equity) in curve {
        let date = (ts + chrono::Duration::minutes(330)).date_naive();
        match daily.last_mut() {
            Some(last) if last.0 == date => last.1 = equity,
            _ => daily.push((date, equity)),
        }
    }
    thin_indices(daily.len())
        .into_iter()
        .map(|i| BacktestEquityPoint {
            date: daily[i].0.to_string(),
            equity: daily[i].1,
            cash: None,
            invested: None,
        })
        .collect()
}

/// The last equity mark of each IST session with cash and invested breakdown, thinned evenly
/// to at most [`MAX_EQUITY_CURVE_POINTS`] points (the final point is always kept).
pub fn daily_equity_curve_with_breakdown(
    curve: &[(DateTime<Utc>, Decimal, Decimal, Decimal)],
) -> Vec<BacktestEquityPoint> {
    let mut daily: Vec<(chrono::NaiveDate, Decimal, Decimal, Decimal)> = Vec::new();
    for &(ts, equity, cash, invested) in curve {
        let date = (ts + chrono::Duration::minutes(330)).date_naive();
        match daily.last_mut() {
            Some(last) if last.0 == date => {
                last.1 = equity;
                last.2 = cash;
                last.3 = invested;
            }
            _ => daily.push((date, equity, cash, invested)),
        }
    }
    thin_indices(daily.len())
        .into_iter()
        .map(|i| BacktestEquityPoint {
            date: daily[i].0.to_string(),
            equity: daily[i].1,
            cash: Some(daily[i].2),
            invested: Some(daily[i].3),
        })
        .collect()
}

/// Backtest response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BacktestResponse {
    /// Server-assigned run id.
    pub run_id: String,
    /// Current lifecycle state.
    pub status: RunStatus,
    /// Present once `status` is `completed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub metrics: Option<BacktestMetrics>,
    /// What the run did *not* model, stated explicitly.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<crate::profile::FreeFormJson>")]
    pub assumptions: Option<serde_json::Value>,
    /// Statistical overfitting validation block (E4-S6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation: Option<ValidationBlock>,
    /// Why the run failed; present only when `status` is `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorDetail>,
}

/// Default backtest response: an empty run id in `Pending` with no report.
impl Default for BacktestResponse {
    fn default() -> Self {
        Self {
            run_id: String::new(),
            status: RunStatus::Pending,
            metrics: None,
            assumptions: None,
            validation: None,
            error: None,
        }
    }
}

/// Sweep response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SweepResponse {
    /// Server-assigned job id.
    pub job_id: String,
    /// Current lifecycle state.
    pub status: RunStatus,
    /// Present once `status` is `completed`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub report: Option<SweepReportResponse>,
    /// Why the job failed; present only when `status` is `failed`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<ErrorDetail>,
}

/// Sweep results: best trials plus the ranking, in a deterministic order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SweepReportResponse {
    /// Trials ranked best-first by the fitness function.
    pub ranked: Vec<serde_json::Value>,
    /// Best trial's parameter set.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub best: Option<serde_json::Value>,
    /// Statistical overfitting validation block across sweep trials (E4-S6).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation: Option<ValidationBlock>,
}

/// `GET /orders` data: the caller's ledger rows, oldest first.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OrdersResponse {
    /// Orders matching the query.
    pub orders: Vec<OrderDto>,
}

/// Positions response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PositionsResponse {
    /// Open positions.
    pub positions: Vec<tantra_core::PortfolioPosition>,
}

/// Trades response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TradesResponse {
    /// Realized trades.
    pub trades: Vec<Trade>,
}

/// One stored portfolio in a [`PortfoliosListResponse`].
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioMetaDto {
    /// The portfolio id (`[A-Za-z0-9_-]`, 1..=64 bytes).
    pub portfolio_id: String,
    /// Stored revision, to send back as the expected revision on update or delete.
    pub revision: u64,
    /// Base currency of the portfolio.
    pub base_currency: Currency,
    /// Display name from the portfolio metadata (empty when unset).
    #[serde(default)]
    pub name: String,
    /// Workspace the portfolio belongs to, when set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
}

/// `GET /portfolios` response: the caller's stored portfolios, sorted by id.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfoliosListResponse {
    /// The stored portfolios.
    pub portfolios: Vec<PortfolioMetaDto>,
}

/// `DELETE /portfolios/{id}` response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioDeletedResponse {
    /// The id of the deleted portfolio.
    pub portfolio_id: String,
}

/// `GET /portfolio` response: the caller's valued portfolio (plan 0014 / gap 0040).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioSummaryResponse {
    /// The stored document revision the valuation ran over.
    pub revision: u64,
    /// The currency the totals are reported in.
    pub base_currency: Currency,
    /// The valued accounts.
    pub accounts: Vec<PortfolioAccount>,
    /// The valued open (non-delivery) positions, flattened across accounts.
    pub positions: Vec<PortfolioPosition>,
    /// The valued delivery holdings, flattened across accounts.
    pub holdings: Vec<PortfolioHolding>,
    /// Free cash over accounts in `base_currency` only.
    pub cash: Decimal,
    /// Market value of positions and holdings over accounts in `base_currency` only.
    pub positions_value: Decimal,
    /// `cash + positions_value` over accounts in `base_currency` only.
    pub equity: Decimal,
    /// Unrealized PnL over accounts in `base_currency` only.
    pub unrealized_pnl: Decimal,
    /// Realized PnL over accounts in `base_currency` only.
    pub realized_pnl: Decimal,
    /// Instruments with no live mark: valued at their average price (zero unrealized PnL).
    pub unmarked_instruments: Vec<InstrumentId>,
    /// Account ids not in `base_currency`, left out of the totals (no FX conversion yet).
    pub excluded_accounts: Vec<String>,
}

/// `GET /portfolio/accounts` response: the valued accounts of the caller's portfolio
/// (ADR 0032 §6). The full snapshot is `GET /portfolio`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioAccountsResponse {
    /// The valued accounts.
    pub accounts: Vec<PortfolioAccount>,
}

/// `GET /portfolio/positions` response: the valued open positions across the caller's accounts
/// (ADR 0032 §6). Delivery holdings are `GET /portfolio/holdings`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioPositionsResponse {
    /// The valued open positions, flattened across accounts.
    pub positions: Vec<PortfolioPosition>,
}

/// `GET /portfolio/holdings` response: the valued delivery holdings across the caller's accounts
/// (ADR 0032 §6).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioHoldingsResponse {
    /// The valued delivery holdings, flattened across accounts.
    pub holdings: Vec<PortfolioHolding>,
}

/// One frame of the run event stream (ADR 0021, `GET /backtests/{id}/events`).
///
/// A `Record` frame carries one journal `Message` with its 0-based line index; a `Status` frame
/// carries the manifest status with `seq` = the number of journal records delivered so far.
/// Every frame's `seq` is a valid resume token: resuming at `N` replays records with line
/// index `>= N`, so the stream neither skips nor repeats a record across a reconnect.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(tag = "kind", rename_all = "snake_case")]
#[allow(clippy::large_enum_variant)]
pub enum StreamFrame {
    /// The run's lifecycle state; emitted on connect, on every status change, and once more
    /// (terminal) when the stream ends. `error` is present only for a failed run.
    Status {
        /// The manifest status.
        status: RunStatus,
        /// Next journal line index to read (records delivered so far).
        seq: u64,
        /// Why the run failed; present only when `status` is `failed`.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<ErrorDetail>,
    },
    /// One journal record.
    Record {
        /// The record's 0-based line index in `events.ndjson`.
        seq: u64,
        /// The journal message.
        message: Message,
    },
}

/// `POST /bars` response: how many bars were handed to the bar pump.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BarsIngestResponse {
    /// Bars queued for the pump; the whole batch, or the request failed.
    pub accepted: u64,
}

/// `GET /trading-state` response: the operator trading state the write routes evaluate against.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TradingStateResponse {
    /// The current trading state.
    pub state: TradingState,
}

/// `PUT /trading-state` response: the state now in force and the one it replaced.
///
/// `previous == state` means the request changed nothing.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct TradingStateChange {
    /// The trading state now in force.
    pub state: TradingState,
    /// The trading state before this request.
    pub previous: TradingState,
}

/// Ledger entry for transaction journal (trades, fees, transfers, adjustments).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct LedgerEntry {
    /// Unique entry id.
    pub id: String,
    /// Event timestamp (UTC).
    pub ts_event: DateTime<Utc>,
    /// Human-readable date.
    pub date: String,
    /// Entry category.
    pub category: String,
    /// Description.
    pub description: String,
    /// Settlement currency.
    pub currency: Currency,
    /// Amount (positive = credit, negative = debit).
    pub amount: Decimal,
    /// Amount in USD (optional).
    pub amount_usd: Option<Decimal>,
    /// Running balance after this entry.
    pub balance: Decimal,
    /// Balance in USD (optional).
    pub balance_usd: Option<Decimal>,
    /// Wallet/account name.
    pub wallet: Option<String>,
    /// Instrument (optional).
    pub instrument: Option<String>,
    /// Side for trades (optional).
    pub side: Option<OrderSide>,
    /// Fees for this entry (optional).
    pub fees: Option<Decimal>,
}

/// Ledger history response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct LedgerHistoryResponse {
    /// Ledger entries.
    pub entries: Vec<LedgerEntry>,
    /// Total count.
    pub total_count: u64,
}

/// Tax transaction for STCG/LTCG reporting.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TaxTransaction {
    /// Unique transaction id.
    pub id: String,
    /// Event timestamp (UTC).
    pub ts_event: DateTime<Utc>,
    /// Human-readable sell date.
    pub date: String,
    /// Instrument name.
    pub instrument: String,
    /// Symbol.
    pub symbol: String,
    /// Exchange.
    pub exchange: String,
    /// Side (buy/sell).
    pub side: OrderSide,
    /// Quantity.
    pub quantity: Decimal,
    /// Buy price.
    pub buy_price: Decimal,
    /// Sell price.
    pub sell_price: Decimal,
    /// Buy date.
    pub buy_date: String,
    /// Sell date.
    pub sell_date: String,
    /// Holding period in days.
    pub holding_period_days: u64,
    /// Gross gain/loss.
    pub gain_loss: Decimal,
    /// Gross gain/loss in USD (optional).
    pub gain_loss_usd: Option<Decimal>,
    /// Short-term capital gain.
    pub stcg: Decimal,
    /// Long-term capital gain.
    pub ltcg: Decimal,
    /// Securities Transaction Tax.
    pub stt: Decimal,
    /// Stamp duty.
    pub stamp_duty: Decimal,
    /// Exchange charges.
    pub exchange_charges: Decimal,
    /// SEBI fees.
    pub sebi_fees: Decimal,
    /// GST.
    pub gst: Decimal,
    /// Total charges.
    pub total_charges: Decimal,
    /// Net gain/loss after charges.
    pub net_gain_loss: Decimal,
    /// Tax liability.
    pub tax_liability: Decimal,
    /// Category (STCG/LTCG/Exempt).
    pub category: String,
}

/// Tax report response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TaxReportResponse {
    /// Tax transactions.
    pub transactions: Vec<TaxTransaction>,
    /// Total count.
    pub total_count: u64,
    /// Summary totals.
    pub summary: TaxReportSummary,
}

/// Tax report summary.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TaxReportSummary {
    /// Total STCG.
    pub total_stcg: Decimal,
    /// Total LTCG.
    pub total_ltcg: Decimal,
    /// Total STT.
    pub total_stt: Decimal,
    /// Total stamp duty.
    pub total_stamp_duty: Decimal,
    /// Total exchange charges.
    pub total_exchange_charges: Decimal,
    /// Total SEBI fees.
    pub total_sebi_fees: Decimal,
    /// Total GST.
    pub total_gst: Decimal,
    /// Total net gain/loss.
    pub total_net_gain_loss: Decimal,
    /// Total tax liability.
    pub total_tax_liability: Decimal,
}

/// Portfolio snapshot entry (historical).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct SnapshotEntry {
    /// Snapshot id.
    pub id: String,
    /// Timestamp (UTC).
    pub ts_event: DateTime<Utc>,
    /// Human-readable date.
    pub date: String,
    /// Total equity.
    pub total_equity: Decimal,
    /// Total cash.
    pub total_cash: Decimal,
    /// Positions value.
    pub positions_value: Decimal,
    /// Unrealized PnL.
    pub unrealized_pnl: Decimal,
    /// Realized PnL.
    pub realized_pnl: Decimal,
    /// Day change.
    pub day_change: Decimal,
    /// Day change percentage.
    pub day_change_pct: Decimal,
    /// Number of accounts.
    pub accounts: u32,
    /// Number of positions.
    pub positions: u32,
}

/// Portfolio snapshots response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioSnapshotsResponse {
    /// Snapshot entries.
    pub snapshots: Vec<SnapshotEntry>,
    /// Total count.
    pub total_count: u64,
}

/// Position audit trail entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct AuditEntry {
    /// Entry id.
    pub id: String,
    /// Timestamp (UTC).
    pub ts_event: DateTime<Utc>,
    /// Human-readable date.
    pub date: String,
    /// Instrument.
    pub instrument: String,
    /// Side.
    pub side: OrderSide,
    /// Quantity change.
    pub quantity_change: Decimal,
    /// Price.
    pub price: Decimal,
    /// Position after change.
    pub position_after: Decimal,
    /// Average price after.
    pub avg_price_after: Decimal,
    /// Realized PnL from this change.
    pub realized_pnl: Decimal,
    /// Order id that caused the change.
    pub order_id: String,
    /// Change reason.
    pub reason: String,
}

/// Position audit trail response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PositionAuditTrailResponse {
    /// Audit entries.
    pub entries: Vec<AuditEntry>,
    /// Total count.
    pub total_count: u64,
}

/// Concentration risk entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ConcentrationEntry {
    /// Instrument.
    pub instrument: String,
    /// Symbol.
    pub symbol: String,
    /// Exchange.
    pub exchange: String,
    /// Market value.
    pub market_value: Decimal,
    /// Percentage of portfolio.
    pub pct_of_portfolio: Decimal,
    /// Quantity.
    pub quantity: Decimal,
    /// Average price.
    pub avg_price: Decimal,
    /// Current mark.
    pub mark: Decimal,
    /// Unrealized PnL.
    pub unrealized_pnl: Decimal,
    /// Realized PnL.
    pub realized_pnl: Decimal,
    /// Sector (optional).
    pub sector: Option<String>,
}

/// Concentration risk response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ConcentrationRiskResponse {
    /// Concentration entries.
    pub entries: Vec<ConcentrationEntry>,
    /// Total portfolio value.
    pub total_portfolio_value: Decimal,
    /// Herfindahl-Hirschman Index.
    pub hhi: Decimal,
    /// Top 5 concentration.
    pub top5_concentration: Decimal,
    /// Top 10 concentration.
    pub top10_concentration: Decimal,
}

/// Weighted average cost entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WACEntry {
    /// Instrument.
    pub instrument: String,
    /// Symbol.
    pub symbol: String,
    /// Exchange.
    pub exchange: String,
    /// Quantity.
    pub quantity: Decimal,
    /// Weighted average cost.
    pub weighted_avg_cost: Decimal,
    /// Current mark.
    pub mark: Decimal,
    /// Market value.
    pub market_value: Decimal,
    /// Unrealized PnL.
    pub unrealized_pnl: Decimal,
    /// Realized PnL.
    pub realized_pnl: Decimal,
    /// Total cost basis.
    pub total_cost_basis: Decimal,
    /// Total proceeds.
    pub total_proceeds: Decimal,
}

/// Weighted average cost response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct WeightedAverageCostResponse {
    /// WAC entries.
    pub entries: Vec<WACEntry>,
}

/// Fees report entry.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FeeEntry {
    /// Entry id.
    pub id: String,
    /// Timestamp (UTC).
    pub ts_event: DateTime<Utc>,
    /// Human-readable date.
    pub date: String,
    /// Fee type.
    pub fee_type: String,
    /// Instrument (optional).
    pub instrument: Option<String>,
    /// Amount.
    pub amount: Decimal,
    /// Currency.
    pub currency: Currency,
    /// Related order id (optional).
    pub order_id: Option<String>,
}

/// Fees report response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FeesReportResponse {
    /// Fee entries.
    pub entries: Vec<FeeEntry>,
    /// Total count.
    pub total_count: u64,
    /// Summary by fee type.
    pub by_type: Vec<FeeTypeSummary>,
}

/// Fee type summary.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FeeTypeSummary {
    /// Fee type.
    pub fee_type: String,
    /// Total amount.
    pub total_amount: Decimal,
    /// Count.
    pub count: u64,
}

/// Portfolio value chart point (equity curve).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EquityPoint {
    /// Timestamp (UTC).
    pub ts_event: DateTime<Utc>,
    /// Human-readable date.
    pub date: String,
    /// Equity value.
    pub equity: Decimal,
    /// Cash.
    pub cash: Decimal,
    /// Positions value.
    pub positions_value: Decimal,
    /// Unrealized PnL.
    pub unrealized_pnl: Decimal,
    /// Realized PnL.
    pub realized_pnl: Decimal,
    /// Drawdown from peak.
    pub drawdown: Decimal,
    /// Drawdown percentage.
    pub drawdown_pct: Decimal,
}

/// Portfolio value chart response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioValueChartResponse {
    /// Equity curve points.
    pub points: Vec<EquityPoint>,
    /// Summary metrics.
    pub summary: EquityCurveSummary,
}

/// Equity curve summary.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct EquityCurveSummary {
    /// Starting equity.
    pub start_equity: Decimal,
    /// Ending equity.
    pub end_equity: Decimal,
    /// Total return.
    pub total_return: Decimal,
    /// Total return percentage.
    pub total_return_pct: Decimal,
    /// Max drawdown.
    pub max_drawdown: Decimal,
    /// Max drawdown percentage.
    pub max_drawdown_pct: Decimal,
    /// Sharpe ratio (if available).
    pub sharpe: Option<Decimal>,
}

/// Fill entry (fill-level detail for an order).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct FillEntry {
    /// Fill id.
    pub id: String,
    /// Order id.
    pub order_id: String,
    /// Timestamp (UTC).
    pub ts_event: DateTime<Utc>,
    /// Human-readable date.
    pub date: String,
    /// Instrument.
    pub instrument: String,
    /// Side.
    pub side: OrderSide,
    /// Fill quantity.
    pub quantity: Decimal,
    /// Fill price.
    pub price: Decimal,
    /// Costs.
    pub costs: Decimal,
    /// Currency.
    pub currency: Currency,
}

/// Order fills response.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OrderFillsResponse {
    /// Fill entries.
    pub fills: Vec<FillEntry>,
    /// Total count.
    pub total_count: u64,
}

/// One instrument's gross weight in a concentration read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct InstrumentWeightDto {
    /// The instrument.
    pub instrument: InstrumentId,
    /// Weight in `[0, 1]` of gross invested exposure (cash is not weighted).
    pub weight: Decimal,
}

/// One underlying's gross weight in a concentration read.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct UnderlyingWeightDto {
    /// The underlying (instrument id text).
    pub underlying: String,
    /// Weight in `[0, 1]` of gross invested exposure (cash is not weighted).
    pub weight: Decimal,
}

/// Look-back window of the time-series risk block (`tantra-runtime/docs/gaps/0050`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub enum RiskRangeDto {
    /// About three months (63 trading days).
    #[serde(rename = "3M")]
    M3,
    /// About six months (126 trading days).
    #[serde(rename = "6M")]
    M6,
    /// One year (252 trading days).
    #[serde(rename = "1Y")]
    Y1,
    /// Two years (504 trading days).
    #[serde(rename = "2Y")]
    Y2,
    /// Three years (756 trading days).
    #[serde(rename = "3Y")]
    Y3,
    /// Five years (1260 trading days).
    #[serde(rename = "5Y")]
    Y5,
}

impl RiskRangeDto {
    /// Trading days kept in the window.
    #[must_use]
    pub fn trading_days(self) -> usize {
        match self {
            Self::M3 => 63,
            Self::M6 => 126,
            Self::Y1 => 252,
            Self::Y2 => 504,
            Self::Y3 => 756,
            Self::Y5 => 1260,
        }
    }

    /// Calendar days to read bars back from `as_of`.
    #[must_use]
    pub fn lookback_days(self) -> i64 {
        match self {
            Self::M3 => 110,
            Self::M6 => 210,
            Self::Y1 => 400,
            Self::Y2 => 780,
            Self::Y3 => 1150,
            Self::Y5 => 1900,
        }
    }

    /// Parses the wire spelling (`3M`, `6M`, `1Y`, `2Y`, `3Y`, `5Y`).
    #[must_use]
    pub fn parse(s: &str) -> Option<Self> {
        match s {
            "3M" => Some(Self::M3),
            "6M" => Some(Self::M6),
            "1Y" => Some(Self::Y1),
            "2Y" => Some(Self::Y2),
            "3Y" => Some(Self::Y3),
            "5Y" => Some(Self::Y5),
            _ => None,
        }
    }
}

/// A metric that could not be computed, with a `code: message` reason.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct MetricUnavailableDto {
    /// Metric name.
    pub metric: String,
    /// Reason (`code: message`).
    pub reason: String,
}

/// An instrument left out of the time-series math.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ExcludedInstrumentDto {
    /// The excluded instrument.
    pub instrument: InstrumentId,
    /// Reason (`code: message`).
    pub reason: String,
}

/// Per-holding time-series risk attribution.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct HoldingRiskAttributionDto {
    /// The instrument.
    pub instrument: InstrumentId,
    /// Signed weight, renormalized over included instruments (`sum |w| = 1`).
    pub weight: Decimal,
    /// Euler share of portfolio variance.
    pub risk_share: Option<Decimal>,
    /// Annualized volatility.
    pub volatility: Option<Decimal>,
    /// Maximum drawdown (positive fraction).
    pub max_drawdown: Option<Decimal>,
    /// Beta against the benchmark.
    pub beta: Option<Decimal>,
    /// Annualized return.
    pub annual_return: Option<Decimal>,
    /// Why a metric is missing, when one is.
    pub unavailable_reason: Option<String>,
}

/// Correlation matrix over the included instruments (diagonal is 1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CorrelationMatrixDto {
    /// Row/column instruments.
    pub symbols: Vec<InstrumentId>,
    /// Pearson correlations; `None` when undefined.
    pub values: Vec<Vec<Option<Decimal>>>,
}

/// Time-series risk of the portfolio at constant current weights (`tantra-runtime/docs/gaps/0050`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TimeSeriesRiskDto {
    /// Requested window.
    pub range: RiskRangeDto,
    /// Last date of the window.
    pub as_of: NaiveDate,
    /// Aligned daily closes used.
    pub observation_days: u32,
    /// False when nothing could be computed.
    pub available: bool,
    /// Why not available.
    pub unavailable_reason: Option<String>,
    /// Annualized return.
    pub annual_return: Option<Decimal>,
    /// Sharpe ratio (rf = 0, 252 periods).
    pub sharpe_ratio: Option<Decimal>,
    /// Annualized volatility.
    pub volatility: Option<Decimal>,
    /// Maximum drawdown.
    pub max_drawdown: Option<Decimal>,
    /// 95% historical VaR (positive loss).
    pub value_at_risk_95: Option<Decimal>,
    /// 95% historical CVaR (positive loss).
    pub conditional_value_at_risk_95: Option<Decimal>,
    /// Beta against the benchmark.
    pub beta: Option<Decimal>,
    /// Annualized tracking error.
    pub tracking_error: Option<Decimal>,
    /// Annual return minus benchmark annual return.
    pub excess_return: Option<Decimal>,
    /// Best daily return.
    pub best_day: Option<Decimal>,
    /// Worst daily return.
    pub worst_day: Option<Decimal>,
    /// Resolved benchmark.
    pub benchmark: Option<InstrumentId>,
    /// Benchmark as requested.
    pub benchmark_requested: String,
    /// Whether benchmark metrics were computed.
    pub benchmark_available: bool,
    /// Human-readable benchmark status.
    pub benchmark_metrics_unavailable_reason: String,
    /// Metrics that could not be computed.
    pub metric_notes: Vec<MetricUnavailableDto>,
    /// Per-holding attribution, largest absolute weight first.
    pub attribution: Vec<HoldingRiskAttributionDto>,
    /// Correlation matrix, when at least two instruments are included.
    pub correlations: Option<CorrelationMatrixDto>,
    /// Instruments left out, with reasons.
    pub excluded_instruments: Vec<ExcludedInstrumentDto>,
}

/// `GET /portfolios/{id}/risk` response: concentration of the live-marked book, weighting shorts
/// by gross exposure (`tantra-ledger/docs/gaps/0025`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioRiskResponse {
    /// The portfolio id.
    pub portfolio_id: String,
    /// The currency the figures are in.
    pub base_currency: Currency,
    /// Net equity as `/portfolios/{id}` reports it (`cash + Σ signed market value`).
    pub equity: Decimal,
    /// Gross equity: gross invested exposure plus non-negative cash.
    pub gross_equity: Decimal,
    /// Gross invested exposure (sum of absolute market values).
    pub gross_exposure: Decimal,
    /// Herfindahl-Hirschman index of the weights (`0..=1`).
    pub hhi: Decimal,
    /// `1 / hhi` (0 when empty).
    pub effective_n: Decimal,
    /// Largest single weight.
    pub max_single_weight: Decimal,
    /// Per-instrument weights, largest first.
    pub weights: Vec<InstrumentWeightDto>,
    /// Sector weights; unclassified instruments omitted.
    pub sector_weights: Vec<tantra_research::SectorWeight>,
    /// Underlying weights; instruments without an underlying omitted.
    pub underlying_weights: Vec<UnderlyingWeightDto>,
    /// Instruments held net short (weighted by gross exposure).
    pub short_instruments: Vec<InstrumentId>,
    /// Held instruments with no sector classification.
    pub unclassified_instruments: Vec<InstrumentId>,
    /// Instruments with no live mark (valued at average price).
    pub unmarked_instruments: Vec<InstrumentId>,
    /// Account ids not in the base currency, left out.
    pub excluded_accounts: Vec<String>,
    /// Always false since runtime gap 0061 (cash is no longer clamped); kept for wire compatibility.
    pub cash_clamped: bool,
    /// Time-series risk block; present only when `?range=` was requested.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub time_series: Option<TimeSeriesRiskDto>,
}

/// One proposed trade of `POST /portfolios/{id}/impact`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ImpactTradeDto {
    /// The traded instrument.
    pub instrument: InstrumentId,
    /// Buy or sell.
    pub side: OrderSide,
    /// Traded quantity.
    pub quantity: tantra_core::Quantity,
    /// Execution price assumption; the live mark when omitted.
    #[serde(default)]
    pub price: Option<tantra_core::Price>,
}

/// `POST /portfolios/{id}/impact` request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PortfolioImpactRequest {
    /// The proposed trades (1 to 50).
    pub trades: Vec<ImpactTradeDto>,
    /// Concentration limits; unset limits are not enforced.
    #[serde(default)]
    pub limits: tantra_risk::ConcentrationLimits,
}

/// Pre/post weight of one instrument or underlying touched by the gate.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GateInstrumentWeightDto {
    /// The instrument (or underlying).
    pub instrument: InstrumentId,
    /// Weight (fraction of equity) before the proposal.
    pub pre_weight: Decimal,
    /// Weight (fraction of equity) after the proposal.
    pub post_weight: Decimal,
}

/// Pre/post weight of one sector touched by the gate.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GateSectorWeightDto {
    /// The sector.
    pub sector: tantra_core::Sector,
    /// Weight (fraction of equity) before the proposal.
    pub pre_weight: Decimal,
    /// Weight (fraction of equity) after the proposal.
    pub post_weight: Decimal,
}

/// Wire form of `tantra_risk::ConcentrationReport`, whose map keys are not JSON object keys.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct GateReportDto {
    /// Touched instruments.
    pub instruments: Vec<GateInstrumentWeightDto>,
    /// Touched underlyings.
    pub underlyings: Vec<GateInstrumentWeightDto>,
    /// Touched sectors (only when classified).
    pub sectors: Vec<GateSectorWeightDto>,
    /// Effective holdings before the proposal.
    pub pre_effective_holdings: Decimal,
    /// Effective holdings after the proposal.
    pub post_effective_holdings: Decimal,
}

/// `POST /portfolios/{id}/impact` response: a what-if, never an order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioImpactResponse {
    /// The portfolio id.
    pub portfolio_id: String,
    /// Before/after concentration delta of the gross book.
    pub delta: tantra_research::PortfolioImpactDelta,
    /// Whether the pure concentration gate passes; `None` when it was skipped.
    pub gate_passed: Option<bool>,
    /// The gate's report when it ran and passed.
    pub gate_report: Option<GateReportDto>,
    /// The gate's refusal when it ran and refused (reported in the 200 body).
    pub gate_refusal: Option<tantra_risk::RiskRefusal>,
    /// Why the gate was skipped, when it was.
    pub gate_skipped: Option<String>,
    /// Touched instruments with no sector classification.
    pub unclassified_instruments: Vec<InstrumentId>,
    /// Always false since runtime gap 0061 (cash is no longer clamped); kept for wire compatibility.
    pub cash_clamped: bool,
}

/// The server's own check of a dossier's verification receipt (plan 0014 Phase B, gap 0041).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct DossierServerCheckDto {
    /// Effective status: the claimed status, downgraded `verified` -> `partial_unavailable` when
    /// some claims could not be checked server-side.
    pub status: VerificationStatus,
    /// Claims the server verified, e.g. `backtest_run:<id>`.
    pub checked: Vec<String>,
    /// Claims the server could not verify, each with the reason.
    pub unverifiable: Vec<String>,
}

/// `GET /research/dossiers/{id}` and `POST /research/dossiers` response (gap 0041). The dossier
/// keeps the agent's claimed receipt unchanged; `server_check` carries the server's verdict.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ResearchDossierResponse {
    /// The stored dossier, exactly as submitted.
    pub dossier: ResearchDossier,
    /// The server-side receipt check.
    pub server_check: DossierServerCheckDto,
    /// When the dossier was stored.
    pub created_at: DateTime<Utc>,
}

/// One row of `GET /research/dossiers` (gap 0041).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ResearchDossierMetaDto {
    /// The dossier id.
    pub dossier_id: DossierId,
    /// The use case the dossier answers.
    pub use_case: UseCaseKind,
    /// The status the agent claimed on the receipt.
    pub claimed_status: VerificationStatus,
    /// The status after the server-side check.
    pub server_status: VerificationStatus,
    /// The research question.
    pub question: String,
    /// When the dossier was stored.
    pub created_at: DateTime<Utc>,
}

/// `GET /research/dossiers` response, newest first (gap 0041).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ResearchDossiersListResponse {
    /// The caller's dossiers.
    pub dossiers: Vec<ResearchDossierMetaDto>,
}
