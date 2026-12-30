//! Pure event-driven backtesting engine enforcing research-live parity.
//!
//! Drives the real, sync, context-driven [`crate::strategy::Strategy`] trait
//! through [`crate::strategy::StrategyRunner`] — the same runner used by live
//! and paper trading — so a backtest gets the identical pre-trade risk
//! gating, warm-up-bar suppression, and intent/order rejection bookkeeping
//! as every other execution mode, instead of reimplementing a subset of it
//! inline.
//!
//! # Research-live parity cost & settlement (Phase 4.2: ledger canonicalization)
//! Statutory fee computation (`tantra_ledger::journal::TaxCalculator`),
//! double-entry journal posting (`tantra_ledger::journal::Transaction::try_new` and `try_from_money_legs`),
//! position/PnL tracking (`tantra_ledger::portfolio::{AccountState}` with `apply_position_fill`),
//! and ICCL T+1 Demat settlement timing & margin holdbacks
//! (`tantra_ledger::portfolio::{ClearingCalendar, DematHoldings, SettlementEngine}`) are all
//! delegated to the `tantra-ledger` crates the live-trading actor path also uses.
//!
//! # L2 Order Book Simulation (Phase 4.1, plan 0005 D4 / T14.8)
//! The engine supports optional L2 order book depth simulation by driving
//! the shared [`tantra_exec_paper::PaperExchange`] as its matching venue
//! (extracted from this crate's inline `sim::l2_book` book in P0 with
//! byte-identical matching; `sim::` remains for the E9 parity test). The
//! engine keeps its own latency gating, slippage-impact accounting, and
//! ledger fill accounting; the exchange is the pure matching venue, with the
//! configured adverse-fill model threaded into its own (structurally
//! identical) `tantra_exec_paper::AdverseFillModel`. Enable
//! via `BacktestConfig::with_l2_simulation()`.
//!
//! # MIS 15:20 Square-off (Phase 4.1)
//! The engine enforces mandatory intraday square-off at 15:20 IST for all
//! open MIS (Margin Intraday Square-off) positions, as per SEBI regulations.

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use rust_decimal::prelude::ToPrimitive;
use rust_decimal_macros::dec;
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet, VecDeque};
use std::sync::Arc;
use tantra_core::{
    CashFlowEvent, CashFlowSchedule, CoreError, CountryCode, Currency, Exchange, FeeBreakdown,
    FeeEstimateRequest, FeeProduct, FeeSchedulePort, FillReport, InstrumentId, InstrumentKind,
    Money, OrderRequest, OrderSide, OrderType, PortError, Price, Quantity, Tick, TradingCalendar,
};
use tantra_ledger::journal::{ProductType, TaxBreakdown, TaxCalculator, Transaction};

use crate::strategy::{LedgerContext, Strategy, StrategyContext, StrategyRunner};
use tantra_ledger::portfolio::{
    AccountState, ClearingCalendar, DematHoldings, PositionSide, Product, SettlementEngine,
    SettlementInstruction,
};
use tantra_risk::RiskEngine;
use thiserror::Error;

use crate::backtest::catalog::{CatalogError, CatalogLoader};
use crate::backtest::events::MarketEvent;
use crate::backtest::sim::{
    latency::NetworkLatency,
    mis::{MisSquareOffManager, SquareOffResult},
    slippage::{AdverseFillModel, SlippageModel},
};
use tantra_exec_paper::PaperExchange;
use tantra_research::trade_manager::{BarSnapshot, TradeAction, TradeManager};
use uuid::Uuid;

/// Gap tracking non-India statutory fee schedules (US, UK, JP).
const NON_INDIA_FEES_GAP: &str =
    "tantra-ledger/docs/gaps/0028-non-india-statutory-fee-schedules.md";

/// Errors raised when converting a `Decimal` fill quantity to a whole-share `u64`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum QuantityError {
    /// Quantity was zero or negative.
    #[error("fill quantity must be positive, got {0}")]
    NonPositive(Decimal),
    /// Quantity carried a non-zero fractional component (not silently truncated).
    #[error("fill quantity must be an exact whole number, got {0}")]
    Fractional(Decimal),
    /// Quantity exceeded `u64::MAX`.
    #[error("fill quantity exceeds u64::MAX: {0}")]
    Overflow(Decimal),
}

/// Typed run-time errors raised by [`BacktestEngine::try_run_events`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BacktestError {
    /// Invalid or non-whole fill quantity (never silently truncated to 0).
    #[error("invalid backtest fill quantity: {0}")]
    Quantity(#[from] QuantityError),
    /// Venue jurisdiction has no statutory fee schedule (never defaulted to NSE).
    #[error("unsupported_jurisdiction for {country:?}: {error}")]
    UnsupportedJurisdiction {
        /// Country code whose statutory fee schedule is unavailable.
        country: CountryCode,
        /// Canonical `PortError::unavailable` citing the upstream provider gap.
        #[source]
        error: PortError,
    },
    /// Portfolio ledger refused the position fill update.
    #[error("position fill refused for {instrument}: {message}")]
    PositionFill {
        /// Instrument whose position update failed.
        instrument: InstrumentId,
        /// Underlying ledger error text.
        message: String,
    },
    /// Attached fee schedule port returned an error.
    #[error("fee schedule error: {0}")]
    FeeSchedule(#[from] PortError),
}

/// Convert a `Decimal` share quantity into the whole-share `u64` required by
/// [`AccountState::apply_position_fill`], failing closed on non-positive,
/// fractional, or overflowing values instead of truncating or saturating to `0`.
pub fn decimal_qty_to_u64(qty: Decimal) -> Result<u64, QuantityError> {
    if qty <= Decimal::ZERO {
        return Err(QuantityError::NonPositive(qty));
    }
    if !qty.fract().is_zero() {
        return Err(QuantityError::Fractional(qty));
    }
    qty.trunc().to_u64().ok_or(QuantityError::Overflow(qty))
}

/// Map this crate's `ProductType` (used for statutory tax rates) onto
/// `tantra_ledger::portfolio::Product` (used for T+1 demat-settlement eligibility).
/// Futures/Options never settle via physical demat delivery either way, so
/// both map to `Product::Intraday` (`requires_settlement() == false`),
/// same as a plain intraday equity trade.
fn to_settlement_product(product: ProductType) -> Product {
    match product {
        ProductType::Delivery => Product::Delivery,
        ProductType::Intraday | ProductType::Futures | ProductType::Options => Product::Intraday,
    }
}

/// Resolve the statutory tax exchange from an instrument's country jurisdiction.
///
/// Only Indian venues (`CountryCode::In`) have statutory fee schedules in
/// `tantra-ledger`; non-India jurisdictions fail closed with
/// `unsupported_jurisdiction` (`PortError::unavailable`) instead of reporting
/// Indian NSE taxes as if they applied abroad.
pub fn tax_exchange_for_country(country: CountryCode) -> Result<Exchange, BacktestError> {
    match country {
        CountryCode::In => Ok(Exchange::Nse),
        other @ (CountryCode::Us | CountryCode::Uk | CountryCode::Jp) => {
            Err(BacktestError::UnsupportedJurisdiction {
                country: other,
                error: PortError::unavailable("unsupported_jurisdiction", NON_INDIA_FEES_GAP),
            })
        }
    }
}

/// Configuration for backtest execution with L2 simulation options.
#[derive(Debug, Clone)]
pub struct BacktestConfig {
    /// Initial starting capital in INR
    pub starting_cash: Decimal,
    /// Product type (Delivery vs Intraday)
    pub product_type: ProductType,
    /// Enable L2 order book depth simulation
    pub l2_simulation: bool,
    /// Latency model configuration
    pub latency: Option<NetworkLatency>,
    /// Slippage model configuration
    pub slippage: Option<SlippageModel>,
    /// Adverse fill slippage model across depth tiers
    pub adverse_fill: Option<AdverseFillModel>,
    /// MIS square-off manager
    pub mis_square_off: Option<MisSquareOffManager>,
    /// Number of warm-up bars the strategy must see before any intent it
    /// submits becomes a real order (see [`StrategyRunner::with_warmup_bars`]).
    pub warmup_bars: u32,
    /// ICCL T+1 settlement margin holdback ratio on unsettled delivery sales
    /// (default 20% = `0.20` per SEBI early pay-in / VaR+ELM rules).
    pub iccl_margin_holdback_pct: Decimal,
}

impl Default for BacktestConfig {
    fn default() -> Self {
        Self {
            starting_cash: dec!(1_000_000.00), // ₹10 Lakhs
            product_type: ProductType::Delivery,
            l2_simulation: false,
            latency: None,
            slippage: None,
            adverse_fill: None,
            mis_square_off: None,
            warmup_bars: 0,
            iccl_margin_holdback_pct: dec!(0.20),
        }
    }
}

impl BacktestConfig {
    /// Create config with L2 simulation enabled.
    pub fn with_l2_simulation(
        starting_cash: Decimal,
        product_type: ProductType,
        latency: NetworkLatency,
        slippage: SlippageModel,
        mis_square_off: MisSquareOffManager,
    ) -> Self {
        Self {
            starting_cash,
            product_type,
            l2_simulation: true,
            latency: Some(latency),
            slippage: Some(slippage),
            adverse_fill: None,
            mis_square_off: Some(mis_square_off),
            warmup_bars: 0,
            iccl_margin_holdback_pct: dec!(0.20),
        }
    }

    /// Attach an [`AdverseFillModel`] for multi-level adverse fill slippage.
    pub fn with_adverse_fill(mut self, model: AdverseFillModel) -> Self {
        self.adverse_fill = Some(model);
        self
    }
}

/// Comprehensive performance and regulatory audit results of a backtest run.
#[derive(Debug, Clone, PartialEq)]
pub struct BacktestResult {
    /// Initial capital in INR
    pub initial_cash: Decimal,
    /// Final equity (settled cash + mark-to-market of live positions)
    pub final_equity: Decimal,
    /// Net PnL after all Indian statutory taxes and transaction fees
    pub net_pnl: Decimal,
    /// Gross trading PnL before fees (FIFO realized PnL from
    /// `tantra_ledger::portfolio::apply_fill`, summed across every fill)
    pub gross_pnl: Decimal,
    /// Detailed itemized Indian statutory fee breakdown
    pub total_fees: TaxBreakdown,
    /// Total executed trades / fills
    pub total_trades: usize,
    /// Total candidate orders generated by strategy (submitted, suppressed
    /// by warm-up, or rejected by the intent/risk gates)
    pub total_signals: usize,
    /// Number of orders refused by the pre-trade `RiskEngine`
    pub refused_orders: usize,
    /// Maximum portfolio drawdown percentage (e.g. 5.25 for 5.25%)
    pub max_drawdown_pct: Decimal,
    /// Cumulative simulated L2 fill price impact & slippage in INR
    pub price_impact: Decimal,
    /// Every fill booked during the run, in execution order.
    pub fills: Vec<FillReport>,
    /// Mark-to-market equity sampled after every processed event, in
    /// chronological order.
    pub equity_curve: Vec<(DateTime<Utc>, Decimal)>,
    /// Mark-to-market equity breakdown `(ts, equity, cash, invested)` sampled
    /// after every processed event, in chronological order.
    pub equity_breakdown: Vec<(DateTime<Utc>, Decimal, Decimal, Decimal)>,
    /// Final open holdings at the end of the backtest.
    pub final_holdings: Vec<tantra_runtime_api::BacktestHoldingDto>,
    /// Universe instruments with 0 fills and 0 final quantity.
    pub never_held: Vec<InstrumentId>,
    /// Double-entry journal transactions posted to `tantra-ledger-journal`.
    pub ledger_transactions: Vec<Transaction>,
    /// External contributions as `(IST date credited, amount)`: the initial
    /// capital on the first event, then every applied SIP instalment.
    pub contributions: Vec<(NaiveDate, Decimal)>,
    /// `initial_cash` plus every periodic contribution credited (equals
    /// `initial_cash` when no schedule is set, even with no events).
    pub total_contributed: Decimal,
    /// Scheduled contributions never credited: still pending at the end of
    /// the run, or dropped because the venue refused the deposit.
    pub unapplied_contributions: usize,
    /// Money-weighted annualized return over `contributions` and the final
    /// equity; `None` when it cannot be computed.
    pub xirr: Option<Decimal>,
    /// Time-weighted cumulative return, neutralising contribution timing;
    /// `None` when it cannot be computed.
    pub twrr: Option<Decimal>,
}

/// The IST calendar date of a UTC timestamp (India has no DST).
fn ist_date(ts: DateTime<Utc>) -> NaiveDate {
    (ts + chrono::Duration::minutes(330)).date_naive()
}

/// An approved, risk-checked order waiting for the L2 book's configured
/// network/broker latency to elapse before it executes.
struct PendingOrder {
    /// The event timestamp at or after which this order may execute.
    ready_ts: DateTime<Utc>,
    /// The order itself.
    order: OrderRequest,
}

/// Event-driven backtester core engine.
pub struct BacktestEngine<S: Strategy> {
    runner: StrategyRunner<S>,
    clearing_calendar: ClearingCalendar,
    settlement_engine: SettlementEngine,
    /// Live (T+0) trading position & FIFO-realized-PnL state, per
    /// `tantra_ledger::portfolio::AccountState::apply_position_fill`.
    account: AccountState,
    /// ICCL T+1 Demat holdings state (free vs blocked pending settlement).
    demat_holdings: DematHoldings,
    /// Pending T+1 Demat settlement instructions awaiting settlement date.
    pending_instructions: Vec<SettlementInstruction>,

    // L2 simulation matching venue: the shared tantra-exec-paper exchange
    // (plan 0005 D4 / T14.8), built with the configured adverse-fill model
    // threaded in (see `BacktestEngine::new`). The engine keeps its own
    // latency gating, slippage impact accounting, and ledger fill accounting;
    // the exchange is the pure matching venue.
    exchange: Option<PaperExchange>,
    /// Cursor into `exchange.fills()`: every fill below this index has been
    /// accounted through the ledger fill pipeline.
    exchange_fills_seen: usize,
    /// `client_order_id` → the submitted request, so fills of resting orders
    /// that arrive later (drained from `exchange.fills()`) can be accounted
    /// with their original order context.
    exchange_orders: HashMap<Uuid, OrderRequest>,
    /// Engine-side network/broker latency gating for L2 orders (the exchange
    /// is built plain; the engine owns the latency wait, like the old inline
    /// book did via `OrderBook::ready_ts`).
    latency: Option<NetworkLatency>,
    // Orders approved and risk-checked but still waiting out network/broker
    // latency before they can execute.
    pending_orders: Vec<PendingOrder>,

    // Slippage model (adverse-fill slippage now lives inside the exchange)
    slippage_model: Option<SlippageModel>,

    // MIS square-off manager
    mis_square_off: Option<MisSquareOffManager>,

    // Performance & accounting tracking
    initial_cash: Decimal,
    gross_pnl: Decimal,
    total_fees: TaxBreakdown,
    total_price_impact: Decimal,
    /// Monotonic fill sequence, the deterministic suffix of every `fill_id`
    /// (a random v4 per fill would break byte-identical replay).
    fill_seq: u64,
    /// Cash that has actually settled (T+1-aware, via `ClearingCalendar` +
    /// `SettlementEngine::create_instruction`). Notional and statutory fees
    /// for a fill settle together, on the same settlement date.
    settled_cash: Decimal,
    /// Fills whose cash impact hasn't settled yet: (settle_date, net cash delta).
    pending_settlements: Vec<(NaiveDate, Decimal)>,
    /// Margin holdbacks blocked by ICCL pending T+1 settlement: (settle_date, holdback_amount).
    pending_margin_holdbacks: Vec<(NaiveDate, Decimal)>,
    /// Currently blocked ICCL settlement/delivery margin in INR.
    margin_blocked: Decimal,
    iccl_margin_holdback_pct: Decimal,
    /// Balanced double-entry ledger transactions posted via `tantra-ledger-journal`.
    ledger_transactions: Vec<Transaction>,
    peak_equity: Decimal,
    max_drawdown: Decimal,
    equity_curve: Vec<(DateTime<Utc>, Decimal)>,
    equity_breakdown: Vec<(DateTime<Utc>, Decimal, Decimal, Decimal)>,
    seen_instruments: BTreeSet<InstrumentId>,
    fee_schedule: Option<Arc<dyn FeeSchedulePort>>,

    // Event-loop state
    current_date: Option<NaiveDate>,
    latest_prices: HashMap<InstrumentId, Price>,
    /// Most recent bar event's open price per instrument, used by stop-fill gap-through modeling.
    bar_opens: HashMap<InstrumentId, Price>,
    scrips_sold_today: HashSet<InstrumentId>,
    product_type: ProductType,
    /// Net signed quantity held per instrument (positive long, negative
    /// short), updated on every fill. Used by `check_mis_square_off` to
    /// find every instrument with an open position to force-close, rather
    /// than guessing at a single arbitrary instrument.
    open_positions: HashMap<InstrumentId, Decimal>,
    position_sizer: Option<Box<dyn tantra_core::ports::PositionSizer>>,
    sizing_method: Option<tantra_core::sizing::SizingMethod>,
    sizing_risk_pct: Decimal,
    /// Attached per-instrument trade lifecycle managers (plan 0006 P1).
    trade_managers: BTreeMap<InstrumentId, TradeManager>,
    /// Most recent bar per instrument, used to fire `TradeManager::on_session_close`
    /// when the session date advances or the backtest completes.
    last_bars: BTreeMap<InstrumentId, tantra_core::Bar>,

    // SIP / scheduled cash contributions
    /// Periodic contributions not yet credited, in date order.
    pending_contributions: VecDeque<CashFlowEvent>,
    /// Applied contributions: `(IST date credited, amount)`.
    contributions: Vec<(NaiveDate, Decimal)>,
    initial_contribution_recorded: bool,
    /// Sum of the periodic contributions credited so far.
    periodic_contributed: Decimal,
    dropped_contributions: usize,
}

impl<S: Strategy> BacktestEngine<S> {
    /// Create a new backtest engine with injected strategy and risk engine.
    ///
    /// Internally wraps `strategy` in a [`StrategyRunner`] seeded with
    /// `config.starting_cash`, `risk_engine` as its pre-trade gate, and
    /// `config.warmup_bars` as its warm-up-bar suppression window.
    ///
    /// `calendar`'s real NSE holiday data (seeded, including Muhurat
    /// sessions) is injected into a `tantra_ledger::portfolio::ClearingCalendar`
    /// (which otherwise has no hardcoded holiday table of its own) via
    /// `ClearingCalendar::with_holidays`, so T+1 settlement dates respect
    /// the real exchange calendar.
    pub fn new(
        strategy: S,
        risk_engine: RiskEngine,
        config: BacktestConfig,
        calendar: Arc<dyn TradingCalendar>,
    ) -> Self {
        let initial_cash = config.starting_cash;
        let ctx = LedgerContext::with_cash(Money::inr(initial_cash));
        let runner = StrategyRunner::with_context(strategy, ctx)
            .with_risk(risk_engine)
            .with_warmup_bars(config.warmup_bars);

        let clearing_calendar = ClearingCalendar::with_holidays(&calendar.holidays());
        let settlement_engine = SettlementEngine::new(clearing_calendar.clone());

        Self {
            runner,
            clearing_calendar,
            settlement_engine,
            account: AccountState::new(Currency::Inr, Vec::new()),
            demat_holdings: DematHoldings::new(),
            pending_instructions: Vec::new(),
            // plan 0005 D4 / T14.8 (L2 adverse-fill restore, follow-on closed):
            // the L2 matching venue is the shared tantra-exec-paper exchange.
            // The engine keeps its own latency gating and slippage-impact
            // accounting; the configured adverse-fill model is threaded into
            // the venue's own `tantra_exec_paper::AdverseFillModel` (mapped
            // from the crate-local `sim::slippage::AdverseFillModel`, a
            // structurally identical inline copy kept for E9 parity, via the
            // new accessors), so the L2 matching path applies the same
            // adverse-fill slippage as the direct path.
            exchange: if config.l2_simulation {
                Some(match &config.adverse_fill {
                    Some(model) => PaperExchange::new(config.starting_cash).with_adverse_fill(
                        tantra_exec_paper::AdverseFillModel::new(
                            model.levels_per_round(),
                            model.max_slippage_pct(),
                            model.compounding(),
                        ),
                    ),
                    None => PaperExchange::new(config.starting_cash),
                })
            } else {
                None
            },
            exchange_fills_seen: 0,
            exchange_orders: HashMap::new(),
            latency: config.latency,
            pending_orders: Vec::new(),
            slippage_model: config.slippage,
            mis_square_off: config.mis_square_off,
            initial_cash,
            gross_pnl: Decimal::ZERO,
            total_fees: TaxBreakdown::default(),
            total_price_impact: Decimal::ZERO,
            fill_seq: 0,
            settled_cash: initial_cash,
            pending_settlements: Vec::new(),
            pending_margin_holdbacks: Vec::new(),
            margin_blocked: Decimal::ZERO,
            iccl_margin_holdback_pct: config.iccl_margin_holdback_pct,
            ledger_transactions: Vec::new(),
            peak_equity: initial_cash,
            max_drawdown: Decimal::ZERO,
            equity_curve: Vec::new(),
            equity_breakdown: Vec::new(),
            seen_instruments: BTreeSet::new(),
            fee_schedule: None,
            current_date: None,
            latest_prices: HashMap::new(),
            bar_opens: HashMap::new(),
            scrips_sold_today: HashSet::new(),
            product_type: config.product_type,
            open_positions: HashMap::new(),
            position_sizer: None,
            sizing_method: None,
            sizing_risk_pct: dec!(0.01),
            trade_managers: BTreeMap::new(),
            last_bars: BTreeMap::new(),
            pending_contributions: VecDeque::new(),
            contributions: Vec::new(),
            initial_contribution_recorded: false,
            periodic_contributed: Decimal::ZERO,
            dropped_contributions: 0,
        }
    }

    /// Attaches a custom [`FeeSchedulePort`] for statutory/brokerage fee
    /// computation, overriding the default [`TaxCalculator`] when set.
    pub fn with_fee_schedule(mut self, fee_schedule: Arc<dyn FeeSchedulePort>) -> Self {
        self.fee_schedule = Some(fee_schedule);
        self
    }

    /// Attaches a scheduled cash-contribution (SIP) plan. The schedule's
    /// initial capital must equal `starting_cash` (it is already the initial
    /// flow); each periodic instalment is credited to every cash book on the
    /// first event on or after its date, and the strategy is notified through
    /// `Strategy::on_cashflow`.
    pub fn with_cashflow_schedule(
        mut self,
        schedule: CashFlowSchedule,
        calendar: &dyn TradingCalendar,
    ) -> Result<Self, CoreError> {
        if schedule.initial_capital().currency() != Currency::Inr
            || schedule.initial_capital().amount() != self.initial_cash
        {
            return Err(CoreError::Validation(format!(
                "schedule initial capital {} does not match backtest starting cash {}",
                schedule.initial_capital().amount(),
                self.initial_cash
            )));
        }
        self.pending_contributions = schedule
            .expand(calendar)?
            .into_iter()
            .filter(|e| e.kind == tantra_core::CashFlowKind::Periodic)
            .collect();
        Ok(self)
    }

    /// Credits every pending contribution due on or before `ts` (IST date).
    fn apply_due_contributions(&mut self, ts: DateTime<Utc>) {
        let today = ist_date(ts);
        if !self.initial_contribution_recorded {
            self.initial_contribution_recorded = true;
            if self.initial_cash > Decimal::ZERO {
                self.contributions.push((today, self.initial_cash));
            }
        }
        while self
            .pending_contributions
            .front()
            .is_some_and(|e| e.date_ist <= today)
        {
            let Some(event) = self.pending_contributions.pop_front() else {
                break;
            };
            let amt = event.amount.amount();
            // The strategy context refuses a deposit only on overflow (the
            // schedule is INR and positive): check first so no cash book is
            // credited unless every one of them can be.
            if self
                .runner
                .context()
                .cash()
                .amount()
                .checked_add(amt)
                .is_none()
            {
                tracing::error!("SIP #{} overflows the strategy cash", event.installment);
                self.dropped_contributions += 1;
                continue;
            }
            if let Some(ex) = self.exchange.as_mut()
                && let Err(e) =
                    ex.deposit_cash(event.amount, ts, format!("sip-{}", event.installment))
            {
                tracing::error!("paper exchange refused SIP #{}: {e}", event.installment);
                self.dropped_contributions += 1;
                continue;
            }
            self.settled_cash += amt;
            self.account.cash = Money::new(
                self.account.cash.amount() + amt,
                self.account.cash.currency(),
            );
            if let Err(e) = self.runner.on_cash_deposit(&event, ts) {
                tracing::error!(
                    "strategy on_cashflow failed for SIP #{}: {e}",
                    event.installment
                );
            }
            self.peak_equity += amt;
            self.post_deposit(&event, ts);
            self.contributions.push((today, amt));
            self.periodic_contributed += amt;
        }
    }

    fn post_deposit(&mut self, event: &CashFlowEvent, ts: DateTime<Utc>) {
        let amt = event.amount;
        // `try_from_money_legs` validates (balanced, known accounts, one currency); an invalid
        // entry is not journaled.
        if let Ok(tx) = Transaction::try_from_money_legs(
            format!("deposit-{}", event.installment),
            ts,
            [(
                tantra_ledger::journal::AccountCode::new("Assets:Cash:BrokerAccount"),
                amt,
            )],
            [(
                tantra_ledger::journal::AccountCode::new("Equity:Contributions"),
                amt,
            )],
            format!("SIP contribution #{}", event.installment),
        ) {
            self.ledger_transactions.push(tx);
        }
    }

    /// Money-weighted (XIRR) and time-weighted (TWRR) returns of the run.
    fn compute_returns(&self, final_equity: Decimal) -> (Option<Decimal>, Option<Decimal>) {
        let Some(&(last_ts, _)) = self.equity_curve.last() else {
            return (None, None);
        };
        let flows: Vec<(NaiveDate, Money)> = self
            .contributions
            .iter()
            .map(|(d, a)| (*d, Money::inr(*a)))
            .collect();
        let xirr = if flows.is_empty() {
            None
        } else {
            tantra_ledger::performance::xirr(&flows, (ist_date(last_ts), Money::inr(final_equity)))
                .ok()
        };

        let mut by_date: BTreeMap<NaiveDate, Decimal> = BTreeMap::new();
        for (ts, eq) in &self.equity_curve {
            by_date.insert(ist_date(*ts), *eq);
        }
        let mut flow_by_date: BTreeMap<NaiveDate, Decimal> = BTreeMap::new();
        for (d, a) in &self.contributions {
            *flow_by_date.entry(*d).or_insert(Decimal::ZERO) += *a;
        }
        let points: Vec<tantra_ledger::performance::ValuationPoint> = by_date
            .into_iter()
            .skip_while(|(_, v)| v.is_zero())
            .map(|(date, v)| tantra_ledger::performance::ValuationPoint {
                date,
                market_value: Money::inr(v),
                external_flow: Money::inr(
                    flow_by_date.get(&date).copied().unwrap_or(Decimal::ZERO),
                ),
            })
            .collect();
        let twrr = if points.len() < 2 {
            None
        } else {
            tantra_ledger::performance::twrr_series(&points)
                .ok()
                .and_then(|s| s.last().map(|(_, r)| *r))
        };
        (xirr, twrr)
    }

    /// Attach dynamic position sizer implementing institutional `PositionSizer` port.
    pub fn with_position_sizer(
        mut self,
        sizer: Box<dyn tantra_core::ports::PositionSizer>,
        method: tantra_core::sizing::SizingMethod,
        risk_pct: Decimal,
    ) -> Self {
        self.position_sizer = Some(sizer);
        self.sizing_method = Some(method);
        self.sizing_risk_pct = risk_pct;
        self
    }

    /// Attach a [`TradeManager`] for `instrument` (plan 0006 P1).
    ///
    /// Receives `on_entry_fill` when an entry opens, `on_bar` on each bar for
    /// `instrument`, and `on_session_close` when the session date advances or
    /// the backtest completes. `PartialExit`/`ExitAll` actions execute
    /// directly without `position_sizer` overwriting their quantities.
    pub fn attach_trade_manager(&mut self, instrument: InstrumentId, manager: TradeManager) {
        self.trade_managers.insert(instrument, manager);
    }

    /// The attached MIS square-off manager, if any.
    pub fn mis_square_off(&self) -> Option<&MisSquareOffManager> {
        self.mis_square_off.as_ref()
    }

    /// Current T+1 Demat holdings state (free vs blocked pending settlement).
    pub fn demat_holdings(&self) -> &DematHoldings {
        &self.demat_holdings
    }

    /// Currently blocked ICCL settlement/delivery margin in INR.
    pub fn margin_blocked(&self) -> Decimal {
        self.margin_blocked
    }

    /// Current settled cash balance in INR.
    pub fn settled_cash(&self) -> Decimal {
        self.settled_cash
    }

    /// Available trading cash after subtracting ICCL margin holdbacks.
    pub fn available_trading_cash(&self) -> Decimal {
        (self.settled_cash - self.margin_blocked).max(Decimal::ZERO)
    }

    /// Double-entry journal transactions recorded so far.
    pub fn ledger_transactions(&self) -> &[Transaction] {
        &self.ledger_transactions
    }

    /// Load historical bars for `instruments` at `timeframe` from `loader` and run
    /// the deterministic event loop over them.
    pub fn run_catalog(
        &mut self,
        loader: &CatalogLoader,
        instruments: &[InstrumentId],
        timeframe: &str,
        from: Option<DateTime<Utc>>,
        to: Option<DateTime<Utc>>,
    ) -> Result<BacktestResult, CatalogError> {
        self.seen_instruments.extend(instruments.iter().cloned());
        let events = loader.load_market_events(instruments, timeframe, from, to)?;
        Ok(self.try_run_events(events)?)
    }

    /// Fallible event loop returning [`BacktestError`] on invalid fill quantities,
    /// unsupported fee jurisdictions, or ledger rejections instead of silently
    /// truncating or defaulting.
    pub fn try_run_events<I>(&mut self, events: I) -> Result<BacktestResult, BacktestError>
    where
        I: IntoIterator<Item = MarketEvent>,
    {
        if let Err(e) = self.runner.on_start() {
            tracing::error!("strategy on_start failed: {e}");
        }

        for event in events {
            self.process_market_event(event)?;
        }

        self.close_all_sessions()?;

        if let Err(e) = self.runner.on_stop() {
            tracing::error!("strategy on_stop failed: {e}");
        }

        // Final settlement flush to current date
        if let Some(date) = self.current_date {
            let next_day = self.clearing_calendar.next_trading_day(date);
            self.flush_settlements(next_day);
        }

        let final_equity = self.current_equity();
        // Not summed from `contributions`: the initial flow is only dated
        // (and listed) once an event arrives, but it is always contributed.
        let total_contributed = self.initial_cash + self.periodic_contributed;
        let net_pnl = final_equity - total_contributed;
        let (xirr, twrr) = self.compute_returns(final_equity);

        let max_drawdown_pct = if self.peak_equity > Decimal::ZERO {
            (self.max_drawdown / self.peak_equity * dec!(100.00)).round_dp(2)
        } else {
            Decimal::ZERO
        };

        let fills = self.runner.fills().to_vec();
        let total_trades = fills.len();
        let total_signals = self.runner.submitted().len()
            + self.runner.order_rejections().len()
            + self.runner.rejections().len()
            + self.runner.suppressed().len();
        let refused_orders = self.runner.order_rejections().len();

        let mut final_holdings: Vec<tantra_runtime_api::BacktestHoldingDto> = self
            .account
            .positions
            .iter()
            .filter(|pos| pos.quantity.value() != Decimal::ZERO)
            .map(|pos| {
                let signed_qty = match pos.side {
                    PositionSide::Long => pos.quantity.value(),
                    PositionSide::Short => -pos.quantity.value(),
                };
                let mark = self
                    .latest_prices
                    .get(&pos.instrument)
                    .map(|p| p.value())
                    .unwrap_or(Decimal::ZERO);
                tantra_runtime_api::BacktestHoldingDto {
                    instrument: pos.instrument.clone(),
                    quantity: signed_qty,
                    market_value: mark * signed_qty,
                    avg_price: pos.entry_price.value(),
                }
            })
            .collect();
        final_holdings.sort_by(|a, b| a.instrument.cmp(&b.instrument));

        let held_or_filled: HashSet<InstrumentId> = fills
            .iter()
            .map(|f| f.instrument.clone())
            .chain(final_holdings.iter().map(|h| h.instrument.clone()))
            .collect();
        let never_held: Vec<InstrumentId> = self
            .seen_instruments
            .iter()
            .filter(|id| !held_or_filled.contains(*id))
            .cloned()
            .collect();

        Ok(BacktestResult {
            initial_cash: self.initial_cash,
            final_equity,
            net_pnl,
            gross_pnl: self.gross_pnl,
            total_fees: self.total_fees,
            total_trades,
            total_signals,
            refused_orders,
            max_drawdown_pct,
            price_impact: self.total_price_impact,
            fills,
            equity_curve: self.equity_curve.clone(),
            equity_breakdown: self.equity_breakdown.clone(),
            final_holdings,
            never_held,
            ledger_transactions: self.ledger_transactions.clone(),
            contributions: self.contributions.clone(),
            total_contributed,
            unapplied_contributions: self.pending_contributions.len() + self.dropped_contributions,
            xirr,
            twrr,
        })
    }

    /// Process a stream of chronological market events through the complete event loop:
    /// $$\text{MarketEvent} \longrightarrow \text{SignalEvent} \longrightarrow \text{OrderEvent} \longrightarrow \text{FillEvent}$$
    ///
    /// Test-support convenience: panics on any [`BacktestError`] (invalid fill quantity,
    /// unsupported jurisdiction). Production code must call [`Self::try_run_events`].
    #[doc(hidden)]
    pub fn run_events<I>(&mut self, events: I) -> BacktestResult
    where
        I: IntoIterator<Item = MarketEvent>,
    {
        self.try_run_events(events)
            .expect("backtest failed; use try_run_events to handle BacktestError")
    }

    fn process_market_event(&mut self, event: MarketEvent) -> Result<(), BacktestError> {
        let ts = event.timestamp();
        let event_date = ts.date_naive();

        // 1. Check Date Advance for T+1 Settlement & DP charge reset
        if self.current_date != Some(event_date) {
            if self.current_date.is_some() {
                self.close_all_sessions()?;
            }
            self.current_date = Some(event_date);
            self.scrips_sold_today.clear();
            self.flush_settlements(event_date);
        }

        // 1.5. Credit any scheduled contributions that fell due.
        self.apply_due_contributions(ts);

        // 2. Update price cache
        match &event {
            MarketEvent::Tick(t) => {
                self.seen_instruments.insert(t.instrument().clone());
                if let Some(p) = t.last_price() {
                    self.latest_prices.insert(t.instrument().clone(), p);
                } else if let Tick::Quote { bid, ask, .. } = t
                    && bid.value() > Decimal::ZERO
                    && ask.value() > Decimal::ZERO
                {
                    let mid = Price::try_new(
                        tantra_market_store::wire::midpoint(bid.value(), ask.value()).round_dp(4),
                    )
                    .expect("non-negative mid");
                    self.latest_prices.insert(t.instrument().clone(), mid);
                }
            }
            MarketEvent::Bar(b) => {
                self.seen_instruments.insert(b.instrument.clone());
                // GAP-0002: cache the bar's open price for gap-through stop fills (E2).
                self.bar_opens.insert(b.instrument.clone(), b.open);
                self.latest_prices.insert(b.instrument.clone(), b.close);
            }
        }

        // 2.5. Execute any previously-approved order whose network/broker
        //    latency has now elapsed, using the price just cached above.
        let mut i = 0;
        while i < self.pending_orders.len() {
            if self.pending_orders[i].ready_ts <= ts {
                let pending = self.pending_orders.remove(i);
                self.submit_to_exchange(pending.order, ts)?;
            } else {
                i += 1;
            }
        }

        // 3. L2 simulation: feed the market event into the shared paper
        //    exchange. The venue's `feed_tick`/`feed_bar` replicate the old
        //    inline book updates exactly (the P0 extraction guarantee,
        //    plan 0005 D4) AND match resting participant orders + trigger
        //    stops.
        if let Some(ex) = self.exchange.as_mut() {
            match &event {
                MarketEvent::Tick(t) => ex.feed_tick(t),
                MarketEvent::Bar(b) => ex.feed_bar(b),
            }
        }
        // 3.5. Account any fills the exchange produced while matching the
        //    event above (a resting limit/stop order that just triggered).
        self.drain_exchange_fills(ts)?;

        // 3.6. Drive any attached TradeManager for this bar before strategy
        //    hook runs so stop-first / target exits execute deterministically.
        if let MarketEvent::Bar(b) = &event {
            self.run_trade_manager_bar(b, ts)?;
            self.last_bars.insert(b.instrument.clone(), b.clone());
        }

        // 4. Dispatch the event to the strategy through the runner: sets the
        //    context clock, calls the matching typed hook, then validates,
        //    warm-up-gates and risk-checks whatever intents it submitted.
        let core_event = event.to_core_event();
        if let Err(e) = self.runner.on_event(&core_event, ts) {
            tracing::error!("strategy runner on_event failed: {e}");
        }

        // 5. Drain the risk-checked orders the runner queued. An order
        //    executes immediately unless the L2 book has nonzero latency
        //    configured, in which case it waits in `pending_orders` until a
        //    later event reaches its `ready_ts` (step 2.5 above).
        // GAP-0002 (E3): conservative same-bar ordering — when a stop and a
        // target exit for the same instrument are dispatched in one event
        // batch, the stop (StopLoss/StopLimit) executes first. `partition`
        // preserves relative order within each side of the split.
        let orders = self.runner.drain_orders();
        let (mut stops, others): (Vec<_>, Vec<_>) = orders.into_iter().partition(|order| {
            matches!(
                order.order_type,
                OrderType::StopLoss(_) | OrderType::StopLimit { .. }
            )
        });
        stops.extend(others);
        for mut order in stops {
            if let (Some(sizer), Some(method)) =
                (self.position_sizer.as_ref(), self.sizing_method.clone())
            {
                let entry_price = match self.latest_prices.get(&order.instrument) {
                    Some(p) => *p,
                    None => order
                        .order_type
                        .limit_price()
                        .unwrap_or(Price::try_new(dec!(100.00)).expect("valid fallback price")),
                };
                let side = match order.side {
                    OrderSide::Buy => tantra_core::PositionSide::Long,
                    OrderSide::Sell => tantra_core::PositionSide::Short,
                };
                let equity = Money::new(
                    self.current_equity().max(Decimal::ZERO),
                    self.account.cash.currency(),
                );
                let budget = tantra_core::sizing::RiskBudget::new(
                    equity,
                    self.sizing_risk_pct,
                    Quantity::from_u64(1),
                );
                let req = tantra_core::sizing::PositionSizingRequest::new(
                    order.instrument.clone(),
                    side,
                    entry_price,
                    equity,
                    budget,
                    method,
                );
                if let Ok(res) = sizer.calculate_size(&req) {
                    if res.quantity.value() > Decimal::ZERO {
                        order.quantity = res.quantity;
                    }
                }
            }

            // plan 0005 D4 / T14.8: with L2 simulation the engine owns the
            // latency wait itself (the exchange is built plain); without it,
            // orders execute immediately in the same event.
            let ready_ts = match (&self.exchange, &self.latency) {
                (Some(_), Some(lat)) => {
                    ts + chrono::Duration::microseconds(lat.current_latency() as i64)
                }
                _ => ts,
            };
            if ready_ts > ts {
                self.pending_orders.push(PendingOrder { ready_ts, order });
            } else {
                self.submit_to_exchange(order, ts)?;
            }
        }

        // 6. MIS square-off check after each execution
        self.check_mis_square_off(ts)?;

        self.update_drawdown(ts);
        Ok(())
    }

    /// Execute an order (already risk-checked and latency-delayed, if
    /// applicable) with the canonical ledger cost model and optional L2
    /// slippage.
    ///
    /// GAP-0002 E2/E3: the direct path (no L2 book) implements stop-fill
    /// gap-through modeling and conservative fill selection; the L2 path
    /// models its own book matching.
    fn execute_order(
        &mut self,
        order: OrderRequest,
        timestamp: DateTime<Utc>,
    ) -> Result<(), BacktestError> {
        let instrument = &order.instrument;
        let current_price = match self.latest_prices.get(instrument) {
            Some(p) => *p,
            None => return Ok(()), // No market price available yet to match
        };

        // plan 0005 D4 / T14.8: with L2 simulation the shared
        // tantra-exec-paper exchange is the matching venue. Submit the order
        // there and let `submit_to_exchange`/`drain_exchange_fills` account
        // every fill through the same ledger pipeline below (a non-marketable
        // limit rests in the exchange and is accounted when a later event
        // crosses it).
        if self.exchange.is_some() {
            return self.submit_to_exchange(order, timestamp);
        }

        // Direct execution path (no L2 simulation).
        // GAP-0002 (tantra-runtime/docs/gaps/0002-strategy-traps-pitfalls-and-statistical-validation.md):
        // E2 — a triggered stop never fills better than its trigger, and when the bar
        // OPENED through the stop trigger (overnight/intra-event gap), the fill is the
        // open price. E3 — same-bar ordering is enforced at drain time (see run_events).
        let (filled_qty, mut fill_price, _remaining_qty, mut order_impact) = {
            let bar_open = self.bar_opens.get(instrument).copied();
            let fill_price = match order.order_type {
                OrderType::StopLoss(trigger) => {
                    let crossed = match order.side {
                        OrderSide::Sell => {
                            current_price.value() <= trigger.value()
                                || bar_open.is_some_and(|o| o.value() <= trigger.value())
                        }
                        OrderSide::Buy => {
                            current_price.value() >= trigger.value()
                                || bar_open.is_some_and(|o| o.value() >= trigger.value())
                        }
                    };
                    if !crossed {
                        current_price
                    } else {
                        match order.side {
                            OrderSide::Sell => match bar_open {
                                Some(o) if o.value() < trigger.value() => o, // gapped down through the sell stop: fill at the open
                                _ => trigger,
                            },
                            OrderSide::Buy => match bar_open {
                                Some(o) if o.value() > trigger.value() => o, // gapped up through the buy stop
                                _ => trigger,
                            },
                        }
                    }
                }
                OrderType::StopLimit { trigger, limit } => {
                    let crossed = match order.side {
                        OrderSide::Sell => {
                            current_price.value() <= trigger.value()
                                || bar_open.is_some_and(|o| o.value() <= trigger.value())
                        }
                        OrderSide::Buy => {
                            current_price.value() >= trigger.value()
                                || bar_open.is_some_and(|o| o.value() >= trigger.value())
                        }
                    };
                    if !crossed {
                        current_price
                    } else {
                        let realized = match (order.side, bar_open) {
                            (OrderSide::Sell, Some(o)) if o.value() < trigger.value() => o, // gap-down realized price
                            (OrderSide::Buy, Some(o)) if o.value() > trigger.value() => o, // gap-up realized price
                            _ => current_price,
                        };
                        let marketable = match order.side {
                            OrderSide::Sell => realized.value() >= limit.value(),
                            OrderSide::Buy => realized.value() <= limit.value(),
                        };
                        if !marketable {
                            return Ok(()); // gapped through a stop-LIMIT: the limit is never marketable
                        }
                        limit
                    }
                }
                _ => current_price,
            };
            (
                order.quantity.value(),
                fill_price,
                Decimal::ZERO,
                Decimal::ZERO,
            )
        };

        if filled_qty <= Decimal::ZERO {
            return Err(QuantityError::NonPositive(filled_qty).into());
        }

        // If slippage model is configured without L2 book, still track slippage impact
        if self.exchange.is_none()
            && let Some(model) = self.slippage_model.as_ref()
        {
            let slip_pct = model.compute_slippage(
                order.side,
                filled_qty.to_i64().unwrap_or(0),
                1_000,
                fill_price.value(),
            );
            let adj = (fill_price.value() * slip_pct).round_dp(4);
            match order.side {
                OrderSide::Buy => {
                    fill_price = Price::try_new(fill_price.value() + adj.abs())
                        .expect("non-negative fill price")
                }
                OrderSide::Sell => {
                    fill_price = Price::try_new((fill_price.value() - adj.abs()).max(dec!(0.01)))
                        .expect("non-negative fill price")
                }
            }
            order_impact += (adj.abs() * filled_qty).round_dp(4);
        }

        self.account_fill(&order, fill_price, filled_qty, order_impact, timestamp)
    }

    /// Submit an order to the L2 simulation exchange and account every fill
    /// it produces (plan 0005 D4 / T14.8). With no L2 simulation configured
    /// this falls back to the direct execution path.
    ///
    /// The engine's own latency gating (`pending_orders`) has already
    /// elapsed before this call, so the exchange receives the order at its
    /// actual submit timestamp.
    fn submit_to_exchange(
        &mut self,
        order: OrderRequest,
        ts: DateTime<Utc>,
    ) -> Result<(), BacktestError> {
        let outcome = self
            .exchange
            .as_mut()
            .map(|ex| ex.submit_order(order.clone(), ts));
        match outcome {
            Some(Err(e)) => {
                // No contra liquidity (`NoMarketPrice`) or another venue
                // rejection: no fill — the old empty-book path produced no
                // fill for a market order with no price to match either.
                tracing::debug!(
                    instrument = %order.instrument,
                    error = %e,
                    "paper exchange rejected order; no fill booked"
                );
                Ok(())
            }
            Some(Ok(_broker_id)) => {
                // Remember the order so a LATER fill of a resting/partial
                // order (drained from `exchange.fills()`) is accounted with
                // its original order context.
                self.exchange_orders
                    .insert(order.client_order_id.as_uuid(), order);
                self.drain_exchange_fills(ts)
            }
            None => {
                // No L2 simulation configured: fall back to the direct path.
                self.execute_order(order, ts)
            }
        }
    }

    /// Account every exchange fill not yet seen (plan 0005 D4 / T14.8):
    /// fills produced while matching an event's feed (resting limit/stop
    /// orders that just crossed) or by a marketable submission. Each fill
    /// is accounted at its own exchange-stamped timestamp.
    fn drain_exchange_fills(&mut self, _ts: DateTime<Utc>) -> Result<(), BacktestError> {
        let Some(ex) = self.exchange.as_ref() else {
            return Ok(());
        };
        let total = ex.fills().len();
        let new_fills: Vec<FillReport> = ex.fills()[self.exchange_fills_seen..total].to_vec();
        self.exchange_fills_seen = total;
        for fill in new_fills {
            let Some(order) = self
                .exchange_orders
                .get(&fill.client_order_id.as_uuid())
                .cloned()
            else {
                // Not every exchange order is routed through
                // `exchange_orders`; skip defensively rather than guessing.
                continue;
            };
            self.account_exchange_fill(&order, fill.price, fill.quantity.value(), fill.timestamp)?;
        }
        Ok(())
    }

    /// Account a fill produced by the L2 exchange with the shared ledger
    /// pipeline, computing the depth-walk / spread-crossing / slippage price
    /// impact the inline book path used to compute (plan 0005 D4 / T14.8).
    ///
    /// Adverse-fill slippage is not computed here: the exchange is the
    /// matching venue and owns adverse-fill modeling (the configured model is
    /// threaded into the venue's own `tantra_exec_paper::AdverseFillModel` at
    /// construction — plan 0005 D4 follow-on, closed). This method only
    /// accounts the spread-crossing / participation slippage-model impact on
    /// top of the exchange's fill price.
    fn account_exchange_fill(
        &mut self,
        order: &OrderRequest,
        fill_price: Price,
        filled_qty: Decimal,
        ts: DateTime<Utc>,
    ) -> Result<(), BacktestError> {
        // Depth-walk price impact vs the current reference price. The
        // exchange exposes no pre-fill best-contra-depth quantity, so the
        // filled size is used as a conservative participation proxy for the
        // slippage model (impact accounting only — fill prices come from
        // the exchange).
        let current_price = self
            .latest_prices
            .get(&order.instrument)
            .copied()
            .unwrap_or(fill_price);
        let mut order_impact = (fill_price.value() - current_price.value()).abs() * filled_qty;

        // Spread-crossing & volume-participation slippage accounting, using
        // the exchange's post-match spread (it has no pre-match read).
        if let Some(model) = self.slippage_model.as_ref() {
            let (bid_before, ask_before) = self
                .exchange
                .as_ref()
                .and_then(|ex| ex.depth(&order.instrument))
                .unwrap_or((None, None));
            let spread_penalty =
                model.compute_spread_crossing_penalty(bid_before, ask_before, fill_price);
            let filled_i64 = filled_qty.to_i64().unwrap_or(0);
            let pre_depth = filled_i64.max(1);
            let slip_pct =
                model.compute_slippage(order.side, filled_i64, pre_depth, fill_price.value());
            let slip_rupees = (fill_price.value() * slip_pct.abs() + spread_penalty) * filled_qty;
            order_impact += slip_rupees.round_dp(4);
        }

        self.account_fill(order, fill_price, filled_qty, order_impact, ts)
    }

    /// Shared ledger fill accounting tail (plan 0005 D4 / T14.8): statutory
    /// fees, deterministic fill id, double-entry journal post, `FillReport`,
    /// strategy-runner fill feed, FIFO position/PnL update, MIS square-off
    /// tracking, and ICCL T+1 demat settlement / margin holdback. Used by
    /// the direct execution path and by every fill produced by the L2
    /// exchange.
    fn account_fill(
        &mut self,
        order: &OrderRequest,
        fill_price: Price,
        filled_qty: Decimal,
        order_impact: Decimal,
        timestamp: DateTime<Utc>,
    ) -> Result<(), BacktestError> {
        let filled_qty_u64 = decimal_qty_to_u64(filled_qty)?;
        let country = match order.instrument.exchange() {
            tantra_core::Exchange::Nse
            | tantra_core::Exchange::Bse
            | tantra_core::Exchange::Mcx
            | tantra_core::Exchange::Nfo
            | tantra_core::Exchange::Cds => CountryCode::In,
        };
        let tax_exchange = tax_exchange_for_country(country)?;

        let instrument = &order.instrument;
        self.total_price_impact += order_impact;

        let notional = fill_price.value() * filled_qty;
        let is_first_sell = if order.side == OrderSide::Sell {
            self.scrips_sold_today.insert(instrument.clone())
        } else {
            false
        };

        // Compute exact statutory taxes & brokerage via the attached
        // `FeeSchedulePort` when configured, or fall back to the canonical
        // `tantra-ledger` TaxCalculator. The exchange is resolved from the
        // instrument's country jurisdiction (Phase 4.4 item 3) and fails
        // closed for unsupported jurisdictions.
        let tax_side = order.side;
        let fees: TaxBreakdown = if let Some(port) = &self.fee_schedule {
            let fee_product = match self.product_type {
                ProductType::Delivery => FeeProduct::Delivery,
                ProductType::Intraday => FeeProduct::Intraday,
                ProductType::Futures | ProductType::Options => FeeProduct::Carryforward,
            };
            let instrument_kind = match self.product_type {
                ProductType::Futures => InstrumentKind::Future,
                ProductType::Options => InstrumentKind::Option,
                ProductType::Delivery | ProductType::Intraday => InstrumentKind::Equity,
            };
            let qty_typed = Quantity::try_new(filled_qty)
                .map_err(|_| BacktestError::Quantity(QuantityError::NonPositive(filled_qty)))?;
            let fb = port.estimate_order_fees(&FeeEstimateRequest {
                instrument: instrument.clone(),
                instrument_kind,
                side: tax_side,
                price: fill_price,
                quantity: qty_typed,
                product: fee_product,
                commodity_class: None,
            })?;
            TaxBreakdown {
                brokerage: fb.brokerage.amount(),
                stt: fb.stt.amount(),
                stamp_duty: fb.stamp_duty.amount(),
                exchange_turnover: fb.exchange_charges.amount(),
                sebi_turnover: fb.sebi_charges.amount(),
                gst: fb.gst.amount(),
                dp_charge: Decimal::ZERO,
            }
        } else {
            TaxCalculator::compute_charges(
                tax_side,
                self.product_type,
                tax_exchange,
                fill_price.value(),
                filled_qty,
                is_first_sell,
            )
        };
        self.total_fees.add_assign(&fees);

        // Deterministic fill id: the order's (already deterministic) client order id plus the
        // engine's fill sequence, so identical runs journal byte-identical fill records
        // (ADR 0017 decision 6) instead of a fresh random v4 per fill.
        let fill_id = format!("{}-{}", order.client_order_id, self.fill_seq);
        self.fill_seq += 1;

        // Post a balanced double-entry journal transaction to `tantra-ledger-journal`.
        self.record_ledger_transaction(&fill_id, timestamp, order.side, notional, &fees);

        // `tantra_core::FeeBreakdown` has no dedicated slot for the DP
        // (depository participant) charge, so it's folded into
        // `exchange_charges` — the closest "other venue/infra charge"
        // bucket — to keep `fee_breakdown.total()` equal to `fees.total()`.
        // Every component is in the venue's settlement currency, so the
        // breakdown's checked total equals `fee` by construction.
        let currency = order.instrument.exchange().currency();
        let fee_breakdown = FeeBreakdown {
            brokerage: Money::new(fees.brokerage, currency),
            stt: Money::new(fees.stt, currency),
            exchange_charges: Money::new(fees.exchange_turnover + fees.dp_charge, currency),
            gst: Money::new(fees.gst, currency),
            stamp_duty: Money::new(fees.stamp_duty, currency),
            sebi_charges: Money::new(fees.sebi_turnover, currency),
            dp_charges: Money::new(Decimal::ZERO, currency),
        };
        let fee = Money::new(fees.total(), currency);

        let fill_report = FillReport {
            product: order.product,
            fill_id: fill_id.clone(),
            order_id: order.tag.clone().unwrap_or_default(),
            client_order_id: order.client_order_id,
            instrument: order.instrument.clone(),
            side: order.side,
            price: fill_price,
            quantity: Quantity::try_new(filled_qty).expect("positive filled_qty"),
            algo_id: order.algo_id.clone(),
            timestamp,
            correlation_id: order.correlation_id,
            client_id: order.client_id.clone(),
            account_id: Some("default".to_string()),
            fee,
            fee_breakdown: Some(fee_breakdown),
            trace_context: None,
        };

        // Research-live parity: feed the fill back through the strategy
        // runner, which books it in the strategy's `LedgerContext`, records
        // it with the attached `RiskEngine`, clears the order's "busy"
        // bookkeeping, and calls `Strategy::on_fill`.
        if let Err(e) = self.runner.on_fill(&fill_report) {
            tracing::error!("strategy runner on_fill failed: {e}");
        }

        // Live (T+0) position & FIFO-realized-PnL tracking via the canonical
        // `tantra-ledger` `AccountState::apply_position_fill` (short PnL and
        // long/short reversal both handled inside the aggregate).
        let realized = self
            .account
            .apply_position_fill(
                &order.instrument,
                order.side,
                Quantity::from_u64(filled_qty_u64),
                fill_price,
                timestamp,
            )
            .map_err(|e| BacktestError::PositionFill {
                instrument: order.instrument.clone(),
                message: e.to_string(),
            })?;
        self.gross_pnl += realized.amount();

        // Track the net position per instrument so `check_mis_square_off`
        // can find every instrument with an open position, and feed the
        // fill to the MIS square-off manager so its per-instrument
        // eligibility tracking stays live.
        let prev_qty = self
            .open_positions
            .get(instrument)
            .copied()
            .unwrap_or(Decimal::ZERO);
        let signed_qty = if order.side == OrderSide::Buy {
            filled_qty
        } else {
            -filled_qty
        };
        *self
            .open_positions
            .entry(order.instrument.clone())
            .or_insert(Decimal::ZERO) += signed_qty;
        if prev_qty == Decimal::ZERO
            && let Some(tm) = self.trade_managers.get_mut(instrument)
            && !tm.is_closed()
        {
            let qty_typed = Quantity::try_new(filled_qty).expect("positive filled_qty");
            tm.on_entry_fill(fill_price, qty_typed, timestamp);
        }
        if let Some(manager) = self.mis_square_off.as_mut()
            && let Err(e) = manager.process_trade(
                order.instrument.clone(),
                order.side,
                filled_qty.to_i64().unwrap_or(0),
                timestamp,
            )
        {
            tracing::error!("MIS square-off process_trade refused: {e:?}");
        }

        // ICCL T+1 Demat rolling settlement & margin holdback tracking:
        // ClearingCalendar supplies the settlement date (T+1 for Delivery,
        // respecting weekends/holidays; same-day otherwise), and
        // SettlementEngine::create_instruction supplies the signed cash flow.
        let mut kfill = fill_report.clone();
        kfill.product = to_settlement_product(self.product_type);
        let instruction = self
            .settlement_engine
            .create_instruction(&kfill, "default".to_string());

        if instruction.product.requires_settlement() {
            match order.side {
                OrderSide::Buy => {
                    // Block bought Demat shares as unsettled receivable until T+1
                    self.demat_holdings.block_for_settlement(
                        order.instrument.clone(),
                        Quantity::try_new(filled_qty).expect("positive filled_qty"),
                        instruction.settle_date,
                        fill_id,
                    );
                    // Upfront purchase obligation + fees blocked until T+1 cash settlement
                    let holdback = notional + fees.total();
                    self.margin_blocked += holdback;
                    self.pending_margin_holdbacks
                        .push((instruction.settle_date, holdback));
                    self.pending_instructions.push(instruction.clone());
                }
                OrderSide::Sell => {
                    // If free Demat shares are already settled, debit them via SettlementEngine
                    // on T+1; if selling unsettled (BTST) or without early pay-in, ICCL holds
                    // back VaR+ELM margin (`iccl_margin_holdback_pct`) until T+1 settlement.
                    let holdback = (notional * self.iccl_margin_holdback_pct).round_dp(2);
                    if holdback > Decimal::ZERO {
                        self.margin_blocked += holdback;
                        self.pending_margin_holdbacks
                            .push((instruction.settle_date, holdback));
                    }
                    // Trade-time Demat blocking: free shares move into
                    // `unsettled_payables` and are released on T+1. An
                    // oversell (BTST) is refused here and relies on the
                    // margin holdback above instead.
                    if self
                        .demat_holdings
                        .block_for_delivery(
                            order.instrument.clone(),
                            Quantity::try_new(filled_qty).expect("positive filled_qty"),
                            instruction.settle_date,
                            fill_id,
                        )
                        .is_ok()
                    {
                        self.pending_instructions.push(instruction.clone());
                    }
                }
            }
        }

        self.pending_settlements.push((
            instruction.settle_date,
            instruction.cash_flow.amount() - fees.total(),
        ));
        Ok(())
    }

    /// Record a balanced double-entry journal transaction in `tantra-ledger-journal`.
    fn record_ledger_transaction(
        &mut self,
        fill_id: &str,
        timestamp: DateTime<Utc>,
        side: OrderSide,
        notional: Decimal,
        fees: &TaxBreakdown,
    ) {
        let mut debits = BTreeMap::new();
        let mut credits = BTreeMap::new();
        let total_fees = fees.total();

        match side {
            OrderSide::Buy => {
                debits.insert(
                    tantra_ledger::journal::AccountCode::new("Assets:Holdings:EquityDelivery"),
                    notional,
                );
                if fees.brokerage > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:Brokerage"),
                        fees.brokerage,
                    );
                }
                if fees.stt > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:Taxes:STT"),
                        fees.stt,
                    );
                }
                if fees.stamp_duty > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:Taxes:StampDuty"),
                        fees.stamp_duty,
                    );
                }
                let exch_and_sebi = fees.exchange_turnover + fees.sebi_turnover + fees.dp_charge;
                if exch_and_sebi > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:ExchangeFees"),
                        exch_and_sebi,
                    );
                }
                if fees.gst > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:Taxes:GST"),
                        fees.gst,
                    );
                }
                credits.insert(
                    tantra_ledger::journal::AccountCode::new("Assets:Cash:BrokerAccount"),
                    notional + total_fees,
                );
            }
            OrderSide::Sell => {
                // Gross sale proceeds + fee expense debits balanced against
                // holdings credit + fee outflow credit
                debits.insert(
                    tantra_ledger::journal::AccountCode::new("Assets:Cash:BrokerAccount"),
                    notional,
                );
                if fees.brokerage > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:Brokerage"),
                        fees.brokerage,
                    );
                }
                if fees.stt > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:Taxes:STT"),
                        fees.stt,
                    );
                }
                if fees.stamp_duty > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:Taxes:StampDuty"),
                        fees.stamp_duty,
                    );
                }
                let exch_and_sebi = fees.exchange_turnover + fees.sebi_turnover + fees.dp_charge;
                if exch_and_sebi > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:ExchangeFees"),
                        exch_and_sebi,
                    );
                }
                if fees.gst > Decimal::ZERO {
                    debits.insert(
                        tantra_ledger::journal::AccountCode::new("Expenses:Taxes:GST"),
                        fees.gst,
                    );
                }
                credits.insert(
                    tantra_ledger::journal::AccountCode::new("Assets:Holdings:EquityDelivery"),
                    notional,
                );
                if total_fees > Decimal::ZERO {
                    credits.insert(
                        tantra_ledger::journal::AccountCode::new("Liabilities:MarginPayable"),
                        total_fees,
                    );
                }
            }
        }

        if let Ok(tx) = Transaction::try_new(
            fill_id.to_string(),
            timestamp,
            debits,
            credits,
            format!("Backtest {:?} fill {}", side, fill_id),
        ) {
            self.ledger_transactions.push(tx);
        }
    }

    /// Force-close every instrument with an open MIS (intraday) position
    /// once the 15:20 IST square-off window is reached, per SEBI
    /// regulations. A no-op for delivery (non-MIS) runs: squaring off a
    /// product the broker never auto-closes would be wrong.
    fn check_mis_square_off(&mut self, timestamp: DateTime<Utc>) -> Result<(), BacktestError> {
        if self.product_type != ProductType::Intraday {
            return Ok(());
        }
        // Cloned so the loop below can call `self.execute_order` (which
        // needs `&mut self`) without holding an immutable borrow of
        // `self.mis_square_off` across it.
        let Some(manager) = self.mis_square_off.clone() else {
            return Ok(());
        };

        // Collect first: `execute_order` below mutates `open_positions`, so
        // this can't borrow it while iterating.
        let open: Vec<(InstrumentId, Decimal)> = self
            .open_positions
            .iter()
            .filter(|(_, qty)| **qty != Decimal::ZERO)
            .map(|(id, qty)| (id.clone(), *qty))
            .collect();

        for (instrument, quantity) in open {
            let Some(SquareOffResult::ForcedSquareOff { .. }) =
                manager.check_square_off_time(&instrument, timestamp)
            else {
                continue;
            };
            let side = if quantity > Decimal::ZERO {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            // Deterministic id: name-based over the forced-close context
            // (instrument + simulated timestamp), so replays are identical.
            let closing_id = uuid::Uuid::new_v5(
                &uuid::Uuid::NAMESPACE_OID,
                format!(
                    "mis_square_off-{instrument}-{}",
                    timestamp.timestamp_nanos_opt().unwrap_or_default()
                )
                .as_bytes(),
            );
            let closing_order = OrderRequest::with_id(
                closing_id,
                instrument,
                side,
                OrderType::Market,
                Quantity::try_new(quantity.abs()).expect("positive close qty"),
                "mis_square_off",
            )
            .with_product(to_settlement_product(self.product_type));
            // Bypasses the strategy's own RiskEngine gate: this is the
            // broker forcing the close, not the strategy choosing to trade.
            self.execute_order(closing_order, timestamp)?;
        }
        Ok(())
    }

    fn run_trade_manager_bar(
        &mut self,
        bar: &tantra_core::Bar,
        ts: DateTime<Utc>,
    ) -> Result<(), BacktestError> {
        let actions = {
            let Some(tm) = self.trade_managers.get_mut(&bar.instrument) else {
                return Ok(());
            };
            tm.on_bar(bar, &BarSnapshot::default())
        };
        self.execute_trade_manager_actions(&bar.instrument, actions, ts)
    }

    fn close_all_sessions(&mut self) -> Result<(), BacktestError> {
        if self.trade_managers.is_empty() || self.last_bars.is_empty() {
            self.last_bars.clear();
            return Ok(());
        }
        let last_bars = std::mem::take(&mut self.last_bars);
        for (instrument, bar) in last_bars {
            let actions = {
                let Some(tm) = self.trade_managers.get_mut(&instrument) else {
                    continue;
                };
                tm.on_session_close(bar.interval, &bar, &BarSnapshot::default())
            };
            self.execute_trade_manager_actions(&instrument, actions, bar.timestamp)?;
        }
        Ok(())
    }

    fn execute_trade_manager_actions(
        &mut self,
        instrument: &InstrumentId,
        actions: Vec<TradeAction>,
        ts: DateTime<Utc>,
    ) -> Result<(), BacktestError> {
        for (idx, action) in actions.into_iter().enumerate() {
            let (qty, reason) = match action {
                TradeAction::MoveStop { .. } => continue,
                TradeAction::PartialExit {
                    quantity, reason, ..
                } => (quantity.value(), reason),
                TradeAction::ExitAll { reason, .. } => {
                    let open_qty = self
                        .open_positions
                        .get(instrument)
                        .copied()
                        .unwrap_or(Decimal::ZERO);
                    (open_qty.abs(), reason)
                }
            };
            let open_qty = self
                .open_positions
                .get(instrument)
                .copied()
                .unwrap_or(Decimal::ZERO);
            if open_qty == Decimal::ZERO {
                continue;
            }
            let clamped = qty.min(open_qty.abs());
            if clamped <= Decimal::ZERO {
                continue;
            }
            let side = if open_qty > Decimal::ZERO {
                OrderSide::Sell
            } else {
                OrderSide::Buy
            };
            let order_id = uuid::Uuid::new_v5(
                &uuid::Uuid::NAMESPACE_OID,
                format!(
                    "trade_manager-{instrument}-{}-{idx}",
                    ts.timestamp_nanos_opt().unwrap_or_default()
                )
                .as_bytes(),
            );
            let order = OrderRequest::with_id(
                order_id,
                instrument.clone(),
                side,
                OrderType::Market,
                Quantity::try_new(clamped).expect("positive trade manager exit qty"),
                reason,
            )
            .with_product(to_settlement_product(self.product_type));
            // Execute directly so `position_sizer` does not overwrite exit quantities.
            self.execute_order(order, ts)?;
        }
        Ok(())
    }

    /// Apply every pending settlement whose settle_date has arrived (<= `as_of`).
    fn flush_settlements(&mut self, as_of: NaiveDate) {
        let mut i = 0;
        while i < self.pending_settlements.len() {
            if self.pending_settlements[i].0 <= as_of {
                let (_, amount) = self.pending_settlements.remove(i);
                self.settled_cash += amount;
            } else {
                i += 1;
            }
        }

        // Release ICCL margin holdbacks whose settlement date has arrived
        let mut j = 0;
        while j < self.pending_margin_holdbacks.len() {
            if self.pending_margin_holdbacks[j].0 <= as_of {
                let (_, holdback) = self.pending_margin_holdbacks.remove(j);
                self.margin_blocked = (self.margin_blocked - holdback).max(Decimal::ZERO);
            } else {
                j += 1;
            }
        }

        // Settle due Demat instructions (moves blocked shares into free Demat holdings)
        let mut due_instructions = Vec::new();
        let mut k = 0;
        while k < self.pending_instructions.len() {
            if self.pending_instructions[k].settle_date <= as_of {
                due_instructions.push(self.pending_instructions.remove(k));
            } else {
                k += 1;
            }
        }
        if !due_instructions.is_empty() {
            let _ = self.settlement_engine.process_settlements(
                &mut self.demat_holdings,
                &due_instructions,
                as_of,
            );
        }
    }

    /// Current total equity: cash including fills not yet settled, plus the
    /// live mark-to-market value of every currently-held trading position,
    /// priced at the most recent tick/bar seen for that instrument.
    ///
    /// Unsettled cash counts because the position it pays for (or came
    /// from) is already marked: leaving it out inflated equity by a buy's
    /// notional until T+1 (and deflated it after a sale), which showed as
    /// spurious drawdowns. Settlement timing still governs spendable cash
    /// (`settled_cash`, `available_trading_cash`).
    fn current_equity_breakdown(&self) -> (Decimal, Decimal, Decimal) {
        let cash = self.settled_cash
            + self
                .pending_settlements
                .iter()
                .map(|(_, amount)| *amount)
                .sum::<Decimal>();
        let mut invested = Decimal::ZERO;
        for pos in &self.account.positions {
            if pos.quantity.value() == Decimal::ZERO {
                continue;
            }
            let mark = self
                .latest_prices
                .get(&pos.instrument)
                .map(|p| p.value())
                .unwrap_or(Decimal::ZERO);
            let signed_qty = match pos.side {
                PositionSide::Long => pos.quantity.value(),
                PositionSide::Short => -pos.quantity.value(),
            };
            invested += mark * signed_qty;
        }
        (cash + invested, cash, invested)
    }

    fn current_equity(&self) -> Decimal {
        self.current_equity_breakdown().0
    }

    /// Recompute equity, update the running peak/drawdown tracking, and
    /// append the mark-to-market equity curve sample for this event.
    ///
    /// `peak_equity` only ever rises; `max_drawdown` is the largest observed
    /// `peak_equity - current_equity`, which `run_events` later expresses as
    /// a percentage of the peak.
    fn update_drawdown(&mut self, ts: DateTime<Utc>) {
        let (equity, cash, invested) = self.current_equity_breakdown();
        if equity > self.peak_equity {
            self.peak_equity = equity;
        }
        let drawdown = self.peak_equity - equity;
        if drawdown > self.max_drawdown {
            self.max_drawdown = drawdown;
        }
        self.equity_curve.push((ts, equity));
        self.equity_breakdown.push((ts, equity, cash, invested));
    }
}
