//! Portfolio actor managing position tracking, FIFO tax-lot accounting, MTM valuation,
//! and a bounded double-entry journal of fills.
//!
//! Each fill posts a balanced transaction (cash, holdings, realized PnL) to the
//! current-period journal. The journal is rolled over into the day-end archive
//! on request or when full; balances are per period (movements only).

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::Arc;
use tantra_core::{FillReport, InstrumentId, Money, OrderSide, Price};
use tantra_ledger::journal::{
    AccountCode, DoubleEntryLedger, LedgerError, ProductType, Transaction,
};
use tantra_ledger::portfolio::{
    AccountState, CorporateAction, HeldPosition, Marks, PortfolioState,
    PositionSide as PortfolioPositionSide, TaxSummary,
};
use tantra_runtime_persistence::{ArchiveKind, DayEndArchiveStore, SqliteAuditLedger};
use tokio::sync::mpsc;
use tracing::{error, info};

use crate::actors::messages::{
    ActorStatus, FeeBreakdown, PortfolioError, PortfolioMsg, PortfolioSettleResult,
    PortfolioSnapshot, PortfolioUpdate,
};

/// Default bound on retained per-fill history entries.
pub const DEFAULT_HISTORY_CAPACITY: usize = 100_000;

/// Default bound on the current-period journal's transactions.
pub const DEFAULT_JOURNAL_CAPACITY: usize = 100_000;

fn new_journal(capacity: usize) -> DoubleEntryLedger {
    DoubleEntryLedger::with_max_transactions(capacity)
}

/// Portfolio actor managing position tracking and tax-lot accounting.
pub struct PortfolioActor {
    /// Portfolio state per account
    portfolio: PortfolioState,
    /// Marks (last prices) for MTM valuation
    marks: Marks,
    /// Accumulated fills for tax summary
    ///
    /// Each entry keeps only the traded instrument's position as of that fill
    /// (not the whole account), so memory is O(fills), not O(fills x positions).
    /// Bounded ring (`history_capacity`, oldest evicted first); not persisted
    /// (remainder of runtime gap 0036).
    fills_history: VecDeque<(
        Option<HeldPosition>,
        InstrumentId,
        PortfolioPositionSide,
        u64,
        Price,
        chrono::NaiveDate,
    )>,
    /// Maximum retained `fills_history` entries.
    history_capacity: usize,
    /// Fills evicted from `fills_history` (tax summary covers only the retained window).
    evicted_fills: u64,
    /// Running realized PnL over every fill (independent of history eviction).
    realized_total: Money,
    /// Corporate actions to apply
    corporate_actions: Vec<CorporateAction>,
    /// Double-entry journal of the current period (bounded; see [`Self::rollover_journal`]).
    journal: DoubleEntryLedger,
    /// Configured journal capacity.
    journal_capacity: usize,
    /// Recently archived transaction ids (replay protection across rollovers), bounded to
    /// twice the journal capacity so the last full journal is always covered.
    rolled_ids: BTreeSet<String>,
    /// `rolled_ids` in archive order, oldest first.
    rolled_order: VecDeque<String>,
    /// Day-end archive (store, scope) receiving rolled-over journals.
    archive: Option<(DayEndArchiveStore, String)>,
    /// Connected SEBI audit ledger
    audit_ledger: Option<Arc<SqliteAuditLedger>>,
    /// Actor status
    status: ActorStatus,
    /// Actor receiver
    rx: mpsc::Receiver<PortfolioMsg>,
    /// Base currency for the portfolio (from initial cash)
    base_currency: tantra_core::Currency,
}

impl PortfolioActor {
    /// Create a new portfolio actor with initial cash.
    pub fn new(initial_cash: Money, rx: mpsc::Receiver<PortfolioMsg>) -> Self {
        let mut portfolio = PortfolioState::new(initial_cash.currency());
        let mut default_account = AccountState::new(initial_cash.currency(), vec![]);
        // `AccountState::new` starts at zero; seed the requested opening cash.
        default_account.cash = initial_cash;
        portfolio
            .accounts
            .insert("default".to_string(), default_account);

        Self {
            portfolio,
            marks: Marks::new(),
            fills_history: VecDeque::new(),
            history_capacity: DEFAULT_HISTORY_CAPACITY,
            evicted_fills: 0,
            realized_total: Money::zero(initial_cash.currency()),
            corporate_actions: Vec::new(),
            journal: new_journal(DEFAULT_JOURNAL_CAPACITY),
            journal_capacity: DEFAULT_JOURNAL_CAPACITY,
            rolled_ids: BTreeSet::new(),
            rolled_order: VecDeque::new(),
            archive: None,
            audit_ledger: None,
            status: ActorStatus::Starting,
            rx,
            base_currency: initial_cash.currency(),
        }
    }

    /// Attach SEBI SQLite audit ledger.
    pub fn with_audit_ledger(mut self, audit_ledger: Arc<SqliteAuditLedger>) -> Self {
        self.audit_ledger = Some(audit_ledger);
        self
    }

    /// Bound the retained fill history (minimum 1); oldest entries are evicted.
    pub fn with_history_capacity(mut self, capacity: usize) -> Self {
        self.history_capacity = capacity.max(1);
        self
    }

    /// Bound the journal of the current period (minimum 1).
    pub fn with_journal_capacity(mut self, capacity: usize) -> Self {
        self.journal_capacity = capacity.max(1);
        self.journal = new_journal(self.journal_capacity);
        self
    }

    /// Attach the day-end archive that receives rolled-over journals.
    pub fn with_journal_archive(
        mut self,
        store: DayEndArchiveStore,
        scope: impl Into<String>,
    ) -> Self {
        self.archive = Some((store, scope.into()));
        self
    }

    /// The journal of the current period.
    pub fn journal(&self) -> &DoubleEntryLedger {
        &self.journal
    }

    /// Number of fills evicted from the bounded history so far.
    pub fn evicted_fills(&self) -> u64 {
        self.evicted_fills
    }

    /// Run the portfolio actor event loop.
    pub async fn run(mut self) -> ActorStatus {
        info!("PortfolioActor starting");
        self.status = ActorStatus::Running;

        while let Some(msg) = self.rx.recv().await {
            match msg {
                PortfolioMsg::ProcessFill { fill, reply_to } => {
                    if self.journal_full() && self.archive.is_some() {
                        if let Err(e) = self.rollover_journal(fill.timestamp).await {
                            error!(error = %e, "journal rollover at capacity failed");
                        }
                    }
                    let result = self.process_fill(&fill);
                    let _ = reply_to.send(result);
                }
                PortfolioMsg::GetSnapshot { reply_to } => {
                    let snapshot = self.get_snapshot();
                    let _ = reply_to.send(snapshot);
                }
                PortfolioMsg::GetTaxSummary {
                    period_start,
                    period_end,
                    reply_to,
                } => {
                    let summary = self.get_tax_summary(period_start, period_end);
                    let _ = reply_to.send(summary);
                }
                PortfolioMsg::ApplyCorporateActions { actions, reply_to } => {
                    self.corporate_actions = actions;
                    let _ = reply_to.send(());
                }
                PortfolioMsg::SettleTrades {
                    current_date,
                    reply_to,
                } => {
                    let result = self.settle_trades(current_date);
                    let _ = reply_to.send(result);
                }
                PortfolioMsg::RolloverJournal { as_of, reply_to } => {
                    let result = self.rollover_journal(as_of).await;
                    let _ = reply_to.send(result);
                }
                PortfolioMsg::Shutdown => {
                    info!("PortfolioActor received shutdown signal");
                    self.status = ActorStatus::Draining;
                    break;
                }
            }
        }

        self.status = ActorStatus::Stopped;
        info!("PortfolioActor stopped");
        self.status
    }

    /// Number of fills currently retained in the bounded history.
    pub fn fills_retained(&self) -> usize {
        self.fills_history.len()
    }

    /// Process a fill from the execution layer.
    ///
    /// Every fallible step (position math, realized-PnL total, journal posting)
    /// happens before any state is mutated, so a refused fill changes nothing.
    pub fn process_fill(&mut self, fill: &FillReport) -> Result<PortfolioUpdate, PortfolioError> {
        let instrument = fill.instrument.clone();
        let side = match fill.side {
            OrderSide::Buy => PortfolioPositionSide::Long,
            OrderSide::Sell => PortfolioPositionSide::Short,
        };
        let qty = whole_share_count(fill.quantity.value())?;
        let price = fill.price;
        let fill_date = fill.timestamp.date_naive();

        // Realized PnL on a scratch account holding only this instrument's position.
        let held: Vec<HeldPosition> = self
            .portfolio
            .accounts
            .get("default")
            .and_then(|a| a.positions.iter().find(|p| p.instrument == instrument))
            .cloned()
            .into_iter()
            .collect();
        let mut scratch = AccountState::new(self.base_currency, held);
        let realized_pnl = scratch
            .apply_position_fill(&instrument, fill.side, fill.quantity, price, fill.timestamp)
            .map_err(|e| PortfolioError::InvalidFill(e.to_string()))?;

        let new_realized_total = self
            .realized_total
            .checked_add(realized_pnl)
            .map_err(|e| PortfolioError::InvalidFill(e.to_string()))?;

        // Calculate fees using the ledger's tax calculator
        let is_delivery = true; // TODO: determine from product type
        let fees = self.calculate_fees(fill, is_delivery);

        // Journal the fill (fill ids are unique only per order).
        let tx = self.build_fill_transaction(fill, realized_pnl.amount())?;
        let tx_id = tx.id().to_string();
        self.journal.post(tx).map_err(|e| match e {
            LedgerError::DuplicateEntry(_) => PortfolioError::DuplicateFill(tx_id.clone()),
            LedgerError::CapacityExceeded { limit } => PortfolioError::JournalFull { limit },
            other => PortfolioError::LedgerError(other.to_string()),
        })?;

        // Only now mutate the position book (same deterministic math as the scratch run).
        let default_currency = self.base_currency;
        let account = self
            .portfolio
            .accounts
            .entry("default".to_string())
            .or_insert_with(|| AccountState::new(default_currency, vec![]));
        account
            .apply_position_fill(&instrument, fill.side, fill.quantity, price, fill.timestamp)
            .map_err(|e| PortfolioError::Internal(e.to_string()))?;
        let position_after = account
            .positions
            .iter()
            .find(|p| p.instrument == instrument)
            .cloned();
        self.realized_total = new_realized_total;

        // Add to fills history for tax summary / realized PnL.
        if self.fills_history.len() >= self.history_capacity {
            self.fills_history.pop_front();
            self.evicted_fills += 1;
        }
        self.fills_history.push_back((
            position_after,
            instrument.clone(),
            side,
            qty,
            price,
            fill_date,
        ));

        // Update marks for MTM
        self.marks.marks.insert(instrument.clone(), price);

        // Build response
        let positions: BTreeMap<String, Vec<HeldPosition>> = self
            .portfolio
            .accounts
            .iter()
            .map(|(k, v)| (k.clone(), v.positions.clone()))
            .collect();

        let cash = self
            .portfolio
            .accounts
            .get("default")
            .map(|a| a.cash)
            .ok_or_else(|| PortfolioError::Internal("default account missing".into()))?;

        Ok(PortfolioUpdate {
            positions,
            realized_pnl,
            cash,
            fees,
        })
    }

    /// Calculate Indian statutory fees for a fill.
    fn calculate_fees(&self, fill: &FillReport, is_delivery: bool) -> FeeBreakdown {
        let notional = fill.price.value() * fill.quantity.value();

        // STT
        let stt_rate = if is_delivery {
            Decimal::from(1i64) / Decimal::from(1000i64) // 0.1%
        } else {
            Decimal::from(1i64) / Decimal::from(4000i64) // 0.025% intraday sell only
        };
        let stt = if is_delivery || fill.side == OrderSide::Sell {
            (notional * stt_rate).floor()
        } else {
            Decimal::ZERO
        };

        // Exchange turnover charges (NSE: ₹2.97 per crore)
        let turnover = (notional * Decimal::from(297i64) / Decimal::from(10_000_000i64)).floor();

        // SEBI turnover charges (₹10 per crore)
        let sebi = (notional * Decimal::from(10i64) / Decimal::from(10_000_000i64)).floor();

        // Stamp duty (0.015% on buy)
        let stamp_duty = if fill.side == OrderSide::Buy {
            (notional * Decimal::from(15i64) / Decimal::from(100_000i64)).floor()
        } else {
            Decimal::ZERO
        };

        // Brokerage (placeholder - would come from broker)
        let brokerage = Decimal::ZERO;

        // GST (18% on brokerage + exchange + sebi)
        let gst_base = brokerage + turnover + sebi;
        let gst = (gst_base * Decimal::from(18i64) / Decimal::from(100i64)).floor();

        // DP charges (₹13.50 + GST on delivery sale)
        let dp_charges = if is_delivery && fill.side == OrderSide::Sell {
            let base = Decimal::from(1350i64) / Decimal::from(100i64); // ₹13.50 in paise
            let gst_rate = Decimal::from(18i64) / Decimal::from(100i64);
            let gst_dp = (base * gst_rate).floor();
            base + gst_dp
        } else {
            Decimal::ZERO
        };

        FeeBreakdown {
            stt: Money::inr(stt),
            gst: Money::inr(gst),
            stamp_duty: Money::inr(stamp_duty),
            sebi_turnover: Money::inr(sebi),
            dp_charges: Money::inr(dp_charges),
            brokerage: Money::inr(brokerage),
        }
    }

    /// Build the balanced double-entry transaction for a fill.
    ///
    /// Buy: credit cash `notional`, debit holdings `notional + pnl`. Sell: debit
    /// cash `notional`, credit holdings `notional - pnl`. Realized PnL (rounded to
    /// 8 dp so both sides stay exactly equal) goes to `INCOME_REALIZED_PNL`.
    /// Invariant: the holdings net debit balance equals the sum over instruments
    /// of signed quantity x entry price (up to 8 dp rounding).
    fn build_fill_transaction(
        &self,
        fill: &FillReport,
        realized: Decimal,
    ) -> Result<Transaction, PortfolioError> {
        // Holdings stay Delivery until the product type is known (see is_delivery TODO).
        let holdings = AccountCode::holdings_for(ProductType::Delivery);
        let cash = AccountCode::new(AccountCode::CASH_AT_BROKER);
        let income = AccountCode::new(AccountCode::INCOME_REALIZED_PNL);
        let notional = fill.price.value() * fill.quantity.value();
        let pnl = realized.round_dp(8);
        let mut debits: BTreeMap<AccountCode, Decimal> = BTreeMap::new();
        let mut credits: BTreeMap<AccountCode, Decimal> = BTreeMap::new();
        match fill.side {
            OrderSide::Buy => {
                credits.insert(cash, notional);
                debits.insert(holdings, notional + pnl);
            }
            OrderSide::Sell => {
                debits.insert(cash, notional);
                credits.insert(holdings, notional - pnl);
            }
        }
        if pnl > Decimal::ZERO {
            credits.insert(income, pnl);
        } else {
            debits.insert(income, -pnl);
        }
        // The ledger refuses zero legs: a position closed at price zero moves no cash, and one
        // with zero basis relieves no holdings. Both are still real fills.
        debits.retain(|_, amount| !amount.is_zero());
        credits.retain(|_, amount| !amount.is_zero());
        let id = format!("{}:{}", fill.client_order_id, fill.fill_id);
        if self.rolled_ids.contains(&id) {
            return Err(PortfolioError::DuplicateFill(id));
        }
        Transaction::try_new(
            id,
            fill.timestamp,
            debits,
            credits,
            format!("Fill {:?} {} {}", fill.side, fill.quantity, fill.instrument),
        )
        .map_err(|e| PortfolioError::LedgerError(e.to_string()))
    }

    /// Archive the journal and start a fresh one for the next period.
    ///
    /// Balances are per journal period (movements only, no opening entry); the
    /// full-history balance of an account is the sum over all archives plus the
    /// live journal. Positions, realized PnL and fill history are untouched.
    /// An empty journal returns `Ok(0)` without writing. On any archive failure
    /// the journal is left as it was. If the database committed but the reply was
    /// lost, the next rollover archives the same entries again, so readers must
    /// de-duplicate archived transactions by id.
    pub async fn rollover_journal(
        &mut self,
        as_of: DateTime<Utc>,
    ) -> Result<usize, PortfolioError> {
        let count = self.journal.transactions().len();
        if count == 0 {
            return Ok(0);
        }
        let Some((store, scope)) = self.archive.as_ref() else {
            return Err(PortfolioError::ArchiveUnavailable);
        };
        let snapshot = self.journal.to_snapshot();
        store
            .save(
                ArchiveKind::PortfolioJournal,
                scope,
                as_of,
                snapshot.schema_version,
                count as u64,
                &snapshot,
            )
            .await
            .map_err(|e| PortfolioError::Archive(e.to_string()))?;
        for tx in &snapshot.transactions {
            let id = tx.id().to_string();
            if self.rolled_ids.insert(id.clone()) {
                self.rolled_order.push_back(id);
            }
        }
        while self.rolled_order.len() > self.journal_capacity.saturating_mul(2) {
            if let Some(oldest) = self.rolled_order.pop_front() {
                self.rolled_ids.remove(&oldest);
            }
        }
        self.journal = new_journal(self.journal_capacity);
        Ok(count)
    }

    /// True when the journal is at its configured capacity.
    fn journal_full(&self) -> bool {
        self.journal
            .max_transactions()
            .is_some_and(|cap| self.journal.transactions().len() >= cap)
    }

    /// Get current portfolio snapshot.
    /// Sums every account in its own currency with checked arithmetic, so a
    /// portfolio mixing currencies is an error instead of a relabelled total.
    fn get_snapshot(&self) -> Result<PortfolioSnapshot, PortfolioError> {
        let mut cash: Option<Money> = None;
        for account in self.portfolio.accounts.values() {
            cash = Some(match cash {
                None => account.cash,
                Some(sum) => sum.checked_add(account.cash)?,
            });
        }
        let currency = cash.map_or(tantra_core::Currency::Inr, |c| c.currency());
        let cash = cash.unwrap_or(Money::zero(currency));
        let mut total_unrealized = Money::zero(currency);
        let total_realized = if self.realized_total.currency() == currency {
            self.realized_total
        } else {
            Money::zero(currency)
        };

        for account in self.portfolio.accounts.values() {
            for pos in &account.positions {
                if let Some(mark) = self.marks.marks.get(&pos.instrument) {
                    let market_value = mark.value() * pos.quantity.value();
                    let cost_basis = pos.entry_price.value() * pos.quantity.value();
                    // Marks and entry prices are in the account's currency.
                    total_unrealized = total_unrealized.checked_add(Money::new(
                        market_value - cost_basis,
                        account.cash.currency(),
                    ))?;
                }
            }
        }

        let total_equity = cash.checked_add(total_unrealized)?;

        let positions: BTreeMap<String, Vec<HeldPosition>> = self
            .portfolio
            .accounts
            .iter()
            .map(|(k, v)| (k.clone(), v.positions.clone()))
            .collect();

        Ok(PortfolioSnapshot {
            total_equity,
            cash,
            unrealized_pnl: total_unrealized,
            realized_pnl: total_realized,
            positions,
        })
    }

    /// Get tax summary for a period.
    fn get_tax_summary(
        &self,
        period_start: chrono::NaiveDate,
        period_end: chrono::NaiveDate,
    ) -> Result<TaxSummary, PortfolioError> {
        // Fail closed: never report a summary over an incomplete fill window.
        if self.evicted_fills > 0 {
            return Err(PortfolioError::TaxWindowTruncated {
                evicted_fills: self.evicted_fills,
            });
        }
        // `TaxSummary::from_fills` reads positions through an `AccountState`;
        // wrap each stored single position (built at summary time, not per fill).
        let accounts: Vec<AccountState> = self
            .fills_history
            .iter()
            .map(|(pos, ..)| AccountState::new(self.base_currency, pos.iter().cloned().collect()))
            .collect();
        let fills_refs: Vec<(
            &AccountState,
            InstrumentId,
            PortfolioPositionSide,
            u64,
            Price,
            chrono::NaiveDate,
        )> = self
            .fills_history
            .iter()
            .zip(accounts.iter())
            .map(|((_, inst, side, qty, price, date), acc)| {
                (acc, inst.clone(), *side, *qty, *price, *date)
            })
            .collect();

        Ok(TaxSummary::from_fills(
            &fills_refs,
            period_start,
            period_end,
            &self.corporate_actions,
        ))
    }

    /// Perform T+1 settlement.
    fn settle_trades(&mut self, _current_date: chrono::NaiveDate) -> PortfolioSettleResult {
        // Convert portfolio trades to settlement format
        // This is a simplified implementation
        PortfolioSettleResult {
            settled_count: 0,
            failed_count: 0,
            cash_flow: Money::inr(Decimal::ZERO),
            securities_moved: Vec::new(),
            errors: Vec::new(),
        }
    }
}

/// Whole-share count of a fill quantity; fractional or overflowing quantities
/// are rejected instead of silently becoming zero (runtime gap 0036).
fn whole_share_count(quantity: Decimal) -> Result<u64, PortfolioError> {
    use rust_decimal::prelude::ToPrimitive;
    match quantity.to_u64() {
        Some(q) if Decimal::from(q) == quantity => Ok(q),
        _ => Err(PortfolioError::InvalidQuantity(quantity.to_string())),
    }
}

/// Maps exchange-specific tokens to canonical InstrumentIds.
#[derive(Debug, Default, Clone)]
pub struct SymbolMapper {
    mapping: std::collections::HashMap<String, InstrumentId>,
}

impl SymbolMapper {
    pub fn new() -> Self {
        Self::default()
    }

    /// Register an exchange token to InstrumentId mapping.
    pub fn register(&mut self, exchange_token: String, instrument_id: InstrumentId) {
        self.mapping.insert(exchange_token, instrument_id);
    }

    /// Look up InstrumentId by exchange token.
    pub fn get(&self, exchange_token: &str) -> Option<&InstrumentId> {
        self.mapping.get(exchange_token)
    }
}
