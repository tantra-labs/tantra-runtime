//! Portfolio actor managing position tracking, FIFO tax-lot accounting, MTM valuation,
//! and a bounded double-entry journal of fills.
//!
//! Each fill posts a balanced transaction (cash, holdings, realized PnL, reported fees) to the
//! current-period journal. The journal is rolled over into the day-end archive
//! on request or when full; balances are per period (movements only).
//!
//! With an event log attached ([`PortfolioActor::with_event_log`]) every change (fill or
//! corporate-action set) is appended to a durable log BEFORE it is applied in memory, and
//! the actor rebuilds its whole state from that log on start and after any uncertain
//! outcome. The journal rollover then archives the live journal and marks the covered
//! events archived in one transaction (runtime gap 0036).

use chrono::{DateTime, NaiveDate, Utc};
use rust_decimal::Decimal;
use std::collections::{BTreeMap, BTreeSet, HashSet, VecDeque};
use std::sync::Arc;
use tantra_core::{
    AccountId, DEFAULT_EQUITY_HOLDING_THRESHOLD_DAYS, FillReport, InstrumentId, LotClassification,
    Money, OrderSide, Product,
};
use tantra_exec_core::audit::AuditSink;
use tantra_ledger::journal::{AccountCode, DoubleEntryLedger, LedgerError, Transaction};
use tantra_ledger::portfolio::CorporateActionExt;
use tantra_ledger::portfolio::{
    AccountState, CorporateAction, HeldPosition, IST_OFFSET_SECS, LotFill, Marks, MatchedLot,
    PortfolioState, PositionSide as PortfolioPositionSide, TaxLot, TaxSummary,
};
use tantra_risk::RiskEngine;
use tantra_runtime_persistence::{
    ArchiveKind, DayEndArchiveStore, PortfolioEventError, PortfolioEventKind, PortfolioEventRow,
    PortfolioEventStore,
};
use tokio::sync::mpsc;
use tracing::{error, info, warn};

use crate::actors::loss_reporter::LossReporter;
use crate::actors::messages::{
    ActorStatus, PortfolioError, PortfolioMsg, PortfolioSettleResult, PortfolioSnapshot,
    PortfolioUpdate,
};

/// Default bound on retained per-fill history entries.
pub const DEFAULT_HISTORY_CAPACITY: usize = 100_000;

/// Default bound on the current-period journal's transactions.
pub const DEFAULT_JOURNAL_CAPACITY: usize = 100_000;

/// Events read per page while rebuilding from the log.
const REPLAY_PAGE: u32 = 1000;

/// Pause before a failed rebuild is tried again while no message arrives.
const REBUILD_RETRY: std::time::Duration = std::time::Duration::from_secs(1);

fn new_journal(capacity: usize, currency: tantra_core::Currency) -> DoubleEntryLedger {
    DoubleEntryLedger::with_max_transactions(capacity).with_currency(currency)
}

/// One retained fill-history entry: the fill's IST date and the lots it matched.
struct HistoryEntry {
    fill_date: chrono::NaiveDate,
    matched: Vec<MatchedLot>,
}

/// Tax classification of a lot opened by a fill of `product` (ledger gap 0020): delivery and
/// MTF lots turn long-term after the equity threshold; intraday, cover, bracket and F&O carry
/// lots never do. Matching is product-aware (ledger gap 0029): a fill only matches lots of its own product side.
fn lot_classification(lot_id: tantra_core::LotId, product: Product) -> LotClassification {
    let holding_threshold_days = match product {
        Product::Delivery | Product::Mtf => Some(DEFAULT_EQUITY_HOLDING_THRESHOLD_DAYS),
        Product::Intraday | Product::CoverOrder | Product::BracketOrder | Product::Normal => None,
    };
    LotClassification {
        lot_id,
        product,
        holding_threshold_days,
    }
}

/// Mirror a fill into the account's FIFO tax-lot book, which corporate actions adjust. The
/// position-level book (`apply_position_fill`) stays the source of the fill's position and
/// PnL: the lot match's own change to the position is undone, and exhausted lots are dropped
/// so they never resurrect a closed position.
fn track_lots(account: &mut AccountState, fill: &FillReport) -> Vec<MatchedLot> {
    let held = account
        .positions
        .iter()
        .find(|p| p.instrument == fill.instrument)
        .cloned();
    let matched = account.match_lots_for_product(
        &LotFill {
            instrument: fill.instrument.clone(),
            side: fill.side,
            price: fill.price,
            quantity: fill.quantity,
            timestamp: fill.timestamp,
        },
        fill.product,
    );
    if let Some(held) = held {
        if let Some(slot) = account
            .positions
            .iter_mut()
            .find(|p| p.instrument == fill.instrument)
        {
            *slot = held;
        }
    }
    // Drops exhausted lots and their classifications together.
    account.compact_exhausted_lots();
    let opened = matched.unmatched_quantity;
    if opened.value() > Decimal::ZERO {
        let lot_id: tantra_core::LotId =
            format!("{}:{}", fill.client_order_id, fill.fill_id).into();
        account.set_lot_classification(lot_classification(lot_id.clone(), fill.product));
        account.lots.push(TaxLot {
            lot_id,
            account_id: AccountId::new("default"),
            instrument: fill.instrument.clone(),
            side: match fill.side {
                OrderSide::Buy => PortfolioPositionSide::Long,
                OrderSide::Sell => PortfolioPositionSide::Short,
            },
            entry_price: fill.price,
            quantity: opened,
            remaining_quantity: opened,
            entry_date: fill
                .timestamp
                .with_timezone(&chrono::FixedOffset::east_opt(IST_OFFSET_SECS).expect("ist"))
                .date_naive(),
            created_at: fill.timestamp,
            cost_basis: Money::notional(fill.price, opened, account.cash.currency()),
        });
    }
    matched.matched
}

/// What a replayed fill contributes to today's losses.
struct Replayed {
    algo: String,
    at: DateTime<Utc>,
    applied_at: Option<DateTime<Utc>>,
    realized: Money,
}

/// Everything checked about a fill before any state changes.
struct FillPlan {
    tx: Transaction,
    tx_id: String,
    realized_pnl: Money,
    new_realized_total: Money,
    fill_date: chrono::NaiveDate,
    fee: Money,
}

/// The replayable in-memory state of the portfolio (everything the event log rebuilds).
struct Book {
    portfolio: PortfolioState,
    marks: Marks,
    /// Accumulated fills for tax summary.
    ///
    /// Each entry keeps only the traded instrument's position as of that fill
    /// (not the whole account), so memory is O(fills), not O(fills x positions).
    /// Bounded ring (`history_capacity`, oldest evicted first); with an event log
    /// attached the evicted part is recovered by replaying the log on demand.
    fills_history: VecDeque<HistoryEntry>,
    history_capacity: usize,
    evicted_fills: u64,
    realized_total: Money,
    corporate_actions: Vec<CorporateAction>,
    journal: DoubleEntryLedger,
    journal_capacity: usize,
    /// Recently archived transaction ids (replay protection across rollovers), bounded to
    /// twice the journal capacity so the last full journal is always covered.
    rolled_ids: BTreeSet<String>,
    /// `rolled_ids` in archive order, oldest first.
    rolled_order: VecDeque<String>,
    /// Ids of the transactions in the live journal.
    journaled_ids: HashSet<String>,
    base_currency: tantra_core::Currency,
    initial_cash: Money,
}

impl Book {
    fn new(initial_cash: Money, history_capacity: usize, journal_capacity: usize) -> Self {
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
            history_capacity,
            evicted_fills: 0,
            realized_total: Money::zero(initial_cash.currency()),
            corporate_actions: Vec::new(),
            journal: new_journal(journal_capacity, initial_cash.currency()),
            journal_capacity,
            rolled_ids: BTreeSet::new(),
            rolled_order: VecDeque::new(),
            journaled_ids: HashSet::new(),
            base_currency: initial_cash.currency(),
            initial_cash,
        }
    }

    /// Empty book with the same parameters.
    fn fresh(&self) -> Book {
        Book::new(
            self.initial_cash,
            self.history_capacity,
            self.journal_capacity,
        )
    }

    /// Empty book with the same parameters but another history bound.
    fn fresh_with_history(&self, history_capacity: usize) -> Book {
        Book::new(self.initial_cash, history_capacity, self.journal_capacity)
    }

    /// Every check of a fill, no mutation. `replay` skips the journal capacity check: the
    /// fill was accepted when it was logged, and a smaller capacity configured since then
    /// must not make the log unreadable (the next change rolls the journal over).
    fn plan_fill(&self, fill: &FillReport, replay: bool) -> Result<FillPlan, PortfolioError> {
        let instrument = fill.instrument.clone();
        whole_share_count(fill.quantity.value())?;
        // The IST day of the fill: tax periods and the corporate-action day are exchange-local.
        let fill_date = fill
            .timestamp
            .with_timezone(&chrono::FixedOffset::east_opt(IST_OFFSET_SECS).expect("ist"))
            .date_naive();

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
            .apply_position_fill(
                &instrument,
                fill.side,
                fill.quantity,
                fill.price,
                fill.timestamp,
            )
            .map_err(|e| PortfolioError::InvalidFill(e.to_string()))?;

        let new_realized_total = self
            .realized_total
            .checked_add(realized_pnl)
            .map_err(|e| PortfolioError::InvalidFill(e.to_string()))?;

        let (tx, fee) = self.build_fill_transaction(fill, realized_pnl.amount())?;
        let tx_id = tx.id().to_string();
        if self.rolled_ids.contains(&tx_id) || self.journaled_ids.contains(&tx_id) {
            return Err(PortfolioError::DuplicateFill(tx_id));
        }
        if !replay && self.journal_full() {
            return Err(PortfolioError::JournalFull {
                limit: self.journal_capacity,
            });
        }
        Ok(FillPlan {
            tx,
            tx_id,
            realized_pnl,
            new_realized_total,
            fill_date,
            fee: Money::new(fee, self.base_currency),
        })
    }

    /// Apply a planned fill. `archived` (replay only) records the id as rolled instead of
    /// posting to the live journal.
    fn commit_fill(
        &mut self,
        fill: &FillReport,
        plan: FillPlan,
        archived: bool,
    ) -> Result<PortfolioUpdate, PortfolioError> {
        let FillPlan {
            tx,
            tx_id,
            realized_pnl,
            new_realized_total,
            fill_date,
            fee,
        } = plan;
        let instrument = fill.instrument.clone();
        let price = fill.price;

        if archived {
            self.record_rolled(tx_id);
        } else {
            self.journal.post(tx).map_err(|e| match e {
                LedgerError::DuplicateEntry(_) => PortfolioError::DuplicateFill(tx_id.clone()),
                LedgerError::CapacityExceeded { limit } => PortfolioError::JournalFull { limit },
                other => PortfolioError::LedgerError(other.to_string()),
            })?;
            self.journaled_ids.insert(tx_id);
        }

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
        let matched_lots = track_lots(account, fill);
        self.realized_total = new_realized_total;

        if self.fills_history.len() >= self.history_capacity {
            self.fills_history.pop_front();
            self.evicted_fills += 1;
        }
        self.fills_history.push_back(HistoryEntry {
            fill_date,
            matched: matched_lots,
        });

        // Update marks for MTM
        self.marks.marks.insert(instrument, price);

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
            fees: fee,
        })
    }

    /// Remember an archived transaction id (bounded to twice the journal capacity).
    fn record_rolled(&mut self, id: String) {
        if self.rolled_ids.insert(id.clone()) {
            self.rolled_order.push_back(id);
        }
        while self.rolled_order.len() > self.journal_capacity.saturating_mul(2) {
            if let Some(oldest) = self.rolled_order.pop_front() {
                self.rolled_ids.remove(&oldest);
            }
        }
    }

    /// After a successful archive: remember the ids and start a fresh journal.
    fn finish_rollover(&mut self, ids: Vec<String>) {
        for id in ids {
            self.record_rolled(id);
        }
        self.journaled_ids.clear();
        self.journal = new_journal(self.journal_capacity, self.base_currency);
    }

    /// True when the journal is at its configured capacity.
    fn journal_full(&self) -> bool {
        self.journal.transactions().len() >= self.journal_capacity
    }

    /// Apply one logged event during replay. A fill returns its algo, time and realized
    /// result so the caller can rebuild today's losses.
    fn apply_event(&mut self, row: &PortfolioEventRow) -> Result<Option<Replayed>, PortfolioError> {
        let mut replayed = None;
        match row.kind {
            PortfolioEventKind::Fill => {
                let fill: FillReport = serde_json::from_str(&row.payload_json)
                    .map_err(|e| PortfolioError::EventLog(format!("event {}: {e}", row.id)))?;
                let plan = self
                    .plan_fill(&fill, true)
                    .map_err(|e| PortfolioError::EventLog(format!("event {}: {e}", row.id)))?;
                let update = self
                    .commit_fill(&fill, plan, row.archived)
                    .map_err(|e| PortfolioError::EventLog(format!("event {}: {e}", row.id)))?;
                replayed = Some(Replayed {
                    algo: fill.algo_id.as_str().to_string(),
                    at: fill.timestamp,
                    applied_at: row.applied_at,
                    realized: update.realized_pnl,
                });
            }
            PortfolioEventKind::CorporateActions => {
                let actions: Vec<CorporateAction> = serde_json::from_str(&row.payload_json)
                    .map_err(|e| PortfolioError::EventLog(format!("event {}: {e}", row.id)))?;
                self.corporate_actions = actions;
                // The event's own application time, else the latest replayed fill's IST date
                // (no clock reaches a replayed book).
                let as_of = row
                    .applied_at
                    .map(RiskEngine::trading_day)
                    .or_else(|| self.latest_fill_date());
                if let Some(as_of) = as_of {
                    self.apply_actions_to_lots(as_of, row.archived)?;
                }
            }
        }
        Ok(replayed)
    }

    /// The IST date of the latest fill the book holds, when it holds any.
    fn latest_fill_date(&self) -> Option<NaiveDate> {
        self.fills_history.back().map(|entry| entry.fill_date)
    }

    /// Apply the stored corporate actions to every account's lots as of `as_of` (core
    /// ledger: each action applies once, tracked per account). A dividend an action accrues
    /// adds to the account's cash and posts one balanced transaction per action and account
    /// (`ca:{action_id}:{account}`, debit cash, credit `Income:Dividends`); an id already in
    /// the journal or the archived ids is not posted again. `archived` (replay only) records
    /// the id as rolled instead of posting. No cash-in-lieu: lots keep exact fractions.
    fn apply_actions_to_lots(
        &mut self,
        as_of: NaiveDate,
        archived: bool,
    ) -> Result<(), PortfolioError> {
        if self.corporate_actions.is_empty() {
            return Ok(());
        }
        let mut actions = self.corporate_actions.clone();
        actions.sort_by_key(CorporateAction::ex_date);
        let names: Vec<String> = self.portfolio.accounts.keys().cloned().collect();
        for action in &actions {
            if let CorporateAction::Allotment {
                account: target,
                instrument,
                quantity,
                ..
            } = action
            {
                // A free allotment opens a zero-cost lot in one account; no journal entry.
                match self.portfolio.accounts.get_mut(&target.0) {
                    Some(account) => {
                        if account.apply_allotment(action, as_of) {
                            info!(
                                action_id = %action.action_id(),
                                account = %target.0,
                                instrument = %instrument,
                                quantity = %quantity.value(),
                                "free allotment applied"
                            );
                        }
                    }
                    None => warn!(
                        action_id = %action.action_id(),
                        account = %target.0,
                        "free allotment skipped: no such account"
                    ),
                }
                continue;
            }
            for name in &names {
                let id = format!("ca:{}:{name}", action.action_id());
                let already_journaled =
                    self.rolled_ids.contains(&id) || self.journaled_ids.contains(&id);
                // Check journal capacity before mutating account state for a dividend so a
                // full journal leaves both cash and applied-action tracking untouched.
                if !archived
                    && !already_journaled
                    && matches!(action, CorporateAction::Dividend { .. })
                    && action.ex_date() <= as_of
                    && self.journal_full()
                {
                    return Err(PortfolioError::JournalFull {
                        limit: self.journal_capacity,
                    });
                }
                let Some(account) = self.portfolio.accounts.get_mut(name) else {
                    continue;
                };
                let dividend =
                    account.apply_corporate_actions_to_lots(std::slice::from_ref(action), as_of);
                if dividend.amount().is_zero() {
                    continue;
                }
                // Cash changes only once the journal step has succeeded, so a refused
                // entry (another currency, duplicate, full journal) leaves the account as it was.
                let new_cash = account.cash.checked_add(dividend)?;
                if already_journaled {
                    account.cash = new_cash;
                    continue;
                }
                let ex_date = action.ex_date();
                let at = ex_date
                    .and_hms_opt(0, 0, 0)
                    .map_or(DateTime::<Utc>::UNIX_EPOCH, |t| t.and_utc());
                let tx = Transaction::try_from_money_legs(
                    id.clone(),
                    at,
                    [(AccountCode::new(AccountCode::CASH_AT_BROKER), dividend)],
                    [(AccountCode::new(AccountCode::INCOME_DIVIDENDS), dividend)],
                    format!("Dividend {} {ex_date}", action.instrument()),
                )
                .map_err(|e| PortfolioError::LedgerError(e.to_string()))?;
                if archived {
                    self.record_rolled(id);
                } else {
                    if self.journal_full() {
                        return Err(PortfolioError::JournalFull {
                            limit: self.journal_capacity,
                        });
                    }
                    self.journal.post(tx).map_err(|e| match e {
                        LedgerError::DuplicateEntry(_) => PortfolioError::DuplicateFill(id.clone()),
                        LedgerError::CapacityExceeded { limit } => {
                            PortfolioError::JournalFull { limit }
                        }
                        other => PortfolioError::LedgerError(other.to_string()),
                    })?;
                    self.journaled_ids.insert(id);
                }
                if let Some(account) = self.portfolio.accounts.get_mut(name) {
                    account.cash = new_cash;
                }
            }
        }
        Ok(())
    }

    /// Build the balanced double-entry transaction for a fill, and the fee it books.
    ///
    /// Buy: credit cash `notional + fee`, debit holdings `notional + pnl`. Sell: debit
    /// cash `notional - fee`, credit holdings `notional - pnl`. The fee is debited to its
    /// expense accounts (see [`reported_fee`]) and stays out of cost basis and realized PnL. Realized PnL (rounded to
    /// 8 dp so both sides stay exactly equal) goes to `INCOME_REALIZED_PNL`.
    /// Invariant: the holdings net debit balance equals the sum over instruments
    /// of signed quantity x entry price (up to 8 dp rounding).
    fn build_fill_transaction(
        &self,
        fill: &FillReport,
        realized: Decimal,
    ) -> Result<(Transaction, Decimal), PortfolioError> {
        if fill.side == OrderSide::Buy && fill.price.value().is_zero() {
            return Err(PortfolioError::ZeroPriceFill {
                fill_id: fill.fill_id.clone(),
            });
        }
        // Holdings are booked per the fill's product (core plan 0009).
        let holdings = AccountCode::holdings_for_product(fill.product);
        let cash = AccountCode::new(AccountCode::CASH_AT_BROKER);
        let income = AccountCode::new(AccountCode::INCOME_REALIZED_PNL);
        let notional = fill.price.value() * fill.quantity.value();
        let pnl = realized.round_dp(8);
        let (fee, fee_parts) = reported_fee(fill, self.base_currency);
        // Signed legs: positive is a debit, negative a credit.
        let (cash_in, holdings_in) = match fill.side {
            OrderSide::Buy => (-notional - fee, notional + pnl),
            OrderSide::Sell => (notional - fee, pnl - notional),
        };
        let mut debits: BTreeMap<AccountCode, Decimal> = BTreeMap::new();
        let mut credits: BTreeMap<AccountCode, Decimal> = BTreeMap::new();
        let legs = [(cash, cash_in), (holdings, holdings_in), (income, -pnl)];
        for (account, amount) in legs.into_iter().chain(fee_parts) {
            if amount.is_sign_negative() {
                credits.insert(account, -amount);
            } else {
                debits.insert(account, amount);
            }
        }
        // The ledger refuses zero legs: a position closed at price zero moves no cash, and one
        // with zero basis relieves no holdings. Both are still real fills.
        debits.retain(|_, amount| !amount.is_zero());
        credits.retain(|_, amount| !amount.is_zero());
        let id = format!("{}:{}", fill.client_order_id, fill.fill_id);
        Transaction::try_new_in(
            self.base_currency,
            id,
            fill.timestamp,
            debits,
            credits,
            format!("Fill {:?} {} {}", fill.side, fill.quantity, fill.instrument),
        )
        .map(|tx| (tx, fee))
        .map_err(|e| PortfolioError::LedgerError(e.to_string()))
    }

    /// Get current portfolio snapshot.
    /// Sums every account in its own currency with checked arithmetic, so a
    /// portfolio mixing currencies is an error instead of a relabelled total.
    fn snapshot(&self) -> Result<PortfolioSnapshot, PortfolioError> {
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

    /// Tax summary over the retained fill history.
    fn tax_summary(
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
        // Realized PnL and its term come from the matched lots themselves (each lot's own
        // classification); corporate actions are already applied to the lots. With fills of
        // several products in one instrument this total can differ from `realized_total`,
        // which follows the product-blind position book (ledger gap 0029).
        let lots: Vec<MatchedLot> = self
            .fills_history
            .iter()
            .filter(|e| e.fill_date >= period_start && e.fill_date <= period_end)
            .flat_map(|e| e.matched.iter().cloned())
            .collect();
        Ok(TaxSummary::from_matched_lots(
            &lots,
            period_start,
            period_end,
        ))
    }
}

/// Total fee of a fill and the expense accounts it belongs to; amounts are negative for a rebate.
///
/// Only what the fill reports is booked. The components are used when they add up to the fee (or
/// when only they are given); otherwise the fee goes, whole, to the unitemized account.
///
/// A fee in another currency cannot be booked. It is left out and logged, never a reason to refuse
/// the fill: the position is real, a refusal would halt the account, and a logged fill must stay
/// replayable.
fn reported_fee(
    fill: &FillReport,
    base_currency: tantra_core::Currency,
) -> (Decimal, Vec<(AccountCode, Decimal)>) {
    // Components in mixed currencies have no total and count as not given.
    let itemized = fill
        .fee_breakdown
        .as_ref()
        .and_then(|b| b.total().ok().map(|total| (b, total)));
    let fee = match itemized {
        Some((_, total)) if fill.fee.amount().is_zero() => total,
        _ => fill.fee,
    };
    if fee.amount().is_zero() {
        return (Decimal::ZERO, Vec::new());
    }
    if fee.currency() != base_currency {
        error!(
            fill_id = %fill.fill_id,
            fee = %fee.amount(),
            fee_currency = fee.currency().code(),
            account_currency = base_currency.code(),
            "fee is not in the account's currency and was not journaled"
        );
        return (Decimal::ZERO, Vec::new());
    }
    let parts = match itemized {
        Some((b, total)) if total == fee => vec![
            (AccountCode::EXPENSES_BROKERAGE, b.brokerage),
            (AccountCode::EXPENSES_TAXES_STT, b.stt),
            (AccountCode::EXPENSES_EXCHANGE_FEES, b.exchange_charges),
            (AccountCode::EXPENSES_TAXES_GST, b.gst),
            (AccountCode::EXPENSES_TAXES_STAMP_DUTY, b.stamp_duty),
            (AccountCode::EXPENSES_SEBI_FEES, b.sebi_charges),
        ],
        _ => vec![(AccountCode::EXPENSES_FEES_UNITEMIZED, fee)],
    };
    let parts = parts
        .into_iter()
        .map(|(code, amount)| (AccountCode::new(code), amount.amount()))
        .collect();
    (fee.amount(), parts)
}

/// Portfolio actor managing position tracking and tax-lot accounting.
pub struct PortfolioActor {
    /// Replayable portfolio state.
    book: Book,
    /// Day-end archive (store, scope) receiving rolled-over journals.
    archive: Option<(DayEndArchiveStore, String)>,
    /// Durable event log (store, scope); every change is appended before it is applied.
    events: Option<(PortfolioEventStore, String)>,
    /// Reports realized results to the risk gate (reporter, account name).
    loss_reporter: Option<(LossReporter, String)>,
    /// Id of the last log event reflected in `book`.
    last_event_id: i64,
    /// The in-memory book may differ from the log; rebuild before the next change.
    stale: bool,
    /// Connected SEBI regulatory audit sink
    audit_ledger: Option<Arc<dyn AuditSink>>,
    /// Actor status
    status: ActorStatus,
    /// Actor receiver
    rx: mpsc::Receiver<PortfolioMsg>,
}

impl PortfolioActor {
    /// Create a new portfolio actor with initial cash.
    pub fn new(initial_cash: Money, rx: mpsc::Receiver<PortfolioMsg>) -> Self {
        Self {
            book: Book::new(
                initial_cash,
                DEFAULT_HISTORY_CAPACITY,
                DEFAULT_JOURNAL_CAPACITY,
            ),
            archive: None,
            events: None,
            loss_reporter: None,
            last_event_id: 0,
            stale: false,
            audit_ledger: None,
            status: ActorStatus::Starting,
            rx,
        }
    }

    /// Attach SEBI regulatory audit sink.
    pub fn with_audit_ledger(mut self, audit_ledger: Arc<dyn AuditSink>) -> Self {
        self.audit_ledger = Some(audit_ledger);
        self
    }

    /// Bound the retained fill history (minimum 1); oldest entries are evicted.
    pub fn with_history_capacity(mut self, capacity: usize) -> Self {
        self.book.history_capacity = capacity.max(1);
        self
    }

    /// Bound the journal of the current period (minimum 1).
    pub fn with_journal_capacity(mut self, capacity: usize) -> Self {
        self.book.journal_capacity = capacity.max(1);
        self.book.journal = new_journal(self.book.journal_capacity, self.book.base_currency);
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

    /// Attach the durable event log. Every fill and corporate-action change is appended to
    /// it before being applied, and the state is rebuilt from it on start (and whenever an
    /// outcome was uncertain). There must be exactly one writer per `scope`. Journal
    /// rollovers archive into the same database through this store, under this `scope`
    /// (a separately attached day-end archive is not used in this mode).
    pub fn with_event_log(mut self, store: PortfolioEventStore, scope: impl Into<String>) -> Self {
        self.events = Some((store, scope.into()));
        self.stale = true;
        self
    }

    /// Report every committed fill's realized result to the risk gate through `reporter`
    /// under the account name `account`, and rebuild today's losses after each rebuild
    /// from the event log. Without it nothing is reported.
    pub fn with_loss_reporter(
        mut self,
        reporter: LossReporter,
        account: impl Into<String>,
    ) -> Self {
        self.loss_reporter = Some((reporter, account.into()));
        self
    }

    /// Report a committed fill's result, when a reporter is attached.
    fn report_fill(&self, fill: &FillReport, update: &PortfolioUpdate) {
        if let Some((reporter, account)) = self.loss_reporter.as_ref() {
            reporter.record_fill(account, fill.algo_id.as_str(), update.realized_pnl);
        }
    }

    /// Apply the stored corporate actions to the lots as of today's IST date by the actor's
    /// clock; without a clock, as of the latest fill's IST date.
    pub fn try_apply_actions_to_lots_now(&mut self) -> Result<(), PortfolioError> {
        let as_of = self
            .loss_reporter
            .as_ref()
            .map(|(r, _)| r.today())
            .or_else(|| self.book.latest_fill_date());
        let Some(as_of) = as_of else { return Ok(()) };
        self.book.apply_actions_to_lots(as_of, false)
    }

    /// Apply the stored corporate actions to the lots as of today's IST date by the actor's
    /// clock; without a clock, as of the latest fill's IST date. A failure is logged and the
    /// next call (the day-end rollover) retries: the ledger applies each action once.
    pub fn apply_actions_to_lots_now(&mut self) {
        if let Err(e) = self.try_apply_actions_to_lots_now() {
            error!(error = %e, "applying corporate actions to lots failed; retried at the next rollover");
        }
    }

    /// Tax classification of lot `lot_id` in `account`, if the lot is open (ledger gap 0020).
    pub fn lot_classification(
        &self,
        account: &str,
        lot_id: &tantra_core::LotId,
    ) -> Option<&LotClassification> {
        self.book
            .portfolio
            .accounts
            .get(account)
            .and_then(|a| a.lot_classification(lot_id))
    }

    /// Tax summary over the retained fill history, from the lots each fill matched.
    pub fn tax_summary_for(
        &self,
        period_start: NaiveDate,
        period_end: NaiveDate,
    ) -> Result<TaxSummary, PortfolioError> {
        self.book.tax_summary(period_start, period_end)
    }

    /// The journal of the current period.
    pub fn journal(&self) -> &DoubleEntryLedger {
        &self.book.journal
    }

    /// Number of fills evicted from the bounded history so far.
    pub fn evicted_fills(&self) -> u64 {
        self.book.evicted_fills
    }

    /// Number of fills currently retained in the bounded history.
    pub fn fills_retained(&self) -> usize {
        self.book.fills_history.len()
    }

    /// Run the portfolio actor event loop.
    pub async fn run(mut self) -> ActorStatus {
        info!("PortfolioActor starting");
        if self.events.is_some() && self.stale {
            if let Err(e) = self.rebuild().await {
                error!(error = %e, "portfolio rebuild from the event log failed");
                self.status = ActorStatus::Errored(e.to_string());
                return self.status;
            }
        }
        self.status = ActorStatus::Running;

        while let Some(msg) = self.next_message().await {
            match msg {
                PortfolioMsg::ProcessFill { fill, reply_to } => {
                    let result = self.handle_fill(&fill).await;
                    let _ = reply_to.send(result);
                }
                PortfolioMsg::GetSnapshot { reply_to } => {
                    // After an uncertain write the book may lack an event the log holds.
                    let current = if self.events.is_some() && self.stale {
                        self.rebuild().await.map(|_| ())
                    } else {
                        Ok(())
                    };
                    let _ = reply_to.send(current.and_then(|()| self.book.snapshot()));
                }
                PortfolioMsg::GetTaxSummary {
                    period_start,
                    period_end,
                    reply_to,
                } => {
                    let summary = self.tax_summary(period_start, period_end).await;
                    let _ = reply_to.send(summary);
                }
                PortfolioMsg::ApplyCorporateActions { actions, reply_to } => {
                    let result = self.apply_corporate_actions(actions).await;
                    let _ = reply_to.send(result);
                }
                PortfolioMsg::SettleTrades {
                    current_date,
                    reply_to,
                } => {
                    let result = self.settle_trades(current_date);
                    let _ = reply_to.send(result);
                }
                PortfolioMsg::RolloverJournal { as_of, reply_to } => {
                    // Corporate actions whose ex-date has arrived apply to the lots before the
                    // day's journal is archived (a dividend then lands in that journal).
                    self.apply_actions_to_lots_now();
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

    /// The next message. After an uncertain write the state is rebuilt first, without waiting
    /// for a message: the log may hold a loss the risk gate has not seen, and an idle account
    /// would leave it unseen. A failed rebuild is retried until it succeeds.
    async fn next_message(&mut self) -> Option<PortfolioMsg> {
        while self.events.is_some() && self.stale {
            let Err(e) = self.rebuild().await else { break };
            error!(error = %e, "portfolio rebuild after an uncertain write failed; retrying");
            if let Ok(msg) = tokio::time::timeout(REBUILD_RETRY, self.rx.recv()).await {
                return msg;
            }
        }
        self.rx.recv().await
    }

    /// One fill from the actor loop: capacity-triggered rollover, then the logged fill.
    async fn handle_fill(&mut self, fill: &FillReport) -> Result<PortfolioUpdate, PortfolioError> {
        if self.events.is_some() && self.stale {
            self.rebuild().await?;
        }
        if self.book.journal_full() && (self.archive.is_some() || self.events.is_some()) {
            if let Err(e) = self.rollover_journal(fill.timestamp).await {
                error!(error = %e, "journal rollover at capacity failed");
            }
        }
        self.process_fill_logged(fill).await
    }

    /// Rebuild the in-memory state from the event log; returns the number of events
    /// replayed. Any failure names the event and leaves the current state untouched.
    pub async fn rebuild(&mut self) -> Result<usize, PortfolioError> {
        let scratch = self.book.fresh();
        let today = self.loss_reporter.as_ref().map(|(r, _)| r.today());
        let (book, last_id, count, losses) = self.replay_into(scratch, today).await?;
        self.book = book;
        self.last_event_id = last_id;
        self.stale = false;
        self.apply_actions_to_lots_now();
        if let Some((reporter, account)) = self.loss_reporter.as_ref() {
            reporter.rebuilt(account, losses);
        }
        Ok(count)
    }

    /// Replay the whole log into `book`; returns the book, the last event id, the count and
    /// (when `today` is given) the losses per algo of fills dated or applied `today` or later
    /// (a late fill dated earlier but applied today still counts, gap 0062 item 1).
    /// The replayed journal itself is unbounded; `journal_capacity` applies to new fills.
    async fn replay_into(
        &self,
        mut book: Book,
        today: Option<NaiveDate>,
    ) -> Result<(Book, i64, usize, BTreeMap<String, Decimal>), PortfolioError> {
        let Some((store, scope)) = self.events.as_ref() else {
            return Err(PortfolioError::EventLog("no event log attached".into()));
        };
        book.journal = new_journal(usize::MAX, book.base_currency);
        let mut after = 0i64;
        let mut count = 0usize;
        let mut losses: BTreeMap<String, Decimal> = BTreeMap::new();
        loop {
            let rows = store
                .page(scope, after, REPLAY_PAGE)
                .await
                .map_err(|e| PortfolioError::EventLog(e.to_string()))?;
            if rows.is_empty() {
                break;
            }
            for row in &rows {
                let replayed = book.apply_event(row)?;
                if let (Some(day), Some(r)) = (today, replayed) {
                    let amount = r.realized.amount();
                    if amount < Decimal::ZERO
                        && r.realized.currency() == tantra_core::Currency::Inr
                        && (RiskEngine::trading_day(r.at) >= day
                            || r.applied_at
                                .is_some_and(|a| RiskEngine::trading_day(a) >= day))
                    {
                        let held = losses.entry(r.algo).or_default();
                        *held = held.saturating_add(-amount);
                    }
                }
                after = row.id;
                count += 1;
            }
        }
        Ok((book, after, count, losses))
    }

    /// Process a fill without an event log (see [`Self::process_fill_logged`]).
    ///
    /// Every fallible step happens before any state is mutated, so a refused fill changes
    /// nothing. Refused when an event log is attached, so the log cannot be bypassed.
    pub fn process_fill(&mut self, fill: &FillReport) -> Result<PortfolioUpdate, PortfolioError> {
        if self.events.is_some() {
            return Err(PortfolioError::EventLog(
                "an event log is attached: use the actor loop / process_fill_logged".into(),
            ));
        }
        let plan = self.book.plan_fill(fill, false)?;
        let update = self.book.commit_fill(fill, plan, false)?;
        self.report_fill(fill, &update);
        Ok(update)
    }

    /// Process a fill, appending it to the event log first when one is attached.
    pub async fn process_fill_logged(
        &mut self,
        fill: &FillReport,
    ) -> Result<PortfolioUpdate, PortfolioError> {
        if self.events.is_none() {
            let plan = self.book.plan_fill(fill, false)?;
            let update = self.book.commit_fill(fill, plan, false)?;
            self.report_fill(fill, &update);
            return Ok(update);
        }
        if self.stale {
            self.rebuild().await?;
        }
        let plan = self.book.plan_fill(fill, false)?;
        let tx_id = plan.tx_id.clone();
        let applied_at = self.loss_reporter.as_ref().map(|(r, _)| r.now());
        let appended = match self.events.as_ref() {
            Some((store, scope)) => {
                store
                    .append(
                        scope,
                        PortfolioEventKind::Fill,
                        Some(&tx_id),
                        fill,
                        applied_at,
                    )
                    .await
            }
            None => return Err(PortfolioError::EventLog("no event log attached".into())),
        };
        match appended {
            Ok(id) => match self.book.commit_fill(fill, plan, false) {
                Ok(update) => {
                    self.last_event_id = id;
                    self.report_fill(fill, &update);
                    Ok(update)
                }
                Err(e) => {
                    self.stale = true;
                    Err(e)
                }
            },
            Err(PortfolioEventError::Duplicate { .. }) => {
                // Another writer, or a lost reply: the next change rebuilds from the log.
                self.stale = true;
                Err(PortfolioError::DuplicateFill(tx_id))
            }
            Err(e) => {
                self.stale = true;
                Err(PortfolioError::EventLog(e.to_string()))
            }
        }
    }

    /// Replace the corporate-action set, logging it first when an event log is attached.
    pub async fn apply_corporate_actions(
        &mut self,
        actions: Vec<CorporateAction>,
    ) -> Result<(), PortfolioError> {
        // A dividend in another currency would be refused by the journal only after its
        // lots were marked applied, losing it; refuse the whole list before anything changes.
        for action in &actions {
            if let CorporateAction::Dividend {
                amount_per_share, ..
            } = action
                && amount_per_share.currency() != self.book.base_currency
            {
                return Err(PortfolioError::LedgerError(format!(
                    "dividend {} is in {:?}, the portfolio is in {:?}",
                    action.action_id(),
                    amount_per_share.currency(),
                    self.book.base_currency
                )));
            }
        }
        if self.events.is_none() {
            self.book.corporate_actions = actions;
            self.apply_actions_to_lots_now();
            return Ok(());
        }
        if self.stale {
            self.rebuild().await?;
        }
        let applied_at = self.loss_reporter.as_ref().map(|(r, _)| r.now());
        let appended = match self.events.as_ref() {
            Some((store, scope)) => {
                store
                    .append(
                        scope,
                        PortfolioEventKind::CorporateActions,
                        None,
                        &actions,
                        applied_at,
                    )
                    .await
            }
            None => return Err(PortfolioError::EventLog("no event log attached".into())),
        };
        match appended {
            Ok(id) => {
                self.book.corporate_actions = actions;
                self.last_event_id = id;
                self.apply_actions_to_lots_now();
                Ok(())
            }
            Err(e) => {
                self.stale = true;
                Err(PortfolioError::EventLog(e.to_string()))
            }
        }
    }

    /// Archive the journal and start a fresh one for the next period.
    ///
    /// Balances are per journal period (movements only, no opening entry); the
    /// full-history balance of an account is the sum over all archives plus the
    /// live journal. Positions, realized PnL and fill history are untouched.
    /// An empty journal returns `Ok(0)` without writing. On any archive failure
    /// the journal is left as it was. If the database committed but the reply was
    /// lost, the next rollover archives the same entries again, so readers must
    /// de-duplicate archived transactions by id. With an event log attached the archive
    /// and the archived-marking of the covered events commit in one transaction, and a
    /// failure makes the actor rebuild before its next change.
    pub async fn rollover_journal(
        &mut self,
        as_of: DateTime<Utc>,
    ) -> Result<usize, PortfolioError> {
        if self.events.is_some() {
            if self.stale {
                self.rebuild().await?;
            }
            let count = self.book.journal.transactions().len();
            if count == 0 {
                return Ok(0);
            }
            let snapshot = self.book.journal.to_snapshot();
            let saved = match self.events.as_ref() {
                Some((store, scope)) => {
                    store
                        .archive_journal(
                            scope,
                            as_of,
                            snapshot.schema_version,
                            count as u64,
                            &snapshot,
                            self.last_event_id,
                        )
                        .await
                }
                None => return Err(PortfolioError::ArchiveUnavailable),
            };
            if let Err(e) = saved {
                self.stale = true;
                return Err(PortfolioError::Archive(e.to_string()));
            }
            let ids = snapshot
                .transactions
                .iter()
                .map(|tx| tx.id().to_string())
                .collect();
            self.book.finish_rollover(ids);
            return Ok(count);
        }
        let count = self.book.journal.transactions().len();
        if count == 0 {
            return Ok(0);
        }
        let Some((store, scope)) = self.archive.as_ref() else {
            return Err(PortfolioError::ArchiveUnavailable);
        };
        let snapshot = self.book.journal.to_snapshot();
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
        let ids = snapshot
            .transactions
            .iter()
            .map(|tx| tx.id().to_string())
            .collect();
        self.book.finish_rollover(ids);
        Ok(count)
    }

    /// Tax summary for a period. With an event log, a truncated (or stale) in-memory
    /// history is replaced by a replay of the full log into a scratch book.
    async fn tax_summary(
        &self,
        period_start: chrono::NaiveDate,
        period_end: chrono::NaiveDate,
    ) -> Result<TaxSummary, PortfolioError> {
        if self.events.is_some() && (self.stale || self.book.evicted_fills > 0) {
            let scratch = self.book.fresh_with_history(usize::MAX);
            let (book, _, _, _) = self.replay_into(scratch, None).await?;
            return book.tax_summary(period_start, period_end);
        }
        self.book.tax_summary(period_start, period_end)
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
