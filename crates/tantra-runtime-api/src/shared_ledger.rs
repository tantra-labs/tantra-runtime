//! Shared process-scoped ledger repositories (docs/gaps/0006 design decision).
//!
//! [`SharedLedger`] is the runtime's ledger-repository handle: the four in-memory
//! `tantra-ledger` repository implementations ([`InMemoryAccountRepository`],
//! [`InMemoryPositionRepository`], [`InMemoryOrderRepository`],
//! [`InMemoryLedgerRepository`]) plus a FIFO matched-lot history, wrapped in one
//! thread-safe, cloneable handle that `AppState` holds.
//!
//! The repository trait objects the chat adapters read through
//! (`LedgerPortfolioReader::new`) are built from clones of the same [`Arc`], so
//! `accounts`/`positions`/`orders`/`ledger` always agree with each other and with
//! whatever the runtime has recorded through [`SharedLedger::record_order`] /
//! [`SharedLedger::record_fill`].
//!
//! Honesty contract (docs/gaps/0006): the handle starts empty and is only ever
//! populated from the real order/fill flow, so an empty `accounts()`/`positions()`
//! answer genuinely means "no trading activity in this process" — never a
//! fabricated zero.

use std::collections::HashMap;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use tantra_core::{
    AccountId, AlgoId, ClientOrderId, FillReport, InstrumentId, Money, OrderSide, PositionSide,
};
use tantra_ledger::{
    AccountCode, AccountRecord, AccountRepository, DomainError, InMemoryAccountRepository,
    InMemoryLedgerRepository, InMemoryOrderRepository, InMemoryPositionRepository,
    LedgerRepository, MatchedLot, OrderRecord, OrderRepository, PositionRecord, PositionRepository,
    RecordVersion, TaxLot, Transaction, TransactionId,
};

/// One fully closed (matched-away) tax lot as recorded by [`SharedLedger::record_fill`],
/// carrying the instrument and match timestamp so tax/statement tools can filter by account and
/// date range (docs/gaps/0007 item 19).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClosedLotEntry {
    /// Instrument the lot was traded in.
    pub instrument: InstrumentId,
    /// Side of the lot that was closed: `Long` for a sell closing a buy, `Short` for a buy
    /// covering a short sale.
    #[serde(default = "long_side")]
    pub side: PositionSide,
    /// Tax-lot identifier.
    pub lot_id: String,
    /// Quantity matched away.
    pub matched_quantity: tantra_core::Quantity,
    /// Entry (cost-basis) price per unit.
    pub entry_price: tantra_core::Price,
    /// Exit price per unit.
    pub exit_price: tantra_core::Price,
    /// Realized P&L of the matched quantity.
    pub realized_pnl: Money,
    /// Holding period in days.
    pub holding_period_days: i64,
    /// True when the holding qualifies as long-term (equity: > 12 months).
    pub is_long_term: bool,
    /// Fill timestamp that matched the lot away.
    pub matched_at: DateTime<Utc>,
    /// Timestamp of the fill that opened the lot.
    pub opened_at: DateTime<Utc>,
    /// The matched quantity's share of the opening and the closing fill's fees.
    pub fees: Money,
}

fn long_side() -> PositionSide {
    PositionSide::Long
}

/// Receives every fill [`SharedLedger::record_fill`] books.
pub trait FillSink: Send + Sync {
    /// Called once per fill `record_fill` books (one with an account), after the ledger's locks
    /// are released; must not block.
    fn fill_recorded(&self, fill: &FillReport);
}

/// Receives closed lots as [`SharedLedger::record_fill`] matches them.
///
/// Called on the order path, after the ledger's own locks are released but possibly under the
/// caller's (the paper exchange holds its locks while draining fills), so an implementation must
/// not block and must not call back into the exchange.
pub trait ClosedLotSink: Send + Sync {
    /// `lots` were closed in `account` by one fill, in FIFO order; never empty.
    fn lots_closed(&self, account: &AccountId, lots: &[ClosedLotEntry]);
}

/// A quantity and the fee still to be shared out over it.
#[derive(Debug, Clone, Copy)]
struct FeePool {
    quantity: Decimal,
    fee: Decimal,
}

impl FeePool {
    fn new(quantity: Decimal, fee: Decimal) -> Self {
        Self { quantity, fee }
    }

    /// Takes the share of `quantity`, rounded to 4 decimals. The part that exhausts the pool
    /// takes what is left, so the shares add up to the whole fee.
    fn take(&mut self, quantity: Decimal) -> Decimal {
        let share = if quantity >= self.quantity {
            self.fee
        } else {
            (self.fee * quantity / self.quantity).round_dp(4)
        };
        self.quantity -= quantity;
        self.fee -= share;
        share
    }
}

/// What a matched lot does not say about the fill that opened it.
#[derive(Debug, Clone, Copy)]
struct LotOpening {
    opened_at: DateTime<Utc>,
    fees: FeePool,
}

/// Thread-safe shared handle over the four in-memory ledger repositories plus the
/// matched-lot history the runtime maintains. Every mutation takes an internal lock, so
/// `record_*` methods are `&self` — shared through [`Arc`] clones by `AppState`, the order
/// flow, and the chat adapters (docs/gaps/0006 design decision).
#[derive(Clone)]
pub struct SharedLedger {
    accounts: Arc<Mutex<InMemoryAccountRepository>>,
    positions: Arc<Mutex<InMemoryPositionRepository>>,
    orders: Arc<Mutex<InMemoryOrderRepository>>,
    ledger: Arc<Mutex<InMemoryLedgerRepository>>,
    closed_lots: Arc<Mutex<HashMap<AccountId, Vec<ClosedLotEntry>>>>,
    /// Per open lot, keyed by account and lot id; dropped when the lot is fully closed.
    openings: Arc<Mutex<HashMap<(AccountId, String), LotOpening>>>,
    closed_lot_sink: Option<Arc<dyn ClosedLotSink>>,
    fill_sink: Option<Arc<dyn FillSink>>,
}

impl Default for SharedLedger {
    fn default() -> Self {
        Self::new()
    }
}

impl SharedLedger {
    /// A fresh, empty shared ledger (no accounts, positions, orders, or postings).
    pub fn new() -> Self {
        Self {
            accounts: Arc::new(Mutex::new(InMemoryAccountRepository::new())),
            positions: Arc::new(Mutex::new(InMemoryPositionRepository::new())),
            orders: Arc::new(Mutex::new(InMemoryOrderRepository::new())),
            ledger: Arc::new(Mutex::new(InMemoryLedgerRepository::new(
                tantra_core::Currency::Inr,
            ))),
            closed_lots: Arc::new(Mutex::new(HashMap::new())),
            openings: Arc::new(Mutex::new(HashMap::new())),
            closed_lot_sink: None,
            fill_sink: None,
        }
    }

    /// The same ledger, reporting every closed lot to `sink`. Handles cloned earlier share the
    /// data but do not report.
    #[must_use]
    pub fn with_closed_lot_sink(mut self, sink: Arc<dyn ClosedLotSink>) -> Self {
        self.closed_lot_sink = Some(sink);
        self
    }

    /// The same ledger, reporting every booked fill to `sink`. Handles cloned earlier share the
    /// data but do not report.
    #[must_use]
    pub fn with_fill_sink(mut self, sink: Arc<dyn FillSink>) -> Self {
        self.fill_sink = Some(sink);
        self
    }

    /// Records (creates or updates) one account, e.g. the default REST account the order flow
    /// opens on first approved placement.
    pub fn record_account(&self, account: AccountRecord) {
        let _ = self
            .accounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .save_account(&account);
    }

    /// Records (creates or updates) one order, e.g. from an approved `POST /orders` placement.
    pub fn record_order(&self, order: OrderRecord) {
        let _ = self
            .orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .save_order(&order);
    }

    /// Records one execution fill. The fill first closes the account's opposite-side FIFO lots
    /// (a sell closes longs, a buy covers shorts), realizing P&L into the matched-lot history;
    /// whatever it does not close opens a new lot on its own side (buy: long, sell: short), and
    /// the fill's fee is shared between the closed and the opened parts. The account's cash is
    /// adjusted by the fill's notional. The account must exist (see [`SharedLedger::record_account`]).
    pub fn record_fill(&self, fill: &FillReport) {
        let Some(account_id) = fill.account_id.as_deref().map(AccountId::new) else {
            return;
        };
        let positions = self
            .positions
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        let mut newly_closed = Vec::new();
        let (closed_side, opened_side) = match fill.side {
            OrderSide::Sell => (PositionSide::Long, PositionSide::Short),
            OrderSide::Buy => (PositionSide::Short, PositionSide::Long),
        };
        let matched = positions.match_lots(fill).unwrap_or_default();
        let matched_total: Decimal = matched.iter().map(|m| m.matched_quantity.value()).sum();
        let mut openings = self.openings.lock().unwrap_or_else(PoisonError::into_inner);
        // Shared over the whole fill: the closed parts and the part that opens a lot each keep
        // their own share.
        let mut fill_fees = FeePool::new(fill.quantity.value(), fill.fee.amount());
        for m in matched {
            let quantity = m.matched_quantity.value();
            let key = (account_id.clone(), m.lot_id.to_string());
            let (opened_at, entry_fee) = match openings.get_mut(&key) {
                Some(opening) => {
                    let fee = opening.fees.take(quantity);
                    let opened_at = opening.opened_at;
                    if opening.fees.quantity <= Decimal::ZERO {
                        openings.remove(&key);
                    }
                    (opened_at, fee)
                }
                // A lot saved through `PositionRepository::save_lot` has no opening fill;
                // its holding period is all that is known.
                None => (
                    fill.timestamp - chrono::Duration::days(m.holding_period_days),
                    Decimal::ZERO,
                ),
            };
            newly_closed.push(ClosedLotEntry {
                instrument: fill.instrument.clone(),
                side: closed_side,
                lot_id: key.1,
                matched_quantity: m.matched_quantity,
                entry_price: m.entry_price,
                exit_price: m.exit_price,
                fees: Money::new(
                    entry_fee + fill_fees.take(quantity),
                    m.realized_pnl.currency(),
                ),
                realized_pnl: m.realized_pnl,
                holding_period_days: m.holding_period_days,
                is_long_term: m.is_long_term,
                matched_at: fill.timestamp,
                opened_at,
            });
        }
        let remainder = fill.quantity.value() - matched_total;
        if remainder > Decimal::ZERO
            && let Ok(remaining) = tantra_core::Quantity::try_new(remainder)
        {
            let lot = TaxLot {
                lot_id: format!("{}-lot", fill.fill_id).into(),
                account_id: account_id.clone(),
                instrument: fill.instrument.clone(),
                side: opened_side,
                entry_price: fill.price,
                quantity: remaining,
                cost_basis: Money::notional(
                    fill.price,
                    remaining,
                    fill.instrument.exchange().currency(),
                ),
                remaining_quantity: remaining,
                entry_date: fill.timestamp.date_naive(),
                created_at: fill.timestamp,
            };
            let _ = positions.save_lot(&account_id, &lot);
            openings.insert(
                (account_id.clone(), lot.lot_id.to_string()),
                LotOpening {
                    opened_at: fill.timestamp,
                    fees: FeePool::new(remainder, fill_fees.take(remainder)),
                },
            );
        }
        drop(openings);
        if !newly_closed.is_empty() {
            self.closed_lots
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .entry(account_id.clone())
                .or_default()
                .extend(newly_closed.iter().cloned());
        }
        drop(positions);
        // Cash follows the fill's notional: a buy debits, a sell credits. The ledger row
        // carries the authoritative account cash; a missing account is left alone.
        let notional = fill.price.value() * fill.quantity.value();
        let delta = match fill.side {
            OrderSide::Buy => -notional,
            OrderSide::Sell => notional,
        };
        let accounts = self.accounts.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(account) = accounts.get_account(&account_id).ok().flatten() {
            let updated = AccountRecord {
                cash: Money::new(account.cash.amount() + delta, account.cash.currency()),
                updated_at: fill.timestamp,
                ..account
            };
            let _ = accounts.save_account(&updated);
        }
        drop(accounts);
        if let Some(sink) = &self.closed_lot_sink
            && !newly_closed.is_empty()
        {
            sink.lots_closed(&account_id, &newly_closed);
        }
        if let Some(sink) = &self.fill_sink {
            sink.fill_recorded(fill);
        }
    }

    /// The account record under `id`, when one has been opened by the order flow.
    pub fn account(&self, id: &AccountId) -> Option<AccountRecord> {
        self.accounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_account(id)
            .ok()
            .flatten()
    }

    /// Every closed (matched-away) lot recorded for `account`, oldest match first.
    pub fn closed_lots(&self, account: &AccountId) -> Vec<ClosedLotEntry> {
        let closed = self
            .closed_lots
            .lock()
            .unwrap_or_else(PoisonError::into_inner);
        closed.get(account).cloned().unwrap_or_default()
    }

    /// The open FIFO tax lots of `account`, used to answer `closed_lots`-style queries that
    /// need remaining lots (e.g. statement tools).
    pub fn open_lots(&self, account: &AccountId) -> Vec<TaxLot> {
        let positions = self
            .positions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_positions(account)
            .unwrap_or_default();
        let mut lots: Vec<TaxLot> = positions.into_iter().flat_map(|p| p.lots).collect();
        lots.sort_by_key(|l| l.entry_date);
        lots
    }

    /// Advances a recorded order row's fill state: `filled_quantity`, `avg_fill_price`, and
    /// `status` become the fill's values (kept in lockstep with the REST `OrderLedger` row, so
    /// the chat `orders` tool sees the same fills `GET /orders` does). No-op for an unknown id.
    pub fn update_order_fill(
        &self,
        // The REST ledger key; mapped to a name-based UUID (NAMESPACE_URL), matching the
        // `OrderRequest` id the exec path derives from the same key.
        client_order_id: &str,
        filled_quantity: tantra_core::Quantity,
        avg_fill_price: tantra_core::Price,
        status: tantra_core::OrderStatus,
        updated_at: DateTime<Utc>,
    ) {
        let id = ClientOrderId::new(tantra_core::uuid::Uuid::new_v5(
            &tantra_core::uuid::Uuid::NAMESPACE_URL,
            client_order_id.as_bytes(),
        ));
        let orders = self.orders.lock().unwrap_or_else(PoisonError::into_inner);
        if let Ok(Some(mut record)) = orders.get_order(&id) {
            record.filled_quantity = filled_quantity;
            record.avg_fill_price = Some(avg_fill_price);
            record.status = status;
            record.updated_at = updated_at;
            let _ = orders.save_order(&record);
        }
    }
}

// ——————————————————————————————————————————————————————————————————————————
// Trait objects: the same `Arc<SharedLedger>` coerces to each of the four
// read ports `LedgerPortfolioReader::new` needs. The `&mut self` receivers are
// part of the trait contract; the bodies lock internally and ignore the
// mutability, so every trait call is thread-safe on a shared handle.
// ——————————————————————————————————————————————————————————————————————————

impl AccountRepository for SharedLedger {
    fn get_account(&self, id: &AccountId) -> Result<Option<AccountRecord>, DomainError> {
        self.accounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_account(id)
    }

    fn save_account(&self, account: &AccountRecord) -> Result<(), DomainError> {
        self.accounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .save_account(account)
    }

    fn account_version(&self, id: &AccountId) -> Result<RecordVersion, DomainError> {
        self.accounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .account_version(id)
    }

    fn save_account_expecting(
        &self,
        account: &AccountRecord,
        expected_version: RecordVersion,
    ) -> Result<RecordVersion, DomainError> {
        self.accounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .save_account_expecting(account, expected_version)
    }

    fn list_accounts(&self) -> Result<Vec<AccountRecord>, DomainError> {
        self.accounts
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .list_accounts()
    }
}

impl PositionRepository for SharedLedger {
    fn get_positions(&self, account_id: &AccountId) -> Result<Vec<PositionRecord>, DomainError> {
        self.positions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_positions(account_id)
    }

    fn save_lot(&self, account_id: &AccountId, lot: &TaxLot) -> Result<(), DomainError> {
        self.positions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .save_lot(account_id, lot)
    }

    fn match_lots(&self, fill: &FillReport) -> Result<Vec<MatchedLot>, DomainError> {
        self.positions
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .match_lots(fill)
    }
}

impl OrderRepository for SharedLedger {
    fn get_order(&self, id: &ClientOrderId) -> Result<Option<OrderRecord>, DomainError> {
        self.orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_order(id)
    }

    fn save_order(&self, record: &OrderRecord) -> Result<(), DomainError> {
        self.orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .save_order(record)
    }

    fn order_version(&self, id: &ClientOrderId) -> Result<RecordVersion, DomainError> {
        self.orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .order_version(id)
    }

    fn save_order_expecting(
        &self,
        record: &OrderRecord,
        expected_version: RecordVersion,
    ) -> Result<RecordVersion, DomainError> {
        self.orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .save_order_expecting(record, expected_version)
    }

    fn list_active_orders(&self, algo_id: &AlgoId) -> Result<Vec<OrderRecord>, DomainError> {
        self.orders
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .list_active_orders(algo_id)
    }
}

impl LedgerRepository for SharedLedger {
    fn post_entry(
        &self,
        account: &AccountId,
        tx: &Transaction,
    ) -> Result<TransactionId, DomainError> {
        self.ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .post_entry(account, tx)
    }

    fn get_balance(&self, account: &AccountId, code: &AccountCode) -> Result<Money, DomainError> {
        self.ledger
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get_balance(account, code)
    }
}
