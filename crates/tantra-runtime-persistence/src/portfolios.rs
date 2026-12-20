//! Per-caller portfolio document behind an async port, with a normalized SQL backend.
//!
//! A portfolio is the money a caller holds: accounts with cash, mode/source, margins and the raw
//! positions they carry, plus their trade history (ADR 0032 §5; plan 0014 A2, gap 0040).
//! [`PortfolioRepository`] is the port; [`SqlxPortfolioStore`] stores it in normalized tables
//! (`portfolios`, `portfolio_accounts`, `portfolio_tax_lots`, `portfolio_trades`) keyed by
//! `(caller_id, portfolio_id)`. Decimals are stored as exact TEXT so value and scale round-trip.
//!
//! The store never reads a clock: the write time `at` is injected by the caller.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use serde::de::DeserializeOwned;
use serde::{Deserialize, Serialize};
use tantra_core::{
    Currency, FillReport as Trade, InstrumentId, Money, OrderSide, OrderStatus, OrderType,
    PortfolioGreeks, PortfolioMode, PortfolioPosition as Position, PortfolioSource, Price,
    Quantity,
};
use tantra_ledger::portfolio::Product;

use crate::{Database, with_executor};

/// Most accounts one portfolio may hold.
pub const MAX_ACCOUNTS: usize = 100;

/// Most positions one account may hold.
pub const MAX_POSITIONS_PER_ACCOUNT: usize = 5_000;

/// Most trade-history records one portfolio may hold.
pub const MAX_TRADES: usize = 100_000;

/// Most cash-ledger entries one portfolio may hold.
pub const MAX_CASH_ENTRIES: usize = 100_000;

/// Most manual order records one portfolio may hold.
pub const MAX_ORDERS: usize = 10_000;

/// Longest portfolio display name, in characters.
pub const MAX_NAME_LEN: usize = 128;

/// Longest cash-entry / order record id, in bytes.
pub const MAX_RECORD_ID_LEN: usize = 64;

/// The portfolio id every caller's single portfolio uses until multiple portfolios arrive.
pub const DEFAULT_PORTFOLIO_ID: &str = "default";

/// Most portfolios one user may own.
pub const MAX_PORTFOLIOS_PER_USER: usize = 50;

/// Why a portfolio operation failed.
#[derive(Debug, thiserror::Error)]
pub enum PortfolioError {
    /// The user id is empty, too long, or has characters outside `[A-Za-z0-9_-]`.
    #[error("invalid user id")]
    InvalidUserId,
    /// The portfolio id is empty, too long, or has characters outside `[A-Za-z0-9_-]`.
    #[error("invalid portfolio id")]
    InvalidPortfolioId,
    /// No such portfolio is stored.
    #[error("portfolio not found")]
    NotFound,
    /// The caller's expected revision is not the stored one.
    #[error("revision conflict: expected {expected}, current {current}")]
    RevisionConflict {
        /// Revision the caller sent.
        expected: u64,
        /// Revision currently stored.
        current: u64,
    },
    /// A record in the document is malformed (empty or over-long id, non-positive amount).
    #[error("invalid portfolio: {what}")]
    Invalid {
        /// What is wrong.
        what: String,
    },
    /// The portfolio exceeds a size or count limit; `what` names the limit.
    #[error("portfolio too large: {what}")]
    TooLarge {
        /// Which limit was exceeded.
        what: String,
    },
    /// Reading or writing the portfolio file failed.
    #[error("portfolio io: {0}")]
    Io(#[from] std::io::Error),
    /// A portfolio could not be serialized.
    #[error("portfolio json: {0}")]
    Json(#[from] serde_json::Error),
    /// The database failed.
    #[error("portfolio database: {0}")]
    Database(#[from] sqlx::Error),
    /// A stored value could not be parsed back (bad decimal, enum, instrument or JSON).
    #[error("stored portfolio is corrupt: {0}")]
    Corrupt(String),
}

/// Result alias for portfolio operations.
pub type Result<T> = std::result::Result<T, PortfolioError>;

/// A position as the ledger holds it: the [`Position`] plus the product it is under.
///
/// The product decides whether valuation reports it as an open position or a delivery
/// [`tantra_core::PortfolioHolding`] (ADR 0032 §2); the pair is the valuation engine's
/// held position in its serializable form.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PortfolioHeldPosition {
    /// The position (quantity, average price, direction, realized PnL).
    pub position: Position,
    /// The product the position is held under.
    pub product: Product,
    /// Sub-basket / logical group (from QuantDinger design: e.g. "Core", "Hedge").
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_name: Option<String>,
    /// Categorization tags (from QuantDinger design).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Associated strategy tag (from OpenAlgo design).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_id: Option<String>,
}

/// One account as the ledger holds it: cash, mode/source and the raw positions it carries.
///
/// The serializable input to valuation; [`tantra_core::PortfolioAccount`] is the valued
/// report it projects into (ADR 0032 §2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct PortfolioAccountRecord {
    /// Stable account id within the portfolio.
    pub id: String,
    /// Display name.
    pub name: String,
    /// Live or sandbox money (ADR 0032 §4).
    pub mode: PortfolioMode,
    /// Where the positions and funds come from (ADR 0032 §6).
    pub source: PortfolioSource,
    /// The broker this account is synced from, when `source` is
    /// [`PortfolioSource::Broker`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker: Option<String>,
    /// The settlement currency of the account's amounts.
    pub currency: Currency,
    /// Free cash.
    pub cash: Money,
    /// Account leverage, `1` when unlevered.
    pub leverage: Decimal,
    /// Margin currently committed.
    pub margin_used: Money,
    /// Margin still available to trade.
    pub margin_available: Money,
    /// The positions the account holds.
    pub positions: Vec<PortfolioHeldPosition>,
    /// Net aggregate option Greeks across positions, when options are present (OpenAlgo design).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub greeks: Option<PortfolioGreeks>,
}

/// A target allocation weight for one instrument.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct TargetWeight {
    /// The instrument the weight applies to.
    pub instrument: InstrumentId,
    /// Target weight in percent of portfolio value.
    pub weight_pct: Decimal,
}

/// Descriptive metadata of a portfolio (name, workspace, benchmark, targets).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PortfolioDocumentMeta {
    /// Display name.
    pub name: String,
    /// Workspace the portfolio belongs to.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Free-text description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Free-form portfolio kind (e.g. "paper", "live").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Benchmark symbol or index name.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benchmark: Option<String>,
    /// Risk profile this portfolio is governed by.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub risk_profile_id: Option<String>,
    /// Capital the portfolio started with.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub starting_capital: Option<Decimal>,
    /// Whether fractional units may be held.
    pub fractional_units: bool,
    /// Target allocation weights.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub target_weights: Vec<TargetWeight>,
}

/// The kind of a cash-ledger entry.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum CashEntryKind {
    /// Cash put into the portfolio.
    Deposit,
    /// Cash taken out of the portfolio.
    Withdrawal,
    /// Dividend received.
    Dividend,
}

/// One cash-ledger entry (deposit, withdrawal or dividend).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CashLedgerEntry {
    /// Stable entry id within the portfolio.
    pub id: String,
    /// Date of the entry.
    pub date: chrono::NaiveDate,
    /// What kind of entry this is.
    pub kind: CashEntryKind,
    /// The instrument a dividend relates to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<InstrumentId>,
    /// Positive amount, in the portfolio's base currency.
    pub amount: Decimal,
    /// Free-text note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// One manually recorded order in the portfolio's blotter.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct ManualOrderRecord {
    /// Stable order id within the portfolio.
    pub id: String,
    /// The instrument ordered.
    pub instrument: InstrumentId,
    /// Buy or sell.
    pub side: OrderSide,
    /// Market, limit, stop-loss or stop-limit.
    pub order_type: OrderType,
    /// Ordered quantity.
    pub quantity: Quantity,
    /// Current order status.
    pub status: OrderStatus,
    /// Date the order was created.
    pub created_on: chrono::NaiveDate,
    /// Date the order was filled.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled_on: Option<chrono::NaiveDate>,
    /// Price the order was filled at.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled_price: Option<Price>,
}

/// The durable per-user portfolio: the state valuation runs over (ADR 0032 §5).
///
/// It is not a valued snapshot: no marks and no `as_of` live here, so a mark refresh revalues
/// without rewriting the document.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(default)]
pub struct PortfolioDocument {
    /// Monotonic revision, bumped by every successful write.
    pub revision: u64,
    /// The currency portfolio totals are reported in.
    pub base_currency: Currency,
    /// The accounts, in the order they were stored (valuation sorts them by id).
    pub accounts: Vec<PortfolioAccountRecord>,
    /// The user's trade history.
    pub trades: Vec<Trade>,
    /// Descriptive metadata.
    pub meta: PortfolioDocumentMeta,
    /// Deposits, withdrawals and dividends.
    pub cash_ledger: Vec<CashLedgerEntry>,
    /// Manually recorded orders.
    pub orders: Vec<ManualOrderRecord>,
}

impl Default for PortfolioDocument {
    /// An empty portfolio: revision 0, INR base currency, no accounts and no trades.
    fn default() -> Self {
        Self {
            revision: 0,
            base_currency: Currency::Inr,
            accounts: Vec::new(),
            trades: Vec::new(),
            meta: PortfolioDocumentMeta::default(),
            cash_ledger: Vec::new(),
            orders: Vec::new(),
        }
    }
}

/// Whether `id` is a safe user id: `[A-Za-z0-9_-]`, 1..=64 bytes.
pub fn is_valid_user_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
}

/// Whether `id` is a safe portfolio id (same rule as [`is_valid_user_id`]).
pub fn is_valid_portfolio_id(id: &str) -> bool {
    is_valid_user_id(id)
}

/// Summary of one stored portfolio, as listed by [`PortfolioRepository::list`].
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct PortfolioMeta {
    /// The portfolio id.
    pub portfolio_id: String,
    /// Stored revision.
    pub revision: u64,
    /// Base currency of the portfolio.
    pub base_currency: Currency,
    /// Display name from the document metadata.
    pub name: String,
    /// Workspace from the document metadata.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
}

/// Check the count limits ([`MAX_ACCOUNTS`], [`MAX_POSITIONS_PER_ACCOUNT`], [`MAX_TRADES`], …)
/// (`TooLarge`) and the record rules for cash entries and orders (`Invalid`).
pub fn check_counts(document: &PortfolioDocument) -> Result<()> {
    let too_large = |what: String| Err(PortfolioError::TooLarge { what });
    if document.accounts.len() > MAX_ACCOUNTS {
        return too_large(format!("more than {MAX_ACCOUNTS} accounts"));
    }
    if document
        .accounts
        .iter()
        .any(|a| a.positions.len() > MAX_POSITIONS_PER_ACCOUNT)
    {
        return too_large(format!(
            "more than {MAX_POSITIONS_PER_ACCOUNT} positions in an account"
        ));
    }
    if document.trades.len() > MAX_TRADES {
        return too_large(format!("more than {MAX_TRADES} trades"));
    }
    if document.cash_ledger.len() > MAX_CASH_ENTRIES {
        return too_large(format!("more than {MAX_CASH_ENTRIES} cash entries"));
    }
    if document.orders.len() > MAX_ORDERS {
        return too_large(format!("more than {MAX_ORDERS} orders"));
    }
    if document.meta.target_weights.len() > MAX_POSITIONS_PER_ACCOUNT {
        return too_large(format!(
            "more than {MAX_POSITIONS_PER_ACCOUNT} target weights"
        ));
    }
    if document.meta.name.chars().count() > MAX_NAME_LEN {
        return too_large(format!("name longer than {MAX_NAME_LEN} characters"));
    }
    let bad_id = |id: &str| id.is_empty() || id.len() > MAX_RECORD_ID_LEN;
    if document.cash_ledger.iter().any(|e| bad_id(&e.id))
        || document.orders.iter().any(|o| bad_id(&o.id))
    {
        return Err(PortfolioError::Invalid {
            what: format!("cash entry or order id empty or longer than {MAX_RECORD_ID_LEN} bytes"),
        });
    }
    if document
        .cash_ledger
        .iter()
        .any(|e| e.amount <= Decimal::ZERO)
    {
        return Err(PortfolioError::Invalid {
            what: "cash entry amount must be positive".to_owned(),
        });
    }
    Ok(())
}

/// Async port for the per-caller named portfolio documents.
#[async_trait::async_trait]
pub trait PortfolioRepository: Send + Sync {
    /// The caller's portfolio, or a default one (revision 0) when none is stored.
    async fn get(&self, user_id: &str, portfolio_id: &str) -> Result<PortfolioDocument>;

    /// Replace the portfolio if `expected_revision` is the stored revision. The stored
    /// document gets `expected_revision + 1`, whatever revision `document` carries. If
    /// `document` equals the stored one apart from the revision, nothing is written and the
    /// stored document (same revision) is returned. `at` is the caller-injected write time.
    /// Creating a portfolio beyond [`MAX_PORTFOLIOS_PER_USER`] is `TooLarge`.
    async fn put(
        &self,
        user_id: &str,
        portfolio_id: &str,
        expected_revision: u64,
        document: PortfolioDocument,
        at: DateTime<Utc>,
    ) -> Result<PortfolioDocument>;

    /// The user's stored portfolios, sorted by portfolio id.
    async fn list(&self, user_id: &str) -> Result<Vec<PortfolioMeta>>;

    /// Delete a stored portfolio if `expected_revision` is its revision; `NotFound` if none.
    async fn delete(&self, user_id: &str, portfolio_id: &str, expected_revision: u64)
    -> Result<()>;
}

// ---- row shapes -------------------------------------------------------------------------

/// `ordinal, account_id, name, mode, source, broker, currency, cash, cash_currency, leverage,
/// margin_used, margin_used_currency, margin_available, margin_available_currency, greeks`.
type AccountRow = (
    i64,
    String,
    String,
    String,
    String,
    Option<String>,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
);

/// `account_ordinal, ordinal, instrument, side, quantity, avg_price, unrealized_pnl,
/// unrealized_currency, realized_pnl, realized_currency, product, group_name, tags, strategy_id`.
type LotRow = (
    i64,
    i64,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    String,
    Option<String>,
    String,
    Option<String>,
);

/// A stored document as plain column values, before parsing.
struct RawDoc {
    revision: i64,
    base_currency: String,
    accounts: Vec<AccountRow>,
    lots: Vec<LotRow>,
    trades: Vec<String>,
    meta: String,
    cash_ledger: Vec<String>,
    orders: Vec<String>,
}

/// A document flattened into rows, before binding.
struct Flat {
    base_currency: String,
    accounts: Vec<AccountRow>,
    lots: Vec<LotRow>,
    trades: Vec<String>,
    meta: String,
    cash_ledger: Vec<String>,
    orders: Vec<String>,
}

/// Load the raw rows for `(caller, portfolio)` through `tx`; `None` when there is no parent row.
macro_rules! load_raw {
    ($tx:ident, $caller:expr, $pid:expr) => {{
        async {
            let head: Option<(i64, String, String)> = sqlx::query_as(
                "SELECT revision, base_currency, meta FROM portfolios \
                 WHERE caller_id = $1 AND portfolio_id = $2",
            )
            .bind($caller)
            .bind($pid)
            .fetch_optional(&mut *$tx)
            .await?;
            let Some((revision, base_currency, meta)) = head else {
                return Ok::<Option<RawDoc>, sqlx::Error>(None);
            };
            let accounts: Vec<AccountRow> = sqlx::query_as(
                "SELECT ordinal, account_id, name, mode, source, broker, currency, cash, \
                 cash_currency, leverage, margin_used, margin_used_currency, margin_available, \
                 margin_available_currency, greeks FROM portfolio_accounts \
                 WHERE caller_id = $1 AND portfolio_id = $2 ORDER BY ordinal",
            )
            .bind($caller)
            .bind($pid)
            .fetch_all(&mut *$tx)
            .await?;
            let lots: Vec<LotRow> = sqlx::query_as(
                "SELECT account_ordinal, ordinal, instrument, side, quantity, avg_price, \
                 unrealized_pnl, unrealized_currency, realized_pnl, realized_currency, product, \
                 group_name, tags, strategy_id FROM portfolio_tax_lots \
                 WHERE caller_id = $1 AND portfolio_id = $2 ORDER BY account_ordinal, ordinal",
            )
            .bind($caller)
            .bind($pid)
            .fetch_all(&mut *$tx)
            .await?;
            let trades: Vec<(String,)> = sqlx::query_as(
                "SELECT fill FROM portfolio_trades \
                 WHERE caller_id = $1 AND portfolio_id = $2 ORDER BY ordinal",
            )
            .bind($caller)
            .bind($pid)
            .fetch_all(&mut *$tx)
            .await?;
            let cash_ledger: Vec<(String,)> = sqlx::query_as(
                "SELECT entry FROM portfolio_cash_ledger \
                 WHERE caller_id = $1 AND portfolio_id = $2 ORDER BY ordinal",
            )
            .bind($caller)
            .bind($pid)
            .fetch_all(&mut *$tx)
            .await?;
            let orders: Vec<(String,)> = sqlx::query_as(
                "SELECT order_record FROM portfolio_orders \
                 WHERE caller_id = $1 AND portfolio_id = $2 ORDER BY ordinal",
            )
            .bind($caller)
            .bind($pid)
            .fetch_all(&mut *$tx)
            .await?;
            Ok(Some(RawDoc {
                revision,
                base_currency,
                meta,
                cash_ledger: cash_ledger.into_iter().map(|(f,)| f).collect(),
                orders: orders.into_iter().map(|(f,)| f).collect(),
                accounts,
                lots,
                trades: trades.into_iter().map(|(f,)| f).collect(),
            }))
        }
        .await
    }};
}

// ---- conversions ------------------------------------------------------------------------

fn corrupt(what: &str, detail: impl std::fmt::Display) -> PortfolioError {
    PortfolioError::Corrupt(format!("{what}: {detail}"))
}

fn enum_to_string<T: Serialize>(value: &T) -> Result<String> {
    match serde_json::to_value(value)? {
        serde_json::Value::String(s) => Ok(s),
        other => Err(corrupt("enum did not serialize to a string", other)),
    }
}

fn enum_from_string<T: DeserializeOwned>(what: &str, s: &str) -> Result<T> {
    serde_json::from_value(serde_json::Value::String(s.to_owned())).map_err(|e| corrupt(what, e))
}

fn dec_from(what: &str, s: &str) -> Result<Decimal> {
    s.parse::<Decimal>()
        .map_err(|e| corrupt(&format!("{what} `{s}`"), e))
}

fn money_from(what: &str, amount: &str, currency: &str) -> Result<Money> {
    Ok(Money::new(
        dec_from(what, amount)?,
        enum_from_string("currency", currency)?,
    ))
}

fn ordinal(i: usize) -> Result<i64> {
    i64::try_from(i).map_err(|e| corrupt("ordinal", e))
}

fn flatten(document: &PortfolioDocument) -> Result<Flat> {
    let mut accounts = Vec::with_capacity(document.accounts.len());
    let mut lots = Vec::new();
    for (ai, a) in document.accounts.iter().enumerate() {
        let a_ord = ordinal(ai)?;
        let greeks = a.greeks.as_ref().map(serde_json::to_string).transpose()?;
        accounts.push((
            a_ord,
            a.id.clone(),
            a.name.clone(),
            enum_to_string(&a.mode)?,
            enum_to_string(&a.source)?,
            a.broker.clone(),
            enum_to_string(&a.currency)?,
            a.cash.amount().to_string(),
            enum_to_string(&a.cash.currency())?,
            a.leverage.to_string(),
            a.margin_used.amount().to_string(),
            enum_to_string(&a.margin_used.currency())?,
            a.margin_available.amount().to_string(),
            enum_to_string(&a.margin_available.currency())?,
            greeks,
        ));
        for (li, h) in a.positions.iter().enumerate() {
            let p = &h.position;
            lots.push((
                a_ord,
                ordinal(li)?,
                p.instrument.to_string(),
                enum_to_string(&p.side)?,
                p.quantity.value().to_string(),
                p.avg_price.value().to_string(),
                p.unrealized_pnl.amount().to_string(),
                enum_to_string(&p.unrealized_pnl.currency())?,
                p.realized_pnl.amount().to_string(),
                enum_to_string(&p.realized_pnl.currency())?,
                enum_to_string(&h.product)?,
                h.group_name.clone(),
                serde_json::to_string(&h.tags)?,
                h.strategy_id.clone(),
            ));
        }
    }
    let trades = document
        .trades
        .iter()
        .map(serde_json::to_string)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let cash_ledger = document
        .cash_ledger
        .iter()
        .map(serde_json::to_string)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    let orders = document
        .orders
        .iter()
        .map(serde_json::to_string)
        .collect::<std::result::Result<Vec<_>, _>>()?;
    Ok(Flat {
        meta: serde_json::to_string(&document.meta)?,
        cash_ledger,
        orders,
        base_currency: enum_to_string(&document.base_currency)?,
        accounts,
        lots,
        trades,
    })
}

fn assemble(raw: RawDoc) -> Result<PortfolioDocument> {
    let revision = u64::try_from(raw.revision).map_err(|e| corrupt("revision", e))?;
    let mut accounts: Vec<(i64, PortfolioAccountRecord)> = Vec::with_capacity(raw.accounts.len());
    for r in raw.accounts {
        let greeks_json = r.14;
        let greeks = greeks_json
            .as_deref()
            .map(serde_json::from_str::<PortfolioGreeks>)
            .transpose()
            .map_err(|e| corrupt("greeks", e))?;
        accounts.push((
            r.0,
            PortfolioAccountRecord {
                id: r.1,
                name: r.2,
                mode: enum_from_string("mode", &r.3)?,
                source: enum_from_string("source", &r.4)?,
                broker: r.5,
                currency: enum_from_string("currency", &r.6)?,
                cash: money_from("cash", &r.7, &r.8)?,
                leverage: dec_from("leverage", &r.9)?,
                margin_used: money_from("margin_used", &r.10, &r.11)?,
                margin_available: money_from("margin_available", &r.12, &r.13)?,
                positions: Vec::new(),
                greeks,
            },
        ));
    }
    // Rows arrive ordered by (account_ordinal, ordinal); route each to its account.
    for l in raw.lots {
        let instrument = crate::parse_instrument(&l.2)
            .ok_or_else(|| corrupt("instrument", format!("`{}`", l.2)))?;
        let position = Position {
            instrument,
            side: enum_from_string("side", &l.3)?,
            quantity: Quantity::try_new(dec_from("quantity", &l.4)?)
                .map_err(|e| corrupt("quantity", e))?,
            avg_price: Price::try_new(dec_from("avg_price", &l.5)?)
                .map_err(|e| corrupt("avg_price", e))?,
            unrealized_pnl: money_from("unrealized_pnl", &l.6, &l.7)?,
            realized_pnl: money_from("realized_pnl", &l.8, &l.9)?,
        };
        let tags: Vec<String> = serde_json::from_str(&l.12).map_err(|e| corrupt("tags", e))?;
        let held = PortfolioHeldPosition {
            position,
            product: enum_from_string("product", &l.10)?,
            group_name: l.11,
            tags,
            strategy_id: l.13,
        };
        let account = accounts
            .iter_mut()
            .find(|(ord, _)| *ord == l.0)
            .ok_or_else(|| corrupt("tax lot", format!("no account at ordinal {}", l.0)))?;
        account.1.positions.push(held);
    }
    let trades = raw
        .trades
        .iter()
        .map(|t| serde_json::from_str::<Trade>(t).map_err(|e| corrupt("trade", e)))
        .collect::<Result<Vec<_>>>()?;
    let meta =
        serde_json::from_str::<PortfolioDocumentMeta>(&raw.meta).map_err(|e| corrupt("meta", e))?;
    let cash_ledger = raw
        .cash_ledger
        .iter()
        .map(|t| serde_json::from_str::<CashLedgerEntry>(t).map_err(|e| corrupt("cash entry", e)))
        .collect::<Result<Vec<_>>>()?;
    let orders = raw
        .orders
        .iter()
        .map(|t| serde_json::from_str::<ManualOrderRecord>(t).map_err(|e| corrupt("order", e)))
        .collect::<Result<Vec<_>>>()?;
    Ok(PortfolioDocument {
        revision,
        base_currency: enum_from_string("base_currency", &raw.base_currency)?,
        accounts: accounts.into_iter().map(|(_, a)| a).collect(),
        trades,
        meta,
        cash_ledger,
        orders,
    })
}

// ---- the SQL backend --------------------------------------------------------------------

fn check_ids(user_id: &str, portfolio_id: &str) -> Result<()> {
    if !is_valid_user_id(user_id) {
        return Err(PortfolioError::InvalidUserId);
    }
    if !is_valid_portfolio_id(portfolio_id) {
        return Err(PortfolioError::InvalidPortfolioId);
    }
    Ok(())
}

/// SQL-backed [`PortfolioRepository`] (PostgreSQL or SQLite) over normalized tables.
#[derive(Debug, Clone)]
pub struct SqlxPortfolioStore {
    db: Database,
}

impl SqlxPortfolioStore {
    /// A store over `db`; the `portfolios` migration must have been applied.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }
}

#[async_trait::async_trait]
impl PortfolioRepository for SqlxPortfolioStore {
    async fn get(&self, user_id: &str, portfolio_id: &str) -> Result<PortfolioDocument> {
        check_ids(user_id, portfolio_id)?;
        let pid = portfolio_id;
        let raw = with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            let raw = load_raw!(tx, user_id, pid)?;
            tx.rollback().await?;
            Ok::<Option<RawDoc>, PortfolioError>(raw)
        })?;
        raw.map(assemble).transpose().map(Option::unwrap_or_default)
    }

    async fn put(
        &self,
        user_id: &str,
        portfolio_id: &str,
        expected_revision: u64,
        mut document: PortfolioDocument,
        at: DateTime<Utc>,
    ) -> Result<PortfolioDocument> {
        check_ids(user_id, portfolio_id)?;
        let pid = portfolio_id;
        with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            // Take the write lock (SQLite RESERVED / Postgres row lock) before reading.
            sqlx::query(
                "UPDATE portfolios SET revision = revision \
                 WHERE caller_id = $1 AND portfolio_id = $2",
            )
            .bind(user_id)
            .bind(pid)
            .execute(&mut *tx)
            .await?;
            let raw = load_raw!(tx, user_id, pid)?;
            let exists = raw.is_some();
            let stored = match raw {
                Some(raw) => assemble(raw)?,
                None => PortfolioDocument::default(),
            };
            let current = stored.revision;
            if current != expected_revision {
                return Err(PortfolioError::RevisionConflict {
                    expected: expected_revision,
                    current,
                });
            }
            // Saving what is already stored (a debounced client re-sending) writes nothing.
            document.revision = current;
            if document == stored {
                tx.rollback().await?;
                return Ok(stored);
            }
            check_counts(&document)?;
            if !exists {
                // READ COMMITTED lets two concurrent creators both pass the COUNT below, so
                // serialize creators per caller with a transaction-scoped advisory lock
                // (gap 0043 item 3). SQLite serializes writers already.
                if matches!(&self.db, Database::Postgres(_)) {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1))")
                        .bind(format!("portfolios:{user_id}"))
                        .execute(&mut *tx)
                        .await?;
                }
                let (count,): (i64,) =
                    sqlx::query_as("SELECT COUNT(*) FROM portfolios WHERE caller_id = $1")
                        .bind(user_id)
                        .fetch_one(&mut *tx)
                        .await?;
                if usize::try_from(count).unwrap_or(usize::MAX) >= MAX_PORTFOLIOS_PER_USER {
                    return Err(PortfolioError::TooLarge {
                        what: format!("more than {MAX_PORTFOLIOS_PER_USER} portfolios"),
                    });
                }
            }
            let next = current
                .checked_add(1)
                .ok_or_else(|| corrupt("revision", "overflow"))?;
            let next_db = i64::try_from(next).map_err(|e| corrupt("revision", e))?;
            document.revision = next;
            let flat = flatten(&document)?;

            let parent_sql = if exists {
                "UPDATE portfolios SET revision = $3, base_currency = $4, updated_at = $5, \
                 meta = $6 WHERE caller_id = $1 AND portfolio_id = $2"
            } else {
                "INSERT INTO portfolios \
                 (caller_id, portfolio_id, revision, base_currency, updated_at, meta) \
                 VALUES ($1, $2, $3, $4, $5, $6)"
            };
            let parent = sqlx::query(parent_sql)
                .bind(user_id)
                .bind(pid)
                .bind(next_db)
                .bind(&flat.base_currency)
                .bind(at)
                .bind(&flat.meta)
                .execute(&mut *tx)
                .await;
            match parent {
                Ok(_) => {}
                // A concurrent creator won the first insert: report it as a stale revision.
                Err(sqlx::Error::Database(d)) if !exists && d.is_unique_violation() => {
                    return Err(PortfolioError::RevisionConflict {
                        expected: expected_revision,
                        current: expected_revision.saturating_add(1),
                    });
                }
                Err(e) => return Err(e.into()),
            }

            for table in [
                "portfolio_tax_lots",
                "portfolio_accounts",
                "portfolio_trades",
                "portfolio_cash_ledger",
                "portfolio_orders",
            ] {
                // Constant table names only; the key values are bound.
                sqlx::query(&format!(
                    "DELETE FROM {table} WHERE caller_id = $1 AND portfolio_id = $2"
                ))
                .bind(user_id)
                .bind(pid)
                .execute(&mut *tx)
                .await?;
            }
            for r in &flat.accounts {
                sqlx::query(
                    "INSERT INTO portfolio_accounts (caller_id, portfolio_id, ordinal, \
                     account_id, name, mode, source, broker, currency, cash, cash_currency, \
                     leverage, margin_used, margin_used_currency, margin_available, \
                     margin_available_currency, greeks) VALUES \
                     ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17)",
                )
                .bind(user_id)
                .bind(pid)
                .bind(r.0)
                .bind(&r.1)
                .bind(&r.2)
                .bind(&r.3)
                .bind(&r.4)
                .bind(&r.5)
                .bind(&r.6)
                .bind(&r.7)
                .bind(&r.8)
                .bind(&r.9)
                .bind(&r.10)
                .bind(&r.11)
                .bind(&r.12)
                .bind(&r.13)
                .bind(&r.14)
                .execute(&mut *tx)
                .await?;
            }
            for l in &flat.lots {
                sqlx::query(
                    "INSERT INTO portfolio_tax_lots (caller_id, portfolio_id, account_ordinal, \
                     ordinal, instrument, side, quantity, avg_price, unrealized_pnl, \
                     unrealized_currency, realized_pnl, realized_currency, product, group_name, \
                     tags, strategy_id) VALUES \
                     ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16)",
                )
                .bind(user_id)
                .bind(pid)
                .bind(l.0)
                .bind(l.1)
                .bind(&l.2)
                .bind(&l.3)
                .bind(&l.4)
                .bind(&l.5)
                .bind(&l.6)
                .bind(&l.7)
                .bind(&l.8)
                .bind(&l.9)
                .bind(&l.10)
                .bind(&l.11)
                .bind(&l.12)
                .bind(&l.13)
                .execute(&mut *tx)
                .await?;
            }
            for (i, fill) in flat.trades.iter().enumerate() {
                sqlx::query(
                    "INSERT INTO portfolio_trades (caller_id, portfolio_id, ordinal, fill) \
                     VALUES ($1, $2, $3, $4)",
                )
                .bind(user_id)
                .bind(pid)
                .bind(ordinal(i)?)
                .bind(fill)
                .execute(&mut *tx)
                .await?;
            }
            for (i, entry) in flat.cash_ledger.iter().enumerate() {
                sqlx::query(
                    "INSERT INTO portfolio_cash_ledger (caller_id, portfolio_id, ordinal, entry) \
                     VALUES ($1, $2, $3, $4)",
                )
                .bind(user_id)
                .bind(pid)
                .bind(ordinal(i)?)
                .bind(entry)
                .execute(&mut *tx)
                .await?;
            }
            for (i, record) in flat.orders.iter().enumerate() {
                sqlx::query(
                    "INSERT INTO portfolio_orders (caller_id, portfolio_id, ordinal, order_record) \
                     VALUES ($1, $2, $3, $4)",
                )
                .bind(user_id)
                .bind(pid)
                .bind(ordinal(i)?)
                .bind(record)
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
            Ok(document)
        })
    }

    async fn list(&self, user_id: &str) -> Result<Vec<PortfolioMeta>> {
        if !is_valid_user_id(user_id) {
            return Err(PortfolioError::InvalidUserId);
        }
        let rows: Vec<(String, i64, String, String)> = with_executor!(&self.db, |ex| {
            let rows = sqlx::query_as(
                "SELECT portfolio_id, revision, base_currency, meta FROM portfolios \
                 WHERE caller_id = $1 ORDER BY portfolio_id",
            )
            .bind(user_id)
            .fetch_all(ex)
            .await?;
            Ok::<_, PortfolioError>(rows)
        })?;
        rows.into_iter()
            .map(|(portfolio_id, revision, base, meta)| {
                let meta = serde_json::from_str::<PortfolioDocumentMeta>(&meta)
                    .map_err(|e| corrupt("meta", e))?;
                Ok(PortfolioMeta {
                    name: meta.name,
                    workspace_id: meta.workspace_id,
                    portfolio_id,
                    revision: u64::try_from(revision).map_err(|e| corrupt("revision", e))?,
                    base_currency: enum_from_string("base_currency", &base)?,
                })
            })
            .collect()
    }

    async fn delete(
        &self,
        user_id: &str,
        portfolio_id: &str,
        expected_revision: u64,
    ) -> Result<()> {
        check_ids(user_id, portfolio_id)?;
        let pid = portfolio_id;
        with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            sqlx::query(
                "UPDATE portfolios SET revision = revision \
                 WHERE caller_id = $1 AND portfolio_id = $2",
            )
            .bind(user_id)
            .bind(pid)
            .execute(&mut *tx)
            .await?;
            let head: Option<(i64,)> = sqlx::query_as(
                "SELECT revision FROM portfolios WHERE caller_id = $1 AND portfolio_id = $2",
            )
            .bind(user_id)
            .bind(pid)
            .fetch_optional(&mut *tx)
            .await?;
            let Some((revision,)) = head else {
                return Err(PortfolioError::NotFound);
            };
            let current = u64::try_from(revision).map_err(|e| corrupt("revision", e))?;
            if current != expected_revision {
                return Err(PortfolioError::RevisionConflict {
                    expected: expected_revision,
                    current,
                });
            }
            for table in [
                "portfolio_tax_lots",
                "portfolio_accounts",
                "portfolio_trades",
                "portfolio_cash_ledger",
                "portfolio_orders",
                "portfolios",
            ] {
                // Constant table names only; the key values are bound.
                sqlx::query(&format!(
                    "DELETE FROM {table} WHERE caller_id = $1 AND portfolio_id = $2"
                ))
                .bind(user_id)
                .bind(pid)
                .execute(&mut *tx)
                .await?;
            }
            tx.commit().await?;
            Ok(())
        })
    }
}
