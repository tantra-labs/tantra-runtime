//! Typed wire DTOs for the stored portfolio document (`GET`/`PUT /portfolios/{id}` family)
//! (tantra-runtime gap 0079, plan 0020, wave 2b).
//!
//! The persistence crate owns the real `PortfolioDocument`; it carries no `JsonSchema`, so these
//! mirror DTOs stand in for it in the OpenAPI schema while the handlers keep serializing the
//! real type. A round-trip test in `tantra-runtime-server` pins that they stay wire-identical.
//! Decimals in the stored document serialize as decimal strings.

use chrono::NaiveDate;
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_core::{
    Currency, FillReport, InstrumentId, Money, OrderSide, OrderStatus, OrderType, PortfolioGreeks,
    PortfolioMode, PortfolioPosition, PortfolioSource, Price, Product, Quantity,
};

/// One raw position held in an account, with its product and tags.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioHeldPositionDto {
    /// The position.
    pub position: PortfolioPosition,
    /// Product the position is carried under.
    pub product: Product,
    /// Optional group label.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group_name: Option<String>,
    /// Free-form tags.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub tags: Vec<String>,
    /// Strategy that opened the position, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy_id: Option<String>,
}

/// One stored account: cash, margins and raw positions.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PortfolioAccountRecordDto {
    /// Account id.
    pub id: String,
    /// Display name.
    pub name: String,
    /// Paper or live.
    pub mode: PortfolioMode,
    /// Where the account came from.
    pub source: PortfolioSource,
    /// Broker name, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub broker: Option<String>,
    /// Account currency.
    pub currency: Currency,
    /// Cash balance.
    pub cash: Money,
    /// Leverage multiple (decimal string).
    #[schemars(with = "String")]
    pub leverage: Decimal,
    /// Margin in use.
    pub margin_used: Money,
    /// Margin still available.
    pub margin_available: Money,
    /// Raw positions.
    pub positions: Vec<PortfolioHeldPositionDto>,
    /// Account Greeks, if known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub greeks: Option<PortfolioGreeks>,
}

/// A target weight for one instrument.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct TargetWeightDto {
    /// Instrument.
    pub instrument: InstrumentId,
    /// Target weight in percent (decimal string).
    #[schemars(with = "String")]
    pub weight_pct: Decimal,
}

/// Descriptive metadata of a portfolio.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct PortfolioDocumentMetaDto {
    /// Display name.
    pub name: String,
    /// Owning workspace id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub workspace_id: Option<String>,
    /// Description.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Free-form kind label.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub kind: Option<String>,
    /// Benchmark symbol.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benchmark: Option<String>,
    /// Risk profile id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub risk_profile_id: Option<String>,
    /// Starting capital (decimal string).
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schemars(with = "Option<String>")]
    pub starting_capital: Option<Decimal>,
    /// Whether fractional units are allowed.
    pub fractional_units: bool,
    /// Target weights.
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub target_weights: Vec<TargetWeightDto>,
}

/// Kind of a cash-ledger entry.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum CashEntryKindDto {
    /// Cash in.
    Deposit,
    /// Cash out.
    Withdrawal,
    /// Dividend received.
    Dividend,
}

/// One cash-ledger entry.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct CashLedgerEntryDto {
    /// Entry id.
    pub id: String,
    /// Entry date.
    pub date: NaiveDate,
    /// Entry kind.
    pub kind: CashEntryKindDto,
    /// Instrument a dividend belongs to.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instrument: Option<InstrumentId>,
    /// Positive amount (decimal string).
    #[schemars(with = "String")]
    pub amount: Decimal,
    /// Note.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

/// One manually recorded order.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ManualOrderRecordDto {
    /// Record id.
    pub id: String,
    /// Instrument.
    pub instrument: InstrumentId,
    /// Side.
    pub side: OrderSide,
    /// Order type.
    pub order_type: OrderType,
    /// Quantity.
    pub quantity: Quantity,
    /// Status.
    pub status: OrderStatus,
    /// Creation date.
    pub created_on: NaiveDate,
    /// Fill date.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled_on: Option<NaiveDate>,
    /// Fill price.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filled_price: Option<Price>,
}

/// The stored portfolio document: the body of `PUT /portfolios/{id}` and the data of
/// `GET /portfolios/{id}/document` and `PUT /portfolios/{id}`.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(default)]
pub struct PortfolioDocumentDto {
    /// Revision (0 to create).
    pub revision: u64,
    /// Base currency.
    pub base_currency: Currency,
    /// Accounts.
    pub accounts: Vec<PortfolioAccountRecordDto>,
    /// Trade history.
    pub trades: Vec<FillReport>,
    /// Metadata.
    pub meta: PortfolioDocumentMetaDto,
    /// Cash ledger.
    pub cash_ledger: Vec<CashLedgerEntryDto>,
    /// Manual orders.
    pub orders: Vec<ManualOrderRecordDto>,
}

impl Default for PortfolioDocumentDto {
    fn default() -> Self {
        Self {
            revision: 0,
            base_currency: Currency::Inr,
            accounts: Vec::new(),
            trades: Vec::new(),
            meta: PortfolioDocumentMetaDto::default(),
            cash_ledger: Vec::new(),
            orders: Vec::new(),
        }
    }
}
