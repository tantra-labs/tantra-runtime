//! Typed wire DTOs for the order, approval, price-alert and market-reference operations
//! (tantra-runtime gap 0079, plan 0020, wave 2a).
//!
//! These replace the untyped `AnyValue` OpenAPI schemas; each serializes to the exact JSON the
//! handlers already emit.

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};
use tantra_core::{InstrumentId, Price, Product, Quantity};

use crate::wire::ErrorCode;

/// `POST /orders` answer when an approval queue holds the order instead of placing it.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct QueuedOrderResponse {
    /// Always `queued`.
    pub status: String,
    /// Zero-based position in the approval queue.
    pub queue_position: usize,
    /// Human-readable note.
    pub message: String,
}

/// `POST /orders` data: the recorded order, or the queued acknowledgement.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(untagged)]
pub enum PlaceOrderResponse {
    /// The order was held in the approval queue.
    Queued(QueuedOrderResponse),
    /// The order the ledger now holds.
    Placed(Box<OrderDto>),
}

/// `POST /orders/{id}/cancel` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OrderCancelResponse {
    /// Always `cancelled` (a repeated or unknown cancel is a no-op with the same answer).
    pub status: String,
}

/// `PATCH /orders/{id}` body: the fields to change on a working order; at least one is needed.
///
/// `price` is the limit (limit and stop-limit rows), `trigger_price` the stop trigger
/// (stop-market and stop-limit rows).
///
/// tantra-runtime gap 0080, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OrderModifyRequest {
    /// New total quantity (decimal string); must exceed the filled quantity.
    #[serde(default, with = "rust_decimal::serde::str_option")]
    #[schemars(with = "Option<String>")]
    pub qty: Option<Decimal>,
    /// New limit price (decimal string).
    #[serde(default, with = "rust_decimal::serde::str_option")]
    #[schemars(with = "Option<String>")]
    pub price: Option<Decimal>,
    /// New stop trigger price (decimal string).
    #[serde(default, with = "rust_decimal::serde::str_option")]
    #[schemars(with = "Option<String>")]
    pub trigger_price: Option<Decimal>,
}

/// `POST /orders/cancel-all` data.
///
/// tantra-runtime gap 0080, plan 0020.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct OrdersCancelAllResponse {
    /// Ledger ids of the working orders this call cancelled, in ledger order.
    pub cancelled: Vec<String>,
}

/// `POST /positions/close` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct PositionsCloseResponse {
    /// Always `closing`.
    pub status: String,
}

/// `POST /orders/basket` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct BasketQueuedResponse {
    /// Always `queued`.
    pub status: String,
    /// The caller's basket id.
    pub basket_id: String,
    /// Queue ids of the staged placements, in request order.
    pub queue_ids: Vec<String>,
    /// Queue positions of the staged placements, in request order.
    pub queue_positions: Vec<usize>,
}

/// One pending item of the approval queue.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ApprovalQueueItem {
    /// Queue id (the order's idempotency key).
    pub queue_id: String,
    /// Owning caller; absent when the queue is memory-only.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner: Option<String>,
    /// Instrument as `SYMBOL.EXCHANGE`, when the request named one.
    pub instrument_id: Option<String>,
    /// Order side as requested.
    pub side: Option<String>,
    /// Quantity as a decimal string.
    pub qty: Option<String>,
    /// Limit price as a decimal string.
    pub price: Option<String>,
    /// Queue status (`pending`).
    pub status: String,
    /// Seconds since the item was queued.
    pub queued_at: f64,
}

/// `GET /approvals` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct ApprovalQueueResponse {
    /// Pending items, oldest first.
    pub queue: Vec<ApprovalQueueItem>,
}

/// `POST /approvals/{id}/reject` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct ApprovalRejectResponse {
    /// Always `rejected`.
    pub status: String,
    /// Human-readable note.
    pub message: String,
}

/// One order row change in the `GET /orders/events` feed.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OrderEventDto {
    /// Strictly increasing event number, starting at 1.
    pub seq: u64,
    /// The row after the change.
    pub order: OrderDto,
}

/// `GET /orders/events` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OrderEventsPageDto {
    /// Events with `seq` greater than the cursor, oldest first.
    pub events: Vec<OrderEventDto>,
    /// Cursor to pass as `after` next time.
    pub next_after: u64,
    /// True when newer events were evicted: resync from `GET /orders`.
    pub dropped: bool,
}

/// Lifecycle status of a stored price alert.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum PriceAlertStatusDto {
    /// Watching for the price cross.
    Active,
    /// The cross fired.
    Triggered,
    /// Monitoring disabled.
    Paused,
}

/// One stored price alert (camelCase wire shape).
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PriceAlertDto {
    /// Alert id (`al_<unix_ms>_<suffix>`).
    pub id: String,
    /// Workspace the alert belongs to.
    pub workspace_id: String,
    /// Instrument identifier, e.g. `NSE:RELIANCE`.
    pub instrument_id: String,
    /// Target price (decimal string).
    pub price: Price,
    /// Lifecycle status.
    pub status: PriceAlertStatusDto,
    /// Creation date (`yyyy-mm-dd`).
    pub created_at: String,
    /// When the alert triggered, if it did.
    pub triggered_at: Option<String>,
}

/// `GET /alerts` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct PriceAlertsResponse {
    /// The caller's alerts.
    pub alerts: Vec<PriceAlertDto>,
}

/// `DELETE /alerts/rules/{id}` data.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct AlertRuleDeletedResponse {
    /// Always true.
    pub deleted: bool,
    /// The deleted rule id.
    pub id: String,
}

/// One disclosed block or bulk deal.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct BlockDealDto {
    /// Instrument identifier.
    pub instrument: InstrumentId,
    /// Disclosing exchange.
    pub exchange: String,
    /// Disclosed client or trading-member name.
    pub client_name: String,
    /// `buy` or `sell`.
    pub side: String,
    /// `block` or `bulk`.
    pub category: String,
    /// Traded quantity.
    pub quantity: Quantity,
    /// Traded price.
    pub price: Price,
    /// Disclosure or trade date.
    pub trade_date: DateTime<Utc>,
}

/// Lifecycle status of a write-ledger row.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LedgerOrderStatusDto {
    /// Row created, not yet submitted.
    Initialized,
    /// Handed to the simulator.
    Submitted,
    /// Acknowledged, not yet filled.
    Accepted,
    /// Partially filled.
    PartiallyFilled,
    /// Completely filled.
    Filled,
    /// Cancelled.
    Cancelled,
    /// Refused with no fill.
    Rejected,
    /// Expired unfilled.
    Expired,
}

/// Order type of a write-ledger row; stop variants carry their trigger (decimal string).
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LedgerOrderTypeDto {
    /// Market order.
    Market,
    /// Limit order.
    Limit,
    /// Stop-market order.
    StopMarket {
        /// Trigger price.
        trigger: rust_decimal::Decimal,
    },
    /// Stop-limit order.
    StopLimit {
        /// Trigger price.
        trigger: rust_decimal::Decimal,
        /// Limit price.
        limit: rust_decimal::Decimal,
    },
}

/// Why a ledger row was rejected.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
pub struct LedgerRejectReasonDto {
    /// Stable wire code.
    pub code: ErrorCode,
    /// Human-readable detail.
    pub message: String,
}

/// The canonical order read model: `GET /orders`, `GET /orders/{id}`, `POST /orders` and order
/// events.
///
/// Quantities and prices are decimal strings (never JSON numbers). `client_order_id`,
/// `exchange_order_id`, `variety` and `algo_id` join with the broker routes of tantra-runtime
/// gap 0080. tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
pub struct OrderDto {
    /// Ledger key (the order's idempotency key).
    pub order_id: String,
    /// Instrument traded.
    pub instrument_id: InstrumentId,
    /// Lowercase `buy` or `sell`.
    pub side: OrderSideDto,
    /// Order type.
    pub order_type: LedgerOrderTypeDto,
    /// Holding product (`intraday`, `delivery`, ...).
    pub product: Product,
    /// Ordered quantity (decimal string).
    #[serde(with = "rust_decimal::serde::str")]
    #[schemars(with = "String")]
    pub quantity: Decimal,
    /// Limit price (decimal string), if any.
    #[serde(default, with = "rust_decimal::serde::str_option")]
    #[schemars(with = "Option<String>")]
    pub price: Option<Decimal>,
    /// Row creation time.
    pub created_at: DateTime<Utc>,
    /// Lifecycle status.
    pub status: LedgerOrderStatusDto,
    /// Filled quantity (decimal string).
    #[serde(with = "rust_decimal::serde::str")]
    #[schemars(with = "String")]
    pub filled_qty: Decimal,
    /// Average fill price (decimal string), if any fill.
    #[serde(default, with = "rust_decimal::serde::str_option")]
    #[schemars(with = "Option<String>")]
    pub avg_fill_price: Option<Decimal>,
    /// Time of the last fill.
    pub filled_at: Option<DateTime<Utc>>,
    /// Rejection detail, when rejected.
    pub reject_reason: Option<LedgerRejectReasonDto>,
}

/// Lowercase order side on ledger rows.
///
/// tantra-runtime gap 0079, plan 0020.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum OrderSideDto {
    /// Buy.
    Buy,
    /// Sell.
    Sell,
}

impl OrderSideDto {
    /// Lowercase wire spelling.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Buy => "buy",
            Self::Sell => "sell",
        }
    }
}

impl From<OrderSideDto> for tantra_core::OrderSide {
    fn from(side: OrderSideDto) -> Self {
        match side {
            OrderSideDto::Buy => Self::Buy,
            OrderSideDto::Sell => Self::Sell,
        }
    }
}
