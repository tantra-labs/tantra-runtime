#![allow(missing_docs)]
use rust_decimal::Decimal;
use schemars::JsonSchema;
use serde::{Deserialize, Serialize};

use tantra_core::InstrumentId;

use crate::strategy_ir::StrategyManifest;
use crate::wire::TradingState;

/// Instruments query parameters.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct InstrumentsQuery {
    /// Exchange filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange: Option<String>,
    /// Symbol filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
    /// Case-insensitive fuzzy search query over instrument symbol, id, or exchange.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub q: Option<String>,
    /// Maximum number of instruments to return (`1..=MAX_INSTRUMENTS_LIMIT`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
}

/// Quotes query parameters.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct QuotesQuery {
    /// Comma-separated symbols.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbols: Option<String>,
    /// Venue/exchange.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub venue: Option<String>,
    /// Return the latest quote known at this time (RFC3339 or ISO-8601 date, inclusive);
    /// the latest held when omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
}

/// Bars query parameters.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BarsQuery {
    /// Timeframe/bar specification (e.g. "1m", "1d").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tf: Option<String>,
    /// Inclusive start time, RFC3339 or ISO-8601 date.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub from: Option<String>,
    /// Exclusive end time, RFC3339 or ISO-8601 date.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
}

/// `GET /portfolios/{id}/risk` query parameters (`tantra-runtime/docs/gaps/0050`).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct PortfolioRiskQuery {
    /// Window (`3M|6M|1Y|2Y|3Y|5Y`); omitted means no time-series block.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub range: Option<String>,
    /// Benchmark instrument id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub benchmark: Option<String>,
    /// Last date of the window; defaults to today.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub as_of: Option<chrono::NaiveDate>,
}

/// `GET /screener/scans` query parameters.
///
/// The structured values are JSON text inside the query string, so the whole request is one
/// flat string map on every transport.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct ScreenerQuery {
    /// JSON-encoded filter group, `{"operator": "AND"|"OR", "items": [...]}`; items are
    /// predicates (`{"key", "op", "value"}`) or nested groups. Omitted means no filter: every
    /// instrument of the universe matches.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub filters: Option<String>,
    /// JSON-encoded array of instrument ids (`["NSE:TCS", ...]`) to scan; required, at most
    /// `MAX_SCREENER_UNIVERSE` entries.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub universe: Option<String>,
    /// Timeframe of the bars evaluated (default `1d`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub tf: Option<String>,
    /// Evaluate on the bars known at this time (RFC3339 or ISO-8601 date, inclusive); the
    /// latest held when omitted.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub as_of: Option<String>,
    /// Page size: at most this many matching rows are returned (default and maximum
    /// `MAX_SCREENER_ROWS`). More matches set `truncated` and a `next_cursor`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// Resume after this instrument id (a previous response's `next_cursor`); rows are in
    /// canonical instrument-id order (or `sort_by` order when `sort_by` is set), so the next
    /// page holds only rows sorting after it.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cursor: Option<String>,
    /// Metric key to sort matching rows by (e.g. `"RSI"`, `"SMA20"`, `"close"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_by: Option<String>,
    /// Sort direction: `"asc"` or `"desc"` (defaults to `"desc"` when `sort_by` is set).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub sort_dir: Option<String>,
}

/// Depth (order book) query parameters.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct DepthQuery {
    /// Number of levels per side.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub depth: Option<u32>,
}

/// `POST /strategies` request: the manifest to verify, compile and keep.
///
/// Source code is not accepted (`code` or `source` is a 422 with
/// `reason = source_unsupported`); a manifest is the only input a server can
/// verify without running author code.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct StrategiesRequest {
    /// The strategy manifest, as accepted by `POST /strategies/verify`.
    pub manifest: StrategyManifest,
}

/// Backtest request.
///
/// Every field is optional on the wire, but `BacktestRequest::resolve` requires `seed`
/// (non-zero), `strategy`, `universe`, `start` and `end` (ADR 0017 decision 6).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BacktestRequest {
    /// Strategy name or manifest id, as returned by `POST /strategies`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,
    /// Universe of instruments.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub universe: Option<String>,
    /// Inclusive start date/time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start: Option<String>,
    /// Exclusive end date/time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<String>,
    /// Bar specification as a string (e.g. "1d").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bar_spec: Option<String>,
    /// Initial capital, as a decimal string on the wire.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_capital: Option<Decimal>,
    /// Seed, for reproducibility; required and non-zero on submit. Same seed and data give a
    /// byte-identical journal.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
    /// Fill model for this run, overriding the server's configured one: `bar_fill` (the
    /// default), `bar_fill_through`, `l2` or `none`. `l2` needs a tick source; without one the
    /// run fails with `l2_requires_ticks`. See [`FILL_MODELS`](crate::FILL_MODELS).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub fill_model: Option<String>,
    /// Flat commission charged on every fill, in the account's settlement currency;
    /// `None` or `0` charges none. Applied only by the `bar_fill` models (ADR 0017;
    /// see [`MAX_COMMISSION_PER_FILL`](crate::MAX_COMMISSION_PER_FILL)). Added in this
    /// request's first version, so an older client that omits it still parses.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub commission_per_fill: Option<Decimal>,
    /// Slippage applied to every fill, in basis points of the fill price and always adverse
    /// to the order's side; `None` or `0` models none. Applied only by the `bar_fill` models.
    /// See [`MAX_SLIPPAGE_BPS`](crate::MAX_SLIPPAGE_BPS).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub slippage_bps: Option<Decimal>,
    /// Optional Lakehouse v3 catalog snapshot reference (`"refs/heads/main"`,
    /// `"refs/tags/<tag>"`, or raw 64-hex commit SHA). When set, executes over the pinned
    /// snapshot instead of the server's default active catalog view.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub data_ref: Option<String>,
    /// Recurring contributions (SIP), credited on each rolled IST trading day. The schedule's
    /// initial capital is the run's initial capital.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cashflow_schedule: Option<tantra_core::CashFlowSchedule>,
    /// Optional strategy parameters.
    #[serde(default, skip_serializing_if = "std::collections::BTreeMap::is_empty")]
    pub params: std::collections::BTreeMap<String, serde_json::Value>,
    /// Optional portfolio id to backtest against.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub portfolio_id: Option<String>,
}

/// Sweep request.
///
/// Every field is optional on the wire, but `SweepRequest::resolve` requires `seed`
/// (non-zero), `strategy`, `params` and `trials` (ADR 0017 decision 6).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct SweepRequest {
    /// Strategy name or manifest id.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub strategy: Option<String>,
    /// Universe of instruments.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub universe: Option<String>,
    /// Inclusive start date/time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub start: Option<String>,
    /// Exclusive end date/time.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub end: Option<String>,
    /// Bar specification as a string (e.g. "1d").
    #[serde(skip_serializing_if = "Option::is_none")]
    pub bar_spec: Option<String>,
    /// Initial capital, as a decimal string on the wire.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub initial_capital: Option<Decimal>,
    /// Parameter ranges, as a JSON object of name to [low, high, step].
    #[serde(skip_serializing_if = "Option::is_none")]
    pub params: Option<serde_json::Value>,
    /// Number of trials.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub trials: Option<u64>,
    /// Seed; required and non-zero on submit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub seed: Option<u64>,
}

/// `GET /backtests/{id}/events` query parameters (ADR 0021).
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BacktestEventsQuery {
    /// Replay the journal records with line index `>=` this value (0-based; default 0).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub resume_from_seq: Option<u64>,
}

/// `GET /orders` query parameters.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OrdersQuery {
    /// Exchange filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub exchange: Option<String>,
    /// Symbol filter.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub symbol: Option<String>,
}

/// Order type on `POST /orders` (lowercase wire spelling).
///
/// tantra-runtime gap 0080, plan 0020.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum OrderKindDto {
    /// Market order.
    Market,
    /// Limit order (needs `price`).
    Limit,
    /// Stop-market order (trigger from `trigger_price`, or legacy `price`).
    StopMarket,
    /// Stop-limit order (`trigger_price` + limit `price`, or legacy `price` for both).
    StopLimit,
}

/// Time in force on `POST /orders` (lowercase wire spelling).
///
/// tantra-runtime gap 0080, plan 0020.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum TimeInForceDto {
    /// Good for the day.
    Day,
    /// Immediate or cancel.
    Ioc,
    /// Good till cancelled (the paper exchange rests it with day semantics).
    Gtc,
}

impl From<TimeInForceDto> for tantra_core::TimeInForce {
    fn from(tif: TimeInForceDto) -> Self {
        match tif {
            TimeInForceDto::Day => Self::Day,
            TimeInForceDto::Ioc => Self::Ioc,
            TimeInForceDto::Gtc => Self::Gtc,
        }
    }
}

/// Orders request.
///
/// tantra-runtime gap 0080, plan 0020.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OrdersRequest {
    /// Instrument to trade.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub instrument_id: Option<InstrumentId>,
    /// Side: buy or sell.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub side: Option<crate::order_flow::OrderSideDto>,
    /// Order type: market, limit, stop_market or stop_limit.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub order_type: Option<OrderKindDto>,
    /// Quantity, as a decimal string on the wire.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub qty: Option<Decimal>,
    /// Limit price, as a decimal string on the wire. For stop orders without
    /// `trigger_price` this is the legacy trigger.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub price: Option<Decimal>,
    /// Time in force: day, ioc or gtc (default day).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tif: Option<TimeInForceDto>,
    /// Client order id: the idempotency key (ADR 0019 decision 3). The ledger
    /// records the order under it; a repeat of the same key is a duplicate
    /// no-op that returns the first row.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub client_order_id: Option<String>,
    /// Product the order is held under (delivery, intraday, normal, mtf, cover_order,
    /// bracket_order); defaults to delivery. Orders and fills carry it (core plan 0009).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub product: Option<tantra_core::Product>,
    /// Stop trigger price (decimal string) for stop_market and stop_limit orders.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trigger_price: Option<Decimal>,
    /// Order variety; only `regular` (the default) is supported on the paper ledger.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub variety: Option<tantra_core::OrderVariety>,
    /// Disclosed quantity (decimal string), at most `qty`. Validated only: it has
    /// no effect on paper fills and is not stored on the order row.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub disclosed_qty: Option<Decimal>,
}

/// Maximum placements in one `POST /orders/basket`.
pub const MAX_BASKET_ORDERS: usize = 100;

/// `POST /orders/basket`: stage several placements in the approval queue at once (never placed directly).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct OrdersBasketRequest {
    /// Caller-chosen basket id, 1-64 chars of `[A-Za-z0-9_-]`; prefixes generated order keys.
    pub basket_id: String,
    /// 1..=100 placements (`MAX_BASKET_ORDERS`); each `client_order_id` defaults to `{basket_id}-{index}`.
    pub orders: Vec<OrdersRequest>,
}

/// `PUT /trading-state` request body: the state the operator wants (ADR 0018 decision 7).
///
/// Setting the current state again is a no-op. While a daily-loss or order-to-trade limit halt
/// is in force, `active` and `reducing` answer 409 unless `override_limit_halt` is set.
/// `reason` is free text for the operator log.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct TradingStateRequest {
    /// The new trading state: `active`, `reducing` or `halted`.
    pub state: TradingState,
    /// Why the state is changing; logged with the change, never interpreted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Lift a daily-loss or order-to-trade limit halt to reach `active` or `reducing`; without it such a request answers 409.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub override_limit_halt: bool,
}

/// `POST /bars` request body: a batch of bars for the live bar pump (E3-S7 follow-up).
///
/// Each bar must carry finite prices with `low <= open, close <= high` and `volume >= 0`;
/// the batch is validated before it is queued, so one bad bar rejects the whole batch. The
/// batch size is bounded by [`crate::MAX_INGEST_BARS`]. Bars must ascend by `ts_event`;
/// ordering is enforced downstream by the simulator, where an out-of-order bar is counted
/// and skipped rather than failing the request.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, JsonSchema)]
#[serde(deny_unknown_fields)]
pub struct BarsIngestRequest {
    /// The bars to feed, oldest first.
    pub bars: Vec<tantra_core::Bar>,
}
