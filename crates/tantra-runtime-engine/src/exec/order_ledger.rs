//! Order ledger model: [`Order`], [`OrderLedger`] and its event log (moved out of the REST
//! `orders` handlers, plan 0026 Phase 4 S2).

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex, PoisonError};

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tantra_core::rust_decimal::Decimal;
use tantra_core::{InstrumentId, OrderSide, Product, TimeInForce};
use tantra_runtime_api::{ErrorCode, ErrorDetail};

/// Order idempotency key — a plain `String` since `tantra_runtime_api::OrderId` was removed in
/// Phase 1.3. Carries the caller-provided `client_order_id` when present, else a
/// route-generated placeholder.
pub type OrderId = String;

/// The fixed SEBI algo id every `/orders` submission runs under, since the REST request body
/// has no algo-id concept of its own. Registered once, at `AppState::new`.
pub const REST_ALGO_ID: &str = "rest-api";

/// Local order lifecycle status for this crate's write ledger.
///
/// Distinct from [`tantra_core::OrderStatus`] (a leaner post-ack broker state machine with no
/// `Initialized`/`Submitted`/`Accepted` distinction): this ledger tracks a row from before it
/// ever reaches a venue, which the wire status doesn't model. `tantra_runtime_api::OrderStatus` had
/// this exact shape; it has no successor, so this is a genuine local redefinition.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderStatus {
    /// Row created, not yet submitted to the simulator.
    Initialized,
    /// Accepted by the risk gate and handed to the simulator.
    Submitted,
    /// Acknowledged by the simulator, not yet filled.
    Accepted,
    /// Partially filled.
    PartiallyFilled,
    /// Completely filled.
    Filled,
    /// Cancelled.
    Cancelled,
    /// Refused (by the risk gate or the simulator) with no fill.
    Rejected,
    /// Expired unfilled.
    Expired,
}

impl OrderStatus {
    /// A row in this status never changes again.
    pub fn is_terminal(self) -> bool {
        matches!(
            self,
            Self::Filled | Self::Cancelled | Self::Rejected | Self::Expired
        )
    }
}

/// Local order-type tag. `Limit` carries no embedded price (unlike `tantra_core::OrderType`):
/// the ledger row tracks price separately, as `Option<Decimal>`. The stop variants carry their
/// own trigger (and, for a stop-limit, the limit) because `parse_order` needs them and the
/// wire has only the one `price` field (plan 0005 D1 keeps `limit = trigger`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum OrderType {
    /// Fills against the exchange's feed depth or a resting contra order; refused (`no market
    /// price`) when neither exists.
    Market,
    /// Rests on the book; fills once the market crosses the limit price.
    Limit,
    /// Arms until the last price breaches `trigger`, then executes as a market order.
    StopMarket {
        /// The last price that arms the stop into a market order.
        trigger: Decimal,
    },
    /// Arms until the last price breaches `trigger`, then executes as a limit order.
    StopLimit {
        /// The last price that arms the stop into a limit order.
        trigger: Decimal,
        /// The limit price the converted order executes at (the wire's single `price` today).
        limit: Decimal,
    },
}

/// A ledger-row rejection: a stable [`ErrorCode`] plus the refusing party's own text.
///
/// `tantra_core::order::RejectReason` is a closed 3-variant enum
/// (`ExchangeRejected`/`Expired`/`InsufficientMargin`) with no `::new(code, message)`
/// constructor and doesn't fit; this is the free-form shape ADR 0030 wants.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct RejectReason {
    /// The stable wire code.
    pub code: ErrorCode,
    /// Human-readable detail.
    pub message: String,
}

impl RejectReason {
    /// A rejection carrying `code` and `message`.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }
}

/// One row of the write ledger (ADR 0019 decision 3): the order as submitted, plus whatever the
/// risk gate and the simulator have reported about it since.
#[derive(Debug, Clone, PartialEq, Deserialize)]
pub struct Order {
    order_id: String,
    instrument_id: InstrumentId,
    side: OrderSide,
    order_type: OrderType,
    quantity: Decimal,
    price: Option<Decimal>,
    #[serde(skip)]
    tif: TimeInForce,
    #[serde(skip, default = "Product::legacy_default")]
    product: Product,
    created_at: DateTime<Utc>,
    status: OrderStatus,
    filled_qty: Decimal,
    avg_fill_price: Option<Decimal>,
    filled_at: Option<DateTime<Utc>>,
    reject_reason: Option<RejectReason>,
}

impl Order {
    /// A new, `Initialized` row. `created_at` is the REST edge's own wall clock (this is the
    /// I/O boundary, not a zero-I/O domain crate — AGENTS.md §2.5's no-clock rule binds
    /// `tantra-core`/`tantra-kokoro`/`tantra-mon`, not this crate).
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        order_id: impl Into<String>,
        instrument_id: InstrumentId,
        side: OrderSide,
        order_type: OrderType,
        quantity: Decimal,
        price: Option<Decimal>,
        tif: TimeInForce,
        created_at: DateTime<Utc>,
    ) -> Self {
        Self {
            order_id: order_id.into(),
            instrument_id,
            side,
            order_type,
            quantity,
            price,
            tif,
            product: Product::Delivery,
            created_at,
            status: OrderStatus::Initialized,
            filled_qty: Decimal::ZERO,
            avg_fill_price: None,
            filled_at: None,
            reject_reason: None,
        }
    }

    /// The idempotency key this row is stored under.
    pub fn order_id(&self) -> &str {
        &self.order_id
    }

    /// The event time the row was created (the REST edge's wall clock at placement).
    pub fn created_at(&self) -> DateTime<Utc> {
        self.created_at
    }

    /// The traded instrument.
    pub fn instrument_id(&self) -> &InstrumentId {
        &self.instrument_id
    }

    /// Buy or sell.
    pub fn side(&self) -> OrderSide {
        self.side
    }

    /// Market or limit.
    pub fn order_type(&self) -> OrderType {
        self.order_type
    }

    /// The requested quantity.
    pub fn quantity(&self) -> Decimal {
        self.quantity
    }

    /// The limit price, when this is a limit order.
    pub fn price(&self) -> Option<Decimal> {
        self.price
    }

    /// Time in force.
    pub fn time_in_force(&self) -> TimeInForce {
        self.tif
    }

    /// The product the order is held under (core plan 0009).
    pub fn product(&self) -> Product {
        self.product
    }

    /// Returns `self` held under `product`.
    pub fn with_product(mut self, product: Product) -> Self {
        self.product = product;
        self
    }

    /// The row's current lifecycle status.
    pub fn status(&self) -> OrderStatus {
        self.status
    }

    /// Cumulative filled quantity.
    pub fn filled_qty(&self) -> Decimal {
        self.filled_qty
    }

    /// Quantity-weighted average fill price, once any quantity has filled.
    pub fn avg_fill_price(&self) -> Option<Decimal> {
        self.avg_fill_price
    }

    /// Event time of the latest fill that moved [`Order::filled_qty`].
    pub fn filled_at(&self) -> Option<DateTime<Utc>> {
        self.filled_at
    }

    /// The recorded refusal, if this row (or its remainder) was refused.
    pub fn reject_reason(&self) -> Option<&RejectReason> {
        self.reject_reason.as_ref()
    }

    /// Returns `self` with its status changed to `status`.
    pub fn with_status(mut self, status: OrderStatus) -> Self {
        self.status = status;
        self
    }

    /// Returns `self` with its type, quantity and row price replaced (an amendment; tantra-runtime
    /// gap 0080, plan 0020).
    pub fn with_amendment(
        mut self,
        order_type: OrderType,
        quantity: Decimal,
        price: Option<Decimal>,
    ) -> Self {
        self.order_type = order_type;
        self.quantity = quantity;
        self.price = price;
        self
    }

    /// Returns `self` with `filled_qty`/`avg_fill_price` set.
    pub fn with_fill(mut self, filled_qty: Decimal, avg_price: Decimal) -> Self {
        self.filled_qty = filled_qty;
        self.avg_fill_price = Some(avg_price);
        self
    }

    /// Returns `self` with `filled_at` set.
    pub fn with_filled_at(mut self, ts: DateTime<Utc>) -> Self {
        self.filled_at = Some(ts);
        self
    }

    /// Returns `self` carrying `reason` as its recorded refusal.
    pub fn with_reject_reason(mut self, reason: RejectReason) -> Self {
        self.reject_reason = Some(reason);
        self
    }

    /// Returns `self` with no recorded refusal.
    pub fn without_reject_reason(mut self) -> Self {
        self.reject_reason = None;
        self
    }
}

/// The lossless storage shape of an [`Order`] (runtime gap 0021): decimals stay exact and the
/// time-in-force is kept, unlike the REST wire shape below (no `tif`).
#[derive(Serialize, Deserialize)]
struct StoredOrder {
    order_id: String,
    instrument_id: InstrumentId,
    side: OrderSide,
    order_type: OrderType,
    quantity: Decimal,
    price: Option<Decimal>,
    tif: TimeInForce,
    /// Rows stored before schema v23 carry no product: they read as delivery.
    #[serde(default = "Product::legacy_default")]
    product: Product,
    created_at: DateTime<Utc>,
    status: OrderStatus,
    filled_qty: Decimal,
    avg_fill_price: Option<Decimal>,
    filled_at: Option<DateTime<Utc>>,
    reject_reason: Option<RejectReason>,
}

impl Order {
    /// The row as lossless JSON for the durable ledger.
    ///
    /// # Errors
    /// When serialization fails.
    pub fn to_stored_json(&self) -> Result<String, serde_json::Error> {
        serde_json::to_string(&StoredOrder {
            order_id: self.order_id.clone(),
            instrument_id: self.instrument_id.clone(),
            side: self.side,
            order_type: self.order_type,
            quantity: self.quantity,
            price: self.price,
            tif: self.tif,
            product: self.product,
            created_at: self.created_at,
            status: self.status,
            filled_qty: self.filled_qty,
            avg_fill_price: self.avg_fill_price,
            filled_at: self.filled_at,
            reject_reason: self.reject_reason.clone(),
        })
    }

    /// Rebuilds a row from [`Order::to_stored_json`] output.
    ///
    /// # Errors
    /// When the JSON is not a stored order.
    pub fn from_stored_json(json: &str) -> Result<Self, serde_json::Error> {
        let s: StoredOrder = serde_json::from_str(json)?;
        Ok(Self {
            order_id: s.order_id,
            instrument_id: s.instrument_id,
            side: s.side,
            order_type: s.order_type,
            quantity: s.quantity,
            price: s.price,
            tif: s.tif,
            product: s.product,
            created_at: s.created_at,
            status: s.status,
            filled_qty: s.filled_qty,
            avg_fill_price: s.avg_fill_price,
            filled_at: s.filled_at,
            reject_reason: s.reject_reason,
        })
    }
}

/// The REST wire shape of a ledger row (`tantra_runtime_api::order_flow::OrderDto`): `side` is
/// the lowercase `buy`/`sell`, quantity and price fields are decimal strings (never JSON
/// numbers), `product` is serialized, and the instrument is the canonical `{"symbol",
/// "exchange"}` object. `tif` is internal to the row and is not serialized (tantra-runtime
/// gap 0079, plan 0020).
impl Serialize for Order {
    fn serialize<S: serde::Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        use serde::ser::SerializeStruct;
        let mut state = serializer.serialize_struct("Order", 13)?;
        state.serialize_field("order_id", &self.order_id)?;
        state.serialize_field("instrument_id", &self.instrument_id)?;
        state.serialize_field("side", side_str(self.side))?;
        state.serialize_field("order_type", &self.order_type)?;
        state.serialize_field("product", &self.product)?;
        state.serialize_field("quantity", &self.quantity.to_string())?;
        state.serialize_field("price", &self.price.as_ref().map(Decimal::to_string))?;
        state.serialize_field("created_at", &self.created_at)?;
        state.serialize_field("status", &self.status)?;
        state.serialize_field("filled_qty", &self.filled_qty.to_string())?;
        state.serialize_field(
            "avg_fill_price",
            &self.avg_fill_price.as_ref().map(Decimal::to_string),
        )?;
        state.serialize_field("filled_at", &self.filled_at)?;
        state.serialize_field("reject_reason", &self.reject_reason)?;
        state.end()
    }
}

/// The REST wire spelling of an order side: lowercase `buy`/`sell` (the canonical core
/// [`OrderSide`] serde spells it `BUY`/`SELL`).
pub fn side_str(side: OrderSide) -> &'static str {
    match side {
        OrderSide::Buy => "buy",
        OrderSide::Sell => "sell",
    }
}

/// The unsigned quantity row `order` can contribute to the position: the part already filled
/// plus the part that may still fill (see [`OrderLedger::position`]).
pub fn exposure(order: &Order) -> Decimal {
    let filled = order.filled_qty();
    let remaining = order.quantity().saturating_sub(filled).max(Decimal::ZERO);
    match order.status() {
        OrderStatus::Filled => order.quantity().max(filled),
        OrderStatus::Submitted | OrderStatus::Accepted => filled.saturating_add(remaining),
        OrderStatus::PartiallyFilled if order.reject_reason().is_none() => {
            filled.saturating_add(remaining)
        }
        // A refused remainder, a cancelled/expired/rejected row: only what filled.
        OrderStatus::PartiallyFilled
        | OrderStatus::Cancelled
        | OrderStatus::Expired
        | OrderStatus::Rejected => filled,
        OrderStatus::Initialized => Decimal::ZERO,
    }
}

/// True when the retention fold would have removed this row.
pub fn folds_before(order: &Order, cutoff: DateTime<Utc>) -> bool {
    order.status().is_terminal() && order.filled_at().unwrap_or(order.created_at()) < cutoff
}

/// The signed filled quantity of row `order` (buys positive, sells negative): a `Filled` row
/// counts its full quantity, any other row what filled so far.
///
/// For a terminal row it equals the signed [`exposure`], so folding the row into
/// [`OrderLedger::settled`] does not move [`OrderLedger::position`].
pub fn settled_qty(order: &Order) -> Decimal {
    let filled = if order.status() == OrderStatus::Filled {
        order.quantity().max(order.filled_qty())
    } else {
        order.filled_qty()
    };
    match order.side() {
        OrderSide::Buy => filled,
        OrderSide::Sell => -filled,
    }
}

fn signed_exposure(order: &Order) -> Decimal {
    let qty = exposure(order);
    match order.side() {
        OrderSide::Buy => qty,
        OrderSide::Sell => -qty,
    }
}

fn add_to(
    map: &mut BTreeMap<InstrumentId, Decimal>,
    id: InstrumentId,
    qty: Decimal,
) -> Result<(), SettledOverflow> {
    let Some(total) = map
        .get(&id)
        .copied()
        .unwrap_or(Decimal::ZERO)
        .checked_add(qty)
    else {
        return Err(SettledOverflow { instrument_id: id });
    };
    if total.is_zero() {
        map.remove(&id);
    } else {
        map.insert(id, total);
    }
    Ok(())
}

/// The in-memory order store behind the write ledger (ADR 0019 decision 3).
///
/// One row per client order id, in insertion order. The store starts empty and only records
/// orders the risk stage approved. Rows are advanced by the embedded simulator (`Submitted` ->
/// `Filled` / `Rejected`); no venue gateway is wired.
#[derive(Clone, Debug, Default)]
pub struct OrderLedger {
    inner: Arc<Mutex<BTreeMap<String, Order>>>,
    /// The full error envelope of every risk refusal recorded as a `Rejected` row, by order id,
    /// so a repeat of the id answers with the same 422 (context included).
    refusals: Arc<Mutex<BTreeMap<String, ErrorDetail>>>,
    /// Signed filled quantity per instrument of terminal rows folded out of the ledger (buys
    /// positive). Lock order: `inner` before `settled`; never `settled` then `inner`.
    settled: Arc<Mutex<BTreeMap<InstrumentId, Decimal>>>,
    /// Bounded, monotonically numbered log of every row change, drained by a gateway through
    /// [`OrderLedger::events_after`] (gap 0055).
    events: Arc<Mutex<OrderEventLog>>,
    /// Held by a submission from its risk check until the order is handed to the exchange, so
    /// two orders of one account never read the same position (see
    /// [`OrderLedger::submission_guard`]).
    submissions: Arc<tokio::sync::Mutex<()>>,
}

/// Most row-change events a ledger retains; older ones are dropped and a drain that needed
/// them is told so (`dropped`), so the client resyncs from `GET /orders`.
pub const ORDER_EVENT_CAPACITY: usize = 4096;

/// One row change: the order as it stands after the change, numbered by `seq`.
#[derive(Debug, Clone, Serialize)]
pub struct OrderEvent {
    /// Strictly increasing event number, starting at 1.
    pub seq: u64,
    /// The row after the change.
    pub order: Order,
}

/// A page of [`OrderEvent`]s drained after a cursor.
#[derive(Debug, Clone, Serialize)]
pub struct OrderEventsPage {
    /// Events with `seq > after`, oldest first.
    pub events: Vec<OrderEvent>,
    /// The cursor to pass as `after` next time (the last returned `seq`, else `after`).
    pub next_after: u64,
    /// True when events newer than `after` were evicted: resync open orders from `GET /orders`.
    pub dropped: bool,
}

/// A settled total would overflow `Decimal` (gap 0065 item 15).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[error("settled quantity overflow for {instrument_id:?}")]
pub struct SettledOverflow {
    /// The instrument whose total would overflow.
    pub instrument_id: InstrumentId,
}

/// Why [`OrderLedger::amend`] refused (tantra-runtime gap 0080, plan 0020).
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AmendRefusal {
    /// The row is not working (terminal or never submitted).
    #[error("order is not working")]
    NotWorking,
    /// The new quantity does not exceed what already filled.
    #[error("new quantity must exceed the filled quantity")]
    QuantityNotAboveFilled,
}

/// An order-event cursor newer than any event issued so far.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
#[error("cursor {after} is ahead of the newest order event {last_seq}")]
pub struct OrderCursorAhead {
    /// The cursor the client sent.
    pub after: u64,
    /// The newest event number issued by the ledger.
    pub last_seq: u64,
}

#[derive(Debug, Default)]
struct OrderEventLog {
    last_seq: u64,
    buf: std::collections::VecDeque<OrderEvent>,
}

impl OrderEventLog {
    fn push(&mut self, order: Order) {
        self.last_seq += 1;
        if self.buf.len() >= ORDER_EVENT_CAPACITY {
            self.buf.pop_front();
        }
        self.buf.push_back(OrderEvent {
            seq: self.last_seq,
            order,
        });
    }
}

impl OrderLedger {
    fn log_event(&self, order: &Order) {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .push(order.clone());
    }

    /// The newest row-change event number issued so far (0 before the first change).
    pub fn last_event_seq(&self) -> u64 {
        self.events
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .last_seq
    }

    /// Row-change events with `seq > after`, at most `limit`, oldest first. A cursor older than
    /// the retained window reports `dropped`. A cursor beyond the newest issued `seq` is
    /// refused ([`OrderCursorAhead`]) so a client can never skip events not yet produced.
    pub fn events_after(
        &self,
        after: u64,
        limit: usize,
    ) -> Result<OrderEventsPage, OrderCursorAhead> {
        let log = self.events.lock().unwrap_or_else(PoisonError::into_inner);
        if after > log.last_seq {
            return Err(OrderCursorAhead {
                after,
                last_seq: log.last_seq,
            });
        }
        let oldest = log.buf.front().map(|e| e.seq);
        let dropped = match oldest {
            Some(oldest) => after.saturating_add(1) < oldest,
            None => after < log.last_seq,
        };
        let events: Vec<OrderEvent> = log
            .buf
            .iter()
            .filter(|e| e.seq > after)
            .take(limit)
            .cloned()
            .collect();
        let next_after = events.last().map_or(after, |e| e.seq);
        Ok(OrderEventsPage {
            events,
            next_after,
            dropped,
        })
    }
}

impl OrderLedger {
    /// An empty ledger.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the status of row `order_id`, returning `false` for an unknown id.
    ///
    /// Terminal rows (`Filled`, `Cancelled`, `Rejected`, `Expired`) are never changed.
    pub fn set_status(&self, order_id: &str, status: OrderStatus) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(row) = guard.get_mut(order_id) else {
            return false;
        };
        if row.status().is_terminal() {
            return true;
        }
        *row = row.clone().with_status(status);
        self.log_event(row);
        true
    }

    /// Books one fill on row `order_id`: `filled_qty` becomes the simulator's cumulative
    /// `cum_qty` (capped at the order quantity, never decreasing), `avg_fill_price` is the
    /// running quantity-weighted average where each `cum_qty` increase is priced at the fill
    /// that reported it, `filled_at` becomes that fill's event time `ts`, and the status
    /// becomes `status`. A fill that completes the row (`Filled`) clears any `reject_reason`
    /// recorded for a refused remainder.
    ///
    /// A terminal row is left untouched (as in [`OrderLedger::set_status`]); an unknown id
    /// returns `false`.
    pub fn apply_fill(
        &self,
        order_id: &str,
        fill_qty: Decimal,
        fill_price: Decimal,
        cum_qty: Decimal,
        ts: DateTime<Utc>,
        status: OrderStatus,
    ) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(row) = guard.get_mut(order_id) else {
            return false;
        };
        if row.status().is_terminal() {
            return true;
        }
        // A venue sending a non-positive price/quantity must not poison the row: drop it.
        if fill_price <= Decimal::ZERO || fill_qty <= Decimal::ZERO || cum_qty < Decimal::ZERO {
            return true;
        }
        // The venue's cumulative quantity is the truth for how much has filled; fill sizes only
        // price it. The quantity newly filled is the growth of `cum_qty` (capped at the order
        // quantity), booked at this fill's price, so a venue whose `cum_qty` disagrees with the
        // sum of fill sizes cannot drift the average. A replayed or stale report (no growth)
        // changes neither quantity nor average.
        let prev_qty = row.filled_qty();
        let filled = cum_qty.min(row.quantity()).max(prev_qty);
        let delta = filled - prev_qty;
        let mut next = row.clone().with_status(status);
        if delta > Decimal::ZERO {
            let prev_avg = row.avg_fill_price().unwrap_or(fill_price);
            let avg = (prev_qty * prev_avg + delta * fill_price) / filled;
            next = next.with_fill(filled, avg).with_filled_at(ts);
        }
        // A completed order was not refused: drop the reason recorded for a remainder that the
        // venue then filled after all.
        if status == OrderStatus::Filled {
            next = next.without_reject_reason();
        }
        *row = next;
        self.log_event(row);
        true
    }

    /// Records why the venue refused row `order_id` (or, after a partial fill, its remainder).
    ///
    /// The reason is stored on every non-terminal row. A row with no fill becomes `Rejected`; a
    /// `PartiallyFilled` row keeps its status (the filled part stays exposure). A terminal row
    /// is left untouched; an unknown id returns `false`.
    pub fn reject(&self, order_id: &str, reason: RejectReason) -> bool {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(row) = guard.get_mut(order_id) else {
            return false;
        };
        if row.status().is_terminal() {
            return true;
        }
        let status = if row.status() == OrderStatus::PartiallyFilled {
            OrderStatus::PartiallyFilled
        } else {
            OrderStatus::Rejected
        };
        *row = row.clone().with_status(status).with_reject_reason(reason);
        self.log_event(row);
        true
    }

    /// Records `order` under its id, replacing any earlier row with the same id.
    pub fn record(&self, order: Order) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        // A replaced row is no longer a recorded refusal.
        self.refusals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .remove(order.order_id());
        self.log_event(&order);
        guard.insert(order.order_id().to_owned(), order);
    }

    /// Records a risk-refused `order` as a `Rejected` row carrying `detail` as its
    /// `reject_reason`, and remembers `detail` so [`OrderLedger::refusal`] can replay it.
    ///
    /// An id that already has a row is left untouched (the first answer for a key stands).
    pub fn record_refusal(&self, order: Order, detail: ErrorDetail) {
        let id = order.order_id().to_owned();
        let row = order
            .with_status(OrderStatus::Rejected)
            .with_reject_reason(RejectReason::new(detail.code, detail.message.clone()));
        // Both maps change under both locks (always `inner` then `refusals`), so a concurrent
        // repeat never sees the row without its refusal.
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if guard.contains_key(&id) {
            return;
        }
        let mut refusals = self.refusals.lock().unwrap_or_else(PoisonError::into_inner);
        refusals.insert(id.clone(), detail);
        self.log_event(&row);
        guard.insert(id, row);
    }

    /// The error envelope of the risk refusal recorded under `order_id`, if that row is one.
    pub fn refusal(&self, order_id: &str) -> Option<ErrorDetail> {
        self.refusals
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(order_id)
            .cloned()
    }

    /// Folds every terminal row whose `filled_at` (else `created_at`) is before `cutoff` out of
    /// the ledger, with its refusal, and adds its signed filled quantity ([`settled_qty`]) to
    /// the per-instrument settled totals; returns the removed ids. A row whose fold would
    /// overflow the settled total is kept (with its refusal) and not returned.
    ///
    /// [`OrderLedger::position`] and [`OrderLedger::closable`] are unchanged by the fold.
    pub fn fold_terminal_before(&self, cutoff: DateTime<Utc>) -> Vec<String> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut refusals = self.refusals.lock().unwrap_or_else(PoisonError::into_inner);
        let mut settled = self.settled.lock().unwrap_or_else(PoisonError::into_inner);
        let doomed: Vec<String> = guard
            .values()
            .filter(|o| folds_before(o, cutoff))
            .map(|o| o.order_id().to_owned())
            .collect();
        let mut removed = Vec::with_capacity(doomed.len());
        for id in doomed {
            if let Some(order) = guard.get(&id) {
                let qty = settled_qty(order);
                if !qty.is_zero()
                    && add_to(&mut settled, order.instrument_id().clone(), qty).is_err()
                {
                    continue;
                }
                guard.remove(&id);
            }
            refusals.remove(&id);
            removed.push(id);
        }
        removed
    }

    /// Adds `qty` (signed) to the settled total of `instrument_id`; a total reaching zero is
    /// removed. Used to restore folded history.
    ///
    /// # Errors
    /// [`SettledOverflow`] when the new total does not fit a `Decimal`; nothing is changed.
    pub fn add_settled(
        &self,
        instrument_id: InstrumentId,
        qty: Decimal,
    ) -> Result<(), SettledOverflow> {
        let mut settled = self.settled.lock().unwrap_or_else(PoisonError::into_inner);
        add_to(&mut settled, instrument_id, qty)
    }

    /// The non-zero settled totals, in instrument order.
    pub fn settled(&self) -> Vec<(InstrumentId, Decimal)> {
        let settled = self.settled.lock().unwrap_or_else(PoisonError::into_inner);
        settled.iter().map(|(id, q)| (id.clone(), *q)).collect()
    }

    /// Looks up one row by client order id.
    pub fn get(&self, order_id: &str) -> Option<Order> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.get(order_id).cloned()
    }

    /// Takes the account's submission lock; hold the guard from before the risk check until the
    /// order has been recorded and submitted, so a second order cannot be checked against a
    /// ledger the first has not yet changed. Clones of the ledger share one lock.
    pub async fn submission_guard(&self) -> tokio::sync::OwnedMutexGuard<()> {
        Arc::clone(&self.submissions).lock_owned().await
    }

    /// The quantity an order on `side` may close: what is actually held (filled) on the opposite
    /// side, less what working orders on `side` would already close. A sell closes a filled
    /// long, a buy a filled short; an unfilled resting order holds nothing. Never negative.
    /// Sums saturate at the `Decimal` bounds rather than panic.
    pub fn closable(&self, instrument_id: &InstrumentId, side: OrderSide) -> Decimal {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let mut filled_net = self
            .settled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(instrument_id)
            .copied()
            .unwrap_or(Decimal::ZERO);
        let mut working = Decimal::ZERO;
        for order in guard
            .values()
            .filter(|o| o.instrument_id() == instrument_id)
        {
            let filled = match order.status() {
                OrderStatus::Filled => order.quantity().max(order.filled_qty()),
                _ => order.filled_qty(),
            };
            match order.side() {
                OrderSide::Buy => filled_net = filled_net.saturating_add(filled),
                OrderSide::Sell => filled_net = filled_net.saturating_sub(filled),
            }
            if order.side() == side {
                working = working
                    .saturating_add(exposure(order).saturating_sub(filled).max(Decimal::ZERO));
            }
        }
        let held = match side {
            OrderSide::Sell => filled_net.max(Decimal::ZERO),
            OrderSide::Buy => (-filled_net).max(Decimal::ZERO),
        };
        held.saturating_sub(working).max(Decimal::ZERO)
    }

    /// Signed position of `instrument_id` implied by the ledger: buys positive, sells negative,
    /// summed over each row's exposure ([`exposure`]). Returns a plain `Decimal`: sums saturate
    /// at the `Decimal` bounds rather than panic.
    pub fn position(&self, instrument_id: &InstrumentId) -> Decimal {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let settled = self
            .settled
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
            .get(instrument_id)
            .copied()
            .unwrap_or(Decimal::ZERO);
        guard
            .values()
            .filter(|o| o.instrument_id() == instrument_id)
            .map(signed_exposure)
            .fold(settled, Decimal::saturating_add)
    }

    /// The non-zero signed position of every instrument in the ledger, in instrument order (see
    /// [`OrderLedger::position`] for the netting rules). Sums saturate like `position`.
    pub fn positions(&self) -> Vec<(InstrumentId, Decimal)> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let settled = self.settled.lock().unwrap_or_else(PoisonError::into_inner);
        let mut totals: BTreeMap<InstrumentId, Decimal> = settled.clone();
        for order in guard.values() {
            let total = totals
                .entry(order.instrument_id().clone())
                .or_insert(Decimal::ZERO);
            *total = total.saturating_add(signed_exposure(order));
        }
        totals.into_iter().filter(|(_, q)| !q.is_zero()).collect()
    }

    /// Every row, oldest insertion first.
    pub fn list(&self) -> Vec<Order> {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.values().cloned().collect()
    }

    /// Rows passing `filter`, oldest insertion first.
    pub fn filter<F>(&self, filter: F) -> Vec<Order>
    where
        F: Fn(&Order) -> bool,
    {
        self.list()
            .into_iter()
            .filter(|order| filter(order))
            .collect()
    }

    /// Marks the row `order_id` cancelled when it is still working.
    ///
    /// An `Initialized` row never left the submitter, so there is nothing to cancel and it is
    /// left untouched (`false`); a row that is filled, already cancelled, rejected or expired is
    /// terminal and is left untouched (`false`); an unknown id is `None`.
    pub fn cancel(&self, order_id: &str) -> Option<bool> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let row = guard.get_mut(order_id)?;
        if matches!(
            row.status(),
            OrderStatus::Submitted | OrderStatus::Accepted | OrderStatus::PartiallyFilled
        ) {
            *row = row.clone().with_status(OrderStatus::Cancelled);
            self.log_event(row);
            Some(true)
        } else {
            Some(false)
        }
    }

    /// Amends the working row `order_id` (type, quantity, row price); `None` for an unknown id.
    ///
    /// Refused when the row is not `Submitted`/`Accepted`/`PartiallyFilled` or when `quantity` is
    /// not above the filled quantity. tantra-runtime gap 0080, plan 0020.
    pub fn amend(
        &self,
        order_id: &str,
        order_type: OrderType,
        quantity: Decimal,
        price: Option<Decimal>,
    ) -> Option<Result<Order, AmendRefusal>> {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let row = guard.get_mut(order_id)?;
        if !matches!(
            row.status(),
            OrderStatus::Submitted | OrderStatus::Accepted | OrderStatus::PartiallyFilled
        ) {
            return Some(Err(AmendRefusal::NotWorking));
        }
        if quantity <= row.filled_qty() {
            return Some(Err(AmendRefusal::QuantityNotAboveFilled));
        }
        *row = row.clone().with_amendment(order_type, quantity, price);
        self.log_event(row);
        Some(Ok(row.clone()))
    }
}

/// Maps a ledger-row status onto the canonical wire status the chat portfolio reader reports.
pub fn to_core_status(status: OrderStatus) -> tantra_core::OrderStatus {
    match status {
        OrderStatus::Initialized | OrderStatus::Submitted => tantra_core::OrderStatus::PendingNew,
        OrderStatus::Accepted => tantra_core::OrderStatus::New,
        OrderStatus::PartiallyFilled => tantra_core::OrderStatus::PartiallyFilled,
        OrderStatus::Filled => tantra_core::OrderStatus::Filled,
        OrderStatus::Cancelled => tantra_core::OrderStatus::Cancelled,
        OrderStatus::Rejected => tantra_core::OrderStatus::Rejected,
        OrderStatus::Expired => tantra_core::OrderStatus::Expired,
    }
}
