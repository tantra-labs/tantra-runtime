//! The `POST /orders` risk gate (ADR 0018 decision 7): approval queue (E5-S4) ->
//! risk stage -> paper exchange ([`tantra_runtime_engine::exec::paper_exchange`]).
//!
//! The handler parses the request body, confirms the instrument exists, then runs the risk
//! gate: the operator's [`AppState::trading_state`] (default `Active`; seeded via
//! `AppState::with_trading_state` and changed at runtime by `PUT /trading-state`, read afresh
//! for every request) is checked first (`Halted` refuses every placement except, after a
//! daily-loss halt, one that closes held quantity; `Reducing` only those that close what the
//! ledger holds filled), then `tantra-mon`'s [`RiskEngine`] runs
//! its own structural/SEBI/limit checks ([`check_risk`]). Approved orders are recorded in the
//! write ledger ([`OrderLedger`]) and submitted to the shared paper exchange ([`tantra_runtime_engine::exec::paper_exchange`]);
//! fills arrive when the market advances ([`AppState::advance_market`]) and move the ledger row
//! to `Filled` (plan 0005 D1). The exchange owns the lifecycle: a limit rests until the market
//! crosses it, a stop arms until its trigger is breached, and a market order with no feed depth
//! is refused (`no market price`). Rows report
//! `filled_qty` / `avg_fill_price` from the simulator's fills and `reject_reason` (a stable
//! `ErrorCode` plus message) from its refusals (ADR 0030). A risk refusal is still the 422
//! below; when the request carries a `client_order_id` it is also recorded as a `Rejected` row
//! (`reject_reason` = the refusal's code and message) and a repeat of that id replays the same
//! 422. A keyless refusal is not recorded (the shared route key would poison later orders).
//!
//! When the approval queue is enabled (E5-S4), placements are held in the queue until approved
//! by an operator. Cancel and modify bypass the queue. A refusal from the risk stage is the 422
//! of ADR 0018 decision 5 and never reaches the simulator. Approved placements land in the
//! [`OrderLedger`] keyed by the ADR 0019 decision 3 idempotency key; the decision 6 audit record
//! is not written yet.
//!
//! `DELETE /orders/{id}` cannot add exposure, so it is never risk-checked and is allowed in
//! every state. `POST /positions/close` takes no body: for every instrument it generates one
//! market order on the opposite side for the filled quantity not already being closed (it can
//! only reduce the position, so it passes the reduce-only state and the daily-loss halt). Those
//! orders take the same path as `POST /orders` (approval queue when enabled, else the risk
//! stage, then the ledger), so an operator halt still refuses them.
//!
//! # Rebuilt on this migration, not a rename
//!
//! This file used to depend on a rich, stateful `tantra_runtime_api::Order` ledger row (with
//! `.order_id()`/`.with_status()`/etc.), a `RiskStage`/`RiskRequest`/`RiskDecision` facade that
//! sourced per-instrument rules from a market profile (`NullMarketProfile`/`ProfileRulesSource`),
//! and `UnixNanos` timestamps. None of those four have a successor: `tantra_core` has no rich
//! stateful order type (only the flat `OrderRequest`/`OrderAck`/`FillReport` wire DTOs), and
//! `tantra-mon`'s real surface (confirmed by reading `tantra-mon/src/engine.rs`) is
//! `RiskEngine::{check_order, check_order_fast, check_decision}` operating directly on
//! `OrderRequest` with no market-profile rule-sourcing hook at all.
//!
//! So the ledger row ([`Order`], [`OrderStatus`], local [`OrderType`], [`RejectReason`]) is
//! redefined locally in this file (AGENTS.md's zero-floats policy means it carries
//! `rust_decimal::Decimal`, not `f64`, for quantity/price), and the risk gate calls
//! `RiskEngine::check_order` directly (see [`check_risk`]'s doc for the resulting reduced scope:
//! no per-instrument lot/tick/circuit rules sourced from a market profile, and every submission
//! runs under one fixed, pre-registered SEBI algo id, [`REST_ALGO_ID`], since the REST request
//! body has no algo-id concept of its own).

use std::sync::Arc;

use axum::extract::{Path, State};
use axum::http::StatusCode;
use axum::response::Response;
use serde::{Deserialize, Serialize};
use serde_json::json;
use tantra_core::rust_decimal::Decimal;
use tantra_core::rust_decimal::prelude::ToPrimitive;
use tantra_core::{
    AccountId, AlgoId, ClientOrderId, InstrumentId, Money, OrderSide, Price, Quantity, TimeInForce,
};
use tantra_ledger::AccountRecord as LedgerAccountRecord;
use tantra_ledger::OrderRecord as LedgerOrderRecord;
use tantra_risk::{GlobalState, HaltCause, RiskRefusal};
use tantra_runtime_api::{
    ErrorCode, ErrorDetail, MAX_BASKET_ORDERS, OrderKindDto, OrdersBasketRequest, OrdersQuery,
    OrdersRequest, order_flow::OrderSideDto,
};

use crate::caller::Caller;
use crate::market::{ApiQuery, error, failure, success};
use crate::order_persistence::{ClaimOutcome, claim_key, save_outcome};
use crate::state::AppState;
pub use tantra_runtime_engine::exec::order_ledger::*;

/// Whether an order for `quantity` only closes what is held: positive and no more than the
/// `closable` quantity on its side ([`OrderLedger::closable`]). Resting orders that have not
/// filled hold nothing, so they never make an order closing.
fn is_closing(quantity: Decimal, closable: Decimal) -> bool {
    quantity > Decimal::ZERO && quantity <= closable
}

/// What the shared gate says about its own global halt, read together with its state.
struct GateHalt {
    /// Why the gate halted, when it is halted.
    reason: Option<String>,
    /// What halted it (an operator, or a limit).
    cause: Option<HaltCause>,
}

/// The operator trading-state refusal (ADR 0018 rules 1-2), checked before the instrument and
/// `RiskEngine` rules, or `None` when the order may proceed to them. A closing order goes on
/// under reduce-only, and under a halt the daily-loss limit caused (the gate then decides it
/// again); no order passes an operator's halt. A limit halt is refused with the gate's own
/// reason.
fn state_refusal(
    state: tantra_runtime_api::TradingState,
    halt: &GateHalt,
    closing: bool,
) -> Option<RiskRefusal> {
    match state {
        tantra_runtime_api::TradingState::Active => None,
        tantra_runtime_api::TradingState::Halted
            if closing && halt.cause == Some(HaltCause::DailyLoss) =>
        {
            None
        }
        tantra_runtime_api::TradingState::Halted => Some(RiskRefusal::GlobalHalted {
            reason: match (&halt.reason, halt.cause) {
                (Some(reason), Some(cause)) if cause.is_limit() => reason.clone(),
                _ => "operator halted trading".to_string(),
            },
        }),
        tantra_runtime_api::TradingState::Reducing if closing => None,
        tantra_runtime_api::TradingState::Reducing => Some(RiskRefusal::ReduceOnlyViolation {
            details: "platform is reduce-only; order must reduce an existing opposite position"
                .to_string(),
        }),
    }
}

/// Runs the order-gate risk checks (ADR 0018 decision 7): the operator trading-state rule
/// ([`state_refusal`]), then the instrument-master rule (an unknown instrument is a risk
/// refusal, ADR 0018 rule 3), then the microstructure rules the master carries (lot size, tick
/// size, and the ADR 0018 price collar against the latest live touch), and finally
/// `tantra-mon`'s pre-trade [`tantra_risk::RiskEngine`] (structural validation, SEBI
/// algo-id/OTR, price bands, quantity/notional/loss/rate limits). `now` for the gate is the
/// handlers' wall clock ([`AppState::clock`]), never a quote's time: the gate starts each IST
/// trading day from it, so a quote dated tomorrow must not clear today's losses. Callers hold
/// [`OrderLedger::submission_guard`] around this call and the submission that follows it.
///
/// # Reduced scope vs. the pre-migration design
///
/// The original design sourced these rules from a `RiskStage`/`RiskRequest`/`RiskDecision`
/// facade over a market profile (`NullMarketProfile`/`ProfileRulesSource`). None of those
/// types exist in the current `tantra-mon`; its real surface is
/// `RiskEngine::{check_order, check_order_fast, check_decision}` with no market-profile
/// rule-sourcing hook. The lot/tick/collar rules are therefore evaluated here, against the
/// bar store's own instrument master, and only `RiskEngine`'s built-in checks run through the
/// engine itself.
#[allow(clippy::too_many_arguments)]
async fn check_risk(
    state: &AppState,
    ledger: &OrderLedger,
    instrument_id: &InstrumentId,
    side: OrderSide,
    row_type: &OrderType,
    quantity: Decimal,
    price: Option<Decimal>,
    close_only: bool,
) -> Result<(), ErrorDetail> {
    let now = state.clock.now();
    // A new IST day lifts yesterday's limit halt before the state is read.
    state.risk_engine.roll_to(now);
    // ADR 0018 rules 1-2: the operator trading state is evaluated before anything else, so a
    // halted engine reports why it is closed even for an unknown symbol.
    let closing = is_closing(quantity, ledger.closable(instrument_id, side));
    let (trading_state, halt) = state.risk_engine.read(|e| {
        let (trading_state, reason) = match e.global_state() {
            GlobalState::Active => (tantra_runtime_api::TradingState::Active, None),
            GlobalState::ReduceOnly => (tantra_runtime_api::TradingState::Reducing, None),
            GlobalState::Halted { reason, .. } => (
                tantra_runtime_api::TradingState::Halted,
                Some(reason.clone()),
            ),
        };
        (
            trading_state,
            GateHalt {
                reason,
                cause: e.global_halt_cause(),
            },
        )
    });
    if let Some(refusal) = state_refusal(trading_state, &halt, closing) {
        return Err(refusal_detail(&refusal));
    }
    // A close was sized earlier; if the position changed since, it would open a new one.
    if close_only && !closing {
        return Err(refusal_detail(&RiskRefusal::ReduceOnlyViolation {
            details: "the position changed since this close was requested; it would no longer \
                      only close it"
                .to_string(),
        }));
    }
    // ADR 0018 rule 3: an unknown instrument is a risk refusal, not a 404.
    let instrument = match crate::market::master_get(state, instrument_id).await {
        Ok(Some(instrument)) => instrument,
        Ok(None) => {
            return Err(ErrorDetail::new(
                ErrorCode::RiskInstrumentUnknown,
                format!("order refused by risk: instrument_unknown: {instrument_id}"),
            )
            .with_context(json!({"rule": "instrument_unknown"})));
        }
        Err(detail) => return Err(detail),
    };
    check_lot_and_tick(
        quantity,
        instrument.lot_size(),
        instrument.tick_size(),
        &row_ticks(row_type, price),
    )?;
    // Price collar (ADR 0018 addendum): a market order whose expected touch deviates from the
    // reference (the latest pre-live quote) by more than `price_collar_bps` is refused. Limit
    // orders carry their own price and are exempt; without a configured collar the rule is off.
    let collar_bps = state.risk_engine.read(|e| e.limits().price_collar_bps);
    if let (Some(bps), true) = (collar_bps, matches!(row_type, OrderType::Market)) {
        let reference = reference_price(state, instrument_id).await;
        let touch = state
            .quotes
            .read_quote(instrument_id, None)
            .await
            .ok()
            .flatten();
        let expected = match (side, touch) {
            (OrderSide::Buy, Some(quote)) => Some(quote.ask_price()),
            (OrderSide::Sell, Some(quote)) => Some(quote.bid_price()),
            _ => None,
        };
        let Some(reference) = reference else {
            return Err(ErrorDetail::new(
                ErrorCode::RiskPriceCollar,
                "fill_model l2 requires a reference price",
            )
            .with_context(json!({"rule": "price_collar"})));
        };
        let breached = expected.is_some_and(|expected| {
            // An unusable reference or an overflow refuses the order.
            collar_deviation_bps(reference, expected).is_none_or(|dev| dev > Decimal::from(bps))
        });
        if let (true, Some(expected)) = (breached, expected) {
            return Err(ErrorDetail::new(
                ErrorCode::RiskPriceCollar,
                format!(
                    "order refused by risk: price_collar: expected price {expected} is outside the {bps} bps collar around {reference}"
                ),
            )
            .with_context(json!({
                "rule": "price_collar",
                "expected_price": expected,
                "collar_bps": bps,
            })));
        }
    }
    // The engine's own pre-trade checks (SEBI algo-id/OTR, price bands, quantity/notional/loss
    // and rate limits).
    let order_type = core_order_type(row_type, price)?;
    let valid_qty = Quantity::try_new(quantity)
        .map_err(|e| ErrorDetail::new(ErrorCode::ValidationInvalidRequest, e.to_string()))?;
    // Evaluation-only request (never placed or persisted): a throwaway unique id.
    let request = tantra_core::OrderRequest::with_id(
        uuid::Uuid::new_v4(),
        instrument_id.clone(),
        side,
        order_type,
        valid_qty,
        REST_ALGO_ID,
    );
    // The engine admits an order the caller attests only closes held quantity past reduce-only
    // and past the daily-loss halt (ADR 0008 §3.5).
    let reducing = closing;
    state.risk_engine.with(|engine| {
        let verdict = if reducing {
            engine.check_order_reducing(&request, now)
        } else {
            engine.check_order(&request, now)
        };
        verdict.map_err(|r| refusal_detail(&r))
    })
}

/// The `(field, value)` prices of a row that must sit on the tick grid: the row price (limit or
/// stop trigger), plus a stop-limit's limit.
fn row_ticks(row_type: &OrderType, price: Option<Decimal>) -> Vec<(&'static str, Decimal)> {
    let mut ticks: Vec<(&'static str, Decimal)> = price.map(|p| ("price", p)).into_iter().collect();
    if let OrderType::StopLimit { limit, .. } = row_type {
        ticks.push(("limit", *limit));
    }
    ticks
}

/// Lot-multiple and tick-grid rules shared by placement and modify.
///
/// tantra-runtime gap 0080, plan 0020.
fn check_lot_and_tick(
    quantity: Decimal,
    lot: Decimal,
    tick: Decimal,
    prices: &[(&'static str, Decimal)],
) -> Result<(), ErrorDetail> {
    // Lot size: a quantity must be a whole number of lots.
    if !is_lot_multiple(quantity, lot) {
        return Err(ErrorDetail::new(
            ErrorCode::RiskLotMultipleViolation,
            format!(
                "order refused by risk: lot_multiple: quantity {quantity} is not a multiple of the {lot} lot size"
            ),
        )
        .with_context(json!({"rule": "lot_multiple", "lot": lot.to_f64()})));
    }
    // Tick size: a limit or trigger price must sit on the instrument's tick grid.
    for (field, px) in prices {
        if !on_tick_grid(*px, tick) {
            return Err(ErrorDetail::new(
                ErrorCode::RiskTickSizeViolation,
                format!(
                    "order refused by risk: tick_size: {field} {px} is off the {tick} tick grid"
                ),
            )
            .with_context(json!({
                "rule": "tick_size",
                "field": field,
                "reason": "off_tick",
                "tick": tick.to_f64(),
            })));
        }
    }
    Ok(())
}

/// The canonical core order type of a ledger row (`price` is the row price: the limit for a
/// limit row, the trigger for stops). tantra-runtime gap 0080, plan 0020.
fn core_order_type(
    order_type: &OrderType,
    price: Option<Decimal>,
) -> Result<tantra_core::OrderType, ErrorDetail> {
    let px = |value: Decimal| Price::try_new(value).map_err(|e| invalid(e.to_string()));
    Ok(match order_type {
        OrderType::Market => tantra_core::OrderType::Market,
        OrderType::Limit => tantra_core::OrderType::Limit(px(
            price.ok_or_else(|| invalid("limit orders need price"))?
        )?),
        OrderType::StopMarket { trigger } => tantra_core::OrderType::StopLoss(px(*trigger)?),
        OrderType::StopLimit { trigger, limit } => tantra_core::OrderType::StopLimit {
            trigger: px(*trigger)?,
            limit: px(*limit)?,
        },
    })
}

/// Whether `quantity` is a whole number of `lot`-sized lots.
///
/// Fails closed (runtime gap 0024): a zero lot or an arithmetic overflow refuses the order.
fn is_lot_multiple(quantity: Decimal, lot: Decimal) -> bool {
    quantity.checked_rem(lot).is_some_and(|r| r.is_zero())
}

/// Whether `price` sits on the `tick`-sized grid (a whole number of ticks from zero).
///
/// Fails closed (runtime gap 0024): a zero tick or an arithmetic overflow refuses the order.
fn on_tick_grid(price: Decimal, tick: Decimal) -> bool {
    price.checked_rem(tick).is_some_and(|r| r.is_zero())
}

/// The collar deviation of `price` from `reference`, in basis points (1 bp = 0.01%).
///
/// `None` when the reference is not positive or the arithmetic overflows; callers refuse the
/// order on `None`.
fn collar_deviation_bps(reference: Price, price: Price) -> Option<Decimal> {
    if !reference.is_positive() {
        return None;
    }
    let reference = reference.value();
    let diff = price.value().checked_sub(reference)?.abs();
    diff.checked_div(reference)?
        .checked_mul(Decimal::from(10_000))
}

/// Primes `account`'s paper exchange for a pure market `order`: an exchange that has never seen a
/// bar for the instrument (a fresh account, or no bar posted since start-up) gets one bar at the
/// store's latest touch (sized by the quote, or by the order when the quote has no size), the
/// same quote `check_risk` priced the order against. Without it the
/// exchange refuses the order with `NoMarketPrice` after the route has already accepted it.
async fn prime_market_order(
    state: &AppState,
    account: &tantra_runtime_engine::exec::paper_exchange::PaperAccount,
    order: &Order,
) {
    if !matches!(order.order_type(), OrderType::Market) {
        return;
    }
    let instrument_id = order.instrument_id();
    let Some(quote) = state
        .quotes
        .read_quote(instrument_id, None)
        .await
        .ok()
        .flatten()
    else {
        return;
    };
    let (px, size) = match order.side() {
        OrderSide::Buy => (quote.ask_price(), quote.ask_size()),
        OrderSide::Sell => (quote.bid_price(), quote.bid_size()),
    };
    // A quote with no touch on this side (zero price) is no price.
    if !px.is_positive() {
        return;
    }
    let price = px;
    // A bar-derived store quote carries no size (`bid_qty`/`ask_qty` 0); the touch then absorbs
    // this order, as the route's own price check assumed.
    let volume = if size.is_positive() {
        size
    } else {
        let Ok(volume) = Quantity::try_new(order.quantity()) else {
            return;
        };
        volume
    };
    account.exec.prime_if_unpriced(&tantra_core::Bar {
        instrument: instrument_id.clone(),
        open: price,
        high: price,
        low: price,
        close: price,
        volume,
        timestamp: quote.ts_event().to_datetime(),
        // Quote-derived priming bar: no real bar width; minute is the finest core timeframe.
        interval: tantra_core::Timeframe::M1,
    });
}

/// The price-collar reference: the latest *pre-live* quote, i.e. the bar store's own close
/// (the live store falls back to it until the first live write, and keeps answering from it
/// for the reference even after a live quote has replaced it).
async fn reference_price(state: &AppState, instrument_id: &InstrumentId) -> Option<Price> {
    if let Some(live) = state.live_quotes() {
        return live
            .read_fallback(instrument_id)
            .await
            .ok()
            .flatten()
            .map(|quote| quote.bid_price());
    }
    state
        .quotes
        .read_quote(instrument_id, None)
        .await
        .ok()
        .flatten()
        .map(|quote| quote.bid_price())
}

fn invalid(message: impl Into<String>) -> ErrorDetail {
    ErrorDetail::new(ErrorCode::ValidationInvalidRequest, message)
}

/// Stages a basket of placements atomically in the approval queue; never places directly.
pub(crate) async fn post_orders_basket(
    State(state): State<Arc<AppState>>,
    req: OrdersBasketRequest,
    owner: &str,
) -> Response {
    if let Err(resp) = check_session_for_new_order(&state).await {
        return resp;
    }
    let Some(queue) = &state.approval_queue else {
        return error(
            ErrorDetail::new(
                ErrorCode::ServiceUnavailable,
                "approval queue is not enabled",
            )
            .with_context(json!({"reason": "approval_queue_disabled"})),
        );
    };
    let invalid = |msg: &str, ctx: serde_json::Value| {
        failure(
            StatusCode::UNPROCESSABLE_ENTITY,
            ErrorDetail::new(ErrorCode::ValidationInvalidRequest, msg).with_context(ctx),
        )
    };
    let basket_id = req.basket_id.as_str();
    if basket_id.is_empty()
        || basket_id.len() > 64
        || !basket_id
            .chars()
            .all(|c| c.is_ascii_alphanumeric() || c == '_' || c == '-')
    {
        return invalid(
            "basket_id must be 1-64 chars of [A-Za-z0-9_-]",
            json!({"field": "basket_id"}),
        );
    }
    if req.orders.is_empty() || req.orders.len() > MAX_BASKET_ORDERS {
        return invalid(
            &format!("orders must hold 1 to {MAX_BASKET_ORDERS} placements"),
            json!({"field": "orders", "max": MAX_BASKET_ORDERS}),
        );
    }
    let account = match state.paper_accounts.for_caller(owner) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    let mut seen = std::collections::BTreeSet::new();
    let mut batch = Vec::with_capacity(req.orders.len());
    for (i, order) in req.orders.iter().enumerate() {
        if let Err(detail) = parse_order(order) {
            return invalid(
                &detail.message,
                json!({"index": i, "reason": detail.message}),
            );
        }
        let key = order
            .client_order_id
            .clone()
            .unwrap_or_else(|| format!("{basket_id}-{i}"));
        if !seen.insert(key.clone()) {
            return invalid(
                "duplicate client_order_id within basket",
                json!({"index": i, "field": "client_order_id"}),
            );
        }
        if let Err(detail) = state
            .paper_accounts
            .check_client_order_id(key.as_str(), owner)
        {
            return failure(StatusCode::CONFLICT, detail);
        }
        if account.orders.get(key.as_str()).is_some() {
            return failure(
                StatusCode::CONFLICT,
                ErrorDetail::new(ErrorCode::Conflict, "client_order_id already placed")
                    .with_context(json!({"index": i})),
            );
        }
        // Gap 0065 item 6: the durable ledger also holds keys the in-memory account no longer
        // knows (after a restart). This is an early answer, not the guard: a key claimed between
        // this read and the enqueue, or a settled key (row already deleted), is refused by the
        // claim when its leg is approved.
        if let Some(store) = state.order_ledger_store.as_ref() {
            match store.get(key.as_str()).await {
                Ok(Some(row)) if row.owner == owner => {
                    return failure(
                        StatusCode::CONFLICT,
                        ErrorDetail::new(ErrorCode::Conflict, "client_order_id already placed")
                            .with_context(json!({"index": i})),
                    );
                }
                Ok(Some(_)) => {
                    return failure(
                        StatusCode::CONFLICT,
                        ErrorDetail::new(ErrorCode::Conflict, "client_order_id is already in use")
                            .with_context(json!({"index": i, "reason": "client_order_id_in_use"})),
                    );
                }
                Ok(None) => {}
                Err(e) => {
                    tracing::error!(error = %e, "order ledger lookup failed while staging a basket");
                    return failure(
                        StatusCode::SERVICE_UNAVAILABLE,
                        ErrorDetail::new(
                            ErrorCode::ServiceUnavailable,
                            "order ledger store is unavailable",
                        )
                        .with_context(json!({"reason": "order_ledger_unavailable"})),
                    );
                }
            }
        }
        let mut queued = order.clone();
        queued.client_order_id = Some(key.clone());
        batch.push((key, queued));
    }
    let keys: Vec<String> = batch.iter().map(|(k, _)| k.clone()).collect();
    match crate::approvals::enqueue_batch(&state, queue, batch, owner).await {
        Ok(positions) => success(tantra_runtime_api::order_flow::BasketQueuedResponse {
            status: "queued".to_string(),
            basket_id: req.basket_id,
            queue_ids: keys,
            queue_positions: positions,
        }),
        Err(response) => response,
    }
}

/// A validated `POST /orders` placement (tantra-runtime gap 0080, plan 0020).
struct ParsedOrder {
    instrument_id: InstrumentId,
    side: OrderSide,
    order_type: OrderType,
    quantity: Decimal,
    /// The row price: the trigger for stops, the limit for limit orders, none for market.
    price: Option<Decimal>,
    tif: TimeInForce,
}

fn parse_order(req: &OrdersRequest) -> Result<ParsedOrder, ErrorDetail> {
    let instrument_id = req.instrument_id.clone().ok_or_else(|| {
        ErrorDetail::new(
            ErrorCode::ValidationInvalidRequest,
            "orders need instrument_id",
        )
    })?;
    let side: OrderSide = req
        .side
        .ok_or_else(|| invalid("orders need side buy or sell"))?
        .into();
    let quantity = match req.qty {
        Some(qty) if qty > Decimal::ZERO => qty,
        other => {
            return Err(invalid(format!(
                "orders need a positive qty, got {other:?}"
            )));
        }
    };
    for (name, value) in [
        ("price", req.price),
        ("trigger_price", req.trigger_price),
        ("disclosed_qty", req.disclosed_qty),
    ] {
        if value.is_some_and(|v| v <= Decimal::ZERO) {
            return Err(invalid(format!("{name} must be positive")));
        }
    }
    if req.disclosed_qty.is_some_and(|d| d > quantity) {
        return Err(invalid("disclosed_qty must not exceed qty"));
    }
    match req.variety {
        None | Some(tantra_core::OrderVariety::Regular) => {}
        Some(other) => {
            let name = serde_json::to_value(other)
                .ok()
                .and_then(|v| v.as_str().map(str::to_owned))
                .unwrap_or_default();
            return Err(invalid(format!(
                "variety {name} is not supported on POST /orders (paper ledger); see tantra-runtime gap 0080"
            )));
        }
    }
    let order_type = match req.order_type {
        None | Some(OrderKindDto::Market) => OrderType::Market,
        Some(OrderKindDto::Limit) => {
            if req.trigger_price.is_some() {
                return Err(invalid("limit orders take no trigger_price"));
            }
            OrderType::Limit
        }
        Some(OrderKindDto::StopMarket) => OrderType::StopMarket {
            trigger: req
                .trigger_price
                .or(req.price)
                .ok_or_else(|| invalid("stop_market orders need trigger_price"))?,
        },
        Some(OrderKindDto::StopLimit) => match req.trigger_price {
            Some(trigger) => OrderType::StopLimit {
                trigger,
                limit: req
                    .price
                    .ok_or_else(|| invalid("stop_limit orders need price (the limit)"))?,
            },
            // Legacy wire: a single `price` is both trigger and limit (plan 0005 D1).
            None => {
                let px = req
                    .price
                    .ok_or_else(|| invalid("stop_limit orders need trigger_price or price"))?;
                OrderType::StopLimit {
                    trigger: px,
                    limit: px,
                }
            }
        },
    };
    // The row carries the stop trigger as its `price`, so the collar/tick checks and the wire
    // row see it; a market order carries none.
    let price = match order_type {
        OrderType::Market => None,
        OrderType::Limit => match req.price {
            Some(px) => Some(px),
            None => return Err(invalid("limit orders need price")),
        },
        OrderType::StopMarket { trigger } | OrderType::StopLimit { trigger, .. } => Some(trigger),
    };
    Ok(ParsedOrder {
        instrument_id,
        side,
        order_type,
        quantity,
        price,
        tif: req.tif.map_or(TimeInForce::Day, Into::into),
    })
}

/// The `ErrorCode` a `RiskRefusal` is reported under. The operator-state rules have dedicated
/// codes (ADR 0018); the engine's own refusals map to `RiskMaxNotionalExceeded` when it names
/// the notional rule and `InvalidOrder` for structural invalidity; anything else is a
/// `Conflict` (the request conflicts with the platform's current risk/trading state).
fn refusal_detail(refusal: &RiskRefusal) -> ErrorDetail {
    let code = match refusal {
        RiskRefusal::MaxNotionalExceeded { .. } => ErrorCode::RiskMaxNotionalExceeded,
        RiskRefusal::InvalidOrder { .. } => ErrorCode::ValidationInvalidRequest,
        RiskRefusal::GlobalHalted { .. } => ErrorCode::RiskTradingHalted,
        RiskRefusal::ReduceOnlyViolation { .. } => ErrorCode::RiskReduceOnlyViolation,
        _ => ErrorCode::Conflict,
    };
    ErrorDetail::new(code, format!("order refused by risk: {}", refusal.rule()))
        .with_context(serde_json::to_value(refusal).unwrap_or(serde_json::Value::Null))
}

/// The 422 for a risk refusal. With `record` (the caller supplied the idempotency key) the
/// refusal also becomes a `Rejected` ledger row, so `GET /orders` shows it and a repeat of the
/// key replays this answer; the response itself is unchanged. A keyless refusal has no stable
/// identity (the route placeholder key is shared) and is never recorded.
fn refuse(ledger: &OrderLedger, record: Option<Order>, detail: &ErrorDetail) -> Response {
    if let Some(order) = record {
        ledger.record_refusal(order, detail.clone());
    }
    failure(StatusCode::UNPROCESSABLE_ENTITY, detail.clone())
}

/// Records an approved `POST /orders` placement into the shared ledger repositories the chat
/// portfolio tools read through (docs/gaps/0006 design decision): opens the caller's `rest-api`
/// account on first placement and records the order row under the same idempotency key the REST
/// ledger uses, so `LedgerPortfolioReader` answers the same orders/positions the API routes do.
/// A refusal is deliberately *not* mirrored — the portfolio tools report traded state only.
fn record_into_shared(state: &AppState, account_id: &AccountId, order: &Order) {
    if state.shared_ledger.account(account_id).is_none() {
        state.shared_ledger.record_account(LedgerAccountRecord {
            account_id: account_id.clone(),
            algo_id: Some(AlgoId::from(REST_ALGO_ID)),
            cash: Money::inr(Decimal::ZERO),
            status: "active".to_string(),
            updated_at: order.created_at(),
        });
    }
    state.shared_ledger.record_order(LedgerOrderRecord {
        client_order_id: ClientOrderId::new(uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            order.order_id().as_bytes(),
        )),
        broker_order_id: None,
        algo_id: Some(AlgoId::from(REST_ALGO_ID)),
        account_id: account_id.clone(),
        instrument: order.instrument_id().clone(),
        side: order.side(),
        order_type: match order.order_type() {
            OrderType::Market => tantra_core::OrderType::Market,
            OrderType::Limit => tantra_core::OrderType::Limit(
                order
                    .price()
                    .and_then(|p| Price::try_new(p).ok())
                    .unwrap_or(Price::ZERO),
            ),
            OrderType::StopMarket { trigger } => {
                tantra_core::OrderType::StopLoss(Price::try_new(trigger).unwrap_or(Price::ZERO))
            }
            OrderType::StopLimit { trigger, limit } => tantra_core::OrderType::StopLimit {
                trigger: Price::try_new(trigger).unwrap_or(Price::ZERO),
                limit: Price::try_new(limit).unwrap_or(Price::ZERO),
            },
        },
        time_in_force: order.time_in_force(),
        price: order.price().and_then(|p| Price::try_new(p).ok()),
        quantity: Quantity::try_new(order.quantity()).unwrap_or(Quantity::ZERO),
        filled_quantity: Quantity::try_new(order.filled_qty()).unwrap_or(Quantity::ZERO),
        avg_fill_price: order.avg_fill_price().and_then(|p| Price::try_new(p).ok()),
        status: to_core_status(order.status()),
        created_at: order.created_at(),
        updated_at: order.created_at(),
        product: None,
        variety: None,
        trigger_price: None,
    });
}

/// `Access::Write` (`POST /orders`): approval queue (E5-S4) -> risk stage -> simulator. An
/// approved order is acknowledged with 200 and recorded in the write ledger (E11-S7, ADR 0019
/// decision 3).
///
/// The ledger keys every order by the caller's idempotency key: `client_order_id` when the body
/// carries one, else the route-provided `order_id`. A repeat of a seen key is a duplicate no-op
/// that answers with the first row.
pub(crate) async fn post_orders(
    State(state): State<Arc<AppState>>,
    crate::ApiJson(req): crate::ApiJson<OrdersRequest>,
    order_id: OrderId,
    owner: &str,
) -> Response {
    if let Err(resp) = check_session_for_new_order(&state).await {
        return resp;
    }
    if let Err(detail) = parse_order(&req) {
        return failure(StatusCode::UNPROCESSABLE_ENTITY, detail);
    }

    let account = match state.paper_accounts.for_caller(owner) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };

    // The caller's key when present, else the route's placeholder; a seen key short-circuits
    // with the first row before any gate runs again.
    let ledger_id = req
        .client_order_id
        .as_deref()
        .map(|s| s.to_string())
        .unwrap_or_else(|| order_id.clone());
    if let Err(detail) = state
        .paper_accounts
        .check_client_order_id(ledger_id.as_str(), owner)
    {
        return failure(StatusCode::CONFLICT, detail);
    }
    match first_answer(&account.orders, ledger_id.as_str()) {
        Some(Ok(existing)) => return success(order_json(&existing)),
        Some(Err(refused)) => return refused,
        None => {}
    }

    // E5-S4: If approval queue is enabled, enqueue the order and return 202
    if let Some(queue) = &state.approval_queue {
        // Store the resolved ledger key on the queued request so approval re-processes it under
        // the same key (a keyless order's generated UUID), never a shared constant
        // (`.agents/rules/security-and-secrets.md` §2.3).
        let mut queued = req.clone();
        queued.client_order_id = Some(ledger_id.clone());
        let position =
            match crate::approvals::enqueue(&state, queue, ledger_id.clone(), queued, owner, false)
                .await
            {
                Ok(pos) => pos,
                Err(response) => return response,
            };
        return success(tantra_runtime_api::order_flow::QueuedOrderResponse {
            status: "queued".to_string(),
            queue_position: position,
            message: "Order held in approval queue; awaiting operator approval".to_string(),
        });
    }

    // No approval queue: the same gate as approvals and closes. Its submission guard keeps a
    // second order of this account out until this one is recorded and submitted.
    match gate_and_record(
        &state,
        &account,
        &req,
        ledger_id,
        req.client_order_id.is_some(),
        false,
    )
    .await
    {
        Ok(order) => success(order_json(&order)),
        Err(response) => response,
    }
}

/// The answer already given for `order_id`: its row, or the refusal recorded for it. `None`
/// for a key the ledger has not seen, so a repeat never places the order twice.
fn first_answer(ledger: &OrderLedger, order_id: &str) -> Option<Result<Order, Response>> {
    let existing = ledger.get(order_id)?;
    Some(match ledger.refusal(order_id) {
        Some(detail) => Err(failure(StatusCode::UNPROCESSABLE_ENTITY, detail)),
        None => Ok(existing),
    })
}

pub(crate) fn order_json(order: &Order) -> serde_json::Value {
    serde_json::to_value(order).unwrap_or(serde_json::Value::Null)
}

/// The ledger's rows, serialized under `"orders"`.
#[derive(Serialize)]
struct OrdersListResponse {
    orders: Vec<Order>,
}

/// `GET /orders`: the orders the risk stage approved, oldest first, filtered by `symbol` and
/// `exchange` when given. Unknown query keys are a 422, never silently ignored; the ledger
/// starts empty.
pub(crate) async fn get_orders(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    ApiQuery(query): ApiQuery<OrdersQuery>,
) -> Response {
    let account = match state.paper_accounts.for_caller(&caller.0) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    let orders = account.orders.filter(|order| {
        let symbol_ok = match query.symbol.as_deref() {
            None => true,
            Some(symbol) => order.instrument_id().symbol() == symbol,
        };
        let exchange_ok = match query.exchange.as_deref() {
            None => true,
            Some(exchange) => order.instrument_id().exchange().as_str() == exchange,
        };
        symbol_ok && exchange_ok
    });
    success(OrdersListResponse { orders })
}

/// Largest page of `GET /orders/events`.
const MAX_ORDER_EVENTS_PAGE: usize = 500;

/// `GET /orders/events` query.
#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct OrderEventsQuery {
    /// Cursor: return events with `seq` greater than this (default 0).
    after: Option<u64>,
    /// Page size (default and cap 500).
    limit: Option<usize>,
}

/// `GET /orders/events?after=<seq>`: the caller's own order row changes (submitted, partial and
/// final fills, cancels, rejects) after a cursor, for a live gateway's `drain_events`
/// (gap 0055). Caller-scoped through the paper account; `dropped: true` means the bounded log
/// evicted events the cursor needed, so resync from `GET /orders`.
pub(crate) async fn get_order_events(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    ApiQuery(query): ApiQuery<OrderEventsQuery>,
) -> Response {
    let account = match state.paper_accounts.for_caller(&caller.0) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    let limit = query
        .limit
        .unwrap_or(MAX_ORDER_EVENTS_PAGE)
        .clamp(1, MAX_ORDER_EVENTS_PAGE);
    match account.orders.events_after(query.after.unwrap_or(0), limit) {
        Ok(page) => success(page),
        Err(ahead) => {
            crate::market::unprocessable(invalid(ahead.to_string()).with_context(
                serde_json::json!({"after": ahead.after, "last_seq": ahead.last_seq}),
            ))
        }
    }
}

/// `DELETE /orders/{id}` is never risk-checked and is allowed in every state, including halted:
/// cancelling cannot add exposure. A working ledger row moves to `cancelled`; a terminal row and
/// an unknown id keep their 200 answer so a repeated cancel stays a no-op, not an error.
pub(crate) async fn delete_order(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
) -> Response {
    if let Err(resp) = check_session_for_cancel(&state).await {
        return resp;
    }
    let account = match state.paper_accounts.for_caller(&caller.0) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    // Serialized with placements and `PATCH /orders/{id}`, so a cancel never lands between a
    // modify's venue amend and its ledger amend (tantra-runtime gap 0080, plan 0020).
    let _submission = account.orders.submission_guard().await;
    // Another caller's order does not exist in this caller's ledger -> 200 no-op.
    if account.orders.cancel(id.as_str()) == Some(true) {
        account.exec.cancel(&account.orders, id.as_str());
    }
    success(tantra_runtime_api::order_flow::OrderCancelResponse {
        status: "cancelled".to_string(),
    })
}

/// `POST /orders/cancel-all`: cancels every working order of the caller (same path as
/// [`delete_order`]; never risk-checked, never queued). tantra-runtime gap 0080, plan 0020.
pub(crate) async fn post_cancel_all(
    State(state): State<Arc<AppState>>,
    caller: Caller,
) -> Response {
    if let Err(resp) = check_session_for_cancel(&state).await {
        return resp;
    }
    let account = match state.paper_accounts.for_caller(&caller.0) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    // Serialized with placements and modifies, like `delete_order`.
    let _submission = account.orders.submission_guard().await;
    let mut cancelled = Vec::new();
    for row in account.orders.list() {
        if !is_working(row.status()) {
            continue;
        }
        let id = row.order_id();
        if account.orders.cancel(id) == Some(true) {
            account.exec.cancel(&account.orders, id);
            cancelled.push(id.to_owned());
        }
    }
    success(tantra_runtime_api::order_flow::OrdersCancelAllResponse { cancelled })
}

fn is_working(status: OrderStatus) -> bool {
    matches!(
        status,
        OrderStatus::Submitted | OrderStatus::Accepted | OrderStatus::PartiallyFilled
    )
}

/// `PATCH /orders/{id}`: amends a working order's quantity, limit and/or stop trigger. Risk
/// checked as a modify (never queued); 404 for an unknown id, 409 when the order is not
/// working, 422 for an invalid or refused change. tantra-runtime gap 0080, plan 0020.
pub(crate) async fn patch_order(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
    crate::ApiJson(req): crate::ApiJson<tantra_runtime_api::order_flow::OrderModifyRequest>,
) -> Response {
    if let Err(resp) = check_session_for_new_order(&state).await {
        return resp;
    }
    let account = match state.paper_accounts.for_caller(&caller.0) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    if req.qty.is_none() && req.price.is_none() && req.trigger_price.is_none() {
        return crate::market::unprocessable(invalid("modify needs qty, price or trigger_price"));
    }
    for (name, value) in [
        ("qty", req.qty),
        ("price", req.price),
        ("trigger_price", req.trigger_price),
    ] {
        if value.is_some_and(|v| v <= Decimal::ZERO) {
            return crate::market::unprocessable(invalid(format!("{name} must be positive")));
        }
    }
    let _submission = account.orders.submission_guard().await;
    let Some(row) = account.orders.get(id.as_str()) else {
        return crate::market::error(ErrorDetail::new(ErrorCode::NotFound, "order not found"));
    };
    if !is_working(row.status()) {
        return failure(
            StatusCode::CONFLICT,
            ErrorDetail::new(ErrorCode::Conflict, "order is not working"),
        );
    }
    let old_type = row.order_type();
    // Effective values after the change: the row price is the limit (Limit) or the trigger.
    let (new_type, new_price) = match (old_type, req.price, req.trigger_price) {
        (OrderType::Market, ..) => {
            return crate::market::unprocessable(invalid("market orders cannot be modified"));
        }
        (OrderType::Limit, _, Some(_)) => {
            return crate::market::unprocessable(invalid("limit orders take no trigger_price"));
        }
        (OrderType::Limit, price, None) => (OrderType::Limit, price.or(row.price())),
        (OrderType::StopMarket { .. }, Some(_), _) => {
            return crate::market::unprocessable(invalid("stop_market orders take no price"));
        }
        (OrderType::StopMarket { trigger }, None, new_trigger) => {
            let t = new_trigger.unwrap_or(trigger);
            (OrderType::StopMarket { trigger: t }, Some(t))
        }
        (OrderType::StopLimit { trigger, limit }, new_limit, new_trigger) => {
            let t = new_trigger.unwrap_or(trigger);
            (
                OrderType::StopLimit {
                    trigger: t,
                    limit: new_limit.unwrap_or(limit),
                },
                Some(t),
            )
        }
    };
    let new_qty = req.qty.unwrap_or_else(|| row.quantity());
    if new_qty <= row.filled_qty() {
        return crate::market::unprocessable(invalid("qty must exceed the filled quantity"));
    }
    let instrument = match crate::market::master_get(&state, row.instrument_id()).await {
        Ok(Some(instrument)) => instrument,
        Ok(None) => {
            return crate::market::unprocessable(
                ErrorDetail::new(
                    ErrorCode::RiskInstrumentUnknown,
                    format!(
                        "order refused by risk: instrument_unknown: {}",
                        row.instrument_id()
                    ),
                )
                .with_context(json!({"rule": "instrument_unknown"})),
            );
        }
        Err(detail) => return crate::market::error(detail),
    };
    if let Err(detail) = check_lot_and_tick(
        new_qty,
        instrument.lot_size(),
        instrument.tick_size(),
        &row_ticks(&new_type, new_price),
    ) {
        return crate::market::unprocessable(detail);
    }
    // Risk: the engine sees the resting order and only the changed fields.
    let now = state.clock.now();
    state.risk_engine.roll_to(now);
    let risk = (|| -> Result<(), ErrorDetail> {
        let algo = AlgoId::from(REST_ALGO_ID);
        let snapshot = tantra_risk::RestingOrderSnapshot {
            instrument: row.instrument_id().clone(),
            side: row.side(),
            open_qty: Quantity::try_new(row.quantity() - row.filled_qty())
                .map_err(|e| invalid(e.to_string()))?,
            order_type: core_order_type(&old_type, row.price())?,
            algo_id: algo.clone(),
        };
        let mut modify = tantra_core::ModifyRequest::new(row.instrument_id().clone(), algo);
        modify.client_order_id = Some(ClientOrderId::new(uuid::Uuid::new_v5(
            &uuid::Uuid::NAMESPACE_URL,
            id.as_bytes(),
        )));
        modify.new_qty = req
            .qty
            .map(|q| Quantity::try_new(q).map_err(|e| invalid(e.to_string())))
            .transpose()?;
        modify.new_price = req
            .price
            .map(|p| Price::try_new(p).map_err(|e| invalid(e.to_string())))
            .transpose()?;
        modify.new_trigger_price = req
            .trigger_price
            .map(|p| Price::try_new(p).map_err(|e| invalid(e.to_string())))
            .transpose()?;
        state.risk_engine.with(|engine| {
            engine
                .check_modify(&snapshot, &modify, now)
                .map_err(|r| refusal_detail(&r))
        })
    })();
    if let Err(detail) = risk {
        return crate::market::unprocessable(detail);
    }
    // Venue first, then the ledger row.
    let to_price = |v: Option<Decimal>| v.and_then(|p| Price::try_new(p).ok());
    let to_qty = |v: Option<Decimal>| v.and_then(|q| Quantity::try_new(q).ok());
    match account.exec.amend(
        id.as_str(),
        to_price(req.price),
        to_price(req.trigger_price),
        to_qty(req.qty),
        now,
    ) {
        Ok(()) => {}
        Err(tantra_runtime_engine::exec::paper_exchange::AmendError::NotResting) => {
            return failure(
                StatusCode::CONFLICT,
                ErrorDetail::new(ErrorCode::Conflict, "order is not resting on the venue"),
            );
        }
        Err(e) => {
            return crate::market::unprocessable(invalid(e.to_string()));
        }
    }
    let account_id = account.shared_account_id();
    match account
        .orders
        .amend(id.as_str(), new_type, new_qty, new_price)
    {
        Some(Ok(_)) => {}
        _ => {
            tracing::warn!(order_id = %id, "ledger amend refused after the venue amended (fill race)");
            account
                .exec
                .drain(&account.orders, &account_id, &state.shared_ledger);
            return failure(
                StatusCode::CONFLICT,
                ErrorDetail::new(ErrorCode::Conflict, "order is no longer working"),
            );
        }
    }
    account
        .exec
        .drain(&account.orders, &account_id, &state.shared_ledger);
    match account.orders.get(id.as_str()) {
        Some(order) => success(order_json(&order)),
        None => crate::market::error(ErrorDetail::new(ErrorCode::NotFound, "order not found")),
    }
}

/// `POST /positions/close`: for each instrument with a position, a market order on the closing
/// side for the quantity actually held (filled) and not already being closed by a working
/// order ([`OrderLedger::closable`]); an unfilled resting order holds nothing, so it is not
/// closed here (cancel it). Such an order only reduces the position, so it passes the
/// reduce-only state and the daily-loss halt. Each order takes the `POST /orders` path: held
/// in the approval queue when one is enabled, else risk checked and recorded; a refusal (for
/// example under an operator halt) is returned as is. A close that no longer only closes when
/// it runs, because the position changed meanwhile, is refused. An instrument with nothing closable
/// generates nothing. The body is not read, so there is no filter.
pub(crate) async fn post_close_positions(
    State(state): State<Arc<AppState>>,
    caller: Caller,
) -> Response {
    let account = match state.paper_accounts.for_caller(&caller.0) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    let base_len = account.orders.list().len();
    for (idx, (instrument_id, _net)) in account.orders.positions().into_iter().enumerate() {
        let (side, closable) = match account.orders.closable(&instrument_id, OrderSide::Sell) {
            sell if sell > Decimal::ZERO => (OrderSideDto::Sell, sell),
            _ => (
                OrderSideDto::Buy,
                account.orders.closable(&instrument_id, OrderSide::Buy),
            ),
        };
        if closable <= Decimal::ZERO {
            continue;
        }
        let key = format!(
            "close-{}-{}.{}-{}",
            caller.0,
            instrument_id.symbol(),
            instrument_id.exchange(),
            base_len + idx
        );
        let req = OrdersRequest {
            // The position carries no product: the close is Delivery (core plan 0009).
            product: None,
            instrument_id: Some(instrument_id),
            side: Some(side),
            order_type: Some(OrderKindDto::Market),
            qty: Some(closable),
            price: None,
            tif: None,
            client_order_id: Some(key.clone()),
            trigger_price: None,
            variety: None,
            disclosed_qty: None,
        };
        if let Some(queue) = &state.approval_queue {
            if let Err(response) =
                crate::approvals::enqueue(&state, queue, key.clone(), req, &caller.0, true).await
            {
                return response;
            }
        } else if let Err(response) =
            gate_and_record(&state, &account, &req, key.clone(), false, true).await
        {
            return response;
        }
    }
    success(tantra_runtime_api::order_flow::PositionsCloseResponse {
        status: "closing".to_string(),
    })
}

/// GET /approvals: list pending orders in the approval queue (E5-S4).
pub(crate) async fn get_approval_queue(State(state): State<Arc<AppState>>) -> Response {
    if let Some(queue) = &state.approval_queue {
        crate::approvals::list(&state, queue).await
    } else {
        success(tantra_runtime_api::order_flow::ApprovalQueueResponse { queue: Vec::new() })
    }
}

/// `POST /approvals/{id}/approve`: approve the queued order `id` (404 when it is not pending).
pub(crate) async fn post_approve_order_by_id(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Response {
    approve_with(state, id).await
}

/// Shared tail of the approve routes: pick the request from the queue, then run it through the
/// risk stage bypassing the queue.
async fn approve_with(state: Arc<AppState>, id: String) -> Response {
    if let Some(queue) = &state.approval_queue {
        let picked = match crate::approvals::approve(&state, queue, &id).await {
            Ok(picked) => picked,
            Err(response) => return response,
        };
        if let Some(approved) = picked {
            let req = approved.request;
            // Re-process the approved order through the risk stage BYPASSING the queue. The
            // queued row keeps the caller's idempotency key (ADR 0019 decision 3), so approval
            // records under the same key the client first sent.
            // `post_orders` always stores the ledger key on the queued request; a missing key
            // still gets a unique id rather than a shared constant.
            let order_id = req
                .client_order_id
                .clone()
                .unwrap_or_else(|| uuid::Uuid::new_v4().to_string());
            let response = post_orders_direct(
                state.clone(),
                req,
                order_id,
                &approved.owner,
                approved.close_only,
            )
            .await;
            // A 503 means the order was never placed: give the approval back so it can be
            // retried. A 422 risk refusal is a real outcome and stays consumed.
            if response.status() == StatusCode::SERVICE_UNAVAILABLE
                && let Some(store) = &state.approval_store
            {
                match store.reopen(&id).await {
                    Ok(true) => {}
                    Ok(false) => tracing::error!(
                        queue_id = %id,
                        "approval not reopened after a 503: row was not in the approved state"
                    ),
                    Err(err) => tracing::error!(
                        queue_id = %id, error = %err,
                        "reopening the approval after a 503 failed; it stays consumed"
                    ),
                }
            }
            response
        } else {
            failure(
                StatusCode::NOT_FOUND,
                ErrorDetail::new(
                    ErrorCode::NotFound,
                    "no matching pending order in approval queue",
                ),
            )
        }
    } else {
        error(
            ErrorDetail::new(
                ErrorCode::ServiceUnavailable,
                "approval queue is not enabled",
            )
            .with_context(serde_json::json!({"reason": "approval_queue_disabled"})),
        )
    }
}

/// `GET /orders/{id}`: the ledger row, or 404.
pub(crate) async fn get_order_by_id(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
) -> Response {
    let account = match state.paper_accounts.for_caller(&caller.0) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    match account.orders.get(id.as_str()) {
        Some(order) => success(order_json(&order)),
        None => crate::market::error(ErrorDetail::new(ErrorCode::NotFound, "order not found")),
    }
}

/// `POST /approvals/{id}/reject`: reject the queued order `id` (404 when it is not pending).
pub(crate) async fn post_reject_order_by_id(
    State(state): State<Arc<AppState>>,
    Path(id): Path<String>,
) -> Response {
    reject_with(state, id).await
}

async fn check_session_for_new_order(state: &AppState) -> Result<(), Response> {
    let status = state.session_status.read().await;
    if status.held_by_other {
        return Err(failure(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorDetail::new(
                ErrorCode::SessionHeldByOther,
                "broker session lease is held by another runtime instance",
            ),
        ));
    }
    drop(status);
    if let Some(gw) = &state.session_gateway {
        let allowed = match gw.state() {
            tantra_exec_auth::GatewayState::Active(g) => {
                gw.check_new_order(chrono::Utc::now(), g.epoch).is_ok()
            }
            tantra_exec_auth::GatewayState::RenewFailed(_)
            | tantra_exec_auth::GatewayState::Expired => false,
        };
        if !allowed {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorDetail::new(
                    ErrorCode::ServiceUnavailable,
                    "broker session lease is not active for new orders",
                ),
            ));
        }
    }
    Ok(())
}

async fn check_session_for_cancel(state: &AppState) -> Result<(), Response> {
    let status = state.session_status.read().await;
    if status.held_by_other {
        return Err(failure(
            StatusCode::SERVICE_UNAVAILABLE,
            ErrorDetail::new(
                ErrorCode::SessionHeldByOther,
                "broker session lease is held by another runtime instance",
            ),
        ));
    }
    drop(status);
    if let Some(gw) = &state.session_gateway {
        let allowed = match gw.current_grant() {
            Some(g) => gw.check_cancel(chrono::Utc::now(), g.epoch).is_ok(),
            None => false,
        };
        if !allowed {
            return Err(failure(
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorDetail::new(
                    ErrorCode::ServiceUnavailable,
                    "broker session lease has expired",
                ),
            ));
        }
    }
    Ok(())
}

// Internal version of post_orders that bypasses the approval queue (for approved orders)
async fn post_orders_direct(
    state: Arc<AppState>,
    req: OrdersRequest,
    order_id: OrderId,
    owner: &str,
    close_only: bool,
) -> Response {
    let account = match state.paper_accounts.for_caller(owner) {
        Ok(acct) => acct,
        Err(detail) => return crate::market::error(detail),
    };
    let keyed = req.client_order_id.is_some();
    match gate_and_record(&state, &account, &req, order_id, keyed, close_only).await {
        Ok(order) => success(order_json(&order)),
        Err(response) => response,
    }
}

/// Runs the risk stage for `req` and, when approved, records the order in the ledger. With
/// `record_refusal` a refusal is also recorded as a `Rejected` row (see [`refuse`]). With
/// `close_only` an order that would do more than close what is held now is refused.
async fn gate_and_record(
    state: &AppState,
    account: &tantra_runtime_engine::exec::paper_exchange::PaperAccount,
    req: &OrdersRequest,
    order_id: OrderId,
    record_refusal: bool,
    close_only: bool,
) -> Result<Order, Response> {
    let ParsedOrder {
        instrument_id,
        side,
        order_type,
        quantity,
        price,
        tif,
    } = parse_order(req).map_err(|detail| failure(StatusCode::UNPROCESSABLE_ENTITY, detail))?;
    if let Err(detail) = state
        .paper_accounts
        .check_client_order_id(order_id.as_str(), &account.owner)
    {
        return Err(failure(StatusCode::CONFLICT, detail));
    }
    // Held until the order is recorded and submitted (see `post_orders`).
    let _submission = account.orders.submission_guard().await;
    if let Some(answer) = first_answer(&account.orders, order_id.as_str()) {
        return answer;
    }
    match check_risk(
        state,
        &account.orders,
        &instrument_id,
        side,
        &order_type,
        quantity,
        price,
        close_only,
    )
    .await
    {
        Ok(()) => {
            if let Err(detail) = state
                .paper_accounts
                .claim_client_order_id(order_id.as_str(), &account.owner)
            {
                return Err(failure(StatusCode::CONFLICT, detail));
            }
            let order = Order::new(
                order_id,
                instrument_id,
                side,
                order_type,
                quantity,
                price,
                tif,
                state.clock.now(),
            )
            .with_product(req.product.unwrap_or(tantra_core::Product::Delivery))
            .with_status(OrderStatus::Submitted);
            // The key is stored before the order reaches the venue (plan 0018 B2).
            match claim_key(state, &account.owner, &order, None).await {
                ClaimOutcome::Claimed => {}
                ClaimOutcome::Replay(r) | ClaimOutcome::Conflict(r) => return Err(r),
                ClaimOutcome::Unavailable(r) => {
                    // Free the in-memory claim so a retry (or another owner) is not blocked.
                    state
                        .paper_accounts
                        .release_client_order_ids(&account.owner, &[order.order_id().to_string()]);
                    return Err(r);
                }
            }
            let account_id = account.shared_account_id();
            account.orders.record(order.clone());
            record_into_shared(state, &account_id, &order);
            prime_market_order(state, account, &order).await;
            account.exec.submit(
                &account.orders,
                &account_id,
                &state.shared_ledger,
                order.clone(),
            );
            let placed = account.orders.get(order.order_id()).unwrap_or(order);
            save_outcome(state, &account.owner, &placed, None).await;
            Ok(placed)
        }
        Err(detail) => {
            if record_refusal
                && let Err(conflict) = state
                    .paper_accounts
                    .claim_client_order_id(order_id.as_str(), &account.owner)
            {
                return Err(failure(StatusCode::CONFLICT, conflict));
            }
            let record = record_refusal.then(|| {
                Order::new(
                    order_id,
                    instrument_id,
                    side,
                    order_type,
                    quantity,
                    price,
                    tif,
                    state.clock.now(),
                )
                .with_product(req.product.unwrap_or(tantra_core::Product::Delivery))
            });
            if let Some(order) = &record {
                match claim_key(state, &account.owner, order, Some(&detail)).await {
                    ClaimOutcome::Claimed => {}
                    ClaimOutcome::Replay(r) | ClaimOutcome::Conflict(r) => return Err(r),
                    // A refusal the server could not record is not a first answer it can
                    // repeat: a later retry could place the order. Refuse with 503 instead.
                    ClaimOutcome::Unavailable(r) => {
                        state.paper_accounts.release_client_order_ids(
                            &account.owner,
                            &[order.order_id().to_string()],
                        );
                        return Err(r);
                    }
                }
            }
            Err(refuse(&account.orders, record, &detail))
        }
    }
}

async fn reject_with(state: Arc<AppState>, id: String) -> Response {
    if let Some(queue) = &state.approval_queue {
        let rejected = match crate::approvals::reject(&state, queue, &id).await {
            Ok(rejected) => rejected,
            Err(response) => return response,
        };
        if rejected {
            success(tantra_runtime_api::order_flow::ApprovalRejectResponse {
                status: "rejected".to_string(),
                message: "Order rejected by operator".to_string(),
            })
        } else {
            failure(
                StatusCode::NOT_FOUND,
                ErrorDetail::new(
                    ErrorCode::NotFound,
                    "no matching pending order in approval queue",
                ),
            )
        }
    } else {
        error(
            ErrorDetail::new(
                ErrorCode::ServiceUnavailable,
                "approval queue is not enabled",
            )
            .with_context(serde_json::json!({"reason": "approval_queue_disabled"})),
        )
    }
}
