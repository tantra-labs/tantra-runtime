//! Restart recovery for the order state machine (`tantra-runtime` gap 0052).
//!
//! [`restore_oms`] rebuilds a `tantra_ledger::oms::OrderStateMachine` from
//! the `orders` and `fills` tables after a restart. Each restored entry carries
//! the `trade_id` of every persisted fill in `exec_ids`, so a fill the broker
//! replays after the restart is a `FillOutcome::Duplicate` instead of being
//! applied twice. It also returns one [`KnownOrderSeed`] per order with a
//! broker order id, for `ReconcilingStream::seed_known` on the matching
//! account's stream.
//!
//! Restored orders are the open ones (`pending_new`, `new`,
//! `partially_filled`) plus terminal orders updated at or after a caller
//! supplied cutoff (typically the start of the trading session), so a replayed
//! final fill on a just-filled order also dedupes. The count is bounded:
//! exceeding `max_orders` fails closed with [`OmsRestoreError::TooManyOrders`].

use crate::fills::{FillStoreError, PersistedFill, select_fills_for_order};
use crate::orders::{OrderStoreError, PersistedOrder, SELECT_ORDERS};
use crate::{Database, with_executor};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use std::collections::BTreeSet;
use tantra_core::{ClientOrderId, FeeBreakdown, Money, OrderStatus, Price, Quantity};
use tantra_ledger::oms::{
    OrderEntry, OrderEntryParts, OrderStateMachine, TransitionError, platform_order_id,
};
use thiserror::Error;

/// Default bound on the number of orders [`restore_oms`] loads.
pub const DEFAULT_MAX_RESTORED_ORDERS: usize = 16_384;

/// Errors from [`restore_oms`]. Unreadable rows fail closed: a partially
/// restored OMS would silently re-apply fills for the orders it dropped.
#[derive(Debug, Error)]
pub enum OmsRestoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// Order store error.
    #[error(transparent)]
    Orders(#[from] OrderStoreError),
    /// Fill store error.
    #[error(transparent)]
    Fills(#[from] FillStoreError),
    /// More orders qualify for restore than the caller's bound.
    #[error("more than {limit} orders qualify for OMS restore")]
    TooManyOrders {
        /// The bound that was exceeded.
        limit: usize,
    },
    /// A persisted order row has a column that does not parse.
    #[error("order {client_order_id}: unreadable `{field}` column")]
    CorruptOrder {
        /// Client order id as stored.
        client_order_id: String,
        /// The offending column.
        field: &'static str,
    },
    /// Persisted columns parse but do not form a consistent order entry.
    #[error("order {client_order_id}: inconsistent order entry: {detail}")]
    InconsistentOrder {
        /// Client order id as stored.
        client_order_id: String,
        /// Underlying rejection detail.
        detail: String,
    },
    /// The state machine refused a restored entry.
    #[error("cannot register restored order: {0}")]
    Register(#[from] TransitionError),
}

/// What `ReconcilingStream::seed_known` needs for one restored order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct KnownOrderSeed {
    /// Account (the order's `client_id`) whose stream this seed belongs to.
    pub account: String,
    /// Broker-assigned order id (the `seed_known` key).
    pub broker_order_id: String,
    /// The order's client order id.
    pub client_order_id: ClientOrderId,
    /// Lifecycle status as restored into the OMS.
    pub status: OrderStatus,
    /// Cumulative filled quantity.
    pub filled: Quantity,
    /// Volume-weighted average fill price, if any fill exists.
    pub average_price: Option<Price>,
    /// Stored SEBI algo id; may be empty for legacy rows.
    pub algo_id: String,
}

/// Result of [`restore_oms`].
#[derive(Debug, Clone)]
pub struct RestoredOms {
    /// Order state machine holding every restored order.
    pub oms: OrderStateMachine,
    /// One seed per restored order that has a broker order id, in row order.
    pub seeds: Vec<KnownOrderSeed>,
    /// Orders still `pending_new` with no broker order id, with their account
    /// (`client_id`): the broker may or may not have accepted them.
    pub unacknowledged: Vec<(ClientOrderId, String)>,
    /// Restored fills whose `fee_breakdown_json` did not parse as a
    /// [`FeeBreakdown`]; their fees are missing from `total_fees` /
    /// `total_commission`. Dedupe and quantities are unaffected.
    pub fills_without_fee_breakdown: usize,
}

impl RestoredOms {
    /// Seeds for one account's broker stream.
    pub fn seeds_for<'a>(&'a self, account: &'a str) -> impl Iterator<Item = &'a KnownOrderSeed> {
        self.seeds.iter().filter(move |s| s.account == account)
    }
}

/// Rebuild the OMS and stream seeds from persisted orders and fills.
///
/// Loads open orders plus terminal orders with `updated_at >= terminal_since`,
/// at most `max_orders` of them.
///
/// # Errors
/// [`OmsRestoreError::TooManyOrders`] past the bound,
/// [`OmsRestoreError::CorruptOrder`] for an unreadable row, and database
/// errors.
pub async fn restore_oms(
    db: &Database,
    terminal_since: DateTime<Utc>,
    max_orders: usize,
) -> Result<RestoredOms, OmsRestoreError> {
    let rows = select_restorable(db, terminal_since, max_orders).await?;
    let mut restored = RestoredOms {
        oms: OrderStateMachine::new(),
        seeds: Vec::new(),
        unacknowledged: Vec::new(),
        fills_without_fee_breakdown: 0,
    };
    for row in rows {
        let fills = select_fills_for_order(db, &row.client_order_id).await?;
        let entry = restore_entry(&row, &fills, &mut restored.fills_without_fee_breakdown)?;
        if let Some(broker_order_id) = row.broker_order_id.clone() {
            restored.seeds.push(KnownOrderSeed {
                account: row.client_id.clone(),
                broker_order_id,
                client_order_id: entry.client_order_id(),
                status: entry.state(),
                filled: entry.filled_quantity(),
                average_price: entry.avg_fill_price(),
                algo_id: row.algo_id.clone(),
            });
        } else if entry.state() == OrderStatus::PendingNew {
            restored
                .unacknowledged
                .push((entry.client_order_id(), row.client_id.clone()));
        }
        let cid = entry.client_order_id();
        let is_terminal = entry.is_terminal();
        restored.oms.register_order(entry)?;
        if !is_terminal {
            if let Some(cancel_at) = row.cancel_requested_at.as_deref() {
                let parsed = DateTime::parse_from_rfc3339(cancel_at)
                    .map(|dt| dt.with_timezone(&Utc))
                    .map_err(|_| OmsRestoreError::CorruptOrder {
                        client_order_id: row.client_order_id.clone(),
                        field: "cancel_requested_at",
                    })?;
                restored.oms.request_cancel(&cid, parsed).map_err(|e| {
                    OmsRestoreError::InconsistentOrder {
                        client_order_id: row.client_order_id.clone(),
                        detail: e.to_string(),
                    }
                })?;
            }
            if let Some(replace_qty_str) = row.pending_replace_qty.as_deref() {
                let dec: Decimal =
                    replace_qty_str
                        .parse()
                        .map_err(|_| OmsRestoreError::CorruptOrder {
                            client_order_id: row.client_order_id.clone(),
                            field: "pending_replace_qty",
                        })?;
                let qty = Quantity::try_new(dec).map_err(|_| OmsRestoreError::CorruptOrder {
                    client_order_id: row.client_order_id.clone(),
                    field: "pending_replace_qty",
                })?;
                restored.oms.request_replace(&cid, qty).map_err(|e| {
                    OmsRestoreError::InconsistentOrder {
                        client_order_id: row.client_order_id.clone(),
                        detail: e.to_string(),
                    }
                })?;
            }
        }
    }
    Ok(restored)
}

async fn select_restorable(
    db: &Database,
    terminal_since: DateTime<Utc>,
    max_orders: usize,
) -> Result<Vec<PersistedOrder>, OmsRestoreError> {
    // Fetch one past the bound to detect overflow without a COUNT query.
    let fetch = i64::try_from(max_orders.saturating_add(1)).unwrap_or(i64::MAX);
    let sql = format!(
        "{SELECT_ORDERS} WHERE status IN ('pending_new', 'new', 'partially_filled') \
         OR updated_at >= $1 ORDER BY id ASC LIMIT $2"
    );
    let rows = with_executor!(db, |ex| {
        sqlx::query(&sql)
            .bind(terminal_since)
            .bind(fetch)
            .fetch_all(ex)
            .await?
            .iter()
            .map(PersistedOrder::from_row)
            .collect::<Result<Vec<_>, sqlx::Error>>()
    })?;
    if rows.len() > max_orders {
        return Err(OmsRestoreError::TooManyOrders { limit: max_orders });
    }
    Ok(rows)
}

fn restore_entry(
    row: &PersistedOrder,
    fills: &[PersistedFill],
    unparsed_fees: &mut usize,
) -> Result<OrderEntry, OmsRestoreError> {
    let corrupt = |field| OmsRestoreError::CorruptOrder {
        client_order_id: row.client_order_id.clone(),
        field,
    };
    let uuid = row
        .client_order_id_uuid()
        .ok_or_else(|| corrupt("client_order_id"))?;
    let stored_status = row.status().ok_or_else(|| corrupt("status"))?;
    let target: Decimal = row.quantity.parse().map_err(|_| corrupt("quantity"))?;
    let filled: Decimal = row
        .filled_quantity
        .parse()
        .map_err(|_| corrupt("filled_quantity"))?;
    let target_quantity = Quantity::try_new(target).map_err(|_| corrupt("quantity"))?;
    let filled_quantity = Quantity::try_new(filled).map_err(|_| corrupt("filled_quantity"))?;
    let avg_fill_price = match row.avg_fill_price.as_deref() {
        None => None,
        Some(s) => {
            let d: Decimal = s.parse().map_err(|_| corrupt("avg_fill_price"))?;
            Some(Price::try_new(d).map_err(|_| corrupt("avg_fill_price"))?)
        }
    };

    let (total_fees, total_commission) = restore_fees(fills, unparsed_fees);
    let client_order_id = ClientOrderId::from_uuid(uuid);
    OrderEntry::restore(OrderEntryParts {
        client_order_id,
        client_order_uuid: uuid,
        order_id: platform_order_id(uuid),
        state: derive_state(stored_status, filled, target),
        target_quantity,
        filled_quantity,
        created_at: row.created_at,
        updated_at: row.updated_at,
        avg_fill_price,
        total_fees,
        total_commission,
        exec_ids: fills
            .iter()
            .map(|f| f.trade_id.clone())
            .collect::<BTreeSet<_>>(),
        spec: None,
    })
    .map_err(|e| OmsRestoreError::InconsistentOrder {
        client_order_id: row.client_order_id.clone(),
        detail: e.to_string(),
    })
}

/// `FillStore::insert` promotes an order to `filled` but never records
/// `partially_filled`, so the fill aggregate decides between the two for
/// open orders. Terminal statuses are kept as stored.
fn derive_state(stored: OrderStatus, filled: Decimal, target: Decimal) -> OrderStatus {
    if stored.is_terminal() || filled <= Decimal::ZERO {
        stored
    } else if filled >= target {
        OrderStatus::Filled
    } else {
        OrderStatus::PartiallyFilled
    }
}

fn restore_fees(fills: &[PersistedFill], unparsed: &mut usize) -> (Money, Money) {
    let mut fees = Money::zero_inr();
    let mut commission = Money::zero_inr();
    for fill in fills {
        let sums = serde_json::from_str::<FeeBreakdown>(&fill.fee_breakdown_json)
            .ok()
            .and_then(|b| {
                let total = fees.checked_add(b.total().ok()?).ok()?;
                let brokerage = commission.checked_add(b.brokerage).ok()?;
                Some((total, brokerage))
            });
        match sums {
            Some((f, c)) => {
                fees = f;
                commission = c;
            }
            None => *unparsed += 1,
        }
    }
    (fees, commission)
}
