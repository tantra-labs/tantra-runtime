//! Trade execution persistence: idempotent fill ingestion keyed on
//! `trade_id` with atomic, exact-decimal aggregation of the owning order's
//! `filled_quantity` / `avg_fill_price` inside the same transaction.

use crate::orders::{parse_side, side_str};
use crate::{Database, numeric_param, with_executor};
use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
use sqlx::Row;
use std::str::FromStr;
use tantra_core::{
    Exchange, FeeBreakdown, FillReport, InstrumentId, OrderSide, Price, Product, Quantity,
};
use thiserror::Error;

/// Fill store errors.
#[derive(Debug, Error)]
pub enum FillStoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// No fill matched the lookup key.
    #[error("fill not found: {0}")]
    NotFound(String),
    /// The trade id is already stored against a different order.
    #[error("trade id {trade_id} already belongs to order {existing_order}, not {incoming_order}")]
    TradeIdConflict {
        /// The conflicting trade id.
        trade_id: String,
        /// Client order id the stored fill belongs to.
        existing_order: String,
        /// Client order id of the rejected fill.
        incoming_order: String,
    },
    /// A stored fill has a column that does not parse.
    #[error("fill {trade_id}: unreadable `{field}` column")]
    Corrupt {
        /// Trade id of the unreadable fill.
        trade_id: String,
        /// The offending column.
        field: &'static str,
    },
}

/// Canonical SELECT projecting DECIMAL columns as TEXT (identical decoding
/// on PostgreSQL and SQLite).
const SELECT_FILLS: &str = "SELECT id, trade_id, client_order_id, broker_order_id, \
     instrument, side, \
     CAST(quantity AS TEXT) AS quantity, \
     CAST(price AS TEXT) AS price, \
     fee_breakdown_json, algo_id, client_id, executed_at, created_at, source, product \
     FROM fills";

/// Persisted fill row with typed accessors.
#[derive(Debug, Clone, PartialEq)]
pub struct PersistedFill {
    /// Surrogate row ID.
    pub id: i64,
    /// Unique execution (trade) ID — the domain `FillReport::fill_id`.
    pub trade_id: String,
    /// Client order UUID the fill belongs to (string form).
    pub client_order_id: String,
    /// Broker order ID at execution time.
    pub broker_order_id: Option<String>,
    /// Canonical instrument string `EXCHANGE:SYMBOL`.
    pub instrument: String,
    /// Canonical side: `buy` / `sell`.
    pub side: String,
    /// Executed quantity (exact decimal string).
    pub quantity: String,
    /// Execution price (exact decimal string).
    pub price: String,
    /// Statutory fee breakdown persisted as a JSON document.
    pub fee_breakdown_json: String,
    /// SEBI algo ID.
    pub algo_id: String,
    /// Client / account ID.
    pub client_id: String,
    /// Execution timestamp.
    pub executed_at: DateTime<Utc>,
    /// Insertion timestamp.
    pub created_at: DateTime<Utc>,
    /// Provenance: `stream`, `reconciled` or `reconciled_estimate`.
    pub source: String,
    /// Product storage token; `None` for fills stored before migration 027, read as delivery.
    pub product: Option<String>,
}

/// Stable storage string for an event source.
pub fn fill_source_str(s: tantra_exec_core::EventSource) -> &'static str {
    match s {
        tantra_exec_core::EventSource::Stream => "stream",
        tantra_exec_core::EventSource::Reconciled => "reconciled",
        tantra_exec_core::EventSource::ReconciledEstimate => "reconciled_estimate",
    }
}

/// Stable storage string for a product.
pub fn fill_product_str(p: Product) -> &'static str {
    match p {
        Product::Delivery => "delivery",
        Product::Intraday => "intraday",
        Product::Normal => "normal",
        Product::Mtf => "mtf",
        Product::CoverOrder => "cover_order",
        Product::BracketOrder => "bracket_order",
    }
}

fn parse_product(s: &str) -> Option<Product> {
    Some(match s {
        "delivery" => Product::Delivery,
        "intraday" => Product::Intraday,
        "normal" => Product::Normal,
        "mtf" => Product::Mtf,
        "cover_order" => Product::CoverOrder,
        "bracket_order" => Product::BracketOrder,
        _ => return None,
    })
}

impl PersistedFill {
    /// Map a query row (any sqlx backend) into a `PersistedFill`.
    pub(crate) fn from_row<R>(row: &R) -> Result<Self, sqlx::Error>
    where
        R: sqlx::Row,
        for<'a> &'a str: sqlx::ColumnIndex<R>,
        i64: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
        String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
        Option<String>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
        DateTime<Utc>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    {
        Ok(Self {
            id: row.try_get("id")?,
            trade_id: row.try_get("trade_id")?,
            client_order_id: row.try_get("client_order_id")?,
            broker_order_id: row.try_get("broker_order_id")?,
            instrument: row.try_get("instrument")?,
            side: row.try_get("side")?,
            quantity: row.try_get("quantity")?,
            price: row.try_get("price")?,
            fee_breakdown_json: row.try_get("fee_breakdown_json")?,
            algo_id: row.try_get("algo_id")?,
            client_id: row.try_get("client_id")?,
            executed_at: row.try_get("executed_at")?,
            created_at: row.try_get("created_at")?,
            source: row.try_get("source")?,
            product: row.try_get("product")?,
        })
    }

    /// Executed quantity as an exact decimal.
    pub fn quantity(&self) -> Decimal {
        self.quantity.parse().unwrap_or(Decimal::ZERO)
    }

    /// Execution price as an exact decimal.
    pub fn price(&self) -> Decimal {
        self.price.parse().unwrap_or(Decimal::ZERO)
    }

    /// Typed fill side.
    pub fn side(&self) -> Option<OrderSide> {
        parse_side(&self.side)
    }
}

/// Fetch every fill persisted for an order, ordered by insertion.
pub(crate) async fn select_fills_for_order(
    db: &Database,
    client_order_id: &str,
) -> Result<Vec<PersistedFill>, FillStoreError> {
    with_executor!(db, |ex| {
        sqlx::query(&format!(
            "{SELECT_FILLS} WHERE client_order_id = $1 ORDER BY id ASC"
        ))
        .bind(client_order_id)
        .fetch_all(ex)
        .await?
        .iter()
        .map(PersistedFill::from_row)
        .collect::<Result<Vec<_>, sqlx::Error>>()
    })
    .map_err(Into::into)
}

/// Trade execution repository over either sqlx backend.
#[derive(Debug, Clone)]
pub struct FillStore {
    db: Database,
}

impl FillStore {
    /// Create a store bound to a database handle (pool is shared cheaply).
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }

    /// Idempotent fill ingestion keyed on `trade_id` (`FillReport::fill_id`).
    ///
    /// Inside one transaction: insert the fill (`ON CONFLICT DO NOTHING`,
    /// re-reading the winner on races), then recompute the owning order's
    /// `filled_quantity` and volume-weighted `avg_fill_price` exactly in
    /// `rust_decimal` (no floating-point), promoting the order to `filled`
    /// when the aggregate reaches the requested quantity.
    pub async fn insert(
        &self,
        fill: &FillReport,
        fee_breakdown_json: &str,
        ts: DateTime<Utc>,
    ) -> Result<PersistedFill, FillStoreError> {
        self.insert_sourced(
            fill,
            fee_breakdown_json,
            ts,
            tantra_exec_core::EventSource::Stream,
        )
        .await
    }

    /// Count stored fills with the given provenance.
    pub async fn count_by_source(
        &self,
        source: tantra_exec_core::EventSource,
    ) -> Result<i64, FillStoreError> {
        let n = with_executor!(&self.db, |ex| {
            let row = sqlx::query("SELECT COUNT(*) AS n FROM fills WHERE source = $1")
                .bind(fill_source_str(source))
                .fetch_one(ex)
                .await?;
            row.try_get::<i64, _>("n")
        })?;
        Ok(n)
    }

    /// Like [`Self::insert`], recording the fill's provenance.
    pub async fn insert_sourced(
        &self,
        fill: &FillReport,
        fee_breakdown_json: &str,
        ts: DateTime<Utc>,
        source: tantra_exec_core::EventSource,
    ) -> Result<PersistedFill, FillStoreError> {
        let incoming = fill.client_order_id.to_string();
        if let Some(existing) = self.get_by_trade_id(&fill.fill_id).await? {
            return same_order(existing, &fill.fill_id, &incoming);
        }
        let by_trade_id = format!("{SELECT_FILLS} WHERE trade_id = $1");
        with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            // Idempotency re-check inside the transaction absorbs racers.
            let existing = sqlx::query(&by_trade_id)
                .bind(&fill.fill_id)
                .fetch_optional(&mut *tx)
                .await?;
            if let Some(row) = existing {
                let persisted = PersistedFill::from_row(&row)?;
                tx.commit().await?;
                return same_order(persisted, &fill.fill_id, &incoming);
            }
            let (qty_param, price_param) = (numeric_param(&self.db, 6), numeric_param(&self.db, 7));
            let insert_sql = format!(
                "INSERT INTO fills (
                     trade_id, client_order_id, broker_order_id, instrument, side,
                     quantity, price, fee_breakdown_json, algo_id, client_id,
                     executed_at, created_at, source, product
                 ) VALUES ($1, $2, $3, $4, $5, {qty_param}, {price_param}, $8, $9, $10, $11, $12, $13, $14)
                 ON CONFLICT (trade_id) DO NOTHING"
            );
            sqlx::query(&insert_sql)
                .bind(&fill.fill_id)
                .bind(fill.client_order_id.to_string())
                .bind(&fill.order_id)
                .bind(fill.instrument.to_string())
                .bind(side_str(fill.side))
                .bind(fill.quantity.value().to_string())
                .bind(fill.price.value().to_string())
                .bind(fee_breakdown_json)
                .bind(fill.algo_id.as_str())
                .bind(fill.client_id_str())
                .bind(fill.timestamp)
                .bind(ts)
                .bind(fill_source_str(source))
                .bind(fill_product_str(fill.product))
                .execute(&mut *tx)
                .await?;

            // A racer may have stored this trade id for another order: leave
            // every order untouched in that case (the transaction rolls back).
            let row = sqlx::query(&by_trade_id)
                .bind(&fill.fill_id)
                .fetch_one(&mut *tx)
                .await?;
            let persisted = same_order(PersistedFill::from_row(&row)?, &fill.fill_id, &incoming)?;

            // Recompute the owning order's aggregates exactly in Decimal.
            let cid = fill.client_order_id.to_string();
            let agg_rows = sqlx::query(
                "SELECT CAST(quantity AS TEXT) AS quantity, CAST(price AS TEXT) AS price
                 FROM fills WHERE client_order_id = $1",
            )
            .bind(&cid)
            .fetch_all(&mut *tx)
            .await?;
            let mut total_qty = Decimal::ZERO;
            let mut total_notional = Decimal::ZERO;
            for row in &agg_rows {
                let q: Decimal = row
                    .try_get::<String, _>("quantity")?
                    .parse()
                    .unwrap_or(Decimal::ZERO);
                let p: Decimal = row
                    .try_get::<String, _>("price")?
                    .parse()
                    .unwrap_or(Decimal::ZERO);
                total_qty += q;
                total_notional += q * p;
            }
            let avg: Option<Decimal> = if total_qty > Decimal::ZERO {
                Some(total_notional / total_qty)
            } else {
                None
            };

            let ord = sqlx::query("SELECT CAST(quantity AS TEXT) AS quantity, status FROM orders WHERE client_order_id = $1")
                .bind(&cid)
                .fetch_optional(&mut *tx)
                .await?;
            if let Some(order) = ord {
                let order_qty: Decimal = order
                    .try_get::<String, _>("quantity")?
                    .parse()
                    .unwrap_or(Decimal::ZERO);
                let status: String = order.try_get("status")?;
                // A fill can land before the ack, so `pending_new` promotes too.
                let promote = total_qty >= order_qty
                    && matches!(status.as_str(), "pending_new" | "new" | "partially_filled");
                let new_status: &str = if promote { "filled" } else { &status };
                let (filled_param, avg_param) =
                    (numeric_param(&self.db, 1), numeric_param(&self.db, 2));
                let update_sql = format!(
                    "UPDATE orders
                     SET filled_quantity = {filled_param}, avg_fill_price = {avg_param}, status = $3, updated_at = $4
                     WHERE client_order_id = $5"
                );
                sqlx::query(&update_sql)
                    .bind(total_qty.to_string())
                    .bind(avg.map(|a| a.to_string()))
                    .bind(new_status)
                    .bind(ts)
                    .bind(&cid)
                    .execute(&mut *tx)
                    .await?;
            }

            tx.commit().await?;
            Ok(persisted)
        })
    }

    /// Fills of `account`'s orders that its portfolio event log lacks, oldest first.
    pub async fn missing_from_portfolio_log(
        &self,
        account: &str,
        scope: &str,
        after_id: i64,
        limit: u32,
    ) -> Result<Vec<(i64, FillReport)>, FillStoreError> {
        const MISSING_SQL: &str = "SELECT f.id AS id, f.trade_id AS trade_id, f.client_order_id AS client_order_id, \
             f.broker_order_id AS broker_order_id, f.instrument AS instrument, f.side AS side, \
             CAST(f.quantity AS TEXT) AS quantity, CAST(f.price AS TEXT) AS price, \
             f.fee_breakdown_json AS fee_breakdown_json, f.algo_id AS algo_id, \
             f.client_id AS client_id, f.executed_at AS executed_at, f.created_at AS created_at, f.source AS source, f.product AS product \
             FROM fills f JOIN orders o ON o.client_order_id = f.client_order_id \
             WHERE o.client_id = $1 AND f.id > $2 AND NOT EXISTS (\
               SELECT 1 FROM portfolio_events e \
               WHERE e.scope = $3 AND e.event_key = f.client_order_id || ':' || f.trade_id) \
             ORDER BY f.id ASC LIMIT $4";
        let rows = with_executor!(&self.db, |ex| {
            sqlx::query(MISSING_SQL)
                .bind(account)
                .bind(after_id)
                .bind(scope)
                .bind(i64::from(limit))
                .fetch_all(ex)
                .await?
                .iter()
                .map(PersistedFill::from_row)
                .collect::<Result<Vec<_>, sqlx::Error>>()
        })?;
        rows.into_iter()
            .map(|row| {
                let id = row.id;
                to_fill_report(row, account).map(|r| (id, r))
            })
            .collect()
    }

    /// Look up a fill by its unique trade ID.
    pub async fn get_by_trade_id(
        &self,
        trade_id: &str,
    ) -> Result<Option<PersistedFill>, FillStoreError> {
        let row = with_executor!(&self.db, |ex| {
            sqlx::query(&format!("{SELECT_FILLS} WHERE trade_id = $1"))
                .bind(trade_id)
                .fetch_optional(ex)
                .await?
                .as_ref()
                .map(PersistedFill::from_row)
                .transpose()
        })?;
        Ok(row)
    }
}

/// Return `existing` only when it belongs to the incoming order.
fn same_order(
    existing: PersistedFill,
    trade_id: &str,
    incoming: &str,
) -> Result<PersistedFill, FillStoreError> {
    if existing.client_order_id == incoming {
        Ok(existing)
    } else {
        Err(FillStoreError::TradeIdConflict {
            trade_id: trade_id.to_string(),
            existing_order: existing.client_order_id,
            incoming_order: incoming.to_string(),
        })
    }
}

/// Rebuild the domain fill from a stored row; any unparseable field is `Corrupt`.
fn to_fill_report(row: PersistedFill, account: &str) -> Result<FillReport, FillStoreError> {
    let corrupt = |field| FillStoreError::Corrupt {
        trade_id: row.trade_id.clone(),
        field,
    };
    let uuid =
        uuid::Uuid::parse_str(&row.client_order_id).map_err(|_| corrupt("client_order_id"))?;
    let (exchange, symbol) = row
        .instrument
        .split_once(':')
        .ok_or_else(|| corrupt("instrument"))?;
    let exchange = Exchange::from_str(exchange).map_err(|_| corrupt("instrument"))?;
    let instrument = InstrumentId::try_new(exchange, symbol).map_err(|_| corrupt("instrument"))?;
    let side = parse_side(&row.side).ok_or_else(|| corrupt("side"))?;
    let quantity = row
        .quantity
        .parse::<Decimal>()
        .ok()
        .and_then(|d| Quantity::try_new(d).ok())
        .ok_or_else(|| corrupt("quantity"))?;
    let price = row
        .price
        .parse::<Decimal>()
        .ok()
        .and_then(|d| Price::try_new(d).ok())
        .ok_or_else(|| corrupt("price"))?;
    let mut report = FillReport::new(
        row.trade_id.clone(),
        row.broker_order_id.clone().unwrap_or_default(),
        uuid,
        instrument,
        side,
        price,
        quantity,
        row.algo_id.as_str(),
        row.executed_at,
        account,
    );
    report.client_id = Some(account.to_string());
    // A NULL product is a fill stored before migration 027: it reads as delivery.
    report.product = match row.product.as_deref() {
        None => Product::Delivery,
        Some(token) => parse_product(token).ok_or_else(|| corrupt("product"))?,
    };
    if let Ok(b) = serde_json::from_str::<FeeBreakdown>(&row.fee_breakdown_json) {
        if let Ok(total) = b.total() {
            report.fee = total;
        }
        report.fee_breakdown = Some(b);
    }
    Ok(report)
}
