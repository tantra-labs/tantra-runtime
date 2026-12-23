//! SEBI Regulatory Audit Trail persistence: an append-only, hash-chained audit ledger on SQLite or
//! PostgreSQL (table owned by migration `006_audit_ledger`; `BEFORE UPDATE/DELETE` triggers raise).
//!
//! Under SEBI's regulatory guidelines for algorithmic trading (including Retail Algo circular),
//! all order placement attempts, cancellations, modifications, risk refusals, broker acks,
//! and fills MUST be stored in an append-only immutable audit trail with millisecond precision
//! timestamps, algorithm identifiers, and correlation tracking.

use std::path::Path;
use std::sync::Arc;

use chrono::Utc;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use sqlx::SqlitePool;
use tantra_core::{FillReport, OrderAck, OrderRequest, Price, Quantity};
use thiserror::Error;
use uuid::Uuid;

use crate::{Database, with_executor};

/// Audit errors.
#[derive(Debug, Error)]
pub enum AuditError {
    /// Database error from sqlx.
    #[error("Database error: {0}")]
    Database(#[from] sqlx::Error),
    /// Serialization error.
    #[error("Serialization error: {0}")]
    Serialization(#[from] serde_json::Error),
    /// IO error.
    #[error("IO error: {0}")]
    Io(#[from] std::io::Error),
    /// Migration error while preparing the audit table.
    #[error("Migration error: {0}")]
    Migration(#[from] crate::migrations::MigrationError),
    /// The hash chain does not verify (tampering or a missing row).
    #[error("audit chain broken at row {id}: {reason}")]
    ChainBroken {
        /// Row id where verification failed.
        id: i64,
        /// What did not match.
        reason: String,
    },
}

/// A persisted SEBI regulatory audit record.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct AuditLedgerRecord {
    /// Unique auto-incrementing record ID.
    pub id: i64,
    /// Millisecond UNIX epoch timestamp.
    pub timestamp_ms: i64,
    /// ISO 8601 UTC timestamp string.
    pub timestamp_utc: String,
    /// Event type: `order_attempt`, `risk_refusal`, `broker_ack`, `cancellation`, `modification`, `fill`.
    pub event_type: String,
    /// SEBI-registered algorithm ID.
    pub algo_id: String,
    /// Client or investor account ID.
    pub client_id: String,
    /// Distributed trace correlation UUID.
    pub correlation_id: String,
    /// Client-generated order UUID.
    pub client_order_id: String,
    /// Broker-assigned order ID.
    pub broker_order_id: Option<String>,
    /// Exchange-assigned order ID.
    pub exchange_order_id: Option<String>,
    /// Traded instrument canonical string (e.g. `NSE:TCS`).
    pub instrument: String,
    /// Order side: `BUY`, `SELL`, or `NONE`.
    pub side: String,
    /// Order instructions: `market`, `limit`, etc.
    pub order_type: String,
    /// Quantity string.
    pub quantity: String,
    /// Price string (if applicable).
    pub price: Option<String>,
    /// State machine status: `pending_new`, `new`, `rejected`, `cancelled`, `filled`, etc.
    pub status: String,
    /// Detailed refusal or rejection reason if refused.
    pub refusal_reason: Option<String>,
    /// Latency marker in microseconds (evaluation or dispatch latency).
    pub latency_us: Option<i64>,
    /// Additional metadata in JSON.
    pub metadata_json: Option<String>,
    /// `row_hash` of the previous row (all zeros for the first row).
    pub prev_hash: String,
    /// SHA-256 over `prev_hash` and every field above (see [`AuditLedger::verify_chain`]).
    pub row_hash: String,
}

/// `prev_hash` of the first row.
pub const GENESIS_HASH: &str = "0000000000000000000000000000000000000000000000000000000000000000";

/// Fields of one audit row, before chaining.
#[derive(Debug, Clone, Default)]
struct AuditRow {
    timestamp_ms: i64,
    timestamp_utc: String,
    event_type: &'static str,
    algo_id: String,
    client_id: String,
    correlation_id: String,
    client_order_id: String,
    broker_order_id: Option<String>,
    exchange_order_id: Option<String>,
    instrument: String,
    side: String,
    order_type: String,
    quantity: String,
    price: Option<String>,
    status: String,
    refusal_reason: Option<String>,
    latency_us: Option<i64>,
    metadata_json: Option<String>,
}

fn put(h: &mut Sha256, s: &str) {
    h.update((s.len() as u64).to_be_bytes());
    h.update(s.as_bytes());
}

fn put_opt(h: &mut Sha256, s: Option<&str>) {
    match s {
        Some(v) => {
            h.update([1u8]);
            put(h, v);
        }
        None => h.update([0u8]),
    }
}

/// Length-prefixed, field-ordered SHA-256 over the previous hash and the row fields.
fn chain_hash(prev_hash: &str, r: &AuditLedgerRecord) -> String {
    let mut h = Sha256::new();
    put(&mut h, prev_hash);
    h.update(r.timestamp_ms.to_be_bytes());
    put(&mut h, &r.timestamp_utc);
    put(&mut h, &r.event_type);
    put(&mut h, &r.algo_id);
    put(&mut h, &r.client_id);
    put(&mut h, &r.correlation_id);
    put(&mut h, &r.client_order_id);
    put_opt(&mut h, r.broker_order_id.as_deref());
    put_opt(&mut h, r.exchange_order_id.as_deref());
    put(&mut h, &r.instrument);
    put(&mut h, &r.side);
    put(&mut h, &r.order_type);
    put(&mut h, &r.quantity);
    put_opt(&mut h, r.price.as_deref());
    put(&mut h, &r.status);
    put_opt(&mut h, r.refusal_reason.as_deref());
    match r.latency_us {
        Some(v) => {
            h.update([1u8]);
            h.update(v.to_be_bytes());
        }
        None => h.update([0u8]),
    }
    put_opt(&mut h, r.metadata_json.as_deref());
    format!("{:x}", h.finalize())
}

impl AuditRow {
    fn into_record(self, prev_hash: &str) -> AuditLedgerRecord {
        let mut rec = AuditLedgerRecord {
            id: 0,
            timestamp_ms: self.timestamp_ms,
            timestamp_utc: self.timestamp_utc,
            event_type: self.event_type.to_string(),
            algo_id: self.algo_id,
            client_id: self.client_id,
            correlation_id: self.correlation_id,
            client_order_id: self.client_order_id,
            broker_order_id: self.broker_order_id,
            exchange_order_id: self.exchange_order_id,
            instrument: self.instrument,
            side: self.side,
            order_type: self.order_type,
            quantity: self.quantity,
            price: self.price,
            status: self.status,
            refusal_reason: self.refusal_reason,
            latency_us: self.latency_us,
            metadata_json: self.metadata_json,
            prev_hash: prev_hash.to_string(),
            row_hash: String::new(),
        };
        rec.row_hash = chain_hash(prev_hash, &rec);
        rec
    }
}

fn record_from_row<R>(row: &R) -> Result<AuditLedgerRecord, sqlx::Error>
where
    R: sqlx::Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    i64: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<i64>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
{
    Ok(AuditLedgerRecord {
        id: row.try_get("id")?,
        timestamp_ms: row.try_get("timestamp_ms")?,
        timestamp_utc: row.try_get("timestamp_utc")?,
        event_type: row.try_get("event_type")?,
        algo_id: row.try_get("algo_id")?,
        client_id: row.try_get("client_id")?,
        correlation_id: row.try_get("correlation_id")?,
        client_order_id: row.try_get("client_order_id")?,
        broker_order_id: row.try_get("broker_order_id")?,
        exchange_order_id: row.try_get("exchange_order_id")?,
        instrument: row.try_get("instrument")?,
        side: row.try_get("side")?,
        order_type: row.try_get("order_type")?,
        quantity: row.try_get("quantity")?,
        price: row.try_get("price")?,
        status: row.try_get("status")?,
        refusal_reason: row.try_get("refusal_reason")?,
        latency_us: row.try_get("latency_us")?,
        metadata_json: row.try_get("metadata_json")?,
        prev_hash: row.try_get("prev_hash")?,
        row_hash: row.try_get("row_hash")?,
    })
}

const COLUMNS: &str = "id, timestamp_ms, timestamp_utc, event_type, algo_id, client_id, \
    correlation_id, client_order_id, broker_order_id, exchange_order_id, instrument, side, \
    order_type, quantity, price, status, refusal_reason, latency_us, metadata_json, \
    prev_hash, row_hash";

const INSERT_SQL: &str = "INSERT INTO sebi_audit_ledger (
    timestamp_ms, timestamp_utc, event_type, algo_id, client_id, correlation_id,
    client_order_id, broker_order_id, exchange_order_id, instrument, side, order_type,
    quantity, price, status, refusal_reason, latency_us, metadata_json, prev_hash, row_hash
) VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12, $13, $14, $15, $16, $17, $18, $19, $20)
RETURNING id";

const LAST_HASH_SQL: &str = "SELECT row_hash FROM sebi_audit_ledger ORDER BY id DESC LIMIT 1";

/// An append-only, hash-chained regulatory audit ledger over either backend.
///
/// The `sebi_audit_ledger` table is created by the migration runner (constructors run
/// [`crate::migrations::migrate`]). Appends are serialized per process and chained through a
/// unique `prev_hash` index, so two writers can never fork the chain.
#[derive(Debug, Clone)]
pub struct AuditLedger {
    db: Database,
    append_lock: Arc<tokio::sync::Mutex<()>>,
}

/// Historical name: the ledger was SQLite-only.
pub type SqliteAuditLedger = AuditLedger;

impl AuditLedger {
    /// Create a new in-memory SQLite audit ledger (useful for backtests and integration tests).
    pub async fn new_in_memory() -> Result<Self, AuditError> {
        Self::from_database(Database::connect("sqlite::memory:").await?).await
    }

    /// Open or create an SQLite audit database file.
    pub async fn new_file(path: impl AsRef<Path>) -> Result<Self, AuditError> {
        let conn_str = format!("sqlite://{}", path.as_ref().to_string_lossy());
        Self::from_database(Database::connect(&conn_str).await?).await
    }

    /// Construct from an existing SQLite connection pool.
    pub async fn from_pool(pool: SqlitePool) -> Result<Self, AuditError> {
        Self::from_database(Database::Sqlite(pool)).await
    }

    /// Construct over any backend; applies pending migrations (idempotent).
    pub async fn from_database(db: Database) -> Result<Self, AuditError> {
        crate::migrations::migrate(&db).await?;
        Ok(Self {
            db,
            append_lock: Arc::new(tokio::sync::Mutex::new(())),
        })
    }

    /// The underlying database handle.
    pub fn database(&self) -> &Database {
        &self.db
    }

    /// Append `row` to the chain, returning its id.
    async fn append(&self, row: AuditRow) -> Result<i64, AuditError> {
        let _guard = self.append_lock.lock().await;
        let id = with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            let prev: Option<String> = sqlx::query_scalar(LAST_HASH_SQL)
                .fetch_optional(&mut *tx)
                .await?;
            let rec = row
                .clone()
                .into_record(prev.as_deref().unwrap_or(GENESIS_HASH));
            let id: i64 = sqlx::query_scalar(INSERT_SQL)
                .bind(rec.timestamp_ms)
                .bind(&rec.timestamp_utc)
                .bind(&rec.event_type)
                .bind(&rec.algo_id)
                .bind(&rec.client_id)
                .bind(&rec.correlation_id)
                .bind(&rec.client_order_id)
                .bind(&rec.broker_order_id)
                .bind(&rec.exchange_order_id)
                .bind(&rec.instrument)
                .bind(&rec.side)
                .bind(&rec.order_type)
                .bind(&rec.quantity)
                .bind(&rec.price)
                .bind(&rec.status)
                .bind(&rec.refusal_reason)
                .bind(rec.latency_us)
                .bind(&rec.metadata_json)
                .bind(&rec.prev_hash)
                .bind(&rec.row_hash)
                .fetch_one(&mut *tx)
                .await?;
            tx.commit().await?;
            Ok::<i64, sqlx::Error>(id)
        })?;
        Ok(id)
    }

    /// Persist an order submission attempt (`order_attempt`).
    pub async fn record_order_attempt(&self, req: &OrderRequest) -> Result<i64, AuditError> {
        let now = Utc::now();
        self.append(AuditRow {
            timestamp_ms: now.timestamp_millis(),
            timestamp_utc: now.to_rfc3339(),
            event_type: "order_attempt",
            algo_id: req.algo_id.as_str().to_string(),
            client_id: req.client_id_str().to_string(),
            correlation_id: req.correlation_id().to_string(),
            client_order_id: req.client_order_id.to_string(),
            instrument: req.instrument.to_string(),
            side: format!("{:?}", req.side),
            order_type: format!("{:?}", req.order_type),
            quantity: req.quantity.value().to_string(),
            price: req.order_type.limit_price().map(|p| p.value().to_string()),
            status: "pending_new".into(),
            metadata_json: req.tag.clone(),
            ..AuditRow::default()
        })
        .await
    }

    /// Persist a pre-trade risk refusal (`risk_refusal`).
    pub async fn record_risk_refusal(
        &self,
        req: &OrderRequest,
        refusal_reason: &str,
        eval_duration_us: u64,
    ) -> Result<i64, AuditError> {
        let now = Utc::now();
        self.append(AuditRow {
            timestamp_ms: now.timestamp_millis(),
            timestamp_utc: now.to_rfc3339(),
            event_type: "risk_refusal",
            algo_id: req.algo_id.as_str().to_string(),
            client_id: req.client_id_str().to_string(),
            correlation_id: req.correlation_id().to_string(),
            client_order_id: req.client_order_id.to_string(),
            instrument: req.instrument.to_string(),
            side: format!("{:?}", req.side),
            order_type: format!("{:?}", req.order_type),
            quantity: req.quantity.value().to_string(),
            price: req.order_type.limit_price().map(|p| p.value().to_string()),
            status: "refused".into(),
            refusal_reason: Some(refusal_reason.to_string()),
            latency_us: Some(eval_duration_us as i64),
            ..AuditRow::default()
        })
        .await
    }

    /// Persist a structured risk breach event (`risk_breach`).
    pub async fn record_risk_breach_event(
        &self,
        event: &crate::messages::RiskBreachEvent,
    ) -> Result<i64, AuditError> {
        let price_str = event.requested_price.map(|p| p.value().to_string());
        let metadata = serde_json::json!({
            "refusal_reason": event.refusal_reason,
            "rule_code": event.rule_code,
            "requested_qty": event.requested_qty.map(|q| q.value().to_string()),
            "requested_price": price_str,
        });
        self.append(AuditRow {
            timestamp_ms: event.ts.timestamp_millis(),
            timestamp_utc: event.ts.to_rfc3339(),
            event_type: "risk_breach",
            algo_id: event.algo_id.clone(),
            client_id: "system".into(),
            correlation_id: Uuid::new_v4().to_string(),
            instrument: event.instrument.to_string(),
            side: "NONE".into(),
            order_type: "breach".into(),
            quantity: event
                .requested_qty
                .map(|q| q.value().to_string())
                .unwrap_or_default(),
            price: price_str,
            status: "breach".into(),
            refusal_reason: Some(event.refusal_reason.clone()),
            latency_us: Some(event.eval_duration_us as i64),
            metadata_json: Some(serde_json::to_string(&metadata)?),
            ..AuditRow::default()
        })
        .await
    }

    /// Persist a broker acknowledgement (`broker_ack`).
    pub async fn record_broker_ack(
        &self,
        req: &OrderRequest,
        ack: &OrderAck,
        dispatch_duration_us: u64,
    ) -> Result<i64, AuditError> {
        self.append(AuditRow {
            timestamp_ms: ack.timestamp.timestamp_millis(),
            timestamp_utc: ack.timestamp.to_rfc3339(),
            event_type: "broker_ack",
            algo_id: req.algo_id.as_str().to_string(),
            client_id: req.client_id_str().to_string(),
            correlation_id: ack.correlation_id().to_string(),
            client_order_id: ack.client_order_id.to_string(),
            broker_order_id: Some(ack.order_id.clone()),
            exchange_order_id: ack.exchange_order_id.clone(),
            instrument: req.instrument.to_string(),
            side: format!("{:?}", req.side),
            order_type: format!("{:?}", req.order_type),
            quantity: req.quantity.value().to_string(),
            price: req.order_type.limit_price().map(|p| p.value().to_string()),
            status: format!("{:?}", ack.status).to_lowercase(),
            latency_us: Some(dispatch_duration_us as i64),
            ..AuditRow::default()
        })
        .await
    }

    /// Persist an order cancellation (`cancellation`).
    #[allow(clippy::too_many_arguments)]
    pub async fn record_cancellation(
        &self,
        algo_id: &str,
        client_id: &str,
        correlation_id: Uuid,
        order_id: &str,
        instrument: &str,
        reason: &str,
        latency_us: u64,
    ) -> Result<i64, AuditError> {
        let now = Utc::now();
        self.append(AuditRow {
            timestamp_ms: now.timestamp_millis(),
            timestamp_utc: now.to_rfc3339(),
            event_type: "cancellation",
            algo_id: algo_id.to_string(),
            client_id: client_id.to_string(),
            correlation_id: correlation_id.to_string(),
            broker_order_id: Some(order_id.to_string()),
            instrument: instrument.to_string(),
            side: "NONE".into(),
            order_type: "cancel".into(),
            quantity: "0".into(),
            status: "cancelled".into(),
            refusal_reason: Some(reason.to_string()),
            latency_us: Some(latency_us as i64),
            ..AuditRow::default()
        })
        .await
    }

    /// Persist an order modification (`modification`).
    #[allow(clippy::too_many_arguments)]
    pub async fn record_modification(
        &self,
        algo_id: &str,
        client_id: &str,
        correlation_id: Uuid,
        order_id: &str,
        instrument: &str,
        new_price: Option<Price>,
        new_qty: Quantity,
        latency_us: u64,
    ) -> Result<i64, AuditError> {
        let now = Utc::now();
        self.append(AuditRow {
            timestamp_ms: now.timestamp_millis(),
            timestamp_utc: now.to_rfc3339(),
            event_type: "modification",
            algo_id: algo_id.to_string(),
            client_id: client_id.to_string(),
            correlation_id: correlation_id.to_string(),
            broker_order_id: Some(order_id.to_string()),
            instrument: instrument.to_string(),
            side: "NONE".into(),
            order_type: "modification".into(),
            quantity: new_qty.value().to_string(),
            price: new_price.map(|p| p.value().to_string()),
            status: "modified".into(),
            latency_us: Some(latency_us as i64),
            ..AuditRow::default()
        })
        .await
    }

    /// Persist an execution fill report (`fill`).
    pub async fn record_fill(&self, fill: &FillReport) -> Result<i64, AuditError> {
        self.append(AuditRow {
            timestamp_ms: fill.timestamp.timestamp_millis(),
            timestamp_utc: fill.timestamp.to_rfc3339(),
            event_type: "fill",
            algo_id: fill.algo_id.as_str().to_string(),
            client_id: fill.client_id_str().to_string(),
            correlation_id: fill.correlation_id().to_string(),
            client_order_id: fill.client_order_id.to_string(),
            broker_order_id: Some(fill.order_id.clone()),
            instrument: fill.instrument.to_string(),
            side: format!("{:?}", fill.side),
            order_type: "fill".into(),
            quantity: fill.quantity.value().to_string(),
            price: Some(fill.price.value().to_string()),
            status: "filled".into(),
            metadata_json: Some(serde_json::json!({ "fill_id": fill.fill_id }).to_string()),
            ..AuditRow::default()
        })
        .await
    }

    /// Persist a fill whose price was estimated during reconciliation.
    pub async fn record_estimated_fill(&self, fill: &FillReport) -> Result<i64, AuditError> {
        self.append(AuditRow {
            timestamp_ms: fill.timestamp.timestamp_millis(),
            timestamp_utc: fill.timestamp.to_rfc3339(),
            event_type: "fill_estimated",
            algo_id: fill.algo_id.as_str().to_string(),
            client_id: fill.client_id_str().to_string(),
            correlation_id: fill.correlation_id().to_string(),
            client_order_id: fill.client_order_id.to_string(),
            broker_order_id: Some(fill.order_id.clone()),
            instrument: fill.instrument.to_string(),
            side: format!("{:?}", fill.side),
            order_type: "fill".into(),
            quantity: fill.quantity.value().to_string(),
            price: Some(fill.price.value().to_string()),
            status: "filled".into(),
            metadata_json: Some(
                serde_json::json!({ "fill_id": fill.fill_id, "source": "reconciled_estimate" })
                    .to_string(),
            ),
            ..AuditRow::default()
        })
        .await
    }

    async fn query(
        &self,
        filter: &str,
        arg: Option<&str>,
    ) -> Result<Vec<AuditLedgerRecord>, AuditError> {
        let sql = format!(
            "SELECT {COLUMNS} FROM sebi_audit_ledger {filter} ORDER BY timestamp_ms ASC, id ASC"
        );
        let mut records = Vec::new();
        match &self.db {
            Database::Postgres(pool) => {
                let mut q = sqlx::query(&sql);
                if let Some(a) = arg {
                    q = q.bind(a);
                }
                for row in q.fetch_all(pool).await? {
                    records.push(record_from_row(&row)?);
                }
            }
            Database::Sqlite(pool) => {
                let mut q = sqlx::query(&sql);
                if let Some(a) = arg {
                    q = q.bind(a);
                }
                for row in q.fetch_all(pool).await? {
                    records.push(record_from_row(&row)?);
                }
            }
        }
        Ok(records)
    }

    /// Query audit records by algo ID.
    pub async fn query_by_algo_id(
        &self,
        algo_id: &str,
    ) -> Result<Vec<AuditLedgerRecord>, AuditError> {
        self.query("WHERE algo_id = $1", Some(algo_id)).await
    }

    /// Query audit records by correlation ID.
    pub async fn query_by_correlation_id(
        &self,
        correlation_id: &str,
    ) -> Result<Vec<AuditLedgerRecord>, AuditError> {
        self.query("WHERE correlation_id = $1", Some(correlation_id))
            .await
    }

    /// Query audit records by event type.
    pub async fn query_by_event_type(
        &self,
        event_type: &str,
    ) -> Result<Vec<AuditLedgerRecord>, AuditError> {
        self.query("WHERE event_type = $1", Some(event_type)).await
    }

    /// Query all records in the audit ledger.
    pub async fn query_all(&self) -> Result<Vec<AuditLedgerRecord>, AuditError> {
        self.query("", None).await
    }

    /// Count total records in the audit ledger.
    pub async fn count(&self) -> Result<i64, AuditError> {
        let n = with_executor!(&self.db, |ex| {
            sqlx::query_scalar::<_, i64>("SELECT COUNT(*) FROM sebi_audit_ledger")
                .fetch_one(ex)
                .await
        })?;
        Ok(n)
    }

    /// Recompute the whole hash chain in insertion order.
    ///
    /// Returns the number of verified rows, or [`AuditError::ChainBroken`] naming the first row
    /// whose `prev_hash` link or `row_hash` does not match (an edited, removed or reordered row).
    pub async fn verify_chain(&self) -> Result<usize, AuditError> {
        let sql = format!("SELECT {COLUMNS} FROM sebi_audit_ledger ORDER BY id ASC");
        let mut rows = Vec::new();
        match &self.db {
            Database::Postgres(pool) => {
                for r in sqlx::query(&sql).fetch_all(pool).await? {
                    rows.push(record_from_row(&r)?);
                }
            }
            Database::Sqlite(pool) => {
                for r in sqlx::query(&sql).fetch_all(pool).await? {
                    rows.push(record_from_row(&r)?);
                }
            }
        }
        let mut prev = GENESIS_HASH.to_string();
        for rec in &rows {
            if rec.prev_hash != prev {
                return Err(AuditError::ChainBroken {
                    id: rec.id,
                    reason: "prev_hash does not match the preceding row".into(),
                });
            }
            if chain_hash(&rec.prev_hash, rec) != rec.row_hash {
                return Err(AuditError::ChainBroken {
                    id: rec.id,
                    reason: "row_hash does not match the row contents".into(),
                });
            }
            prev.clone_from(&rec.row_hash);
        }
        Ok(rows.len())
    }

    /// Export all audit records to NDJSON.
    pub async fn export_ndjson(
        &self,
        writer: &mut (impl std::io::Write + Send),
    ) -> Result<usize, AuditError> {
        let records = self.query_all().await?;
        let count = records.len();
        for rec in &records {
            let line = serde_json::to_string(rec)?;
            writer.write_all(line.as_bytes())?;
            writer.write_all(b"\n")?;
        }
        writer.flush()?;
        Ok(count)
    }
}
