//! Durable first answer per REST idempotency key (runtime gap 0021, plan 0018).
//!
//! Each row holds one key's order and refusal bodies as opaque JSON strings owned by the API
//! layer. `claim` is an atomic insert; `save` updates the outcome for the owning caller only.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use thiserror::Error;

use crate::{Database, with_executor};

/// Order ledger store errors.
#[derive(Debug, Error)]
pub enum OrderLedgerStoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// The key is already claimed.
    #[error("ledger id already claimed: {0}")]
    Duplicate(String),
    /// A save for a key owned by another caller.
    #[error("ledger id owned by another caller: {ledger_id}")]
    OwnerMismatch {
        /// The contested key.
        ledger_id: String,
    },
    /// A save for a key that was never claimed.
    #[error("ledger id not found: {0}")]
    NotFound(String),
}

/// One persisted ledger row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredLedgerRow {
    /// Idempotency key.
    pub ledger_id: String,
    /// Caller that owns the key.
    pub owner: String,
    /// Opaque serialized order.
    pub order_json: String,
    /// Opaque serialized refusal, when refused.
    pub refusal_json: Option<String>,
    /// True once the entry can no longer change.
    pub terminal: bool,
    /// Claim time.
    pub created_at: DateTime<Utc>,
    /// Last save time.
    pub updated_at: DateTime<Utc>,
}

/// Port over the durable order ledger.
#[async_trait]
pub trait OrderLedgerRepository: Send + Sync {
    /// Atomic insert; `Duplicate` if the key exists, whatever the owner.
    async fn claim(&self, row: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError>;
    /// Update outcome fields of an existing row owned by `row.owner`.
    async fn save(&self, row: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError>;
    /// Fetch one row.
    async fn get(&self, ledger_id: &str) -> Result<Option<StoredLedgerRow>, OrderLedgerStoreError>;
    /// Every open row plus terminal rows updated at or after `since`, by `(created_at, ledger_id)`.
    async fn load_since(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError>;
    /// Delete terminal rows updated before `cutoff`; open rows are never touched.
    async fn prune_terminal_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, OrderLedgerStoreError>;
}

const COLUMNS: &str =
    "ledger_id, owner, order_json, refusal_json, terminal, created_at, updated_at";

fn from_row<R>(row: &R) -> Result<StoredLedgerRow, OrderLedgerStoreError>
where
    R: sqlx::Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    bool: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    DateTime<Utc>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
{
    Ok(StoredLedgerRow {
        ledger_id: row.try_get("ledger_id")?,
        owner: row.try_get("owner")?,
        order_json: row.try_get("order_json")?,
        refusal_json: row.try_get("refusal_json")?,
        terminal: row.try_get("terminal")?,
        created_at: row.try_get("created_at")?,
        updated_at: row.try_get("updated_at")?,
    })
}

/// sqlx implementation over the `order_ledger` table.
#[derive(Debug, Clone)]
pub struct SqlxOrderLedgerStore {
    db: Database,
}

impl SqlxOrderLedgerStore {
    /// Bind to a database handle.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }
}

#[async_trait]
impl OrderLedgerRepository for SqlxOrderLedgerStore {
    async fn claim(&self, row: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        let res = with_executor!(&self.db, |ex| {
            sqlx::query(
                "INSERT INTO order_ledger \
                 (ledger_id, owner, order_json, refusal_json, terminal, created_at, updated_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7)",
            )
            .bind(&row.ledger_id)
            .bind(&row.owner)
            .bind(&row.order_json)
            .bind(&row.refusal_json)
            .bind(row.terminal)
            .bind(row.created_at)
            .bind(row.updated_at)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        });
        match res {
            Ok(_) => Ok(()),
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                Err(OrderLedgerStoreError::Duplicate(row.ledger_id.clone()))
            }
            Err(e) => Err(e.into()),
        }
    }

    async fn save(&self, row: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError> {
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE order_ledger SET order_json = $1, refusal_json = $2, terminal = $3, \
                 updated_at = $4 WHERE ledger_id = $5 AND owner = $6 AND terminal = FALSE",
            )
            .bind(&row.order_json)
            .bind(&row.refusal_json)
            .bind(row.terminal)
            .bind(row.updated_at)
            .bind(&row.ledger_id)
            .bind(&row.owner)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })?;
        if affected > 0 {
            return Ok(());
        }
        match self.get(&row.ledger_id).await? {
            None => Err(OrderLedgerStoreError::NotFound(row.ledger_id.clone())),
            Some(stored) if stored.owner != row.owner => {
                Err(OrderLedgerStoreError::OwnerMismatch {
                    ledger_id: row.ledger_id.clone(),
                })
            }
            // A finished row is final: a late, staler snapshot (another writer or replica) is a
            // no-op, never a reopening.
            Some(_) => Ok(()),
        }
    }

    async fn get(&self, ledger_id: &str) -> Result<Option<StoredLedgerRow>, OrderLedgerStoreError> {
        let sql = format!("SELECT {COLUMNS} FROM order_ledger WHERE ledger_id = $1");
        match &self.db {
            Database::Postgres(p) => sqlx::query(&sql)
                .bind(ledger_id)
                .fetch_optional(p)
                .await?
                .map(|r| from_row(&r))
                .transpose(),
            Database::Sqlite(p) => sqlx::query(&sql)
                .bind(ledger_id)
                .fetch_optional(p)
                .await?
                .map(|r| from_row(&r))
                .transpose(),
        }
    }

    async fn load_since(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        let sql = format!(
            "SELECT {COLUMNS} FROM order_ledger WHERE terminal = FALSE OR updated_at >= $1 \
             ORDER BY created_at ASC, ledger_id ASC"
        );
        let mut out = Vec::new();
        match &self.db {
            Database::Postgres(p) => {
                for r in sqlx::query(&sql).bind(since).fetch_all(p).await? {
                    out.push(from_row(&r)?);
                }
            }
            Database::Sqlite(p) => {
                for r in sqlx::query(&sql).bind(since).fetch_all(p).await? {
                    out.push(from_row(&r)?);
                }
            }
        }
        Ok(out)
    }

    async fn prune_terminal_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, OrderLedgerStoreError> {
        Ok(with_executor!(&self.db, |ex| {
            sqlx::query("DELETE FROM order_ledger WHERE terminal = TRUE AND updated_at < $1")
                .bind(cutoff)
                .execute(ex)
                .await
                .map(|r| r.rows_affected())
        })?)
    }
}
