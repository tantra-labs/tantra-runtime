//! Operator trading-state events (runtime gap 0021, plan 0018 E).
//!
//! Every `PUT /trading-state` appends one row; each replica polls rows past its cursor and
//! applies those other replicas wrote. States cross as the strings `active`, `reducing`,
//! `halted`, so this crate stays free of the API types.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use thiserror::Error;

use crate::{Database, with_executor};

/// Trading-state event store errors.
#[derive(Debug, Error)]
pub enum TradingStateEventStoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
}

/// One persisted event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredTradingStateEvent {
    /// Monotonic row id.
    pub id: i64,
    /// `active`, `reducing` or `halted`.
    pub state: String,
    /// Operator's reason.
    pub reason: Option<String>,
    /// Token id of the operator.
    pub actor: Option<String>,
    /// Replica that wrote the event.
    pub origin: String,
    /// Write time.
    pub created_at: DateTime<Utc>,
}

/// Port over the trading-state event log.
#[async_trait]
pub trait TradingStateEventRepository: Send + Sync {
    /// Appends one event.
    async fn append(
        &self,
        state: &str,
        reason: Option<&str>,
        actor: Option<&str>,
        origin: &str,
        at: DateTime<Utc>,
    ) -> Result<(), TradingStateEventStoreError>;
    /// Events with `id > last_id`, oldest first, at most `limit`.
    async fn after(
        &self,
        last_id: i64,
        limit: u32,
    ) -> Result<Vec<StoredTradingStateEvent>, TradingStateEventStoreError>;
    /// Highest event id, 0 when empty.
    async fn latest_id(&self) -> Result<i64, TradingStateEventStoreError>;
    /// Deletes events created before `cutoff`; the newest row is never deleted.
    async fn prune_before(&self, cutoff: DateTime<Utc>)
    -> Result<u64, TradingStateEventStoreError>;
}

const COLUMNS: &str = "id, state, reason, actor, origin, created_at";

fn from_row<R>(row: &R) -> Result<StoredTradingStateEvent, TradingStateEventStoreError>
where
    R: sqlx::Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<String>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    i64: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    DateTime<Utc>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
{
    Ok(StoredTradingStateEvent {
        id: row.try_get("id")?,
        state: row.try_get("state")?,
        reason: row.try_get("reason")?,
        actor: row.try_get("actor")?,
        origin: row.try_get("origin")?,
        created_at: row.try_get("created_at")?,
    })
}

/// sqlx implementation over the `trading_state_events` table.
#[derive(Debug, Clone)]
pub struct SqlxTradingStateEventStore {
    db: Database,
}

impl SqlxTradingStateEventStore {
    /// Bind to a database handle.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }
}

#[async_trait]
impl TradingStateEventRepository for SqlxTradingStateEventStore {
    async fn append(
        &self,
        state: &str,
        reason: Option<&str>,
        actor: Option<&str>,
        origin: &str,
        at: DateTime<Utc>,
    ) -> Result<(), TradingStateEventStoreError> {
        with_executor!(&self.db, |ex| {
            sqlx::query(
                "INSERT INTO trading_state_events (state, reason, actor, origin, created_at) \
                 VALUES ($1, $2, $3, $4, $5)",
            )
            .bind(state)
            .bind(reason)
            .bind(actor)
            .bind(origin)
            .bind(at)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })?;
        Ok(())
    }

    async fn after(
        &self,
        last_id: i64,
        limit: u32,
    ) -> Result<Vec<StoredTradingStateEvent>, TradingStateEventStoreError> {
        let sql = format!(
            "SELECT {COLUMNS} FROM trading_state_events WHERE id > $1 ORDER BY id ASC LIMIT $2"
        );
        let mut out = Vec::new();
        match &self.db {
            Database::Postgres(p) => {
                for r in sqlx::query(&sql)
                    .bind(last_id)
                    .bind(i64::from(limit))
                    .fetch_all(p)
                    .await?
                {
                    out.push(from_row(&r)?);
                }
            }
            Database::Sqlite(p) => {
                for r in sqlx::query(&sql)
                    .bind(last_id)
                    .bind(i64::from(limit))
                    .fetch_all(p)
                    .await?
                {
                    out.push(from_row(&r)?);
                }
            }
        }
        Ok(out)
    }

    async fn latest_id(&self) -> Result<i64, TradingStateEventStoreError> {
        let sql = "SELECT COALESCE(MAX(id), 0) FROM trading_state_events";
        let id: i64 = match &self.db {
            Database::Postgres(p) => sqlx::query_scalar(sql).fetch_one(p).await?,
            Database::Sqlite(p) => sqlx::query_scalar(sql).fetch_one(p).await?,
        };
        Ok(id)
    }

    async fn prune_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, TradingStateEventStoreError> {
        let n = with_executor!(&self.db, |ex| {
            sqlx::query(
                "DELETE FROM trading_state_events WHERE created_at < $1 \
                 AND id < (SELECT MAX(id) FROM trading_state_events)",
            )
            .bind(cutoff)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })?;
        Ok(n)
    }
}
