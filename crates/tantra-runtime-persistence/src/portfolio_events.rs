//! Append-only portfolio event log (gap 0036 persistence slice).
//!
//! Events (fills, corporate actions) are appended per scope with an optional
//! idempotency key; a day-end journal archive can be written atomically with
//! marking the covered events as archived.

use crate::Database;
use crate::day_end_archives::{ArchiveKind, DayEndArchiveError, insert_pg, insert_sqlite};
use chrono::{DateTime, SubsecRound, Utc};
use serde::Serialize;
use sqlx::Row;
use thiserror::Error;

/// What a portfolio event records.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PortfolioEventKind {
    /// A trade fill.
    Fill,
    /// A batch of corporate actions.
    CorporateActions,
}

impl PortfolioEventKind {
    /// Stable storage tag for this kind.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Fill => "fill",
            Self::CorporateActions => "corporate_actions",
        }
    }

    fn parse(s: &str) -> Result<Self, PortfolioEventError> {
        match s {
            "fill" => Ok(Self::Fill),
            "corporate_actions" => Ok(Self::CorporateActions),
            other => Err(PortfolioEventError::Corrupt(format!(
                "event kind {other:?}"
            ))),
        }
    }
}

/// One stored portfolio event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PortfolioEventRow {
    /// Monotonic row id.
    pub id: i64,
    /// Event kind.
    pub kind: PortfolioEventKind,
    /// Optional idempotency key, unique per scope.
    pub event_key: Option<String>,
    /// Serialized event payload.
    pub payload_json: String,
    /// Whether a journal archive already covers this event.
    pub archived: bool,
    /// When the event was applied (injected clock); `None` for rows written before it was stored.
    pub applied_at: Option<DateTime<Utc>>,
}

/// Portfolio event store errors.
#[derive(Debug, Error)]
pub enum PortfolioEventError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// Payload JSON could not be serialized.
    #[error("event json error: {0}")]
    Json(#[from] serde_json::Error),
    /// An event with this key already exists in the scope.
    #[error("duplicate event {scope}/{event_key}")]
    Duplicate {
        /// Event scope.
        scope: String,
        /// Repeated idempotency key.
        event_key: String,
    },
    /// A stored row holds an unknown kind or out-of-range value.
    #[error("corrupt event row: {0}")]
    Corrupt(String),
    /// The day-end archive insert failed.
    #[error("archive error: {0}")]
    Archive(#[from] DayEndArchiveError),
}

/// Append-only store for portfolio events.
#[derive(Clone)]
pub struct PortfolioEventStore {
    db: Database,
}

impl std::fmt::Debug for PortfolioEventStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("PortfolioEventStore")
            .finish_non_exhaustive()
    }
}

impl PortfolioEventStore {
    /// Create a store over the given database.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }

    /// Append one event and return its id. A repeated non-null key is `Duplicate`.
    pub async fn append<T: Serialize>(
        &self,
        scope: &str,
        kind: PortfolioEventKind,
        event_key: Option<&str>,
        payload: &T,
        applied_at: Option<DateTime<Utc>>,
    ) -> Result<i64, PortfolioEventError> {
        let json = serde_json::to_string(payload)?;
        let res: Result<i64, sqlx::Error> = match &self.db {
            Database::Postgres(pool) => sqlx::query_scalar(
                "INSERT INTO portfolio_events (scope, kind, event_key, payload_json, applied_at) \
                     VALUES ($1, $2, $3, $4, $5) RETURNING id",
            )
            .bind(scope)
            .bind(kind.as_str())
            .bind(event_key)
            .bind(&json)
            .bind(applied_at)
            .fetch_one(pool)
            .await,
            Database::Sqlite(pool) => sqlx::query_scalar(
                "INSERT INTO portfolio_events (scope, kind, event_key, payload_json, applied_at) \
                     VALUES (?, ?, ?, ?, ?) RETURNING id",
            )
            .bind(scope)
            .bind(kind.as_str())
            .bind(event_key)
            .bind(&json)
            .bind(applied_at)
            .fetch_one(pool)
            .await,
        };
        match res {
            Ok(id) => Ok(id),
            Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                Err(PortfolioEventError::Duplicate {
                    scope: scope.to_owned(),
                    event_key: event_key.unwrap_or_default().to_owned(),
                })
            }
            Err(e) => Err(e.into()),
        }
    }

    /// Events with id > `after_id` in id order, at most `limit`.
    pub async fn page(
        &self,
        scope: &str,
        after_id: i64,
        limit: u32,
    ) -> Result<Vec<PortfolioEventRow>, PortfolioEventError> {
        let mut out = Vec::new();
        match &self.db {
            Database::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT id, kind, event_key, payload_json, archived, applied_at FROM portfolio_events \
                     WHERE scope = $1 AND id > $2 ORDER BY id ASC LIMIT $3",
                )
                .bind(scope)
                .bind(after_id)
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?;
                for r in rows {
                    let kind: String = r.try_get("kind")?;
                    out.push(PortfolioEventRow {
                        id: r.try_get("id")?,
                        kind: PortfolioEventKind::parse(&kind)?,
                        event_key: r.try_get("event_key")?,
                        payload_json: r.try_get("payload_json")?,
                        archived: r.try_get("archived")?,
                        applied_at: r.try_get("applied_at")?,
                    });
                }
            }
            Database::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT id, kind, event_key, payload_json, archived, applied_at FROM portfolio_events \
                     WHERE scope = ? AND id > ? ORDER BY id ASC LIMIT ?",
                )
                .bind(scope)
                .bind(after_id)
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?;
                for r in rows {
                    let kind: String = r.try_get("kind")?;
                    let archived: i64 = r.try_get("archived")?;
                    out.push(PortfolioEventRow {
                        id: r.try_get("id")?,
                        kind: PortfolioEventKind::parse(&kind)?,
                        event_key: r.try_get("event_key")?,
                        payload_json: r.try_get("payload_json")?,
                        archived: archived != 0,
                        applied_at: r.try_get("applied_at")?,
                    });
                }
            }
        }
        Ok(out)
    }

    /// In one transaction: insert a `PortfolioJournal` day-end archive for `scope` and mark this
    /// scope's events with id <= `through_id` as archived. A failed archive insert rolls back.
    pub async fn archive_journal<T: Serialize>(
        &self,
        scope: &str,
        as_of: DateTime<Utc>,
        schema_version: u32,
        item_count: u64,
        payload: &T,
        through_id: i64,
    ) -> Result<(), PortfolioEventError> {
        let as_of = as_of.trunc_subsecs(6);
        let json = serde_json::to_string(payload)?;
        let count = i64::try_from(item_count)
            .map_err(|_| PortfolioEventError::Corrupt(format!("item_count {item_count}")))?;
        let kind = ArchiveKind::PortfolioJournal;
        match &self.db {
            Database::Postgres(pool) => {
                let mut tx = pool.begin().await?;
                insert_pg(&mut tx, kind, scope, as_of, schema_version, count, &json).await?;
                sqlx::query(
                    "UPDATE portfolio_events SET archived = TRUE WHERE scope = $1 AND id <= $2",
                )
                .bind(scope)
                .bind(through_id)
                .execute(&mut *tx)
                .await?;
                tx.commit().await?;
            }
            Database::Sqlite(pool) => {
                let mut tx = pool.begin().await?;
                insert_sqlite(&mut tx, kind, scope, as_of, schema_version, count, &json).await?;
                sqlx::query("UPDATE portfolio_events SET archived = 1 WHERE scope = ? AND id <= ?")
                    .bind(scope)
                    .bind(through_id)
                    .execute(&mut *tx)
                    .await?;
                tx.commit().await?;
            }
        }
        Ok(())
    }
}
