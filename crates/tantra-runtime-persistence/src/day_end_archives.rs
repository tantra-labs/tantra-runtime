//! Append-only day-end archives (gap 0058 item d).
//!
//! Each row is a serialized journal snapshot or archived-order batch keyed by
//! `(kind, scope, as_of)`. Rows are inserted once and never overwritten.

use crate::Database;
use chrono::{DateTime, SecondsFormat, SubsecRound, Utc};
use serde::{Serialize, de::DeserializeOwned};
use sqlx::Row;
use thiserror::Error;

/// What an archive row contains.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ArchiveKind {
    /// A serialized portfolio journal snapshot.
    PortfolioJournal,
    /// A batch of archived OMS orders.
    OmsOrders,
}

impl ArchiveKind {
    /// Stable storage tag for this kind.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::PortfolioJournal => "portfolio_journal",
            Self::OmsOrders => "oms_orders",
        }
    }
}

/// Metadata of a stored archive, without its payload.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ArchiveMeta {
    /// Instant the archive describes (microsecond precision).
    pub as_of: DateTime<Utc>,
    /// Schema version of the payload.
    pub schema_version: u32,
    /// Number of items in the payload.
    pub item_count: u64,
}

/// Day-end archive store errors.
#[derive(Debug, Error)]
pub enum DayEndArchiveError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// Payload JSON could not be (de)serialized.
    #[error("archive json error: {0}")]
    Json(#[from] serde_json::Error),
    /// An archive with this key exists; archives are never overwritten.
    #[error("archive already exists: {kind}/{scope}@{as_of}")]
    AlreadyArchived {
        /// Archive kind tag.
        kind: &'static str,
        /// Archive scope.
        scope: String,
        /// Archive instant.
        as_of: DateTime<Utc>,
    },
    /// A stored row has a value out of range or an unparseable timestamp.
    #[error("corrupt archive row: {0}")]
    Corrupt(String),
}

/// Append-only store for day-end archives.
#[derive(Clone)]
pub struct DayEndArchiveStore {
    db: Database,
}

impl std::fmt::Debug for DayEndArchiveStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DayEndArchiveStore").finish_non_exhaustive()
    }
}

fn ts_text(t: DateTime<Utc>) -> String {
    t.to_rfc3339_opts(SecondsFormat::Nanos, true)
}

fn parse_ts(s: &str) -> Result<DateTime<Utc>, DayEndArchiveError> {
    DateTime::parse_from_rfc3339(s)
        .map(|t| t.with_timezone(&Utc))
        .map_err(|e| DayEndArchiveError::Corrupt(format!("as_of {s:?}: {e}")))
}

fn meta(
    as_of: DateTime<Utc>,
    schema_version: i64,
    item_count: i64,
) -> Result<ArchiveMeta, DayEndArchiveError> {
    Ok(ArchiveMeta {
        as_of,
        schema_version: u32::try_from(schema_version)
            .map_err(|_| DayEndArchiveError::Corrupt(format!("schema_version {schema_version}")))?,
        item_count: u64::try_from(item_count)
            .map_err(|_| DayEndArchiveError::Corrupt(format!("item_count {item_count}")))?,
    })
}

fn map_insert(
    res: Result<(), sqlx::Error>,
    kind: ArchiveKind,
    scope: &str,
    as_of: DateTime<Utc>,
) -> Result<(), DayEndArchiveError> {
    match res {
        Ok(()) => Ok(()),
        Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
            Err(DayEndArchiveError::AlreadyArchived {
                kind: kind.as_str(),
                scope: scope.to_owned(),
                as_of,
            })
        }
        Err(e) => Err(e.into()),
    }
}

/// Insert an archive row on a PostgreSQL connection; `as_of` must already be truncated to
/// microseconds.
pub(crate) async fn insert_pg(
    conn: &mut sqlx::PgConnection,
    kind: ArchiveKind,
    scope: &str,
    as_of: DateTime<Utc>,
    schema_version: u32,
    item_count: i64,
    json: &str,
) -> Result<(), DayEndArchiveError> {
    let res = sqlx::query(
        "INSERT INTO day_end_archives \
             (kind, scope, as_of, schema_version, item_count, payload_json) \
             VALUES ($1, $2, $3, $4, $5, $6)",
    )
    .bind(kind.as_str())
    .bind(scope)
    .bind(as_of)
    .bind(i64::from(schema_version))
    .bind(item_count)
    .bind(json)
    .execute(conn)
    .await
    .map(|_| ());
    map_insert(res, kind, scope, as_of)
}

/// Insert an archive row on a SQLite connection; `as_of` must already be truncated to
/// microseconds.
pub(crate) async fn insert_sqlite(
    conn: &mut sqlx::SqliteConnection,
    kind: ArchiveKind,
    scope: &str,
    as_of: DateTime<Utc>,
    schema_version: u32,
    item_count: i64,
    json: &str,
) -> Result<(), DayEndArchiveError> {
    let res = sqlx::query(
        "INSERT INTO day_end_archives \
             (kind, scope, as_of, schema_version, item_count, payload_json) \
             VALUES (?, ?, ?, ?, ?, ?)",
    )
    .bind(kind.as_str())
    .bind(scope)
    .bind(ts_text(as_of))
    .bind(i64::from(schema_version))
    .bind(item_count)
    .bind(json)
    .execute(conn)
    .await
    .map(|_| ());
    map_insert(res, kind, scope, as_of)
}

impl DayEndArchiveStore {
    /// Create a store over the given database.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }

    /// Insert a new archive row; fails with `AlreadyArchived` if the key exists.
    pub async fn save<T: Serialize>(
        &self,
        kind: ArchiveKind,
        scope: &str,
        as_of: DateTime<Utc>,
        schema_version: u32,
        item_count: u64,
        payload: &T,
    ) -> Result<(), DayEndArchiveError> {
        let as_of = as_of.trunc_subsecs(6);
        let json = serde_json::to_string(payload)?;
        let count = i64::try_from(item_count)
            .map_err(|_| DayEndArchiveError::Corrupt(format!("item_count {item_count}")))?;
        match &self.db {
            Database::Postgres(pool) => {
                let mut conn = pool.acquire().await?;
                insert_pg(&mut conn, kind, scope, as_of, schema_version, count, &json).await
            }
            Database::Sqlite(pool) => {
                let mut conn = pool.acquire().await?;
                insert_sqlite(&mut conn, kind, scope, as_of, schema_version, count, &json).await
            }
        }
    }

    /// List archive metadata, newest first, at most `limit` rows, without payloads.
    pub async fn list(
        &self,
        kind: ArchiveKind,
        scope: &str,
        limit: u32,
    ) -> Result<Vec<ArchiveMeta>, DayEndArchiveError> {
        let mut out = Vec::new();
        match &self.db {
            Database::Postgres(pool) => {
                let rows = sqlx::query(
                    "SELECT as_of, schema_version, item_count FROM day_end_archives \
                     WHERE kind = $1 AND scope = $2 ORDER BY as_of DESC LIMIT $3",
                )
                .bind(kind.as_str())
                .bind(scope)
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?;
                for r in rows {
                    let as_of: DateTime<Utc> = r.try_get("as_of")?;
                    out.push(meta(
                        as_of,
                        r.try_get("schema_version")?,
                        r.try_get("item_count")?,
                    )?);
                }
            }
            Database::Sqlite(pool) => {
                let rows = sqlx::query(
                    "SELECT as_of, schema_version, item_count FROM day_end_archives \
                     WHERE kind = ? AND scope = ? ORDER BY as_of DESC LIMIT ?",
                )
                .bind(kind.as_str())
                .bind(scope)
                .bind(i64::from(limit))
                .fetch_all(pool)
                .await?;
                for r in rows {
                    let as_of_text: String = r.try_get("as_of")?;
                    out.push(meta(
                        parse_ts(&as_of_text)?,
                        r.try_get("schema_version")?,
                        r.try_get("item_count")?,
                    )?);
                }
            }
        }
        Ok(out)
    }

    /// Load the payload stored under the exact key, if any.
    pub async fn load<T: DeserializeOwned>(
        &self,
        kind: ArchiveKind,
        scope: &str,
        as_of: DateTime<Utc>,
    ) -> Result<Option<T>, DayEndArchiveError> {
        let as_of = as_of.trunc_subsecs(6);
        let json: Option<String> = match &self.db {
            Database::Postgres(pool) => {
                sqlx::query_scalar(
                    "SELECT payload_json FROM day_end_archives \
                     WHERE kind = $1 AND scope = $2 AND as_of = $3",
                )
                .bind(kind.as_str())
                .bind(scope)
                .bind(as_of)
                .fetch_optional(pool)
                .await?
            }
            Database::Sqlite(pool) => {
                sqlx::query_scalar(
                    "SELECT payload_json FROM day_end_archives \
                     WHERE kind = ? AND scope = ? AND as_of = ?",
                )
                .bind(kind.as_str())
                .bind(scope)
                .bind(ts_text(as_of))
                .fetch_optional(pool)
                .await?
            }
        };
        match json {
            Some(j) => Ok(Some(serde_json::from_str(&j)?)),
            None => Ok(None),
        }
    }
}
