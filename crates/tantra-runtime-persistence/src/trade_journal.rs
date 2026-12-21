//! Durable per-owner trade journal: accounts, closed trades with annotations, and daily notes.
//!
//! Every query binds the owner, so one owner never sees or changes another owner's rows. Values
//! are serialized as JSON (decimals stay exact strings); dates are canonical `YYYY-MM-DD` text so
//! range comparison is lexical in both dialects.

use crate::{Database, with_executor};
use chrono::{Datelike, NaiveDate};
use rust_decimal::Decimal;
use sqlx::Row;
use tantra_ledger::performance::Money;
use tantra_ledger::performance::model::{
    ClosedTrade, JournalAccount, JournalAccountId, JournalNote, TradeAnnotation,
};
use thiserror::Error;

/// Maximum journal accounts per owner.
pub const MAX_JOURNAL_ACCOUNTS: usize = 256;
/// Maximum journal notes per owner.
pub const MAX_JOURNAL_NOTES: usize = 10_000;
/// Maximum closed trades returned by one query.
pub const MAX_JOURNAL_TRADES_PER_QUERY: usize = 100_000;

const SCHEMA_VERSION: i64 = 1;

/// Trade journal store errors.
#[derive(Debug, Error)]
pub enum TradeJournalError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// Payload JSON could not be (de)serialized.
    #[error("trade journal json error: {0}")]
    Json(#[from] serde_json::Error),
    /// The journal account does not exist for this owner.
    #[error("journal account not found: {0}")]
    AccountNotFound(String),
    /// The journal account already exists for this owner.
    #[error("journal account already exists: {0}")]
    AccountAlreadyExists(String),
    /// The closed trade does not exist for this owner.
    #[error("closed trade not found: {0}")]
    TradeNotFound(String),
    /// A collection is at its cap.
    #[error("{collection} capacity exceeded (limit {limit})")]
    CapacityExceeded {
        /// Collection name.
        collection: &'static str,
        /// The cap.
        limit: usize,
    },
    /// A stored row or value is out of range or unparseable.
    #[error("corrupt trade journal row: {0}")]
    Corrupt(String),
}

impl TradeJournalError {
    /// The database could not be reached, so it said nothing about the request itself.
    pub fn is_unreachable(&self) -> bool {
        matches!(
            self,
            Self::Database(sqlx::Error::Io(_) | sqlx::Error::Tls(_) | sqlx::Error::PoolTimedOut)
        )
    }

    /// The same request may succeed later.
    pub fn is_retryable(&self) -> bool {
        matches!(self, Self::Database(_))
    }
}

/// Partial update of a trade annotation.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct AnnotationPatch {
    /// Replacement tags.
    pub tags: Option<Vec<String>>,
    /// Replacement rating.
    pub rating: Option<u8>,
    /// Replacement review text.
    pub review: Option<String>,
    /// Replacement planned risk amount (in the trade's currency).
    pub planned_risk: Option<Decimal>,
}

impl AnnotationPatch {
    /// Fields left `None` keep their current value; planned_risk takes the trade's currency.
    pub fn apply(self, trade: &ClosedTrade) -> TradeAnnotation {
        let mut a = trade.annotation.clone();
        if let Some(tags) = self.tags {
            a.tags = tags;
        }
        if let Some(rating) = self.rating {
            a.rating = Some(rating);
        }
        if let Some(review) = self.review {
            a.review = Some(review);
        }
        if let Some(risk) = self.planned_risk {
            a.planned_risk = Some(Money::new(risk, trade.realized_pnl.currency()));
        }
        a
    }
}

/// Per-owner durable trade journal.
#[async_trait::async_trait]
pub trait TradeJournalRepository: Send + Sync {
    /// Journal accounts of the owner, sorted by id.
    async fn accounts(&self, owner: &str) -> Result<Vec<JournalAccount>, TradeJournalError>;
    /// Create an account; fails when the id exists or the owner is at the cap.
    async fn create_account(
        &self,
        owner: &str,
        account: &JournalAccount,
    ) -> Result<(), TradeJournalError>;
    /// Inclusive exit-date range, sorted by (exit_date, trade_id). More than
    /// MAX_JOURNAL_TRADES_PER_QUERY rows is CapacityExceeded{collection:"closed_trades"}, never a
    /// truncated answer.
    async fn closed_trades(
        &self,
        owner: &str,
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
    ) -> Result<Vec<ClosedTrade>, TradeJournalError>;
    /// Insert once; false when this trade id is already stored for the owner (the stored row,
    /// including its annotation, is kept).
    async fn record_closed_trade(
        &self,
        owner: &str,
        trade: &ClosedTrade,
    ) -> Result<bool, TradeJournalError>;
    /// Merge a patch into the stored annotation and return the result.
    async fn annotate(
        &self,
        owner: &str,
        trade_id: &str,
        patch: AnnotationPatch,
    ) -> Result<TradeAnnotation, TradeJournalError>;
    /// Notes of an account sorted by day; an unknown account yields an empty list.
    async fn notes(
        &self,
        owner: &str,
        account: &JournalAccountId,
    ) -> Result<Vec<JournalNote>, TradeJournalError>;
    /// Create or replace the note of that account and day.
    async fn set_note(&self, owner: &str, note: &JournalNote) -> Result<(), TradeJournalError>;
}

/// SQL implementation of [`TradeJournalRepository`] (PostgreSQL and SQLite).
#[derive(Clone)]
pub struct SqlxTradeJournalStore {
    db: Database,
}

impl std::fmt::Debug for SqlxTradeJournalStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlxTradeJournalStore")
            .finish_non_exhaustive()
    }
}

impl SqlxTradeJournalStore {
    /// Create a store over the given database.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }

    /// Rewrite `?` placeholders as `$n` for PostgreSQL.
    fn sql(&self, q: &str) -> String {
        if self.db.is_sqlite() {
            return q.to_owned();
        }
        let mut out = String::with_capacity(q.len() + 8);
        let mut n = 0;
        for c in q.chars() {
            if c == '?' {
                n += 1;
                out.push('$');
                out.push_str(&n.to_string());
            } else {
                out.push(c);
            }
        }
        out
    }
}

/// Serializes an owner's capped writes on PostgreSQL until the transaction ends, so two of them
/// cannot both count the same free slot. SQLite has a single writer and needs no lock.
const PG_OWNER_LOCK: &str = "SELECT pg_advisory_xact_lock(hashtext($1))";

fn day_text(d: NaiveDate) -> Result<String, TradeJournalError> {
    if !(0..=9999).contains(&d.year()) {
        return Err(TradeJournalError::Corrupt(format!("date {d} out of range")));
    }
    Ok(d.format("%Y-%m-%d").to_string())
}

fn parse_day(s: &str) -> Result<NaiveDate, TradeJournalError> {
    NaiveDate::parse_from_str(s, "%Y-%m-%d")
        .map_err(|e| TradeJournalError::Corrupt(format!("date {s:?}: {e}")))
}

fn check_version(v: i64) -> Result<(), TradeJournalError> {
    if v == SCHEMA_VERSION {
        Ok(())
    } else {
        Err(TradeJournalError::Corrupt(format!("schema_version {v}")))
    }
}

fn decode_trade(
    payload: &str,
    annotation: &str,
    version: i64,
) -> Result<ClosedTrade, TradeJournalError> {
    check_version(version)?;
    let mut t: ClosedTrade = serde_json::from_str(payload)?;
    t.annotation = serde_json::from_str(annotation)?;
    Ok(t)
}

fn map_unique(e: sqlx::Error, id: &str) -> TradeJournalError {
    match e {
        sqlx::Error::Database(d) if d.is_unique_violation() => {
            TradeJournalError::AccountAlreadyExists(id.to_owned())
        }
        e => e.into(),
    }
}

#[async_trait::async_trait]
impl TradeJournalRepository for SqlxTradeJournalStore {
    async fn accounts(&self, owner: &str) -> Result<Vec<JournalAccount>, TradeJournalError> {
        let q = self.sql(
            "SELECT payload_json, schema_version FROM trade_journal_accounts \
             WHERE owner = ? ORDER BY account_id",
        );
        let rows: Vec<(String, i64)> = with_executor!(&self.db, |ex| {
            let rows = sqlx::query(&q).bind(owner).fetch_all(ex).await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push((
                    r.try_get::<String, _>("payload_json")?,
                    r.try_get::<i64, _>("schema_version")?,
                ));
            }
            out
        });
        let mut out = Vec::with_capacity(rows.len());
        for (payload, version) in rows {
            check_version(version)?;
            out.push(serde_json::from_str(&payload)?);
        }
        Ok(out)
    }

    async fn create_account(
        &self,
        owner: &str,
        account: &JournalAccount,
    ) -> Result<(), TradeJournalError> {
        let id = account.id.as_str();
        let payload = serde_json::to_string(account)?;
        // The write comes first so SQLite holds the write lock before any read; a read-then-write
        // transaction fails as "database is locked" when another writer commits in between.
        let count = self.sql("SELECT COUNT(*) FROM trade_journal_accounts WHERE owner = ?");
        let insert = self.sql(
            "INSERT INTO trade_journal_accounts (owner, account_id, schema_version, payload_json) \
             VALUES (?, ?, ?, ?)",
        );
        with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            if !self.db.is_sqlite() {
                sqlx::query(PG_OWNER_LOCK)
                    .bind(owner)
                    .execute(&mut *tx)
                    .await?;
            }
            sqlx::query(&insert)
                .bind(owner)
                .bind(id)
                .bind(SCHEMA_VERSION)
                .bind(&payload)
                .execute(&mut *tx)
                .await
                .map_err(|e| map_unique(e, id))?;
            let n: i64 = sqlx::query_scalar(&count)
                .bind(owner)
                .fetch_one(&mut *tx)
                .await?;
            if usize::try_from(n).unwrap_or(usize::MAX) > MAX_JOURNAL_ACCOUNTS {
                return Err(TradeJournalError::CapacityExceeded {
                    collection: "accounts",
                    limit: MAX_JOURNAL_ACCOUNTS,
                });
            }
            tx.commit().await?;
        });
        Ok(())
    }

    async fn closed_trades(
        &self,
        owner: &str,
        from: Option<NaiveDate>,
        to: Option<NaiveDate>,
    ) -> Result<Vec<ClosedTrade>, TradeJournalError> {
        let lo = match from {
            Some(d) => day_text(d)?,
            None => "0000-01-01".to_owned(),
        };
        let hi = match to {
            Some(d) => day_text(d)?,
            None => "9999-12-31".to_owned(),
        };
        let limit = i64::try_from(MAX_JOURNAL_TRADES_PER_QUERY + 1).unwrap_or(i64::MAX);
        let q = self.sql(
            "SELECT payload_json, annotation_json, schema_version FROM trade_journal_trades \
             WHERE owner = ? AND exit_date >= ? AND exit_date <= ? \
             ORDER BY exit_date, trade_id LIMIT ?",
        );
        let rows: Vec<(String, String, i64)> = with_executor!(&self.db, |ex| {
            let rows = sqlx::query(&q)
                .bind(owner)
                .bind(&lo)
                .bind(&hi)
                .bind(limit)
                .fetch_all(ex)
                .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push((
                    r.try_get::<String, _>("payload_json")?,
                    r.try_get::<String, _>("annotation_json")?,
                    r.try_get::<i64, _>("schema_version")?,
                ));
            }
            out
        });
        if rows.len() > MAX_JOURNAL_TRADES_PER_QUERY {
            return Err(TradeJournalError::CapacityExceeded {
                collection: "closed_trades",
                limit: MAX_JOURNAL_TRADES_PER_QUERY,
            });
        }
        rows.iter()
            .map(|(p, a, v)| decode_trade(p, a, *v))
            .collect()
    }

    async fn record_closed_trade(
        &self,
        owner: &str,
        trade: &ClosedTrade,
    ) -> Result<bool, TradeJournalError> {
        let exit = day_text(trade.exit_date)?;
        let payload = serde_json::to_string(trade)?;
        let annotation = serde_json::to_string(&trade.annotation)?;
        let q = self.sql(
            "INSERT INTO trade_journal_trades \
             (owner, trade_id, exit_date, schema_version, payload_json, annotation_json) \
             VALUES (?, ?, ?, ?, ?, ?) ON CONFLICT (owner, trade_id) DO NOTHING",
        );
        let affected: u64 = with_executor!(&self.db, |ex| {
            sqlx::query(&q)
                .bind(owner)
                .bind(trade.trade_id.as_str())
                .bind(&exit)
                .bind(SCHEMA_VERSION)
                .bind(&payload)
                .bind(&annotation)
                .execute(ex)
                .await?
                .rows_affected()
        });
        Ok(affected > 0)
    }

    async fn annotate(
        &self,
        owner: &str,
        trade_id: &str,
        patch: AnnotationPatch,
    ) -> Result<TradeAnnotation, TradeJournalError> {
        // The no-op UPDATE takes the row/write lock before the read, so concurrent patches
        // serialize and neither is lost; zero rows affected means the trade does not exist.
        let lock = self.sql(
            "UPDATE trade_journal_trades SET annotation_json = annotation_json \
             WHERE owner = ? AND trade_id = ?",
        );
        let select = self.sql(
            "SELECT payload_json, annotation_json, schema_version FROM trade_journal_trades \
             WHERE owner = ? AND trade_id = ?",
        );
        let update = self.sql(
            "UPDATE trade_journal_trades SET annotation_json = ? WHERE owner = ? AND trade_id = ?",
        );
        let merged = with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            let touched = sqlx::query(&lock)
                .bind(owner)
                .bind(trade_id)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            if touched == 0 {
                return Err(TradeJournalError::TradeNotFound(trade_id.to_owned()));
            }
            let row = sqlx::query(&select)
                .bind(owner)
                .bind(trade_id)
                .fetch_one(&mut *tx)
                .await?;
            let trade = decode_trade(
                &row.try_get::<String, _>("payload_json")?,
                &row.try_get::<String, _>("annotation_json")?,
                row.try_get::<i64, _>("schema_version")?,
            )?;
            let merged = patch.apply(&trade);
            let json = serde_json::to_string(&merged)?;
            sqlx::query(&update)
                .bind(&json)
                .bind(owner)
                .bind(trade_id)
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
            merged
        });
        Ok(merged)
    }

    async fn notes(
        &self,
        owner: &str,
        account: &JournalAccountId,
    ) -> Result<Vec<JournalNote>, TradeJournalError> {
        let q = self.sql(
            "SELECT day, note_text FROM trade_journal_notes \
             WHERE owner = ? AND account_id = ? ORDER BY day",
        );
        let rows: Vec<(String, String)> = with_executor!(&self.db, |ex| {
            let rows = sqlx::query(&q)
                .bind(owner)
                .bind(account.as_str())
                .fetch_all(ex)
                .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push((
                    r.try_get::<String, _>("day")?,
                    r.try_get::<String, _>("note_text")?,
                ));
            }
            out
        });
        rows.into_iter()
            .map(|(day, text)| Ok(JournalNote::new(account.clone(), parse_day(&day)?, text)))
            .collect()
    }

    async fn set_note(&self, owner: &str, note: &JournalNote) -> Result<(), TradeJournalError> {
        let day = day_text(note.day)?;
        let account = note.account_id.as_str();
        // As in `annotate`: the no-op UPDATE takes the write lock before any read, and touches no
        // row when the account does not exist.
        let lock = self.sql(
            "UPDATE trade_journal_accounts SET schema_version = schema_version \
             WHERE owner = ? AND account_id = ?",
        );
        let existing = self.sql(
            "SELECT 1 FROM trade_journal_notes WHERE owner = ? AND account_id = ? AND day = ?",
        );
        let count = self.sql("SELECT COUNT(*) FROM trade_journal_notes WHERE owner = ?");
        let upsert = self.sql(
            "INSERT INTO trade_journal_notes (owner, account_id, day, note_text) \
             VALUES (?, ?, ?, ?) \
             ON CONFLICT (owner, account_id, day) DO UPDATE SET note_text = excluded.note_text",
        );
        with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            if !self.db.is_sqlite() {
                sqlx::query(PG_OWNER_LOCK)
                    .bind(owner)
                    .execute(&mut *tx)
                    .await?;
            }
            let known = sqlx::query(&lock)
                .bind(owner)
                .bind(account)
                .execute(&mut *tx)
                .await?
                .rows_affected();
            if known == 0 {
                return Err(TradeJournalError::AccountNotFound(account.to_owned()));
            }
            let replacing = sqlx::query(&existing)
                .bind(owner)
                .bind(account)
                .bind(&day)
                .fetch_optional(&mut *tx)
                .await?
                .is_some();
            if !replacing {
                let n: i64 = sqlx::query_scalar(&count)
                    .bind(owner)
                    .fetch_one(&mut *tx)
                    .await?;
                if usize::try_from(n).unwrap_or(usize::MAX) >= MAX_JOURNAL_NOTES {
                    return Err(TradeJournalError::CapacityExceeded {
                        collection: "notes",
                        limit: MAX_JOURNAL_NOTES,
                    });
                }
            }
            sqlx::query(&upsert)
                .bind(owner)
                .bind(account)
                .bind(&day)
                .bind(note.text.as_str())
                .execute(&mut *tx)
                .await?;
            tx.commit().await?;
        });
        Ok(())
    }
}
