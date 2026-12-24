//! Durable first answer per REST idempotency key (runtime gap 0021, plan 0018).
//!
//! Each row holds one key's order and refusal bodies as opaque JSON strings owned by the API
//! layer. `claim` is an atomic insert; `save` updates the outcome for the owning caller only.

use async_trait::async_trait;
use std::str::FromStr;

use chrono::{DateTime, Utc};
use rust_decimal::Decimal;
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
    /// The key was settled (its row deleted) and can no longer be claimed.
    #[error("ledger id settled: {ledger_id}")]
    Settled {
        /// The settled key.
        ledger_id: String,
        /// The caller that owned the key when it settled.
        owner: String,
    },
    /// A stored position quantity is not a decimal.
    #[error("corrupt position quantity {value:?} for {owner}")]
    CorruptQuantity {
        /// Position owner.
        owner: String,
        /// Opaque instrument key.
        instrument_json: String,
        /// The stored text.
        value: String,
    },
}

/// A terminal ledger row to fold into a settled position.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettledRow {
    /// Idempotency key of the terminal row.
    pub ledger_id: String,
    /// Caller that owns the row.
    pub owner: String,
    /// Opaque serialized instrument the row trades.
    pub instrument_json: String,
    /// Signed filled quantity of the row (buys positive, sells negative).
    pub signed_qty: Decimal,
}

/// A settled per-(owner, instrument) position folded from deleted ledger rows.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredLedgerPosition {
    /// Position owner.
    pub owner: String,
    /// Opaque serialized instrument.
    pub instrument_json: String,
    /// Exact signed net quantity.
    pub quantity: Decimal,
    /// Last change time.
    pub updated_at: DateTime<Utc>,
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
    /// False from the claim until the first save after submit. A refused row is answered from
    /// its refusal, whatever this says.
    pub submitted: bool,
}

/// Position in the `(updated_at, ledger_id)` order of `terminal_before`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LedgerCursor {
    /// `updated_at` of the last row seen.
    pub updated_at: DateTime<Utc>,
    /// `ledger_id` of the last row seen.
    pub ledger_id: String,
}

/// Why `settle` skipped a row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SettleSkipReason {
    /// The stored position quantity is not a decimal.
    CorruptQuantity {
        /// The stored text.
        value: String,
    },
    /// Adding the row would overflow `Decimal`.
    Overflow,
}

/// A row `settle` left in the ledger.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SettleSkip {
    /// Idempotency key of the skipped row.
    pub ledger_id: String,
    /// Why it was skipped.
    pub reason: SettleSkipReason,
}

/// Result of one `settle` call.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct SettleOutcome {
    /// Ledger rows deleted.
    pub deleted: u64,
    /// Rows skipped and kept in the ledger.
    pub skipped: Vec<SettleSkip>,
}

/// Port over the durable order ledger.
#[async_trait]
pub trait OrderLedgerRepository: Send + Sync {
    /// Atomic insert; `Duplicate` if the key exists, whatever the owner; `Settled` if a
    /// settled-key tombstone exists. The tombstone check is part of the insert statement, and
    /// on PostgreSQL it runs under the key's advisory lock so it waits for a concurrent settle.
    async fn claim(&self, row: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError>;
    /// Update outcome fields of an existing row owned by `row.owner`, and mark it submitted.
    /// The server saves only orders held in memory, which it records just before submitting
    /// them; a crash between the two leaves a row marked submitted that never reached the
    /// venue (paper cancels it at restart; a live venue needs the broker lookup, gap 0053).
    async fn save(&self, row: &StoredLedgerRow) -> Result<(), OrderLedgerStoreError>;
    /// Fetch one row.
    async fn get(&self, ledger_id: &str) -> Result<Option<StoredLedgerRow>, OrderLedgerStoreError>;
    /// Every open row plus terminal rows updated at or after `since`, by `(created_at, ledger_id)`.
    async fn load_since(
        &self,
        since: DateTime<Utc>,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError>;
    /// Terminal rows updated before `cutoff`, oldest first, strictly after `after` when given,
    /// at most `limit`.
    async fn terminal_before(
        &self,
        cutoff: DateTime<Utc>,
        after: Option<&LedgerCursor>,
        limit: u32,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError>;
    /// Fold `rows` into settled positions and delete them from the ledger, all in one
    /// transaction. A row already gone or not terminal (e.g. settled by another replica)
    /// deletes and adds nothing, so a row counts once. A row whose stored position quantity is
    /// corrupt, or whose sum would overflow, is skipped (kept, nothing added) and reported;
    /// the rest of the batch still settles. Rows are processed in `(owner, instrument,
    /// ledger_id)` order and, on PostgreSQL, every key's advisory lock is taken up front in
    /// `ledger_id` order, so concurrent settles and claims cannot deadlock.
    async fn settle(
        &self,
        rows: &[SettledRow],
        now: DateTime<Utc>,
    ) -> Result<SettleOutcome, OrderLedgerStoreError>;
    /// Every settled position, ordered by owner then instrument.
    async fn load_positions(&self) -> Result<Vec<StoredLedgerPosition>, OrderLedgerStoreError>;
    /// Delete settled-key tombstones older than `cutoff`; returns how many were deleted.
    async fn prune_settled_keys_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, OrderLedgerStoreError>;
    /// Delete a claimed row only if its owner and `order_json` still match and it was never
    /// saved after submit (`submitted = FALSE`); returns whether a row was deleted. A submitted
    /// order is never deleted, even if its JSON did not change.
    async fn release_claim(
        &self,
        ledger_id: &str,
        owner: &str,
        order_json: &str,
    ) -> Result<bool, OrderLedgerStoreError>;
}

fn parse_qty(
    owner: &str,
    instrument_json: &str,
    value: &str,
) -> Result<Decimal, OrderLedgerStoreError> {
    Decimal::from_str(value).map_err(|_| OrderLedgerStoreError::CorruptQuantity {
        owner: owner.to_owned(),
        instrument_json: instrument_json.to_owned(),
        value: value.to_owned(),
    })
}

const COLUMNS: &str =
    "ledger_id, owner, order_json, refusal_json, terminal, created_at, updated_at, submitted";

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
        submitted: row.try_get("submitted")?,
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
        let pg = !self.db.is_sqlite();
        let res: Result<u64, sqlx::Error> = with_executor!(&self.db, |ex| {
            async {
                let mut tx = ex.begin().await?;
                if pg {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                        .bind(&row.ledger_id)
                        .execute(&mut *tx)
                        .await?;
                }
                let n = sqlx::query(
                    "INSERT INTO order_ledger \
                     (ledger_id, owner, order_json, refusal_json, terminal, created_at, updated_at, \
                     submitted) \
                     SELECT $1, $2, $3, $4, $5, $6, $7, $8 \
                     WHERE NOT EXISTS \
                     (SELECT 1 FROM order_ledger_settled_keys WHERE ledger_id = $1)",
                )
                .bind(&row.ledger_id)
                .bind(&row.owner)
                .bind(&row.order_json)
                .bind(&row.refusal_json)
                .bind(row.terminal)
                .bind(row.created_at)
                .bind(row.updated_at)
                .bind(row.submitted)
                .execute(&mut *tx)
                .await?
                .rows_affected();
                tx.commit().await?;
                Ok(n)
            }
            .await
        });
        match res {
            Ok(0) => {
                let owner: Option<String> = with_executor!(&self.db, |ex| {
                    sqlx::query_scalar(
                        "SELECT owner FROM order_ledger_settled_keys WHERE ledger_id = $1",
                    )
                    .bind(&row.ledger_id)
                    .fetch_optional(ex)
                    .await
                })?;
                match owner {
                    Some(owner) => Err(OrderLedgerStoreError::Settled {
                        ledger_id: row.ledger_id.clone(),
                        owner,
                    }),
                    // Tombstone pruned between the insert and the lookup: the caller may retry.
                    None => Err(OrderLedgerStoreError::Duplicate(row.ledger_id.clone())),
                }
            }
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
                 updated_at = $4, submitted = TRUE \
                 WHERE ledger_id = $5 AND owner = $6 AND terminal = FALSE",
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

    async fn terminal_before(
        &self,
        cutoff: DateTime<Utc>,
        after: Option<&LedgerCursor>,
        limit: u32,
    ) -> Result<Vec<StoredLedgerRow>, OrderLedgerStoreError> {
        let sql = match after {
            None => format!(
                "SELECT {COLUMNS} FROM order_ledger WHERE terminal = TRUE AND updated_at < $1 \
                 ORDER BY updated_at ASC, ledger_id ASC LIMIT $2"
            ),
            Some(_) => format!(
                "SELECT {COLUMNS} FROM order_ledger WHERE terminal = TRUE AND updated_at < $1 \
                 AND (updated_at > $2 OR (updated_at = $2 AND ledger_id > $3)) \
                 ORDER BY updated_at ASC, ledger_id ASC LIMIT $4"
            ),
        };
        let mut out = Vec::new();
        match &self.db {
            Database::Postgres(p) => {
                let q = sqlx::query(&sql).bind(cutoff);
                let q = match after {
                    None => q.bind(i64::from(limit)),
                    Some(c) => q
                        .bind(c.updated_at)
                        .bind(&c.ledger_id)
                        .bind(i64::from(limit)),
                };
                for r in q.fetch_all(p).await? {
                    out.push(from_row(&r)?);
                }
            }
            Database::Sqlite(p) => {
                let q = sqlx::query(&sql).bind(cutoff);
                let q = match after {
                    None => q.bind(i64::from(limit)),
                    Some(c) => q
                        .bind(c.updated_at)
                        .bind(&c.ledger_id)
                        .bind(i64::from(limit)),
                };
                for r in q.fetch_all(p).await? {
                    out.push(from_row(&r)?);
                }
            }
        }
        Ok(out)
    }

    async fn settle(
        &self,
        rows: &[SettledRow],
        now: DateTime<Utc>,
    ) -> Result<SettleOutcome, OrderLedgerStoreError> {
        let lock = if self.db.is_sqlite() {
            ""
        } else {
            " FOR UPDATE"
        };
        let select = format!(
            "SELECT quantity FROM order_ledger_positions WHERE owner = $1 AND instrument_json = $2{lock}"
        );
        macro_rules! delete_ledger_row {
            ($tx:ident, $r:ident) => {
                sqlx::query(
                    "DELETE FROM order_ledger WHERE ledger_id = $1 AND owner = $2 \
                     AND terminal = TRUE",
                )
                .bind(&$r.ledger_id)
                .bind(&$r.owner)
                .execute(&mut *$tx)
                .await?
                .rows_affected()
            };
        }
        macro_rules! tombstone {
            ($tx:ident, $r:ident) => {
                sqlx::query(
                    "INSERT INTO order_ledger_settled_keys (ledger_id, owner, settled_at) \
                     VALUES ($1, $2, $3) ON CONFLICT (ledger_id) DO NOTHING",
                )
                .bind(&$r.ledger_id)
                .bind(&$r.owner)
                .bind(now)
                .execute(&mut *$tx)
                .await?
            };
        }
        macro_rules! clean_placeholder {
            ($tx:ident, $r:ident) => {
                sqlx::query(
                    "DELETE FROM order_ledger_positions WHERE owner = $1 \
                     AND instrument_json = $2 AND quantity = '0'",
                )
                .bind(&$r.owner)
                .bind(&$r.instrument_json)
                .execute(&mut *$tx)
                .await?
            };
        }
        let mut sorted: Vec<&SettledRow> = rows.iter().collect();
        sorted.sort_by(|a, b| {
            (&a.owner, &a.instrument_json, &a.ledger_id).cmp(&(
                &b.owner,
                &b.instrument_json,
                &b.ledger_id,
            ))
        });
        let mut lock_ids: Vec<&str> = rows.iter().map(|r| r.ledger_id.as_str()).collect();
        lock_ids.sort_unstable();
        lock_ids.dedup();
        let pg = !self.db.is_sqlite();
        let check = format!(
            "SELECT 1 FROM order_ledger WHERE ledger_id = $1 AND owner = $2 \
             AND terminal = TRUE{lock}"
        );
        with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            let mut outcome = SettleOutcome::default();
            if pg {
                for id in &lock_ids {
                    sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1, 0))")
                        .bind(*id)
                        .execute(&mut *tx)
                        .await?;
                }
            }
            for r in sorted.iter().copied() {
                if r.signed_qty.is_zero() {
                    let n = delete_ledger_row!(tx, r);
                    if n > 0 {
                        tombstone!(tx, r);
                    }
                    outcome.deleted += n;
                    continue;
                }
                sqlx::query(
                    "INSERT INTO order_ledger_positions (owner, instrument_json, quantity, \
                     updated_at) VALUES ($1, $2, '0', $3) \
                     ON CONFLICT (owner, instrument_json) DO NOTHING",
                )
                .bind(&r.owner)
                .bind(&r.instrument_json)
                .bind(now)
                .execute(&mut *tx)
                .await?;
                let live: Option<i32> = sqlx::query_scalar(&check)
                    .bind(&r.ledger_id)
                    .bind(&r.owner)
                    .fetch_optional(&mut *tx)
                    .await?;
                if live.is_none() {
                    // Already settled (or not terminal): nothing to add, nothing to report.
                    {
                        clean_placeholder!(tx, r);
                    }
                    continue;
                }
                let old: String = sqlx::query_scalar(&select)
                    .bind(&r.owner)
                    .bind(&r.instrument_json)
                    .fetch_one(&mut *tx)
                    .await?;
                let Ok(old_qty) = Decimal::from_str(&old) else {
                    outcome.skipped.push(SettleSkip {
                        ledger_id: r.ledger_id.clone(),
                        reason: SettleSkipReason::CorruptQuantity { value: old },
                    });
                    {
                        clean_placeholder!(tx, r);
                    }
                    continue;
                };
                let Some(total) = old_qty.checked_add(r.signed_qty) else {
                    outcome.skipped.push(SettleSkip {
                        ledger_id: r.ledger_id.clone(),
                        reason: SettleSkipReason::Overflow,
                    });
                    {
                        clean_placeholder!(tx, r);
                    }
                    continue;
                };
                if delete_ledger_row!(tx, r) != 1 {
                    {
                        clean_placeholder!(tx, r);
                    }
                    continue;
                }
                tombstone!(tx, r);
                outcome.deleted += 1;
                if total.is_zero() {
                    sqlx::query(
                        "DELETE FROM order_ledger_positions \
                         WHERE owner = $1 AND instrument_json = $2",
                    )
                    .bind(&r.owner)
                    .bind(&r.instrument_json)
                    .execute(&mut *tx)
                    .await?;
                } else {
                    sqlx::query(
                        "UPDATE order_ledger_positions SET quantity = $1, updated_at = $2 \
                         WHERE owner = $3 AND instrument_json = $4",
                    )
                    .bind(total.normalize().to_string())
                    .bind(now)
                    .bind(&r.owner)
                    .bind(&r.instrument_json)
                    .execute(&mut *tx)
                    .await?;
                }
            }
            tx.commit().await?;
            Ok::<SettleOutcome, OrderLedgerStoreError>(outcome)
        })
    }

    async fn prune_settled_keys_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, OrderLedgerStoreError> {
        let n = with_executor!(&self.db, |ex| {
            sqlx::query("DELETE FROM order_ledger_settled_keys WHERE settled_at < $1")
                .bind(cutoff)
                .execute(ex)
                .await
                .map(|r| r.rows_affected())
        })?;
        Ok(n)
    }

    async fn release_claim(
        &self,
        ledger_id: &str,
        owner: &str,
        order_json: &str,
    ) -> Result<bool, OrderLedgerStoreError> {
        let n = with_executor!(&self.db, |ex| {
            sqlx::query(
                "DELETE FROM order_ledger WHERE ledger_id = $1 AND owner = $2 \
                 AND order_json = $3 \
                 AND submitted = FALSE",
            )
            .bind(ledger_id)
            .bind(owner)
            .bind(order_json)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })?;
        Ok(n > 0)
    }

    async fn load_positions(&self) -> Result<Vec<StoredLedgerPosition>, OrderLedgerStoreError> {
        let sql = "SELECT owner, instrument_json, quantity, updated_at FROM \
                   order_ledger_positions ORDER BY owner, instrument_json";
        let mut out = Vec::new();
        match &self.db {
            Database::Postgres(p) => {
                for r in sqlx::query(sql).fetch_all(p).await? {
                    out.push(position_row(&r)?);
                }
            }
            Database::Sqlite(p) => {
                for r in sqlx::query(sql).fetch_all(p).await? {
                    out.push(position_row(&r)?);
                }
            }
        }
        Ok(out)
    }
}

fn position_row<R>(row: &R) -> Result<StoredLedgerPosition, OrderLedgerStoreError>
where
    R: sqlx::Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    DateTime<Utc>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
{
    let owner: String = row.try_get("owner")?;
    let instrument_json: String = row.try_get("instrument_json")?;
    let raw: String = row.try_get("quantity")?;
    let quantity = parse_qty(&owner, &instrument_json, &raw)?;
    Ok(StoredLedgerPosition {
        owner,
        instrument_json,
        quantity,
        updated_at: row.try_get("updated_at")?,
    })
}
