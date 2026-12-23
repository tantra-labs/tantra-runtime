//! Durable operator approval queue (runtime gap 0021).
//!
//! Pending order placements survive a restart: rows carry wall-clock timestamps (not `Instant`),
//! the request body is an opaque JSON string owned by the API layer, and the pending count is
//! bounded by a single insert-if-room statement. The bound is exact on SQLite (writes are
//! serialised) and best-effort across PostgreSQL replicas: under READ COMMITTED two concurrent
//! transactions may both observe room, so the cap can be exceeded by at most the replica count.

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use thiserror::Error;

use crate::{Database, with_executor};

/// Approval store errors.
#[derive(Debug, Error)]
pub enum ApprovalStoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// The pending queue already holds `max_pending` rows.
    #[error("approval queue is full (max {0})")]
    Full(usize),
    /// A row with this queue id already exists.
    #[error("queue id already present: {0}")]
    Duplicate(String),
    /// A stored status string is not a known [`ApprovalStatus`].
    #[error("unknown stored approval status: {0}")]
    BadStatus(String),
}

/// Lifecycle of a queued placement.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ApprovalStatus {
    /// Waiting for an operator.
    Pending,
    /// Approved by an operator.
    Approved,
    /// Rejected by an operator.
    Rejected,
    /// Not decided before its time-to-live elapsed.
    Expired,
}

impl ApprovalStatus {
    fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Approved => "approved",
            Self::Rejected => "rejected",
            Self::Expired => "expired",
        }
    }

    fn parse(s: &str) -> Result<Self, ApprovalStoreError> {
        match s {
            "pending" => Ok(Self::Pending),
            "approved" => Ok(Self::Approved),
            "rejected" => Ok(Self::Rejected),
            "expired" => Ok(Self::Expired),
            other => Err(ApprovalStoreError::BadStatus(other.to_string())),
        }
    }
}

/// One persisted approval row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct StoredApproval {
    /// Idempotency / queue key.
    pub queue_id: String,
    /// Caller that placed the order.
    pub owner: String,
    /// Opaque serialized request.
    pub request_json: String,
    /// Current status.
    pub status: ApprovalStatus,
    /// Enqueue time.
    pub queued_at: DateTime<Utc>,
    /// Decision (or expiry) time.
    pub decided_at: Option<DateTime<Utc>>,
}

const COLUMNS: &str = "queue_id, owner, request_json, status, queued_at, decided_at";

fn from_row<R>(row: &R) -> Result<StoredApproval, ApprovalStoreError>
where
    R: sqlx::Row,
    for<'a> &'a str: sqlx::ColumnIndex<R>,
    String: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    DateTime<Utc>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
    Option<DateTime<Utc>>: sqlx::Type<R::Database> + for<'r> sqlx::Decode<'r, R::Database>,
{
    let status: String = row.try_get("status")?;
    Ok(StoredApproval {
        queue_id: row.try_get("queue_id")?,
        owner: row.try_get("owner")?,
        request_json: row.try_get("request_json")?,
        status: ApprovalStatus::parse(&status)?,
        queued_at: row.try_get("queued_at")?,
        decided_at: row.try_get("decided_at")?,
    })
}

/// Port over the durable approval queue; the server holds `Arc<dyn ApprovalRepository>` so
/// tests can inject a failing store.
#[async_trait]
pub trait ApprovalRepository: Send + Sync {
    /// Queue one placement unless `max_pending` rows are already pending. Returns the item's
    /// 1-based rank among pending items, in the `ORDER BY queued_at ASC, queue_id ASC` order
    /// `list_pending` uses, counted in the insert's transaction: exact at that moment, though an
    /// earlier-stamped enqueue on another replica that commits later can still move it back.
    async fn enqueue(
        &self,
        queue_id: &str,
        owner: &str,
        request_json: &str,
        max_pending: usize,
        now: DateTime<Utc>,
    ) -> Result<usize, ApprovalStoreError>;

    /// Queue a batch of `(queue_id, request_json)` rows in one transaction: all or nothing.
    /// `Full` when the batch does not fit, `Duplicate` when any key already exists. Returns one
    /// 1-based pending rank per row in input order (same ordering as `list_pending`).
    async fn enqueue_all(
        &self,
        rows: &[(String, String)],
        owner: &str,
        max_pending: usize,
        now: DateTime<Utc>,
    ) -> Result<Vec<usize>, ApprovalStoreError>;

    /// Number of pending rows.
    async fn pending_count(&self) -> Result<usize, ApprovalStoreError>;

    /// Pending rows, oldest first.
    async fn list_pending(&self) -> Result<Vec<StoredApproval>, ApprovalStoreError>;

    /// Move a pending row to `Approved` or `Rejected`; `None` when absent or already decided.
    async fn decide(
        &self,
        queue_id: &str,
        decision: ApprovalStatus,
        now: DateTime<Utc>,
    ) -> Result<Option<StoredApproval>, ApprovalStoreError>;

    /// Put an approved item back to pending when its order was never placed.
    async fn reopen(&self, queue_id: &str) -> Result<bool, ApprovalStoreError>;

    /// Mark pending rows queued before `cutoff` as expired; returns how many.
    async fn expire_pending_before(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<u64, ApprovalStoreError>;

    /// Retention: delete decided/expired rows decided before `cutoff`; returns how many.
    async fn purge_decided_before(&self, cutoff: DateTime<Utc>) -> Result<u64, ApprovalStoreError>;

    /// Fetch one row, whatever its status.
    async fn get(&self, queue_id: &str) -> Result<Option<StoredApproval>, ApprovalStoreError>;
}

#[async_trait]
impl ApprovalRepository for ApprovalStore {
    async fn enqueue(
        &self,
        queue_id: &str,
        owner: &str,
        request_json: &str,
        max_pending: usize,
        now: DateTime<Utc>,
    ) -> Result<usize, ApprovalStoreError> {
        ApprovalStore::enqueue(self, queue_id, owner, request_json, max_pending, now).await
    }

    async fn enqueue_all(
        &self,
        rows: &[(String, String)],
        owner: &str,
        max_pending: usize,
        now: DateTime<Utc>,
    ) -> Result<Vec<usize>, ApprovalStoreError> {
        ApprovalStore::enqueue_all(self, rows, owner, max_pending, now).await
    }

    async fn pending_count(&self) -> Result<usize, ApprovalStoreError> {
        ApprovalStore::pending_count(self).await
    }

    async fn list_pending(&self) -> Result<Vec<StoredApproval>, ApprovalStoreError> {
        ApprovalStore::list_pending(self).await
    }

    async fn decide(
        &self,
        queue_id: &str,
        decision: ApprovalStatus,
        now: DateTime<Utc>,
    ) -> Result<Option<StoredApproval>, ApprovalStoreError> {
        ApprovalStore::decide(self, queue_id, decision, now).await
    }

    async fn reopen(&self, queue_id: &str) -> Result<bool, ApprovalStoreError> {
        ApprovalStore::reopen(self, queue_id).await
    }

    async fn expire_pending_before(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<u64, ApprovalStoreError> {
        ApprovalStore::expire_pending_before(self, cutoff, now).await
    }

    async fn purge_decided_before(&self, cutoff: DateTime<Utc>) -> Result<u64, ApprovalStoreError> {
        ApprovalStore::purge_decided_before(self, cutoff).await
    }

    async fn get(&self, queue_id: &str) -> Result<Option<StoredApproval>, ApprovalStoreError> {
        ApprovalStore::get(self, queue_id).await
    }
}

/// Repository over the `approval_queue` table.
#[derive(Debug, Clone)]
pub struct ApprovalStore {
    db: Database,
}

/// 1-based pending rank of `(queued_at = $1, queue_id = $2)` in `list_pending` order.
const RANK: &str = "SELECT COUNT(*) FROM approval_queue WHERE status = 'pending' \
     AND (queued_at < $1 OR (queued_at = $1 AND queue_id <= $2))";

impl ApprovalStore {
    /// Bind to a database handle.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }

    /// Queue a placement unless `max_pending` rows are already pending. Returns the 1-based
    /// pending rank, counted in the same transaction as the insert (see the trait method).
    pub async fn enqueue(
        &self,
        queue_id: &str,
        owner: &str,
        request_json: &str,
        max_pending: usize,
        now: DateTime<Utc>,
    ) -> Result<usize, ApprovalStoreError> {
        const INSERT: &str = "INSERT INTO approval_queue \
             (queue_id, owner, request_json, status, queued_at) \
             SELECT $1, $2, $3, 'pending', $4 \
             WHERE (SELECT COUNT(*) FROM approval_queue WHERE status = 'pending') < $5";
        macro_rules! run {
            ($pool:expr) => {{
                let mut tx = $pool.begin().await?;
                let res = sqlx::query(INSERT)
                    .bind(queue_id)
                    .bind(owner)
                    .bind(request_json)
                    .bind(now)
                    .bind(max_pending as i64)
                    .execute(&mut *tx)
                    .await;
                match res {
                    Ok(r) if r.rows_affected() == 0 => {
                        return Err(ApprovalStoreError::Full(max_pending));
                    }
                    Ok(_) => {}
                    Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                        return Err(ApprovalStoreError::Duplicate(queue_id.to_string()));
                    }
                    Err(e) => return Err(e.into()),
                }
                let n: i64 = sqlx::query_scalar(RANK)
                    .bind(now)
                    .bind(queue_id)
                    .fetch_one(&mut *tx)
                    .await?;
                tx.commit().await?;
                Ok(usize::try_from(n).unwrap_or(0))
            }};
        }
        match &self.db {
            Database::Postgres(p) => run!(p),
            Database::Sqlite(p) => run!(p),
        }
    }

    /// Queue a batch in one transaction: nothing is inserted unless every row fits and no key
    /// exists yet.
    pub async fn enqueue_all(
        &self,
        rows: &[(String, String)],
        owner: &str,
        max_pending: usize,
        now: DateTime<Utc>,
    ) -> Result<Vec<usize>, ApprovalStoreError> {
        const COUNT: &str = "SELECT COUNT(*) FROM approval_queue WHERE status = 'pending'";
        const INSERT: &str = "INSERT INTO approval_queue \
             (queue_id, owner, request_json, status, queued_at) VALUES ($1, $2, $3, 'pending', $4)";
        macro_rules! run {
            ($pool:expr) => {{
                let mut tx = $pool.begin().await?;
                let pending: i64 = sqlx::query_scalar(COUNT).fetch_one(&mut *tx).await?;
                if (pending as usize).saturating_add(rows.len()) > max_pending {
                    return Err(ApprovalStoreError::Full(max_pending));
                }
                for (id, json) in rows {
                    let res = sqlx::query(INSERT)
                        .bind(id)
                        .bind(owner)
                        .bind(json)
                        .bind(now)
                        .execute(&mut *tx)
                        .await;
                    match res {
                        Ok(_) => {}
                        Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                            return Err(ApprovalStoreError::Duplicate(id.clone()));
                        }
                        Err(e) => return Err(e.into()),
                    }
                }
                let mut ranks = Vec::with_capacity(rows.len());
                for (id, _) in rows {
                    let n: i64 = sqlx::query_scalar(RANK)
                        .bind(now)
                        .bind(id)
                        .fetch_one(&mut *tx)
                        .await?;
                    ranks.push(usize::try_from(n).unwrap_or(0));
                }
                tx.commit().await?;
                Ok(ranks)
            }};
        }
        match &self.db {
            Database::Postgres(p) => run!(p),
            Database::Sqlite(p) => run!(p),
        }
    }

    /// Number of pending rows.
    pub async fn pending_count(&self) -> Result<usize, ApprovalStoreError> {
        const COUNT: &str = "SELECT COUNT(*) FROM approval_queue WHERE status = 'pending'";
        let n: i64 = match &self.db {
            Database::Postgres(p) => sqlx::query_scalar(COUNT).fetch_one(p).await?,
            Database::Sqlite(p) => sqlx::query_scalar(COUNT).fetch_one(p).await?,
        };
        Ok(usize::try_from(n).unwrap_or(0))
    }

    /// Fetch one row.
    pub async fn get(&self, queue_id: &str) -> Result<Option<StoredApproval>, ApprovalStoreError> {
        let sql = format!("SELECT {COLUMNS} FROM approval_queue WHERE queue_id = $1");
        match &self.db {
            Database::Postgres(p) => sqlx::query(&sql)
                .bind(queue_id)
                .fetch_optional(p)
                .await?
                .map(|r| from_row(&r))
                .transpose(),
            Database::Sqlite(p) => sqlx::query(&sql)
                .bind(queue_id)
                .fetch_optional(p)
                .await?
                .map(|r| from_row(&r))
                .transpose(),
        }
    }

    /// Pending rows, oldest first.
    pub async fn list_pending(&self) -> Result<Vec<StoredApproval>, ApprovalStoreError> {
        let sql = format!(
            "SELECT {COLUMNS} FROM approval_queue WHERE status = 'pending' \
             ORDER BY queued_at ASC, queue_id ASC"
        );
        let mut out = Vec::new();
        match &self.db {
            Database::Postgres(p) => {
                for r in sqlx::query(&sql).fetch_all(p).await? {
                    out.push(from_row(&r)?);
                }
            }
            Database::Sqlite(p) => {
                for r in sqlx::query(&sql).fetch_all(p).await? {
                    out.push(from_row(&r)?);
                }
            }
        }
        Ok(out)
    }

    /// Move a *pending* row to `Approved` or `Rejected`; `None` when it is absent or already
    /// decided (so a double approval releases the order once).
    pub async fn decide(
        &self,
        queue_id: &str,
        decision: ApprovalStatus,
        now: DateTime<Utc>,
    ) -> Result<Option<StoredApproval>, ApprovalStoreError> {
        debug_assert!(matches!(
            decision,
            ApprovalStatus::Approved | ApprovalStatus::Rejected
        ));
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE approval_queue SET status = $1, decided_at = $2 \
                 WHERE queue_id = $3 AND status = 'pending'",
            )
            .bind(decision.as_str())
            .bind(now)
            .bind(queue_id)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })?;
        if affected == 0 {
            return Ok(None);
        }
        self.get(queue_id).await
    }

    /// Put an approved item back to pending when its order was never placed; `true` when a row
    /// changed.
    pub async fn reopen(&self, queue_id: &str) -> Result<bool, ApprovalStoreError> {
        let affected = with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE approval_queue SET status = 'pending', decided_at = NULL \
                 WHERE queue_id = $1 AND status = 'approved'",
            )
            .bind(queue_id)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })?;
        Ok(affected > 0)
    }

    /// Mark pending rows queued before `cutoff` as expired; returns how many.
    pub async fn expire_pending_before(
        &self,
        cutoff: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> Result<u64, ApprovalStoreError> {
        Ok(with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE approval_queue SET status = 'expired', decided_at = $1 \
                 WHERE status = 'pending' AND queued_at < $2",
            )
            .bind(now)
            .bind(cutoff)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })?)
    }

    /// Retention: delete decided/expired rows decided before `cutoff`; returns how many.
    pub async fn purge_decided_before(
        &self,
        cutoff: DateTime<Utc>,
    ) -> Result<u64, ApprovalStoreError> {
        Ok(with_executor!(&self.db, |ex| {
            sqlx::query("DELETE FROM approval_queue WHERE status <> 'pending' AND decided_at < $1")
                .bind(cutoff)
                .execute(ex)
                .await
                .map(|r| r.rows_affected())
        })?)
    }
}
