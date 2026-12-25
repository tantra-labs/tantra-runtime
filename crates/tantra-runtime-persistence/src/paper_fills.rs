//! Paper fills, one row each, so start-up can rebuild open paper lots (runtime gap 0058).
//! Postgres side unverified: gap 0060.

use crate::{Database, with_executor};
use sqlx::Row;
use tantra_core::FillReport;

/// Schema version of the stored payload.
pub const PAPER_FILL_SCHEMA_VERSION: i64 = 1;

/// Paper fill store errors.
#[derive(Debug, thiserror::Error)]
pub enum PaperFillStoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// Payload JSON could not be (de)serialized.
    #[error("paper fill json error: {0}")]
    Json(#[from] serde_json::Error),
    /// The fill has no account id, so it cannot be stored.
    #[error("paper fill {fill_id} has no account id")]
    MissingAccount {
        /// The fill id.
        fill_id: String,
    },
    /// A stored row is unparseable or has an unknown schema version.
    #[error("corrupt paper fill row {seq}: {reason}")]
    Corrupt {
        /// Row sequence number.
        seq: i64,
        /// Why the row is corrupt.
        reason: String,
    },
}

/// Repository of paper fills.
#[async_trait::async_trait]
pub trait PaperFillRepository: Send + Sync {
    /// Store a fill. Returns true when inserted, false when that `fill_id` is already stored.
    /// A fill without `account_id` is refused with `MissingAccount`.
    async fn record(&self, fill: &FillReport) -> Result<bool, PaperFillStoreError>;

    /// Rows with `seq > after_seq`, ascending by `seq`, at most `limit` (clamped to 1..=10_000).
    /// A row whose payload does not parse or whose schema version is not 1 is `Corrupt`.
    async fn load_page(
        &self,
        after_seq: i64,
        limit: i64,
    ) -> Result<Vec<(i64, FillReport)>, PaperFillStoreError>;
}

/// SQL-backed paper fill store.
#[derive(Clone)]
pub struct SqlxPaperFillStore {
    db: Database,
}

impl std::fmt::Debug for SqlxPaperFillStore {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SqlxPaperFillStore").finish_non_exhaustive()
    }
}

impl SqlxPaperFillStore {
    /// Create a store over the given database.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }
}

#[async_trait::async_trait]
impl PaperFillRepository for SqlxPaperFillStore {
    async fn record(&self, fill: &FillReport) -> Result<bool, PaperFillStoreError> {
        let Some(account) = fill.account_id.as_deref() else {
            return Err(PaperFillStoreError::MissingAccount {
                fill_id: fill.fill_id.clone(),
            });
        };
        let payload = serde_json::to_string(fill)?;
        let n = with_executor!(&self.db, |ex| {
            sqlx::query(
                "INSERT INTO paper_fills (fill_id, account_id, executed_at, schema_version, payload_json) \
                 VALUES ($1, $2, $3, $4, $5) ON CONFLICT (fill_id) DO NOTHING",
            )
            .bind(&fill.fill_id)
            .bind(account)
            .bind(fill.timestamp)
            .bind(PAPER_FILL_SCHEMA_VERSION)
            .bind(&payload)
            .execute(ex)
            .await?
            .rows_affected()
        });
        Ok(n > 0)
    }

    async fn load_page(
        &self,
        after_seq: i64,
        limit: i64,
    ) -> Result<Vec<(i64, FillReport)>, PaperFillStoreError> {
        let limit = limit.clamp(1, 10_000);
        let rows: Vec<(i64, i64, String)> = with_executor!(&self.db, |ex| {
            let rows = sqlx::query(
                "SELECT seq, schema_version, payload_json FROM paper_fills \
                 WHERE seq > $1 ORDER BY seq ASC LIMIT $2",
            )
            .bind(after_seq)
            .bind(limit)
            .fetch_all(ex)
            .await?;
            let mut out = Vec::with_capacity(rows.len());
            for r in rows {
                out.push((
                    r.try_get::<i64, _>("seq")?,
                    r.try_get::<i64, _>("schema_version")?,
                    r.try_get::<String, _>("payload_json")?,
                ));
            }
            out
        });
        let mut out = Vec::with_capacity(rows.len());
        for (seq, version, payload) in rows {
            if version != PAPER_FILL_SCHEMA_VERSION {
                return Err(PaperFillStoreError::Corrupt {
                    seq,
                    reason: format!("schema_version {version}"),
                });
            }
            let fill: FillReport =
                serde_json::from_str(&payload).map_err(|e| PaperFillStoreError::Corrupt {
                    seq,
                    reason: e.to_string(),
                })?;
            out.push((seq, fill));
        }
        Ok(out)
    }
}
