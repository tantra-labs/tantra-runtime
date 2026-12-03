//! Risk-gate snapshot persistence (root ADR 0008, tantra-risk gap 0010).
//!
//! One row per gate id holds the latest serialized [`tantra_risk::RiskSnapshot`].
//! The runtime writes it after control changes and periodically, and restores
//! it on boot so halts and limits survive restarts.

use crate::Database;
use chrono::SecondsFormat;
use thiserror::Error;

/// Gate id used when a composition root runs a single shared risk gate.
pub const DEFAULT_GATE_ID: &str = "default";

/// Risk snapshot store errors.
#[derive(Debug, Error)]
pub enum RiskSnapshotStoreError {
    /// Database error from sqlx.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// Snapshot JSON could not be (de)serialized.
    #[error("snapshot json error: {0}")]
    Json(#[from] serde_json::Error),
}

/// Persists the latest risk-gate snapshot per gate id.
#[derive(Clone)]
pub struct RiskSnapshotStore {
    db: Database,
}

impl RiskSnapshotStore {
    /// Create a store over the given database.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }

    /// Upsert the snapshot for `gate_id`.
    pub async fn save(
        &self,
        gate_id: &str,
        snapshot: &tantra_risk::RiskSnapshot,
    ) -> Result<(), RiskSnapshotStoreError> {
        let json = serde_json::to_string(snapshot)?;
        match &self.db {
            Database::Postgres(pool) => {
                sqlx::query(
                    "INSERT INTO risk_snapshots (gate_id, version, taken_at, snapshot_json) \
                     VALUES ($1, $2, $3, $4) \
                     ON CONFLICT(gate_id) DO UPDATE SET version = excluded.version, \
                     taken_at = excluded.taken_at, snapshot_json = excluded.snapshot_json",
                )
                .bind(gate_id)
                .bind(i64::from(snapshot.version))
                .bind(snapshot.taken_at)
                .bind(&json)
                .execute(pool)
                .await?;
            }
            Database::Sqlite(pool) => {
                sqlx::query(
                    "INSERT INTO risk_snapshots (gate_id, version, taken_at, snapshot_json) \
                     VALUES (?, ?, ?, ?) \
                     ON CONFLICT(gate_id) DO UPDATE SET version = excluded.version, \
                     taken_at = excluded.taken_at, snapshot_json = excluded.snapshot_json",
                )
                .bind(gate_id)
                .bind(i64::from(snapshot.version))
                .bind(
                    snapshot
                        .taken_at
                        .to_rfc3339_opts(SecondsFormat::AutoSi, true),
                )
                .bind(&json)
                .execute(pool)
                .await?;
            }
        }
        Ok(())
    }

    /// Load the snapshot for `gate_id`, if one has been saved.
    pub async fn load(
        &self,
        gate_id: &str,
    ) -> Result<Option<tantra_risk::RiskSnapshot>, RiskSnapshotStoreError> {
        let json: Option<String> = match &self.db {
            Database::Postgres(pool) => {
                sqlx::query_scalar("SELECT snapshot_json FROM risk_snapshots WHERE gate_id = $1")
                    .bind(gate_id)
                    .fetch_optional(pool)
                    .await?
            }
            Database::Sqlite(pool) => {
                sqlx::query_scalar("SELECT snapshot_json FROM risk_snapshots WHERE gate_id = ?")
                    .bind(gate_id)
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
