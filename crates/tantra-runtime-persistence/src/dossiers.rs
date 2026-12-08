//! Per-caller store for verifiable research dossiers (plan 0014 B1, gap 0041).
//!
//! A dossier is immutable once stored: the port offers create and read only.
//! [`SqlxDossierStore`] keeps one row per dossier: index columns plus the validated dossier
//! as JSON text (decimals stay strings; the core type re-validates on read).

use async_trait::async_trait;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use tantra_research::{DossierId, ResearchDossier, UseCaseKind, VerificationStatus};

use crate::portfolios::is_valid_user_id;
use crate::{Database, with_executor};

/// Most dossiers one caller may store.
pub const MAX_DOSSIERS_PER_USER: usize = 500;

/// Largest accepted dossier JSON, in bytes.
pub const MAX_DOSSIER_JSON_BYTES: usize = 1024 * 1024;

/// Largest page [`ResearchDossierRepository::list`] returns.
pub const MAX_LIST_LIMIT: usize = 200;

/// The server's own verification of a dossier's receipt: effective status, evidence it
/// confirmed, and claims it could not check.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DossierServerCheck {
    /// The effective status the server assigns.
    pub status: VerificationStatus,
    /// Evidence the server confirmed.
    #[serde(default)]
    pub checked: Vec<String>,
    /// Claims the server could not check.
    #[serde(default)]
    pub unverifiable: Vec<String>,
}

/// A stored dossier with the server's check and its creation time.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoredDossier {
    /// The validated dossier.
    pub dossier: ResearchDossier,
    /// The server's verification of the receipt.
    pub check: DossierServerCheck,
    /// When the dossier was stored (injected by the caller).
    pub created_at: DateTime<Utc>,
}

/// Index-only view of a stored dossier.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct DossierMeta {
    /// Dossier id.
    pub dossier_id: DossierId,
    /// The use case.
    pub use_case: UseCaseKind,
    /// Status the receipt claims.
    pub claimed_status: VerificationStatus,
    /// Status the server assigned.
    pub server_status: VerificationStatus,
    /// The research question.
    pub question: String,
    /// When it was stored.
    pub created_at: DateTime<Utc>,
}

/// Why a dossier operation failed.
#[derive(Debug, thiserror::Error)]
pub enum DossierError {
    /// The user id is empty, too long, or has characters outside `[A-Za-z0-9_-]`.
    #[error("invalid user id")]
    InvalidUserId,
    /// A dossier with this id is already stored for the caller.
    #[error("dossier {0} already exists")]
    AlreadyExists(DossierId),
    /// The caller already holds the maximum number of dossiers.
    #[error("dossier limit reached ({max} per caller)")]
    LimitReached {
        /// The per-caller cap.
        max: usize,
    },
    /// The dossier JSON exceeds the size limit.
    #[error("dossier is {bytes} bytes; limit {max}")]
    TooLarge {
        /// Actual size.
        bytes: usize,
        /// The limit.
        max: usize,
    },
    /// The database failed.
    #[error("database error: {0}")]
    Database(#[from] sqlx::Error),
    /// A stored value could not be parsed back.
    #[error("corrupt stored dossier: {0}")]
    Corrupt(String),
    /// A file-backed store failed.
    #[error("io error: {0}")]
    Io(#[from] std::io::Error),
}

/// Snake_case name of a [`VerificationStatus`] (its serde name).
pub fn status_str(status: VerificationStatus) -> &'static str {
    match status {
        VerificationStatus::Verified => "verified",
        VerificationStatus::PartialUnavailable => "partial_unavailable",
        VerificationStatus::UnverifiedRejected => "unverified_rejected",
    }
}

/// Parse a stored status name; unknown names are [`DossierError::Corrupt`].
pub fn status_from_str(s: &str) -> Result<VerificationStatus, DossierError> {
    match s {
        "verified" => Ok(VerificationStatus::Verified),
        "partial_unavailable" => Ok(VerificationStatus::PartialUnavailable),
        "unverified_rejected" => Ok(VerificationStatus::UnverifiedRejected),
        other => Err(DossierError::Corrupt(format!("unknown status {other:?}"))),
    }
}

/// Snake_case name of a [`UseCaseKind`] (its serde name).
pub fn use_case_str(kind: UseCaseKind) -> &'static str {
    match kind {
        UseCaseKind::CapitalDeployment => "capital_deployment",
        UseCaseKind::OptionsSuitability => "options_suitability",
        UseCaseKind::RecurringSavingsPlan => "recurring_savings_plan",
        UseCaseKind::CustomResearch => "custom_research",
    }
}

/// Parse a stored use-case name; unknown names are [`DossierError::Corrupt`].
pub fn use_case_from_str(s: &str) -> Result<UseCaseKind, DossierError> {
    match s {
        "capital_deployment" => Ok(UseCaseKind::CapitalDeployment),
        "options_suitability" => Ok(UseCaseKind::OptionsSuitability),
        "recurring_savings_plan" => Ok(UseCaseKind::RecurringSavingsPlan),
        "custom_research" => Ok(UseCaseKind::CustomResearch),
        other => Err(DossierError::Corrupt(format!("unknown use case {other:?}"))),
    }
}

fn parse_id(s: &str) -> Result<DossierId, DossierError> {
    s.parse::<uuid::Uuid>()
        .map(DossierId)
        .map_err(|e| DossierError::Corrupt(format!("bad dossier id: {e}")))
}

/// Port: per-caller immutable research dossiers.
///
/// Every method fails [`DossierError::InvalidUserId`] for an id failing `is_valid_user_id`.
#[async_trait]
pub trait ResearchDossierRepository: Send + Sync {
    /// Store a dossier. Fails [`DossierError::AlreadyExists`] on a duplicate
    /// `(caller, dossier_id)`, [`DossierError::LimitReached`] at [`MAX_DOSSIERS_PER_USER`],
    /// and [`DossierError::TooLarge`] when the dossier JSON exceeds [`MAX_DOSSIER_JSON_BYTES`].
    async fn insert(&self, user_id: &str, stored: &StoredDossier) -> Result<(), DossierError>;

    /// Fetch one dossier, `None` when the caller has no such dossier.
    async fn get(
        &self,
        user_id: &str,
        id: DossierId,
    ) -> Result<Option<StoredDossier>, DossierError>;

    /// List the caller's dossiers newest first; `limit` is clamped to `1..=MAX_LIST_LIMIT`.
    async fn list(&self, user_id: &str, limit: usize) -> Result<Vec<DossierMeta>, DossierError>;

    /// Replace the stored server check (status and check JSON) of the caller's dossier.
    /// Returns the updated dossier, or `None` when the caller has no such dossier.
    async fn update_check(
        &self,
        user_id: &str,
        id: DossierId,
        check: &DossierServerCheck,
    ) -> Result<Option<StoredDossier>, DossierError>;
}

/// SQLx (Postgres / SQLite) backend for [`ResearchDossierRepository`].
#[derive(Clone, Debug)]
pub struct SqlxDossierStore {
    db: Database,
}

impl SqlxDossierStore {
    /// Build a store over a connected database.
    pub fn new(db: &Database) -> Self {
        Self { db: db.clone() }
    }
}

type IndexRow = (String, String, String, String, String, DateTime<Utc>);

#[async_trait]
impl ResearchDossierRepository for SqlxDossierStore {
    /// The per-caller cap is checked with `COUNT(*)` inside the transaction; on Postgres
    /// (READ COMMITTED) concurrent inserts can overshoot it slightly, so it is a soft cap.
    async fn insert(&self, user_id: &str, stored: &StoredDossier) -> Result<(), DossierError> {
        if !is_valid_user_id(user_id) {
            return Err(DossierError::InvalidUserId);
        }
        let dossier_json = serde_json::to_string(&stored.dossier)
            .map_err(|e| DossierError::Corrupt(e.to_string()))?;
        if dossier_json.len() > MAX_DOSSIER_JSON_BYTES {
            return Err(DossierError::TooLarge {
                bytes: dossier_json.len(),
                max: MAX_DOSSIER_JSON_BYTES,
            });
        }
        let check_json = serde_json::to_string(&stored.check)
            .map_err(|e| DossierError::Corrupt(e.to_string()))?;
        let id = stored.dossier.dossier_id();
        let id_text = id.to_string();
        let use_case = use_case_str(stored.dossier.use_case());
        let claimed = status_str(stored.dossier.receipt().status());
        let server = status_str(stored.check.status);
        with_executor!(&self.db, |ex| {
            let mut tx = ex.begin().await?;
            let (count,): (i64,) =
                sqlx::query_as("SELECT COUNT(*) FROM research_dossiers WHERE caller_id = $1")
                    .bind(user_id)
                    .fetch_one(&mut *tx)
                    .await?;
            if usize::try_from(count).unwrap_or(usize::MAX) >= MAX_DOSSIERS_PER_USER {
                return Err(DossierError::LimitReached {
                    max: MAX_DOSSIERS_PER_USER,
                });
            }
            let res = sqlx::query(
                "INSERT INTO research_dossiers (caller_id, dossier_id, use_case, claimed_status, \
                 server_status, question, dossier_json, check_json, created_at) \
                 VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)",
            )
            .bind(user_id)
            .bind(&id_text)
            .bind(use_case)
            .bind(claimed)
            .bind(server)
            .bind(stored.dossier.question())
            .bind(&dossier_json)
            .bind(&check_json)
            .bind(stored.created_at)
            .execute(&mut *tx)
            .await;
            match res {
                Ok(_) => {}
                Err(sqlx::Error::Database(e)) if e.is_unique_violation() => {
                    return Err(DossierError::AlreadyExists(id));
                }
                Err(e) => return Err(e.into()),
            }
            tx.commit().await?;
            Ok::<(), DossierError>(())
        })
    }

    async fn get(
        &self,
        user_id: &str,
        id: DossierId,
    ) -> Result<Option<StoredDossier>, DossierError> {
        if !is_valid_user_id(user_id) {
            return Err(DossierError::InvalidUserId);
        }
        let id_text = id.to_string();
        let row: Option<(String, String, DateTime<Utc>)> = with_executor!(&self.db, |ex| {
            sqlx::query_as(
                "SELECT dossier_json, check_json, created_at FROM research_dossiers \
                 WHERE caller_id = $1 AND dossier_id = $2",
            )
            .bind(user_id)
            .bind(&id_text)
            .fetch_optional(ex)
            .await
        })?;
        row.map(|(dossier_json, check_json, created_at)| {
            let dossier = serde_json::from_str::<ResearchDossier>(&dossier_json)
                .map_err(|e| DossierError::Corrupt(e.to_string()))?;
            let check = serde_json::from_str::<DossierServerCheck>(&check_json)
                .map_err(|e| DossierError::Corrupt(e.to_string()))?;
            Ok(StoredDossier {
                dossier,
                check,
                created_at,
            })
        })
        .transpose()
    }

    async fn list(&self, user_id: &str, limit: usize) -> Result<Vec<DossierMeta>, DossierError> {
        if !is_valid_user_id(user_id) {
            return Err(DossierError::InvalidUserId);
        }
        let limit = i64::try_from(limit.clamp(1, MAX_LIST_LIMIT)).unwrap_or(1);
        let rows: Vec<IndexRow> = with_executor!(&self.db, |ex| {
            sqlx::query_as(
                "SELECT dossier_id, use_case, claimed_status, server_status, question, created_at \
                 FROM research_dossiers WHERE caller_id = $1 \
                 ORDER BY created_at DESC, dossier_id DESC LIMIT $2",
            )
            .bind(user_id)
            .bind(limit)
            .fetch_all(ex)
            .await
        })?;
        rows.into_iter()
            .map(|(id, use_case, claimed, server, question, created_at)| {
                Ok(DossierMeta {
                    dossier_id: parse_id(&id)?,
                    use_case: use_case_from_str(&use_case)?,
                    claimed_status: status_from_str(&claimed)?,
                    server_status: status_from_str(&server)?,
                    question,
                    created_at,
                })
            })
            .collect()
    }

    async fn update_check(
        &self,
        user_id: &str,
        id: DossierId,
        check: &DossierServerCheck,
    ) -> Result<Option<StoredDossier>, DossierError> {
        if !is_valid_user_id(user_id) {
            return Err(DossierError::InvalidUserId);
        }
        let check_json =
            serde_json::to_string(check).map_err(|e| DossierError::Corrupt(e.to_string()))?;
        let server = status_str(check.status);
        let id_text = id.to_string();
        let affected: u64 = with_executor!(&self.db, |ex| {
            sqlx::query(
                "UPDATE research_dossiers SET server_status = $1, check_json = $2 \
                 WHERE caller_id = $3 AND dossier_id = $4",
            )
            .bind(server)
            .bind(&check_json)
            .bind(user_id)
            .bind(&id_text)
            .execute(ex)
            .await
            .map(|r| r.rows_affected())
        })?;
        if affected == 0 {
            return Ok(None);
        }
        self.get(user_id, id).await
    }
}
