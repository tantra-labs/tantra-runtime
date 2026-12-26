//! `/research/dossiers` routes: the caller's verifiable research dossiers (plan 0014 Phase B,
//! gap 0041).
//!
//! Receipt policy on `POST`: evidence the server can disprove (an unknown backtest run id, an
//! unknown lakehouse commit) is refused with 422; claims it cannot check (agent-process data refs,
//! run ownership, a missing run service or lakehouse) are stored, and the effective status is
//! downgraded `verified` -> `partial_unavailable` with the reasons in the server check report.
//! The stored dossier keeps the agent's claimed receipt unchanged. Backtest runs are not
//! caller-scoped, so run ownership is reported unverifiable (gap 0049: receipt checks do not yet compare the run owner).

use std::collections::HashSet;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;
use tantra_market_store::{ManifestError, ManifestResolver};
use tantra_research::{DossierId, ResearchDossier, VerificationReceipt, VerificationStatus};
use tantra_runtime_api::{
    DossierServerCheckDto, ErrorCode, ErrorDetail, ResearchDossierMetaDto, ResearchDossierResponse,
    ResearchDossiersListResponse,
};
use tantra_runtime_persistence::dossiers::{
    DossierError, DossierServerCheck, MAX_DOSSIER_JSON_BYTES, StoredDossier,
};
use tracing::error;
use uuid::Uuid;

use crate::caller::Caller;
use crate::market::{failure, success};
use crate::{ApiJson, AppState};

/// One stored dossier, published on `AppState::dossier_events` for `/api/v2/stream`.
#[derive(Clone, Debug)]
pub struct DossierEvent {
    /// The caller that stored the dossier; only that caller's sockets see the event.
    pub owner: String,
    /// The stored dossier's list-row metadata.
    pub meta: ResearchDossierMetaDto,
}

/// Capacity of the dossier event broadcast; slow sockets see `lagged`.
pub const DOSSIER_EVENT_CAPACITY: usize = 256;

/// Capacity of the research-progress broadcast; slow sockets see `lagged`.
pub const RESEARCH_PROGRESS_CAPACITY: usize = 256;

/// Wire version of the `research_step_progress` frame (gap 0047).
pub const RESEARCH_PROGRESS_VERSION: u32 = 1;

/// Lifecycle of one research step.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum ResearchStepStatus {
    /// The step is executing (carries the latest `fraction`).
    Running,
    /// The step finished.
    Completed,
    /// The step failed.
    Failed,
}

impl ResearchStepStatus {
    /// The wire spelling.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Completed => "completed",
            Self::Failed => "failed",
        }
    }
}

/// One stage of a research turn, published on `AppState::research_progress` and delivered to the
/// owner's `/api/v2/stream` `research` subscribers (gap 0047). Progress is advisory UI state:
/// it carries no evidence and is never stored.
#[derive(Clone, Debug)]
pub struct ResearchStepProgress {
    /// The caller whose session produced the step; only that caller's sockets see the event.
    pub owner: String,
    /// The chat/MCP session the step belongs to.
    pub session_id: String,
    /// Step identifier (the tool call id for chat-forwarded progress).
    pub step: String,
    /// Step lifecycle.
    pub status: ResearchStepStatus,
    /// Human-readable progress message.
    pub message: String,
    /// Completion fraction in `[0, 1]` when known.
    pub fraction: Option<tantra_core::rust_decimal::Decimal>,
}

const DEFAULT_LIST_LIMIT: usize = 50;
/// Most backtest run ids and data ref ids one receipt may cite (each), bounding verification work.
pub const MAX_RECEIPT_EVIDENCE_IDS: usize = 64;

/// Query of `GET /research/dossiers`.
#[derive(Debug, Deserialize)]
pub struct ListQuery {
    limit: Option<usize>,
}

fn no_store() -> Response {
    failure(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "no research dossier store is configured",
        )
        .with_context(json!({"reason": "no_dossier_store"})),
    )
}

fn store_failure(e: DossierError) -> Response {
    match e {
        DossierError::InvalidUserId => failure(
            StatusCode::FORBIDDEN,
            ErrorDetail::new(ErrorCode::Unauthorized, "this token id cannot own dossiers")
                .with_context(json!({"reason": "invalid_user_id"})),
        ),
        DossierError::AlreadyExists(id) => failure(
            StatusCode::CONFLICT,
            ErrorDetail::new(ErrorCode::Conflict, format!("dossier {id} already exists"))
                .with_context(json!({"reason": "dossier_exists"})),
        ),
        DossierError::LimitReached { max } => failure(
            StatusCode::CONFLICT,
            ErrorDetail::new(
                ErrorCode::Conflict,
                format!("at most {max} dossiers per user"),
            )
            .with_context(json!({"reason": "dossier_limit_reached"})),
        ),
        DossierError::TooLarge { bytes, max } => failure(
            StatusCode::PAYLOAD_TOO_LARGE,
            ErrorDetail::new(
                ErrorCode::ValidationInvalidRequest,
                format!("dossier is {bytes} bytes; the limit is {max}"),
            )
            .with_context(json!({"reason": "dossier_too_large"})),
        ),
        other @ (DossierError::Database(_) | DossierError::Io(_) | DossierError::Corrupt(_)) => {
            error!(error = %other, "dossier store failure");
            failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorDetail::new(ErrorCode::InternalError, "dossier store failure")
                    .with_context(json!({"reason": "dossier_store_failure"})),
            )
        }
    }
}

fn verification_failed() -> Response {
    failure(
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorDetail::new(ErrorCode::InternalError, "receipt verification failed")
            .with_context(json!({"reason": "verification_failed"})),
    )
}

fn unprocessable(msg: String, ctx: serde_json::Value) -> Response {
    failure(
        StatusCode::UNPROCESSABLE_ENTITY,
        ErrorDetail::new(ErrorCode::ValidationInvalidRequest, msg).with_context(ctx),
    )
}

/// Why a receipt was refused by [`check_receipt`].
#[derive(Debug)]
pub(crate) enum ReceiptRejection {
    TooMuchEvidence,
    UnknownBacktestRuns(Vec<String>),
    UnknownLakehouseCommit(String),
    VerificationFailed,
}

/// Human-readable reason for a [`ReceiptRejection`].
pub(crate) fn rejection_message(r: &ReceiptRejection) -> String {
    match r {
        ReceiptRejection::TooMuchEvidence => format!(
            "a receipt may cite at most {MAX_RECEIPT_EVIDENCE_IDS} run ids and data ref ids each"
        ),
        ReceiptRejection::UnknownBacktestRuns(_) => {
            "receipt cites backtest runs the server does not know".to_owned()
        }
        ReceiptRejection::UnknownLakehouseCommit(_) => {
            "receipt cites a lakehouse commit the server does not know".to_owned()
        }
        ReceiptRejection::VerificationFailed => "receipt verification failed".to_owned(),
    }
}

fn rejection_response(r: ReceiptRejection) -> Response {
    let msg = rejection_message(&r);
    match r {
        ReceiptRejection::TooMuchEvidence => unprocessable(
            msg,
            json!({"reason": "too_much_evidence", "max": MAX_RECEIPT_EVIDENCE_IDS}),
        ),
        ReceiptRejection::UnknownBacktestRuns(ids) => {
            unprocessable(msg, json!({"reason": "unknown_backtest_run", "ids": ids}))
        }
        ReceiptRejection::UnknownLakehouseCommit(sha) => unprocessable(
            msg,
            json!({"reason": "unknown_lakehouse_commit", "sha": sha}),
        ),
        ReceiptRejection::VerificationFailed => verification_failed(),
    }
}

/// Checks `receipt` against what the server can see and session-attested `attested_data_refs`;
/// see the module docs for the policy.
pub(crate) async fn check_receipt(
    state: &AppState,
    receipt: &VerificationReceipt,
    attested_data_refs: &[String],
) -> Result<DossierServerCheck, ReceiptRejection> {
    let mut checked = Vec::new();
    let mut unverifiable = Vec::new();

    let run_ids = receipt.backtest_run_ids();
    if run_ids.len() > MAX_RECEIPT_EVIDENCE_IDS
        || receipt.data_ref_ids().len() > MAX_RECEIPT_EVIDENCE_IDS
    {
        return Err(ReceiptRejection::TooMuchEvidence);
    }
    match state.runs.as_ref() {
        None => {
            for id in run_ids {
                unverifiable.push(format!("backtest_run:{id} (no run service)"));
            }
        }
        Some(runs) if !run_ids.is_empty() => {
            // One blocking task for every lookup. Only `not_found` means "unknown run"; any other
            // store error is a server failure, not evidence of a forged receipt.
            let store = Arc::clone(runs.store());
            let ids = run_ids.to_vec();
            let outcomes = tokio::task::spawn_blocking(move || {
                ids.into_iter()
                    .map(|id| {
                        let found = match store.load_any(&id) {
                            Ok(_) => Ok(true),
                            Err(e) if e.code == ErrorCode::NotFound => Ok(false),
                            Err(e) => Err(e),
                        };
                        (id, found)
                    })
                    .collect::<Vec<_>>()
            })
            .await
            .map_err(|_| ReceiptRejection::VerificationFailed)?;
            let mut unknown = Vec::new();
            for (id, found) in outcomes {
                match found {
                    Ok(true) => {
                        checked.push(format!("backtest_run:{id}"));
                        unverifiable.push(format!(
                            "run_ownership:{id} (the run exists; its owner is not compared to the dossier owner, gap 0049)"
                        ));
                    }
                    Ok(false) => unknown.push(id),
                    Err(e) => {
                        error!(run = %id, error = %e.message, "run lookup failed during receipt verification");
                        return Err(ReceiptRejection::VerificationFailed);
                    }
                }
            }
            if !unknown.is_empty() {
                return Err(ReceiptRejection::UnknownBacktestRuns(unknown));
            }
        }
        Some(_) => {}
    }

    if let Some(sha) = receipt.lakehouse_commit_sha() {
        match state.lakehouse_root() {
            None => unverifiable.push(format!("lakehouse_commit:{sha} (no lakehouse configured)")),
            Some(root) => {
                let root = root.to_path_buf();
                let owned = sha.to_owned();
                let result = tokio::task::spawn_blocking(move || {
                    ManifestResolver::new(root).load_commit(&owned).map(|_| ())
                })
                .await
                .map_err(|_| ReceiptRejection::VerificationFailed)?;
                match result {
                    Ok(()) => checked.push(format!("lakehouse_commit:{sha}")),
                    Err(ManifestError::CommitNotFound(_) | ManifestError::InvalidCommitSha(_)) => {
                        return Err(ReceiptRejection::UnknownLakehouseCommit(sha.to_owned()));
                    }
                    // Other manifest errors (I/O, schema) are logged, not echoed: they can name paths.
                    Err(e) => {
                        error!(sha = %sha, error = %e, "lakehouse commit unreadable during receipt verification");
                        unverifiable.push(format!("lakehouse_commit:{sha} (unreadable)"));
                    }
                }
            }
        }
    }

    let attested: HashSet<&str> = attested_data_refs.iter().map(String::as_str).collect();
    for id in receipt.data_ref_ids() {
        if attested.contains(id.as_str()) {
            checked.push(format!("data_ref:{id}"));
        } else {
            unverifiable.push(format!(
                "data_ref:{id} (agent-process store, not visible to the runtime)"
            ));
        }
    }

    let claimed = receipt.status();
    let status = if claimed == VerificationStatus::Verified && !unverifiable.is_empty() {
        VerificationStatus::PartialUnavailable
    } else {
        claimed
    };
    Ok(DossierServerCheck {
        status,
        checked,
        unverifiable,
    })
}

fn to_response(stored: StoredDossier) -> ResearchDossierResponse {
    ResearchDossierResponse {
        dossier: stored.dossier,
        server_check: DossierServerCheckDto {
            status: stored.check.status,
            checked: stored.check.checked,
            unverifiable: stored.check.unverifiable,
        },
        created_at: stored.created_at,
    }
}

/// `GET /research/dossiers`: the caller's dossiers, newest first.
pub async fn list_dossiers(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Query(q): Query<ListQuery>,
) -> Response {
    let Some(store) = state.dossiers.clone() else {
        return no_store();
    };
    match store
        .list(&caller.0, q.limit.unwrap_or(DEFAULT_LIST_LIMIT))
        .await
    {
        Ok(metas) => success(ResearchDossiersListResponse {
            dossiers: metas
                .into_iter()
                .map(|m| ResearchDossierMetaDto {
                    dossier_id: m.dossier_id,
                    use_case: m.use_case,
                    claimed_status: m.claimed_status,
                    server_status: m.server_status,
                    question: m.question,
                    created_at: m.created_at,
                })
                .collect(),
        }),
        Err(e) => store_failure(e),
    }
}

/// `GET /research/dossiers/:id`.
pub async fn get_dossier(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
) -> Response {
    let Some(store) = state.dossiers.clone() else {
        return no_store();
    };
    let Ok(uuid) = Uuid::parse_str(&id) else {
        return invalid_dossier_id();
    };
    match store.get(&caller.0, DossierId::new(uuid)).await {
        Ok(Some(stored)) => success(to_response(stored)),
        Ok(None) => dossier_not_found(),
        Err(e) => store_failure(e),
    }
}

/// Why [`store_dossier`] did not store.
#[derive(Debug)]
pub(crate) enum StoreDossierError {
    NoStore,
    Rejected(ReceiptRejection),
    Store(DossierError),
    Serialize,
}

/// Size-checks, receipt-checks and stores `dossier` for `owner`, then broadcasts the event.
pub(crate) async fn store_dossier(
    state: &AppState,
    owner: &str,
    dossier: ResearchDossier,
    attested_data_refs: &[String],
) -> Result<StoredDossier, StoreDossierError> {
    let Some(store) = state.dossiers.clone() else {
        return Err(StoreDossierError::NoStore);
    };
    // Size check before verification, so an oversize dossier costs no lookups.
    match serde_json::to_vec(&dossier) {
        Ok(bytes) if bytes.len() > MAX_DOSSIER_JSON_BYTES => {
            return Err(StoreDossierError::Store(DossierError::TooLarge {
                bytes: bytes.len(),
                max: MAX_DOSSIER_JSON_BYTES,
            }));
        }
        Ok(_) => {}
        Err(_) => return Err(StoreDossierError::Serialize),
    }
    let check = check_receipt(state, dossier.receipt(), attested_data_refs)
        .await
        .map_err(StoreDossierError::Rejected)?;
    let stored = StoredDossier {
        dossier,
        check,
        created_at: state.clock.now(),
    };
    store
        .insert(owner, &stored)
        .await
        .map_err(StoreDossierError::Store)?;
    publish_event(state, owner, &stored);
    Ok(stored)
}

/// Broadcasts `stored`'s list-row metadata to the owner's sockets.
fn publish_event(state: &AppState, owner: &str, stored: &StoredDossier) {
    let meta = ResearchDossierMetaDto {
        dossier_id: stored.dossier.dossier_id(),
        use_case: stored.dossier.use_case(),
        claimed_status: stored.dossier.receipt().status(),
        server_status: stored.check.status,
        question: stored.dossier.question().to_owned(),
        created_at: stored.created_at,
    };
    // No subscribers is fine.
    let _ = state.dossier_events.send(DossierEvent {
        owner: owner.to_owned(),
        meta,
    });
}

/// `POST /research/dossiers/:id/verify`: re-runs the receipt check against current server state
/// and persists it. A receipt that no longer verifies is not an error: the check is downgraded to
/// `unverified_rejected` with the reason in `unverifiable` (gap 0051).
pub async fn verify_dossier(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    Path(id): Path<String>,
) -> Response {
    let Some(store) = state.dossiers.clone() else {
        return no_store();
    };
    let Ok(uuid) = Uuid::parse_str(&id) else {
        return invalid_dossier_id();
    };
    let id = DossierId::new(uuid);
    let stored = match store.get(&caller.0, id).await {
        Ok(Some(stored)) => stored,
        Ok(None) => return dossier_not_found(),
        Err(e) => return store_failure(e),
    };
    let check = match check_receipt(&state, stored.dossier.receipt(), &[]).await {
        Ok(check) => check,
        Err(ReceiptRejection::VerificationFailed) => return verification_failed(),
        Err(rejection) => DossierServerCheck {
            status: VerificationStatus::UnverifiedRejected,
            checked: Vec::new(),
            unverifiable: vec![rejection_detail(&rejection)],
        },
    };
    match store.update_check(&caller.0, id, &check).await {
        Ok(Some(updated)) => {
            publish_event(&state, &caller.0, &updated);
            success(to_response(updated))
        }
        Ok(None) => dossier_not_found(),
        Err(e) => store_failure(e),
    }
}

/// [`rejection_message`] plus the offending ids, for a downgraded check's reasons.
fn rejection_detail(r: &ReceiptRejection) -> String {
    let msg = rejection_message(r);
    match r {
        ReceiptRejection::UnknownBacktestRuns(ids) => format!("{msg}: {}", ids.join(", ")),
        ReceiptRejection::UnknownLakehouseCommit(sha) => format!("{msg}: {sha}"),
        ReceiptRejection::TooMuchEvidence | ReceiptRejection::VerificationFailed => msg,
    }
}

fn invalid_dossier_id() -> Response {
    failure(
        StatusCode::BAD_REQUEST,
        ErrorDetail::new(ErrorCode::ValidationInvalidRequest, "invalid dossier id")
            .with_context(json!({"reason": "invalid_dossier_id"})),
    )
}

fn dossier_not_found() -> Response {
    failure(
        StatusCode::NOT_FOUND,
        ErrorDetail::new(ErrorCode::NotFound, "dossier not found")
            .with_context(json!({"reason": "dossier_not_found"})),
    )
}

/// `POST /research/dossiers`: verify the receipt, then store the dossier (201).
pub async fn post_dossier(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    ApiJson(dossier): ApiJson<ResearchDossier>,
) -> Response {
    match store_dossier(&state, &caller.0, dossier, &[]).await {
        Ok(stored) => (StatusCode::CREATED, success(to_response(stored))).into_response(),
        Err(StoreDossierError::NoStore) => no_store(),
        Err(StoreDossierError::Rejected(r)) => rejection_response(r),
        Err(StoreDossierError::Store(e)) => store_failure(e),
        Err(StoreDossierError::Serialize) => verification_failed(),
    }
}
