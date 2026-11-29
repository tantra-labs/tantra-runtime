//! `/research/dossiers` routes: the caller's verifiable research dossiers (plan 0014 Phase B,
//! gap 0041).
//!
//! Receipt policy on `POST`: evidence the server can disprove (an unknown backtest run id, an
//! unknown lakehouse commit) is refused with 422; claims it cannot check (agent-process data refs,
//! run ownership, a missing run service or lakehouse) are stored, and the effective status is
//! downgraded `verified` -> `partial_unavailable` with the reasons in the server check report.
//! The stored dossier keeps the agent's claimed receipt unchanged. Backtest runs are not
//! caller-scoped, so run ownership is reported unverifiable (gap 0018).

use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use serde::Deserialize;
use serde_json::json;
use tantra_core::{DossierId, ResearchDossier, VerificationReceipt, VerificationStatus};
use tantra_market_store::{ManifestError, ManifestResolver};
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

/// Checks `receipt` against what the server can see; see the module docs for the policy.
async fn verify_receipt(
    state: &AppState,
    receipt: &VerificationReceipt,
) -> Result<DossierServerCheck, Response> {
    let mut checked = Vec::new();
    let mut unverifiable = Vec::new();

    let run_ids = receipt.backtest_run_ids();
    if run_ids.len() > MAX_RECEIPT_EVIDENCE_IDS
        || receipt.data_ref_ids().len() > MAX_RECEIPT_EVIDENCE_IDS
    {
        return Err(unprocessable(
            format!(
                "a receipt may cite at most {MAX_RECEIPT_EVIDENCE_IDS} run ids and data ref ids each"
            ),
            json!({"reason": "too_much_evidence", "max": MAX_RECEIPT_EVIDENCE_IDS}),
        ));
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
            .map_err(|_| verification_failed())?;
            let mut unknown = Vec::new();
            for (id, found) in outcomes {
                match found {
                    Ok(true) => {
                        checked.push(format!("backtest_run:{id}"));
                        unverifiable.push(format!(
                            "run_ownership:{id} (runs are not caller-scoped, gap 0018)"
                        ));
                    }
                    Ok(false) => unknown.push(id),
                    Err(e) => {
                        error!(run = %id, error = %e.message, "run lookup failed during receipt verification");
                        return Err(verification_failed());
                    }
                }
            }
            if !unknown.is_empty() {
                return Err(unprocessable(
                    "receipt cites backtest runs the server does not know".to_owned(),
                    json!({"reason": "unknown_backtest_run", "ids": unknown}),
                ));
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
                .map_err(|_| verification_failed())?;
                match result {
                    Ok(()) => checked.push(format!("lakehouse_commit:{sha}")),
                    Err(ManifestError::CommitNotFound(_) | ManifestError::InvalidCommitSha(_)) => {
                        return Err(unprocessable(
                            "receipt cites a lakehouse commit the server does not know".to_owned(),
                            json!({"reason": "unknown_lakehouse_commit", "sha": sha}),
                        ));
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

    for id in receipt.data_ref_ids() {
        unverifiable.push(format!(
            "data_ref:{id} (agent-process store, not visible to the runtime)"
        ));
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
        return failure(
            StatusCode::BAD_REQUEST,
            ErrorDetail::new(ErrorCode::ValidationInvalidRequest, "invalid dossier id")
                .with_context(json!({"reason": "invalid_dossier_id"})),
        );
    };
    match store.get(&caller.0, DossierId::new(uuid)).await {
        Ok(Some(stored)) => success(to_response(stored)),
        Ok(None) => failure(
            StatusCode::NOT_FOUND,
            ErrorDetail::new(ErrorCode::NotFound, "dossier not found")
                .with_context(json!({"reason": "dossier_not_found"})),
        ),
        Err(e) => store_failure(e),
    }
}

/// `POST /research/dossiers`: verify the receipt, then store the dossier (201).
pub async fn post_dossier(
    State(state): State<Arc<AppState>>,
    caller: Caller,
    ApiJson(dossier): ApiJson<ResearchDossier>,
) -> Response {
    let Some(store) = state.dossiers.clone() else {
        return no_store();
    };
    // Size check before verification, so an oversize dossier costs no lookups.
    match serde_json::to_vec(&dossier) {
        Ok(bytes) if bytes.len() > MAX_DOSSIER_JSON_BYTES => {
            return store_failure(DossierError::TooLarge {
                bytes: bytes.len(),
                max: MAX_DOSSIER_JSON_BYTES,
            });
        }
        Ok(_) => {}
        Err(_) => return verification_failed(),
    }
    let check = match verify_receipt(&state, dossier.receipt()).await {
        Ok(check) => check,
        Err(response) => return response,
    };
    let stored = StoredDossier {
        dossier,
        check,
        created_at: chrono::Utc::now(),
    };
    match store.insert(&caller.0, &stored).await {
        Ok(()) => {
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
                owner: caller.0.clone(),
                meta,
            });
            (StatusCode::CREATED, success(to_response(stored))).into_response()
        }
        Err(e) => store_failure(e),
    }
}
