//! Operator approval queue over the durable store (runtime gap 0021, plan 0018 C).
//!
//! When [`AppState::approval_store`] is set it is the source of truth: every enqueue, listing,
//! approval and rejection goes to the store, so pending items survive a restart and are visible
//! on every replica. Only the caller that wins `decide` submits an approved order. Without a
//! store the in-memory [`ApprovalQueue`] is used.

use std::time::Duration;

use axum::http::StatusCode;
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::json;
use tantra_runtime_api::{ErrorCode, ErrorDetail, OrdersRequest};
use tantra_runtime_engine::runtime::approval::{ApprovalQueue, ApprovedOrder};
use tantra_runtime_persistence::{
    ApprovalRepository, ApprovalStatus, ApprovalStoreError, StoredApproval,
};

use crate::market::{failure, success};
use crate::state::AppState;

/// Pending items older than this are expired when no TTL is configured.
pub const DEFAULT_APPROVAL_TTL: Duration = Duration::from_secs(30 * 60);

const IST_OFFSET_SECS: i64 = 19_800;
const DAY_SECS: i64 = 86_400;

/// What the store keeps in `request_json`.
#[derive(Debug, Serialize, Deserialize)]
pub struct StoredRequest {
    request: OrdersRequest,
    close_only: bool,
}

/// Decodes a stored row. Rows queued before `tif` was typed may carry any string there (the old
/// server ignored it, so such orders really were day orders): an unknown `tif` is dropped and
/// the decode retried (tantra-runtime gap 0080, plan 0020).
pub fn decode_stored(json: &str) -> Result<StoredRequest, serde_json::Error> {
    let strict = serde_json::from_str::<StoredRequest>(json);
    if strict.is_ok() {
        return strict;
    }
    let mut value: serde_json::Value = serde_json::from_str(json)?;
    if let Some(request) = value.get_mut("request").and_then(|r| r.as_object_mut())
        && request
            .get("tif")
            .and_then(|t| t.as_str())
            .is_some_and(|t| !matches!(t, "day" | "ioc" | "gtc"))
    {
        request.remove("tif");
    }
    serde_json::from_value(value)
}

/// Fails when a stored row's body no longer decodes (used at boot to refuse a corrupt queue).
pub fn validate_stored(row: &StoredApproval) -> Result<(), serde_json::Error> {
    decode_stored(&row.request_json).map(|_| ())
}

/// Start of the IST calendar day containing `now`, as UTC.
fn ist_day_start(now: DateTime<Utc>) -> DateTime<Utc> {
    let local = now.timestamp() + IST_OFFSET_SECS;
    let start = local.div_euclid(DAY_SECS) * DAY_SECS - IST_OFFSET_SECS;
    DateTime::from_timestamp(start, 0).unwrap_or(now)
}

/// Items queued before this instant are expired: older than the TTL or from a previous IST day.
/// A TTL too large to subtract leaves only the IST-day bound (never `now`, which would expire
/// everything).
fn expiry_cutoff(now: DateTime<Utc>, ttl: Duration) -> DateTime<Utc> {
    let by_ttl = chrono::Duration::from_std(ttl)
        .ok()
        .and_then(|d| now.checked_sub_signed(d))
        .unwrap_or(DateTime::<Utc>::MIN_UTC);
    by_ttl.max(ist_day_start(now))
}

fn unavailable(e: &ApprovalStoreError) -> Response {
    tracing::error!(error = %e, "approval store unavailable");
    failure(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "approval store is unavailable",
        )
        .with_context(json!({"reason": "approval_store_unavailable"})),
    )
}

fn full(max_size: usize, requested: Option<usize>) -> Response {
    let mut ctx = json!({"reason": "approval_queue_full", "max_size": max_size});
    if let Some(n) = requested {
        ctx["requested"] = json!(n);
    }
    failure(
        StatusCode::TOO_MANY_REQUESTS,
        ErrorDetail::new(ErrorCode::RateLimited, "approval queue is full").with_context(ctx),
    )
}

fn duplicate(id: &str) -> Response {
    failure(
        StatusCode::CONFLICT,
        ErrorDetail::new(ErrorCode::Conflict, "order key already pending approval")
            .with_context(json!({"reason": "already_pending", "queue_id": id})),
    )
}

/// 409 for a key the store already holds. The table keeps decided and expired rows until
/// retention purges them, so a key that is no longer pending says so instead of
/// `already_pending`.
async fn duplicate_in_store(store: &dyn ApprovalRepository, id: &str) -> Response {
    match store.get(id).await {
        Ok(Some(row)) if row.status != ApprovalStatus::Pending => {
            let status = match row.status {
                ApprovalStatus::Approved => "approved",
                ApprovalStatus::Rejected => "rejected",
                ApprovalStatus::Expired => "expired",
                ApprovalStatus::Pending => "pending",
            };
            failure(
                StatusCode::CONFLICT,
                ErrorDetail::new(ErrorCode::Conflict, "order key was already decided")
                    .with_context(
                        json!({"reason": "already_decided", "queue_id": id, "status": status}),
                    ),
            )
        }
        Ok(_) => duplicate(id),
        Err(e) => unavailable(&e),
    }
}

async fn map_enqueue_err(
    store: &dyn ApprovalRepository,
    e: ApprovalStoreError,
    max_size: usize,
    requested: Option<usize>,
) -> Response {
    match e {
        ApprovalStoreError::Full(_) => full(max_size, requested),
        ApprovalStoreError::Duplicate(id) => duplicate_in_store(store, &id).await,
        other => unavailable(&other),
    }
}

fn encode(request: &OrdersRequest, close_only: bool) -> Result<String, serde_json::Error> {
    serde_json::to_string(&StoredRequest {
        request: request.clone(),
        close_only,
    })
}

fn encode_failed(e: &serde_json::Error) -> Response {
    failure(
        StatusCode::INTERNAL_SERVER_ERROR,
        ErrorDetail::new(
            ErrorCode::InternalError,
            format!("cannot encode approval request: {e}"),
        ),
    )
}

/// Expires pending items past the TTL (or from a previous IST day). Lazy: runs before every
/// list, enqueue, approve and reject.
pub(crate) async fn expire(state: &AppState, queue: &ApprovalQueue) -> Result<(), Response> {
    let now = state.clock.now();
    let cutoff = expiry_cutoff(now, state.approval_ttl);
    match &state.approval_store {
        Some(store) => store
            .expire_pending_before(cutoff, now)
            .await
            .map(|_| ())
            .map_err(|e| unavailable(&e)),
        None => {
            queue.cleanup_expired(cutoff);
            Ok(())
        }
    }
}

/// Queues one placement; returns its 1-based position.
pub(crate) async fn enqueue(
    state: &AppState,
    queue: &ApprovalQueue,
    id: String,
    request: OrdersRequest,
    owner: &str,
    close_only: bool,
) -> Result<usize, Response> {
    expire(state, queue).await?;
    let now = state.clock.now();
    let Some(store) = &state.approval_store else {
        return if close_only {
            queue.enqueue_close(id, request, owner, now)
        } else {
            queue.enqueue_owned(id, request, owner, now)
        }
        .map_err(|d| failure(StatusCode::TOO_MANY_REQUESTS, d));
    };
    let json = encode(&request, close_only).map_err(|e| encode_failed(&e))?;
    match store
        .enqueue(&id, owner, &json, queue.max_size(), now)
        .await
    {
        Ok(rank) => Ok(rank),
        Err(e) => Err(map_enqueue_err(store.as_ref(), e, queue.max_size(), None).await),
    }
}

/// Queues a batch all-or-nothing; returns the 1-based positions.
pub(crate) async fn enqueue_batch(
    state: &AppState,
    queue: &ApprovalQueue,
    batch: Vec<(String, OrdersRequest)>,
    owner: &str,
) -> Result<Vec<usize>, Response> {
    expire(state, queue).await?;
    let now = state.clock.now();
    let Some(store) = &state.approval_store else {
        return queue.enqueue_all_owned(batch, owner, now).map_err(|d| {
            if d.code == ErrorCode::Conflict {
                failure(StatusCode::CONFLICT, d)
            } else {
                failure(StatusCode::TOO_MANY_REQUESTS, d)
            }
        });
    };
    let mut rows = Vec::with_capacity(batch.len());
    for (id, request) in &batch {
        rows.push((
            id.clone(),
            encode(request, false).map_err(|e| encode_failed(&e))?,
        ));
    }
    match store.enqueue_all(&rows, owner, queue.max_size(), now).await {
        Ok(ranks) => Ok(ranks),
        Err(e) => Err(map_enqueue_err(store.as_ref(), e, queue.max_size(), Some(rows.len())).await),
    }
}

fn item_json(
    row: &StoredApproval,
    now: DateTime<Utc>,
) -> tantra_runtime_api::order_flow::ApprovalQueueItem {
    let (instrument, side, qty, price) = match decode_stored(&row.request_json) {
        Ok(StoredRequest { request: r, .. }) => (
            r.instrument_id
                .as_ref()
                .map(|id| format!("{}.{}", id.symbol(), id.exchange())),
            r.side.map(|s| s.as_str().to_owned()),
            r.qty.map(|d| d.to_string()),
            r.price.map(|d| d.to_string()),
        ),
        Err(_) => (None, None, None, None),
    };
    tantra_runtime_api::order_flow::ApprovalQueueItem {
        queue_id: row.queue_id.clone(),
        owner: Some(row.owner.clone()),
        instrument_id: instrument,
        side,
        qty,
        price,
        status: "pending".to_string(),
        queued_at: (now - row.queued_at).num_milliseconds() as f64 / 1000.0,
    }
}

/// `GET /approvals` body.
pub(crate) async fn list(state: &AppState, queue: &ApprovalQueue) -> Response {
    if let Err(r) = expire(state, queue).await {
        return r;
    }
    let now = state.clock.now();
    match &state.approval_store {
        Some(store) => match store.list_pending().await {
            Ok(rows) => {
                let queue = rows.iter().map(|r| item_json(r, now)).collect();
                success(tantra_runtime_api::order_flow::ApprovalQueueResponse { queue })
            }
            Err(e) => unavailable(&e),
        },
        None => success(json!({"queue": queue.pending(now)})),
    }
}

/// Claims the pending item `id` for approval; `Ok(None)` when it is absent, decided or expired.
pub(crate) async fn approve(
    state: &AppState,
    queue: &ApprovalQueue,
    id: &str,
) -> Result<Option<ApprovedOrder>, Response> {
    expire(state, queue).await?;
    let Some(store) = &state.approval_store else {
        return Ok(queue.approve_owned(&id.to_string()));
    };
    // Decode before deciding, so a row that cannot be submitted is never marked approved.
    let Some(row) = store.get(id).await.map_err(|e| unavailable(&e))? else {
        return Ok(None);
    };
    if row.status != ApprovalStatus::Pending {
        return Ok(None);
    }
    let stored = match decode_stored(&row.request_json) {
        Ok(s) => s,
        Err(e) => {
            tracing::error!(queue_id = %row.queue_id, error = %e, "stored approval does not decode");
            return Err(failure(
                StatusCode::INTERNAL_SERVER_ERROR,
                ErrorDetail::new(
                    ErrorCode::InternalError,
                    "stored approval request cannot be decoded",
                ),
            ));
        }
    };
    // `decide` is atomic: only the caller that moves the row out of `pending` submits it.
    let Some(won) = store
        .decide(id, ApprovalStatus::Approved, state.clock.now())
        .await
        .map_err(|e| unavailable(&e))?
    else {
        return Ok(None);
    };
    Ok(Some(ApprovedOrder {
        request: stored.request,
        owner: won.owner,
        close_only: stored.close_only,
    }))
}

/// Rejects the pending item `id`; `Ok(false)` when it is absent, decided or expired.
pub(crate) async fn reject(
    state: &AppState,
    queue: &ApprovalQueue,
    id: &str,
) -> Result<bool, Response> {
    expire(state, queue).await?;
    match &state.approval_store {
        Some(store) => store
            .decide(id, ApprovalStatus::Rejected, state.clock.now())
            .await
            .map(|row| row.is_some())
            .map_err(|e| unavailable(&e)),
        None => Ok(queue.reject(&id.to_string()).is_some()),
    }
}
