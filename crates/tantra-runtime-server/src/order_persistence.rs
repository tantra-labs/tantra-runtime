//! Durable order ledger: restore at boot and background saves (runtime gap 0021, plan 0018 B).
//!
//! Rows are keyed by client order id and carry the order and its refusal as JSON. Boot restores
//! them into the per-caller ledgers (a failure fails boot); a writer then saves every later row
//! change. A placement claims its key in the store before it is submitted (phase B2), so a save
//! of an unclaimed row (a refusal that was not recorded) is `NotFound`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use axum::http::StatusCode;
use axum::response::Response;
use chrono::{DateTime, Utc};
use serde_json::json;
use tantra_runtime_api::{ErrorCode, ErrorDetail};
use tantra_runtime_engine::exec::order_ledger::{
    ORDER_EVENT_CAPACITY, Order, OrderStatus, RejectReason, folds_before,
};
use tantra_runtime_persistence::{OrderLedgerStoreError, StoredLedgerRow};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::AppState;
use crate::market::{failure, success};
use crate::orders::order_json;

/// Default for how long terminal rows stay restorable (`ServeOrdersConfig::order_retention`).
pub const ORDER_LEDGER_RETENTION: chrono::Duration = chrono::Duration::days(30);

/// How long a settled key is remembered after settling. A key is replayed for 30 days
/// ([`ORDER_LEDGER_RETENTION`]), then refused for a year from the day it was settled.
pub const SETTLED_KEY_RETENTION: chrono::Duration = chrono::Duration::days(365);

/// How long an unsubmitted claim is left to its placer before another request may take it over
/// (longer than any submit).
pub const CLAIM_LEASE: chrono::Duration = chrono::Duration::minutes(2);

/// How often the writer saves changed rows.
pub const ORDER_LEDGER_WRITE_INTERVAL: Duration = Duration::from_secs(1);

/// Builds the stored form of `order` for `owner`.
///
/// # Errors
/// When the order or refusal cannot be serialized.
pub(crate) fn stored_row(
    owner: &str,
    order: &Order,
    refusal: Option<&ErrorDetail>,
    created_at: DateTime<Utc>,
    now: DateTime<Utc>,
) -> Result<StoredLedgerRow, serde_json::Error> {
    Ok(StoredLedgerRow {
        ledger_id: order.order_id().to_owned(),
        owner: owner.to_owned(),
        order_json: order.to_stored_json()?,
        refusal_json: refusal.map(serde_json::to_string).transpose()?,
        terminal: order.status().is_terminal(),
        created_at,
        updated_at: now,
        submitted: true,
    })
}

/// What claiming an idempotency key in the store came to.
pub(crate) enum ClaimOutcome {
    /// The key is ours (or there is no store): place the order.
    Claimed,
    /// The same caller already holds the key: answer with the first answer.
    Replay(Response),
    /// Another caller holds the key: 409.
    Conflict(Response),
    /// The store failed: 503, nothing may be placed.
    Unavailable(Response),
}

fn unavailable() -> ClaimOutcome {
    ClaimOutcome::Unavailable(failure(
        StatusCode::SERVICE_UNAVAILABLE,
        ErrorDetail::new(
            ErrorCode::ServiceUnavailable,
            "order ledger store is unavailable",
        )
        .with_context(json!({"reason": "order_ledger_unavailable"})),
    ))
}

/// Writes `order`'s key to the store before it reaches the venue (a refused order carries its
/// `refusal`). On a key that is already stored, the first answer is loaded into the caller's
/// memory ledger and replayed, so a retry after a crash or on another replica never places a
/// second order. A key whose row was settled is refused: `client_order_id_expired` for its
/// owner, `client_order_id_in_use` for anyone else. A claim that errors is re-read: if the
/// insert committed it counts as `Claimed`; if the row is unreadable, the unsubmitted claim
/// is released so a retry can place the order. A key whose row was never saved after submit is
/// not replayed: inside [`CLAIM_LEASE`] the request gets a 409 `claim_unconfirmed`; past it the
/// abandoned claim is released and claimed again, once. Without a store it is always `Claimed`.
pub(crate) async fn claim_key(
    state: &AppState,
    owner: &str,
    order: &Order,
    refusal: Option<&ErrorDetail>,
) -> ClaimOutcome {
    claim_key_inner(state, owner, order, refusal, true).await
}

async fn claim_key_inner(
    state: &AppState,
    owner: &str,
    order: &Order,
    refusal: Option<&ErrorDetail>,
    takeover_allowed: bool,
) -> ClaimOutcome {
    let Some(store) = state.order_ledger_store.as_ref() else {
        return ClaimOutcome::Claimed;
    };
    let order = match refusal {
        Some(_) => order.clone().with_status(OrderStatus::Rejected),
        None => order.clone(),
    };
    let now = state.clock.now();
    let mut row = match stored_row(owner, &order, refusal, order.created_at(), now) {
        Ok(row) => row,
        Err(err) => {
            tracing::error!(error = %err, ledger_id = %order.order_id(), "serializing an order ledger row failed");
            return unavailable();
        }
    };
    row.submitted = false;
    match store.claim(&row).await {
        Ok(()) => ClaimOutcome::Claimed,
        Err(OrderLedgerStoreError::Duplicate(_)) => {
            resolve_duplicate(state, owner, &order, refusal, takeover_allowed).await
        }
        Err(OrderLedgerStoreError::Settled { owner: o, .. }) if o == owner => {
            ClaimOutcome::Conflict(failure(
                StatusCode::CONFLICT,
                ErrorDetail::new(
                    ErrorCode::Conflict,
                    "client_order_id was settled more than 30 days ago and can no longer be replayed",
                )
                .with_context(json!({"reason": "client_order_id_expired"})),
            ))
        }
        Err(OrderLedgerStoreError::Settled { .. }) => in_use(),
        Err(err) => {
            tracing::error!(error = %err, ledger_id = %row.ledger_id, "claiming an order key failed");
            match store.get(&row.ledger_id).await {
                Ok(Some(stored))
                    if stored.owner == owner && stored.order_json == row.order_json =>
                {
                    tracing::warn!(ledger_id = %row.ledger_id, "the claim committed although it was reported as failed");
                    ClaimOutcome::Claimed
                }
                Ok(Some(_)) => {
                    resolve_duplicate(state, owner, &order, refusal, takeover_allowed).await
                }
                Ok(None) => unavailable(),
                Err(get_err) => {
                    match store
                        .release_claim(&row.ledger_id, owner, &row.order_json)
                        .await
                    {
                        Ok(released) => tracing::warn!(error = %get_err, ledger_id = %row.ledger_id, released, "releasing an unconfirmed order claim"),
                        Err(release_err) => tracing::error!(error = %release_err, ledger_id = %row.ledger_id, "releasing an unconfirmed order claim failed"),
                    }
                    unavailable()
                }
            }
        }
    }
}

/// Replays the stored answer for `order`'s key; an abandoned claim that `replay` released is
/// claimed again, once (`takeover_allowed` is false on that second pass).
async fn resolve_duplicate(
    state: &AppState,
    owner: &str,
    order: &Order,
    refusal: Option<&ErrorDetail>,
    takeover_allowed: bool,
) -> ClaimOutcome {
    match replay(state, owner, order.order_id()).await {
        ReplayOutcome::Done(outcome) => outcome,
        ReplayOutcome::Released if takeover_allowed => {
            Box::pin(claim_key_inner(state, owner, order, refusal, false)).await
        }
        ReplayOutcome::Released => claim_unconfirmed(),
    }
}

/// What looking up a stored key came to.
enum ReplayOutcome {
    Done(ClaimOutcome),
    /// The key was an abandoned claim and is released: the caller may claim it again.
    Released,
}

/// The 409 for a key whose earlier placement was claimed but never confirmed as submitted.
fn claim_unconfirmed() -> ClaimOutcome {
    ClaimOutcome::Conflict(failure(
        StatusCode::CONFLICT,
        ErrorDetail::new(
            ErrorCode::Conflict,
            "an earlier placement with this client_order_id is not confirmed yet; retry later",
        )
        .with_context(json!({"reason": "claim_unconfirmed"})),
    ))
}

/// The 409 for a key another caller owns.
fn in_use() -> ClaimOutcome {
    ClaimOutcome::Conflict(failure(
        StatusCode::CONFLICT,
        ErrorDetail::new(ErrorCode::Conflict, "client_order_id is already in use")
            .with_context(json!({"reason": "client_order_id_in_use"})),
    ))
}

async fn replay(state: &AppState, owner: &str, ledger_id: &str) -> ReplayOutcome {
    let Some(store) = state.order_ledger_store.as_ref() else {
        return ReplayOutcome::Done(ClaimOutcome::Claimed);
    };
    let stored = match store.get(ledger_id).await {
        Ok(Some(stored)) => stored,
        Ok(None) => {
            tracing::error!(%ledger_id, "a duplicate order key vanished from the store");
            return ReplayOutcome::Done(unavailable());
        }
        Err(err) => {
            tracing::error!(error = %err, %ledger_id, "reading a duplicate order key failed");
            return ReplayOutcome::Done(unavailable());
        }
    };
    if stored.owner != owner {
        return ReplayOutcome::Done(in_use());
    }
    if stored.refusal_json.is_none() && !stored.submitted {
        if state.clock.now() - stored.updated_at < CLAIM_LEASE {
            return ReplayOutcome::Done(claim_unconfirmed());
        }
        return match store
            .release_claim(ledger_id, owner, &stored.order_json)
            .await
        {
            Ok(true) => ReplayOutcome::Released,
            Ok(false) => ReplayOutcome::Done(claim_unconfirmed()),
            Err(err) => {
                tracing::error!(error = %err, %ledger_id, "releasing an abandoned order claim failed");
                ReplayOutcome::Done(unavailable())
            }
        };
    }
    ReplayOutcome::Done(replay_stored(state, owner, ledger_id, stored))
}

fn replay_stored(
    state: &AppState,
    owner: &str,
    ledger_id: &str,
    stored: StoredLedgerRow,
) -> ClaimOutcome {
    let parsed = Order::from_stored_json(&stored.order_json).and_then(|order| {
        let refusal = stored
            .refusal_json
            .as_deref()
            .map(serde_json::from_str::<ErrorDetail>)
            .transpose()?;
        Ok((order, refusal))
    });
    let (order, refusal) = match parsed {
        Ok(parsed) => parsed,
        Err(err) => {
            tracing::error!(error = %err, %ledger_id, "a stored order row is corrupt");
            return unavailable();
        }
    };
    // Memory already folded this row into its settled totals; loading it again would count its
    // fill twice (gap 0065 item 10).
    if folds_before(&order, state.clock.now() - state.order_ledger_retention) {
        return ClaimOutcome::Replay(match refusal {
            Some(detail) => failure(StatusCode::UNPROCESSABLE_ENTITY, detail),
            None => success(order_json(&order)),
        });
    }
    let account = match state.paper_accounts.for_caller(owner) {
        Ok(account) => account,
        Err(detail) => return ClaimOutcome::Replay(crate::market::error(detail)),
    };
    if let Err(detail) = state.paper_accounts.claim_client_order_id(ledger_id, owner) {
        return ClaimOutcome::Conflict(failure(StatusCode::CONFLICT, detail));
    }
    match refusal {
        Some(detail) => {
            account.orders.record_refusal(order, detail.clone());
            ClaimOutcome::Replay(failure(StatusCode::UNPROCESSABLE_ENTITY, detail))
        }
        None => {
            let answer = success(order_json(&order));
            account.orders.record(order);
            ClaimOutcome::Replay(answer)
        }
    }
}

/// Best-effort save of `order`'s state after it was submitted. The claim already holds the
/// answer and the writer retries later status changes, so a failure only logs.
pub(crate) async fn save_outcome(
    state: &AppState,
    owner: &str,
    order: &Order,
    refusal: Option<&ErrorDetail>,
) {
    let Some(store) = state.order_ledger_store.as_ref() else {
        return;
    };
    let row = match stored_row(owner, order, refusal, order.created_at(), state.clock.now()) {
        Ok(row) => row,
        Err(err) => {
            tracing::warn!(error = %err, ledger_id = %order.order_id(), "serializing an order outcome failed");
            return;
        }
    };
    if let Err(err) = store.save(&row).await {
        tracing::warn!(error = %err, ledger_id = %row.ledger_id, "saving an order outcome failed");
    }
}

/// Loads the stored rows into the per-caller ledgers and returns how many were restored.
/// With `paper_venue`, a non-terminal row is cancelled (the venue lost it) and saved so.
/// Settled positions (rows folded away by retention) are restored too. `Ok(0)` without a
/// store.
///
/// # Errors
/// On a load, JSON, claim-conflict or save failure.
pub async fn restore_order_ledger(state: &AppState, paper_venue: bool) -> anyhow::Result<usize> {
    let Some(store) = state.order_ledger_store.as_ref() else {
        return Ok(0);
    };
    let now = state.clock.now();
    // Every row still stored, also finished rows past the retention window that no pass has
    // settled yet: settled rows are already deleted, so nothing is counted twice, and a row
    // skipped here would be in neither the ledger nor the settled positions (gap 0065).
    let rows = store
        .load_since(DateTime::<Utc>::UNIX_EPOCH)
        .await
        .context("loading stored order ledger rows")?;
    let mut restored = 0;
    for row in rows {
        let order: Order = Order::from_stored_json(&row.order_json)
            .with_context(|| format!("stored order {} is corrupt", row.ledger_id))?;
        let refusal: Option<ErrorDetail> = row
            .refusal_json
            .as_deref()
            .map(serde_json::from_str)
            .transpose()
            .with_context(|| format!("stored refusal {} is corrupt", row.ledger_id))?;
        let account = state
            .paper_accounts
            .for_caller(&row.owner)
            .map_err(|e| anyhow::anyhow!("account for {}: {}", row.owner, e.message))?;
        state
            .paper_accounts
            .claim_client_order_id(&row.ledger_id, &row.owner)
            .map_err(|e| anyhow::anyhow!("claiming {}: {}", row.ledger_id, e.message))?;
        let order =
            if paper_venue && !row.terminal {
                order.with_status(OrderStatus::Cancelled).with_reject_reason(RejectReason::new(
                ErrorCode::ServiceUnavailable,
                "cancelled at restart: the paper venue does not keep orders across a restart",
            ))
            } else {
                order
            };
        match &refusal {
            Some(detail) => account.orders.record_refusal(order, detail.clone()),
            None => account.orders.record(order),
        }
        if paper_venue && !row.terminal {
            if let Some(current) = account.orders.get(&row.ledger_id) {
                let updated =
                    stored_row(&row.owner, &current, refusal.as_ref(), row.created_at, now)?;
                store
                    .save(&updated)
                    .await
                    .with_context(|| format!("saving cancelled order {}", row.ledger_id))?;
            }
        }
        restored += 1;
    }
    let positions = store
        .load_positions()
        .await
        .context("loading settled order ledger positions")?;
    for p in positions {
        let instrument: tantra_core::InstrumentId = serde_json::from_str(&p.instrument_json)
            .with_context(|| format!("stored settled position for {} is corrupt", p.owner))?;
        let account = state
            .paper_accounts
            .for_caller(&p.owner)
            .map_err(|e| anyhow::anyhow!("account for {}: {}", p.owner, e.message))?;
        account
            .orders
            .add_settled(instrument, p.quantity)
            .map_err(|e| anyhow::anyhow!("restoring settled position for {}: {e}", p.owner))?;
    }
    Ok(restored)
}

/// Handle to the background order-ledger writer.
pub struct OrderLedgerWriter {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
    failures: Arc<AtomicU64>,
}

impl OrderLedgerWriter {
    /// Rows that failed to save (other than unclaimed ones), so far.
    pub fn ledger_write_failures(&self) -> u64 {
        self.failures.load(Ordering::Relaxed)
    }

    /// Signals the task, waits for it, and lets it run one final pass.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        if let Err(err) = self.task.await {
            tracing::warn!(error = %err, "order ledger writer task failed");
        }
    }
}

/// Spawns the writer saving row changes every `interval` and once more on stop. `None` without
/// a store.
pub fn spawn_order_ledger_writer(state: AppState, interval: Duration) -> Option<OrderLedgerWriter> {
    state.order_ledger_store.as_ref()?;
    let (stop, mut stopped) = watch::channel(false);
    let failures = Arc::new(AtomicU64::new(0));
    let task_failures = Arc::clone(&failures);
    // Rows that exist now were restored from the store (or are not claimed yet): start after
    // them, so a boot does not re-save every restored row and push its retention back.
    let mut cursors: HashMap<String, u64> = state
        .paper_accounts
        .accounts()
        .into_iter()
        .map(|a| (a.owner.clone(), a.orders.last_event_seq()))
        .collect();
    let task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        loop {
            let finishing = tokio::select! {
                _ = ticker.tick() => false,
                _ = stopped.changed() => true,
            };
            write_pass(&state, &mut cursors, &task_failures).await;
            if finishing {
                break;
            }
        }
    });
    Some(OrderLedgerWriter {
        stop,
        task,
        failures,
    })
}

async fn write_pass(state: &AppState, cursors: &mut HashMap<String, u64>, failures: &AtomicU64) {
    let Some(store) = state.order_ledger_store.as_ref() else {
        return;
    };
    for account in state.paper_accounts.accounts() {
        let cursor = cursors.get(&account.owner).copied().unwrap_or(0);
        let (orders, next): (Vec<Order>, u64) =
            match account.orders.events_after(cursor, ORDER_EVENT_CAPACITY) {
                Err(ahead) => (account.orders.list(), ahead.last_seq),
                Ok(page) if page.dropped => (account.orders.list(), page.next_after),
                Ok(page) => {
                    // Newest event per order id wins.
                    let mut newest: BTreeMap<String, Order> = BTreeMap::new();
                    for event in page.events {
                        newest.insert(event.order.order_id().to_owned(), event.order);
                    }
                    (newest.into_values().collect(), page.next_after)
                }
            };
        cursors.insert(account.owner.clone(), next);
        let now = state.clock.now();
        for order in orders {
            // The ledger's current row, so a later change is never undone by a stale event.
            let current = account.orders.get(order.order_id()).unwrap_or(order);
            let refusal = account.orders.refusal(current.order_id());
            let row = match stored_row(
                &account.owner,
                &current,
                refusal.as_ref(),
                current.created_at(),
                now,
            ) {
                Ok(row) => row,
                Err(err) => {
                    failures.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error = %err, "serializing an order ledger row failed");
                    continue;
                }
            };
            match store.save(&row).await {
                Ok(()) => {}
                Err(OrderLedgerStoreError::NotFound(id)) => {
                    tracing::debug!(ledger_id = %id, "order row not claimed yet; not saved");
                }
                Err(err) => {
                    failures.fetch_add(1, Ordering::Relaxed);
                    tracing::warn!(error = %err, ledger_id = %row.ledger_id, "saving an order ledger row failed");
                }
            }
        }
    }
}
