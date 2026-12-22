//! Durable order ledger: restore at boot and background saves (runtime gap 0021, plan 0018 B).
//!
//! Rows are keyed by client order id and carry the order and its refusal as JSON. Boot restores
//! them into the per-caller ledgers (a failure fails boot); a writer then saves every later row
//! change. Claiming before submit is phase B2, so a save of an unclaimed row is `NotFound`.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use anyhow::Context;
use chrono::{DateTime, Utc};
use tantra_runtime_api::ErrorDetail;
use tantra_runtime_engine::exec::order_ledger::{ORDER_EVENT_CAPACITY, Order, OrderStatus};
use tantra_runtime_persistence::{OrderLedgerStoreError, StoredLedgerRow};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::AppState;

/// How long terminal rows stay restorable. Phase D makes it configurable.
pub const ORDER_LEDGER_RETENTION: chrono::Duration = chrono::Duration::days(30);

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
    })
}

/// Loads the stored rows into the per-caller ledgers and returns how many were restored.
/// With `paper_venue`, a non-terminal row is cancelled (the venue lost it) and saved so.
/// `Ok(0)` without a store.
///
/// # Errors
/// On a load, JSON, claim-conflict or save failure.
pub async fn restore_order_ledger(state: &AppState, paper_venue: bool) -> anyhow::Result<usize> {
    let Some(store) = state.order_ledger_store.as_ref() else {
        return Ok(0);
    };
    let now = state.clock.now();
    let rows = store
        .load_since(now - ORDER_LEDGER_RETENTION)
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
        match &refusal {
            Some(detail) => account.orders.record_refusal(order, detail.clone()),
            None => account.orders.record(order),
        }
        if paper_venue && !row.terminal {
            account
                .orders
                .set_status(&row.ledger_id, OrderStatus::Cancelled);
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
    let task = tokio::spawn(async move {
        let mut cursors: HashMap<String, u64> = HashMap::new();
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
