//! Scheduled clean-up (gap 0021, plan 0018 D): drops decided approvals and finished orders
//! older than [`ORDER_LEDGER_RETENTION`] from the stores and from memory, so neither grows
//! without bound. A finished order's fills are folded into its ledger's settled totals first
//! (gap 0065).

use std::time::Duration;

use chrono::{DateTime, Utc};
use tantra_runtime_engine::exec::order_ledger::{Order, settled_qty};
use tantra_runtime_persistence::{OrderLedgerRepository, OrderStore, SettledRow};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::AppState;
use crate::order_persistence::ORDER_LEDGER_RETENTION;

/// How often the clean-up runs.
pub const RETENTION_INTERVAL: Duration = Duration::from_secs(600);

/// What one pass removed.
#[derive(Debug, Default, Clone)]
pub struct RetentionReport {
    /// Whether the approval expiry step ran without error.
    pub approvals_expired_ok: bool,
    /// Decided approvals deleted from the store.
    pub approvals_purged: u64,
    /// Terminal rows settled into positions and deleted from the order ledger store.
    pub ledger_rows_pruned: u64,
    /// Old trading-state events deleted (the newest is kept).
    pub trading_state_events_pruned: u64,
    /// Terminal orders deleted from the live OMS store.
    pub oms_orders_pruned: u64,
    /// Unfilled finished rows dropped from the in-memory ledgers.
    pub memory_rows_pruned: usize,
}

/// Runs one clean-up pass. Store errors are logged and the pass carries on.
pub async fn retention_pass(state: &AppState) -> RetentionReport {
    let mut report = RetentionReport::default();
    let cutoff = state.clock.now() - ORDER_LEDGER_RETENTION;

    if let Some(queue) = &state.approval_queue {
        report.approvals_expired_ok = match crate::approvals::expire(state, queue).await {
            Ok(()) => true,
            Err(_) => {
                tracing::warn!("retention: expiring pending approvals failed");
                false
            }
        };
        if let Some(store) = &state.approval_store {
            match store.purge_decided_before(cutoff).await {
                Ok(n) => report.approvals_purged = n,
                Err(e) => tracing::warn!(error = %e, "retention: purging decided approvals failed"),
            }
        }
    }
    if let Some(store) = &state.order_ledger_store {
        report.ledger_rows_pruned = settle_ledger(store.as_ref(), cutoff, state.clock.now()).await;
    }
    if let Some(store) = &state.trading_state_events {
        match store.prune_before(cutoff).await {
            Ok(n) => report.trading_state_events_pruned = n,
            Err(e) => tracing::warn!(error = %e, "retention: pruning trading-state events failed"),
        }
    }
    if let Some(db) = &state.database {
        match OrderStore::new(db.as_ref())
            .prune_terminal_before(cutoff)
            .await
        {
            Ok(n) => report.oms_orders_pruned = n,
            Err(e) => tracing::warn!(error = %e, "retention: pruning the OMS orders failed"),
        }
    }
    for account in state.paper_accounts.accounts() {
        let removed = account.orders.fold_terminal_before(cutoff);
        if !removed.is_empty() {
            report.memory_rows_pruned += removed.len();
            state
                .paper_accounts
                .release_client_order_ids(&account.owner, &removed);
        }
    }
    report
}

/// Rows read per page when settling the order ledger.
const SETTLE_PAGE: u32 = 500;
/// Pages settled per pass; the next pass continues.
const SETTLE_MAX_PAGES: usize = 20;

/// Folds old terminal ledger rows into stored positions and deletes them; returns rows deleted.
async fn settle_ledger(
    store: &dyn OrderLedgerRepository,
    cutoff: DateTime<Utc>,
    now: DateTime<Utc>,
) -> u64 {
    let mut total = 0u64;
    for _ in 0..SETTLE_MAX_PAGES {
        let page = match store.terminal_before(cutoff, SETTLE_PAGE).await {
            Ok(p) => p,
            Err(e) => {
                tracing::warn!(error = %e, "retention: reading old order ledger rows failed");
                break;
            }
        };
        if page.is_empty() {
            break;
        }
        let mut rows = Vec::with_capacity(page.len());
        for row in &page {
            let order = match Order::from_stored_json(&row.order_json) {
                Ok(o) => o,
                Err(e) => {
                    tracing::warn!(ledger_id = %row.ledger_id, error = %e, "retention: stored order is corrupt; kept");
                    continue;
                }
            };
            let instrument_json = match serde_json::to_string(order.instrument_id()) {
                Ok(j) => j,
                Err(e) => {
                    tracing::warn!(ledger_id = %row.ledger_id, error = %e, "retention: instrument not serialisable; kept");
                    continue;
                }
            };
            rows.push(SettledRow {
                ledger_id: row.ledger_id.clone(),
                owner: row.owner.clone(),
                instrument_json,
                signed_qty: settled_qty(&order),
            });
        }
        let deleted = match store.settle(&rows, now).await {
            Ok(n) => n,
            Err(e) => {
                tracing::warn!(error = %e, "retention: settling the order ledger failed");
                break;
            }
        };
        total += deleted;
        if deleted == 0 || page.len() < SETTLE_PAGE as usize {
            break;
        }
    }
    total
}

/// Handle on the running clean-up task.
pub struct RetentionTask {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl RetentionTask {
    /// Signals the task and waits for it.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        if let Err(err) = self.task.await {
            tracing::warn!(error = %err, "retention task failed");
        }
    }
}

/// Spawns the clean-up, one pass every `interval`.
pub fn spawn_retention_task(state: AppState, interval: Duration) -> RetentionTask {
    let (stop, mut stopped) = watch::channel(false);
    let task = tokio::spawn(async move {
        let mut ticker = tokio::time::interval(interval);
        loop {
            let finishing = tokio::select! {
                _ = ticker.tick() => false,
                _ = stopped.changed() => true,
            };
            if finishing {
                break;
            }
            let report = retention_pass(&state).await;
            tracing::debug!(?report, "retention pass");
        }
    });
    RetentionTask { stop, task }
}
