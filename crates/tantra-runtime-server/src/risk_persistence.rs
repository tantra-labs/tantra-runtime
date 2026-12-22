//! Restart-safe persistence of the shared risk gate (root ADR 0008 §3, tantra-risk gap 0010).
//!
//! The gate's restrictive state (halts, reduce-only, daily loss) is snapshotted to the
//! `RiskSnapshotStore` and restored at boot. Restores only ever tighten the gate.

use std::time::Duration;

use chrono::{DateTime, Utc};
use tantra_risk::{RestoreScope, RiskSnapshot};
use tantra_runtime_persistence::{DEFAULT_GATE_ID, RiskSnapshotStoreError};
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::AppState;

/// How often the snapshotter checks the gate for changes.
pub const RISK_SNAPSHOT_INTERVAL: Duration = Duration::from_secs(5);

/// Failure restoring or persisting the risk gate snapshot.
#[derive(Debug, thiserror::Error)]
pub enum RiskPersistenceError {
    /// The snapshot store failed.
    #[error("risk snapshot store: {0}")]
    Store(#[from] RiskSnapshotStoreError),
    /// The snapshot was rejected by the engine.
    #[error("risk snapshot rejected: {0}")]
    Snapshot(#[from] tantra_risk::SnapshotError),
}

impl AppState {
    /// Restores the shared gate from the persisted snapshot. `Ok(None)` when no store is
    /// configured or no snapshot exists; otherwise the scope applied: everything when the
    /// snapshot's trading day (IST) is `now`'s or later, else halts only
    /// ([`RiskSnapshot::scope_at`]).
    pub async fn restore_risk_snapshot(
        &self,
        now: DateTime<Utc>,
    ) -> Result<Option<RestoreScope>, RiskPersistenceError> {
        let Some(store) = &self.risk_snapshots else {
            return Ok(None);
        };
        let Some(snapshot) = store.load(DEFAULT_GATE_ID).await? else {
            return Ok(None);
        };
        let scope = snapshot.scope_at(now);
        self.risk_engine
            .with(|e| e.restore_restrictive(&snapshot, scope))?;
        Ok(Some(scope))
    }

    /// Persists the shared gate's snapshot; `Ok(false)` when no store is configured.
    pub async fn persist_risk_snapshot(
        &self,
        now: DateTime<Utc>,
    ) -> Result<bool, RiskPersistenceError> {
        let Some(store) = &self.risk_snapshots else {
            return Ok(false);
        };
        // Snapshot inside the save lock: saves land in the order their snapshots were taken,
        // so a slow save of an older state cannot overwrite a newer one (e.g. a halt).
        let _ordered = self.risk_persist_lock.lock().await;
        let snapshot = self.risk_engine.snapshot(now);
        store.save(DEFAULT_GATE_ID, &snapshot).await?;
        Ok(true)
    }
}

/// Handle to the background snapshot task.
pub struct RiskSnapshotter {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl RiskSnapshotter {
    /// Signals the task, waits for it, and lets it write a final snapshot.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        if let Err(err) = self.task.await {
            tracing::warn!(error = %err, "risk snapshotter task failed");
        }
    }
}

/// The snapshot with `taken_at` normalized so two snapshots compare by content.
fn normalized(mut snapshot: RiskSnapshot) -> RiskSnapshot {
    snapshot.taken_at = DateTime::<Utc>::UNIX_EPOCH;
    snapshot
}

/// Spawns the loop persisting the gate every `interval` when it changed, and once more on stop.
/// Each round first rolls the gate to the trading day of the state's clock, so the status is
/// right after midnight even when no order has arrived.
pub fn spawn_risk_snapshotter(state: AppState, interval: Duration) -> RiskSnapshotter {
    let (stop, mut stopped) = watch::channel(false);
    let task = tokio::spawn(async move {
        let mut last: Option<RiskSnapshot> = None;
        let mut ticker = tokio::time::interval(interval);
        loop {
            let finishing = tokio::select! {
                _ = ticker.tick() => false,
                _ = stopped.changed() => true,
            };
            // Pick up operator state changes other replicas wrote, so the snapshot below
            // persists them (gap 0021, plan 0018 E).
            crate::trading_state::apply_remote_trading_state(&state).await;
            let now = state.clock.now();
            // A new IST day clears the gate's day-scoped state with no order needed.
            state.risk_engine.roll_to(now);
            // A limit halt the roll lifted releases the remote intent deferred behind it.
            crate::trading_state::apply_pending_remote_trading_state(&state).await;
            let current = normalized(state.risk_engine.snapshot(now));
            if last.as_ref() != Some(&current) {
                match state.persist_risk_snapshot(now).await {
                    Ok(_) => last = Some(current),
                    Err(err) => {
                        tracing::warn!(error = %err, "persisting the risk gate snapshot failed");
                    }
                }
            }
            if finishing {
                break;
            }
        }
    });
    RiskSnapshotter { stop, task }
}
