//! Scheduled regulatory audit hash-chain verification and Parquet WAL compaction
//! (Step 19 Phase 3, plan `0029-one-audit-sink`).

use std::path::PathBuf;
use std::time::Duration;

use tantra_exec_audit::{AuditJournal, JournalError, RetentionPolicy, SystemMeta};
use tantra_runtime_persistence::AuditLedger;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::AppState;

/// Default interval between scheduled audit verification and compaction passes (24 hours).
pub const AUDIT_MAINTENANCE_INTERVAL: Duration = Duration::from_secs(86_400);

/// Summary produced by a single regulatory audit maintenance pass.
#[derive(Debug, Default, Clone)]
pub struct AuditMaintenanceReport {
    /// Number of rows verified in `sebi_audit_ledger` when verification succeeded.
    pub table_verified_rows: Option<usize>,
    /// Whether `sebi_audit_ledger` hash-chain verification succeeded (`None` when unconfigured).
    pub table_chain_ok: Option<bool>,
    /// Path to a newly compacted Parquet snapshot created during this pass, if any.
    pub journal_compacted_path: Option<PathBuf>,
    /// Number of expired Parquet compaction snapshots pruned during this pass.
    pub journal_removed_snapshots: usize,
    /// Whether `AuditJournal` hash-chain verification succeeded (`None` when unconfigured or locked).
    pub journal_chain_ok: Option<bool>,
}

/// Runs one verification and compaction pass across configured regulatory audit trails and updates
/// the `tantra_audit_chain_ok` Prometheus gauge.
pub async fn audit_maintenance_pass(state: &AppState) -> AuditMaintenanceReport {
    let mut report = AuditMaintenanceReport::default();

    if let Some(db) = &state.database {
        match AuditLedger::from_database(db.as_ref().clone()).await {
            Ok(ledger) => match ledger.verify_chain().await {
                Ok(rows) => {
                    report.table_verified_rows = Some(rows);
                    report.table_chain_ok = Some(true);
                }
                Err(err) => {
                    tracing::error!(error = %err, "audit table chain verification failed");
                    report.table_chain_ok = Some(false);
                }
            },
            Err(err) => {
                tracing::error!(error = %err, "audit table chain verification failed");
                report.table_chain_ok = Some(false);
            }
        }
    }

    if let Some(dir) = state.audit_journal_dir.clone() {
        let now = state.clock.now();
        match tokio::task::spawn_blocking(move || {
            let mut journal_chain_ok = None;
            let mut compacted_path = None;
            let mut removed_snapshots = 0usize;

            match AuditJournal::open(&dir, SystemMeta::default()) {
                Ok(journal) => match journal.verify() {
                    Ok(()) => {
                        journal_chain_ok = Some(true);
                        match journal.records() {
                            Ok(records) if !records.is_empty() => {
                                let snap = dir
                                    .join(format!("audit-{}.parquet", now.format("%Y%m%dT%H%M%S")));
                                let policy = RetentionPolicy::sebi_eight_year();
                                match journal.compact_parquet_with_policy(Some(&snap), &policy) {
                                    Ok(_) => {
                                        compacted_path = Some(snap);
                                    }
                                    Err(err) => {
                                        tracing::warn!(
                                            error = %err,
                                            "audit journal parquet compaction failed"
                                        );
                                    }
                                }
                            }
                            Ok(_) => {}
                            Err(JournalError::Tamper(err)) => {
                                tracing::error!(error = %err, "audit journal tamper detected");
                                journal_chain_ok = Some(false);
                            }
                            Err(err) => {
                                tracing::warn!(
                                    error = %err,
                                    "reading audit journal records for compaction failed"
                                );
                            }
                        }

                        if journal_chain_ok == Some(true) {
                            match journal
                                .prune_expired_compactions(now, &RetentionPolicy::sebi_eight_year())
                            {
                                Ok(prune_report) => {
                                    removed_snapshots = prune_report.removed_snapshots.len();
                                }
                                Err(err) => {
                                    tracing::warn!(
                                        error = %err,
                                        "pruning expired audit journal compactions failed"
                                    );
                                }
                            }
                        }
                    }
                    Err(JournalError::Tamper(err)) => {
                        tracing::error!(error = %err, "audit journal tamper detected");
                        journal_chain_ok = Some(false);
                    }
                    Err(err) => {
                        tracing::error!(error = %err, "audit journal chain verification failed");
                        journal_chain_ok = Some(false);
                    }
                },
                Err(JournalError::Locked(_)) => {
                    tracing::warn!(
                        "audit journal is locked by an active writer; skipping compaction pass"
                    );
                }
                Err(JournalError::Tamper(err)) => {
                    tracing::error!(error = %err, "audit journal tamper detected");
                    journal_chain_ok = Some(false);
                }
                Err(err) => {
                    tracing::warn!(error = %err, "audit journal maintenance failed");
                }
            }

            (journal_chain_ok, compacted_path, removed_snapshots)
        })
        .await
        {
            Ok((chain_ok, compacted_path, removed)) => {
                report.journal_chain_ok = chain_ok;
                report.journal_compacted_path = compacted_path;
                report.journal_removed_snapshots = removed;
            }
            Err(err) => {
                tracing::warn!(error = %err, "audit journal maintenance task failed");
            }
        }
    }

    let chain_ok = report.table_chain_ok.unwrap_or(true) && report.journal_chain_ok.unwrap_or(true);
    state.metrics().set_audit_chain_ok(chain_ok);

    report
}

/// Handle on the running scheduled audit maintenance task.
pub struct AuditMaintenanceTask {
    stop: watch::Sender<bool>,
    task: JoinHandle<()>,
}

impl AuditMaintenanceTask {
    /// Signals the maintenance task to stop and awaits completion.
    pub async fn stop(self) {
        let _ = self.stop.send(true);
        if let Err(err) = self.task.await {
            tracing::warn!(error = %err, "audit maintenance task failed");
        }
    }
}

/// Spawns the scheduled regulatory audit verification and compaction task, running every `interval`.
pub fn spawn_audit_maintenance_task(state: AppState, interval: Duration) -> AuditMaintenanceTask {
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
            let report = audit_maintenance_pass(&state).await;
            tracing::debug!(?report, "audit maintenance pass");
        }
    });
    AuditMaintenanceTask { stop, task }
}
