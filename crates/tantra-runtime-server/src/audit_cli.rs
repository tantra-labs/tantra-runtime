//! Operator CLI logic for verifying, exporting, and reconciling regulatory and authentication
//! audit trails (`tantra-audit`, plan `0029-one-audit-sink`).

use std::io::Write;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use clap::{Parser, Subcommand, ValueEnum};
use serde::Serialize;
use tantra_exec_audit::{AuditEvent as JournalEvent, AuditJournal, SystemMeta};
use tantra_runtime_persistence::{AuditLedger, Database};

use crate::verify_auth_audit_log;

/// Top-level command-line parser for `tantra-audit`.
#[derive(Debug, Parser)]
#[command(
    name = "tantra-audit",
    about = "Verify, export, and reconcile Tantra SEBI and authentication audit trails"
)]
pub struct AuditCli {
    /// Selected subcommand.
    #[command(subcommand)]
    pub command: AuditCommand,
}

/// Supported `tantra-audit` subcommands.
#[derive(Debug, Subcommand)]
pub enum AuditCommand {
    /// Verify cryptographic hash chains for one or more audit trails.
    Verify {
        /// Database URL holding `sebi_audit_ledger`.
        #[arg(long)]
        database_url: Option<String>,
        /// Directory holding `tantra-exec-audit::AuditJournal` WAL and snapshots.
        #[arg(long)]
        journal_dir: Option<PathBuf>,
        /// Path to the active NDJSON authentication audit log (verifies rotated `.1`, `.2`, ... too).
        #[arg(long)]
        auth_log: Option<PathBuf>,
    },
    /// Export `sebi_audit_ledger` rows as NDJSON or CSV.
    Export {
        /// Database URL holding `sebi_audit_ledger`.
        #[arg(long)]
        database_url: String,
        /// Output serialization format (`ndjson` or `csv`).
        #[arg(long, value_enum)]
        format: AuditExportFormat,
        /// Destination file path (writes to stdout when omitted).
        #[arg(long)]
        output: Option<PathBuf>,
    },
    /// Reconcile order-lifecycle records between `sebi_audit_ledger` and `AuditJournal`.
    Reconcile {
        /// Database URL holding `sebi_audit_ledger`.
        #[arg(long)]
        database_url: String,
        /// Directory holding `tantra-exec-audit::AuditJournal`.
        #[arg(long)]
        journal_dir: PathBuf,
    },
}

/// Export wire format for `tantra-audit export`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, ValueEnum)]
pub enum AuditExportFormat {
    /// Newline-delimited JSON, one row per line.
    Ndjson,
    /// RFC 4180 CSV with header row.
    Csv,
}

/// Structured comparison report between `sebi_audit_ledger` and `AuditJournal`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct ReconcileReport {
    /// Total rows read from `sebi_audit_ledger` (including non-order events).
    pub table_total_rows: usize,
    /// Order-lifecycle rows in `sebi_audit_ledger` eligible for journal reconciliation.
    pub table_order_rows: usize,
    /// Total records read from `AuditJournal`.
    pub journal_records: usize,
    /// Number of ordered pairs that matched across every reconciled attribute.
    pub matched_pairs: usize,
    /// Human-readable description of every discrepancy discovered (empty when reconciled).
    pub discrepancies: Vec<String>,
}

impl ReconcileReport {
    /// Returns `true` when both trails match with zero discrepancies.
    pub fn is_clean(&self) -> bool {
        self.discrepancies.is_empty()
    }
}

fn map_table_order_event(event_type: &str) -> Option<JournalEvent> {
    match event_type {
        "order_attempt" | "broker_ack" => Some(JournalEvent::Placed),
        "modification" => Some(JournalEvent::Modified),
        "cancellation" => Some(JournalEvent::Cancelled),
        "risk_refusal" => Some(JournalEvent::Rejected),
        "fill" => Some(JournalEvent::Filled),
        // Non-order events intentionally skipped by JournalAuditSink:
        "risk_breach" | "fill_estimated" => None,
        _ => None,
    }
}

/// Reconciles `sebi_audit_ledger` order-lifecycle rows against `AuditJournal` records.
pub async fn reconcile_trails(database_url: &str, journal_dir: &Path) -> Result<ReconcileReport> {
    let db = Database::connect(database_url)
        .await
        .with_context(|| "connecting to database for audit reconciliation")?;
    let ledger = AuditLedger::from_database(db)
        .await
        .context("opening sebi_audit_ledger")?;
    let all_rows = ledger
        .query_all()
        .await
        .context("querying sebi_audit_ledger rows")?;

    let dir = journal_dir.to_path_buf();
    let journal_records = tokio::task::spawn_blocking(move || -> Result<_> {
        let journal = AuditJournal::open(&dir, SystemMeta::default())
            .with_context(|| format!("opening audit journal at {}", dir.display()))?;
        journal
            .records()
            .with_context(|| format!("reading audit journal records at {}", dir.display()))
    })
    .await
    .context("audit journal read task failed")??;

    let table_order_rows: Vec<_> = all_rows
        .iter()
        .filter_map(|row| map_table_order_event(&row.event_type).map(|ev| (row, ev)))
        .collect();

    let mut discrepancies = Vec::new();
    if table_order_rows.len() != journal_records.len() {
        discrepancies.push(format!(
            "count mismatch: table has {} order events (out of {} total rows), journal has {} records",
            table_order_rows.len(),
            all_rows.len(),
            journal_records.len()
        ));
    }

    let mut matched_pairs = 0usize;
    for (idx, ((row, expected_event), jrec)) in table_order_rows
        .iter()
        .zip(journal_records.iter())
        .enumerate()
    {
        let before = discrepancies.len();

        if jrec.event != *expected_event {
            discrepancies.push(format!(
                "pair {idx} (table id={}, journal seq={}): event mismatch: table {:?} expects {:?}, journal has {:?}",
                row.id, jrec.seq, row.event_type, expected_event, jrec.event
            ));
        }
        if row.algo_id != jrec.algo_id {
            discrepancies.push(format!(
                "pair {idx} (table id={}, journal seq={}): algo_id mismatch: table {:?} != journal {:?}",
                row.id, jrec.seq, row.algo_id, jrec.algo_id
            ));
        }
        if row.client_id != jrec.client_account_id {
            discrepancies.push(format!(
                "pair {idx} (table id={}, journal seq={}): client_id mismatch: table {:?} != journal {:?}",
                row.id, jrec.seq, row.client_id, jrec.client_account_id
            ));
        }

        if !row.client_order_id.is_empty() {
            let journal_coid = jrec.client_order_id.to_string();
            if row.client_order_id != journal_coid {
                discrepancies.push(format!(
                    "pair {idx} (table id={}, journal seq={}): client_order_id mismatch: table {:?} != journal {:?}",
                    row.id, jrec.seq, row.client_order_id, journal_coid
                ));
            }
        } else if row.broker_order_id.is_some() && row.broker_order_id != jrec.exchange_order_id {
            discrepancies.push(format!(
                "pair {idx} (table id={}, journal seq={}): broker_order_id mismatch: table {:?} != journal {:?}",
                row.id, jrec.seq, row.broker_order_id, jrec.exchange_order_id
            ));
        }

        if discrepancies.len() == before {
            matched_pairs += 1;
        }
    }

    if table_order_rows.len() > journal_records.len() {
        for (idx, (row, _)) in table_order_rows
            .iter()
            .enumerate()
            .skip(journal_records.len())
        {
            discrepancies.push(format!(
                "extra table order row at index {idx}: id={}, event_type={:?}, client_order_id={:?}",
                row.id, row.event_type, row.client_order_id
            ));
        }
    } else if journal_records.len() > table_order_rows.len() {
        for (idx, jrec) in journal_records
            .iter()
            .enumerate()
            .skip(table_order_rows.len())
        {
            discrepancies.push(format!(
                "extra journal record at index {idx}: seq={}, event={:?}, client_order_id={}",
                jrec.seq, jrec.event, jrec.client_order_id
            ));
        }
    }

    Ok(ReconcileReport {
        table_total_rows: all_rows.len(),
        table_order_rows: table_order_rows.len(),
        journal_records: journal_records.len(),
        matched_pairs,
        discrepancies,
    })
}

/// Executes a parsed [`AuditCli`] command and returns the process exit code (`0` on success,
/// `1` on verification/reconciliation/runtime failure, `2` on invalid usage).
pub async fn run_audit_cli(cli: AuditCli) -> i32 {
    match cli.command {
        AuditCommand::Verify {
            database_url,
            journal_dir,
            auth_log,
        } => {
            if database_url.is_none() && journal_dir.is_none() && auth_log.is_none() {
                eprintln!(
                    "usage error: pass at least one of --database-url, --journal-dir, or --auth-log"
                );
                return 2;
            }

            let mut failed = false;

            if let Some(url) = database_url {
                match Database::connect(&url).await {
                    Ok(db) => match AuditLedger::from_database(db).await {
                        Ok(ledger) => match ledger.verify_chain().await {
                            Ok(rows) => {
                                println!("table: verified {rows} records");
                            }
                            Err(err) => {
                                eprintln!("table verification failed: {err}");
                                failed = true;
                            }
                        },
                        Err(err) => {
                            eprintln!("table verification failed: {err}");
                            failed = true;
                        }
                    },
                    Err(err) => {
                        eprintln!("table verification failed: {err}");
                        failed = true;
                    }
                }
            }

            if let Some(dir) = journal_dir {
                let verify_res = tokio::task::spawn_blocking(move || {
                    let journal = AuditJournal::open(&dir, SystemMeta::default())?;
                    journal.verify()?;
                    let count = journal.records()?.len();
                    Ok::<usize, tantra_exec_audit::JournalError>(count)
                })
                .await;

                match verify_res {
                    Ok(Ok(count)) => {
                        println!("journal: verified {count} records");
                    }
                    Ok(Err(err)) => {
                        eprintln!("journal verification failed: {err}");
                        failed = true;
                    }
                    Err(err) => {
                        eprintln!("journal verification failed: {err}");
                        failed = true;
                    }
                }
            }

            if let Some(path) = auth_log {
                match verify_auth_audit_log(&path) {
                    Ok(summary) => {
                        println!(
                            "auth-log: verified {} records across {} file(s)",
                            summary.records, summary.files
                        );
                    }
                    Err(err) => {
                        eprintln!("auth-log verification failed: {err}");
                        failed = true;
                    }
                }
            }

            if failed { 1 } else { 0 }
        }
        AuditCommand::Export {
            database_url,
            format,
            output,
        } => {
            let exported = async {
                let db = Database::connect(&database_url)
                    .await
                    .context("connecting to database")?;
                let ledger = AuditLedger::from_database(db)
                    .await
                    .context("opening sebi_audit_ledger")?;
                let mut buf = Vec::new();
                match format {
                    AuditExportFormat::Ndjson => {
                        ledger
                            .export_ndjson(&mut buf)
                            .await
                            .context("exporting NDJSON from sebi_audit_ledger")?;
                    }
                    AuditExportFormat::Csv => {
                        ledger
                            .export_csv(&mut buf)
                            .await
                            .context("exporting CSV from sebi_audit_ledger")?;
                    }
                }
                Ok::<Vec<u8>, anyhow::Error>(buf)
            }
            .await;

            match exported {
                Ok(payload) => match output {
                    Some(path) => {
                        if let Err(err) = std::fs::write(&path, &payload) {
                            eprintln!("export failed writing {}: {err}", path.display());
                            1
                        } else {
                            0
                        }
                    }
                    None => {
                        let mut stdout = std::io::stdout().lock();
                        if let Err(err) = stdout.write_all(&payload) {
                            eprintln!("export failed writing stdout: {err}");
                            1
                        } else {
                            0
                        }
                    }
                },
                Err(err) => {
                    eprintln!("export failed: {err:#}");
                    1
                }
            }
        }
        AuditCommand::Reconcile {
            database_url,
            journal_dir,
        } => match reconcile_trails(&database_url, &journal_dir).await {
            Ok(report) => {
                if report.is_clean() {
                    println!(
                        "reconciled: {} order events matched ({} total table rows, {} journal records)",
                        report.matched_pairs, report.table_total_rows, report.journal_records
                    );
                    0
                } else {
                    for discrepancy in &report.discrepancies {
                        eprintln!("reconcile discrepancy: {discrepancy}");
                    }
                    1
                }
            }
            Err(err) => {
                eprintln!("reconcile failed: {err:#}");
                1
            }
        },
    }
}
