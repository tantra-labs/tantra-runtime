//! Day-end rollover: archive the portfolio journal and terminal orders.
//!
//! [`run_day_end`] drives both actors over their channels; a failure of one part
//! never stops the other. [`DayEndRolloverJob`] schedules it at 00:05 IST.

use std::collections::BTreeMap;

use chrono::{DateTime, TimeDelta, Utc};
use tokio::sync::{mpsc, oneshot};
use tracing::{error, info};

use crate::actors::account_router::LiveClock;
use crate::actors::messages::{ExecutionMsg, PortfolioMsg};
use crate::jobs::{CronSchedule, CronScheduleError, Job, JobError, JobSpec};

/// How long a terminal order stays in the live OMS before archiving (24 hours),
/// so late fills for a cancelled order still find it.
pub const DEFAULT_ORDER_RETENTION: TimeDelta = TimeDelta::hours(24);

/// Outcome of one day-end run: archived counts or failure texts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DayEndReport {
    /// Journal transactions archived, per portfolio account.
    pub journals: BTreeMap<String, Result<usize, String>>,
    /// Terminal orders archived.
    pub orders: Result<usize, String>,
}

/// Roll over every account's portfolio journal and archive terminal orders older
/// than `as_of - order_retention`. Closed channels and dropped replies become
/// `Err`; one failure never stops the others.
pub async fn run_day_end(
    portfolios: &BTreeMap<String, mpsc::Sender<PortfolioMsg>>,
    execution: &mpsc::Sender<ExecutionMsg>,
    as_of: DateTime<Utc>,
    order_retention: TimeDelta,
) -> DayEndReport {
    let mut journals = BTreeMap::new();
    for (account, portfolio) in portfolios {
        let result = async {
            let (reply_to, rx) = oneshot::channel();
            portfolio
                .send(PortfolioMsg::RolloverJournal { as_of, reply_to })
                .await
                .map_err(|_| "portfolio channel closed".to_string())?;
            rx.await
                .map_err(|_| "portfolio reply dropped".to_string())?
                .map_err(|e| e.to_string())
        }
        .await;
        journals.insert(account.clone(), result);
    }
    let orders = async {
        let (reply_to, rx) = oneshot::channel();
        execution
            .send(ExecutionMsg::ArchiveTerminalOrders {
                before: as_of - order_retention,
                as_of,
                reply_to,
            })
            .await
            .map_err(|_| "execution channel closed".to_string())?;
        rx.await
            .map_err(|_| "execution reply dropped".to_string())?
            .map_err(|e| e.to_string())
    }
    .await;
    DayEndReport { journals, orders }
}

/// Scheduled job running [`run_day_end`] at 00:05 IST.
pub struct DayEndRolloverJob {
    portfolios: BTreeMap<String, mpsc::Sender<PortfolioMsg>>,
    execution: mpsc::Sender<ExecutionMsg>,
    retention: TimeDelta,
    clock: LiveClock,
    spec: JobSpec,
}

impl std::fmt::Debug for DayEndRolloverJob {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("DayEndRolloverJob")
            .field("retention", &self.retention)
            .field("spec", &self.spec)
            .finish_non_exhaustive()
    }
}

impl DayEndRolloverJob {
    /// Create the job with [`DEFAULT_ORDER_RETENTION`].
    pub fn new(
        portfolios: BTreeMap<String, mpsc::Sender<PortfolioMsg>>,
        execution: mpsc::Sender<ExecutionMsg>,
        clock: LiveClock,
    ) -> Result<Self, CronScheduleError> {
        let spec = JobSpec::new("day_end_rollover", CronSchedule::new("5 0 * * *")?)
            .with_description("Archive the portfolio journals and terminal orders");
        Ok(Self {
            portfolios,
            execution,
            retention: DEFAULT_ORDER_RETENTION,
            clock,
            spec,
        })
    }

    /// Override the terminal-order retention.
    pub fn with_order_retention(mut self, retention: TimeDelta) -> Self {
        self.retention = retention;
        self
    }
}

#[async_trait::async_trait]
impl Job for DayEndRolloverJob {
    fn name(&self) -> &str {
        &self.spec.name
    }

    async fn execute(&self) -> Result<(), JobError> {
        let as_of = (self.clock)();
        let report = run_day_end(&self.portfolios, &self.execution, as_of, self.retention).await;
        info!(journals = ?report.journals, orders = ?report.orders, "day-end rollover finished");
        let mut failed = Vec::new();
        for (account, result) in &report.journals {
            if let Err(e) = result {
                failed.push(format!("journal {account}: {e}"));
            }
        }
        if let Err(e) = &report.orders {
            failed.push(format!("orders: {e}"));
        }
        if failed.is_empty() {
            Ok(())
        } else {
            let msg = failed.join("; ");
            error!(%msg, "day-end rollover failed");
            Err(JobError::ExecutionFailed(msg))
        }
    }

    fn spec(&self) -> &JobSpec {
        &self.spec
    }
}
