//! Live execution composition (gap 0053, slice 2b).
//!
//! [`LiveExecution::start`] assembles the actor pipeline for real accounts from
//! injected parts only (executors, stream factories, clock, database): per-account
//! routing, restart-safe order and correlation state, one portfolio actor per
//! account fed from the `fills` table, one supervised broker-event pump per
//! account, and the periodic jobs. Start-up stops at the first failure and
//! leaves no task running; nothing trades on partial state.
//!
//! Every supervised task (portfolio keeper, fill feeder, event pump) restarts
//! with the supervision policy's backoff. When one keeps failing, trading is
//! halted globally through the risk engine; this module never lifts a halt.

use std::collections::{BTreeMap, BTreeSet, HashMap, VecDeque};
use std::fmt;
use std::sync::Arc;
use std::time::Duration;

use chrono::TimeDelta;
use futures::future::BoxFuture;
use rust_decimal::Decimal;
use tantra_core::{FillReport, InstrumentId, Money, PositionSide};
use tantra_exec_core::audit::AuditSink;
use tantra_exec_core::{
    BrokerError, BrokerExecutor, BrokerPosition, ExecutionStream, OrderCorrelationStore, Product,
    RateLimitedBroker, ReconcilingStream,
};
use tantra_risk::SharedRiskEngine;
use tantra_runtime_persistence::{
    CorrelationStoreError, DEFAULT_MAX_RESTORED_ORDERS, Database, FillStore, OmsRestoreError,
    PortfolioEventStore, RestoredOms, SqlxOrderCorrelationStore, migrate, restore_oms,
};
use tokio::sync::{Notify, mpsc, oneshot, watch};
use tokio::task::JoinHandle;
use tokio::time::Instant;
use tokio_util::sync::CancellationToken;
use tracing::{debug, error, info, warn};

use crate::actors::account_router::{AccountRouter, LiveClock, RouteBuilder, RoutedAccount};
use crate::actors::broker_events::{BoxedStream, pump_events, seed_stream};
use crate::actors::day_end::DayEndRolloverJob;
use crate::actors::halt::halt_until_operator;
use crate::actors::loss_reporter::LossReporter;
use crate::actors::messages::{
    ActorStatus, ExecutionMsg, MarketDataMsg, PortfolioError, PortfolioMsg, RiskMsg,
};
use crate::actors::metrics::MetricsCollector;
use crate::actors::portfolio::PortfolioActor;
use crate::actors::strategy::Strategy;
use crate::actors::supervisor::{
    ExecutionRestore, Mailbox, RestartStrategy, ShutdownError, SupervisionPolicy, Supervisor,
    SupervisorConfig, SupervisorError,
};
use crate::jobs::{CronScheduleError, Job};

/// Opens a fresh broker order stream for one account (called at start and on every pump restart).
pub type StreamFactory = Arc<
    dyn Fn() -> BoxFuture<'static, Result<Box<dyn ExecutionStream>, BrokerError>> + Send + Sync,
>;

/// Fills sent to a portfolio actor per database page.
const FEED_PAGE: u32 = 500;
/// How long the feeder waits for one `ProcessFill` reply before counting a failure.
const FILL_REPLY_TIMEOUT: Duration = Duration::from_secs(30);
/// Longest sleep slice of the day-end scheduler between clock reads.
const SCHEDULER_SLICE: Duration = Duration::from_secs(60);
/// Retries of a failed day-end run, spaced by [`DAY_END_RETRY_DELAY`].
const DAY_END_RETRIES: u32 = 3;
const DAY_END_RETRY_DELAY: Duration = Duration::from_secs(60);
/// Archive scope used for live day-end order archives.
const ARCHIVE_SCOPE: &str = "live";

/// How outbound calls of an account are metered.
pub enum Metering {
    /// Apply the broker's documented rate-limit preset.
    Preset,
    /// The injected executor is already rate limited.
    AlreadyApplied,
}

/// How [`LiveExecution::start`] handles existing non-zero broker holdings that do
/// not match the restored portfolio's net quantity for an instrument.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ExistingHoldingsPolicy {
    /// Fail startup if any non-zero broker position differs from the restored portfolio.
    #[default]
    Refuse,
    /// Log a warning and allow startup to proceed even when broker holdings differ.
    Allow,
}

/// One broker account of a live deployment.
pub struct LiveAccount {
    /// Account name; matches `OrderRequest::client_id`.
    pub account: String,
    /// The account's own executor.
    pub executor: Arc<dyn BrokerExecutor>,
    /// Opens the account's broker order stream.
    pub stream: StreamFactory,
    /// Builds the account's order route.
    pub route: RouteBuilder,
    /// Product for orders of this account.
    pub product: Product,
    /// Cash the account's portfolio starts with.
    pub opening_cash: Money,
    /// How outbound calls are metered.
    pub metering: Metering,
}

/// Parameters of [`LiveExecution::start`].
pub struct LiveExecutionConfig {
    /// Database holding orders, fills, correlations and portfolio events.
    pub db: Database,
    /// The accounts to trade.
    pub accounts: Vec<LiveAccount>,
    /// Injected clock.
    pub clock: LiveClock,
    /// Capacity of every actor mailbox.
    pub channel_capacity: usize,
    /// Sibling handling when a supervised actor fails.
    pub restart_strategy: RestartStrategy,
    /// Restart intensity and backoff, for the supervisor and every task here.
    pub policy: SupervisionPolicy,
    /// Terminal orders newer than `now - terminal_lookback` are restored too.
    pub terminal_lookback: TimeDelta,
    /// Upper bound on restored orders.
    pub max_restored_orders: usize,
    /// Capacity of the order-correlation cache.
    pub correlation_capacity: usize,
    /// Depth of the order-correlation write queue.
    pub correlation_queue: usize,
    /// Period of the unknown-outcome order resolver.
    pub resolve_interval: Duration,
    /// Longest wait of a fill feeder before it re-checks the database.
    pub feed_interval: Duration,
    /// Longest a stream may take to open (and re-seed) before it counts as failed; at start
    /// also the limit for reading every account's order book.
    pub stream_open_timeout: Duration,
    /// Metrics for every actor.
    pub metrics: Option<Arc<MetricsCollector>>,
    /// Audit sink for the risk, execution and portfolio actors.
    pub audit_ledger: Option<Arc<dyn AuditSink>>,
    /// Policy for non-zero broker holdings at startup (default [`ExistingHoldingsPolicy::Refuse`]).
    pub existing_holdings_policy: ExistingHoldingsPolicy,
    /// Period for comparing broker positions against portfolio holdings (`None` disables).
    pub holdings_check_interval: Option<Duration>,
}

impl LiveExecutionConfig {
    /// Defaults around the required parts.
    pub fn new(db: Database, accounts: Vec<LiveAccount>, clock: LiveClock) -> Self {
        Self {
            db,
            accounts,
            clock,
            channel_capacity: 1024,
            restart_strategy: RestartStrategy::OneForOne,
            policy: SupervisionPolicy::default(),
            terminal_lookback: TimeDelta::days(2),
            max_restored_orders: DEFAULT_MAX_RESTORED_ORDERS,
            correlation_capacity: 16_384,
            correlation_queue: 1024,
            resolve_interval: Duration::from_secs(10),
            feed_interval: Duration::from_secs(5),
            stream_open_timeout: Duration::from_secs(30),
            metrics: None,
            audit_ledger: None,
            existing_holdings_policy: ExistingHoldingsPolicy::Refuse,
            holdings_check_interval: Some(Duration::from_secs(60)),
        }
    }
}

/// Why [`LiveExecution::start`] failed. Nothing is running after any of these.
#[derive(Debug, thiserror::Error)]
pub enum LiveStartError {
    /// Applying the database migrations failed.
    #[error("database migration failed: {0}")]
    Migration(String),
    /// The order-correlation store could not be loaded.
    #[error("order-correlation store: {0}")]
    Correlation(#[source] CorrelationStoreError),
    /// The order tables could not be restored.
    #[error("order restore: {0}")]
    Restore(#[source] OmsRestoreError),
    /// A broker-facing step failed (`account` is `None` for configuration-wide problems).
    #[error("broker setup failed (account {account:?}): {source}")]
    Broker {
        /// The account concerned, when one is.
        account: Option<String>,
        /// The broker error.
        #[source]
        source: BrokerError,
    },
    /// The account's portfolio could not be rebuilt from its event log.
    #[error("portfolio of account {account} could not be rebuilt: {source}")]
    Portfolio {
        /// The account.
        account: String,
        /// The portfolio error.
        #[source]
        source: PortfolioError,
    },
    /// Fills missing from the account's portfolio could not be applied.
    #[error("fill catch-up of account {account} failed: {reason}")]
    Feed {
        /// The account.
        account: String,
        /// What went wrong.
        reason: String,
    },
    /// The day-end schedule is invalid.
    #[error("day-end schedule: {0}")]
    Schedule(#[source] CronScheduleError),
    /// Broker holds non-zero positions that do not match the restored portfolio.
    #[error(
        "unexpected broker holdings on account {account} for {symbol}: broker={broker_qty}, portfolio={portfolio_qty}"
    )]
    UnexpectedBrokerHoldings {
        /// The account.
        account: String,
        /// The instrument symbol.
        symbol: String,
        /// Net signed quantity at the broker.
        broker_qty: Decimal,
        /// Net signed quantity in the restored portfolio.
        portfolio_qty: Decimal,
    },
}

/// Why [`LiveExecution::shutdown`] did not finish cleanly.
#[derive(Debug, thiserror::Error)]
pub enum LiveShutdownError {
    /// The supervisor could not stop cleanly.
    #[error("supervisor shutdown failed: {0}")]
    Supervisor(#[source] ShutdownError),
    /// The deadline passed; the named tasks were aborted.
    #[error("shutdown deadline passed; aborted: {aborted:?}")]
    TimedOut {
        /// Names of the tasks (and `supervisor:<actor>` entries) that were aborted.
        aborted: Vec<String>,
    },
}

// ---------------------------------------------------------------------------
// Helpers.
// ---------------------------------------------------------------------------

/// A spawned task that is aborted when dropped (unless `abort_on_drop` is false).
struct Task {
    name: String,
    handle: JoinHandle<()>,
    abort_on_drop: bool,
}

impl Task {
    fn new(name: impl Into<String>, handle: JoinHandle<()>) -> Self {
        Self {
            name: name.into(),
            handle,
            abort_on_drop: true,
        }
    }

    /// Wait for the task until `deadline`; abort it (and record its name) after that.
    async fn join(mut self, deadline: Instant, aborted: &mut Vec<String>) {
        match tokio::time::timeout_at(deadline, &mut self.handle).await {
            Ok(Ok(())) => {}
            Ok(Err(e)) => warn!(task = %self.name, error = %e, "live task ended abnormally"),
            Err(_) => {
                self.handle.abort();
                aborted.push(self.name.clone());
            }
        }
    }

    /// Abort and wait until the task is gone.
    async fn stop(mut self) {
        self.handle.abort();
        let _ = (&mut self.handle).await;
    }
}

impl Drop for Task {
    fn drop(&mut self) {
        if self.abort_on_drop {
            self.handle.abort();
        }
    }
}

/// Aborts the wrapped task when dropped, so a cancelled parent never leaks it.
struct AbortGuard<T>(JoinHandle<T>);

impl<T> Drop for AbortGuard<T> {
    fn drop(&mut self) {
        self.0.abort();
    }
}

/// Everything spawned by [`LiveExecution::start`]; dropping it stops all tasks.
struct Tasks {
    /// Stops everything immediately.
    root: CancellationToken,
    /// Stops pumps, resolver and scheduler.
    pump_token: CancellationToken,
    /// Asks feeders to drain one last time and end.
    flush: CancellationToken,
    /// Marks portfolio actor exits as requested.
    keeper_stop: CancellationToken,
    pumps: Vec<Task>,
    aux: Vec<Task>,
    feeders: Vec<Task>,
    keepers: Vec<Task>,
    writer: Option<Task>,
}

impl Tasks {
    fn new() -> Self {
        let root = CancellationToken::new();
        Self {
            pump_token: root.child_token(),
            flush: root.child_token(),
            keeper_stop: root.child_token(),
            root,
            pumps: Vec::new(),
            aux: Vec::new(),
            feeders: Vec::new(),
            keepers: Vec::new(),
            writer: None,
        }
    }

    /// Stop everything after a failed start. The caller has dropped every
    /// correlation store handle, so the writer ends by itself.
    async fn teardown(&mut self) {
        self.root.cancel();
        let all: Vec<Task> = std::mem::take(&mut self.pumps)
            .into_iter()
            .chain(std::mem::take(&mut self.aux))
            .chain(std::mem::take(&mut self.feeders))
            .chain(std::mem::take(&mut self.keepers))
            .collect();
        for t in all {
            t.stop().await;
        }
        if let Some(mut w) = self.writer.take() {
            if tokio::time::timeout(Duration::from_secs(5), &mut w.handle)
                .await
                .is_err()
            {
                w.stop().await;
            }
        }
    }
}

impl Drop for Tasks {
    fn drop(&mut self) {
        self.root.cancel();
    }
}

fn backoff_delay(policy: &SupervisionPolicy, failures: usize) -> Duration {
    let exp = failures.saturating_sub(1).min(16) as u32;
    policy
        .backoff_initial
        .saturating_mul(1u32 << exp)
        .min(policy.backoff_max)
}

/// Failures inside a sliding window.
struct WindowedFailures {
    window: Duration,
    at: VecDeque<Instant>,
}

impl WindowedFailures {
    fn new(window: Duration) -> Self {
        Self {
            window,
            at: VecDeque::new(),
        }
    }

    /// Record a failure now; returns the failures inside the window.
    fn record(&mut self) -> usize {
        let now = Instant::now();
        while self
            .at
            .front()
            .is_some_and(|t| now.duration_since(*t) > self.window)
        {
            self.at.pop_front();
        }
        self.at.push_back(now);
        self.at.len()
    }
}

/// Wait `delay`; false when `cancel` fired first.
async fn sleep_or_cancel(delay: Duration, cancel: &CancellationToken) -> bool {
    tokio::select! {
        biased;
        _ = cancel.cancelled() => false,
        _ = tokio::time::sleep(delay) => true,
    }
}

/// Halt trading globally until an operator resumes it.
/// Callers repeat it on every failure past their limit, so a resume while the
/// part is still broken is halted again.
fn halt_trading(
    risk: &SharedRiskEngine,
    clock: &LiveClock,
    account: &str,
    part: &str,
    detail: &str,
) {
    let reason = format!("live execution: {part} of account {account} failed repeatedly: {detail}");
    halt_until_operator(risk, reason, (clock)());
}

// ---------------------------------------------------------------------------
// Fill feeder.
// ---------------------------------------------------------------------------

/// Send every fill the account's portfolio log lacks, in id order, one at a time.
/// Returns the number applied. Stops at the first failure without skipping a fill.
async fn drain_fills(
    fills: &FillStore,
    account: &str,
    portfolio: &mpsc::Sender<PortfolioMsg>,
    cursor: &mut i64,
    cancel: &CancellationToken,
) -> Result<usize, String> {
    let mut applied = 0;
    loop {
        let page: Vec<(i64, FillReport)> = fills
            .missing_from_portfolio_log(account, account, *cursor, FEED_PAGE)
            .await
            .map_err(|e| format!("reading missing fills: {e}"))?;
        if page.is_empty() {
            return Ok(applied);
        }
        for (id, fill) in page {
            let (reply_to, rx) = oneshot::channel();
            let msg = PortfolioMsg::ProcessFill {
                fill: Box::new(fill),
                reply_to,
            };
            tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err("cancelled".to_string()),
                sent = portfolio.send(msg) => {
                    sent.map_err(|_| "portfolio mailbox closed".to_string())?;
                }
            }
            let reply = tokio::select! {
                biased;
                _ = cancel.cancelled() => return Err("cancelled".to_string()),
                r = tokio::time::timeout(FILL_REPLY_TIMEOUT, rx) => r,
            };
            match reply {
                Ok(Ok(Ok(_))) => {
                    *cursor = id;
                    applied += 1;
                }
                Ok(Ok(Err(PortfolioError::DuplicateFill(_)))) => *cursor = id,
                Ok(Ok(Err(e))) => return Err(format!("portfolio refused fill {id}: {e}")),
                Ok(Err(_)) => return Err(format!("portfolio dropped the reply for fill {id}")),
                Err(_) => return Err(format!("portfolio did not answer fill {id} in time")),
            }
        }
    }
}

struct FeederCtx {
    account: String,
    fills: FillStore,
    portfolio: mpsc::Sender<PortfolioMsg>,
    notify: Arc<Notify>,
    cursor: i64,
    feed_interval: Duration,
    policy: SupervisionPolicy,
    risk: SharedRiskEngine,
    clock: LiveClock,
    root: CancellationToken,
    flush: CancellationToken,
}

async fn feeder_task(mut ctx: FeederCtx) {
    let mut consecutive = 0usize;
    loop {
        let result = drain_fills(
            &ctx.fills,
            &ctx.account,
            &ctx.portfolio,
            &mut ctx.cursor,
            &ctx.root,
        )
        .await;
        let stopping = ctx.flush.is_cancelled() || ctx.root.is_cancelled();
        match result {
            Ok(n) => {
                if n > 0 {
                    debug!(account = %ctx.account, applied = n, "fills fed to portfolio");
                }
                consecutive = 0;
            }
            Err(reason) => {
                if ctx.root.is_cancelled() {
                    return;
                }
                consecutive += 1;
                warn!(account = %ctx.account, %reason, consecutive, "fill feed failed");
                if consecutive > ctx.policy.max_restarts as usize {
                    halt_trading(&ctx.risk, &ctx.clock, &ctx.account, "fill feeder", &reason);
                }
                if stopping {
                    warn!(account = %ctx.account, "final fill drain failed; the next start catches up");
                    return;
                }
                let delay = backoff_delay(&ctx.policy, consecutive);
                tokio::select! {
                    biased;
                    _ = ctx.root.cancelled() => return,
                    _ = ctx.flush.cancelled() => {}
                    _ = tokio::time::sleep(delay) => {}
                }
                continue;
            }
        }
        if stopping {
            return;
        }
        tokio::select! {
            biased;
            _ = ctx.root.cancelled() => return,
            _ = ctx.flush.cancelled() => {}
            _ = ctx.notify.notified() => {}
            _ = tokio::time::sleep(ctx.feed_interval) => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Portfolio keeper.
// ---------------------------------------------------------------------------

struct KeeperCtx {
    account: String,
    opening_cash: Money,
    db: Database,
    policy: SupervisionPolicy,
    risk: SharedRiskEngine,
    clock: LiveClock,
    losses: LossReporter,
    audit_ledger: Option<Arc<dyn AuditSink>>,
    root: CancellationToken,
    stop: CancellationToken,
}

async fn keeper_task(ctx: KeeperCtx, mailbox: Mailbox<PortfolioMsg>, first: PortfolioActor) {
    let mut failures = WindowedFailures::new(ctx.policy.window);
    let mut first = Some(first);
    loop {
        let actor = match first.take() {
            Some(a) => a,
            None => {
                let mut a = PortfolioActor::new(ctx.opening_cash, mailbox.attach())
                    .with_event_log(PortfolioEventStore::new(&ctx.db), ctx.account.clone())
                    .with_loss_reporter(ctx.losses.clone(), ctx.account.clone());
                if let Some(ref audit) = ctx.audit_ledger {
                    a = a.with_audit_ledger(Arc::clone(audit));
                }
                a
            }
        };
        let mut guard = AbortGuard(tokio::spawn(actor.run()));
        let outcome = tokio::select! {
            biased;
            _ = ctx.root.cancelled() => return,
            r = &mut guard.0 => r,
        };
        drop(guard);
        if matches!(outcome, Ok(ActorStatus::Stopped)) && ctx.stop.is_cancelled() {
            return;
        }
        mailbox.detach();
        if ctx.stop.is_cancelled() {
            return;
        }
        let detail = match &outcome {
            Ok(ActorStatus::Errored(e)) => e.clone(),
            Ok(status) => format!("exited with status {status:?}"),
            Err(e) => e.to_string(),
        };
        let count = failures.record();
        warn!(account = %ctx.account, %detail, count, "portfolio actor failed; restarting");
        if count > ctx.policy.max_restarts as usize {
            halt_trading(
                &ctx.risk,
                &ctx.clock,
                &ctx.account,
                "portfolio actor",
                &detail,
            );
        }
        let delay = backoff_delay(&ctx.policy, count);
        tokio::select! {
            biased;
            _ = ctx.root.cancelled() => return,
            _ = ctx.stop.cancelled() => return,
            _ = tokio::time::sleep(delay) => {}
        }
    }
}

// ---------------------------------------------------------------------------
// Event pump.
// ---------------------------------------------------------------------------

struct PumpCtx {
    account: String,
    factory: StreamFactory,
    executor: Arc<dyn BrokerExecutor>,
    store: Arc<dyn OrderCorrelationStore>,
    router: Arc<AccountRouter>,
    tx: mpsc::Sender<ExecutionMsg>,
    db: Database,
    clock: LiveClock,
    lookback: TimeDelta,
    max_orders: usize,
    policy: SupervisionPolicy,
    risk: SharedRiskEngine,
    open_timeout: Duration,
    cancel: CancellationToken,
}

impl PumpCtx {
    fn build_stream(
        &self,
        stream: Box<dyn ExecutionStream>,
        restored: &RestoredOms,
    ) -> ReconcilingStream<BoxedStream> {
        let mut s = ReconcilingStream::new(
            BoxedStream(stream),
            Arc::clone(&self.executor),
            Arc::clone(&self.store),
            self.account.clone(),
        );
        seed_stream(&mut s, restored.seeds_for(&self.account));
        s
    }

    /// Open a new stream and re-seed it from the database. Events of the old
    /// stream may still be queued at the execution actor; they must be applied
    /// and saved first, or the stale seeds would make their fills count twice.
    async fn reopen(&self) -> Result<ReconcilingStream<BoxedStream>, String> {
        let (reply_to, rx) = oneshot::channel();
        self.tx
            .send(ExecutionMsg::SyncFills { reply_to })
            .await
            .map_err(|_| "execution mailbox closed".to_string())?;
        match rx.await {
            Ok(0) => {}
            Ok(n) => return Err(format!("{n} fills are not saved yet")),
            Err(_) => return Err("execution actor restarted during re-seed".to_string()),
        }
        let stream = (self.factory)()
            .await
            .map_err(|e| format!("stream factory: {e}"))?;
        let since = (self.clock)() - self.lookback;
        let restored = restore_oms(&self.db, since, self.max_orders)
            .await
            .map_err(|e| format!("order restore: {e}"))?;
        Ok(self.build_stream(stream, &restored))
    }
}

async fn pump_task(
    ctx: PumpCtx,
    first: ReconcilingStream<BoxedStream>,
    mut starts: watch::Receiver<u64>,
) {
    tokio::select! {
        biased;
        _ = ctx.cancel.cancelled() => return,
        // Marks the first start as seen; only later ones are restarts.
        r = starts.wait_for(|n| *n > 0) => if r.is_err() { return },
    }
    // Failures since a stream last stayed up for a whole window. Not a sliding
    // count: attempts that each take long to fail must still add up.
    let mut failures = 0usize;
    let mut next = Some(first);
    loop {
        let opened = match next.take() {
            Some(stream) => Ok(stream),
            None => {
                // Before the sync, so a restart during it triggers another round.
                starts.borrow_and_update();
                tokio::select! {
                    biased;
                    _ = ctx.cancel.cancelled() => return,
                    r = tokio::time::timeout(ctx.open_timeout, ctx.reopen()) => {
                        r.unwrap_or_else(|_| Err("opening the stream timed out".to_string()))
                    }
                }
            }
        };
        let reason = match opened {
            Err(reason) => reason,
            Ok(stream) => {
                let started = Instant::now();
                let outcome = tokio::select! {
                    biased;
                    _ = ctx.cancel.cancelled() => return,
                    changed = starts.changed() => {
                        if changed.is_err() {
                            return;
                        }
                        info!(account = %ctx.account, "execution actor restarted; re-seeding the stream");
                        continue;
                    }
                    outcome = run_pump(&ctx, stream) => outcome,
                };
                let Err(reason) = outcome else { return };
                if started.elapsed() > ctx.policy.window {
                    failures = 0;
                }
                reason
            }
        };
        failures += 1;
        warn!(account = %ctx.account, %reason, failures, "execution stream failed; reopening");
        if failures > ctx.policy.max_restarts as usize {
            halt_trading(
                &ctx.risk,
                &ctx.clock,
                &ctx.account,
                "execution stream",
                &reason,
            );
        }
        if !sleep_or_cancel(backoff_delay(&ctx.policy, failures), &ctx.cancel).await {
            return;
        }
    }
}

/// Run one stream until it fails (`Err`) or the pump is asked to stop (`Ok`).
async fn run_pump(ctx: &PumpCtx, stream: ReconcilingStream<BoxedStream>) -> Result<(), String> {
    let account = ctx.account.clone();
    let router = Arc::clone(&ctx.router);
    let observe = move |event: &tantra_exec_core::BrokerExecutionEvent| {
        router.observe_event(&account, event);
    };
    pump_events(stream, &ctx.account, &ctx.tx, &ctx.cancel, &observe)
        .await
        .map_err(|e| e.to_string())
}

// ---------------------------------------------------------------------------
// Resolver and day-end scheduler.
// ---------------------------------------------------------------------------

async fn resolver_task(
    tx: mpsc::Sender<ExecutionMsg>,
    period: Duration,
    cancel: CancellationToken,
) {
    let period = period.max(Duration::from_millis(1));
    let mut ticker = tokio::time::interval_at(Instant::now() + period, period);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = ticker.tick() => {
                // A full mailbox means the actor is busy; the next tick asks again.
                let _ = tx.try_send(ExecutionMsg::ResolveUnknownOrders { reply_to: None });
            }
        }
    }
}

async fn scheduler_task(job: DayEndRolloverJob, clock: LiveClock, cancel: CancellationToken) {
    loop {
        let Some(next) = job.spec().schedule.next_execution((clock)()) else {
            error!("day-end schedule has no next execution; scheduler stopped");
            return;
        };
        loop {
            let now = (clock)();
            if now >= next {
                break;
            }
            let remaining = (next - now).to_std().unwrap_or(Duration::ZERO);
            if !sleep_or_cancel(remaining.min(SCHEDULER_SLICE), &cancel).await {
                return;
            }
        }
        let mut retries = 0;
        loop {
            match job.execute().await {
                Ok(()) => break,
                Err(e) if retries < DAY_END_RETRIES => {
                    retries += 1;
                    warn!(error = %e, retries, "day-end rollover failed; retrying");
                    if !sleep_or_cancel(DAY_END_RETRY_DELAY, &cancel).await {
                        return;
                    }
                }
                Err(e) => {
                    error!(error = %e, "day-end rollover failed after retries; next run is tomorrow");
                    break;
                }
            }
        }
    }
}

async fn correlation_writer_task(
    writer: tantra_runtime_persistence::CorrelationWriter,
    risk: SharedRiskEngine,
    clock: LiveClock,
) {
    match writer.run().await {
        Ok(()) => debug!("order-correlation writer finished"),
        Err(e) => halt_trading(
            &risk,
            &clock,
            "*",
            "order-correlation writer",
            &e.to_string(),
        ),
    }
}

// ---------------------------------------------------------------------------
// Holdings check (startup & periodic comparison).
// ---------------------------------------------------------------------------

fn signed_qty(side: PositionSide, qty: Decimal) -> Decimal {
    match side {
        PositionSide::Long => qty,
        PositionSide::Short => -qty,
    }
}

fn signed_broker_qty(side: tantra_exec_core::PositionSide, qty: Decimal) -> Decimal {
    match side {
        tantra_exec_core::PositionSide::Long => qty,
        tantra_exec_core::PositionSide::Short => -qty,
        tantra_exec_core::PositionSide::Flat => Decimal::ZERO,
    }
}

fn is_unimplemented_positions_err(err: &BrokerError) -> bool {
    matches!(err, BrokerError::InvalidRequest(msg) if msg.contains("is not implemented"))
}

fn aggregate_broker_positions(positions: &[BrokerPosition]) -> BTreeMap<InstrumentId, Decimal> {
    let mut map = BTreeMap::new();
    for pos in positions {
        *map.entry(pos.instrument.clone()).or_insert(Decimal::ZERO) +=
            signed_broker_qty(pos.side, pos.quantity.value());
    }
    map
}

fn aggregate_portfolio_positions(
    snapshot: &crate::actors::messages::PortfolioSnapshot,
) -> BTreeMap<InstrumentId, Decimal> {
    let mut map = BTreeMap::new();
    for pos in snapshot.positions.values().flatten() {
        *map.entry(pos.instrument.clone()).or_insert(Decimal::ZERO) +=
            signed_qty(pos.side, pos.quantity.value());
    }
    map
}

async fn fetch_portfolio_snapshot(
    account: &str,
    portfolio: &mpsc::Sender<PortfolioMsg>,
    timeout: Duration,
) -> Result<crate::actors::messages::PortfolioSnapshot, String> {
    let (reply_to, rx) = oneshot::channel();
    portfolio
        .send(PortfolioMsg::GetSnapshot { reply_to })
        .await
        .map_err(|_| format!("portfolio mailbox closed for account {account}"))?;
    match tokio::time::timeout(timeout, rx).await {
        Ok(Ok(Ok(snap))) => Ok(snap),
        Ok(Ok(Err(e))) => Err(format!("portfolio snapshot error for {account}: {e}")),
        Ok(Err(_)) => Err(format!("portfolio dropped snapshot reply for {account}")),
        Err(_) => Err(format!("portfolio snapshot timed out for {account}")),
    }
}

async fn check_startup_holdings(
    account: &str,
    executor: &dyn BrokerExecutor,
    portfolio: &mpsc::Sender<PortfolioMsg>,
    timeout: Duration,
    policy: ExistingHoldingsPolicy,
) -> Result<(), LiveStartError> {
    let positions = match tokio::time::timeout(timeout, executor.fetch_positions()).await {
        Ok(Ok(pos)) => pos,
        Ok(Err(ref err)) if is_unimplemented_positions_err(err) => {
            debug!(%account, "broker adapter does not implement fetch_positions; skipping startup holdings check");
            return Ok(());
        }
        Ok(Err(source)) => {
            if policy == ExistingHoldingsPolicy::Refuse {
                return Err(LiveStartError::Broker {
                    account: Some(account.to_string()),
                    source,
                });
            }
            warn!(%account, error = %source, "failed to fetch broker positions at startup; continuing per policy");
            return Ok(());
        }
        Err(_) => {
            let source = BrokerError::Transport("reading broker positions timed out".into());
            if policy == ExistingHoldingsPolicy::Refuse {
                return Err(LiveStartError::Broker {
                    account: Some(account.to_string()),
                    source,
                });
            }
            warn!(%account, error = %source, "timed out fetching broker positions at startup; continuing per policy");
            return Ok(());
        }
    };

    let snapshot = fetch_portfolio_snapshot(account, portfolio, timeout)
        .await
        .map_err(|reason| LiveStartError::Feed {
            account: account.to_string(),
            reason,
        })?;

    let broker_map = aggregate_broker_positions(&positions);
    let portfolio_map = aggregate_portfolio_positions(&snapshot);
    let all_instruments: BTreeSet<InstrumentId> = broker_map
        .keys()
        .chain(portfolio_map.keys())
        .cloned()
        .collect();

    for instrument in all_instruments {
        let broker_qty = broker_map
            .get(&instrument)
            .copied()
            .unwrap_or(Decimal::ZERO);
        let portfolio_qty = portfolio_map
            .get(&instrument)
            .copied()
            .unwrap_or(Decimal::ZERO);
        if broker_qty != Decimal::ZERO && broker_qty != portfolio_qty {
            if policy == ExistingHoldingsPolicy::Refuse {
                return Err(LiveStartError::UnexpectedBrokerHoldings {
                    account: account.to_string(),
                    symbol: instrument.to_string(),
                    broker_qty,
                    portfolio_qty,
                });
            }
            warn!(
                %account,
                symbol = %instrument,
                %broker_qty,
                %portfolio_qty,
                "unexpected broker holdings at startup; continuing per policy"
            );
        }
    }
    Ok(())
}

async fn check_account_holdings(
    account: &str,
    executor: &dyn BrokerExecutor,
    portfolio: &mpsc::Sender<PortfolioMsg>,
    timeout: Duration,
    metrics: Option<&MetricsCollector>,
    cancel: &CancellationToken,
) {
    let positions = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        res = tokio::time::timeout(timeout, executor.fetch_positions()) => match res {
            Ok(Ok(pos)) => pos,
            Ok(Err(ref err)) if is_unimplemented_positions_err(err) => return,
            Ok(Err(err)) => {
                warn!(%account, error = %err, "periodic holdings check: fetch_positions failed");
                return;
            }
            Err(_) => {
                warn!(%account, "periodic holdings check: fetch_positions timed out");
                return;
            }
        }
    };

    let snapshot = tokio::select! {
        biased;
        _ = cancel.cancelled() => return,
        res = fetch_portfolio_snapshot(account, portfolio, timeout) => match res {
            Ok(snap) => snap,
            Err(reason) => {
                warn!(%account, %reason, "periodic holdings check: portfolio snapshot failed");
                return;
            }
        }
    };

    let broker_map = aggregate_broker_positions(&positions);
    let portfolio_map = aggregate_portfolio_positions(&snapshot);
    let all_instruments: BTreeSet<InstrumentId> = broker_map
        .keys()
        .chain(portfolio_map.keys())
        .cloned()
        .collect();

    for instrument in all_instruments {
        let broker_qty = broker_map
            .get(&instrument)
            .copied()
            .unwrap_or(Decimal::ZERO);
        let portfolio_qty = portfolio_map
            .get(&instrument)
            .copied()
            .unwrap_or(Decimal::ZERO);
        if broker_qty != portfolio_qty {
            warn!(
                %account,
                symbol = %instrument,
                %broker_qty,
                %portfolio_qty,
                "periodic holdings comparison mismatch"
            );
            if let Some(m) = metrics {
                m.record_holdings_mismatch(account);
            }
        }
    }
}

async fn holdings_check_task(
    accounts: Vec<(String, Arc<dyn BrokerExecutor>, mpsc::Sender<PortfolioMsg>)>,
    interval: Duration,
    request_timeout: Duration,
    metrics: Option<Arc<MetricsCollector>>,
    cancel: CancellationToken,
) {
    let period = interval.max(Duration::from_millis(1));
    let mut ticker = tokio::time::interval_at(Instant::now() + period, period);
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
    loop {
        tokio::select! {
            biased;
            _ = cancel.cancelled() => return,
            _ = ticker.tick() => {
                for (account, executor, portfolio) in &accounts {
                    if cancel.is_cancelled() {
                        return;
                    }
                    check_account_holdings(
                        account,
                        executor.as_ref(),
                        portfolio,
                        request_timeout,
                        metrics.as_deref(),
                        &cancel,
                    )
                    .await;
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// LiveExecution.
// ---------------------------------------------------------------------------

/// A running live execution pipeline. Orders enter through [`Self::risk_sender`]
/// only, so every order passes the risk gate.
pub struct LiveExecution {
    supervisor: Supervisor,
    tasks: Tasks,
    portfolio_senders: BTreeMap<String, mpsc::Sender<PortfolioMsg>>,
    accounts: Vec<String>,
}

impl fmt::Debug for LiveExecution {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.debug_struct("LiveExecution")
            .field("accounts", &self.accounts)
            .finish_non_exhaustive()
    }
}

/// Spawns the supervision tree with the caller's strategy type already bound.
type SpawnSupervisor = Box<
    dyn FnOnce(SharedRiskEngine, Arc<dyn BrokerExecutor>, SupervisorConfig) -> Supervisor + Send,
>;

struct Started {
    supervisor: Supervisor,
    portfolio_senders: BTreeMap<String, mpsc::Sender<PortfolioMsg>>,
    accounts: Vec<String>,
}

impl LiveExecution {
    /// Start the live pipeline. On any failure nothing is left running.
    ///
    /// # Errors
    /// [`LiveStartError`] naming the first step that failed.
    pub fn start<S, F>(
        strategy_factory: F,
        risk: SharedRiskEngine,
        config: LiveExecutionConfig,
    ) -> BoxFuture<'static, Result<Self, LiveStartError>>
    where
        S: Strategy + 'static,
        F: FnMut() -> Option<S> + Send + 'static,
    {
        // Only this step knows the strategy type. The rest is not generic, which also lets the
        // compiler prove the start-up future `Send` for callers in other crates.
        let spawn: SpawnSupervisor = Box::new(move |risk, broker, config| {
            Supervisor::spawn(strategy_factory, risk, broker, config)
        });
        Box::pin(Self::start_with(spawn, risk, config))
    }

    async fn start_with(
        spawn: SpawnSupervisor,
        risk: SharedRiskEngine,
        config: LiveExecutionConfig,
    ) -> Result<Self, LiveStartError> {
        let mut tasks = Tasks::new();
        match Self::start_inner(&mut tasks, spawn, risk, config).await {
            Ok(started) => Ok(Self {
                supervisor: started.supervisor,
                tasks,
                portfolio_senders: started.portfolio_senders,
                accounts: started.accounts,
            }),
            Err(e) => {
                tasks.teardown().await;
                Err(e)
            }
        }
    }

    async fn start_inner(
        tasks: &mut Tasks,
        spawn: SpawnSupervisor,
        risk: SharedRiskEngine,
        config: LiveExecutionConfig,
    ) -> Result<Started, LiveStartError> {
        let LiveExecutionConfig {
            db,
            accounts,
            clock,
            channel_capacity,
            restart_strategy,
            policy,
            terminal_lookback,
            max_restored_orders,
            correlation_capacity,
            correlation_queue,
            resolve_interval,
            feed_interval,
            stream_open_timeout,
            metrics,
            audit_ledger,
            existing_holdings_policy,
            holdings_check_interval,
        } = config;

        // 1. Validate accounts, meter the executors, migrate.
        let invalid = |account: Option<String>, msg: String| LiveStartError::Broker {
            account,
            source: BrokerError::InvalidRequest(msg),
        };
        if accounts.is_empty() {
            return Err(invalid(None, "at least one account is required".into()));
        }
        let mut seen = BTreeSet::new();
        for a in &accounts {
            if a.account.is_empty() {
                return Err(invalid(None, "account name must not be empty".into()));
            }
            if !seen.insert(a.account.clone()) {
                return Err(invalid(
                    Some(a.account.clone()),
                    format!("duplicate account name: {}", a.account),
                ));
            }
        }
        let mut metered: Vec<Arc<dyn BrokerExecutor>> = Vec::with_capacity(accounts.len());
        for a in &accounts {
            let exec = match a.metering {
                Metering::AlreadyApplied => Arc::clone(&a.executor),
                Metering::Preset => {
                    let limited =
                        RateLimitedBroker::preset_for_account(Arc::clone(&a.executor), &a.account)
                            .map_err(|source| LiveStartError::Broker {
                                account: Some(a.account.clone()),
                                source,
                            })?;
                    Arc::new(limited) as Arc<dyn BrokerExecutor>
                }
            };
            metered.push(exec);
        }
        migrate(&db)
            .await
            .map_err(|e| LiveStartError::Migration(e.to_string()))?;

        // 2. Correlations and their writer.
        let (store, writer) = SqlxOrderCorrelationStore::load(
            &db,
            correlation_capacity,
            correlation_queue,
            Arc::clone(&clock),
        )
        .await
        .map_err(LiveStartError::Correlation)?;
        let store_dyn: Arc<dyn OrderCorrelationStore> = store;
        let mut writer_task = Task::new(
            "order_correlation_writer",
            tokio::spawn(correlation_writer_task(
                writer,
                risk.clone(),
                Arc::clone(&clock),
            )),
        );
        writer_task.abort_on_drop = false;
        tasks.writer = Some(writer_task);

        // 3. One restore: validates the order tables and seeds the first streams.
        let restored = restore_oms(&db, (clock)() - terminal_lookback, max_restored_orders)
            .await
            .map_err(LiveStartError::Restore)?;

        // 4. Router and rehydrate.
        let mut routed = Vec::with_capacity(accounts.len());
        let mut plans = Vec::with_capacity(accounts.len());
        for (a, executor) in accounts.into_iter().zip(metered) {
            routed.push(RoutedAccount {
                account: a.account.clone(),
                executor,
                route: a.route,
                product: a.product,
            });
            plans.push((a.account, a.stream, a.opening_cash));
        }
        let router = Arc::new(
            AccountRouter::new(
                routed,
                Arc::clone(&store_dyn),
                risk.clone(),
                Arc::clone(&clock),
            )
            .map_err(|source| LiveStartError::Broker {
                account: None,
                source,
            })?,
        );
        tokio::time::timeout(stream_open_timeout, router.rehydrate())
            .await
            .unwrap_or_else(|_| {
                Err(BrokerError::Transport(
                    "reading the order books timed out".into(),
                ))
            })
            .map_err(|source| LiveStartError::Broker {
                account: None,
                source,
            })?;

        // 5. Portfolio actors: rebuild, then keep them alive.
        let losses = LossReporter::new(risk.clone(), Arc::clone(&clock));
        let mut portfolio_senders = BTreeMap::new();
        for (name, _, cash) in &plans {
            let mailbox = Mailbox::<PortfolioMsg>::new(channel_capacity);
            let rx = mailbox.attach();
            let mut actor = PortfolioActor::new(*cash, rx)
                .with_event_log(PortfolioEventStore::new(&db), name.clone())
                .with_loss_reporter(losses.clone(), name.clone());
            if let Some(ref audit) = audit_ledger {
                actor = actor.with_audit_ledger(Arc::clone(audit));
            }
            actor
                .rebuild()
                .await
                .map_err(|source| LiveStartError::Portfolio {
                    account: name.clone(),
                    source,
                })?;
            portfolio_senders.insert(name.clone(), mailbox.sender());
            let ctx = KeeperCtx {
                account: name.clone(),
                opening_cash: *cash,
                db: db.clone(),
                policy: policy.clone(),
                risk: risk.clone(),
                clock: Arc::clone(&clock),
                losses: losses.clone(),
                audit_ledger: audit_ledger.clone(),
                root: tasks.root.clone(),
                stop: tasks.keeper_stop.clone(),
            };
            tasks.keepers.push(Task::new(
                format!("portfolio_keeper:{name}"),
                tokio::spawn(keeper_task(ctx, mailbox, actor)),
            ));
        }

        // 6. Catch up: apply every fill the portfolio logs lack.
        let fills = FillStore::new(&db);
        let mut cursors: BTreeMap<String, i64> = BTreeMap::new();
        for (name, _, _) in &plans {
            let mut cursor = 0i64;
            if let Some(tx) = portfolio_senders.get(name) {
                drain_fills(&fills, name, tx, &mut cursor, &tasks.root)
                    .await
                    .map_err(|reason| LiveStartError::Feed {
                        account: name.clone(),
                        reason,
                    })?;
            }
            cursors.insert(name.clone(), cursor);
        }

        // 6b. Verify existing broker holdings against restored portfolios.
        for (name, _, _) in &plans {
            let executor = router
                .executor(name)
                .ok_or_else(|| LiveStartError::Broker {
                    account: Some(name.clone()),
                    source: BrokerError::InvalidRequest("account missing from router".into()),
                })?;
            let portfolio = portfolio_senders
                .get(name)
                .ok_or_else(|| LiveStartError::Feed {
                    account: name.clone(),
                    reason: "internal: portfolio sender missing".into(),
                })?;
            check_startup_holdings(
                name,
                executor.as_ref(),
                portfolio,
                stream_open_timeout,
                existing_holdings_policy,
            )
            .await?;
        }

        // 7. Open every account's stream.
        let mut opened = Vec::with_capacity(plans.len());
        // Futures first: a borrow of the factories held across an await is not provably `Send`.
        let opening: Vec<_> = plans
            .iter()
            .map(|(name, factory, _)| (name.clone(), factory()))
            .collect();
        for (name, stream) in opening {
            let stream = tokio::time::timeout(stream_open_timeout, stream)
                .await
                .unwrap_or_else(|_| {
                    Err(BrokerError::Transport(
                        "opening the stream timed out".into(),
                    ))
                })
                .map_err(|source| LiveStartError::Broker {
                    account: Some(name.clone()),
                    source,
                })?;
            opened.push(stream);
        }

        // 8. Supervisor.
        let notifiers: HashMap<String, Arc<Notify>> = plans
            .iter()
            .map(|(name, _, _)| (name.clone(), Arc::new(Notify::new())))
            .collect();
        let starts = Arc::new(watch::Sender::new(0u64));
        let metrics_for_holdings = metrics.clone();
        let mut sup_cfg = SupervisorConfig::new(channel_capacity, restart_strategy);
        sup_cfg.policy = policy.clone();
        sup_cfg.metrics = metrics;
        sup_cfg.audit_ledger = audit_ledger;
        sup_cfg.execution_restore = Some(ExecutionRestore {
            db: db.clone(),
            terminal_lookback,
            max_orders: max_restored_orders,
            archive_scope: ARCHIVE_SCOPE.to_string(),
            fill_notifiers: notifiers.clone(),
            starts: Arc::clone(&starts),
            clock: Arc::clone(&clock),
        });
        sup_cfg.exit_check = Some(router.clone());
        let broker: Arc<dyn BrokerExecutor> = router.clone();
        let supervisor = spawn(risk.clone(), broker, sup_cfg);
        let exec_tx = supervisor.execution_sender().clone();

        // 9. Feeders, pumps, resolver, scheduler.
        let job = DayEndRolloverJob::new(
            portfolio_senders.clone(),
            exec_tx.clone(),
            Arc::clone(&clock),
        )
        .map_err(LiveStartError::Schedule)?;

        let mut names = Vec::with_capacity(plans.len());
        for ((name, factory, _), stream) in plans.into_iter().zip(opened) {
            let executor = router
                .executor(&name)
                .ok_or_else(|| LiveStartError::Broker {
                    account: Some(name.clone()),
                    source: BrokerError::InvalidRequest("account missing from router".into()),
                })?;
            let (Some(portfolio), Some(notify)) =
                (portfolio_senders.get(&name), notifiers.get(&name))
            else {
                return Err(LiveStartError::Feed {
                    account: name,
                    reason: "internal: account wiring missing".into(),
                });
            };
            let feeder = FeederCtx {
                account: name.clone(),
                fills: fills.clone(),
                portfolio: portfolio.clone(),
                notify: Arc::clone(notify),
                cursor: cursors.get(&name).copied().unwrap_or(0),
                feed_interval,
                policy: policy.clone(),
                risk: risk.clone(),
                clock: Arc::clone(&clock),
                root: tasks.root.clone(),
                flush: tasks.flush.clone(),
            };
            tasks.feeders.push(Task::new(
                format!("fill_feeder:{name}"),
                tokio::spawn(feeder_task(feeder)),
            ));
            let pump = PumpCtx {
                account: name.clone(),
                factory,
                executor,
                store: Arc::clone(&store_dyn),
                router: Arc::clone(&router),
                tx: exec_tx.clone(),
                db: db.clone(),
                clock: Arc::clone(&clock),
                open_timeout: stream_open_timeout,
                lookback: terminal_lookback,
                max_orders: max_restored_orders,
                policy: policy.clone(),
                risk: risk.clone(),
                cancel: tasks.pump_token.clone(),
            };
            let first = pump.build_stream(stream, &restored);
            tasks.pumps.push(Task::new(
                format!("event_pump:{name}"),
                tokio::spawn(pump_task(pump, first, starts.subscribe())),
            ));
            names.push(name);
        }
        tasks.aux.push(Task::new(
            "unknown_order_resolver",
            tokio::spawn(resolver_task(
                exec_tx,
                resolve_interval,
                tasks.pump_token.clone(),
            )),
        ));
        tasks.aux.push(Task::new(
            "day_end_scheduler",
            tokio::spawn(scheduler_task(
                job,
                Arc::clone(&clock),
                tasks.pump_token.clone(),
            )),
        ));
        if let Some(interval) = holdings_check_interval {
            let mut check_accounts = Vec::with_capacity(names.len());
            for name in &names {
                if let (Some(executor), Some(portfolio)) =
                    (router.executor(name), portfolio_senders.get(name))
                {
                    check_accounts.push((name.clone(), executor, portfolio.clone()));
                }
            }
            tasks.aux.push(Task::new(
                "holdings_comparison",
                tokio::spawn(holdings_check_task(
                    check_accounts,
                    interval,
                    stream_open_timeout,
                    metrics_for_holdings,
                    tasks.pump_token.clone(),
                )),
            ));
        }
        info!(accounts = ?names, "live execution started");
        Ok(Started {
            supervisor,
            portfolio_senders,
            accounts: names,
        })
    }

    /// Borrow the underlying actor [`Supervisor`].
    pub fn supervisor(&self) -> &Supervisor {
        &self.supervisor
    }

    /// Sender of the execution actor.
    pub fn execution_sender(&self) -> &mpsc::Sender<ExecutionMsg> {
        self.supervisor.execution_sender()
    }

    /// Sender of the risk actor: the only way to submit orders (they pass the risk gate).
    pub fn risk_sender(&self) -> &mpsc::Sender<RiskMsg> {
        self.supervisor.risk_sender()
    }

    /// Sender of the market-data actor.
    pub fn market_data_sender(&self) -> &mpsc::Sender<MarketDataMsg> {
        self.supervisor.market_data_sender()
    }

    /// Stable sender of the account's portfolio actor.
    pub fn portfolio_sender(&self, account: &str) -> Option<mpsc::Sender<PortfolioMsg>> {
        self.portfolio_senders.get(account).cloned()
    }

    /// Names of the live accounts.
    pub fn accounts(&self) -> &[String] {
        &self.accounts
    }

    /// Cancel an order by broker order id. Allowed while trading is halted.
    ///
    /// # Errors
    /// The broker's refusal, or [`BrokerError::Transport`] when the execution
    /// actor did not answer (the cancel may or may not have been sent).
    pub async fn cancel_order(
        &self,
        order_id: impl Into<String>,
        algo_id: impl Into<String>,
    ) -> Result<(), BrokerError> {
        let (reply_to, rx) = oneshot::channel();
        self.supervisor
            .execution_sender()
            .send(ExecutionMsg::CancelOrder {
                order_id: order_id.into(),
                algo_id: algo_id.into(),
                reply_to,
            })
            .await
            .map_err(|_| BrokerError::Transport("execution actor stopped".into()))?;
        rx.await
            .map_err(|_| BrokerError::Transport("execution actor dropped the cancel".into()))?
    }

    /// How often the named supervised actor was restarted.
    pub fn restart_count(&self, actor_name: &str) -> usize {
        self.supervisor.restart_count(actor_name)
    }

    /// Whether the supervisor gave up on the named actor (trading stays halted).
    pub fn is_failed(&self, actor_name: &str) -> bool {
        self.supervisor.is_failed(actor_name)
    }

    /// Kill a supervised actor; it restarts per policy (failure drills).
    ///
    /// # Errors
    /// [`SupervisorError`] for an unknown actor or a stopped supervisor.
    pub async fn kill_actor(&self, actor_name: &str) -> Result<(), SupervisorError> {
        self.supervisor.kill_actor(actor_name).await
    }

    /// Stop the pipeline within `timeout`: pumps, resolver and scheduler first,
    /// then the actors, a last fill drain per account, the feeders, the portfolio
    /// actors and finally the correlation writer (so queued writes reach the
    /// database). Tasks still running at the deadline are aborted and named.
    ///
    /// # Errors
    /// [`LiveShutdownError`] when the supervisor failed or the deadline passed.
    pub async fn shutdown(self, timeout: Duration) -> Result<(), LiveShutdownError> {
        let Self {
            supervisor,
            mut tasks,
            portfolio_senders,
            ..
        } = self;
        let deadline = Instant::now() + timeout;
        let mut aborted: Vec<String> = Vec::new();

        tasks.pump_token.cancel();
        let front: Vec<Task> = std::mem::take(&mut tasks.pumps)
            .into_iter()
            .chain(std::mem::take(&mut tasks.aux))
            .collect();
        for t in front {
            t.join(deadline, &mut aborted).await;
        }

        let remaining = deadline.saturating_duration_since(Instant::now());
        let supervisor_result = supervisor.shutdown_gracefully(remaining).await;

        tasks.flush.cancel();
        for t in std::mem::take(&mut tasks.feeders) {
            t.join(deadline, &mut aborted).await;
        }

        tasks.keeper_stop.cancel();
        for (account, tx) in &portfolio_senders {
            if tokio::time::timeout_at(deadline, tx.send(PortfolioMsg::Shutdown))
                .await
                .is_err()
            {
                warn!(%account, "portfolio shutdown message not delivered before the deadline");
            }
        }
        for t in std::mem::take(&mut tasks.keepers) {
            t.join(deadline, &mut aborted).await;
        }
        drop(portfolio_senders);

        if let Some(w) = tasks.writer.take() {
            w.join(deadline, &mut aborted).await;
        }
        tasks.root.cancel();

        let mut supervisor_error = None;
        match supervisor_result {
            Ok(()) => {}
            Err(ShutdownError::TimedOut { aborted: names }) => {
                aborted.extend(names.into_iter().map(|n| format!("supervisor:{n}")));
            }
            Err(e) => supervisor_error = Some(e),
        }
        if !aborted.is_empty() {
            return Err(LiveShutdownError::TimedOut { aborted });
        }
        match supervisor_error {
            Some(e) => Err(LiveShutdownError::Supervisor(e)),
            None => Ok(()),
        }
    }
}
