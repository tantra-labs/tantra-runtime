//! Actor supervision tree and lifecycle manager for the Tantra platform.
//!
//! # Design (gap 0029)
//!
//! Peers never hold an actor's own channel. Each actor sits behind a
//! [`Mailbox`]: a stable, bounded *front* `Sender` (cloned into peers) feeding a
//! relay task that forwards into the *current* actor's private channel. When an
//! actor dies the relay parks, messages keep queueing (bounded) in the front
//! channel, and a restarted actor gets a fresh receiver while every peer sender
//! stays valid. Only messages already inside the dead actor's private channel
//! are lost; their `reply_to` oneshots drop, so callers fail closed.
//!
//! A monitor task owns the actor handles in a `JoinSet`, restarts failures with
//! exponential backoff and a maximum restart intensity, applies
//! [`RestartStrategy`] (`AllForOne` restarts siblings), and halts trading
//! globally the moment the risk or execution actor crashes (resumed only after
//! both are alive again; given up for good when the intensity is exceeded).

use std::collections::{HashMap, HashSet, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU8, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use tokio::sync::{broadcast, mpsc, oneshot, watch};
use tokio::task::{AbortHandle, JoinError, JoinHandle, JoinSet};
use tokio::time::Instant;
use tracing::{error, info, warn};

use tantra_core::Tick;
use tantra_core::uuid::Uuid;
use tantra_exec_core::BrokerExecutor;
use tantra_exec_core::audit::AuditSink;
use tantra_risk::SharedRiskEngine;
use tantra_runtime_persistence::{Database, DayEndArchiveStore, restore_oms};

use crate::actors::account_router::LiveClock;
use crate::actors::execution::ExecutionActor;
use crate::actors::exit_check::ExitCheck;
use crate::actors::halt::SUPERVISOR_HALT_PREFIX;
use crate::actors::market_data::MarketDataActor;
use crate::actors::messages::{
    ActorStatus, ExecutionMsg, MarketDataMsg, PositionSizingMsg, RiskMsg, StrategyMsg,
};
use crate::actors::metrics::MetricsCollector;
use crate::actors::risk::{PendingExit, RiskActor};
use crate::actors::sizing::PositionSizingActor;
use crate::actors::strategy::{Strategy, StrategyActor};

/// Restart strategy for actor supervision.
///
/// - `OneForOne`: Restart only the failed actor.
/// - `AllForOne`: Restart all actors when one fails (typical for cascading failures).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum RestartStrategy {
    OneForOne,
    AllForOne,
}

/// Restart intensity and backoff limits.
#[derive(Debug, Clone)]
pub struct SupervisionPolicy {
    /// Failures of one actor tolerated inside `window`; one more gives up.
    pub max_restarts: u32,
    /// Sliding window over which failures are counted.
    pub window: Duration,
    /// Delay before the first restart; doubles per failure in the window.
    pub backoff_initial: Duration,
    /// Upper bound of the restart delay.
    pub backoff_max: Duration,
}

impl Default for SupervisionPolicy {
    fn default() -> Self {
        Self {
            max_restarts: 5,
            window: Duration::from_secs(60),
            backoff_initial: Duration::from_millis(100),
            backoff_max: Duration::from_secs(5),
        }
    }
}

/// Supervised actors, in slot order.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ActorKind {
    MarketData,
    Strategy,
    Sizing,
    Risk,
    Execution,
}

impl ActorKind {
    const ALL: [ActorKind; 5] = [
        ActorKind::MarketData,
        ActorKind::Strategy,
        ActorKind::Sizing,
        ActorKind::Risk,
        ActorKind::Execution,
    ];

    fn name(self) -> &'static str {
        match self {
            ActorKind::MarketData => "market_data",
            ActorKind::Strategy => "strategy",
            ActorKind::Sizing => "position_sizing",
            ActorKind::Risk => "risk",
            ActorKind::Execution => "execution",
        }
    }

    fn from_name(name: &str) -> Option<Self> {
        Self::ALL.into_iter().find(|k| k.name() == name)
    }

    fn index(self) -> usize {
        self as usize
    }

    /// Crash of this actor halts trading (fail closed).
    fn halts_on_crash(self) -> bool {
        matches!(self, ActorKind::Risk | ActorKind::Execution)
    }
}

/// Typed supervisor control error.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum SupervisorError {
    /// The monitor task is no longer running.
    #[error("supervisor monitor is not running")]
    MonitorStopped,
    /// No supervised actor has this name.
    #[error("unknown or absent actor: {0}")]
    UnknownActor(String),
}

/// Typed graceful-shutdown failure.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum ShutdownError {
    /// Actors still running at the deadline were aborted.
    #[error("shutdown timed out; aborted actors: {aborted:?}")]
    TimedOut {
        /// Names of the actors that had to be aborted.
        aborted: Vec<String>,
    },
    /// The monitor task is no longer running.
    #[error("supervisor monitor is not running")]
    MonitorStopped,
}

// ---------------------------------------------------------------------------
// Mailbox: stable front sender + relay into the current actor's channel.
// ---------------------------------------------------------------------------

pub(crate) struct Mailbox<M: Send + 'static> {
    front: mpsc::Sender<M>,
    target: watch::Sender<Option<mpsc::Sender<M>>>,
    relay: JoinHandle<()>,
    capacity: usize,
}

impl<M: Send + 'static> Mailbox<M> {
    pub(crate) fn new(capacity: usize) -> Self {
        let capacity = capacity.max(1);
        let (front, front_rx) = mpsc::channel(capacity);
        let (target, target_rx) = watch::channel(None);
        let relay = tokio::spawn(relay_loop(front_rx, target_rx));
        Self {
            front,
            target,
            relay,
            capacity,
        }
    }

    pub(crate) fn sender(&self) -> mpsc::Sender<M> {
        self.front.clone()
    }

    /// Fresh private channel for a (re)started actor; the relay retargets to it.
    pub(crate) fn attach(&self) -> mpsc::Receiver<M> {
        let (tx, rx) = mpsc::channel(self.capacity);
        self.target.send_replace(Some(tx));
        rx
    }

    /// Park the relay: new messages queue in the front channel.
    pub(crate) fn detach(&self) {
        self.target.send_replace(None);
    }
}

impl<M: Send + 'static> Drop for Mailbox<M> {
    fn drop(&mut self) {
        self.relay.abort();
    }
}

async fn relay_loop<M: Send + 'static>(
    mut rx: mpsc::Receiver<M>,
    mut target: watch::Receiver<Option<mpsc::Sender<M>>>,
) {
    while let Some(mut msg) = rx.recv().await {
        loop {
            let current = target.borrow_and_update().clone();
            match current {
                Some(tx) => match tx.send(msg).await {
                    Ok(()) => break,
                    // Target actor died: keep the message for its successor.
                    Err(e) => {
                        msg = e.0;
                        if target.changed().await.is_err() {
                            return;
                        }
                    }
                },
                None => {
                    if target.changed().await.is_err() {
                        return;
                    }
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Type-erased slots.
// ---------------------------------------------------------------------------

type Spawner<M> = Box<dyn FnMut(mpsc::Receiver<M>) -> Option<Spawned> + Send>;

/// A spawned actor task.
struct Spawned {
    handle: JoinHandle<ActorStatus>,
    /// Fires once the actor can serve; `None` when it can from the start. Until then the actor
    /// does not count as recovered, so a halt raised for it stays.
    ready: Option<oneshot::Receiver<()>>,
}

impl From<JoinHandle<ActorStatus>> for Spawned {
    fn from(handle: JoinHandle<ActorStatus>) -> Self {
        Self {
            handle,
            ready: None,
        }
    }
}

trait ActorSlot: Send {
    fn kind(&self) -> ActorKind;
    /// Attach a fresh mailbox receiver and spawn the actor; `None` if it cannot be rebuilt.
    fn spawn(&mut self) -> Option<Spawned>;
    fn detach(&self);
    /// Future delivering the shutdown message through the stable front sender.
    fn shutdown_future(&self) -> futures::future::BoxFuture<'static, ()>;
}

struct Slot<M: Send + 'static> {
    kind: ActorKind,
    mailbox: Mailbox<M>,
    spawner: Spawner<M>,
    shutdown_msg: fn() -> M,
}

impl<M: Send + 'static> ActorSlot for Slot<M> {
    fn kind(&self) -> ActorKind {
        self.kind
    }

    fn spawn(&mut self) -> Option<Spawned> {
        let rx = self.mailbox.attach();
        let handle = (self.spawner)(rx);
        if handle.is_none() {
            self.mailbox.detach();
        }
        handle
    }

    fn detach(&self) {
        self.mailbox.detach();
    }

    fn shutdown_future(&self) -> futures::future::BoxFuture<'static, ()> {
        let tx = self.mailbox.front.clone();
        let msg = (self.shutdown_msg)();
        Box::pin(async move {
            let _ = tx.send(msg).await;
        })
    }
}

// ---------------------------------------------------------------------------
// Monitor.
// ---------------------------------------------------------------------------

enum Command {
    Kill {
        kind: ActorKind,
        reply: oneshot::Sender<bool>,
    },
    Shutdown {
        timeout: Duration,
        reply: oneshot::Sender<Result<(), ShutdownError>>,
    },
}

enum Event {
    Exited {
        idx: usize,
        generation: u64,
        result: Result<ActorStatus, JoinError>,
    },
    RestartDue {
        idx: usize,
    },
    Ready {
        idx: usize,
        generation: u64,
    },
    /// The actor ended before it was ready; its `Exited` event tells the rest.
    NeverReady,
}

struct SlotState {
    generation: u64,
    abort: Option<AbortHandle>,
    alive: bool,
    /// Alive and able to serve.
    ready: bool,
    restart_pending: bool,
    failed: bool,
    failures: VecDeque<Instant>,
}

struct Shared {
    restarts: [AtomicUsize; 5],
    failed: [AtomicBool; 5],
    present: [AtomicBool; 5],
    alive: [AtomicBool; 5],
    ready: [AtomicBool; 5],
    strategy: AtomicU8,
}

/// Health snapshot of a single supervised actor (gap 0074).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ActorHealth {
    /// Canonical actor name (`market_data`, `strategy`, `position_sizing`, `risk`, `execution`).
    pub name: &'static str,
    /// Whether the actor is currently alive.
    pub alive: bool,
    /// Whether the actor has reported ready.
    pub ready: bool,
    /// Whether the supervisor gave up restarting this actor.
    pub failed: bool,
    /// Number of restarts since spawn.
    pub restarts: usize,
}

/// Per-actor health snapshot for a [`Supervisor`] (gap 0074).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SupervisorHealth {
    /// Health of each configured actor in the supervision tree.
    pub actors: Vec<ActorHealth>,
}

impl SupervisorHealth {
    /// Returns `true` when every configured actor is alive, ready, and not failed.
    pub fn is_healthy(&self) -> bool {
        self.actors.iter().all(|a| a.alive && a.ready && !a.failed)
    }
}

fn encode_strategy(s: &RestartStrategy) -> u8 {
    match s {
        RestartStrategy::OneForOne => 0,
        RestartStrategy::AllForOne => 1,
    }
}

struct Monitor {
    slots: Vec<Box<dyn ActorSlot>>,
    state: Vec<SlotState>,
    join: JoinSet<Event>,
    policy: SupervisionPolicy,
    shared: Arc<Shared>,
    risk: SharedRiskEngine,
    halted_by_us: bool,
    /// `halted_at` of the halt this supervisor imposed; identifies it later.
    our_halt_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl Monitor {
    fn new(
        slots: Vec<Box<dyn ActorSlot>>,
        policy: SupervisionPolicy,
        shared: Arc<Shared>,
        risk: SharedRiskEngine,
    ) -> Self {
        for slot in &slots {
            shared.present[slot.kind().index()].store(true, Ordering::Relaxed);
        }
        let state = slots
            .iter()
            .map(|_| SlotState {
                generation: 0,
                abort: None,
                alive: false,
                ready: false,
                restart_pending: false,
                failed: false,
                failures: VecDeque::new(),
            })
            .collect();
        Self {
            slots,
            state,
            join: JoinSet::new(),
            policy,
            shared,
            risk,
            halted_by_us: false,
            our_halt_at: None,
        }
    }

    fn track(&mut self, idx: usize, spawned: Spawned) {
        let Spawned { handle, ready } = spawned;
        let st = &mut self.state[idx];
        st.generation += 1;
        st.abort = Some(handle.abort_handle());
        st.alive = true;
        st.ready = ready.is_none();
        let kind_idx = self.slots[idx].kind().index();
        self.shared.alive[kind_idx].store(true, Ordering::Relaxed);
        self.shared.ready[kind_idx].store(st.ready, Ordering::Relaxed);
        let generation = st.generation;
        if let Some(ready) = ready {
            self.join.spawn(async move {
                match ready.await {
                    Ok(()) => Event::Ready { idx, generation },
                    Err(_) => Event::NeverReady,
                }
            });
        }
        self.join.spawn(async move {
            Event::Exited {
                idx,
                generation,
                result: handle.await,
            }
        });
    }

    fn start_all(&mut self) {
        for idx in 0..self.slots.len() {
            match self.slots[idx].spawn() {
                Some(h) => self.track(idx, h),
                None => self.give_up(idx, "initial spawn refused"),
            }
        }
    }

    async fn run(mut self, mut cmd_rx: mpsc::Receiver<Command>) {
        self.start_all();
        loop {
            tokio::select! {
                cmd = cmd_rx.recv() => match cmd {
                    None => {
                        self.abort_all();
                        return;
                    }
                    Some(Command::Kill { kind, reply }) => {
                        let idx = self.slots.iter().position(|s| s.kind() == kind);
                        let hit = idx.and_then(|i| self.state[i].abort.as_ref()).map(|a| a.abort()).is_some();
                        let _ = reply.send(hit);
                    }
                    Some(Command::Shutdown { timeout, reply }) => {
                        let result = self.shutdown(timeout).await;
                        let _ = reply.send(result);
                        return;
                    }
                },
                Some(ev) = self.join.join_next(), if !self.join.is_empty() => {
                    match ev {
                        Ok(ev) => self.on_event(ev),
                        Err(e) => self.on_join_error(&e),
                    }
                }
            }
        }
    }

    /// A supervisor-owned helper task (exit watcher or restart timer) died.
    /// Its event is lost, so a restart it would have delivered must not stay
    /// marked pending forever.
    fn on_join_error(&mut self, e: &JoinError) {
        if e.is_cancelled() {
            return; // abort_all / shutdown
        }
        error!(error = %e, "supervisor helper task panicked; releasing pending restarts");
        for idx in 0..self.state.len() {
            if self.state[idx].restart_pending && !self.state[idx].failed {
                self.state[idx].restart_pending = false;
                self.schedule_restart(idx, 1);
            }
        }
    }

    fn abort_all(&mut self) {
        for (idx, st) in self.state.iter_mut().enumerate() {
            if let Some(a) = st.abort.take() {
                a.abort();
            }
            st.alive = false;
            st.ready = false;
            let kind_idx = self.slots[idx].kind().index();
            self.shared.alive[kind_idx].store(false, Ordering::Relaxed);
            self.shared.ready[kind_idx].store(false, Ordering::Relaxed);
        }
        self.join.abort_all();
    }

    fn on_event(&mut self, ev: Event) {
        match ev {
            Event::Exited {
                idx,
                generation,
                result,
            } => {
                if self.state[idx].generation != generation {
                    return; // stale: aborted by AllForOne / replaced
                }
                self.state[idx].alive = false;
                self.state[idx].ready = false;
                let kind_idx = self.slots[idx].kind().index();
                self.shared.alive[kind_idx].store(false, Ordering::Relaxed);
                self.shared.ready[kind_idx].store(false, Ordering::Relaxed);
                let name = self.slots[idx].kind().name();
                match result {
                    Ok(
                        status @ (ActorStatus::Stopped
                        | ActorStatus::Draining
                        | ActorStatus::Running),
                    ) => {
                        if self.slots[idx].kind().halts_on_crash() {
                            // Supervisor-initiated shutdown marks every slot `failed`
                            // first, so reaching here means an unrequested stop of a
                            // trading-critical actor: orders would queue silently.
                            error!(actor = name, ?status, "critical actor exited unexpectedly");
                            self.on_failure(idx);
                        } else {
                            info!(actor = name, "actor exited cleanly; not restarting");
                        }
                    }
                    Ok(status) => {
                        error!(actor = name, ?status, "actor failed");
                        self.on_failure(idx);
                    }
                    Err(e) => {
                        error!(actor = name, error = %e, "actor panicked or was aborted");
                        self.on_failure(idx);
                    }
                }
            }
            Event::Ready { idx, generation } => {
                let st = &mut self.state[idx];
                if st.generation == generation && st.alive {
                    st.ready = true;
                    let kind_idx = self.slots[idx].kind().index();
                    self.shared.ready[kind_idx].store(true, Ordering::Relaxed);
                    self.maybe_resume();
                }
            }
            Event::NeverReady => {}
            Event::RestartDue { idx } => {
                self.state[idx].restart_pending = false;
                if self.state[idx].alive || self.state[idx].failed {
                    return;
                }
                match self.slots[idx].spawn() {
                    Some(h) => {
                        let kind = self.slots[idx].kind();
                        self.shared.restarts[kind.index()].fetch_add(1, Ordering::Relaxed);
                        info!(actor = kind.name(), "actor restarted");
                        self.track(idx, h);
                        self.maybe_resume();
                    }
                    None => self.give_up(idx, "actor cannot be rebuilt"),
                }
            }
        }
    }

    fn on_failure(&mut self, idx: usize) {
        let kind = self.slots[idx].kind();
        if kind.halts_on_crash() {
            self.halt(kind);
        }
        let now = Instant::now();
        let window = self.policy.window;
        let st = &mut self.state[idx];
        while st
            .failures
            .front()
            .is_some_and(|t| now.duration_since(*t) > window)
        {
            st.failures.pop_front();
        }
        st.failures.push_back(now);
        let failures = st.failures.len();
        if failures > self.policy.max_restarts as usize {
            self.give_up(idx, "restart intensity exceeded");
            return;
        }

        let strategy = if self.shared.strategy.load(Ordering::Relaxed) == 1 {
            RestartStrategy::AllForOne
        } else {
            RestartStrategy::OneForOne
        };
        if strategy == RestartStrategy::AllForOne {
            for other in 0..self.slots.len() {
                if other == idx {
                    continue;
                }
                let st = &mut self.state[other];
                if st.failed {
                    continue;
                }
                if let Some(a) = st.abort.take() {
                    a.abort();
                }
                st.generation += 1; // its abort event is now stale
                st.alive = false;
                st.ready = false;
                let other_idx = self.slots[other].kind().index();
                self.shared.alive[other_idx].store(false, Ordering::Relaxed);
                self.shared.ready[other_idx].store(false, Ordering::Relaxed);
                self.slots[other].detach();
                self.schedule_restart(other, failures);
            }
        }
        self.slots[idx].detach();
        self.schedule_restart(idx, failures);
    }

    fn schedule_restart(&mut self, idx: usize, failures: usize) {
        if self.state[idx].restart_pending || self.state[idx].failed {
            return;
        }
        self.state[idx].restart_pending = true;
        let exp = failures.saturating_sub(1).min(16) as u32;
        let delay = self
            .policy
            .backoff_initial
            .saturating_mul(1u32 << exp)
            .min(self.policy.backoff_max);
        self.join.spawn(async move {
            tokio::time::sleep(delay).await;
            Event::RestartDue { idx }
        });
    }

    fn give_up(&mut self, idx: usize, why: &str) {
        let kind = self.slots[idx].kind();
        error!(actor = kind.name(), why, "supervisor giving up on actor");
        self.state[idx].failed = true;
        self.shared.failed[kind.index()].store(true, Ordering::Relaxed);
        self.slots[idx].detach();
        // A permanently dead stage means the pipeline is broken: stay halted.
        self.halt(kind);
    }

    fn halt(&mut self, kind: ActorKind) {
        let reason = format!("{SUPERVISOR_HALT_PREFIX}{} actor failed", kind.name());
        let now = chrono::Utc::now();
        let ours = self.risk.with(|e| {
            let halted = matches!(e.global_state(), tantra_risk::GlobalState::Halted { .. });
            if !halted {
                e.halt_global(reason, now);
            }
            !halted
        });
        if ours {
            self.halted_by_us = true;
            self.our_halt_at = Some(now);
        }
    }

    /// Clear a supervisor-owned halt once risk and execution can serve again.
    ///
    /// The halt is cleared only if the engine is still in the very halt this
    /// supervisor imposed (same `halted_at`, operator-class cause); an operator
    /// or limit-breach halt layered on top is left in place. Clearing goes
    /// through the audited `resume_global_by`.
    fn maybe_resume(&mut self) {
        if !self.halted_by_us {
            return;
        }
        let healthy = self
            .slots
            .iter()
            .zip(&self.state)
            .filter(|(s, _)| s.kind().halts_on_crash())
            .all(|(_, st)| st.alive && st.ready && !st.failed);
        let none_failed = self.state.iter().all(|s| !s.failed);
        if !(healthy && none_failed) {
            return;
        }
        let Some(ours) = self.our_halt_at else {
            self.halted_by_us = false;
            return;
        };
        let operator = tantra_risk::OperatorId::service("supervisor");
        let outcome = self.risk.with(|e| {
            let still_ours = matches!(
                e.global_state(),
                tantra_risk::GlobalState::Halted { halted_at, .. } if *halted_at == ours
            );
            if !still_ours {
                return Ok(false);
            }
            e.resume_global_by(&operator, chrono::Utc::now())
                .map(|_| true)
        });
        match outcome {
            Ok(true) => info!("supervisor: recovery complete, global halt cleared"),
            Ok(false) => {
                warn!("supervisor: global halt was replaced by another cause; left in place")
            }
            Err(e) => error!(error = %e, "supervisor: audited resume refused; halt left in place"),
        }
        self.halted_by_us = false;
        self.our_halt_at = None;
    }

    async fn shutdown(&mut self, timeout: Duration) -> Result<(), ShutdownError> {
        info!("Supervisor starting staged graceful drain and shutdown");
        let deadline = Instant::now() + timeout;
        // Stop any pending restarts from resurrecting actors.
        for st in &mut self.state {
            st.restart_pending = false;
            st.failed = true;
        }
        // Stage order: market data, strategy, sizing, risk, execution.
        let sends: Vec<_> = self
            .slots
            .iter()
            .zip(&self.state)
            .filter(|(_, st)| st.alive)
            .map(|(slot, _)| slot.shutdown_future())
            .collect();
        for send in sends {
            let _ = tokio::time::timeout_at(deadline, send).await;
        }
        while self.state.iter().any(|s| s.alive) {
            match tokio::time::timeout_at(deadline, self.join.join_next()).await {
                Ok(Some(Ok(Event::Exited {
                    idx,
                    generation,
                    result,
                }))) => {
                    if self.state[idx].generation == generation {
                        self.state[idx].alive = false;
                        if let Err(e) = result {
                            warn!(actor = self.slots[idx].kind().name(), error = %e, "actor exited with error during shutdown");
                        }
                    }
                }
                Ok(Some(_)) => {}
                Ok(None) => break,
                Err(_) => {
                    let aborted: Vec<String> = self
                        .slots
                        .iter()
                        .zip(&self.state)
                        .filter(|(_, st)| st.alive)
                        .map(|(s, _)| s.kind().name().to_string())
                        .collect();
                    error!(?aborted, "Supervisor: shutdown timed out, aborting actors");
                    self.abort_all();
                    return Err(ShutdownError::TimedOut { aborted });
                }
            }
        }
        info!("Supervisor: all actors drained and stopped cleanly");
        self.join.abort_all();
        Ok(())
    }
}

// ---------------------------------------------------------------------------
// Public supervisor.
// ---------------------------------------------------------------------------

/// Construction parameters for [`Supervisor::spawn`].
pub struct SupervisorConfig {
    /// Capacity of every mailbox (front and per-incarnation private channel).
    pub channel_capacity: usize,
    /// Sibling handling on failure.
    pub restart_strategy: RestartStrategy,
    /// Restart intensity and backoff.
    pub policy: SupervisionPolicy,
    /// Add a `PositionSizingActor` seeded with this portfolio.
    pub sizing_portfolio: Option<tantra_ledger::sizing::Portfolio>,
    /// Metrics for every actor.
    pub metrics: Option<Arc<MetricsCollector>>,
    /// Audit sink for the risk and execution actors.
    pub audit_ledger: Option<Arc<dyn AuditSink>>,
    /// Restore the execution actor from the database on every (re)start.
    pub execution_restore: Option<ExecutionRestore>,
    /// Lets the risk actor pass an order that closes a held position after a
    /// daily-loss halt; without it every order is refused while halted.
    pub exit_check: Option<Arc<dyn ExitCheck>>,
}

/// How the execution actor is rebuilt from the database on each (re)start.
#[derive(Clone)]
pub struct ExecutionRestore {
    /// Database holding orders and fills.
    pub db: Database,
    /// Terminal orders newer than `now - terminal_lookback` are restored too.
    pub terminal_lookback: chrono::TimeDelta,
    /// Upper bound on restored orders.
    pub max_orders: usize,
    /// Archive scope for day-end order archives.
    pub archive_scope: String,
    /// Per-account notifiers signalled after each durable fill.
    pub fill_notifiers: HashMap<String, Arc<tokio::sync::Notify>>,
    /// Clock for the restore cutoff.
    pub clock: LiveClock,
    /// Incremented on every (re)start of the execution actor. Messages the
    /// previous actor had already taken are lost, so event pumps watch this and
    /// re-seed their stream.
    pub starts: Arc<watch::Sender<u64>>,
}

impl SupervisorConfig {
    /// Defaults with the given capacity and restart strategy.
    pub fn new(channel_capacity: usize, restart_strategy: RestartStrategy) -> Self {
        Self {
            channel_capacity,
            restart_strategy,
            policy: SupervisionPolicy::default(),
            sizing_portfolio: None,
            metrics: None,
            audit_ledger: None,
            execution_restore: None,
            exit_check: None,
        }
    }
}

/// Supervisor coordinating the lifecycle, message routing, restart and graceful
/// staged shutdown of all actors.
pub struct Supervisor {
    market_data_tx: mpsc::Sender<MarketDataMsg>,
    strategy_tx: mpsc::Sender<StrategyMsg>,
    risk_tx: mpsc::Sender<RiskMsg>,
    /// Shared risk gate handle; survives RiskActor restarts and allows mailbox-free halts.
    risk_control: SharedRiskEngine,
    execution_tx: mpsc::Sender<ExecutionMsg>,
    sizing_tx: Option<mpsc::Sender<PositionSizingMsg>>,
    broadcast_rx: broadcast::Receiver<Tick>,
    shared: Arc<Shared>,
    cmd_tx: mpsc::Sender<Command>,
    monitor: JoinHandle<()>,
}

impl Supervisor {
    /// Spawn a complete 4-actor runtime supervision tree with the given restart strategy.
    ///
    /// The strategy instance cannot be rebuilt; use [`Supervisor::spawn`] with a
    /// factory for a restartable strategy actor.
    pub fn spawn_with_strategy<S: Strategy + 'static>(
        strategy: S,
        risk_engine: SharedRiskEngine,
        broker: Arc<dyn BrokerExecutor>,
        channel_capacity: usize,
        restart_strategy: RestartStrategy,
    ) -> Self {
        Self::spawn_once(
            strategy,
            risk_engine,
            broker,
            SupervisorConfig::new(channel_capacity, restart_strategy),
        )
    }

    /// Spawn a 5-actor supervision tree including dynamic `PositionSizingActor`.
    pub fn spawn_with_position_sizing<S: Strategy + 'static>(
        strategy: S,
        risk_engine: SharedRiskEngine,
        portfolio: tantra_ledger::sizing::Portfolio,
        broker: Arc<dyn BrokerExecutor>,
        channel_capacity: usize,
        restart_strategy: RestartStrategy,
    ) -> Self {
        let mut cfg = SupervisorConfig::new(channel_capacity, restart_strategy);
        cfg.sizing_portfolio = Some(portfolio);
        Self::spawn_once(strategy, risk_engine, broker, cfg)
    }

    /// Spawn supervision tree equipped with Prometheus metrics and SEBI regulatory audit sink.
    pub fn spawn_with_observability<S: Strategy + 'static>(
        strategy: S,
        risk_engine: SharedRiskEngine,
        broker: Arc<dyn BrokerExecutor>,
        channel_capacity: usize,
        metrics: Arc<MetricsCollector>,
        audit_ledger: Arc<dyn AuditSink>,
    ) -> Self {
        let mut cfg = SupervisorConfig::new(channel_capacity, RestartStrategy::OneForOne);
        cfg.metrics = Some(metrics);
        cfg.audit_ledger = Some(audit_ledger);
        Self::spawn_once(strategy, risk_engine, broker, cfg)
    }

    fn spawn_once<S: Strategy + 'static>(
        strategy: S,
        risk_engine: SharedRiskEngine,
        broker: Arc<dyn BrokerExecutor>,
        config: SupervisorConfig,
    ) -> Self {
        let cell = Mutex::new(Some(strategy));
        Self::spawn(
            move || cell.lock().unwrap_or_else(|p| p.into_inner()).take(),
            risk_engine,
            broker,
            config,
        )
    }

    /// Spawn the supervision tree. `strategy_factory` is called for the first
    /// start and every restart; returning `None` means the strategy cannot be
    /// rebuilt and the supervisor gives up on it (staying halted).
    pub fn spawn<S, F>(
        strategy_factory: F,
        risk_engine: SharedRiskEngine,
        broker: Arc<dyn BrokerExecutor>,
        config: SupervisorConfig,
    ) -> Self
    where
        S: Strategy + 'static,
        F: FnMut() -> Option<S> + Send + 'static,
    {
        let cap = config.channel_capacity;
        let md_box = Mailbox::<MarketDataMsg>::new(cap);
        let strat_box = Mailbox::<StrategyMsg>::new(cap);
        let risk_box = Mailbox::<RiskMsg>::new(cap);
        let exec_box = Mailbox::<ExecutionMsg>::new(cap);
        let sizing_box = config
            .sizing_portfolio
            .as_ref()
            .map(|_| Mailbox::<PositionSizingMsg>::new(cap));

        let md_tx = md_box.sender();
        let strat_tx = strat_box.sender();
        let risk_tx = risk_box.sender();
        let exec_tx = exec_box.sender();
        let sizing_tx = sizing_box.as_ref().map(Mailbox::sender);

        // The broadcast channel outlives MarketDataActor restarts.
        let broadcast_capacity = cap;
        let (broadcast_tx, broadcast_rx) = broadcast::channel::<Tick>(broadcast_capacity);

        let metrics = config.metrics.clone();
        let audit = config.audit_ledger.clone();
        let mut slots: Vec<Box<dyn ActorSlot>> = Vec::new();

        // 1. MarketDataActor
        {
            let strat_tx = strat_tx.clone();
            let metrics = metrics.clone();
            let broadcast_tx = broadcast_tx.clone();
            // Subscriptions outlive the actor so a restarted feed keeps flowing.
            let subscriptions = crate::actors::market_data::SharedSubscriptions::default();
            slots.push(Box::new(Slot {
                kind: ActorKind::MarketData,
                mailbox: md_box,
                spawner: Box::new(move |rx| {
                    let (mut actor, _rx) =
                        MarketDataActor::new(rx, vec![strat_tx.clone()], broadcast_capacity);
                    actor = actor
                        .with_broadcast_sender(broadcast_tx.clone())
                        .with_shared_subscriptions(Arc::clone(&subscriptions));
                    if let Some(m) = &metrics {
                        actor = actor.with_metrics(Arc::clone(m));
                    }
                    Some(tokio::spawn(async move { actor.run().await }).into())
                }),
                shutdown_msg: || MarketDataMsg::Shutdown,
            }));
        }

        // 2. StrategyActor (-> sizing when present, else risk)
        {
            let risk_tx = risk_tx.clone();
            let sizing_tx = sizing_tx.clone();
            let metrics = metrics.clone();
            let mut factory = strategy_factory;
            slots.push(Box::new(Slot {
                kind: ActorKind::Strategy,
                mailbox: strat_box,
                spawner: Box::new(move |rx| {
                    let strategy = factory()?;
                    let mut actor = StrategyActor::new(strategy, rx, risk_tx.clone());
                    if let Some(s) = &sizing_tx {
                        actor = actor.with_sizing_tx(s.clone());
                    }
                    if let Some(m) = &metrics {
                        actor = actor.with_metrics(Arc::clone(m));
                    }
                    Some(tokio::spawn(async move { actor.run().await }).into())
                }),
                shutdown_msg: || StrategyMsg::Shutdown,
            }));
        }

        // 3. PositionSizingActor
        if let (Some(mailbox), Some(portfolio)) = (sizing_box, config.sizing_portfolio.clone()) {
            let risk_tx = risk_tx.clone();
            slots.push(Box::new(Slot {
                kind: ActorKind::Sizing,
                mailbox,
                spawner: Box::new(move |rx| {
                    let actor = PositionSizingActor::new(rx, risk_tx.clone(), portfolio.clone());
                    Some(tokio::spawn(async move { actor.run().await }).into())
                }),
                shutdown_msg: || PositionSizingMsg::Shutdown,
            }));
        }

        // 4. RiskActor: the in-flight ack set survives restarts so a retry of an
        // order with an unknown outcome stays a refused duplicate.
        {
            let in_flight: Arc<Mutex<HashSet<Uuid>>> = Arc::new(Mutex::new(HashSet::new()));
            let exec_tx = exec_tx.clone();
            let pending_exits: Arc<Mutex<HashMap<Uuid, PendingExit>>> =
                Arc::new(Mutex::new(HashMap::new()));
            let exit_check = config.exit_check.clone();
            let engine = risk_engine.clone();
            let metrics = metrics.clone();
            let audit = audit.clone();
            slots.push(Box::new(Slot {
                kind: ActorKind::Risk,
                mailbox: risk_box,
                spawner: Box::new(move |rx| {
                    let mut actor = RiskActor::new(engine.clone(), rx, exec_tx.clone())
                        .with_in_flight(Arc::clone(&in_flight))
                        .with_pending_exits(Arc::clone(&pending_exits));
                    if let Some(c) = &exit_check {
                        actor = actor.with_exit_check(Arc::clone(c));
                    }
                    if let Some(m) = &metrics {
                        actor = actor.with_metrics(Arc::clone(m));
                    }
                    if let Some(a) = &audit {
                        actor = actor.with_audit_ledger(Arc::clone(a));
                    }
                    Some(tokio::spawn(async move { actor.run().await }).into())
                }),
                shutdown_msg: || RiskMsg::Shutdown,
            }));
        }

        // 5. ExecutionActor
        {
            let risk_tx = risk_tx.clone();
            let strat_tx = strat_tx.clone();
            let metrics = metrics.clone();
            let audit = audit.clone();
            let restore = config.execution_restore.clone();
            let halt_risk = risk_engine.clone();
            slots.push(Box::new(Slot {
                kind: ActorKind::Execution,
                mailbox: exec_box,
                spawner: Box::new(move |rx| {
                    let mut actor = ExecutionActor::new(
                        Arc::clone(&broker),
                        rx,
                        Some(risk_tx.clone()),
                        Some(strat_tx.clone()),
                    );
                    if let Some(m) = &metrics {
                        actor = actor.with_metrics(Arc::clone(m));
                    }
                    if let Some(a) = &audit {
                        actor = actor.with_audit_ledger(Arc::clone(a));
                    }
                    let Some(r) = restore.clone() else {
                        return Some(tokio::spawn(async move { actor.run().await }).into());
                    };
                    let risk = halt_risk.clone();
                    r.starts.send_modify(|n| *n += 1);
                    let (ready_tx, ready) = oneshot::channel();
                    let handle = tokio::spawn(async move {
                        let since = (r.clock)() - r.terminal_lookback;
                        let restored = match restore_oms(&r.db, since, r.max_orders).await {
                            Ok(restored) => restored,
                            Err(e) => {
                                error!(error = %e, "execution restore failed; actor not started");
                                return ActorStatus::Errored(e.to_string());
                            }
                        };
                        let actor = actor
                            .with_halt(risk)
                            .with_restored(restored.oms, &restored.seeds)
                            .with_unresolved(restored.unacknowledged)
                            .with_order_persistence(&r.db)
                            .with_order_archive(DayEndArchiveStore::new(&r.db), r.archive_scope)
                            .with_fill_notifier(r.fill_notifiers);
                        let _ = ready_tx.send(());
                        actor.run().await
                    });
                    Some(Spawned {
                        handle,
                        ready: Some(ready),
                    })
                }),
                shutdown_msg: || ExecutionMsg::Shutdown,
            }));
        }

        let shared = Arc::new(Shared {
            restarts: Default::default(),
            failed: Default::default(),
            present: Default::default(),
            alive: Default::default(),
            ready: Default::default(),
            strategy: AtomicU8::new(encode_strategy(&config.restart_strategy)),
        });
        let monitor = Monitor::new(
            slots,
            config.policy,
            Arc::clone(&shared),
            risk_engine.clone(),
        );
        let (cmd_tx, cmd_rx) = mpsc::channel(8);
        let monitor = tokio::spawn(monitor.run(cmd_rx));

        Self {
            market_data_tx: md_tx,
            strategy_tx: strat_tx,
            risk_tx,
            risk_control: risk_engine,
            execution_tx: exec_tx,
            sizing_tx,
            broadcast_rx,
            shared,
            cmd_tx,
            monitor,
        }
    }

    /// Access market data sender to inject live ticks or manage subscriptions.
    pub fn market_data_sender(&self) -> &mpsc::Sender<MarketDataMsg> {
        &self.market_data_tx
    }

    /// Access strategy sender for direct command injection.
    pub fn strategy_sender(&self) -> &mpsc::Sender<StrategyMsg> {
        &self.strategy_tx
    }

    /// Access position sizing sender if present.
    pub fn sizing_sender(&self) -> Option<&mpsc::Sender<PositionSizingMsg>> {
        self.sizing_tx.as_ref()
    }

    /// Shared risk engine handle (clone). Halting through it bypasses the actor mailbox.
    pub fn risk_control(&self) -> SharedRiskEngine {
        self.risk_control.clone()
    }

    /// Access risk sender for administrative halt/kill controls.
    pub fn risk_sender(&self) -> &mpsc::Sender<RiskMsg> {
        &self.risk_tx
    }

    /// Access execution sender for direct order/cancel commands.
    pub fn execution_sender(&self) -> &mpsc::Sender<ExecutionMsg> {
        &self.execution_tx
    }

    /// Subscribe to normalized tick broadcast.
    pub fn resubscribe_ticks(&self) -> broadcast::Receiver<Tick> {
        self.broadcast_rx.resubscribe()
    }

    /// Abort a running actor as if it crashed (chaos/administrative control);
    /// the monitor then restarts it per policy.
    pub async fn kill_actor(&self, actor_name: &str) -> Result<(), SupervisorError> {
        let kind = ActorKind::from_name(actor_name)
            .ok_or_else(|| SupervisorError::UnknownActor(actor_name.to_string()))?;
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::Kill { kind, reply })
            .await
            .map_err(|_| SupervisorError::MonitorStopped)?;
        match rx.await {
            Ok(true) => Ok(()),
            Ok(false) => Err(SupervisorError::UnknownActor(actor_name.to_string())),
            Err(_) => Err(SupervisorError::MonitorStopped),
        }
    }

    /// Whether the supervisor gave up restarting this actor.
    pub fn is_failed(&self, actor_name: &str) -> bool {
        ActorKind::from_name(actor_name)
            .is_some_and(|k| self.shared.failed[k.index()].load(Ordering::Relaxed))
    }

    /// Perform a graceful staged shutdown and drain across all actors; on
    /// timeout the remaining actors are aborted and named in the error.
    pub async fn shutdown_gracefully(self, timeout: Duration) -> Result<(), ShutdownError> {
        let (reply, rx) = oneshot::channel();
        self.cmd_tx
            .send(Command::Shutdown { timeout, reply })
            .await
            .map_err(|_| ShutdownError::MonitorStopped)?;
        let result = rx.await.map_err(|_| ShutdownError::MonitorStopped)?;
        if let Err(e) = self.monitor.await {
            error!(error = %e, "supervisor monitor task panicked during shutdown");
        }
        result
    }

    /// Get configured restart strategy.
    pub fn restart_strategy(&self) -> RestartStrategy {
        if self.shared.strategy.load(Ordering::Relaxed) == 1 {
            RestartStrategy::AllForOne
        } else {
            RestartStrategy::OneForOne
        }
    }

    /// Set restart strategy dynamically.
    pub fn set_restart_strategy(&self, strategy: RestartStrategy) {
        self.shared
            .strategy
            .store(encode_strategy(&strategy), Ordering::Relaxed);
    }

    /// Return tuple of restart counts: (market_data, strategy, risk, execution).
    pub fn restart_counts(&self) -> (usize, usize, usize, usize) {
        (
            self.restart_count("market_data"),
            self.restart_count("strategy"),
            self.restart_count("risk"),
            self.restart_count("execution"),
        )
    }

    /// Per-actor restart count query.
    pub fn restart_count(&self, actor_name: &str) -> usize {
        ActorKind::from_name(actor_name)
            .map(|k| self.shared.restarts[k.index()].load(Ordering::Relaxed))
            .unwrap_or(0)
    }

    /// Snapshot per-actor health across the supervision tree (gap 0074).
    pub fn health(&self) -> SupervisorHealth {
        let actors = ActorKind::ALL
            .into_iter()
            .filter(|k| self.shared.present[k.index()].load(Ordering::Relaxed))
            .map(|k| {
                let i = k.index();
                ActorHealth {
                    name: k.name(),
                    alive: self.shared.alive[i].load(Ordering::Relaxed),
                    ready: self.shared.ready[i].load(Ordering::Relaxed),
                    failed: self.shared.failed[i].load(Ordering::Relaxed),
                    restarts: self.shared.restarts[i].load(Ordering::Relaxed),
                }
            })
            .collect();
        SupervisorHealth { actors }
    }
}
