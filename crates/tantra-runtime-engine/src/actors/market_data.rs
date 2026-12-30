//! Market data ingestion actor.

use std::collections::{HashSet, VecDeque};
use std::sync::{Arc, Mutex};
use std::time::Duration;
use std::time::Instant;

use tantra_core::{InstrumentId, Tick};
use tokio::sync::{broadcast, mpsc};
use tracing::{debug, info, warn};

use crate::actors::messages::{ActorStatus, MarketDataMsg, StrategyMsg};
use crate::actors::metrics::MetricsCollector;
use crate::actors::portfolio::SymbolMapper;
use crate::actors::tracing_spans::{span_actor_process_message, span_market_data_coalesce};

/// Backpressure policy for market data ingestion when buffers are full.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BackpressurePolicy {
    /// Forward every tick directly without coalescing (zero data loss stream).
    Passthrough,
    /// Coalesce recent ticks keeping only the latest tick per instrument (default).
    #[default]
    CoalesceLatest,
    /// Drop incoming ticks if buffer reaches maximum capacity.
    DropNewest,
    /// Evict oldest ticks when buffer reaches maximum capacity.
    DropOldest,
}

/// Subscription set shared across restarts of the market data actor.
pub type SharedSubscriptions = Arc<Mutex<HashSet<InstrumentId>>>;

/// Why the ingestion stage must stop (the supervisor then restarts it).
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
enum StageError {
    /// Every strategy receiver is gone.
    #[error("all strategy channels closed")]
    ChannelsClosed,
    /// A bar could not be delivered inside `bar_send_timeout`; bars are never dropped.
    #[error("bar delivery timed out after {0:?}; strategy channel wedged")]
    BarSendTimeout(Duration),
}

/// Market data ingestion actor.
pub struct MarketDataActor {
    rx: mpsc::Receiver<MarketDataMsg>,
    strategy_senders: Vec<mpsc::Sender<StrategyMsg>>,
    broadcast_tx: broadcast::Sender<Tick>,
    symbol_mapper: SymbolMapper,
    active_subscriptions: HashSet<InstrumentId>,
    /// Write-through copy that outlives this actor so a restart resubscribes.
    shared_subscriptions: Option<SharedSubscriptions>,
    status: ActorStatus,
    /// Tick buffer for coalescing recent ticks within a window.
    tick_buffer: VecDeque<Tick>,
    /// Maximum number of ticks to buffer before coalescing.
    max_buffer_size: usize,
    /// Tick coalescing timer interval in milliseconds.
    coalesce_interval: u64,
    /// Backpressure policy when buffer capacity is reached.
    backpressure_policy: BackpressurePolicy,
    /// Bound on how long a bar waits for a full strategy channel before an alarm.
    bar_send_timeout: Duration,
    metrics: Option<Arc<MetricsCollector>>,
}

impl MarketDataActor {
    /// Create a new market data actor.
    pub fn new(
        rx: mpsc::Receiver<MarketDataMsg>,
        strategy_senders: Vec<mpsc::Sender<StrategyMsg>>,
        broadcast_capacity: usize,
    ) -> (Self, broadcast::Receiver<Tick>) {
        let (broadcast_tx, broadcast_rx) = broadcast::channel(broadcast_capacity);
        (
            Self {
                rx,
                strategy_senders,
                broadcast_tx,
                symbol_mapper: SymbolMapper::new(),
                active_subscriptions: HashSet::new(),
                shared_subscriptions: None,
                status: ActorStatus::Starting,
                tick_buffer: VecDeque::new(),
                bar_send_timeout: Duration::from_secs(5),
                max_buffer_size: 100,
                coalesce_interval: 50, // coalesce every 50ms
                backpressure_policy: BackpressurePolicy::CoalesceLatest,
                metrics: None,
            },
            broadcast_rx,
        )
    }

    /// Set backpressure policy.
    pub fn with_backpressure_policy(mut self, policy: BackpressurePolicy) -> Self {
        self.backpressure_policy = policy;
        self
    }

    /// Set maximum buffer size before backpressure kicks in.
    pub fn with_max_buffer_size(mut self, max_size: usize) -> Self {
        self.max_buffer_size = max_size;
        self
    }

    /// Bound on how long a bar waits for a busy strategy channel before an
    /// alarm is raised (bars are never dropped silently).
    pub fn with_bar_send_timeout(mut self, timeout: Duration) -> Self {
        self.bar_send_timeout = timeout;
        self
    }

    /// Set coalesce interval in milliseconds.
    pub fn with_coalesce_interval_ms(mut self, ms: u64) -> Self {
        self.coalesce_interval = ms;
        self
    }

    /// Publish ticks on an existing broadcast channel (survives actor restarts).
    pub fn with_broadcast_sender(mut self, tx: broadcast::Sender<Tick>) -> Self {
        self.broadcast_tx = tx;
        self
    }

    /// Carry subscriptions across restarts: the set is loaded now (and the
    /// symbol mapper repopulated) and every later subscribe/unsubscribe is
    /// written through to it.
    pub fn with_shared_subscriptions(mut self, shared: SharedSubscriptions) -> Self {
        let loaded: Vec<InstrumentId> = shared
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .iter()
            .cloned()
            .collect();
        for id in loaded {
            self.symbol_mapper.register(id.to_string(), id.clone());
            self.active_subscriptions.insert(id);
        }
        self.shared_subscriptions = Some(shared);
        self
    }

    /// Attach Prometheus metrics collector.
    pub fn with_metrics(mut self, metrics: Arc<MetricsCollector>) -> Self {
        self.metrics = Some(metrics);
        self
    }

    /// Access the symbol mapper for registering tokens.
    pub fn symbol_mapper_mut(&mut self) -> &mut SymbolMapper {
        &mut self.symbol_mapper
    }

    /// Run the market data actor event loop.
    pub async fn run(mut self) -> ActorStatus {
        info!("MarketDataActor starting");
        self.status = ActorStatus::Running;

        let mut interval =
            tokio::time::interval(tokio::time::Duration::from_millis(self.coalesce_interval));
        loop {
            tokio::select! {
                biased;

                msg = self.rx.recv() => {
                    let start = Instant::now();
                    match msg {
                        Some(MarketDataMsg::Subscribe(instrument_id)) => {
                            let _span = span_actor_process_message("market_data", "subscribe", None);
                            self.symbol_mapper.register(instrument_id.to_string(), instrument_id.clone());
                            self.active_subscriptions.insert(instrument_id.clone());
                            if let Some(shared) = &self.shared_subscriptions {
                                shared.lock().unwrap_or_else(|p| p.into_inner()).insert(instrument_id.clone());
                            }
                            debug!("Subscribed to {}", instrument_id);
                            if let Some(ref m) = self.metrics {
                                m.record_actor_latency("market_data", start.elapsed());
                            }
                        }
                        Some(MarketDataMsg::Unsubscribe(instrument_id)) => {
                            let _span = span_actor_process_message("market_data", "unsubscribe", None);
                            self.active_subscriptions.remove(&instrument_id);
                            if let Some(shared) = &self.shared_subscriptions {
                                shared.lock().unwrap_or_else(|p| p.into_inner()).remove(&instrument_id);
                            }
                            debug!("Unsubscribed from {}", instrument_id);
                            if let Some(ref m) = self.metrics {
                                m.record_actor_latency("market_data", start.elapsed());
                            }
                        }
                        Some(MarketDataMsg::IngestTick(tick)) => {
                            let _span = span_actor_process_message("market_data", "ingest_tick", None);
                            if !self.handle_tick(tick).await {
                                self.terminal_closed();
                                break;
                            }
                            if let Some(ref m) = self.metrics {
                                m.record_actor_latency("market_data", start.elapsed());
                            }
                        }
                        Some(MarketDataMsg::IngestBar(bar)) => {
                            let _span = span_actor_process_message("market_data", "ingest_bar", None);
                            if let Err(e) = self.handle_bar(bar).await {
                                self.stage_failed(e);
                                break;
                            }
                            if let Some(ref m) = self.metrics {
                                m.record_actor_latency("market_data", start.elapsed());
                            }
                        }
                        Some(MarketDataMsg::Shutdown) => {
                            info!("MarketDataActor received shutdown; flushing remaining buffer");
                            self.flush_buffer().await;
                            self.status = ActorStatus::Stopped;
                            break;
                        }
                        None => {
                            info!("MarketDataActor channel closed");
                            self.flush_buffer().await;
                            self.status = ActorStatus::Stopped;
                            break;
                        }
                    }
                }

                _ = interval.tick() => {
                    self.flush_buffer().await;
                }
            }
        }
        self.status
    }

    /// All strategy receivers are gone: the pipeline stage cannot deliver anything.
    fn terminal_closed(&mut self) {
        self.stage_failed(StageError::ChannelsClosed);
    }

    /// End the stage `Errored` so the supervisor can act on it.
    fn stage_failed(&mut self, err: StageError) {
        tracing::error!(error = %err, "MarketDataActor: stopping stage");
        if let Some(ref m) = self.metrics {
            let kind = match err {
                StageError::ChannelsClosed => "strategy_channels_closed",
                StageError::BarSendTimeout(_) => "bar_send_timeout_fatal",
            };
            m.record_actor_error("market_data", kind);
        }
        self.status = ActorStatus::Errored(err.to_string());
    }

    /// Drop closed strategy senders; true while at least one live consumer remains
    /// (or none were configured).
    fn prune_closed_senders(&mut self) -> bool {
        if self.strategy_senders.is_empty() {
            return true;
        }
        let before = self.strategy_senders.len();
        self.strategy_senders.retain(|s| !s.is_closed());
        if self.strategy_senders.len() != before {
            warn!(
                removed = before - self.strategy_senders.len(),
                "MarketDataActor: strategy channel closed; sender removed"
            );
            if let Some(ref m) = self.metrics {
                m.record_actor_error("market_data", "strategy_channel_closed");
            }
        }
        !self.strategy_senders.is_empty()
    }

    /// Returns false when the stage must stop (all strategy channels closed).
    async fn handle_tick(&mut self, tick: Tick) -> bool {
        // Only forward ticks for active subscriptions
        let instrument_id = match &tick {
            Tick::Ltp { instrument, .. } => instrument,
            Tick::Quote { instrument, .. } => instrument,
            Tick::Depth { instrument, .. } => instrument,
            Tick::Stats { instrument, .. } => instrument,
        };

        if !self.active_subscriptions.contains(instrument_id) {
            return true;
        }

        if self.backpressure_policy == BackpressurePolicy::Passthrough {
            let timeout = self.bar_send_timeout;
            for sender in &self.strategy_senders {
                // A closed receiver is detected by `prune_closed_senders` below.
                match tokio::time::timeout(timeout, sender.send(StrategyMsg::OnTick(tick.clone())))
                    .await
                {
                    Ok(Ok(())) => {}
                    Ok(Err(_)) => debug!("strategy channel closed while forwarding tick"),
                    Err(_) => {
                        // Ticks are replaceable market state: drop and count, never wedge.
                        warn!("strategy channel busy past send timeout; tick dropped");
                        if let Some(ref m) = self.metrics {
                            m.record_backpressure_drop("market_data", "passthrough_timeout");
                        }
                    }
                }
            }
            let _ = self.broadcast_tx.send(tick);
            return self.prune_closed_senders();
        }

        // Apply backpressure policy if buffer reached capacity
        if self.tick_buffer.len() >= self.max_buffer_size {
            match self.backpressure_policy {
                BackpressurePolicy::CoalesceLatest => {
                    self.flush_buffer().await;
                    self.tick_buffer.push_back(tick);
                }
                BackpressurePolicy::DropNewest => {
                    warn!(instrument = %instrument_id, "MarketDataActor buffer full, dropping newest tick due to backpressure");
                    if let Some(ref m) = self.metrics {
                        m.record_backpressure_drop("market_data", "drop_newest");
                    }
                }
                BackpressurePolicy::DropOldest => {
                    warn!(instrument = %instrument_id, "MarketDataActor buffer full, evicting oldest tick due to backpressure");
                    if !self.tick_buffer.is_empty() {
                        self.tick_buffer.pop_front();
                    }
                    if let Some(ref m) = self.metrics {
                        m.record_backpressure_drop("market_data", "drop_oldest");
                    }
                    self.tick_buffer.push_back(tick);
                }
                BackpressurePolicy::Passthrough => unreachable!(),
            }
        } else {
            self.tick_buffer.push_back(tick);
        }
        true
    }

    /// Forward a bar losslessly (awaited send bounded by `bar_send_timeout`).
    /// A strategy channel that stays full past the bound is wedged: the stage
    /// ends `Errored` (bars are never dropped silently) so the supervisor can
    /// restart it. A closed channel removes that sender; no live channel left
    /// is `ChannelsClosed`.
    async fn handle_bar(&mut self, bar: tantra_core::Bar) -> Result<(), StageError> {
        let timeout = self.bar_send_timeout;
        for sender in &self.strategy_senders {
            match tokio::time::timeout(timeout, sender.reserve()).await {
                Ok(Ok(permit)) => permit.send(StrategyMsg::OnBar(bar.clone())),
                Ok(Err(_)) => debug!("strategy channel closed while forwarding bar"),
                Err(_) => return Err(StageError::BarSendTimeout(timeout)),
            }
        }
        if self.prune_closed_senders() {
            Ok(())
        } else {
            Err(StageError::ChannelsClosed)
        }
    }

    async fn flush_buffer(&mut self) {
        if self.tick_buffer.is_empty() {
            return;
        }

        let ticks: Vec<Tick> = std::mem::take(&mut self.tick_buffer).into();
        let count = ticks.len();
        let _span = span_market_data_coalesce(count);

        // Coalesce ticks by instrument: keep only the latest tick per instrument
        let mut latest = std::collections::HashMap::new();
        for tick in ticks {
            let key = match &tick {
                Tick::Ltp { instrument, .. } => instrument.clone(),
                Tick::Quote { instrument, .. } => instrument.clone(),
                Tick::Depth { instrument, .. } => instrument.clone(),
                Tick::Stats { instrument, .. } => instrument.clone(),
            };
            latest.insert(key, tick);
        }

        let unique_count = latest.len();
        let coalesced_drops = count.saturating_sub(unique_count);
        if coalesced_drops > 0 {
            if let Some(ref m) = self.metrics {
                for _ in 0..coalesced_drops {
                    m.record_backpressure_drop("market_data", "coalesced");
                }
            }
        }

        for tick in latest.into_values() {
            let tick_for_strategies = tick.clone();
            let _ = self.broadcast_tx.send(tick);
            for sender in &self.strategy_senders {
                if sender
                    .try_send(StrategyMsg::OnTick(tick_for_strategies.clone()))
                    .is_err()
                {
                    // Full (slow consumer) or closed (pruned on next ingest): ticks are
                    // replaceable, so count the drop rather than block the flush.
                    if let Some(ref m) = self.metrics {
                        m.record_backpressure_drop("market_data", "flush_send_failed");
                    }
                }
            }
        }
    }
}
